"""Kết nối Kafka (confluent-kafka): tạo topic theo sources.yml, producer, consumer đọc một lô từ offset đã commit rồi commit thủ công."""

import logging
import os
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.elt.load.config import STREAM

log = logging.getLogger("stream")

BOOTSTRAP_ENV: str = "KAFKA_BOOTSTRAP_SERVERS"
METADATA_TIMEOUT_SECONDS: float = 10.0
FLUSH_TIMEOUT_SECONDS: float = 30.0
CONSUME_CHUNK: int = 500
REPLICATION_FACTOR: int = 1  # Kafka một node


@dataclass
class KafkaMessage:
    """Một message đã đọc: vị trí trong topic, khoá và nội dung thô (bytes)."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


@dataclass
class PartitionRange:
    """Đoạn offset của một partition trong lô: ``start`` là offset đầu lô (offset đã commit), ``next`` là offset sẽ commit, ``high`` là offset cuối topic lúc đọc."""

    partition: int
    start: int
    next: int
    high: int


def bootstrap_servers() -> str:
    """Địa chỉ broker Kafka lấy từ biến môi trường.

    Returns:
        Chuỗi ``host:port``.

    Raises:
        RuntimeError: Khi chưa đặt biến môi trường.
    """
    servers = os.environ.get(BOOTSTRAP_ENV)
    if not servers:
        raise RuntimeError(f"Chưa đặt biến môi trường {BOOTSTRAP_ENV} (docker/.env)")
    return servers


def topic_partitions() -> dict[str, int]:
    """Mọi topic của B3 và số partition, theo sources.yml.

    Returns:
        Tên topic → số partition.
    """
    topics = {}
    for topic in STREAM["topics"].values():
        topics[topic] = STREAM["partitions"]
    topics[STREAM["dead_letter_topic"]] = STREAM["dead_letter_partitions"]
    return topics


def ensure_topics() -> list[str]:
    """Tạo các topic còn thiếu (broker tắt tự tạo topic, để topic luôn đúng số partition).

    Returns:
        Tên các topic vừa tạo.

    Raises:
        KafkaException: Khi không tạo được topic.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap_servers()})
    existing = set(admin.list_topics(timeout=METADATA_TIMEOUT_SECONDS).topics)
    missing = []
    for topic, partitions in topic_partitions().items():
        if topic not in existing:
            missing.append(NewTopic(topic, num_partitions=partitions, replication_factor=REPLICATION_FACTOR))
    if not missing:  # create_topics không nhận danh sách rỗng
        return []
    created = []
    for topic, future in admin.create_topics(missing).items():
        try:
            future.result()
            created.append(topic)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    if created:
        log.info("Đã tạo topic %s", created)
    return created


def create_producer() -> Producer:
    """Producer ghi chắc chắn: chờ broker xác nhận, không ghi trùng khi gửi lại.

    Returns:
        Producer.
    """
    return Producer({"bootstrap.servers": bootstrap_servers(), "acks": "all", "enable.idempotence": True})


def send_all(producer: Producer, topic: str, messages: list[tuple[str | bytes | None, str | bytes]]) -> None:
    """Gửi các message (khoá, nội dung) rồi chờ broker xác nhận hết.

    Args:
        producer: Producer.
        topic: Topic đích.
        messages: Danh sách (khoá, nội dung).

    Raises:
        KafkaException: Khi có message gửi lỗi hoặc chưa gửi xong.
    """
    errors = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        if error is not None:
            errors.append(error)

    for key, value in messages:
        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
        producer.poll(0)
    remaining = producer.flush(FLUSH_TIMEOUT_SECONDS)
    if errors or remaining:
        raise KafkaException(f"Gửi {topic} lỗi: {errors[:3]}, còn {remaining} message chưa gửi")


def create_consumer(group_id: str | None = None) -> Consumer:
    """Consumer không tự commit: offset chỉ commit sau khi ghi lake thành công.

    Args:
        group_id: Consumer group; mặc định là group của cc_stream trong sources.yml.

    Returns:
        Consumer.
    """
    return Consumer({
        "bootstrap.servers": bootstrap_servers(),
        "group.id": group_id or STREAM["group_id"],
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "enable.partition.eof": True,
    })


def read_batch(consumer: Consumer, topic: str, max_messages: int, timeout: float, from_beginning: bool = False) -> tuple[list[KafkaMessage], dict[int, PartitionRange]]:
    """Đọc một lô từ offset đã commit của group tới cuối topic (hoặc tới ``max_messages``), không commit.

    Gán partition trực tiếp (assign) thay vì subscribe, để không phải chờ chia lại partition trong group.

    Args:
        consumer: Consumer.
        topic: Topic cần đọc.
        max_messages: Số message tối đa của lô.
        timeout: Số giây chờ tối đa mỗi lần đọc.
        from_beginning: Đọc từ đầu topic, bỏ qua offset đã commit (dùng để xem lại lịch sử).

    Returns:
        (các message theo thứ tự đọc, partition → đoạn offset).

    Raises:
        RuntimeError: Khi topic chưa có.
        KafkaException: Khi đọc lỗi.
    """
    metadata = consumer.list_topics(topic, timeout=METADATA_TIMEOUT_SECONDS)
    if topic not in metadata.topics or metadata.topics[topic].error is not None:
        raise RuntimeError(f"Chưa có topic {topic}")
    partitions = sorted(metadata.topics[topic].partitions)
    committed = consumer.committed([TopicPartition(topic, partition) for partition in partitions], timeout=METADATA_TIMEOUT_SECONDS)

    ranges = {}
    assignments = []
    for position in committed:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, position.partition), timeout=METADATA_TIMEOUT_SECONDS)
        start = low if from_beginning or position.offset < 0 else max(position.offset, low)
        ranges[position.partition] = PartitionRange(position.partition, start, start, high)
        if start < high:
            assignments.append(TopicPartition(topic, position.partition, start))
    if not assignments:
        return [], ranges

    consumer.assign(assignments)
    pending = {assignment.partition for assignment in assignments}
    messages = []
    while pending and len(messages) < max_messages:
        # xin đúng số message còn lại tới high watermark: consume() chờ đủ số yêu cầu hoặc hết timeout
        remaining = sum(ranges[partition].high - ranges[partition].next for partition in pending)
        chunk = consumer.consume(num_messages=min(CONSUME_CHUNK, max_messages - len(messages), remaining), timeout=timeout)
        if not chunk:
            break
        for message in chunk:
            if message.error() is not None:
                if message.error().code() == KafkaError._PARTITION_EOF:
                    pending.discard(message.partition())
                    continue
                raise KafkaException(message.error())
            messages.append(KafkaMessage(message.topic(), message.partition(), message.offset(), message.key(), message.value()))
            current = ranges[message.partition()]
            current.next = message.offset() + 1
            if current.next >= current.high:
                pending.discard(message.partition())
    consumer.unassign()
    return messages, ranges


def commit(consumer: Consumer, topic: str, ranges: dict[int, PartitionRange]) -> None:
    """Commit offset tiếp theo của các partition đã đọc trong lô.

    Args:
        consumer: Consumer.
        topic: Topic đã đọc.
        ranges: Partition → đoạn offset của lô.
    """
    offsets = []
    for current in ranges.values():
        if current.next > current.start:
            offsets.append(TopicPartition(topic, current.partition, current.next))
    if offsets:
        consumer.commit(offsets=offsets, asynchronous=False)
        log.info("[%s] commit %s", topic, {offset.partition: offset.offset for offset in offsets})
