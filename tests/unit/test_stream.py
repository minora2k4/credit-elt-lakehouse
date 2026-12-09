"""Unit test luồng B3: định dạng message Kafka, kiểm tra từng bản ghi, khoá tham chiếu, ghi chỉ thêm theo offset, nạp một lô (Kafka và RustFS giả lập)."""

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from cryptography.fernet import Fernet
from deltalake import DeltaTable, write_deltalake

from src.elt.extract import card, transaction, user
from src.elt.load import quality, storage
from src.elt.load.config import STREAM, USERS_CHANGES_SCHEMA, USERS_SCHEMA
from src.stream import broker, consume
from src.stream.broker import KafkaMessage, PartitionRange
from src.stream.events import OP_CREATE, OP_UPDATE, PARENT_MISSING, Event, EventError, build_message, parse_event, reference_problems

NOW: datetime = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)
USERS_TOPIC: str = STREAM["topics"]["users"]

USER_RECORD: dict = {
    "Person": "Linh Nguyen", "Current Age": "35", "Retirement Age": "66", "Birth Year": "1985", "Birth Month": "3", "Gender": "Female",
    "Address": "12 Oak Street", "City": "Los Angeles", "State": "CA", "Zipcode": "90012", "Latitude": "34.05", "Longitude": "-118.24",
    "Per Capita Income - Zipcode": "$42500", "Yearly Income - Person": "$85000", "Total Debt": "$30000", "FICO Score": "760",
    "Num Credit Cards": "1",
}
CARD_RECORD: dict = {
    "User": "0", "CARD INDEX": "0", "Card Brand": "Visa", "Card Type": "Credit", "Card Number": "4344676511950444", "Expires": "12/2022",
    "CVV": "623", "Has Chip": "YES", "Cards Issued": "1", "Credit Limit": "$24295", "Acct Open Date": "09/2002", "Year PIN last Changed": "2008",
    "Card on Dark Web": "No",
}
TXN_RECORD: dict = {
    "User": "0", "Card": "0", "Year": "2020", "Month": "2", "Day": "28", "Time": "10:15", "Amount": "$134.09", "Use Chip": "Chip Transaction",
    "Merchant Name": "3527213246127876953", "Merchant City": "La Verne", "Merchant State": "CA", "Zip": "91750.0", "MCC": "5411",
    "Errors?": "", "Is Fraud?": "No",
}


def message(source: str, offset: int, op: str, key: dict, data: dict, partition: int = 0) -> KafkaMessage:
    raw_key, value = build_message(source, op, key, data, NOW)
    return KafkaMessage(STREAM["topics"][source], partition, offset, raw_key.encode(), value.encode())


def event(op: str, key: dict, data: dict, offset: int = 0, partition: int = 0, event_ts: datetime = NOW) -> Event:
    return Event("t", partition, offset, op, event_ts, key, data)


# ---------- Định dạng message ----------

def test_message_round_trip_keeps_key_and_record() -> None:
    raw = message("cards", 7, OP_UPDATE, {"User": 0, "CARD INDEX": 0}, CARD_RECORD)
    parsed = parse_event("cards", raw.topic, raw.partition, raw.offset, raw.key, raw.value)

    assert raw.key == b"0|0"
    assert parsed.op == OP_UPDATE and parsed.offset == 7
    assert parsed.key == {"User": "0", "CARD INDEX": "0"}
    assert parsed.data == CARD_RECORD
    assert parsed.event_ts == NOW


@pytest.mark.parametrize(
    ("value", "raw_key", "reason"),
    [
        (b"not json", b"0|0", "JSON"),
        (json.dumps({"op": "u", "event_ts": NOW.isoformat(), "key": {"User": "0", "Card": "0"}, "data": TXN_RECORD}).encode(), b"0|0", "op"),
        (json.dumps({"op": "c", "event_ts": "2026-12-09T10:00:00", "key": {"User": "0", "Card": "0"}, "data": TXN_RECORD}).encode(), b"0|0", "múi giờ"),
        (json.dumps({"op": "c", "event_ts": NOW.isoformat(), "key": {"User": "0", "Card": "1"}, "data": TXN_RECORD}).encode(), b"0|1", "khác key"),
        (json.dumps({"op": "c", "event_ts": NOW.isoformat(), "key": {"User": "0", "Card": "0"}, "data": TXN_RECORD}).encode(), b"9|9", "khoá Kafka"),
        (json.dumps({"op": "c", "event_ts": NOW.isoformat(), "key": {"User": "0", "Card": "0"}, "data": {**TXN_RECORD, "MCC": 5411}}).encode(), b"0|0", "chuỗi"),
    ],
)
def test_parse_rejects_bad_messages(value: bytes, raw_key: bytes, reason: str) -> None:
    with pytest.raises(EventError, match=reason):
        parse_event("transactions", "cc.transactions", 0, 0, raw_key, value)


def test_ensure_topics_creates_only_missing_topics(monkeypatch: pytest.MonkeyPatch) -> None:
    created = []

    class FakeAdmin:
        def __init__(self, config: dict) -> None:
            pass

        def list_topics(self, timeout: float) -> object:
            return type("Metadata", (), {"topics": existing})()

        def create_topics(self, topics: list) -> dict:
            assert topics, "create_topics không nhận danh sách rỗng"
            created.extend(topic.topic for topic in topics)
            return {}

    monkeypatch.setattr(broker, "AdminClient", FakeAdmin)
    monkeypatch.setenv(broker.BOOTSTRAP_ENV, "kafka:9092")
    existing = dict.fromkeys(broker.topic_partitions())

    assert broker.ensure_topics() == []  # đủ topic rồi: không gọi create_topics
    existing.pop(STREAM["dead_letter_topic"])
    broker.ensure_topics()
    assert created == [STREAM["dead_letter_topic"]]


# ---------- Khoá tham chiếu (K2) ----------

def test_reference_problems_checks_existing_keys_in_read_order() -> None:
    events = [
        event(OP_CREATE, {"user": "5"}, {}),  # đã có
        event(OP_UPDATE, {"user": "9"}, {}),  # chưa có
        event(OP_CREATE, {"user": "10"}, {}),
        event(OP_UPDATE, {"user": "10"}, {}),  # sửa bản ghi vừa thêm trong cùng lô: đạt
    ]
    problems = reference_problems(events, lambda e: (int(e.key["user"]),), {(5,)}, unique=True)

    assert problems[0].startswith("thêm bản ghi đã có")
    assert problems[1].startswith("sửa bản ghi chưa có")
    assert problems[2:] == [None, None]


def test_reference_problems_flags_missing_parent() -> None:
    events = [event(OP_CREATE, {"User": "0", "Card": "0"}, {}), event(OP_CREATE, {"User": "0", "Card": "9"}, {})]
    parent = lambda e: (int(e.key["User"]), int(e.key["Card"]))  # noqa: E731

    problems = reference_problems(events, parent, set(), unique=False, parent_of=parent, parents={(0, 0)})

    assert problems[0] is None
    assert problems[1].startswith(PARENT_MISSING)


def test_hold_late_children_cuts_partition_before_first_missing_parent() -> None:
    now = datetime.now(timezone.utc)
    old = now - consume.PARENT_GRACE - timedelta(minutes=1)
    events = [
        event(OP_CREATE, {}, {}, offset=10, partition=0, event_ts=now),
        event(OP_CREATE, {}, {}, offset=11, partition=0),
        event(OP_CREATE, {}, {}, offset=20, partition=1, event_ts=old),  # quá thời gian chờ: không giữ, sẽ sang dead letter
    ]
    problems = [f"{PARENT_MISSING} (0, 9) không tồn tại", None, f"{PARENT_MISSING} (0, 9) không tồn tại"]
    ranges = {0: PartitionRange(0, 10, 12, 12), 1: PartitionRange(1, 20, 21, 21)}

    held_from = consume.hold_late_children(events, problems, ranges)

    assert held_from == {0: 10}
    assert ranges[0].next == 10 and ranges[1].next == 21
    assert [e.offset for e in consume.before_cut(events, held_from)] == [20]


# ---------- Kiểm tra từng bản ghi (K1) dùng lại rule của B1 ----------

def test_user_row_problems_flags_bad_values_but_allows_same_user_twice() -> None:
    records = [USER_RECORD, {**USER_RECORD, "FICO Score": "7600"}, {key: value for key, value in USER_RECORD.items() if key != "Gender"}, USER_RECORD]
    raw = user.build_raw_frame(records)
    raw[user.USER_POSITION_COLUMN] = [2000, 2001, 2002, 2000]

    problems = user.row_problems(records, user.select_columns(raw, user.USERS_PUBLIC_FIELDS))

    assert problems[0] is None and problems[3] is None
    assert "fico_score" in problems[1]
    assert problems[2].startswith("thiếu trường")


def test_card_row_problems_reuses_card_rules() -> None:
    records = [CARD_RECORD, {**CARD_RECORD, "Card Number": "4344"}, {**CARD_RECORD, "CVV": "62"}, {**CARD_RECORD, "Credit Limit": "24295"}]

    problems = card.row_problems(records)

    assert problems[0] is None
    assert "PAN" in problems[1] and "CVV" in problems[2] and "Credit Limit" in problems[3]


def test_transaction_row_problems_reuses_t2_conditions() -> None:
    records = [TXN_RECORD, {**TXN_RECORD, "Amount": "12.50 USD"}, {**TXN_RECORD, "Day": "31"}, {**TXN_RECORD, "Use Chip": "Tap"}, {**TXN_RECORD, "MCC": ""}]

    problems = transaction.row_problems(duckdb.connect(), records)

    assert problems[0] is None
    assert "định dạng" in problems[1]
    assert "ngày giờ" in problems[2]
    assert "Use Chip" in problems[3]
    assert "thiếu" in problems[4]


# ---------- Ghi chỉ thêm theo offset ----------

def test_insert_new_rows_skips_offsets_already_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "get_storage_options", lambda conn_id: {})
    schema = pa.schema([pa.field("_kafka_topic", pa.string()), pa.field("_kafka_partition", pa.int32()), pa.field("_kafka_offset", pa.int64()), pa.field("v", pa.string())])
    uri = str(tmp_path / "changes")
    first = pa.Table.from_pylist([{"_kafka_topic": "t", "_kafka_partition": 0, "_kafka_offset": 0, "v": "a"}], schema=schema)
    again = pa.Table.from_pylist([
        {"_kafka_topic": "t", "_kafka_partition": 0, "_kafka_offset": 0, "v": "khác"},  # đọc lại: không ghi đè
        {"_kafka_topic": "t", "_kafka_partition": 0, "_kafka_offset": 1, "v": "b"},
    ], schema=schema)

    assert storage.insert_new_rows(uri, first, consume.CHANGE_KEYS) == 1
    assert storage.insert_new_rows(uri, again, consume.CHANGE_KEYS) == 1

    rows = DeltaTable(uri).to_pyarrow_table().sort_by("_kafka_offset").to_pylist()
    assert [(row["_kafka_offset"], row["v"]) for row in rows] == [(0, "a"), (1, "b")]


# ---------- Nạp một lô users (Kafka, RustFS, Airflow giả lập) ----------

class FakeConsumer:
    def close(self) -> None:
        pass


@pytest.fixture
def stream_lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    """Lake trên đĩa tạm có bảng users gốc 3 user (0, 1, 2); Kafka trả về các message trong ``state["messages"]``."""
    for module in (storage, quality, consume):
        monkeypatch.setattr(module, "get_storage_options", lambda conn_id: {})
    uris = {name: str(tmp_path / name) for name in ("users", "users_changes", "users_pii_changes", "stream_audit", "dq_results")}
    monkeypatch.setattr(quality, "DQ_RESULTS_URI", uris["dq_results"])
    monkeypatch.setattr(consume, "STREAM_AUDIT_URI", uris["stream_audit"])
    monkeypatch.setattr(consume, "USERS_CHANGES_URI", uris["users_changes"])
    monkeypatch.setattr(consume, "USERS_PII_CHANGES_URI", uris["users_pii_changes"])
    monkeypatch.setitem(consume.CHANGE_URIS, "users", uris["users_changes"])
    monkeypatch.setattr(consume, "EXISTING_USERS_SQL", f"""
        SELECT "user"::BIGINT FROM delta_scan('{uris["users"]}') UNION SELECT "user"::BIGINT FROM delta_scan('{uris["users_changes"]}')
    """)
    write_deltalake(uris["users"], pa.Table.from_pylist([{"user": index} for index in range(3)], schema=pa.schema([USERS_SCHEMA.field("user")])))
    write_deltalake(uris["users_changes"], USERS_CHANGES_SCHEMA.empty_table())

    def lake_connection() -> duckdb.DuckDBPyConnection:
        connection = duckdb.connect()
        connection.execute("LOAD delta")
        return connection

    monkeypatch.setattr(storage, "create_duckdb_connection", lake_connection)
    secrets = {"pii_encryption_key": Fernet.generate_key().decode(), "pan_hmac_key": "k" * 32}
    monkeypatch.setattr(consume.Variable, "get", staticmethod(lambda name: secrets[name]))

    state = {"messages": [], "dead_letters": [], "commits": [], "secrets": secrets, "uris": uris}

    def read_batch(consumer: object, topic: str, max_messages: int, timeout: float) -> tuple[list, dict]:
        offsets = [item.offset for item in state["messages"]]
        return list(state["messages"]), {0: PartitionRange(0, min(offsets), max(offsets) + 1, max(offsets) + 1)}

    monkeypatch.setattr(consume.broker, "create_consumer", lambda group_id=None: FakeConsumer())
    monkeypatch.setattr(consume.broker, "read_batch", read_batch)
    monkeypatch.setattr(consume.broker, "commit", lambda consumer, topic, ranges: state["commits"].append({p: r.next for p, r in ranges.items()}))
    monkeypatch.setattr(consume.broker, "create_producer", lambda: None)
    monkeypatch.setattr(consume.broker, "send_all", lambda producer, topic, messages: state["dead_letters"].extend(messages))
    return state


def test_ingest_users_writes_masked_changes_and_dead_letters_bad_messages(stream_lake: dict) -> None:
    stream_lake["messages"] = [
        message("users", 0, OP_CREATE, {"user": 3}, USER_RECORD),
        message("users", 1, OP_UPDATE, {"user": 1}, {**USER_RECORD, "Yearly Income - Person": "$120000"}),
        message("users", 2, OP_UPDATE, {"user": 99}, USER_RECORD),  # K2: sửa user chưa có
        KafkaMessage(USERS_TOPIC, 0, 3, b"4", b"{oops"),  # K1: không phải JSON
    ]

    result = consume.ingest_events("users", "batch-1")

    assert (result["read"], result["written"], result["inserts"], result["updates"], result["rejected"]) == (4, 2, 1, 1, 2)
    changes = DeltaTable(stream_lake["uris"]["users_changes"]).to_pyarrow_table().sort_by("_kafka_offset").to_pylist()
    assert [(row["user"], row["_op"], row["yearly_income_person"]) for row in changes] == [(3, "c", "$85000"), (1, "u", "$120000")]
    assert not {"person", "address", "latitude", "longitude", "birth_month"} & set(changes[0])  # PII không vào bronze
    pii = DeltaTable(stream_lake["uris"]["users_pii_changes"]).to_pyarrow_table().to_pylist()
    fernet = Fernet(stream_lake["secrets"]["pii_encryption_key"])
    assert {fernet.decrypt(row["person"].encode()).decode() for row in pii} == {"Linh Nguyen"}
    assert sorted(json.loads(value)["rule_id"] for _, value in stream_lake["dead_letters"]) == ["K1", "K2"]
    assert stream_lake["commits"] == [{0: 4}]
    audit = DeltaTable(stream_lake["uris"]["stream_audit"]).to_pyarrow_table().to_pylist()
    assert [(row["events_read"], row["events_written"], row["inserts_written"], row["updates_written"], row["events_rejected"]) for row in audit] == [(4, 2, 1, 1, 2)]


def test_ingest_users_reread_after_crash_does_not_duplicate_or_reject(stream_lake: dict) -> None:
    stream_lake["messages"] = [message("users", 0, OP_CREATE, {"user": 3}, USER_RECORD)]
    consume.ingest_events("users", "batch-1")

    # offset chưa commit (giả sử lỗi sau khi ghi): lượt sau đọc lại đúng message đó
    result = consume.ingest_events("users", "batch-2")

    assert (result["written"], result["rejected"]) == (1, 0)
    assert DeltaTable(stream_lake["uris"]["users_changes"]).to_pyarrow_table().num_rows == 1
    assert stream_lake["dead_letters"] == []


def test_ingest_without_messages_writes_nothing(stream_lake: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(consume.broker, "read_batch", lambda consumer, topic, max_messages, timeout: ([], {}))

    result = consume.ingest_events("users", "batch-1")

    assert result["read"] == 0
    assert not DeltaTable.is_deltatable(stream_lake["uris"]["stream_audit"])
    assert stream_lake["commits"] == []


def test_latency_counts_each_transaction_from_send_to_first_publish_that_shows_it() -> None:
    from src.stream.bench import latency_stats

    sent = [(10.0, 4), (20.0, 6)]  # 4 giao dịch gửi lúc 10s, 2 giao dịch lúc 20s
    publishes = [(15.0, 3), (40.0, 6)]  # gold lúc 15s có 3 giao dịch mới, lúc 40s có đủ 6

    stats = latency_stats(sent, publishes)

    # 3 giao dịch trễ 5s, giao dịch thứ 4 trễ 30s, 2 giao dịch sau trễ 20s
    assert (stats["events"], stats["visible"]) == (6, 6)
    assert stats["mean"] == pytest.approx((3 * 5 + 30 + 2 * 20) / 6)
    assert (stats["p50"], stats["p95"], stats["max"]) == (5.0, 30.0, 30.0)  # [5, 5, 5, 20, 20, 30]


def test_latency_ignores_transactions_not_yet_on_gold() -> None:
    from src.stream.bench import latency_stats

    stats = latency_stats([(10.0, 5)], [(12.0, 2)])

    assert (stats["events"], stats["visible"], stats["max"]) == (5, 2, 2.0)


def test_load_only_uses_cards_open_on_the_simulated_day() -> None:
    from src.stream.produce import card_is_open

    card = {"Acct Open Date": "03/2018", "Expires": "02/2020"}

    assert card_is_open(card, date(2020, 2, 29))
    assert not card_is_open(card, date(2020, 3, 1))
    assert not card_is_open(card, date(2018, 2, 28))
