"""Nạp sự kiện thay đổi (B3): đọc một lô message Kafka, kiểm tra và che dữ liệu như B1, ghi bảng ``*_changes`` (Delta, chỉ ghi nối),
chuyển message lỗi sang dead letter, ghi nhật ký lô (lake/ops/stream_audit) rồi mới commit offset."""

import argparse
import csv
import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

import duckdb

import pandas as pd
import pyarrow as pa
from airflow.sdk import Variable
from cryptography.fernet import Fernet
from deltalake import DeltaTable, write_deltalake

from src.elt.extract import card, transaction, user
from src.elt.load import storage
from src.elt.load.config import (
    CARDS_CHANGES_SCHEMA, CARDS_CHANGES_URI, CARDS_COLUMNS, CARDS_URI, CHANGE_KEYS, CVV_COLUMN, LAKE_CONN_ID, PII_CONN_ID, PROJECT_DIR, SOURCES,
    STREAM, STREAM_AUDIT_SCHEMA, STREAM_AUDIT_URI, TRANSACTION_COLUMN_NAMES, TRANSACTIONS_CHANGES_SCHEMA, TRANSACTIONS_CHANGES_URI,
    USER_POSITION_COLUMN, USERS_CHANGES_SCHEMA, USERS_CHANGES_URI, USERS_COLUMN_NAMES, USERS_PII_CHANGES_SCHEMA, USERS_PII_CHANGES_URI,
    USERS_PII_FIELDS, USERS_PUBLIC_FIELDS, USERS_URI, get_storage_options, new_batch_id, setup_logging, utc_now,
)
from src.elt.load.quality import LEVEL_ERROR, LEVEL_WARN, DataQualityReport, read_ops_table, records_to_arrow
from src.stream import broker
from src.stream.events import OP_CREATE, OP_UPDATE, PARENT_MISSING, Event, EventError, parse_event, reference_problems

log = logging.getLogger("stream")

SOURCES_ORDER: list[str] = ["users", "cards", "transactions"]  # thẻ mới cần user đã nạp, giao dịch mới cần thẻ đã nạp
STEPS: list[str] = ["batch", *SOURCES_ORDER, "status"]
MCC_SEED_FILE = PROJECT_DIR / "src" / "elt" / "transform" / "seeds" / "dim_mcc.csv"
AUDIT_KEYS: list[str] = ["batch_id", "topic", "partition"]
STATUS_SUCCESS: str = "success"
STATUS_FAILED: str = "failed"
MAX_ERROR_LENGTH: int = 1000
PAN_LIKE_PATTERN: str = r"\d{15,16}"
OBJECT_NAMES: dict[str, str] = {"users": "users_changes", "cards": "cards_changes", "transactions": "cc_transactions_changes"}
CHANGE_URIS: dict[str, str] = {"users": USERS_CHANGES_URI, "cards": CARDS_CHANGES_URI, "transactions": TRANSACTIONS_CHANGES_URI}
# Thẻ của user mới, giao dịch của thẻ mới có thể đến trước bản ghi cha (khác topic, Kafka không giữ thứ tự giữa các topic):
# chờ tối đa chừng này rồi mới coi là sai khoá (K2)
PARENT_GRACE: timedelta = timedelta(minutes=STREAM["parent_grace_minutes"])
K3_EXPECTED: str = "bảng *_changes không có CVV, PAN gốc (dãy 15–16 số), cột PII trực tiếp"

# Bảng thay đổi (URI, schema, Connection): dbt đọc cả khi chưa có sự kiện nào nên phải có sẵn bảng rỗng
CHANGE_TABLES: list[tuple[str, pa.Schema, str]] = [
    (USERS_CHANGES_URI, USERS_CHANGES_SCHEMA, LAKE_CONN_ID),
    (USERS_PII_CHANGES_URI, USERS_PII_CHANGES_SCHEMA, PII_CONN_ID),
    (CARDS_CHANGES_URI, CARDS_CHANGES_SCHEMA, LAKE_CONN_ID),
    (TRANSACTIONS_CHANGES_URI, TRANSACTIONS_CHANGES_SCHEMA, LAKE_CONN_ID),
    (STREAM_AUDIT_URI, STREAM_AUDIT_SCHEMA, LAKE_CONN_ID),
]

EXISTING_USERS_SQL: str = f"""
    SELECT "user"::BIGINT FROM delta_scan('{USERS_URI}')
    UNION SELECT "user"::BIGINT FROM delta_scan('{USERS_CHANGES_URI}')
"""
EXISTING_CARDS_SQL: str = f"""
    SELECT "user"::BIGINT, card_index::BIGINT FROM delta_scan('{CARDS_URI}')
    UNION SELECT "user"::BIGINT, card_index::BIGINT FROM delta_scan('{CARDS_CHANGES_URI}')
"""
# Thời điểm nạp mới nhất của mỗi bảng thay đổi (lake) và của silver (warehouse): lake mới hơn thì còn thay đổi chưa lên silver, gold
LAKE_WATERMARK_SQL: str = f"""
    SELECT 'users', max(_ingested_at) FROM delta_scan('{USERS_CHANGES_URI}')
    UNION ALL SELECT 'cards', max(_ingested_at) FROM delta_scan('{CARDS_CHANGES_URI}')
    UNION ALL SELECT 'transactions', max(_ingested_at) FROM delta_scan('{TRANSACTIONS_CHANGES_URI}')
"""
WAREHOUSE_WATERMARK_SQL: str = """
    SELECT 'users', max(loaded_at) FROM warehouse.silver.dim_user
    UNION ALL SELECT 'cards', max(loaded_at) FROM warehouse.silver.dim_card
    UNION ALL SELECT 'transactions', max(loaded_at) FILTER (WHERE from_kafka) FROM warehouse.silver.fct_transactions
"""
# Offset đã có trong bảng thay đổi (lượt trước ghi xong nhưng chưa kịp commit offset)
WRITTEN_OFFSETS_SQL: str = """
    SELECT _kafka_partition, _kafka_offset FROM delta_scan('{uri}') WHERE _kafka_topic = $topic AND _kafka_offset >= $offset_from
"""
# KR1: số offset của lô có trong bảng thay đổi
LOADED_OFFSETS_SQL: str = """
    SELECT count(*) FROM delta_scan('{uri}')
    WHERE _kafka_topic = $topic AND _kafka_partition = $partition AND _kafka_offset BETWEEN $offset_from AND $offset_to
"""


@dataclass
class StreamAuditRecord:
    """Một dòng ops.stream_audit: kết quả nạp một partition trong một lô."""

    batch_id: str
    topic: str
    partition: int
    offset_from: int
    offset_to: int
    events_read: int
    events_written: int
    inserts_written: int
    updates_written: int
    events_rejected: int
    max_event_ts: datetime | None
    lag_after: int
    started_at: datetime
    ended_at: datetime
    status: str
    error_msg: str


@dataclass
class Rejected:
    """Message bị loại, gửi sang dead letter."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    rule_id: str
    reason: str


@dataclass
class LoadResult:
    """Kết quả nạp một topic trong một lô."""

    source: str
    read: int = 0
    written: int = 0
    inserts: int = 0
    updates: int = 0
    rejected: int = 0
    held: int = 0


def ensure_change_tables() -> list[str]:
    """Tạo các bảng ``*_changes`` và ``ops/stream_audit`` rỗng nếu chưa có.

    Returns:
        URI các bảng vừa tạo.
    """
    created = []
    for uri, schema, conn_id in CHANGE_TABLES:
        options = get_storage_options(conn_id)
        if not DeltaTable.is_deltatable(uri, storage_options=options):
            write_deltalake(uri, schema.empty_table(), mode="append", storage_options=options)
            created.append(uri)
    if created:
        log.info("Đã tạo bảng rỗng %s", created)
    return created


def kafka_columns(events: list[Event], batch_id: str, ingested_at: datetime) -> dict[str, list]:
    """Các cột metadata của bảng thay đổi: vị trí trong Kafka, loại thay đổi, thời điểm phát sinh, lần nạp.

    Args:
        events: Sự kiện sẽ ghi.
        batch_id: Mã lần chạy.
        ingested_at: Thời điểm ghi.

    Returns:
        Tên cột → giá trị.
    """
    return {
        "_kafka_topic": [event.topic for event in events],
        "_kafka_partition": [event.partition for event in events],
        "_kafka_offset": [event.offset for event in events],
        "_op": [event.op for event in events],
        "_event_ts": [event.event_ts.astimezone(timezone.utc) for event in events],
        "_batch_id": [batch_id] * len(events),
        "_ingested_at": [ingested_at] * len(events),
    }


def forbidden_values(frame: pd.DataFrame, forbidden_columns: set[str]) -> list[str]:
    """K3: cột cấm và giá trị giống PAN (dãy 15–16 số) trong bảng sắp ghi.

    Args:
        frame: Bảng sắp ghi.
        forbidden_columns: Tên cột không được có (chữ thường).

    Returns:
        Các vấn đề tìm thấy.
    """
    problems = []
    for column in frame.columns:
        if column.lower() in forbidden_columns:
            problems.append(f"cột {column}")
    for column in frame.select_dtypes(include=["object", "string"]).columns:
        pan_like = int(frame[column].astype(str).str.fullmatch(PAN_LIKE_PATTERN).sum())
        if pan_like:
            problems.append(f"{column}: {pan_like} giá trị 15–16 số")
    return problems


# ---------- Từng nguồn: kiểm tra định dạng (K1), khoá (K2), che dữ liệu, ghi ----------

def users_key(event: Event) -> tuple:
    return (int(event.key[USER_POSITION_COLUMN]),)


def cards_key(event: Event) -> tuple:
    return (int(event.key["User"]), int(event.key["CARD INDEX"]))


def transactions_parent(event: Event) -> tuple:
    return (int(event.key["User"]), int(event.key["Card"]))


def users_raw_frame(events: list[Event]) -> pd.DataFrame:
    """Bản ghi users dạng chuỗi gốc như ``user.build_raw_frame``, cột ``user`` lấy từ khoá của sự kiện.

    Args:
        events: Sự kiện users.

    Returns:
        DataFrame có cột ``user`` và mọi trường nguồn.
    """
    raw = pd.DataFrame([event.data for event in events], columns=SOURCES["users"]["fields"], dtype="object")
    raw = raw.astype(object).where(raw.notna(), None)
    raw.insert(0, USER_POSITION_COLUMN, [users_key(event)[0] for event in events])
    return raw


def check_users(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    raw = users_raw_frame(events)
    return user.row_problems([event.data for event in events], user.select_columns(raw, USERS_PUBLIC_FIELDS))


def check_cards(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    return card.row_problems([event.data for event in events])


def check_transactions(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    return transaction.row_problems(connection, [event.data for event in events])


def users_references(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    existing = {tuple(row) for row in connection.sql(EXISTING_USERS_SQL).fetchall()}
    return reference_problems(events, users_key, existing, unique=True)


def cards_references(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    users = {tuple(row) for row in connection.sql(EXISTING_USERS_SQL).fetchall()}
    existing = {tuple(row) for row in connection.sql(EXISTING_CARDS_SQL).fetchall()}
    return reference_problems(events, cards_key, existing, unique=True, parent_of=lambda event: (int(event.key["User"]),), parents=users)


def read_mcc_codes() -> set[str]:
    """Mã MCC có trong seed ``dim_mcc`` (giao dịch có MCC lạ sẽ làm hỏng rule SM1 của silver).

    Returns:
        Tập mã MCC dạng chuỗi.
    """
    with MCC_SEED_FILE.open(encoding="utf-8") as file:
        return {row["mcc"] for row in csv.DictReader(file)}


def transactions_references(events: list[Event], connection: duckdb.DuckDBPyConnection) -> list[str | None]:
    cards = {tuple(row) for row in connection.sql(EXISTING_CARDS_SQL).fetchall()}
    mcc_codes = read_mcc_codes()

    def known_mcc(event: Event) -> str | None:
        return None if event.data.get("MCC") in mcc_codes else f"MCC {event.data.get('MCC')!r} không có trong dim_mcc"

    return reference_problems(events, transactions_parent, set(), unique=False, parent_of=transactions_parent, parents=cards, allowed=known_mcc)


def write_users(events: list[Event], batch_id: str, ingested_at: datetime) -> None:
    raw = users_raw_frame(events)
    metadata = kafka_columns(events, batch_id, ingested_at)
    users = user.select_columns(raw, USERS_PUBLIC_FIELDS)  # bỏ PII trực tiếp, như B1
    pii = user.build_pii_frame(raw, Fernet(Variable.get("pii_encryption_key")))
    problems = forbidden_values(users, {USERS_COLUMN_NAMES[name].lower() for name in USERS_PII_FIELDS})
    if problems:
        raise SecurityError(f"users_changes còn dữ liệu nhạy cảm: {problems}")
    storage.insert_new_rows(USERS_CHANGES_URI, pa.Table.from_pandas(users.assign(**metadata), schema=USERS_CHANGES_SCHEMA, preserve_index=False), CHANGE_KEYS)
    pii_table = pa.Table.from_pandas(pii.assign(**metadata), schema=USERS_PII_CHANGES_SCHEMA, preserve_index=False)
    storage.insert_new_rows(USERS_PII_CHANGES_URI, pii_table, CHANGE_KEYS, conn_id=PII_CONN_ID)


def write_cards(events: list[Event], batch_id: str, ingested_at: datetime) -> None:
    raw = pd.DataFrame([event.data for event in events], columns=CARDS_COLUMNS, dtype="object")
    raw = raw.drop(columns=[CVV_COLUMN])  # bỏ CVV khỏi bộ nhớ, không ghi ở đâu
    cards = card.build_cards_frame(raw, Variable.get("pan_hmac_key")).reset_index(drop=True)
    problems = forbidden_values(cards, card.FORBIDDEN_COLUMNS)
    if problems:
        raise SecurityError(f"cards_changes còn dữ liệu thẻ gốc: {problems}")
    table = pa.Table.from_pandas(cards.assign(**kafka_columns(events, batch_id, ingested_at)), schema=CARDS_CHANGES_SCHEMA, preserve_index=False)
    storage.insert_new_rows(CARDS_CHANGES_URI, table, CHANGE_KEYS)


def write_transactions(events: list[Event], batch_id: str, ingested_at: datetime) -> None:
    rows = {}
    for source_name, target_name in TRANSACTION_COLUMN_NAMES.items():
        rows[target_name] = [event.data.get(source_name) or None for event in events]  # ô trống thành NULL như khi đọc CSV
    frame = pd.DataFrame(rows, dtype="object")
    table = pa.Table.from_pandas(frame.assign(**kafka_columns(events, batch_id, ingested_at)), schema=TRANSACTIONS_CHANGES_SCHEMA, preserve_index=False)
    storage.insert_new_rows(TRANSACTIONS_CHANGES_URI, table, CHANGE_KEYS)


@dataclass
class SourceHandler:
    """Cách kiểm tra và ghi của một nguồn."""

    check_format: Callable[[list[Event], duckdb.DuckDBPyConnection], list[str | None]]
    check_references: Callable[[list[Event], duckdb.DuckDBPyConnection], list[str | None]]
    write: Callable[[list[Event], str, datetime], None]


HANDLERS: dict[str, SourceHandler] = {
    "users": SourceHandler(check_users, users_references, write_users),
    "cards": SourceHandler(check_cards, cards_references, write_cards),
    "transactions": SourceHandler(check_transactions, transactions_references, write_transactions),
}


class SecurityError(Exception):
    """K3: bảng sắp ghi còn dữ liệu nhạy cảm: dừng, không ghi, không commit offset."""


def split(events: list[Event], problems: list[str | None], rule_id: str, rejected: list[Rejected], raw_by_offset: dict) -> list[Event]:
    """Tách sự kiện đạt và bị loại theo kết quả kiểm tra.

    Args:
        events: Sự kiện vừa kiểm tra.
        problems: Lý do bị loại của từng sự kiện (None nếu đạt).
        rule_id: Rule đã kiểm tra.
        rejected: Danh sách bị loại (thêm vào).
        raw_by_offset: (partition, offset) → message thô.

    Returns:
        Sự kiện đạt.
    """
    passed = []
    for event, problem in zip(events, problems):
        if problem is None:
            passed.append(event)
        else:
            message = raw_by_offset[(event.partition, event.offset)]
            rejected.append(Rejected(event.topic, event.partition, event.offset, message.key, message.value, rule_id, problem))
    return passed


def send_dead_letters(rejected: list[Rejected]) -> None:
    """Gửi message bị loại sang topic dead letter kèm lý do; không ghi xuống lake vì message thô còn PAN, CVV, PII.

    Args:
        rejected: Message bị loại.
    """
    if not rejected:
        return
    messages = []
    for item in rejected:
        body = {
            "source_topic": item.topic, "source_partition": item.partition, "source_offset": item.offset,
            "rule_id": item.rule_id, "reason": item.reason, "rejected_at": utc_now().isoformat(),
            "original_value": (item.value or b"").decode(errors="replace"),
        }
        messages.append((item.key, json.dumps(body, ensure_ascii=False)))
    broker.send_all(broker.create_producer(), STREAM["dead_letter_topic"], messages)
    log.warning("Đã gửi %s message lỗi sang %s", len(rejected), STREAM["dead_letter_topic"])


def audit_records(result: LoadResult, batch_id: str, ranges: dict, accepted: list[Event], rejected: list[Rejected],
                  started_at: datetime, status: str, error_msg: str) -> list[StreamAuditRecord]:
    """Nhật ký lô theo từng partition đã đọc.

    Args:
        result: Kết quả nạp topic.
        batch_id: Mã lần chạy.
        ranges: Partition → đoạn offset của lô.
        accepted: Sự kiện đã ghi.
        rejected: Message bị loại.
        started_at: Thời điểm bắt đầu.
        status: ``success`` hoặc ``failed``.
        error_msg: Lỗi nếu có.

    Returns:
        Các dòng nhật ký.
    """
    topic = STREAM["topics"][result.source]
    records = []
    for current in ranges.values():
        if current.next <= current.start:
            continue
        mine = [event for event in accepted if event.partition == current.partition]
        timestamps = [event.event_ts for event in mine]
        records.append(StreamAuditRecord(
            batch_id=batch_id, topic=topic, partition=current.partition,
            offset_from=current.start, offset_to=current.next - 1,
            events_read=current.next - current.start,
            events_written=len(mine) if status == STATUS_SUCCESS else 0,
            inserts_written=sum(event.op == OP_CREATE for event in mine) if status == STATUS_SUCCESS else 0,
            updates_written=sum(event.op == OP_UPDATE for event in mine) if status == STATUS_SUCCESS else 0,
            events_rejected=sum(item.partition == current.partition for item in rejected),
            max_event_ts=max(timestamps) if timestamps else None,
            lag_after=current.high - current.next,
            started_at=started_at, ended_at=utc_now(), status=status, error_msg=error_msg[:MAX_ERROR_LENGTH],
        ))
    return records


def hold_late_children(events: list[Event], problems: list[str | None], ranges: dict) -> dict[int, int]:
    """Tìm sự kiện thiếu bản ghi cha nhưng còn trong thời gian chờ: cắt lô của partition đó ngay trước sự kiện này, lượt sau đọc lại.

    Cắt cả phần sau trong partition để giữ đúng thứ tự offset khi commit.

    Args:
        events: Sự kiện đã kiểm tra khoá, theo thứ tự đọc.
        problems: Lý do bị loại của từng sự kiện (None nếu đạt).
        ranges: Partition → đoạn offset của lô (``next`` bị lùi lại tại chỗ cắt).

    Returns:
        Partition → offset đầu tiên bị giữ lại.
    """
    now = utc_now()
    held_from: dict[int, int] = {}
    for event, problem in zip(events, problems):
        if problem and problem.startswith(PARENT_MISSING) and now - event.event_ts < PARENT_GRACE:
            held_from[event.partition] = min(held_from.get(event.partition, event.offset), event.offset)
    for partition, offset in held_from.items():
        ranges[partition].next = offset
    return held_from


def before_cut(items: list, held_from: dict[int, int]) -> list:
    """Giữ các phần tử (sự kiện, message bị loại) nằm trước chỗ cắt của partition.

    Args:
        items: Phần tử có thuộc tính ``partition`` và ``offset``.
        held_from: Partition → offset đầu tiên bị giữ lại.

    Returns:
        Phần tử còn lại.
    """
    return [item for item in items if item.offset < held_from.get(item.partition, item.offset + 1)]


def written_offsets(connection: duckdb.DuckDBPyConnection, source: str, ranges: dict) -> set[tuple[int, int]]:
    """(partition, offset) của lô đã có trong bảng thay đổi: lượt trước đã ghi nhưng lỗi trước khi commit offset.

    Các sự kiện này tính là đã ghi, không kiểm tra khoá lại (nếu không, sự kiện thêm sẽ bị coi là thêm bản ghi đã có).

    Args:
        connection: Kết nối DuckDB đọc được lake.
        source: Nguồn đang nạp.
        ranges: Partition → đoạn offset của lô.

    Returns:
        Tập (partition, offset).
    """
    starts = [current.start for current in ranges.values() if current.next > current.start]
    if not starts:
        return set()
    parameters = {"topic": STREAM["topics"][source], "offset_from": min(starts)}
    rows = connection.execute(WRITTEN_OFFSETS_SQL.format(uri=CHANGE_URIS[source]), parameters).fetchall()
    return {(int(partition), int(offset)) for partition, offset in rows}


def ingest_events(source: str, batch_id: str | None = None) -> dict:
    """Nạp một lô sự kiện của một nguồn: đọc → kiểm tra (K1 định dạng, K2 khoá) → che dữ liệu, K3 → ghi ``*_changes`` → dead letter → nhật ký → commit offset.

    Lô không có message thì không ghi gì vào lake. Lỗi giữa chừng thì không commit offset: lượt sau đọc lại, bảng thay đổi chỉ thêm offset chưa có nên không sinh dòng trùng.

    Args:
        source: ``users``, ``cards`` hoặc ``transactions``.
        batch_id: Mã lần chạy; tự sinh nếu None.

    Returns:
        Số message đọc, ghi, thêm, sửa, bị loại, giữ lại chờ bản ghi cha.

    Raises:
        DQError: Khi bảng sắp ghi còn dữ liệu nhạy cảm (K3) hoặc rule mức error khác không đạt.
    """
    batch_id = batch_id or new_batch_id()
    topic = STREAM["topics"][source]
    handler = HANDLERS[source]
    result = LoadResult(source)
    started_at = utc_now()
    consumer = broker.create_consumer()
    try:
        messages, ranges = broker.read_batch(consumer, topic, STREAM["max_messages_per_topic"], STREAM["poll_timeout_seconds"])
        if not messages:
            log.info("[%s] không có sự kiện mới", topic)
            return asdict(result)

        rejected: list[Rejected] = []
        accepted: list[Event] = []
        try:
            raw_by_offset = {}
            parsed = []
            for message in messages:
                raw_by_offset[(message.partition, message.offset)] = message
                try:
                    parsed.append(parse_event(source, message.topic, message.partition, message.offset, message.key, message.value))
                except EventError as error:
                    rejected.append(Rejected(message.topic, message.partition, message.offset, message.key, message.value, "K1", str(error)))

            connection = storage.create_duckdb_connection()
            done = written_offsets(connection, source, ranges)
            rewritten = [event for event in parsed if (event.partition, event.offset) in done]
            if rewritten:
                log.warning("[%s] %s sự kiện đã ghi ở lượt trước (chưa commit offset), không kiểm tra lại", topic, len(rewritten))
            parsed = [event for event in parsed if (event.partition, event.offset) not in done]
            valid = split(parsed, handler.check_format(parsed, connection), "K1", rejected, raw_by_offset) if parsed else []
            problems = handler.check_references(valid, connection) if valid else []
            held_from = hold_late_children(valid, problems, ranges)
            if held_from:
                result.held = len(messages) - len(before_cut(messages, held_from))
                log.warning("[%s] giữ lại %s message chờ bản ghi cha, từ offset %s", topic, result.held, held_from)
                valid = before_cut(valid, held_from)
                rejected = before_cut(rejected, held_from)
                rewritten = before_cut(rewritten, held_from)
                problems = handler.check_references(valid, connection) if valid else []
            accepted = rewritten + split(valid, problems, "K2", rejected, raw_by_offset)
            if accepted:
                handler.write(accepted, batch_id, utc_now())
            send_dead_letters(rejected)
        except Exception as error:
            records = audit_records(result, batch_id, ranges, accepted, rejected, started_at, STATUS_FAILED, f"{type(error).__name__}: {error}")
            storage.upsert_table(STREAM_AUDIT_URI, records_to_arrow(records, STREAM_AUDIT_SCHEMA), AUDIT_KEYS)
            if isinstance(error, SecurityError):
                report = DataQualityReport(batch_id, OBJECT_NAMES[source])
                report.check("K3", LEVEL_ERROR, False, str(error), K3_EXPECTED)
                report.flush()  # ghi K3 không đạt rồi báo DQError: dừng luồng, không commit offset
            raise

        result.read = len(messages) - result.held
        records = audit_records(result, batch_id, ranges, accepted, rejected, started_at, STATUS_SUCCESS, "")
        storage.upsert_table(STREAM_AUDIT_URI, records_to_arrow(records, STREAM_AUDIT_SCHEMA), AUDIT_KEYS)
        report_rules(source, batch_id, result.read, rejected)
        broker.commit(consumer, topic, ranges)  # chỉ commit sau khi đã ghi bảng thay đổi, dead letter và nhật ký

        result.written = len(accepted)
        result.inserts = sum(event.op == OP_CREATE for event in accepted)
        result.updates = sum(event.op == OP_UPDATE for event in accepted)
        result.rejected = len(rejected)
        log.info(
            "[%s] đọc %s, ghi %s (thêm %s, sửa %s), loại %s, giữ lại %s",
            topic, result.read, result.written, result.inserts, result.updates, result.rejected, result.held,
        )
        return asdict(result)
    finally:
        consumer.close()


def report_rules(source: str, batch_id: str, read: int, rejected: list[Rejected]) -> None:
    """Ghi K1 (định dạng), K2 (khoá) của lô vào lake/ops/dq_results (mức warn vì message lỗi đã sang dead letter, không chặn luồng) và K3 đạt.

    K3 không đạt được ghi ngay trong ``ingest_events`` (dừng trước khi ghi).

    Args:
        source: Nguồn đã nạp.
        batch_id: Mã lần chạy.
        read: Số message đã đọc.
        rejected: Message bị loại.
    """
    report = DataQualityReport(batch_id, OBJECT_NAMES[source])
    rules = {
        "K1": "message đúng định dạng: JSON {op, event_ts, key, data}, op được phép, bản ghi đúng định dạng nguồn như U1, C1–C4, T1–T2",
        "K2": "thêm bản ghi chưa có, sửa bản ghi đã có; thẻ thuộc user có thật, giao dịch thuộc thẻ có thật, MCC có trong dim_mcc",
    }
    for rule_id, expected in rules.items():
        reasons = [item.reason for item in rejected if item.rule_id == rule_id]
        observed = f"{len(reasons)}/{read} message bị loại" + (f"; ví dụ: {reasons[0]}" if reasons else "")
        report.check(rule_id, LEVEL_WARN, not reasons, observed, expected)
    report.check("K3", LEVEL_ERROR, True, "không có cột cấm, không có giá trị giống PAN", K3_EXPECTED)
    report.flush()


def dq_stream(batch_id: str) -> None:
    """KR1: đối soát Kafka → bronze của lô: số message đọc = ghi + bị loại, và mọi offset đã ghi đều có trong bảng thay đổi.

    Args:
        batch_id: Mã lần chạy.

    Raises:
        DQError: Khi lệch.
    """
    audit = read_ops_table(STREAM_AUDIT_URI)
    report = DataQualityReport(batch_id, "stream")
    rows = audit[(audit["batch_id"] == batch_id) & (audit["status"] == STATUS_SUCCESS)] if not audit.empty else audit
    uris = {topic: [] for topic in STREAM["topics"].values()}
    uris[STREAM["topics"]["users"]] = [USERS_CHANGES_URI, USERS_PII_CHANGES_URI]
    uris[STREAM["topics"]["cards"]] = [CARDS_CHANGES_URI]
    uris[STREAM["topics"]["transactions"]] = [TRANSACTIONS_CHANGES_URI]

    connection = storage.create_duckdb_connection()
    problems = []
    for row in rows.itertuples():
        if row.events_read != row.events_written + row.events_rejected:
            problems.append(f"{row.topic}[{row.partition}] đọc {row.events_read} ≠ ghi {row.events_written} + loại {row.events_rejected}")
        parameters = {"topic": row.topic, "partition": int(row.partition), "offset_from": int(row.offset_from), "offset_to": int(row.offset_to)}
        for uri in uris[row.topic]:
            loaded = connection.execute(LOADED_OFFSETS_SQL.format(uri=uri), parameters).fetchone()[0]
            if loaded != row.events_written:
                problems.append(f"{uri.rsplit('/', 1)[-1]}[{row.partition}] có {loaded} offset ≠ ghi {row.events_written}")
    observed = f"{len(rows)} partition, {int(rows['events_read'].sum()) if len(rows) else 0} message" + (f"; lệch: {problems}" if problems else ", khớp")
    report.check("KR1", LEVEL_ERROR, not problems, observed, "Kafka → bronze: đọc = ghi + loại; mọi offset đã ghi có trong *_changes")
    report.flush()


def has_pending_changes() -> bool:
    """Còn thay đổi đã vào bảng ``*_changes`` mà chưa lên silver không (lượt này vừa nạp, hoặc lượt trước nạp xong nhưng dbt lỗi).

    So thời điểm nạp mới nhất của từng bảng thay đổi với ``loaded_at`` mới nhất của bảng silver tương ứng.

    Returns:
        True nếu cần dựng lại silver, gold.
    """
    connection = storage.create_duckdb_connection()
    lake = dict(connection.sql(LAKE_WATERMARK_SQL).fetchall())
    try:
        connection.execute(f"ATTACH '{Variable.get('warehouse_path')}' AS warehouse (READ_ONLY)")
        warehouse = dict(connection.sql(WAREHOUSE_WATERMARK_SQL).fetchall())
    except duckdb.Error as error:  # warehouse chưa có silver, hoặc silver dựng từ trước khi có loaded_at
        log.warning("Không đọc được mốc nạp của silver (%s): dựng lại silver, gold", error)
        return True
    pending = []
    for name, lake_time in lake.items():
        if lake_time is not None and (warehouse[name] is None or lake_time > warehouse[name]):
            pending.append(name)
    log.info("Mốc nạp lake=%s, silver=%s, cần dựng lại: %s", lake, warehouse, pending or "không")
    return bool(pending)


def run_batch(batch_id: str) -> bool:
    """Một lượt nạp của cc_stream trong một tiến trình: tạo topic nếu thiếu → users → cards → transactions → KR1.

    Thứ tự users → cards → transactions để thẻ mới thấy user mới, giao dịch mới thấy thẻ mới. Bảng ``*_changes`` rỗng do
    ``cc_elt`` tạo (``check_prerequisites``), nên không kiểm lại mỗi lượt.

    Args:
        batch_id: Mã lần chạy.

    Returns:
        True nếu cần dựng lại silver, gold (lượt này có ghi, hoặc lượt trước nạp xong nhưng dbt lỗi).

    Raises:
        DQError: Khi K3 hoặc KR1 không đạt.
    """
    broker.ensure_topics()
    results = [ingest_events(source, batch_id) for source in SOURCES_ORDER]
    if any(result["read"] for result in results):
        dq_stream(batch_id)
    return any(result["written"] for result in results) or has_pending_changes()


def print_status() -> None:
    """In lag của group cc_stream theo topic và 10 lô gần nhất trong ops/stream_audit."""
    consumer = broker.create_consumer()
    try:
        for topic in STREAM["topics"].values():
            _, ranges = broker.read_batch(consumer, topic, 0, 0)
            lag = sum(current.high - current.start for current in ranges.values())
            print(f"{topic:<18} còn {lag} message chưa nạp")
    finally:
        consumer.close()
    audit = read_ops_table(STREAM_AUDIT_URI)
    if not audit.empty:
        columns = ["batch_id", "topic", "partition", "events_read", "events_written", "inserts_written", "updates_written", "events_rejected", "status"]
        print(audit.sort_values("started_at").tail(10)[columns].to_string(index=False))


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.stream.consume {batch|users|cards|transactions|status} [--batch-id ID]``."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Nạp sự kiện Kafka vào bảng *_changes, đối soát lô, xem trạng thái")
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--batch-id")
    args = parser.parse_args()
    if args.step == "batch":
        print(f"Cần dựng lại silver, gold: {run_batch(args.batch_id or new_batch_id())}")
    elif args.step == "status":
        print_status()
    else:
        print(ingest_events(args.step, args.batch_id))


if __name__ == "__main__":
    main()
