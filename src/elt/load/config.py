"""Cấu hình dùng chung của ELT: sources.yml, Airflow Connection, đường dẫn, tên cột và schema Arrow của mọi bảng."""

import hashlib
import logging
import re
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import yaml
from airflow.sdk import Connection

PROJECT_DIR: Path = Path(__file__).resolve().parents[3]
SOURCES_FILE: Path = PROJECT_DIR / "configs" / "sources.yml"

LAKE_CONN_ID: str = "rustfs_lake"
PII_CONN_ID: str = "rustfs_pii"

LOG_FORMAT: str = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
MD5_CHUNK_BYTES: int = 1 << 20


def load_sources() -> dict:
    """Đọc mô tả nguồn dữ liệu (đường dẫn, cột, kiểu) từ configs/sources.yml.

    Returns:
        Nội dung sources.yml dạng dict.
    """
    with SOURCES_FILE.open(encoding="utf-8") as file:
        return yaml.safe_load(file)


SOURCES: dict = load_sources()


def setup_logging() -> None:
    """Cấu hình log ra stdout khi chạy module từ dòng lệnh."""
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, stream=sys.stdout)


def new_batch_id() -> str:
    """Sinh mã lần chạy (batch id) khi chạy từ dòng lệnh.

    Returns:
        Chuỗi dạng ``20261124T101500Z-1a2b3c``.
    """
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{timestamp}-{uuid.uuid4().hex[:6]}"


def utc_now() -> datetime:
    """Thời điểm hiện tại theo UTC, làm tròn tới giây.

    Returns:
        datetime có múi giờ UTC.
    """
    return datetime.now(timezone.utc).replace(microsecond=0)


def source_path(source_name: str) -> Path:
    """Đường dẫn tuyệt đối của file nguồn local.

    Args:
        source_name: Tên nguồn trong sources.yml (``users``, ``cards`` hoặc ``transactions``).

    Returns:
        Đường dẫn file trong repo.
    """
    return PROJECT_DIR / SOURCES[source_name]["path"]


def file_md5(path: Path) -> str:
    """Tính MD5 của một file local (mã băm: file đổi thì MD5 đổi).

    Args:
        path: Đường dẫn file.

    Returns:
        MD5 dạng hex.
    """
    digest = hashlib.md5()
    with path.open("rb") as file:
        chunk = file.read(MD5_CHUNK_BYTES)
        while chunk:
            digest.update(chunk)
            chunk = file.read(MD5_CHUNK_BYTES)
    return digest.hexdigest()


def get_storage_options(conn_id: str) -> dict[str, str]:
    """Storage options cho delta-rs lấy từ Airflow Connection kiểu aws.

    Args:
        conn_id: ``rustfs_lake`` hoặc ``rustfs_pii``.

    Returns:
        Dict endpoint, region và access key.
    """
    connection = Connection.get(conn_id)
    return {
        "AWS_ENDPOINT_URL": connection.extra_dejson["endpoint_url"],
        "AWS_REGION": connection.extra_dejson["region_name"],
        "AWS_ACCESS_KEY_ID": connection.login,
        "AWS_SECRET_ACCESS_KEY": connection.password,
    }


# ---------- Tên cột và schema Arrow (kiểu cột bắt buộc khi ghi) ----------
# Bronze giữ nguyên cột và giá trị nguồn, chỉ đổi tên sang snake_case vì Delta không nhận dấu cách và ,;{}()=.
# Ngoại lệ bảo mật: bỏ CVV, PAN thay bằng token, PII trực tiếp mã hoá sang bucket pii.

TIMESTAMP_TYPE: pa.DataType = pa.timestamp("us", tz="UTC")
USER_POSITION_COLUMN: str = "user"
CVV_COLUMN: str = "CVV"
PAN_COLUMN: str = "Card Number"
PAN_FIELDS: list[str] = ["pan_token", "pan_bin6", "pan_last4"]

METADATA_FIELDS: list[pa.Field] = [
    pa.field("_batch_id", pa.string()),
    pa.field("_source_checksum", pa.string()),
    pa.field("_ingested_at", TIMESTAMP_TYPE),
]


@dataclass
class BatchMetadata:
    """Giá trị 3 cột metadata (thông tin về lần nạp: mã lần chạy, MD5 nguồn, thời điểm ghi) có trên mọi bảng bronze và pii."""

    batch_id: str
    source_checksum: str
    ingested_at: datetime

    def as_columns(self) -> dict[str, object]:
        """Trả về dict tên cột → giá trị để gán vào DataFrame.

        Returns:
            Dict ``_batch_id``, ``_source_checksum``, ``_ingested_at``.
        """
        return {
            "_batch_id": self.batch_id,
            "_source_checksum": self.source_checksum,
            "_ingested_at": self.ingested_at,
        }


def to_snake_case(source_name: str) -> str:
    """Đổi tên cột nguồn sang snake_case.

    Args:
        source_name: Ví dụ ``Per Capita Income - Zipcode`` hoặc ``Errors_``.

    Returns:
        Ví dụ ``per_capita_income_zipcode`` hoặc ``errors``.
    """
    words = re.findall(r"[A-Za-z0-9]+", source_name)
    return "_".join(words).lower()


def build_column_names(source_names: list[str]) -> dict[str, str]:
    """Tên cột nguồn → tên cột bronze.

    Args:
        source_names: Tên cột nguồn theo thứ tự.

    Returns:
        Dict giữ nguyên thứ tự.
    """
    names = {}
    for source_name in source_names:
        names[source_name] = to_snake_case(source_name)
    return names


def build_string_fields(source_names: list[str]) -> list[pa.Field]:
    """Field Arrow kiểu chuỗi cho các cột nguồn (giữ nguyên giá trị gốc).

    Args:
        source_names: Tên cột nguồn.

    Returns:
        Danh sách field.
    """
    fields = []
    for source_name in source_names:
        fields.append(pa.field(to_snake_case(source_name), pa.string()))
    return fields


def build_cards_fields(source_names: list[str]) -> list[pa.Field]:
    """Field Arrow của bronze.cards: bỏ CVV, PAN thay bằng token + 6 số đầu + 4 số cuối tại đúng vị trí.

    Args:
        source_names: Cột của cards.csv.

    Returns:
        Danh sách field.
    """
    fields = []
    for source_name in source_names:
        if source_name == CVV_COLUMN:
            continue
        if source_name == PAN_COLUMN:
            for pan_field in PAN_FIELDS:
                fields.append(pa.field(pan_field, pa.string()))
        else:
            fields.append(pa.field(to_snake_case(source_name), pa.string()))
    return fields


USERS_FIELDS: list[str] = SOURCES["users"]["fields"]
USERS_PII_FIELDS: list[str] = SOURCES["users"]["pii_fields"]
USERS_PUBLIC_FIELDS: list[str] = [name for name in USERS_FIELDS if name not in USERS_PII_FIELDS]
USERS_COLUMN_NAMES: dict[str, str] = build_column_names(USERS_FIELDS)

USERS_SCHEMA: pa.Schema = pa.schema([
    pa.field(USER_POSITION_COLUMN, pa.int64()),
    *build_string_fields(USERS_PUBLIC_FIELDS),
    *METADATA_FIELDS,
])

USERS_PII_SCHEMA: pa.Schema = pa.schema([
    pa.field(USER_POSITION_COLUMN, pa.int64()),
    *build_string_fields(USERS_PII_FIELDS),
    *METADATA_FIELDS,
])

CARDS_COLUMNS: list[str] = SOURCES["cards"]["columns"]
CARDS_COLUMN_NAMES: dict[str, str] = build_column_names(CARDS_COLUMNS)
CARDS_SCHEMA: pa.Schema = pa.schema([*build_cards_fields(CARDS_COLUMNS), *METADATA_FIELDS])

TRANSACTION_COLUMNS: list[str] = SOURCES["transactions"]["columns"]
TRANSACTION_COLUMN_NAMES: dict[str, str] = build_column_names(TRANSACTION_COLUMNS)
TRANSACTIONS_SCHEMA: pa.Schema = pa.schema([*build_string_fields(TRANSACTION_COLUMNS), *METADATA_FIELDS])

# ---------- B3: bảng thay đổi từ Kafka (*_changes) và nhật ký lô ----------
# Cùng cột với bảng bronze gốc (đã che dữ liệu như B1), thay 3 cột metadata của lần nạp file bằng vị trí message trong Kafka và loại thay đổi

STREAM: dict = SOURCES["stream"]
CHANGE_KEYS: list[str] = ["_kafka_topic", "_kafka_partition", "_kafka_offset"]  # khoá chính: đọc lại message không sinh dòng trùng
KAFKA_METADATA_FIELDS: list[pa.Field] = [
    pa.field("_kafka_topic", pa.string()),
    pa.field("_kafka_partition", pa.int32()),
    pa.field("_kafka_offset", pa.int64()),
    pa.field("_op", pa.string()),
    pa.field("_event_ts", TIMESTAMP_TYPE),
    pa.field("_batch_id", pa.string()),
    pa.field("_ingested_at", TIMESTAMP_TYPE),
]

USERS_CHANGES_SCHEMA: pa.Schema = pa.schema([
    pa.field(USER_POSITION_COLUMN, pa.int64()),
    *build_string_fields(USERS_PUBLIC_FIELDS),
    *KAFKA_METADATA_FIELDS,
])

USERS_PII_CHANGES_SCHEMA: pa.Schema = pa.schema([
    pa.field(USER_POSITION_COLUMN, pa.int64()),
    *build_string_fields(USERS_PII_FIELDS),
    *KAFKA_METADATA_FIELDS,
])

CARDS_CHANGES_SCHEMA: pa.Schema = pa.schema([*build_cards_fields(CARDS_COLUMNS), *KAFKA_METADATA_FIELDS])
TRANSACTIONS_CHANGES_SCHEMA: pa.Schema = pa.schema([*build_string_fields(TRANSACTION_COLUMNS), *KAFKA_METADATA_FIELDS])

STREAM_AUDIT_SCHEMA: pa.Schema = pa.schema([
    pa.field("batch_id", pa.string()),
    pa.field("topic", pa.string()),
    pa.field("partition", pa.int32()),
    pa.field("offset_from", pa.int64()),
    pa.field("offset_to", pa.int64()),
    pa.field("events_read", pa.int64()),
    pa.field("events_written", pa.int64()),
    pa.field("inserts_written", pa.int64()),
    pa.field("updates_written", pa.int64()),
    pa.field("events_rejected", pa.int64()),
    pa.field("max_event_ts", TIMESTAMP_TYPE),
    pa.field("lag_after", pa.int64()),
    pa.field("started_at", TIMESTAMP_TYPE),
    pa.field("ended_at", TIMESTAMP_TYPE),
    pa.field("status", pa.string()),
    pa.field("error_msg", pa.string()),
])

INGESTION_AUDIT_SCHEMA: pa.Schema = pa.schema([
    pa.field("batch_id", pa.string()),
    pa.field("source_id", pa.string()),
    pa.field("source_checksum", pa.string()),
    pa.field("rows_read", pa.int64()),
    pa.field("rows_written", pa.int64()),
    pa.field("control_total", pa.decimal128(18, 2)),
    pa.field("started_at", TIMESTAMP_TYPE),
    pa.field("ended_at", TIMESTAMP_TYPE),
    pa.field("status", pa.string()),
    pa.field("error_msg", pa.string()),
])

DQ_RESULTS_SCHEMA: pa.Schema = pa.schema([
    pa.field("run_id", pa.string()),
    pa.field("rule_id", pa.string()),
    pa.field("batch_id", pa.string()),
    pa.field("object", pa.string()),
    pa.field("level", pa.string()),
    pa.field("status", pa.string()),
    pa.field("observed", pa.string()),
    pa.field("expected", pa.string()),
    pa.field("checked_at", TIMESTAMP_TYPE),
])

SOURCE_CHECKSUM_SCHEMA: pa.Schema = pa.schema([
    pa.field("source_id", pa.string()),
    pa.field("checked_at", TIMESTAMP_TYPE),
    pa.field("md5_checksum", pa.string()),
    pa.field("size_bytes", pa.int64()),
    pa.field("modified_time", TIMESTAMP_TYPE),
    pa.field("changed", pa.bool_()),
    pa.field("batch_id", pa.string()),
])


# ---------- URI các bảng ----------

LAKE_PREFIXES: dict[str, str] = SOURCES["lake"]

USERS_URI: str = f"{LAKE_PREFIXES['bronze']}/users"
USERS_PII_URI: str = f"{LAKE_PREFIXES['pii']}/users_pii"
CARDS_URI: str = f"{LAKE_PREFIXES['bronze']}/cards"
TRANSACTIONS_URI: str = f"{LAKE_PREFIXES['bronze']}/cc_transactions"
INGESTION_AUDIT_URI: str = f"{LAKE_PREFIXES['ops']}/ingestion_audit"
DQ_RESULTS_URI: str = f"{LAKE_PREFIXES['ops']}/dq_results"
SOURCE_CHECKSUM_URI: str = f"{LAKE_PREFIXES['ops']}/source_checksum"
USERS_CHANGES_URI: str = f"{LAKE_PREFIXES['bronze']}/users_changes"
USERS_PII_CHANGES_URI: str = f"{LAKE_PREFIXES['pii']}/users_pii_changes"
CARDS_CHANGES_URI: str = f"{LAKE_PREFIXES['bronze']}/cards_changes"
TRANSACTIONS_CHANGES_URI: str = f"{LAKE_PREFIXES['bronze']}/cc_transactions_changes"
STREAM_AUDIT_URI: str = f"{LAKE_PREFIXES['ops']}/stream_audit"

# Bảng do cc_maintenance gom file nhỏ và dọn file cũ: URI → Connection của bucket
LAKE_TABLES: dict[str, str] = {
    USERS_URI: LAKE_CONN_ID,
    CARDS_URI: LAKE_CONN_ID,
    TRANSACTIONS_URI: LAKE_CONN_ID,
    USERS_PII_URI: PII_CONN_ID,
    INGESTION_AUDIT_URI: LAKE_CONN_ID,
    DQ_RESULTS_URI: LAKE_CONN_ID,
    SOURCE_CHECKSUM_URI: LAKE_CONN_ID,
    USERS_CHANGES_URI: LAKE_CONN_ID,
    USERS_PII_CHANGES_URI: PII_CONN_ID,
    CARDS_CHANGES_URI: LAKE_CONN_ID,
    TRANSACTIONS_CHANGES_URI: LAKE_CONN_ID,
    STREAM_AUDIT_URI: LAKE_CONN_ID,
}
# Bảng cc_stream ghi mỗi lượt (mỗi lượt thêm một file nhỏ): cc_stream tự gom file nhỏ (storage.compact_small_files)
STREAM_TABLES: dict[str, str] = {
    uri: LAKE_TABLES[uri]
    for uri in [USERS_CHANGES_URI, USERS_PII_CHANGES_URI, CARDS_CHANGES_URI, TRANSACTIONS_CHANGES_URI,
                STREAM_AUDIT_URI, DQ_RESULTS_URI, INGESTION_AUDIT_URI]
}
