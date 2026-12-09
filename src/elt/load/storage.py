"""Lưu trữ: delta-rs (ghi và bảo trì bảng Delta) và DuckDB (đọc bảng Delta trên RustFS); dọn file log cũ."""

import logging
import time
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, WriterProperties, write_deltalake

from src.elt.load.config import LAKE_CONN_ID, LAKE_TABLES, PII_CONN_ID, get_storage_options

log = logging.getLogger("ingestion")

DEFAULT_MEMORY_LIMIT: str = "512MB"
DEFAULT_THREADS: int = 2
SPILL_DIRECTORY: str = "/tmp/duckdb_spill"
VACUUM_RETENTION_HOURS: int = 168  # giữ 7 ngày time travel
SMALL_FILE_BYTES: int = 32 * 1024 * 1024  # file nhỏ hơn mức này mới được gom; file đã đủ lớn không bị ghi lại
COMPACT_MIN_SMALL_FILES: int = 100  # bảng của cc_stream: đủ 100 file nhỏ thì gom (khoảng 50 phút ở nhịp 30 giây)
STREAM_VACUUM_RETENTION_HOURS: int = 1  # chỉ cc_stream đọc, ghi các bảng này và chạy tuần tự, nên giữ file cũ 1 giờ là đủ
SECONDS_PER_DAY: int = 86400
WRITER_PROPERTIES: WriterProperties = WriterProperties(compression="ZSTD")
BUCKET_SECRETS: list[tuple[str, str, str]] = [
    ("lake", LAKE_CONN_ID, "s3://lake"),
    ("pii", PII_CONN_ID, "s3://pii"),
]


def overwrite_table(uri: str, data: pa.Table | pa.RecordBatchReader, conn_id: str = LAKE_CONN_ID) -> int:
    """Ghi đè toàn bộ bảng trong một lần ghi (commit): người đọc chỉ thấy bảng cũ hoặc bảng mới, không thấy bảng ghi dở.

    Args:
        uri: URI bảng Delta.
        data: Bảng Arrow, hoặc luồng đọc từng lô (RecordBatchReader).
        conn_id: Connection của bucket đích.

    Returns:
        Version mới của bảng.
    """
    options = get_storage_options(conn_id)
    write_deltalake(uri, data, mode="overwrite", storage_options=options, writer_properties=WRITER_PROPERTIES)
    version = DeltaTable(uri, storage_options=options).version()
    log.info("Đã ghi %s version=%s", uri, version)
    return version


def upsert_table(uri: str, data: pa.Table, keys: list[str], conn_id: str = LAKE_CONN_ID) -> None:
    """Upsert (MERGE) vào bảng Delta theo khoá: dòng đã có khoá thì cập nhật, chưa có thì thêm. Chạy lại cùng dữ liệu không sinh dòng trùng.

    Args:
        uri: URI bảng Delta; chưa có thì tạo.
        data: Bảng Arrow cần upsert (dòng trùng khoá trong ``data`` chỉ giữ dòng cuối).
        keys: Các cột làm khoá.
        conn_id: Connection của bucket đích.
    """
    options = get_storage_options(conn_id)
    latest_rows = {}
    for row in data.to_pylist():
        latest_rows[tuple(row[key] for key in keys)] = row
    data = pa.Table.from_pylist(list(latest_rows.values()), schema=data.schema)

    if not DeltaTable.is_deltatable(uri, storage_options=options):
        write_deltalake(uri, data, mode="append", storage_options=options, writer_properties=WRITER_PROPERTIES)
        return
    table = DeltaTable(uri, storage_options=options)
    existing_columns = set(table.schema().to_arrow().names)
    if not set(data.schema.names) <= existing_columns:  # bảng tạo từ trước khi có cột mới: thêm cột trước, vì điều kiện merge có thể dùng cột đó
        write_deltalake(uri, data.slice(0, 0), mode="append", schema_mode="merge", storage_options=options, writer_properties=WRITER_PROPERTIES)
        table = DeltaTable(uri, storage_options=options)

    conditions = []
    for key in keys:
        conditions.append(f"t.{key} = s.{key}")
    merger = table.merge(source=data, predicate=" AND ".join(conditions), source_alias="s", target_alias="t")
    merger.when_matched_update_all().when_not_matched_insert_all().execute()


def insert_new_rows(uri: str, data: pa.Table, keys: list[str], conn_id: str = LAKE_CONN_ID) -> int:
    """Chỉ thêm các dòng có khoá chưa có trong bảng Delta (MERGE không cập nhật): đọc lại cùng message Kafka không sinh dòng trùng, không sửa dòng đã ghi.

    Args:
        uri: URI bảng Delta; chưa có thì tạo.
        data: Bảng Arrow cần thêm.
        keys: Các cột làm khoá (vị trí message trong Kafka).
        conn_id: Connection của bucket đích.

    Returns:
        Số dòng đã thêm.
    """
    options = get_storage_options(conn_id)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        write_deltalake(uri, data, mode="append", storage_options=options, writer_properties=WRITER_PROPERTIES)
        return data.num_rows
    conditions = []
    for key in keys:
        conditions.append(f"t.{key} = s.{key}")
    table = DeltaTable(uri, storage_options=options)
    merger = table.merge(source=data, predicate=" AND ".join(conditions), source_alias="s", target_alias="t", writer_properties=WRITER_PROPERTIES)
    metrics = merger.when_not_matched_insert_all().execute()
    log.info("Đã thêm %s/%s dòng vào %s", metrics["num_target_rows_inserted"], data.num_rows, uri)
    return int(metrics["num_target_rows_inserted"])


def open_lake_tables(tables: dict[str, str] | None = None) -> Iterator[tuple[str, DeltaTable]]:
    """Mở lần lượt các bảng Delta; bảng chưa có thì bỏ qua.

    Args:
        tables: URI → Connection của bucket; mặc định ``LAKE_TABLES``.

    Yields:
        (URI, bảng Delta).
    """
    for uri, conn_id in (LAKE_TABLES if tables is None else tables).items():
        options = get_storage_options(conn_id)
        if not DeltaTable.is_deltatable(uri, storage_options=options):
            log.warning("Chưa có bảng %s, bỏ qua", uri)
            continue
        yield uri, DeltaTable(uri, storage_options=options)


def compact_tables() -> int:
    """Gom các file Parquet nhỏ của mỗi bảng thành file lớn (một commit mới, dữ liệu không đổi).

    Returns:
        Số bảng đã xử lý.
    """
    count = 0
    for uri, table in open_lake_tables():
        metrics = table.optimize.compact(writer_properties=WRITER_PROPERTIES)
        log.info("compact %s: bỏ %s file, thêm %s file", uri, metrics["numFilesRemoved"], metrics["numFilesAdded"])
        count += 1
    return count


def vacuum_tables() -> int:
    """Xoá file không còn thuộc version nào trong 7 ngày gần nhất (file của lần ghi đè cũ, file mồ côi của lần ghi dở).

    Returns:
        Tổng số file đã xoá.
    """
    deleted = 0
    for uri, table in open_lake_tables():
        files = table.vacuum(retention_hours=VACUUM_RETENTION_HOURS, dry_run=False, enforce_retention_duration=True)
        log.info("vacuum %s: xoá %s file", uri, len(files))
        deleted += len(files)
    return deleted


def compact_small_files(tables: dict[str, str], min_files: int = COMPACT_MIN_SMALL_FILES) -> dict[str, int]:
    """Bảng nào có từ ``min_files`` file nhỏ trở lên thì gom lại và xoá file cũ (dữ liệu không đổi).

    Mỗi lượt cc_stream thêm một file nhỏ vào mỗi bảng nó ghi; để tích tụ thì đọc chậm dần
    (đo trên RustFS: 557 file đọc cả bảng 0,77 giây, gom còn 1 file thì 0,09 giây).

    Args:
        tables: URI → Connection của bucket.
        min_files: Số file nhỏ tối thiểu để gom.

    Returns:
        URI → số file nhỏ trước khi gom, chỉ gồm các bảng đã gom.
    """
    compacted = {}
    for uri, table in open_lake_tables(tables):
        small_files = sum(size < SMALL_FILE_BYTES for size in pa.table(table.get_add_actions(flatten=True))["size_bytes"].to_pylist())
        if small_files < min_files:
            continue
        table.optimize.compact(target_size=SMALL_FILE_BYTES, writer_properties=WRITER_PROPERTIES)
        table.vacuum(retention_hours=STREAM_VACUUM_RETENTION_HOURS, dry_run=False, enforce_retention_duration=False)
        log.info("gom %s file nhỏ của %s", small_files, uri)
        compacted[uri] = small_files
    return compacted


def delete_old_files(folder: Path, max_age_days: int) -> int:
    """Xoá file sửa lần cuối quá ``max_age_days`` ngày trong thư mục (đệ quy), rồi xoá thư mục con cũ đã rỗng.

    Args:
        folder: Thư mục gốc, ví dụ thư mục log của Airflow.
        max_age_days: Số ngày giữ lại.

    Returns:
        Số file đã xoá.
    """
    cutoff = time.time() - max_age_days * SECONDS_PER_DAY
    deleted = 0
    for path in sorted(folder.rglob("*"), reverse=True):  # đường dẫn con đứng trước thư mục chứa nó
        if path.is_file() and path.stat().st_mtime < cutoff:
            path.unlink()
            deleted += 1
        elif path.is_dir() and not any(path.iterdir()) and path.stat().st_mtime < cutoff:
            path.rmdir()
    log.info("Đã xoá %s file cũ hơn %s ngày trong %s", deleted, max_age_days, folder)
    return deleted


def create_duckdb_connection(memory_limit: str = DEFAULT_MEMORY_LIMIT, threads: int = DEFAULT_THREADS) -> duckdb.DuckDBPyConnection:
    """Tạo kết nối DuckDB có sẵn httpfs, delta và khoá truy cập S3 theo bucket.

    Args:
        memory_limit: Giới hạn RAM của DuckDB; phần dư tràn ra đĩa.
        threads: Số luồng.

    Returns:
        Kết nối DuckDB.
    """
    connection = duckdb.connect()
    connection.execute(f"SET memory_limit = '{memory_limit}'")
    connection.execute(f"SET threads = {threads}")
    connection.execute("SET preserve_insertion_order = false")
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute(f"SET temp_directory = '{SPILL_DIRECTORY}'")
    connection.execute("LOAD httpfs")
    connection.execute("LOAD delta")
    for secret_name, conn_id, scope in BUCKET_SECRETS:
        _create_s3_secret(connection, secret_name, conn_id, scope)
    return connection


def _create_s3_secret(connection: duckdb.DuckDBPyConnection, secret_name: str, conn_id: str, scope: str) -> None:
    options = get_storage_options(conn_id)
    endpoint = urlparse(options["AWS_ENDPOINT_URL"]).netloc
    connection.execute(
        f"""
        CREATE OR REPLACE SECRET {secret_name} (
            TYPE s3,
            KEY_ID '{options["AWS_ACCESS_KEY_ID"]}',
            SECRET '{options["AWS_SECRET_ACCESS_KEY"]}',
            ENDPOINT '{endpoint}',
            REGION '{options["AWS_REGION"]}',
            URL_STYLE 'path',
            USE_SSL false,
            SCOPE '{scope}'
        )
        """
    )
