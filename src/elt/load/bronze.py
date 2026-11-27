"""Nạp bronze: ghi 3 nguồn vào lakehouse (Delta trên RustFS) kèm nhật ký chạy, và các kiểm tra cần ghép nhiều bảng bronze (delta-rs, DuckDB)."""

import argparse
import logging
from collections.abc import Iterator
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable
from cryptography.fernet import Fernet

from src.elt.extract import card, transaction, user
from src.elt.load import storage
from src.elt.load.config import (
    CARDS_SCHEMA, CARDS_URI, DQ_RESULTS_URI, INGESTION_AUDIT_URI, LAKE_CONN_ID, PII_CONN_ID, SOURCES, TRANSACTIONS_SCHEMA,
    TRANSACTIONS_URI, USERS_PII_SCHEMA, USERS_PII_URI, USERS_SCHEMA, USERS_URI, BatchMetadata, file_md5, new_batch_id,
    setup_logging, source_path, utc_now,
)
from src.elt.load.quality import (
    LEVEL_ERROR, DataQualityReport, IngestionAudit, query_year_totals, read_ops_table, reconcile_years, record_source_checksum,
    sum_money,
)

log = logging.getLogger("ingestion")

BATCH_ROWS: int = SOURCES["transactions"]["batch_rows"]
SOURCE_NAMES: list[str] = ["users", "cards", "transactions"]
BUCKETS: list[tuple[str, str]] = [(LAKE_CONN_ID, "lake"), (PII_CONN_ID, "pii")]
MIN_HMAC_KEY_LENGTH: int = 32
STEPS: list[str] = ["prerequisites", "users", "cards", "transactions", "reconcile", "dq", "report", "changed"]

CARD_KEYS_SQL: str = f"SELECT \"user\"::BIGINT AS \"user\", card_index::BIGINT AS card FROM delta_scan('{CARDS_URI}')"

TRANSACTION_KEYS_SQL: str = f"SELECT DISTINCT \"user\"::BIGINT AS \"user\", card::BIGINT AS card FROM delta_scan('{TRANSACTIONS_URI}')"

CARD_COUNT_MISMATCH_SQL: str = f"""
    SELECT count(*)
    FROM (SELECT "user", num_credit_cards::INTEGER AS num_credit_cards FROM delta_scan('{USERS_URI}')) AS u
    LEFT JOIN (SELECT "user", count(*) AS card_count FROM ({CARD_KEYS_SQL}) GROUP BY 1) AS c USING ("user")
    WHERE u.num_credit_cards <> coalesce(c.card_count, 0)
"""

CARDS_WITHOUT_USER_SQL: str = f"SELECT count(*) FROM ({CARD_KEYS_SQL}) AS c ANTI JOIN delta_scan('{USERS_URI}') AS u USING (\"user\")"

TRANSACTION_KEYS_WITHOUT_CARD_SQL: str = f"SELECT count(*) FROM ({TRANSACTION_KEYS_SQL}) AS t ANTI JOIN ({CARD_KEYS_SQL}) AS c USING (\"user\", card)"

CARDS_WITHOUT_TRANSACTIONS_SQL: str = f"SELECT count(*) FROM ({CARD_KEYS_SQL}) AS c ANTI JOIN ({TRANSACTION_KEYS_SQL}) AS t USING (\"user\", card)"


def load_users(batch_id: str | None = None) -> dict:
    """Nạp users.json: extract (kiểm tra, tách PII, mã hoá) rồi ghi bronze.users và pii.users_pii.

    Args:
        batch_id: Mã lần chạy (batch id); tự sinh nếu None.

    Returns:
        Mã lần chạy và số dòng đã ghi.

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    batch_id = batch_id or new_batch_id()
    path = source_path("users")
    report = DataQualityReport(batch_id, "users")

    with IngestionAudit("users", batch_id) as audit:
        audit.source_checksum = record_source_checksum("users", path, batch_id)
        users, pii = user.extract(path, report, Variable.get("pii_encryption_key"))
        audit.rows_read = len(users)

        metadata = BatchMetadata(batch_id, audit.source_checksum, utc_now()).as_columns()
        users_table = pa.Table.from_pandas(users.assign(**metadata), schema=USERS_SCHEMA, preserve_index=False)  # sai kiểu thì lỗi ngay
        pii_table = pa.Table.from_pandas(pii.assign(**metadata), schema=USERS_PII_SCHEMA, preserve_index=False)
        storage.overwrite_table(USERS_URI, users_table)
        storage.overwrite_table(USERS_PII_URI, pii_table, conn_id=PII_CONN_ID)
        audit.rows_written = len(users)
        audit.control_total = sum_money(users["yearly_income_person"].tolist())
    return {"batch_id": batch_id, "rows": len(users)}


def load_cards(batch_id: str | None = None) -> dict:
    """Nạp cards.csv: extract (kiểm tra, bỏ CVV, token hoá PAN) rồi ghi bronze.cards.

    Args:
        batch_id: Mã lần chạy (batch id); tự sinh nếu None.

    Returns:
        Mã lần chạy và số dòng đã ghi.

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    batch_id = batch_id or new_batch_id()
    path = source_path("cards")
    report = DataQualityReport(batch_id, "cards")

    with IngestionAudit("cards", batch_id) as audit:
        audit.source_checksum = record_source_checksum("cards", path, batch_id)
        cards = card.extract(path, report, Variable.get("pan_hmac_key"))
        audit.rows_read = len(cards)

        metadata = BatchMetadata(batch_id, audit.source_checksum, utc_now()).as_columns()
        cards_table = pa.Table.from_pandas(cards.assign(**metadata), schema=CARDS_SCHEMA, preserve_index=False)  # sai kiểu thì lỗi ngay
        storage.overwrite_table(CARDS_URI, cards_table)
        audit.rows_written = len(cards)
        audit.control_total = sum_money(cards["credit_limit"].tolist())
    return {"batch_id": batch_id, "rows": len(cards)}


def count_batches(reader: pa.RecordBatchReader, audit: IngestionAudit) -> Iterator[pa.RecordBatch]:
    """Ép từng batch về schema bronze, đồng thời đếm dòng và cộng tổng tiền vào nhật ký chạy.

    Args:
        reader: Luồng batch Arrow đọc từ DuckDB.
        audit: Nhật ký của bước đang chạy.

    Yields:
        batch đã ép kiểu.
    """
    batch_number = 0
    for batch in reader:
        batch_number += 1
        batch = batch.cast(TRANSACTIONS_SCHEMA)
        amounts = pc.cast(pc.utf8_slice_codeunits(batch["amount"], 1), pa.decimal128(18, 2))  # bỏ "$" ở đầu
        audit.rows_read += batch.num_rows
        audit.control_total += pc.sum(amounts).as_py() or Decimal("0")
        log.info("[transactions] batch %s: %s dòng (tổng %s)", batch_number, batch.num_rows, audit.rows_read)
        yield batch


def load_transactions(batch_id: str | None = None) -> dict:
    """Nạp file giao dịch: extract (kiểm tra tiêu đề) → đọc theo batch → ghi đè bronze trong một lần ghi (commit) → kiểm tra chất lượng.

    Args:
        batch_id: Mã lần chạy (batch id); tự sinh nếu None.

    Returns:
        Mã lần chạy và số dòng đã ghi.

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    batch_id = batch_id or new_batch_id()
    path = source_path("transactions")
    report = DataQualityReport(batch_id, "transactions")
    connection = storage.create_duckdb_connection()

    with IngestionAudit("transactions", batch_id) as audit:
        audit.source_checksum = record_source_checksum("transactions", path, batch_id)
        select_sql = transaction.extract(path, report)

        sql = (
            f"SELECT *, '{batch_id}' AS _batch_id, '{audit.source_checksum}' AS _source_checksum, "
            f"TIMESTAMPTZ '{utc_now().isoformat()}' AS _ingested_at FROM ({select_sql})"
        )
        reader = connection.sql(sql).fetch_record_batch(BATCH_ROWS)  # DuckDB: đọc file theo batch, không nạp cả file vào RAM
        stream = pa.RecordBatchReader.from_batches(TRANSACTIONS_SCHEMA, count_batches(reader, audit))
        storage.overwrite_table(TRANSACTIONS_URI, stream)  # không chia partition: delta-rs chia theo year tốn ~2.4 GB RAM
        audit.rows_written = audit.rows_read

        transaction.validate(connection, f"delta_scan('{TRANSACTIONS_URI}')", report)
    return {"batch_id": batch_id, "rows": audit.rows_read}


def check_prerequisites() -> None:
    """Dừng sớm nếu thiếu file nguồn, không vào được bucket, hoặc khoá không hợp lệ.

    Raises:
        FileNotFoundError: Khi thiếu file nguồn.
        RuntimeError: Khi Connection không vào được bucket, hoặc khoá HMAC quá ngắn.
        ValueError: Khi khoá Fernet sai định dạng.
    """
    for source_name in SOURCE_NAMES:
        path = source_path(source_name)
        if not path.is_file():
            raise FileNotFoundError(f"Không thấy file nguồn {path}")
        log.info("OK file nguồn %s (%s byte)", path.name, path.stat().st_size)

    for conn_id, bucket in BUCKETS:
        if not S3Hook(aws_conn_id=conn_id).check_for_bucket(bucket):
            raise RuntimeError(f"Connection {conn_id} không truy cập được bucket {bucket}")
        log.info("OK RustFS bucket %s qua %s", bucket, conn_id)

    Fernet(Variable.get("pii_encryption_key"))  # khoá sai định dạng thì báo lỗi ngay
    if len(Variable.get("pan_hmac_key")) < MIN_HMAC_KEY_LENGTH:
        raise RuntimeError(f"pan_hmac_key cần ít nhất {MIN_HMAC_KEY_LENGTH} ký tự")
    log.info("OK khoá pan_hmac_key, pii_encryption_key")


def reconcile_source(batch_id: str) -> None:
    """T3: theo từng năm, số dòng, tổng tiền, số giao dịch gian lận của bronze phải bằng file nguồn.

    Args:
        batch_id: Mã lần chạy.

    Raises:
        DQError: Khi có năm lệch.
    """
    connection = storage.create_duckdb_connection()
    source = query_year_totals(connection, f"({transaction.source_select_sql(source_path('transactions'))})")
    bronze = query_year_totals(connection, f"delta_scan('{TRANSACTIONS_URI}')")
    report = DataQualityReport(batch_id, "transactions")
    reconcile_years(report, "T3", ("source", "bronze"), source, bronze)
    report.flush()


def dq_bronze(batch_id: str) -> None:
    """U2: ba nguồn khớp nhau (số thẻ mỗi user, thẻ có user, giao dịch có thẻ); cần ghép nhiều bảng bronze nên chạy sau khi nạp đủ.

    Args:
        batch_id: Mã lần chạy.

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    connection = storage.create_duckdb_connection()
    card_count_mismatches = connection.sql(CARD_COUNT_MISMATCH_SQL).fetchone()[0]
    orphan_cards = connection.sql(CARDS_WITHOUT_USER_SQL).fetchone()[0]
    orphan_keys = connection.sql(TRANSACTION_KEYS_WITHOUT_CARD_SQL).fetchone()[0]
    idle_cards = connection.sql(CARDS_WITHOUT_TRANSACTIONS_SQL).fetchone()[0]  # chỉ để biết, không tính là lỗi

    passed = card_count_mismatches == 0 and orphan_cards == 0 and orphan_keys == 0
    observed = (
        f"{card_count_mismatches} user lệch số thẻ, {orphan_cards} thẻ không có user, "
        f"{orphan_keys} cặp (user, card) của giao dịch không có trong cards; {idle_cards} thẻ chưa có giao dịch"
    )
    expected = "Num Credit Cards = số thẻ thực tế (khoá vị trí đúng); thẻ thuộc user có thật; giao dịch thuộc thẻ có thật"
    report = DataQualityReport(batch_id, "bronze")
    report.check("U2", LEVEL_ERROR, passed, observed, expected)
    report.flush()


def find_changed_sources() -> list[str]:
    """Các nguồn có MD5 khác lần nạp thành công gần nhất (chưa nạp thành công lần nào cũng tính là đổi). Chỉ đọc, không ghi gì vào lake.

    Returns:
        Tên các nguồn đã đổi.
    """
    audit = read_ops_table(INGESTION_AUDIT_URI)
    changed = []
    for source_name in SOURCE_NAMES:
        md5 = file_md5(source_path(source_name))
        last_md5 = None
        if not audit.empty:
            loads = audit[(audit["source_id"] == source_name) & (audit["status"] == "success")].sort_values("started_at")
            if not loads.empty:
                last_md5 = loads.iloc[-1]["source_checksum"]
        log.info("[%s] md5=%s, lần nạp thành công gần nhất=%s", source_name, md5, last_md5)
        if md5 != last_md5:
            changed.append(source_name)
    return changed


def print_run_report(batch_id: str | None = None) -> None:
    """In nhật ký chạy (audit) và kết quả kiểm tra chất lượng của một lần chạy (mặc định: lần gần nhất).

    Args:
        batch_id: Mã lần chạy cần xem; None là lần gần nhất.
    """
    audit = read_ops_table(INGESTION_AUDIT_URI)
    if audit.empty:
        print("Chưa có dòng nào trong ops/ingestion_audit")
        return
    batch_id = batch_id or audit.sort_values("started_at").iloc[-1]["batch_id"]  # batch gần nhất

    run_audit = audit[audit["batch_id"] == batch_id].sort_values("started_at", kind="stable").copy()
    run_audit["seconds"] = (run_audit["ended_at"] - run_audit["started_at"]).dt.total_seconds().astype(int)
    audit_columns = ["source_id", "status", "rows_read", "rows_written", "control_total", "seconds", "error_msg"]
    print(f"== ingestion_audit  batch_id={batch_id}")
    print(run_audit[audit_columns].to_string(index=False))

    results = read_ops_table(DQ_RESULTS_URI)
    print(f"\n== dq_results  batch_id={batch_id}")
    if results.empty:
        print("(trống)")
        return
    run_results = results[results["batch_id"] == batch_id].sort_values("checked_at", kind="stable")
    print(run_results[["object", "rule_id", "level", "status", "observed"]].to_string(index=False, max_colwidth=90))


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.elt.load.bronze {prerequisites|users|cards|transactions|reconcile|dq|report|changed} [--batch-id ID]``."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Nạp bronze, kiểm tra trước khi chạy, đối soát với nguồn, kiểm tra chất lượng, in báo cáo, xem nguồn đã đổi")
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--batch-id")
    args = parser.parse_args()
    if args.step == "prerequisites":
        check_prerequisites()
    elif args.step == "users":
        load_users(args.batch_id)
    elif args.step == "cards":
        load_cards(args.batch_id)
    elif args.step == "transactions":
        load_transactions(args.batch_id)
    elif args.step == "reconcile":
        reconcile_source(args.batch_id or new_batch_id())
    elif args.step == "dq":
        dq_bronze(args.batch_id or new_batch_id())
    elif args.step == "changed":
        print(f"Nguồn đã đổi: {find_changed_sources()}")
    else:
        print_run_report(args.batch_id)


if __name__ == "__main__":
    main()
