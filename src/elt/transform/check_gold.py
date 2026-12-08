"""Kiểm tra gold: đủ bảng, không có cột cấm, đối soát với silver; ghi dq_results và ingestion_audit; chép lake/ops vào gold cho MIS (DuckDB)."""

import argparse
import logging

import duckdb
from airflow.sdk import Variable

from src.elt.load import storage
from src.elt.load.config import DQ_RESULTS_URI, INGESTION_AUDIT_URI, SOURCE_CHECKSUM_URI, STREAM_AUDIT_URI, new_batch_id, setup_logging
from src.elt.load.quality import LEVEL_ERROR, DataQualityReport, IngestionAudit, YearTotals, fetch_year_totals, reconcile_years, total_of
from src.elt.transform.check_silver import SILVER_YEAR_TOTALS_SQL
from src.etl.extract.gold import published_marker

log = logging.getLogger("gold")

OBJECT_NAME: str = "gold"
STEPS: list[str] = ["check", "publish-ops"]
SILVER_DB: str = "silver_db"  # tên đặt cho warehouse.duckdb khi ATTACH
GOLD_SCHEMA: str = "gold"
GOLD_TABLES: list[str] = [
    "kpi_daily", "kpi_weekly", "kpi_monthly", "agg_txn_daily", "agg_customer_monthly",
    "customer_360", "card_portfolio", "fraud_hour_dow", "error_decline_monthly", "geo_spend_monthly",
]
FORBIDDEN_COLUMNS: set[str] = {"txn_key", "card_key", "pan_token", "pan_bin6", "pan_last4", "merchant_city"}
OPS_TABLES: dict[str, str] = {
    "ops_ingestion_audit": INGESTION_AUDIT_URI,
    "ops_dq_results": DQ_RESULTS_URI,
    "ops_source_checksum": SOURCE_CHECKSUM_URI,
    "ops_stream_audit": STREAM_AUDIT_URI,
}

GOLD_YEAR_TOTALS_SQL: str = f"""
    SELECT year(txn_date), sum(txn_cnt), sum(net_amount), sum(fraud_cnt)
    FROM {SILVER_DB}.{GOLD_SCHEMA}.agg_txn_daily
    GROUP BY 1
"""


def check_tables(report: DataQualityReport, connection: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """GR2: đủ 10 bảng trong schema gold, mỗi bảng có dòng.

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        connection: Kết nối DuckDB đã ATTACH warehouse với tên ``silver_db``.

    Returns:
        Tên bảng → số dòng của các bảng đã có.
    """
    existing = set()
    sql = f"SELECT table_name FROM information_schema.tables WHERE table_catalog = '{SILVER_DB}' AND table_schema = '{GOLD_SCHEMA}'"
    for (name,) in connection.sql(sql).fetchall():
        existing.add(name)

    row_counts = {}
    problems = []
    for name in GOLD_TABLES:
        if name not in existing:
            problems.append(f"{name}: thiếu bảng")
            continue
        row_count = connection.sql(f"SELECT count(*) FROM {SILVER_DB}.{GOLD_SCHEMA}.{name}").fetchone()[0]
        row_counts[name] = int(row_count)
        if row_count == 0:
            problems.append(f"{name}: rỗng")
    observed = f"{len(row_counts)}/{len(GOLD_TABLES)} bảng, {sum(row_counts.values())} dòng" + (f"; lỗi: {problems}" if problems else "")
    report.check("GR2", LEVEL_ERROR, not problems, observed, "đủ 10 bảng gold, mỗi bảng có dòng")
    return row_counts


def check_security(report: DataQualityReport, connection: duckdb.DuckDBPyConnection) -> None:
    """GS1: không bảng gold nào có cột định danh giao dịch, thẻ hay thành phố merchant.

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        connection: Kết nối DuckDB đã ATTACH warehouse với tên ``silver_db``.
    """
    sql = f"SELECT table_name, column_name FROM information_schema.columns WHERE table_catalog = '{SILVER_DB}' AND table_schema = '{GOLD_SCHEMA}'"
    problems = []
    for table_name, column_name in connection.sql(sql).fetchall():
        if column_name.lower() in FORBIDDEN_COLUMNS:
            problems.append(f"{table_name}.{column_name}")
    observed = "không có cột cấm" if not problems else f"cột cấm: {problems}"
    report.check("GS1", LEVEL_ERROR, not problems, observed, "không có cột txn_key, card_key, pan_*, merchant_city trong schema gold")


def reconcile_by_year(report: DataQualityReport, connection: duckdb.DuckDBPyConnection) -> tuple[YearTotals, YearTotals]:
    """GR1: theo từng năm, tổng txn_cnt, net_amount, fraud_cnt của agg_txn_daily phải khớp fct_transactions.

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        connection: Kết nối DuckDB đã ATTACH warehouse với tên ``silver_db``.

    Returns:
        Tổng của cả silver và tổng của cả agg_txn_daily (số dòng, tổng tiền, số fraud).
    """
    silver = fetch_year_totals(connection, SILVER_YEAR_TOTALS_SQL)
    gold = fetch_year_totals(connection, GOLD_YEAR_TOTALS_SQL)
    gold_total = reconcile_years(report, "GR1", ("silver", "gold"), silver, gold)
    return total_of(silver), gold_total


def run(batch_id: str) -> None:
    """Kiểm tra bảng gold, đối soát với silver rồi ghi lake/ops; dừng nếu có rule mức error không đạt.

    Args:
        batch_id: Mã lần chạy.

    Raises:
        DQError: Khi có rule mức error không đạt.
    """
    with IngestionAudit(OBJECT_NAME, batch_id) as audit:
        report = DataQualityReport(batch_id, OBJECT_NAME)
        connection = storage.create_duckdb_connection()
        connection.execute(f"ATTACH '{Variable.get('warehouse_path')}' AS {SILVER_DB} (READ_ONLY)")
        row_counts = check_tables(report, connection)
        check_security(report, connection)
        if "agg_txn_daily" in row_counts:
            silver_total, gold_total = reconcile_by_year(report, connection)
            audit.rows_read = silver_total.rows
            audit.control_total = gold_total.amount
        audit.rows_written = sum(row_counts.values())
        report.flush()


def publish_ops() -> None:
    """Chép 4 bảng ops của lake vào schema gold (``ops_*``), để MIS chỉ cần đọc một file warehouse.duckdb.

    Đây là bước ghi warehouse cuối của ``cc_elt`` và ``cc_stream``: đóng warehouse xong thì chạm file đánh dấu
    ``<warehouse>.published``, để dashboard biết cả lượt đã ghi xong và tải lại một lần.
    """
    warehouse_path = Variable.get("warehouse_path")
    connection = storage.create_duckdb_connection()
    try:
        connection.execute(f"ATTACH '{warehouse_path}' AS {SILVER_DB}")
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {SILVER_DB}.{GOLD_SCHEMA}")
        for table_name, uri in OPS_TABLES.items():
            connection.execute(f"CREATE OR REPLACE TABLE {SILVER_DB}.{GOLD_SCHEMA}.{table_name} AS SELECT * FROM delta_scan('{uri}')")
            row_count = connection.sql(f"SELECT count(*) FROM {SILVER_DB}.{GOLD_SCHEMA}.{table_name}").fetchone()[0]
            log.info("Đã chép %s: %s dòng", table_name, row_count)
    finally:
        connection.close()
    published_marker(warehouse_path).touch()


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.elt.transform.check_gold {check|publish-ops} [--batch-id ID]``."""
    parser = argparse.ArgumentParser(description="Kiểm tra gold, hoặc chép lake/ops vào gold")
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--batch-id")
    args = parser.parse_args()
    setup_logging()
    if args.step == "publish-ops":
        publish_ops()
    else:
        run(args.batch_id or new_batch_id())


if __name__ == "__main__":
    main()
