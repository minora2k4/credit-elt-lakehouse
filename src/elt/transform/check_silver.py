"""Kiểm tra silver: đọc kết quả dbt test, đối soát bronze ↔ silver theo năm, ghi dq_results và ingestion_audit (DuckDB, delta-rs)."""

import argparse
import json
import logging
import shlex
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import duckdb
from airflow.sdk import Variable

from src.elt.load import storage
from src.elt.load.config import (
    LAKE_CONN_ID, PROJECT_DIR, TRANSACTIONS_CHANGES_URI, TRANSACTIONS_URI, get_storage_options, new_batch_id, setup_logging,
)
from src.elt.load.quality import (
    LEVEL_ERROR, LEVEL_WARN, DataQualityReport, DQError, IngestionAudit, YearTotals, fetch_year_totals, query_year_totals,
    reconcile_years, total_of,
)

log = logging.getLogger("silver")

TARGET_DIR: Path = PROJECT_DIR / "src" / "elt" / "transform" / "target" / "dbt"
RUN_RESULTS_FILE: Path = TARGET_DIR / "run_results.json"
MANIFEST_FILE: Path = TARGET_DIR / "manifest.json"
PASSED_STATUS: str = "pass"  # mọi trạng thái khác (fail, warn, error, skipped) đều tính là không đạt
STEPS: list[str] = ["check", "dbt-env"]
OBJECT_NAME: str = "silver"

# Giao dịch ở bronze = file gốc ∪ giao dịch mới từ Kafka (B3)
BRONZE_TRANSACTIONS: str = f"""(
    SELECT "year", amount, is_fraud FROM delta_scan('{TRANSACTIONS_URI}')
    UNION ALL SELECT "year", amount, is_fraud FROM delta_scan('{TRANSACTIONS_CHANGES_URI}')
)"""

SILVER_YEAR_TOTALS_SQL: str = """
    SELECT year(txn_date), count(*), sum(amount_usd), count_if(is_fraud)
    FROM silver_db.silver.fct_transactions
    GROUP BY 1
"""
# Lượt cc_stream chỉ đối soát giao dịch Kafka chưa lên gold (gold chỉ dựng sau khi silver đạt, nên phần trước mốc đã khớp)
GOLD_WATERMARK_SQL: str = "SELECT max(loaded_at) FROM silver_db.gold.agg_txn_daily"
BRONZE_CHANGES_SINCE: str = f"""(
    SELECT "year", amount, is_fraud FROM delta_scan('{TRANSACTIONS_CHANGES_URI}') WHERE _ingested_at >= '{{since}}'::TIMESTAMPTZ
)"""
SILVER_CHANGES_SINCE_SQL: str = """
    SELECT year(txn_date), count(*), sum(amount_usd), count_if(is_fraud)
    FROM silver_db.silver.fct_transactions
    WHERE from_kafka AND loaded_at >= '{since}'::TIMESTAMPTZ
    GROUP BY 1
"""


@dataclass
class DbtTestResult:
    """Kết quả một dbt test, kèm mã rule và mức lấy từ ``meta`` / ``severity`` của test."""

    rule_id: str
    level: str
    status: str
    failures: int
    expected: str


def read_dbt_results() -> list[DbtTestResult]:
    """Đọc ``run_results.json`` và ``manifest.json`` của dbt, giữ lại các test có mã rule.

    Returns:
        Kết quả từng dbt test.

    Raises:
        DQError: Khi dbt test chưa chạy (thiếu ``run_results.json``) hoặc file kết quả không có test nào.
    """
    if not RUN_RESULTS_FILE.is_file():
        raise DQError(f"Chưa có {RUN_RESULTS_FILE}: cần chạy dbt test trước")
    run_results = json.loads(RUN_RESULTS_FILE.read_text(encoding="utf-8"))
    manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))

    results = []
    for item in run_results["results"]:
        node = manifest["nodes"].get(item["unique_id"])
        if node is None or node["resource_type"] != "test":
            continue
        meta = node["config"].get("meta") or {}
        if "rule_id" not in meta:
            log.warning("Test %s chưa gắn rule_id, bỏ qua", node["name"])
            continue
        failures = item.get("failures") or 0
        results.append(
            DbtTestResult(meta["rule_id"], node["config"]["severity"].lower(), item["status"], int(failures), meta.get("expected", node["name"]))
        )
    if not results:
        raise DQError("run_results.json không có dbt test nào")
    return results


def report_dbt_rules(report: DataQualityReport, results: list[DbtTestResult]) -> None:
    """Gom các dbt test cùng mã rule thành một dòng dq_results.

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        results: Kết quả từng dbt test.
    """
    rule_ids = []
    for result in results:
        if result.rule_id not in rule_ids:
            rule_ids.append(result.rule_id)

    for rule_id in sorted(rule_ids):
        test_count = 0
        failed_tests = 0
        violations = 0
        level = LEVEL_WARN
        expectations = []
        for result in results:
            if result.rule_id != rule_id:
                continue
            test_count += 1
            violations += result.failures
            if result.status != PASSED_STATUS:
                failed_tests += 1
            if result.level == LEVEL_ERROR:
                level = LEVEL_ERROR
            if result.expected not in expectations:
                expectations.append(result.expected)
        observed = f"{test_count} test, {failed_tests} không đạt, {violations} dòng vi phạm"
        report.check(rule_id, level, failed_tests == 0, observed, "; ".join(expectations))


def reconcile_by_year(report: DataQualityReport, connection: duckdb.DuckDBPyConnection, stream: bool = False) -> tuple[YearTotals, YearTotals]:
    """SR1: theo từng năm, số dòng, tổng tiền và số giao dịch gian lận của silver phải khớp bronze (file gốc ∪ giao dịch từ Kafka).

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        connection: Kết nối DuckDB đã ATTACH warehouse với tên ``silver_db``.
        stream: Lượt cc_stream: chỉ đối soát giao dịch Kafka nạp từ mốc của gold.

    Returns:
        Tổng của phần đã đối soát ở bronze và ở silver (số dòng, tổng tiền, số fraud), để ghi vào nhật ký chạy.
    """
    since = connection.sql(GOLD_WATERMARK_SQL).fetchone()[0] if stream else None
    if since is None:
        bronze = query_year_totals(connection, BRONZE_TRANSACTIONS)
        silver = fetch_year_totals(connection, SILVER_YEAR_TOTALS_SQL)
    else:
        bronze = query_year_totals(connection, BRONZE_CHANGES_SINCE.format(since=since.isoformat()))
        silver = fetch_year_totals(connection, SILVER_CHANGES_SINCE_SQL.format(since=since.isoformat()))
    return total_of(bronze), reconcile_years(report, "SR1", ("bronze", "silver"), bronze, silver)


def run(batch_id: str, stream: bool = False) -> None:
    """Đọc kết quả dbt test, đối soát theo năm rồi ghi lake/ops; dừng nếu có rule mức error không đạt.

    Args:
        batch_id: Mã lần chạy.
        stream: Lượt cc_stream: SR1 chỉ đối soát phần giao dịch chưa lên gold.

    Raises:
        DQError: Khi có rule mức error không đạt.
    """
    with IngestionAudit(OBJECT_NAME, batch_id) as audit:
        report = DataQualityReport(batch_id, OBJECT_NAME)
        report_dbt_rules(report, read_dbt_results())

        connection = storage.create_duckdb_connection()
        connection.execute(f"ATTACH '{Variable.get('warehouse_path')}' AS silver_db (READ_ONLY)")
        bronze_total, silver_total = reconcile_by_year(report, connection, stream)
        audit.rows_read = bronze_total.rows
        audit.rows_written = silver_total.rows
        audit.control_total = silver_total.amount
        report.flush()


def print_dbt_env() -> None:
    """In các lệnh ``export`` để chạy dbt bằng tay: khoá S3 lấy từ Connection ``rustfs_lake``, không nằm trong file nào."""
    options = get_storage_options(LAKE_CONN_ID)
    values = {
        "S3_KEY_ID": options["AWS_ACCESS_KEY_ID"],
        "S3_SECRET": options["AWS_SECRET_ACCESS_KEY"],
        "S3_ENDPOINT": urlparse(options["AWS_ENDPOINT_URL"]).netloc,
        "S3_REGION": options["AWS_REGION"],
        "WAREHOUSE_PATH": Variable.get("warehouse_path"),
    }
    for name, value in values.items():
        print(f"export {name}={shlex.quote(value)}")


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.elt.transform.check_silver {check|dbt-env}``."""
    parser = argparse.ArgumentParser(description="Kiểm tra silver, hoặc in biến môi trường để chạy dbt")
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--batch-id")
    args = parser.parse_args()
    if args.step == "dbt-env":
        print_dbt_env()  # không bật log: đầu ra được eval trong shell
    else:
        setup_logging()
        run(args.batch_id or new_batch_id())


if __name__ == "__main__":
    main()
