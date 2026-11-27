"""Unit test check_silver và check_gold: gom kết quả dbt test thành rule, đọc run_results.json, kiểm tra bảng gold trong DuckDB bộ nhớ (không cần RustFS hay dbt)."""

import json
from pathlib import Path

import duckdb
import pytest

from src.elt.load.quality import LEVEL_ERROR, LEVEL_WARN, STATUS_FAIL, STATUS_PASS, DataQualityReport, DQError
from src.elt.transform import check_gold, check_silver
from src.elt.transform.check_silver import DbtTestResult


def make_node(name: str, rule_id: str | None, severity: str = "error") -> dict:
    meta = {"rule_id": rule_id, "expected": f"điều kiện {name}"} if rule_id else {}
    return {"name": name, "resource_type": "test", "config": {"meta": meta, "severity": severity}}


def write_dbt_files(directory: Path, nodes: dict[str, dict], results: list[dict]) -> None:
    (directory / "manifest.json").write_text(json.dumps({"nodes": nodes}), encoding="utf-8")
    (directory / "run_results.json").write_text(json.dumps({"results": results}), encoding="utf-8")


def test_report_dbt_rules_groups_tests_by_rule() -> None:
    results = [
        DbtTestResult("ST1", LEVEL_ERROR, "pass", 0, "txn_key duy nhất"),
        DbtTestResult("ST1", LEVEL_ERROR, "pass", 0, "txn_key không rỗng"),
        DbtTestResult("ST8", LEVEL_WARN, "warn", 147, "trong thời hạn thẻ"),
    ]
    report = DataQualityReport("batch", "silver")
    check_silver.report_dbt_rules(report, results)

    by_rule = {}
    for item in report.results:
        by_rule[item.rule_id] = item
    assert sorted(by_rule) == ["ST1", "ST8"]
    assert by_rule["ST1"].status == STATUS_PASS
    assert by_rule["ST1"].observed == "2 test, 0 không đạt, 0 dòng vi phạm"
    assert by_rule["ST1"].expected == "txn_key duy nhất; txn_key không rỗng"
    assert by_rule["ST8"].status == STATUS_FAIL
    assert by_rule["ST8"].level == LEVEL_WARN
    assert report.failed_errors() == []


def test_report_dbt_rules_error_rule_fails_the_report() -> None:
    results = [
        DbtTestResult("SC1", LEVEL_ERROR, "pass", 0, "a"),
        DbtTestResult("SC1", LEVEL_ERROR, "fail", 3, "b"),
    ]
    report = DataQualityReport("batch", "silver")
    check_silver.report_dbt_rules(report, results)
    assert report.failed_errors() == ["SC1"]


@pytest.mark.parametrize("status", ["error", "fail", "skipped"])
def test_report_dbt_rules_any_status_but_pass_counts_as_failure(status: str) -> None:
    report = DataQualityReport("batch", "silver")
    check_silver.report_dbt_rules(report, [DbtTestResult("SM1", LEVEL_ERROR, status, 0, "x")])
    assert report.failed_errors() == ["SM1"]


def test_read_dbt_results_keeps_only_tests_with_rule_id(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    nodes = {
        "test.a": make_node("unique_x", "ST1"),
        "test.b": make_node("no_rule", None),
        "test.c": make_node("warn_x", "ST8", severity="WARN"),
        "model.d": {"name": "d", "resource_type": "model", "config": {}},
    }
    results = [
        {"unique_id": "test.a", "status": "pass", "failures": 0},
        {"unique_id": "test.b", "status": "pass", "failures": 0},
        {"unique_id": "test.c", "status": "warn", "failures": 1643},
        {"unique_id": "model.d", "status": "success", "failures": None},
    ]
    write_dbt_files(tmp_path, nodes, results)
    monkeypatch.setattr(check_silver, "RUN_RESULTS_FILE", tmp_path / "run_results.json")
    monkeypatch.setattr(check_silver, "MANIFEST_FILE", tmp_path / "manifest.json")

    parsed = check_silver.read_dbt_results()

    assert [item.rule_id for item in parsed] == ["ST1", "ST8"]
    assert parsed[1].level == LEVEL_WARN
    assert parsed[1].failures == 1643
    assert parsed[1].expected == "điều kiện warn_x"


def test_read_dbt_results_requires_run_results(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_silver, "RUN_RESULTS_FILE", tmp_path / "run_results.json")
    with pytest.raises(DQError):
        check_silver.read_dbt_results()


def make_gold_connection(tables: dict[str, str]) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute(f"ATTACH ':memory:' AS {check_gold.SILVER_DB}")
    connection.execute(f"CREATE SCHEMA {check_gold.SILVER_DB}.{check_gold.GOLD_SCHEMA}")
    for name, select_sql in tables.items():
        connection.execute(f"CREATE TABLE {check_gold.SILVER_DB}.{check_gold.GOLD_SCHEMA}.{name} AS {select_sql}")
    return connection


def test_check_tables_reports_missing_and_empty_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_gold, "GOLD_TABLES", ["kpi_daily", "kpi_weekly", "kpi_monthly"])
    connection = make_gold_connection({"kpi_daily": "SELECT 1 AS a", "kpi_weekly": "SELECT 1 AS a WHERE false"})
    report = DataQualityReport("batch", "gold")

    row_counts = check_gold.check_tables(report, connection)

    assert row_counts == {"kpi_daily": 1, "kpi_weekly": 0}
    assert report.results[0].rule_id == "GR2"
    assert report.results[0].status == STATUS_FAIL
    assert "kpi_monthly: thiếu bảng" in report.results[0].observed
    assert "kpi_weekly: rỗng" in report.results[0].observed


def test_check_tables_passes_when_all_tables_have_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_gold, "GOLD_TABLES", ["kpi_daily"])
    connection = make_gold_connection({"kpi_daily": "SELECT 1 AS a"})
    report = DataQualityReport("batch", "gold")

    check_gold.check_tables(report, connection)

    assert report.results[0].status == STATUS_PASS


def test_check_security_flags_forbidden_columns() -> None:
    connection = make_gold_connection({"clean": "SELECT 1 AS txn_cnt", "leaky": "SELECT 'x' AS txn_key, 'y' AS merchant_city"})
    report = DataQualityReport("batch", "gold")

    check_gold.check_security(report, connection)

    assert report.results[0].rule_id == "GS1"
    assert report.results[0].status == STATUS_FAIL
    assert "leaky.txn_key" in report.results[0].observed
    assert "leaky.merchant_city" in report.results[0].observed
    assert "clean" not in report.results[0].observed


def test_reconcile_by_year_detects_year_that_differs() -> None:
    connection = make_gold_connection({
        "agg_txn_daily": "SELECT DATE '2019-05-01' AS txn_date, 2 AS txn_cnt, 10.00::DECIMAL(18,2) AS net_amount, 0 AS fraud_cnt "
                         "UNION ALL SELECT DATE '2020-01-01', 1, 5.00, 1",
    })
    connection.execute(f"CREATE SCHEMA {check_gold.SILVER_DB}.silver")
    connection.execute(
        f"CREATE TABLE {check_gold.SILVER_DB}.silver.fct_transactions AS "
        "SELECT DATE '2019-05-01' AS txn_date, 5.00::DECIMAL(12,2) AS amount_usd, false AS is_fraud "
        "UNION ALL SELECT DATE '2019-05-01', 5.00, false "
        "UNION ALL SELECT DATE '2020-01-01', 5.00, false"  # gold ghi 1 gian lận, silver không có
    )
    report = DataQualityReport("batch", "gold")

    total, gold_total = check_gold.reconcile_by_year(report, connection)

    assert report.results[0].rule_id == "GR1"
    assert report.results[0].status == STATUS_FAIL
    assert "2020" in report.results[0].observed and "2019" not in report.results[0].observed.split("lệch=")[1].split(",")[0]
    assert total.rows == 3
    assert gold_total.amount == 15
