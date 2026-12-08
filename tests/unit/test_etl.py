"""Unit test của MIS (etl): SQL API, tỉ lệ tính lại, báo cáo Excel, cache theo thời điểm sửa file, 503 khi file đang bị ghi (DuckDB trong thư mục tạm, không cần stack)."""

import io
import os
import subprocess
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from src.etl.extract import gold
from src.etl.load.app import app

GOLD_TABLES_SQL: list[str] = [
    """CREATE TABLE gold.kpi_monthly AS SELECT * FROM (VALUES
        (DATE '2019-01-01', DATE '2019-01-31', 80, 72, 800.0::DECIMAL(18,2), 80.0::DECIMAL(18,2), 720.0::DECIMAL(18,2), 11.0::DECIMAL(18,2), 8, 10,
         0.4, 0.1, 0.02, 0.02, 0.05, true, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE),
        (DATE '2020-01-01', DATE '2020-01-31', 100, 90, 1000.0, 100.0, 900.0, 11.0, 10, 12,
         0.5, 0.1, 0.01, 0.02, 0.03, true, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6),
        (DATE '2020-02-01', DATE '2020-02-29', 50, 45, 500.0, 50.0, 450.0, 11.0, 8, 9, 0.5, 0.1, 0.01, 0.02, 0.03, false, NULL, NULL, NULL, NULL, NULL, NULL)
    ) t(period_start, period_end, txn_cnt, purchase_cnt, gross_amount, refund_amount, net_amount, avg_ticket, active_users, active_cards,
        online_rate, foreign_rate, fraud_rate, fraud_amount_rate, error_rate, is_complete_period,
        txn_cnt_mom, net_amount_mom, active_users_mom, txn_cnt_yoy, net_amount_yoy, active_users_yoy)""",
    """CREATE TABLE gold.kpi_daily AS SELECT * FROM (VALUES
        (DATE '2019-01-10', 5, 5, 50.0::DECIMAL(18,2), 0.0::DECIMAL(18,2), 50.0::DECIMAL(18,2)),
        (DATE '2020-01-05', 60, 50, 600.0, 60.0, 540.0),
        (DATE '2020-01-06', 60, 60, 600.0, 40.0, 560.0),
        (DATE '2020-02-28', 5, 5, 50.0, 0.0, 50.0)
    ) t(period_start, txn_cnt, purchase_cnt, gross_amount, refund_amount, net_amount)""",
    """CREATE TABLE gold.agg_txn_daily AS SELECT * FROM (VALUES
        (DATE '2020-01-05', 'Swipe', 'Dining', 60, 600.0::DECIMAL(18,2), 60.0::DECIMAL(18,2), 540.0::DECIMAL(18,2), 3, 30.0::DECIMAL(18,2), 6),
        (DATE '2020-01-06', 'Online', 'Dining', 40, 400.0, 40.0, 360.0, 1, 10.0, 2),
        (DATE '2020-01-06', 'Online', 'Grocery', 20, 200.0, 0.0, 200.0, 0, 0.0, 0),
        (DATE '2019-01-10', 'Chip', 'Retail', 5, 50.0, 0.0, 50.0, 0, 0.0, 0),
        (DATE '2020-02-28', 'Chip', 'Retail', 5, 50.0, 0.0, 50.0, 0, 0.0, 0)
    ) t(txn_date, channel, mcc_group, txn_cnt, gross_amount, refund_amount, net_amount, fraud_cnt, fraud_amount, error_cnt)""",
    """CREATE TABLE gold.geo_spend_monthly AS SELECT * FROM (VALUES
        (DATE '2020-01-01', 'CA', 'state', 100.0::DECIMAL(18,2), 10, 2), (DATE '2020-01-01', 'ONLINE', 'online', 300.0, 20, 0)
    ) t(month_start, location, location_type, spend_amount, txn_cnt, fraud_cnt)""",
    """CREATE TABLE gold.fraud_hour_dow AS SELECT * FROM (VALUES (1, 0, 10, 1), (7, 23, 0, 0)) t(day_of_week, hour_of_day, txn_cnt, fraud_cnt)""",
    # khách 1 vượt cả hai ngưỡng; khách 2 không có hạn mức (mức dùng rỗng); khách 3 bình thường
    """CREATE TABLE gold.customer_360 AS SELECT * FROM (VALUES
        (1, '25-34', '50-75K', 'Good', 'CA', 2, 1000.0::DECIMAL(18,2), 2.5, 100.0::DECIMAL(18,2), 12000.0::DECIMAL(18,2), 'Champions'),
        (2, '65+', '<25K', 'Poor', 'NY', 1, 0.0, 0.5, 5.0, 0.0, 'Lost'),
        (3, '25-34', '50-75K', 'Good', 'CA', 1, 5000.0, 1.0, 50.0, 1200.0, 'Champions')
    ) t(user_id, age_band, income_band, fico_band, state, num_cards, total_credit_limit, debt_to_income, ltv_amount, monetary, rfm_segment)""",
    """CREATE TABLE gold.agg_customer_monthly AS SELECT * FROM (VALUES
        (DATE '2019-03-01', 1, 10.0::DECIMAL(18,2)), (DATE '2020-01-01', 1, 10.0), (DATE '2019-05-01', 3, 5.0)
    ) t(month_start, user_id, spend_amount)""",
    """CREATE TABLE gold.card_portfolio AS SELECT * FROM (VALUES
        ('Visa', 'Debit', true, 10, 1000.0::DECIMAL(18,2), 1, 2, 0.1), ('Visa', 'Debit', false, 5, 500.0, 0, 1, 0.2)
    ) t(card_brand, card_type, has_chip, card_cnt, avg_credit_limit, expired_active_cnt, old_pin_cnt, credit_utilization)""",
    """CREATE TABLE gold.error_decline_monthly AS SELECT * FROM (VALUES
        (DATE '2020-01-01', 'Bad PIN', 'Swipe', 3), (DATE '2020-01-01', 'Bad PIN', 'Online', 1), (DATE '2020-01-01', 'Insufficient Balance', 'Swipe', 6)
    ) t(month_start, error_type, channel, error_cnt)""",
    """CREATE TABLE gold.ops_ingestion_audit AS SELECT * FROM (VALUES
        ('run-new', 'gold', 'success', 1, 2, 3.0::DECIMAL(18,2), TIMESTAMPTZ '2020-03-02 10:00:00+00', TIMESTAMPTZ '2020-03-02 10:01:00+00'),
        ('run-old', 'gold', 'success', 1, 2, 3.0, TIMESTAMPTZ '2020-03-01 10:00:00+00', TIMESTAMPTZ '2020-03-01 10:01:00+00'),
        ('crash', 'transactions', 'running', 0, 0, 0.0, TIMESTAMPTZ '2020-03-03 10:00:00+00', TIMESTAMPTZ '2020-03-03 10:00:00+00')
    ) t(batch_id, source_id, status, rows_read, rows_written, control_total, started_at, ended_at)""",
    """CREATE TABLE gold.ops_dq_results AS SELECT * FROM (VALUES
        ('run-new', 'silver', 'SU1', 'error', 'pass', 'ok', 'đk', TIMESTAMPTZ '2020-03-02 10:00:00+00'),
        ('run-new', 'silver', 'ST8', 'warn', 'fail', '1 dòng', 'đk', TIMESTAMPTZ '2020-03-02 10:00:00+00'),
        ('run-new', 'gold', 'GS1', 'error', 'pass', 'mới', 'đk', TIMESTAMPTZ '2020-03-02 10:01:00+00'),
        ('run-new', 'gold', 'GR1', 'error', 'pass', 'khớp', 'đk', TIMESTAMPTZ '2020-03-02 10:01:00+00'),
        ('run-old', 'silver', 'SU1', 'error', 'fail', 'cũ', 'đk', TIMESTAMPTZ '2020-03-01 10:00:00+00'),
        ('run-old', 'gold', 'GS1', 'error', 'fail', 'cũ', 'đk', TIMESTAMPTZ '2020-03-01 10:01:00+00')
    ) t(batch_id, object, rule_id, level, status, observed, expected, checked_at)""",
    """CREATE TABLE gold.ops_stream_audit AS SELECT * FROM (VALUES
        ('b1', 'cc.users', 0, 0, 1, 2, 2, 1, 1, 0, TIMESTAMPTZ '2026-12-09 03:00:00+00', 0,
         TIMESTAMPTZ '2026-12-09 03:00:10+00', TIMESTAMPTZ '2026-12-09 03:00:20+00', 'success', ''),
        ('b1', 'cc.transactions', 1, 0, 9, 10, 9, 9, 0, 1, TIMESTAMPTZ '2026-12-09 03:00:05+00', 0,
         TIMESTAMPTZ '2026-12-09 03:00:10+00', TIMESTAMPTZ '2026-12-09 03:00:25+00', 'success', ''),
        ('b2', 'cc.transactions', 1, 10, 12, 3, 3, 3, 0, 0, TIMESTAMPTZ '2026-12-09 03:01:00+00', 4,
         TIMESTAMPTZ '2026-12-09 03:01:10+00', TIMESTAMPTZ '2026-12-09 03:01:30+00', 'success', ''),
        ('b3', 'cc.cards', 0, 0, 0, 1, 0, 0, 0, 0, NULL, 0,
         TIMESTAMPTZ '2026-12-09 03:01:40+00', TIMESTAMPTZ '2026-12-09 03:01:45+00', 'failed', 'lỗi giả')
    ) t(batch_id, topic, "partition", offset_from, offset_to, events_read, events_written, inserts_written, updates_written, events_rejected,
        max_event_ts, lag_after, started_at, ended_at, status, error_msg)""",
]


@pytest.fixture
def warehouse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA gold")
    for statement in GOLD_TABLES_SQL:
        connection.execute(statement)
    connection.close()
    monkeypatch.setattr(gold, "WAREHOUSE_PATH", str(path))
    gold.CACHE.clear()
    return path


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def test_stream_report_counts_batches_lag_and_latency(warehouse: Path, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    gold_written = datetime(2026, 12, 9, 3, 2, tzinfo=timezone.utc).timestamp()  # gold ghi xong sau lô cuối
    monkeypatch.setattr(gold, "published_version", lambda: (gold_written, False))

    body = client.get("/api/reports/stream").json()

    status = body["status"]
    assert (status["batch_cnt"], status["written_cnt"], status["rejected_cnt"], status["failed_cnt"]) == (2, 14, 1, 1)
    assert status["lag_cnt"] == 4  # lô cuối của từng partition
    assert status["latency_seconds"] == 60.0  # 03:02:00 − sự kiện cuối 03:01:00
    assert status["last_event_ts"] == "2026-12-09 10:01:00"  # giờ Việt Nam
    assert body["daily"] == [{"day": "2026-12-09", "rejected": 1, "transactions_inserts": 12, "transactions_updates": 0,
                              "users_inserts": 1, "users_updates": 1}]
    assert [row["source"] for row in body["batches"]] == ["cards", "transactions", "transactions", "users"]


def test_version_reads_file_time_without_opening_it(warehouse: Path, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gold, "run_sql", lambda *args: pytest.fail("không được mở warehouse"))
    marker = gold.published_marker(str(warehouse))
    marker.unlink(missing_ok=True)

    # chưa có file đánh dấu: lấy mtime warehouse
    body = client.get("/api/version").json()
    assert (body["version"], body["updating"]) == (warehouse.stat().st_mtime, False)

    # publish_ops chạm file đánh dấu sau khi ghi xong: phiên bản = lúc đánh dấu, không còn đang dựng lại
    os.utime(warehouse, (1000, 1000))
    marker.touch()
    os.utime(marker, (2000, 2000))
    body = client.get("/api/version").json()
    assert (body["version"], body["updating"]) == (2000, False)

    # dbt ghi warehouse sau lần đánh dấu (silver xong, gold chưa): phiên bản giữ nguyên, báo đang dựng lại
    os.utime(warehouse, (3000, 3000))
    body = client.get("/api/version").json()
    assert (body["version"], body["updating"]) == (2000, True)


def test_health_does_not_open_the_warehouse(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gold, "WAREHOUSE_PATH", "/không/có/file.duckdb")
    assert client.get("/health").json() == {"status": "ok"}


def test_kpi_uses_latest_complete_period_and_compares_rates_by_difference(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/kpi?period=monthly&limit=12").json()

    assert body["periods"]["period_start"] == ["2019-01-01", "2020-01-01", "2020-02-01"]
    assert body["latest"]["period_start"] == "2020-01-01"  # tháng 02/2020 chưa trọn vẹn
    assert body["as_of_date"] == "2020-02-28"
    changes = body["changes"]
    assert changes["txn_cnt"] == {"prev": 0.1, "yoy": 0.4}  # cột so sánh gold tính sẵn
    assert changes["gross_amount"]["yoy"] == pytest.approx(0.25)  # 1000 / 800 - 1
    assert changes["fraud_rate"]["yoy"] == pytest.approx(-0.01)  # tỉ lệ: chênh lệch, không phải % thay đổi
    assert body["credit"] == {"customer_cnt": 3, "card_cnt": 4, "total_credit_limit": 6000.0}


def test_kpi_end_date_makes_later_periods_incomplete(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/kpi?period=monthly&limit=12&end=2020-01-15").json()

    assert body["range"] == {"start": "2019-01-10", "end": "2020-01-15"}
    assert body["periods"]["period_start"] == ["2019-01-01", "2020-01-01"]
    assert body["periods"]["is_complete_period"] == [True, False]  # chọn từ ngày đầu: kỳ đầu vẫn trọn vẹn; 01/2020 vượt ngày cuối
    assert body["latest"]["period_start"] == "2019-01-01"

    later = client.get("/api/kpi?period=monthly&limit=12&start=2019-01-11").json()
    assert later["periods"]["is_complete_period"][0] is False  # bắt đầu giữa tháng: tháng đó chưa trọn vẹn


def test_kpi_totals_add_up_every_day_of_the_range(warehouse: Path, client: TestClient) -> None:
    totals = client.get("/api/kpi?period=monthly").json()["totals"]

    assert totals["day_cnt"] == 4
    assert totals["txn_cnt"] == 130  # toàn bộ: cộng mọi ngày, không phải riêng kỳ trọn vẹn gần nhất (100)
    assert totals["gross_amount"] == 1300.0
    assert totals["avg_ticket"] == pytest.approx(1300 / 120)
    assert totals["active_users"] == 2

    part = client.get("/api/kpi?period=monthly&start=2020-01-06&end=2020-02-28").json()["totals"]
    assert part["txn_cnt"] == 65  # ngày 05/01 nằm ngoài khoảng
    assert part["net_amount"] == 610.0
    assert part["active_users"] == 1  # khách đếm theo tháng: chỉ khách 1 có giao dịch tháng 01/2020


def test_date_range_is_clamped_and_checked(warehouse: Path, client: TestClient) -> None:
    assert client.get("/api/dates").json() == {"first_date": "2019-01-10", "as_of_date": "2020-02-28"}
    assert client.get("/api/spending?start=1900-01-01&end=2999-01-01").json()["range"] == {"start": "2019-01-10", "end": "2020-02-28"}
    assert client.get("/api/spending?start=2020-02-01&end=2020-01-01").status_code == 422
    assert client.get("/api/risk?end=31/12/2019").status_code == 422


def test_spending_counts_only_days_in_the_range(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/spending?start=2020-01-06&end=2020-02-28").json()

    assert body["monthly"]["month"] == ["2020-01-01", "2020-02-01"]
    assert body["monthly"]["txn_cnt"] == [60, 5]  # ngày 05/01 nằm ngoài khoảng
    assert body["monthly"]["is_complete_period"] == [False, False]
    assert [row["mcc_group"] for row in body["top_mcc"]] == ["Dining", "Grocery", "Retail"]


def test_parameters_outside_the_allowed_list_are_rejected(warehouse: Path, client: TestClient) -> None:
    assert client.get("/api/kpi?period=hourly").status_code == 422
    assert client.get("/api/kpi?period=daily;DROP TABLE gold.kpi_daily").status_code == 422
    assert client.get("/api/kpi?limit=0").status_code == 422
    assert client.get("/api/kpi?limit=401").status_code == 422
    assert client.get("/api/nope").status_code == 404


def test_spending_rates_and_shares_come_from_summed_counts(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/spending").json()
    mcc = {row["mcc_group"]: row for row in body["top_mcc"]}
    channels = {row["channel"]: row for row in body["channels"]["total"]}

    assert list(mcc) == ["Dining", "Grocery", "Retail"]  # đủ mọi nhóm, xếp theo giá trị ròng giảm dần; dashboard tự chọn top N
    assert mcc["Dining"]["refund_rate"] == pytest.approx(100 / 1000)
    assert mcc["Dining"]["fraud_rate"] == pytest.approx(4 / 100)
    assert mcc["Dining"]["share"] == pytest.approx(900 / 1200)
    assert channels["Swipe"]["share"] == pytest.approx(60 / 130) and channels["Online"]["error_rate"] == pytest.approx(2 / 60)
    assert body["yearly"]["is_complete_period"] == [False, False]  # không năm nào đủ 12 tháng
    assert body["seasonality"] == []
    assert "last_year" not in body["highlights"]


def test_customers_spend_12_months_up_to_the_end_month_and_cohort(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/customers").json()

    assert [row["label"] for row in body["age"]] == ["25-34", "65+"]
    assert body["totals"]["active_cnt"] == 2
    assert body["totals"]["utilization"] == pytest.approx((25 / 12) / 6000)  # 03/2019–02/2020: khách 1 chi 20, khách 3 chi 5
    assert body["cohort"]["cohorts"] == [{"year": 2019, "customer_cnt": 2}]
    assert [1, 0, 0.5] in body["cohort"]["cells"]  # 1 trong 2 khách năm 2019 còn giao dịch năm sau
    assert len(body["states"]) == 2

    earlier = client.get("/api/customers?end=2019-04-30").json()  # 05/2018–04/2019: chỉ khách 1 (tháng 03/2019)
    assert earlier["totals"]["active_cnt"] == 1
    assert earlier["totals"]["monthly_spend"] == pytest.approx(10 / 12)


def test_cards_totals_and_weighted_utilization(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/cards").json()

    assert body["by_brand"][0]["avg_credit_limit"] == pytest.approx((10000 + 2500) / 15)
    totals = body["totals"]
    assert (totals["card_cnt"], totals["no_chip_cnt"], totals["expired_active_cnt"], totals["old_pin_cnt"]) == (15, 5, 1, 3)
    assert totals["cards_per_customer"] == pytest.approx(5)
    assert totals["chip_share"] == pytest.approx(10 / 15)
    assert totals["utilization"] == pytest.approx((0.1 * 10000 + 0.2 * 2500) / 12500)  # theo trọng số hạn mức


def test_risk_pareto_heatmap_and_zero_division_is_null(warehouse: Path, client: TestClient) -> None:
    body = client.get("/api/risk").json()

    assert body["errors"]["error_types"] == ["Insufficient Balance", "Bad PIN"]
    assert body["errors"]["cumulative_share"] == [0.6, 1.0]
    assert [0, 0, 0.1] in body["heatmap"]
    assert [23, 6, None] in body["heatmap"]  # ô không có giao dịch: tỉ lệ rỗng
    assert body["totals"]["fraud_rate"] == pytest.approx(4 / 130)
    assert body["monthly"]["fraud_rate"] == [0.0, pytest.approx(4 / 120), 0.0]


def test_reports_reconciliation_and_credit_risk(warehouse: Path, client: TestClient) -> None:
    reconciliation = client.get("/api/reports/reconciliation").json()
    credit = client.get("/api/reports/credit-risk").json()

    assert [row["source_id"] for row in reconciliation["steps"]] == ["gold"]  # lần chạy dở không tính
    assert reconciliation["steps"][0]["ended_at"] == "2020-03-02 17:01:00"  # 10:01 UTC = 17:01 giờ VN
    assert reconciliation["rules"][-1]["checked_at"] == "2020-03-02 17:01:00"
    assert reconciliation["all_passed"] is True
    assert reconciliation["totals"]["txn_cnt"] == 130 and reconciliation["totals"]["card_cnt"] == 15
    assert [row["user_id"] for row in credit["top_customers"]] == [1]
    assert credit["totals"]["both_cnt"] == 1 and credit["totals"]["flagged_share"] == pytest.approx(1 / 3)
    assert "customers" not in credit  # danh sách đầy đủ chỉ có trong file Excel


def test_excel_reports_are_valid_workbooks(warehouse: Path, client: TestClient) -> None:
    for path, sheet_count in (("/reports/reconciliation.xlsx", 3), ("/reports/credit-risk.xlsx", 2)):
        response = client.get(path)
        assert response.status_code == 200
        assert "attachment" in response.headers["content-disposition"]
        archive = zipfile.ZipFile(io.BytesIO(response.content))
        assert archive.testzip() is None
        sheets = [name for name in archive.namelist() if name.startswith("xl/worksheets/")]
        assert len(sheets) == sheet_count
    workbook = zipfile.ZipFile(io.BytesIO(client.get("/reports/credit-risk.xlsx").content))
    assert "<v>1</v>" in workbook.read("xl/worksheets/sheet2.xml").decode()  # user_id 1 ghi dạng số


def test_cache_skips_the_file_until_it_changes(warehouse: Path, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    opened = []
    real_run_sql = gold.run_sql
    monkeypatch.setattr(gold, "run_sql", lambda sql, parameters=None: opened.append(sql) or real_run_sql(sql, parameters))

    client.get("/api/cards")
    client.get("/api/cards")
    assert len(opened) == 3  # 3 câu SQL, chỉ chạy lần đầu

    later = time.time() + 5
    os.utime(warehouse, (later, later))  # file đổi (ELT vừa chạy xong)
    client.get("/api/cards")
    assert len(opened) == 6


def test_warehouse_being_written_returns_503_with_message(warehouse: Path, client: TestClient, tmp_path: Path) -> None:
    ready = tmp_path / "ready"
    code = (
        "import duckdb, sys, time, pathlib\n"
        f"c = duckdb.connect({str(warehouse)!r})\n"  # tiến trình khác mở file để ghi, như dbt
        f"pathlib.Path({str(ready)!r}).write_text('1')\n"
        "time.sleep(30)\n"
    )
    writer = subprocess.Popen([sys.executable, "-c", code])
    try:
        for _ in range(100):
            if ready.exists():
                break
            time.sleep(0.1)
        response = client.get("/api/cards")
    finally:
        writer.kill()
        writer.wait()

    assert response.status_code == 503
    assert "đang được cập nhật" in response.json()["detail"]


def test_old_cached_result_is_returned_while_the_warehouse_is_being_written(warehouse: Path, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    first = client.get("/api/cards").json()

    later = time.time() + 5
    os.utime(warehouse, (later, later))  # dbt đã bắt đầu ghi: file đổi

    def locked(sql: str, parameters: dict | None = None) -> list[dict]:
        raise gold.DataUpdatingError("lock")

    monkeypatch.setattr(gold, "run_sql", locked)
    response = client.get("/api/cards")
    assert response.status_code == 200
    assert response.json() == first


def test_connection_is_closed_after_each_query_so_dbt_can_write(warehouse: Path) -> None:
    gold.fetch("cards")

    writer = duckdb.connect(str(warehouse))  # nếu MIS còn giữ file thì dòng này lỗi
    writer.execute("CREATE TABLE gold.x AS SELECT 1")
    writer.close()
