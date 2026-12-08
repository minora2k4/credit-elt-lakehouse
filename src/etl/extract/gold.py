"""Extract: đọc bảng gold bằng câu SQL cố định (DuckDB chỉ đọc). Mở file theo từng yêu cầu rồi đóng, kết quả cache theo thời điểm sửa file."""

import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb

WAREHOUSE_PATH: str = os.environ.get("WAREHOUSE_PATH", "/opt/warehouse/warehouse.duckdb")
PUBLISHED_SUFFIX = ".published"
PERIOD_TABLES: dict[str, str] = {"daily": "kpi_daily", "weekly": "kpi_weekly", "monthly": "kpi_monthly"}
PERIOD_CHANGE_SUFFIX: dict[str, str] = {"daily": "dod", "weekly": "wow", "monthly": "mom"}

# Tên topic Kafka của B3 trong nhật ký stream → nguồn
STREAM_TOPICS: dict[str, str] = {"cc.users": "users", "cc.cards": "cards", "cc.transactions": "transactions"}

# Ngưỡng của báo cáo rủi ro tín dụng: nợ hơn 2 lần thu nhập năm, chi tiêu trung bình tháng hơn 80% tổng hạn mức
HIGH_DEBT_TO_INCOME: float = 2.0
HIGH_UTILIZATION: float = 0.8

# Rule đối soát số dòng, tổng tiền, số gian lận giữa các tầng
RECONCILE_RULES: list[str] = ["T3", "SR1", "GR1", "GR2"]

# Nhật ký chạy lưu giờ UTC; báo cáo hiện theo giờ Việt Nam
REPORT_TIME_ZONE: str = "Asia/Ho_Chi_Minh"

# Kỳ trọn vẹn: gold đánh dấu trọn vẹn và nằm hẳn trong khoảng ngày đã chọn
KPI_SQL: str = """
    SELECT period_start, period_end, txn_cnt, purchase_cnt, gross_amount, refund_amount, net_amount, avg_ticket,
           active_users, active_cards, online_rate, foreign_rate, fraud_rate, fraud_amount_rate, error_rate,
           is_complete_period AND period_start >= $start AND period_end <= $end AS is_complete_period,
           txn_cnt_{suffix} AS txn_cnt_prev, net_amount_{suffix} AS net_amount_prev, active_users_{suffix} AS active_users_prev,
           txn_cnt_yoy, net_amount_yoy, active_users_yoy
    FROM gold.{table}
    WHERE period_start <= $end AND period_end >= $start
    ORDER BY period_start DESC
    LIMIT $limit
"""

# Giao dịch theo tháng trong khoảng ngày đã chọn (tính chính xác theo ngày từ agg_txn_daily); tháng trọn vẹn khi nằm hẳn trong khoảng
MONTHLY_CTE: str = """
    WITH daily AS (
        SELECT date_trunc('month', txn_date)::DATE AS month, * FROM gold.agg_txn_daily WHERE txn_date BETWEEN $start AND $end
    ), monthly AS (
        SELECT month, sum(txn_cnt) AS txn_cnt, sum(gross_amount) AS gross_amount, sum(net_amount) AS net_amount,
               sum(error_cnt) AS error_cnt, sum(fraud_cnt) AS fraud_cnt, month >= $start AND last_day(month) <= $end AS is_complete_period
        FROM daily GROUP BY month
    )
"""

# Khách hàng: band, hạn mức, nợ / thu nhập lấy từ customer_360 (ảnh chụp ngày dữ liệu cuối);
# chi tiêu 12 tháng dương lịch tính đến hết tháng chứa ngày $end, từ agg_customer_monthly
CUSTOMERS_SQL: str = """
    SELECT c.user_id, c.age_band, c.income_band, c.fico_band, c.state, c.num_cards, c.total_credit_limit, c.debt_to_income,
           coalesce(s.spend_12m, 0) AS spend_12m
    FROM gold.customer_360 AS c
    LEFT JOIN (
        SELECT user_id, sum(spend_amount) AS spend_12m FROM gold.agg_customer_monthly
        WHERE month_start > $end - INTERVAL 12 MONTH AND month_start <= $end GROUP BY 1
    ) AS s USING (user_id)
"""

# Bảng theo tháng của gold (lỗi, bang, khách theo tháng): lấy mọi tháng có ngày nằm trong khoảng
MONTH_FILTER: str = "month_start >= date_trunc('month', $start) AND month_start <= $end"
DAY_FILTER: str = "txn_date BETWEEN $start AND $end"

# 12 tháng cuối tính đến ngày dữ liệu cuối, như customer_360.monetary
RISK_CUSTOMERS_SQL: str = f"""
    SELECT user_id, age_band, income_band, fico_band, state, num_cards, total_credit_limit, debt_to_income,
           monetary / 12 AS monthly_spend,
           CASE WHEN total_credit_limit > 0 THEN (monetary / 12) / total_credit_limit END AS utilization,
           debt_to_income > {HIGH_DEBT_TO_INCOME} AS high_dti,
           coalesce((monetary / 12) / nullif(total_credit_limit, 0) > {HIGH_UTILIZATION}, false) AS high_utilization
    FROM gold.customer_360
"""

# Câu SQL có tham số $start, $end (ngày) chỉ đọc bảng có cột thời gian; các câu khác đọc ảnh chụp tại ngày dữ liệu cuối
QUERIES: dict[str, str] = {
    "as_of": "SELECT min(txn_date) AS first_date, max(txn_date) AS as_of_date FROM gold.agg_txn_daily",
    # Tổng quan chi tiêu
    "credit_totals": """
        SELECT count(*) AS customer_cnt, sum(num_cards) AS card_cnt, sum(total_credit_limit) AS total_credit_limit
        FROM gold.customer_360
    """,
    # tổng cả khoảng ngày: cộng kpi_daily theo ngày; khách hoạt động không cộng được nên đếm khách khác nhau
    # trong agg_customer_monthly theo các tháng có ngày nằm trong khoảng
    "range_totals": f"""
        SELECT count(*) AS day_cnt, sum(txn_cnt) AS txn_cnt, sum(purchase_cnt) AS purchase_cnt, sum(gross_amount) AS gross_amount,
               sum(refund_amount) AS refund_amount, sum(net_amount) AS net_amount,
               sum(gross_amount) / nullif(sum(purchase_cnt), 0) AS avg_ticket,
               (SELECT count(DISTINCT user_id) FROM gold.agg_customer_monthly WHERE {MONTH_FILTER}) AS active_users
        FROM gold.kpi_daily WHERE period_start BETWEEN $start AND $end
    """,
    "monthly_trend": MONTHLY_CTE + "SELECT * FROM monthly ORDER BY month",
    "yearly_trend": MONTHLY_CTE + """
        SELECT year(month) AS year, sum(txn_cnt) AS txn_cnt, sum(gross_amount) AS gross_amount, sum(net_amount) AS net_amount,
               bool_and(is_complete_period) AND count(*) = 12 AS is_complete_period
        FROM monthly GROUP BY 1 ORDER BY 1
    """,
    # chỉ số mùa vụ: giá trị ròng của tháng / trung bình tháng của năm đó, lấy trung bình qua các năm đủ 12 tháng trọn vẹn
    "seasonality": MONTHLY_CTE + """
        , complete AS (
            SELECT year(month) AS year, month(month) AS month, net_amount FROM monthly WHERE is_complete_period
        ), full_years AS (
            SELECT year, avg(net_amount) AS month_avg FROM complete GROUP BY 1 HAVING count(*) = 12
        )
        SELECT month, avg(net_amount / month_avg) AS season_index, count(*) AS year_cnt
        FROM complete JOIN full_years USING (year) GROUP BY 1 ORDER BY 1
    """,
    "mcc": f"""
        SELECT mcc_group, sum(txn_cnt) AS txn_cnt, sum(gross_amount) AS gross_amount, sum(refund_amount) AS refund_amount,
               sum(net_amount) AS net_amount, sum(fraud_cnt) AS fraud_cnt, sum(error_cnt) AS error_cnt
        FROM gold.agg_txn_daily WHERE {DAY_FILTER} GROUP BY 1 ORDER BY net_amount DESC
    """,
    "channel_yearly": f"""
        SELECT year(txn_date) AS year, channel, sum(txn_cnt) AS txn_cnt, sum(net_amount) AS net_amount, sum(error_cnt) AS error_cnt,
               sum(fraud_cnt) AS fraud_cnt
        FROM gold.agg_txn_daily WHERE {DAY_FILTER} GROUP BY 1, 2 ORDER BY 1, 2
    """,
    # Khách hàng ($end)
    "customer_totals": f"""
        SELECT count(*) AS customer_cnt, count_if(spend_12m <> 0) AS active_cnt, sum(total_credit_limit) AS total_credit_limit,
               median(debt_to_income) AS median_dti, sum(spend_12m) / 12 AS monthly_spend
        FROM ({CUSTOMERS_SQL})
    """,
    "age_profile": f"""
        SELECT age_band AS label, count(*) AS customer_cnt, avg(spend_12m) AS avg_spend_12m, median(debt_to_income) AS median_dti,
               avg(total_credit_limit) AS avg_credit_limit
        FROM ({CUSTOMERS_SQL}) GROUP BY 1
    """,
    "income_profile": f"""
        SELECT income_band AS label, count(*) AS customer_cnt, avg(spend_12m) AS avg_spend_12m, median(debt_to_income) AS median_dti,
               quantile_cont(total_credit_limit, [0.0, 0.25, 0.5, 0.75, 1.0]) AS credit_limit_box
        FROM ({CUSTOMERS_SQL}) GROUP BY 1
    """,
    "state_profile": f"""
        SELECT state AS label, count(*) AS customer_cnt, avg(spend_12m) AS avg_spend_12m, median(debt_to_income) AS median_dti
        FROM ({CUSTOMERS_SQL}) GROUP BY 1 ORDER BY customer_cnt DESC, label
    """,
    # RFM của gold tính tại ngày dữ liệu cuối, không đổi theo khoảng ngày
    "segments": """
        SELECT rfm_segment AS label, count(*) AS customer_cnt, avg(monetary) AS avg_spend_12m
        FROM gold.customer_360 GROUP BY 1
    """,
    # năm khách giao dịch lần đầu (cohort) × số năm sau đó: số khách còn giao dịch, trong khoảng ngày ($start, $end)
    "cohort": f"""
        WITH months AS (
            SELECT user_id, month_start FROM gold.agg_customer_monthly WHERE {MONTH_FILTER}
        ), first_year AS (
            SELECT user_id, min(year(month_start)) AS cohort_year FROM months GROUP BY 1
        ), active AS (
            SELECT DISTINCT user_id, year(month_start) AS year FROM months
        )
        SELECT cohort_year, year - cohort_year AS years_after, count(*) AS customer_cnt
        FROM active JOIN first_year USING (user_id) GROUP BY 1, 2 ORDER BY 1, 2
    """,
    # Thẻ (ảnh chụp tại ngày dữ liệu cuối)
    "cards": """
        SELECT card_brand, card_type, has_chip, card_cnt, avg_credit_limit, expired_active_cnt, old_pin_cnt, credit_utilization
        FROM gold.card_portfolio ORDER BY card_brand, card_type, has_chip
    """,
    # Rủi ro
    "error_types": f"""
        SELECT error_type, channel, sum(error_cnt) AS error_cnt FROM gold.error_decline_monthly WHERE {MONTH_FILTER} GROUP BY 1, 2 ORDER BY 1, 2
    """,
    "fraud_mcc": f"""
        SELECT mcc_group AS label, sum(txn_cnt) AS txn_cnt, sum(fraud_cnt) AS fraud_cnt
        FROM gold.agg_txn_daily WHERE {DAY_FILTER} GROUP BY 1 ORDER BY 1
    """,
    "fraud_state": f"""
        SELECT location AS label, sum(txn_cnt) AS txn_cnt, sum(fraud_cnt) AS fraud_cnt
        FROM gold.geo_spend_monthly WHERE location_type = 'state' AND {MONTH_FILTER} GROUP BY 1 ORDER BY 1
    """,
    # fraud_hour_dow không có cột thời gian: toàn bộ dữ liệu
    "fraud_hour": "SELECT day_of_week, hour_of_day, txn_cnt, fraud_cnt FROM gold.fraud_hour_dow ORDER BY 1, 2",
    # Báo cáo đối soát: lần chạy thành công mới nhất của từng bước, rule đối soát, tổng theo năm của gold
    "reconcile_steps": f"""
        SELECT source_id, batch_id, rows_read, rows_written, control_total,
               strftime(timezone('{REPORT_TIME_ZONE}', ended_at), '%Y-%m-%d %H:%M:%S') AS ended_at
        FROM gold.ops_ingestion_audit WHERE status = 'success'
        QUALIFY row_number() OVER (PARTITION BY source_id ORDER BY started_at DESC) = 1
    """,
    "reconcile_rules": f"""
        SELECT object, rule_id, status, observed, expected,
               strftime(timezone('{REPORT_TIME_ZONE}', checked_at), '%Y-%m-%d %H:%M:%S') AS checked_at
        FROM gold.ops_dq_results
        WHERE rule_id IN ({", ".join(f"'{rule}'" for rule in RECONCILE_RULES)})
        QUALIFY row_number() OVER (PARTITION BY rule_id ORDER BY checked_at DESC) = 1
        ORDER BY checked_at
    """,
    "reconcile_yearly": """
        SELECT year(txn_date) AS year, sum(txn_cnt) AS txn_cnt, sum(net_amount) AS net_amount, sum(fraud_cnt) AS fraud_cnt
        FROM gold.agg_txn_daily GROUP BY 1 ORDER BY 1
    """,
    "reconcile_dimensions": """
        SELECT (SELECT count(*) FROM gold.customer_360) AS customer_cnt, (SELECT sum(card_cnt) FROM gold.card_portfolio) AS card_cnt
    """,
    # Báo cáo dữ liệu stream (B3): nhật ký các lô nạp từ Kafka (lake/ops/stream_audit chép vào gold)
    # thời điểm trả về dạng epoch (giây) và chuỗi giờ Việt Nam: MIS không cần pytz để đọc TIMESTAMPTZ
    "stream_status": f"""
        SELECT epoch(max(max_event_ts)) AS last_event_epoch, epoch(max(ended_at)) AS last_loaded_epoch,
               strftime(timezone('{REPORT_TIME_ZONE}', max(max_event_ts)), '%Y-%m-%d %H:%M:%S') AS last_event_ts,
               strftime(timezone('{REPORT_TIME_ZONE}', max(ended_at)), '%Y-%m-%d %H:%M:%S') AS last_loaded_at,
               count(DISTINCT batch_id) AS batch_cnt,
               sum(events_written) AS written_cnt, sum(events_rejected) AS rejected_cnt,
               (SELECT count(*) FROM gold.ops_stream_audit WHERE status <> 'success') AS failed_cnt,
               (SELECT sum(lag_after) FROM (
                    SELECT lag_after FROM gold.ops_stream_audit
                    QUALIFY row_number() OVER (PARTITION BY topic, "partition" ORDER BY ended_at DESC) = 1
                )) AS lag_cnt
        FROM gold.ops_stream_audit WHERE status = 'success'
    """,
    "stream_daily": f"""
        SELECT strftime(timezone('{REPORT_TIME_ZONE}', ended_at), '%Y-%m-%d') AS day, topic,
               sum(inserts_written) AS inserts, sum(updates_written) AS updates, sum(events_rejected) AS rejected
        FROM gold.ops_stream_audit WHERE status = 'success'
        GROUP BY 1, 2 ORDER BY 1 DESC, 2
    """,
    "stream_batches": f"""
        SELECT batch_id, topic, "partition", offset_from, offset_to, events_read, inserts_written, updates_written, events_rejected,
               lag_after, status, error_msg, strftime(timezone('{REPORT_TIME_ZONE}', ended_at), '%Y-%m-%d %H:%M:%S') AS ended_at
        FROM gold.ops_stream_audit ORDER BY ended_at DESC, topic, "partition" LIMIT 15
    """,
    # Báo cáo rủi ro tín dụng: theo nhóm thu nhập × FICO, và danh sách khách vượt ngưỡng
    "risk_groups": f"""
        SELECT income_band, fico_band, count(*) AS customer_cnt, count_if(high_dti) AS high_dti_cnt,
               count_if(high_utilization) AS high_utilization_cnt, count_if(high_dti AND high_utilization) AS both_cnt,
               median(debt_to_income) AS median_dti, sum(total_credit_limit) FILTER (WHERE high_dti OR high_utilization) AS flagged_credit_limit
        FROM ({RISK_CUSTOMERS_SQL}) GROUP BY 1, 2
    """,
    "risk_customers": f"""
        SELECT * FROM ({RISK_CUSTOMERS_SQL}) WHERE high_dti OR high_utilization
        ORDER BY high_dti AND high_utilization DESC, utilization DESC NULLS LAST, debt_to_income DESC, user_id
    """,
}

CACHE: dict[tuple, tuple[float, list[dict]]] = {}


class DataUpdatingError(Exception):
    """File warehouse đang bị tiến trình khác ghi (dbt đang chạy): chưa đọc được."""


def run_sql(sql: str, parameters: dict | None = None) -> list[dict]:
    """Mở warehouse chỉ đọc, chạy một câu SQL rồi đóng ngay (không giữ khoá file, để dbt còn ghi được).

    Args:
        sql: Câu SELECT.
        parameters: Tham số có tên của câu SQL (``$start``, ``$end``, ``$limit``).

    Returns:
        Mỗi hàng là một dict tên cột → giá trị.

    Raises:
        DataUpdatingError: Khi file đang bị ghi.
    """
    try:
        connection = duckdb.connect(WAREHOUSE_PATH, read_only=True)
    except duckdb.IOException as error:
        raise DataUpdatingError(str(error)) from error
    try:
        cursor = connection.execute(sql, parameters or {})
        names = []
        for column in cursor.description:
            names.append(column[0])
        rows = []
        for values in cursor.fetchall():
            rows.append(dict(zip(names, values)))
        return rows
    finally:
        connection.close()


def data_version() -> float:
    """Thời điểm sửa file warehouse (giây, epoch): đổi khi dbt hoặc publish_ops ghi xong. Không mở file nên không giữ khoá.

    Returns:
        mtime của file warehouse.
    """
    return Path(WAREHOUSE_PATH).stat().st_mtime


def published_marker(warehouse_path: str) -> Path:
    """File đánh dấu gold đã ghi xong cả lượt: ``publish_ops`` (bước ghi cuối của ``cc_elt``, ``cc_stream``) chạm file này sau khi đóng warehouse.

    Args:
        warehouse_path: Đường dẫn file warehouse.duckdb.

    Returns:
        Đường dẫn ``<warehouse>.published``.
    """
    return Path(warehouse_path + PUBLISHED_SUFFIX)


def published_version() -> tuple[float, bool]:
    """Phiên bản gold mà dashboard theo dõi, và warehouse có đang được dựng lại không. Không mở file nên không giữ khoá.

    File warehouse đổi nhiều lần trong một lượt (silver, rồi gold, rồi ops); file đánh dấu chỉ đổi một lần khi cả lượt
    ghi xong, nên dashboard chỉ tải lại một lần, với số liệu gold mới. Chưa có file đánh dấu thì lấy mtime file warehouse.

    Returns:
        (mtime file đánh dấu, giây epoch; True nếu warehouse được ghi sau lần đánh dấu cuối, tức dbt đang dựng lại).
    """
    warehouse_time = data_version()
    try:
        marker_time = published_marker(WAREHOUSE_PATH).stat().st_mtime
    except FileNotFoundError:
        return warehouse_time, False
    return marker_time, warehouse_time > marker_time


def query(name: str, sql: str, parameters: dict | None = None) -> list[dict]:
    """Kết quả của một câu SQL; file chưa đổi từ lần trước thì trả kết quả đã cache, không mở file.

    Args:
        name: Tên câu SQL (khoá cache cùng tham số).
        sql: Câu SELECT.
        parameters: Tham số có tên của câu SQL (``$start``, ``$end``, ``$limit``).

    Returns:
        Danh sách hàng.

    Raises:
        DataUpdatingError: Khi file đang bị ghi và chưa có kết quả cũ trong cache.
    """
    modified_time = data_version()
    key = (name, tuple(sorted((parameters or {}).items())))
    cached = CACHE.get(key)
    if cached is not None and cached[0] == modified_time:
        return cached[1]
    try:
        rows = run_sql(sql, parameters)
    except DataUpdatingError:
        # dbt đang ghi: trả kết quả cũ nếu có
        if cached is not None:
            return cached[1]
        raise
    CACHE[key] = (modified_time, rows)
    return rows


def fetch(name: str, parameters: dict | None = None) -> list[dict]:
    """Chạy câu SQL cố định có tên ``name`` trong ``QUERIES``.

    Args:
        name: Khoá của ``QUERIES``.
        parameters: Tham số có tên, ví dụ ``{"start": date, "end": date}``.

    Returns:
        Danh sách hàng.
    """
    return query(name, QUERIES[name], parameters)


def fetch_kpi(period: str, limit: int, start: date, end: date) -> list[dict]:
    """``limit`` kỳ gần nhất trong khoảng ngày của bảng KPI theo kỳ (mới nhất đứng đầu).

    Args:
        period: ``daily``, ``weekly`` hoặc ``monthly`` (chỉ nhận giá trị trong ``PERIOD_TABLES``).
        limit: Số kỳ.
        start: Ngày đầu.
        end: Ngày cuối.

    Returns:
        Danh sách hàng.
    """
    sql = KPI_SQL.format(table=PERIOD_TABLES[period], suffix=PERIOD_CHANGE_SUFFIX[period])
    return query(f"kpi_{period}", sql, {"limit": limit, "start": start, "end": end})


def to_json_value(value: object) -> object:
    """Đổi giá trị DuckDB sang giá trị JSON được: tiền thành số thực, ngày thành chuỗi ISO, danh sách đổi từng phần tử.

    Args:
        value: Giá trị một ô.

    Returns:
        Giá trị JSON được.
    """
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, list):
        converted = []
        for item in value:
            converted.append(to_json_value(item))
        return converted
    return value
