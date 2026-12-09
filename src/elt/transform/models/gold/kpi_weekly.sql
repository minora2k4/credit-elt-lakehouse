-- KPI theo tuần ISO (thứ Hai đến Chủ nhật). Cùng kỳ năm trước: cùng iso_week của iso_year − 1, tuần 53 thì rỗng.
-- Incremental: chỉ ghi lại các tuần từ tuần có giao dịch mới (macro refresh_from); tuần trước đó lấy từ bảng để tính cột so sánh.
{{ config(materialized='incremental', unique_key='period_start', incremental_strategy='delete+insert', on_schema_change='fail') }}
with as_of as (
    select as_of_date, date_trunc('week', date_trunc('year', first_txn_date))::date as first_week from {{ ref('ref_as_of') }}
),

{% if is_incremental() -%}
refresh as (
    select {{ refresh_from("date_trunc('week', txn_date)::date", 'period_start') }} as from_period
),

{% endif -%}
weeks as (
    select unnest(generate_series(first_week, as_of_date, interval 1 week))::date as period_start
    from as_of
),

calendar as (
    select period_start, isoyear(period_start) as iso_year, weekofyear(period_start) as iso_week
    from weeks
),

weekly as (
    select date_trunc('week', txn_date)::date as period_start, {{ kpi_measures() }}, max(loaded_at) as loaded_at
    from {{ ref('fct_transactions') }}
    {% if is_incremental() -%}
    where txn_date >= (select from_period from refresh)
    {% endif -%}
    group by 1
    {% if is_incremental() -%}
    union all by name
    select period_start, {{ kpi_columns() }}
    from {{ this }}
    where period_start < (select from_period from refresh) and txn_cnt > 0
    {% endif -%}
),

base as (
    select
        calendar.*,
        coalesce(weekly.txn_cnt, 0) as txn_cnt,
        coalesce(weekly.purchase_cnt, 0) as purchase_cnt,
        coalesce(weekly.gross_amount, 0)::decimal(18, 2) as gross_amount,
        coalesce(weekly.refund_amount, 0)::decimal(18, 2) as refund_amount,
        coalesce(weekly.net_amount, 0)::decimal(18, 2) as net_amount,
        weekly.avg_ticket,
        coalesce(weekly.active_users, 0) as active_users,
        coalesce(weekly.active_cards, 0) as active_cards,
        weekly.online_rate,
        weekly.foreign_rate,
        weekly.fraud_rate,
        weekly.fraud_amount_rate,
        weekly.error_rate,
        weekly.loaded_at
    from calendar
    left join weekly using (period_start)
),

with_previous as (
    select
        *,
        lag(txn_cnt) over (order by period_start) as previous_txn_cnt,
        lag(net_amount) over (order by period_start) as previous_net_amount,
        lag(active_users) over (order by period_start) as previous_active_users
    from base
)

select
    cur.period_start,
    (cur.period_start + 6)::date as period_end,
    cur.txn_cnt,
    cur.purchase_cnt,
    cur.gross_amount,
    cur.refund_amount,
    cur.net_amount,
    cur.avg_ticket,
    cur.active_users,
    cur.active_cards,
    cur.online_rate,
    cur.foreign_rate,
    cur.fraud_rate,
    cur.fraud_amount_rate,
    cur.error_rate,
    (cur.period_start + 6)::date <= (select as_of_date from as_of) as is_complete_period,
    {{ pct_change('cur.txn_cnt', 'cur.previous_txn_cnt') }} as txn_cnt_wow,
    {{ pct_change('cur.net_amount', 'cur.previous_net_amount') }} as net_amount_wow,
    {{ pct_change('cur.active_users', 'cur.previous_active_users') }} as active_users_wow,
    {{ pct_change('cur.txn_cnt', 'last_year.txn_cnt') }} as txn_cnt_yoy,
    {{ pct_change('cur.net_amount', 'last_year.net_amount') }} as net_amount_yoy,
    {{ pct_change('cur.active_users', 'last_year.active_users') }} as active_users_yoy,
    cur.loaded_at
from with_previous as cur
left join base as last_year
    on last_year.iso_year = cur.iso_year - 1
    and last_year.iso_week = cur.iso_week
{% if is_incremental() -%}
where cur.period_start >= (select from_period from refresh)
{% endif -%}
order by cur.period_start
