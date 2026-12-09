-- KPI theo ngày: dựng từ lịch đến as_of_date, ngày không có giao dịch có số đếm 0 và tỉ lệ rỗng.
-- Tính thẳng từ fct_transactions; so sánh: kỳ trước (ngày hôm trước) và cùng kỳ năm trước (cùng ngày-tháng, 29/2 thì rỗng).
-- Incremental: chỉ ghi lại các ngày từ ngày có giao dịch mới (macro refresh_from); ngày trước đó lấy từ bảng để tính cột so sánh.
{{ config(materialized='incremental', unique_key='period_start', incremental_strategy='delete+insert', on_schema_change='fail') }}

with as_of as (
    select as_of_date, date_trunc('year', first_txn_date)::date as first_day from {{ ref('ref_as_of') }}
),

{% if is_incremental() -%}
refresh as (
    select {{ refresh_from('txn_date', 'period_start') }} as from_period
),

{% endif -%}
days as (
    select unnest(generate_series(first_day, as_of_date, interval 1 day))::date as period_start
    from as_of
),

calendar as (
    select
        period_start,
        year(period_start) as year_number,
        month(period_start) as month_number,
        day(period_start) as day_number
    from days
),

daily as (
    select txn_date as period_start, {{ kpi_measures() }}, max(loaded_at) as loaded_at
    from {{ ref('fct_transactions') }}
    {% if is_incremental() -%}
    where txn_date >= (select from_period from refresh)
    {% endif -%}
    group by txn_date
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
        coalesce(daily.txn_cnt, 0) as txn_cnt,
        coalesce(daily.purchase_cnt, 0) as purchase_cnt,
        coalesce(daily.gross_amount, 0)::decimal(18, 2) as gross_amount,
        coalesce(daily.refund_amount, 0)::decimal(18, 2) as refund_amount,
        coalesce(daily.net_amount, 0)::decimal(18, 2) as net_amount,
        daily.avg_ticket,
        coalesce(daily.active_users, 0) as active_users,
        coalesce(daily.active_cards, 0) as active_cards,
        daily.online_rate,
        daily.foreign_rate,
        daily.fraud_rate,
        daily.fraud_amount_rate,
        daily.error_rate,
        daily.loaded_at
    from calendar
    left join daily using (period_start)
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
    cur.period_start as period_end,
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
    cur.period_start <= (select as_of_date from as_of) as is_complete_period,
    {{ pct_change('cur.txn_cnt', 'cur.previous_txn_cnt') }} as txn_cnt_dod,
    {{ pct_change('cur.net_amount', 'cur.previous_net_amount') }} as net_amount_dod,
    {{ pct_change('cur.active_users', 'cur.previous_active_users') }} as active_users_dod,
    {{ pct_change('cur.txn_cnt', 'last_year.txn_cnt') }} as txn_cnt_yoy,
    {{ pct_change('cur.net_amount', 'last_year.net_amount') }} as net_amount_yoy,
    {{ pct_change('cur.active_users', 'last_year.active_users') }} as active_users_yoy,
    cur.loaded_at
from with_previous as cur
left join base as last_year
    on last_year.year_number = cur.year_number - 1
    and last_year.month_number = cur.month_number
    and last_year.day_number = cur.day_number
{% if is_incremental() -%}
where cur.period_start >= (select from_period from refresh)
{% endif -%}
order by cur.period_start
