-- KPI theo tháng. Lịch liên tục nên tháng trước là dòng liền trước, cùng kỳ năm trước là dòng cách 12.
-- Incremental: chỉ ghi lại các tháng từ tháng có giao dịch mới (macro refresh_from); tháng trước đó lấy từ bảng để tính cột so sánh.
{{ config(materialized='incremental', unique_key='period_start', incremental_strategy='delete+insert', on_schema_change='fail') }}
with as_of as (
    select as_of_date, date_trunc('year', first_txn_date)::date as first_month from {{ ref('ref_as_of') }}
),

{% if is_incremental() -%}
refresh as (
    select {{ refresh_from(month_start('txn_date'), 'period_start') }} as from_period
),

{% endif -%}
calendar as (
    select unnest(generate_series(first_month, as_of_date, interval 1 month))::date as period_start
    from as_of
),

monthly as (
    select {{ month_start('txn_date') }} as period_start, {{ kpi_measures() }}, max(loaded_at) as loaded_at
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
        calendar.period_start,
        coalesce(monthly.txn_cnt, 0) as txn_cnt,
        coalesce(monthly.purchase_cnt, 0) as purchase_cnt,
        coalesce(monthly.gross_amount, 0)::decimal(18, 2) as gross_amount,
        coalesce(monthly.refund_amount, 0)::decimal(18, 2) as refund_amount,
        coalesce(monthly.net_amount, 0)::decimal(18, 2) as net_amount,
        monthly.avg_ticket,
        coalesce(monthly.active_users, 0) as active_users,
        coalesce(monthly.active_cards, 0) as active_cards,
        monthly.online_rate,
        monthly.foreign_rate,
        monthly.fraud_rate,
        monthly.fraud_amount_rate,
        monthly.error_rate,
        monthly.loaded_at
    from calendar
    left join monthly using (period_start)
)

select
    period_start,
    (period_start + interval 1 month - interval 1 day)::date as period_end,
    txn_cnt,
    purchase_cnt,
    gross_amount,
    refund_amount,
    net_amount,
    avg_ticket,
    active_users,
    active_cards,
    online_rate,
    foreign_rate,
    fraud_rate,
    fraud_amount_rate,
    error_rate,
    (period_start + interval 1 month - interval 1 day)::date <= (select as_of_date from as_of) as is_complete_period,
    {{ pct_change('txn_cnt', 'lag(txn_cnt, 1) over w') }} as txn_cnt_mom,
    {{ pct_change('net_amount', 'lag(net_amount, 1) over w') }} as net_amount_mom,
    {{ pct_change('active_users', 'lag(active_users, 1) over w') }} as active_users_mom,
    {{ pct_change('txn_cnt', 'lag(txn_cnt, 12) over w') }} as txn_cnt_yoy,
    {{ pct_change('net_amount', 'lag(net_amount, 12) over w') }} as net_amount_yoy,
    {{ pct_change('active_users', 'lag(active_users, 12) over w') }} as active_users_yoy,
    loaded_at
from base
window w as (order by period_start)
{% if is_incremental() -%}
qualify period_start >= (select from_period from refresh)
{% endif -%}
order by period_start
