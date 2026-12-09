-- Chi tiêu của từng chủ thẻ theo tháng (chỉ tháng có giao dịch). top_mcc_group: nhóm có gross_amount lớn nhất, hoà thì theo chữ cái.
-- Incremental: chỉ ghi lại các tháng từ tháng có giao dịch mới (macro refresh_from); tháng liền trước lấy từ bảng để tính spend_mom.
{{ config(materialized='incremental', unique_key='month_start', incremental_strategy='delete+insert', on_schema_change='fail') }}

{% if is_incremental() -%}
with refresh as (
    select {{ refresh_from(month_start('txn_date'), 'month_start') }} as from_month
),

by_group as (
{%- else -%}
with by_group as (
{%- endif %}
    select
        fct.user_id,
        {{ month_start('fct.txn_date') }} as month_start,
        dim_mcc.mcc_group,
        count(*) as txn_cnt,
        count_if(not fct.is_refund) as purchase_cnt,
        count_if(fct.is_online) as online_cnt,
        coalesce(sum(fct.amount_usd) filter (where not fct.is_refund), 0) as gross_amount,
        sum(fct.amount_usd) as net_amount,
        max(fct.loaded_at) as loaded_at
    from {{ ref('fct_transactions') }} as fct
    inner join {{ ref('dim_mcc') }} as dim_mcc on dim_mcc.mcc = fct.mcc
    {% if is_incremental() -%}
    where fct.txn_date >= (select from_month from refresh)
    {% endif -%}
    group by all
),

by_month as (
    select
        user_id,
        month_start,
        sum(net_amount)::decimal(18, 2) as spend_amount,
        sum(txn_cnt)::integer as txn_cnt,
        (sum(gross_amount) / nullif(sum(purchase_cnt), 0))::decimal(18, 2) as avg_ticket,
        sum(online_cnt)::double / sum(txn_cnt) as online_rate,
        arg_max(mcc_group, (gross_amount, mcc_group)) as top_mcc_group,
        max(loaded_at) as loaded_at
    from by_group
    group by user_id, month_start
    {% if is_incremental() -%}
    union all by name
    select user_id, month_start, spend_amount
    from {{ this }}
    where month_start = (select from_month from refresh) - interval 1 month
    {% endif -%}
)

select
    month_start,
    user_id,
    spend_amount,
    txn_cnt,
    avg_ticket,
    online_rate,
    top_mcc_group,
    case
        when lag(month_start) over w = month_start - interval 1 month and lag(spend_amount) over w > 0
        then (spend_amount - lag(spend_amount) over w)::double / lag(spend_amount) over w
    end as spend_mom,
    loaded_at
from by_month
window w as (partition by user_id order by month_start)
{% if is_incremental() -%}
qualify month_start >= (select from_month from refresh)
{% endif -%}
order by month_start, user_id
