-- Chi tiêu theo tháng × nơi bán (bang Mỹ, nước ngoài hoặc ONLINE); fraud_cnt để xem gian lận theo bang.
-- Incremental: chỉ ghi lại các tháng từ tháng có giao dịch mới (macro refresh_from).
{{ config(materialized='incremental', unique_key='month_start', incremental_strategy='delete+insert', on_schema_change='fail') }}

select
    {{ month_start('txn_date') }} as month_start,
    {{ merchant_location() }} as location,
    {{ merchant_location_type() }} as location_type,
    sum(amount_usd)::decimal(18, 2) as spend_amount,
    count(*) as txn_cnt,
    count_if(is_fraud) as fraud_cnt,
    max(loaded_at) as loaded_at
from {{ ref('fct_transactions') }}
{% if is_incremental() -%}
where txn_date >= {{ refresh_from(month_start('txn_date'), 'month_start') }}
{% endif -%}
group by all
order by month_start, location
