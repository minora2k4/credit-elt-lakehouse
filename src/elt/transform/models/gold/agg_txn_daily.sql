-- Tổng hợp theo ngày × kênh × nhóm MCC. Chỉ có số cộng được (đếm, tiền); tỉ lệ tính lại ở nơi đọc.
-- Incremental: chỉ ghi lại các ngày từ ngày có giao dịch mới (macro refresh_from).
{{ config(materialized='incremental', unique_key='txn_date', incremental_strategy='delete+insert', on_schema_change='fail') }}

select
    fct.txn_date,
    fct.channel,
    dim_mcc.mcc_group,
    count(*) as txn_cnt,
    coalesce(sum(fct.amount_usd) filter (where not fct.is_refund), 0)::decimal(18, 2) as gross_amount,
    coalesce(-sum(fct.amount_usd) filter (where fct.is_refund), 0)::decimal(18, 2) as refund_amount,
    sum(fct.amount_usd)::decimal(18, 2) as net_amount,
    count_if(fct.is_fraud) as fraud_cnt,
    coalesce(sum(fct.amount_usd) filter (where fct.is_fraud and not fct.is_refund), 0)::decimal(18, 2) as fraud_amount,
    count_if(fct.has_error) as error_cnt,
    max(fct.loaded_at) as loaded_at
from {{ ref('fct_transactions') }} as fct
inner join {{ ref('dim_mcc') }} as dim_mcc on dim_mcc.mcc = fct.mcc
{% if is_incremental() -%}
where fct.txn_date >= {{ refresh_from('txn_date', 'txn_date') }}
{% endif -%}
group by fct.txn_date, fct.channel, dim_mcc.mcc_group
order by fct.txn_date, fct.channel, dim_mcc.mcc_group
