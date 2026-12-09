-- Lỗi giao dịch theo tháng × loại lỗi × kênh. Giao dịch có hai lỗi được đếm ở cả hai loại; tỉ lệ lỗi tính ở nơi đọc từ agg_txn_daily.
-- Incremental: chỉ ghi lại các tháng từ tháng có giao dịch mới (macro refresh_from); loaded_at tính trên mọi giao dịch của tháng.
{{ config(materialized='incremental', unique_key='month_start', incremental_strategy='delete+insert', on_schema_change='fail') }}

with scoped as (
    select txn_date, channel, has_error, error_list, loaded_at
    from {{ ref('fct_transactions') }}
    {% if is_incremental() -%}
    where txn_date >= {{ refresh_from(month_start('txn_date'), 'month_start') }}
    {% endif -%}
),

month_loaded as (
    select {{ month_start('txn_date') }} as month_start, max(loaded_at) as loaded_at
    from scoped
    group by 1
),

errors as (
    select {{ month_start('txn_date') }} as month_start, channel, unnest(error_list) as error_type
    from scoped
    where has_error
)

select
    errors.month_start,
    errors.error_type,
    errors.channel,
    count(*)::integer as error_cnt,
    any_value(month_loaded.loaded_at) as loaded_at
from errors
inner join month_loaded using (month_start)
group by errors.month_start, errors.error_type, errors.channel
order by errors.month_start, errors.error_type, errors.channel
