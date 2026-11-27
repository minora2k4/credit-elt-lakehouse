-- Lỗi giao dịch theo tháng × loại lỗi × kênh. Giao dịch có hai lỗi được đếm ở cả hai loại; tỉ lệ lỗi tính ở nơi đọc từ agg_txn_daily.
with errors as (
    select {{ month_start('txn_date') }} as month_start, channel, unnest(error_list) as error_type
    from {{ ref('fct_transactions') }}
    where has_error
)

select
    month_start,
    error_type,
    channel,
    count(*)::integer as error_cnt
from errors
group by all
order by month_start, error_type, channel
