-- Chi tiêu theo tháng × nơi bán (bang Mỹ, nước ngoài hoặc ONLINE); fraud_cnt để xem gian lận theo bang.
select
    {{ month_start('txn_date') }} as month_start,
    {{ merchant_location() }} as location,
    {{ merchant_location_type() }} as location_type,
    sum(amount_usd)::decimal(18, 2) as spend_amount,
    count(*) as txn_cnt,
    count_if(is_fraud) as fraud_cnt
from {{ ref('fct_transactions') }}
group by all
order by month_start, location
