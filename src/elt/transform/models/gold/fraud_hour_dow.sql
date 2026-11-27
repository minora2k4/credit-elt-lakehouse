-- Gian lận theo thứ (ISO, 1 = thứ Hai) × giờ (giờ địa phương của giao dịch). Luôn đủ 168 dòng.
with grid as (
    select day_of_week, hour_of_day
    from range(1, 8) as days(day_of_week)
    cross join range(0, 24) as hours(hour_of_day)
),

observed as (
    select
        isodow(txn_ts) as day_of_week,
        hour(txn_ts) as hour_of_day,
        count(*) as txn_cnt,
        count_if(is_fraud) as fraud_cnt
    from {{ ref('fct_transactions') }}
    group by all
)

select
    grid.day_of_week::integer as day_of_week,
    grid.hour_of_day::integer as hour_of_day,
    coalesce(observed.txn_cnt, 0) as txn_cnt,
    coalesce(observed.fraud_cnt, 0) as fraud_cnt,
    observed.fraud_cnt::double / nullif(observed.txn_cnt, 0) as fraud_rate
from grid
left join observed using (day_of_week, hour_of_day)
order by grid.day_of_week, grid.hour_of_day
