-- Hồ sơ chủ thẻ: band từ dim_user, số liệu giao dịch, điểm RFM. Không có tên, địa chỉ.
-- R theo ngưỡng cố định (gần mọi người mua trong 7 ngày cuối); F và M chia 5 nhóm, hoà thì theo user_id để kết quả không đổi giữa các lần chạy.
with as_of as (
    select as_of_date, as_of_date - 365 as window_start from {{ ref('ref_as_of') }}
),

spending as (
    select
        user_id,
        max(txn_date) as last_txn_date,
        sum(amount_usd) as ltv_amount,
        count_if(is_fraud) as fraud_txn_cnt,
        count(*) filter (where txn_date > window_start) as frequency,
        coalesce(sum(amount_usd) filter (where txn_date > window_start), 0) as monetary
    from {{ ref('fct_transactions') }}
    cross join as_of
    group by user_id
),

limits as (
    select user_id, sum(credit_limit_usd) as total_credit_limit
    from {{ ref('dim_card') }}
    group by user_id
),

scored as (
    select
        dim_user.user_id,
        dim_user.age_band,
        dim_user.income_band,
        dim_user.fico_band,
        dim_user.state,
        dim_user.num_credit_cards as num_cards,
        limits.total_credit_limit::decimal(18, 2) as total_credit_limit,
        dim_user.debt_to_income::double as debt_to_income,
        coalesce(spending.ltv_amount, 0)::decimal(18, 2) as ltv_amount,
        spending.last_txn_date,
        (as_of.as_of_date - spending.last_txn_date)::integer as recency_days,
        coalesce(spending.frequency, 0)::integer as frequency,
        coalesce(spending.monetary, 0)::decimal(18, 2) as monetary,
        coalesce(spending.fraud_txn_cnt, 0)::integer as fraud_txn_cnt
    from {{ ref('dim_user') }} as dim_user
    cross join as_of
    left join spending using (user_id)
    left join limits using (user_id)
),

scores as (
    select
        *,
        case
            when recency_days <= 7 then 5
            when recency_days <= 30 then 4
            when recency_days <= 90 then 3
            when recency_days <= 365 then 2
            else 1
        end as r_score,
        ntile(5) over (order by frequency, user_id) as f_score,
        ntile(5) over (order by monetary, user_id) as m_score
    from scored
)

select
    user_id,
    age_band,
    income_band,
    fico_band,
    state,
    num_cards,
    total_credit_limit,
    debt_to_income,
    ltv_amount,
    last_txn_date,
    recency_days,
    frequency,
    monetary,
    r_score::integer as r_score,
    f_score::integer as f_score,
    m_score::integer as m_score,
    case
        when r_score >= 4 and f_score >= 4 and m_score >= 4 then 'Champions'
        when r_score >= 3 and f_score >= 3 then 'Loyal'
        when r_score >= 3 then 'Potential'
        when r_score = 2 then 'At risk'
        else 'Lost'
    end as rfm_segment,
    fraud_txn_cnt
from scores
order by user_id
