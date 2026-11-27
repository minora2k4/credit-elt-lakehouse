-- Danh mục thẻ theo hãng × loại × có chip. credit_utilization = (chi tiêu ròng 12 tháng cuối / 12) / tổng hạn mức, trên thẻ có hạn mức > 0.
with as_of as (
    select as_of_date, as_of_date - 365 as window_start from {{ ref('ref_as_of') }}
),

card_activity as (
    select
        fct.card_key,
        coalesce(sum(fct.amount_usd) filter (where fct.txn_date > as_of.window_start), 0) as spend_12m,
        count(*) filter (where fct.txn_date >= (dim_card.expires_month + interval 1 month)::date) > 0 as used_after_expiry
    from {{ ref('fct_transactions') }} as fct
    inner join {{ ref('dim_card') }} as dim_card on dim_card.card_key = fct.card_key
    cross join as_of
    group by fct.card_key
)

select
    dim_card.card_brand,
    dim_card.card_type,
    dim_card.has_chip,
    count(*)::integer as card_cnt,
    avg(dim_card.credit_limit_usd) filter (where dim_card.credit_limit_usd > 0)::decimal(18, 2) as avg_credit_limit,
    count_if(coalesce(card_activity.used_after_expiry, false))::integer as expired_active_cnt,
    count_if(dim_card.pin_last_changed_year <= year(as_of.as_of_date) - 10)::integer as old_pin_cnt,
    (sum(coalesce(card_activity.spend_12m, 0)) filter (where dim_card.credit_limit_usd > 0) / 12
        / nullif(sum(dim_card.credit_limit_usd) filter (where dim_card.credit_limit_usd > 0), 0))::double as credit_utilization
from {{ ref('dim_card') }} as dim_card
cross join as_of
left join card_activity using (card_key)
group by dim_card.card_brand, dim_card.card_type, dim_card.has_chip
order by dim_card.card_brand, dim_card.card_type, dim_card.has_chip
