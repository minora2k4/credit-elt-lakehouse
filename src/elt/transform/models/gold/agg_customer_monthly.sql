-- Chi tiêu của từng chủ thẻ theo tháng (chỉ tháng có giao dịch). top_mcc_group: nhóm có gross_amount lớn nhất, hoà thì theo chữ cái.
with by_group as (
    select
        fct.user_id,
        {{ month_start('fct.txn_date') }} as month_start,
        dim_mcc.mcc_group,
        count(*) as txn_cnt,
        count_if(not fct.is_refund) as purchase_cnt,
        count_if(fct.is_online) as online_cnt,
        coalesce(sum(fct.amount_usd) filter (where not fct.is_refund), 0) as gross_amount,
        sum(fct.amount_usd) as net_amount
    from {{ ref('fct_transactions') }} as fct
    inner join {{ ref('dim_mcc') }} as dim_mcc on dim_mcc.mcc = fct.mcc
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
        arg_max(mcc_group, (gross_amount, mcc_group)) as top_mcc_group
    from by_group
    group by user_id, month_start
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
    end as spend_mom
from by_month
window w as (partition by user_id order by month_start)
order by month_start, user_id
