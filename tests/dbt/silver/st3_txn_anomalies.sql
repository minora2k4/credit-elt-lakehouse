{{ config(severity='warn', meta={'rule_id': 'ST3', 'expected': 'giao dịch trong khoảng tháng mở tài khoản đến tháng hết hạn của thẻ; kênh Chip không có thành phố ONLINE'}) }}

select f.txn_key
from {{ ref('fct_transactions') }} as f
inner join {{ ref('dim_card') }} as c using (card_key)
where {{ unpublished_transactions('f') }} and (
    date_trunc('month', f.txn_date) > c.expires_month
    or date_trunc('month', f.txn_date) < c.acct_open_month
    or (f.channel = 'Chip' and f.is_online)
)
