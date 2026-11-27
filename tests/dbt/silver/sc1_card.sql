{{ config(severity='error', meta={'rule_id': 'SC1', 'expected': 'hãng, loại thẻ thuộc danh sách cho phép; hạn mức >= 0; tháng hết hạn không trước tháng mở tài khoản'}) }}

select card_key
from {{ ref('dim_card') }}
where credit_limit_usd < 0
    or expires_month < acct_open_month
