{{ config(severity='error', meta={'rule_id': 'ST2', 'expected': 'ngày từ 1991, tiền trong ±100,000; online không có bang, nước, zip; kênh Online thì thành phố ONLINE; có bang thì zip 5 số, mã bang đã biết; lỗi thuộc 7 loại đã biết'}) }}

select txn_key
from {{ ref('fct_transactions') }}
where {{ unpublished_transactions() }} and (
    txn_date < date '1991-01-01'
    or abs(amount_usd) > 100000
    or (is_online and (merchant_state_code is not null or merchant_country is not null or merchant_zip is not null))
    or (channel = 'Online' and not is_online)
    or (merchant_state_code is not null and (merchant_zip is null or not regexp_matches(merchant_zip, '^[0-9]{5}$')))
    or merchant_state_code not in (
        'AA', 'AK', 'AL', 'AR', 'AZ', 'CA', 'CO', 'CT', 'DC', 'DE', 'FL', 'GA', 'HI', 'IA', 'ID', 'IL', 'IN', 'KS',
        'KY', 'LA', 'MA', 'MD', 'ME', 'MI', 'MN', 'MO', 'MS', 'MT', 'NC', 'ND', 'NE', 'NH', 'NJ', 'NM', 'NV', 'NY',
        'OH', 'OK', 'OR', 'PA', 'RI', 'SC', 'SD', 'TN', 'TX', 'UT', 'VA', 'VT', 'WA', 'WI', 'WV', 'WY'
    )
    or not list_has_all(
        ['Insufficient Balance', 'Bad PIN', 'Technical Glitch', 'Bad Card Number', 'Bad CVV', 'Bad Expiration', 'Bad Zipcode'],
        error_list
    )
)
