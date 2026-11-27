{{ config(severity='error', meta={'rule_id': 'SS1', 'expected': 'không có cột PII, PAN, CVV; không có giá trị 15-16 số trong dim_card'}) }}

select table_schema || '.' || table_name || '.' || column_name as problem
from information_schema.columns
where table_catalog = current_database()
    and table_schema = 'silver'
    and lower(column_name) in ('person', 'address', 'apartment', 'latitude', 'longitude', 'birth_month', 'cvv', 'card_number', 'pan')

union all

select 'dim_card.pan_token ' || card_key
from {{ ref('dim_card') }}
where regexp_matches(pan_token, '^[0-9]{15,16}$')
