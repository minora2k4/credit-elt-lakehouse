-- Thẻ: đổi kiểu từ bronze. Chỉ có token của PAN, không có CVV.
-- Bảng gốc ∪ cards_changes (B3), mỗi thẻ giữ bản mới nhất.
select
    "user"::integer || '-' || card_index::integer as card_key,
    "user"::integer as user_id,
    card_index::integer as card_index,
    card_brand,
    card_type,
    pan_token,
    pan_bin6,
    pan_last4,
    has_chip = 'YES' as has_chip,
    cards_issued::integer as cards_issued,
    {{ money_to_decimal('credit_limit') }} as credit_limit_usd,
    strptime('01/' || expires, '%d/%m/%Y')::date as expires_month,
    strptime('01/' || acct_open_date, '%d/%m/%Y')::date as acct_open_month,
    year_pin_last_changed::integer as pin_last_changed_year,
    card_on_dark_web = 'Yes' as card_on_dark_web,
    _ingested_at as loaded_at
from {{ latest_with_changes('cards', ['"user"::bigint', 'card_index::bigint']) }}
