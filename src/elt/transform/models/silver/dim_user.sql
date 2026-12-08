-- Chủ thẻ: đổi kiểu từ bronze, kèm band. Không có PII trực tiếp.
-- Bảng gốc ∪ users_changes (B3), mỗi user giữ bản mới nhất: user mới có ngay, user sửa thông tin thì band đổi theo.
with typed as (
    select
        "user"::integer as user_id,
        current_age::integer as current_age,
        birth_year::integer as birth_year,
        gender,
        state,
        zipcode,
        {{ money_to_decimal('per_capita_income_zipcode') }} as zip_per_capita_income_usd,
        {{ money_to_decimal('yearly_income_person') }} as yearly_income_usd,
        {{ money_to_decimal('total_debt') }} as total_debt_usd,
        fico_score::integer as fico_score,
        num_credit_cards::integer as num_credit_cards,
        _ingested_at as loaded_at
    from {{ latest_with_changes('users', ['"user"::bigint']) }}
)

select
    user_id,
    birth_year,
    {{ age_band('current_age') }} as age_band,
    gender,
    state,
    zipcode,
    zip_per_capita_income_usd,
    yearly_income_usd,
    {{ income_band('yearly_income_usd') }} as income_band,
    total_debt_usd,
    round(total_debt_usd / nullif(yearly_income_usd, 0), 4)::decimal(8, 4) as debt_to_income,
    fico_score,
    {{ fico_band('fico_score') }} as fico_band,
    num_credit_cards,
    loaded_at
from typed
