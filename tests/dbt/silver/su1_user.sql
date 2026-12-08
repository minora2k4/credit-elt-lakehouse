{{ config(severity='error', meta={'rule_id': 'SU1', 'expected': 'FICO 300-850, thu nhập > 0, nợ >= 0, năm sinh 1900-2010, tuổi lệch không quá 1 so với 2020 - năm sinh'}) }}

-- dim_user chỉ giữ age_band nên đọc tuổi từ bronze (bản mới nhất của bảng gốc ∪ users_changes)
select u.user_id
from {{ ref('dim_user') }} as u
inner join {{ latest_with_changes('users', ['"user"::bigint']) }} as b on b."user" = u.user_id
where u.fico_score not between 300 and 850
    or u.yearly_income_usd <= 0
    or u.total_debt_usd < 0
    or u.birth_year not between 1900 and 2010
    or abs(b.current_age::integer - (2020 - b.birth_year::integer)) > 1
