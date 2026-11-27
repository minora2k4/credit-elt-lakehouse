-- Fact: 1 dòng / giao dịch, đổi kiểu và chuẩn hoá từ bronze. Giá trị không đọc được thành NULL để test báo lỗi, không tự vá.
-- Nguồn không có ID nên txn_key = md5 của các cột giao dịch + dup_seq.
-- dup_seq đánh số các dòng trùng đủ cột khoá; order by mọi cột còn lại để cùng một dòng luôn nhận cùng số ở mọi lần dựng.
with typed as (
    select
        "user"::integer as user_id,
        card::integer as card_index,
        "year"::integer as year,
        "month"::integer as month,
        "day"::integer as day,
        "time" as time_str,
        {{ money_to_decimal('amount') }} as amount_usd,
        case use_chip
            when 'Swipe Transaction' then 'Swipe'
            when 'Chip Transaction' then 'Chip'
            when 'Online Transaction' then 'Online'
        end as channel,
        merchant_name::bigint as merchant_id,
        merchant_city,
        -- 2 ký tự: bang Mỹ; dài hơn: tên quốc gia; rỗng: giao dịch online
        case when length(merchant_state) = 2 then merchant_state end as merchant_state_code,
        case
            when merchant_state is null then null
            when length(merchant_state) = 2 then 'United States'
            else merchant_state
        end as merchant_country,
        -- zip bị ghi thành số nên mất số 0 đầu: bỏ ".0" rồi đệm cho đủ 5
        case when length(merchant_state) = 2 then lpad(split_part(zip, '.', 1), 5, '0') end as merchant_zip,
        coalesce(length(merchant_state) > 2, false) as is_foreign,
        mcc::integer as mcc,
        case when errors is null then []::varchar[] else string_split_regex(errors, '\s*,\s*') end as error_list,
        errors is not null as has_error,
        case is_fraud when 'Yes' then true when 'No' then false end as is_fraud
    from {{ source('bronze', 'cc_transactions') }}
),

numbered as (
    select
        *,
        row_number() over (
            partition by user_id, card_index, year, month, day, time_str, amount_usd, merchant_id, mcc
            order by channel, merchant_city, merchant_state_code, merchant_country, merchant_zip, error_list, is_fraud
        ) as dup_seq
    from typed
)

select
    md5(concat_ws('|', user_id, card_index, year, month, day, time_str, amount_usd, merchant_id, mcc, dup_seq)) as txn_key,
    make_date(year, month, day) as txn_date,
    user_id || '-' || card_index as card_key,
    user_id,
    merchant_id,
    mcc,
    make_date(year, month, day) + time_str::time as txn_ts,
    channel,
    amount_usd,
    amount_usd < 0 as is_refund,
    merchant_city = 'ONLINE' as is_online,
    is_foreign,
    merchant_city,
    merchant_state_code,
    merchant_country,
    merchant_zip,
    error_list,
    has_error,
    is_fraud
from numbered
order by txn_date
