-- Fact: 1 dòng / giao dịch, đổi kiểu và chuẩn hoá từ bronze. Giá trị không đọc được thành NULL để test báo lỗi, không tự vá.
-- Giao dịch = file gốc (cc_transactions) ∪ giao dịch mới từ Kafka (cc_transactions_changes, B3).
-- File gốc không có ID nên txn_key = md5 của các cột giao dịch + dup_seq; giao dịch từ Kafka lấy txn_key theo vị trí message (topic, partition, offset).
-- dup_seq đánh số các dòng trùng đủ cột khoá; order by mọi cột còn lại để cùng một dòng luôn nhận cùng số ở mọi lần dựng.
-- Incremental: cc_elt dựng lại toàn bộ (--full-refresh); cc_stream chỉ thêm giao dịch Kafka nạp từ lượt trước trở đi
-- (lấy lại cả lô cuối đã có, delete+insert theo txn_key nên không trùng), không phải quét lại 24 triệu dòng của file gốc.
{{ config(materialized='incremental', unique_key='txn_key', incremental_strategy='delete+insert', on_schema_change='fail') }}

with streamed as (
    select *, true as from_kafka
    from {{ source('bronze', 'cc_transactions_changes') }}
    {% if is_incremental() %}
    where _ingested_at >= (select coalesce(max(loaded_at), '1900-01-01'::timestamptz) from {{ this }} where from_kafka)
    {% endif %}
),

all_rows as (
    {% if not is_incremental() %}
    select *, false as from_kafka from {{ source('bronze', 'cc_transactions') }}
    union all by name
    {% endif %}
    select * from streamed
),

typed as (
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
        case is_fraud when 'Yes' then true when 'No' then false end as is_fraud,
        from_kafka,
        _kafka_topic,
        _kafka_partition,
        _kafka_offset,
        _ingested_at as loaded_at
    from all_rows
),

numbered as (
    select
        *,
        row_number() over (
            partition by from_kafka, user_id, card_index, year, month, day, time_str, amount_usd, merchant_id, mcc
            order by channel, merchant_city, merchant_state_code, merchant_country, merchant_zip, error_list, is_fraud
        ) as dup_seq
    from typed
)

select
    case
        when from_kafka then md5(concat_ws('|', 'kafka', _kafka_topic, _kafka_partition, _kafka_offset))
        else md5(concat_ws('|', user_id, card_index, year, month, day, time_str, amount_usd, merchant_id, mcc, dup_seq))
    end as txn_key,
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
    is_fraud,
    from_kafka,
    loaded_at
from numbered
order by txn_date
