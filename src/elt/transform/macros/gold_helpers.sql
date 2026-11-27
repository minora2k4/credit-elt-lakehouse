{# Chỉ số KPI tính trực tiếp từ fct_transactions của một kỳ. Chia cho 0 ra NULL. refund_amount là số dương #}
{% macro kpi_measures() -%}
    count(*) as txn_cnt,
    count_if(not is_refund) as purchase_cnt,
    coalesce(sum(amount_usd) filter (where not is_refund), 0)::decimal(18, 2) as gross_amount,
    coalesce(-sum(amount_usd) filter (where is_refund), 0)::decimal(18, 2) as refund_amount,
    sum(amount_usd)::decimal(18, 2) as net_amount,
    (sum(amount_usd) filter (where not is_refund) / nullif(count_if(not is_refund), 0))::decimal(18, 2) as avg_ticket,
    count(distinct user_id)::integer as active_users,
    count(distinct card_key)::integer as active_cards,
    count_if(is_online)::double / count(*) as online_rate,
    count_if(is_foreign)::double / count(*) as foreign_rate,
    count_if(is_fraud)::double / count(*) as fraud_rate,
    (sum(amount_usd) filter (where is_fraud and not is_refund)
        / nullif(sum(amount_usd) filter (where not is_refund), 0))::double as fraud_amount_rate,
    count_if(has_error)::double / count(*) as error_rate
{%- endmacro %}


{# Phần trăm thay đổi so với kỳ so sánh; NULL khi kỳ so sánh không có hoặc bằng 0 #}
{% macro pct_change(current_value, previous_value) -%}
    ({{ current_value }} - {{ previous_value }})::double / nullif({{ previous_value }}, 0)
{%- endmacro %}


{# Nơi bán của giao dịch: ONLINE, tên nước (giao dịch nước ngoài) hoặc mã bang Mỹ #}
{% macro merchant_location() -%}
    case when is_online then 'ONLINE' when is_foreign then merchant_country else merchant_state_code end
{%- endmacro %}


{% macro merchant_location_type() -%}
    case when is_online then 'online' when is_foreign then 'country' else 'state' end
{%- endmacro %}


{# Tháng của giao dịch, ghi bằng ngày đầu tháng #}
{% macro month_start(date_column) -%}
    date_trunc('month', {{ date_column }})::date
{%- endmacro %}
