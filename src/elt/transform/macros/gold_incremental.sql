{# Gold incremental (B3): kỳ bắt đầu tính lại = kỳ nhỏ nhất của giao dịch nạp từ mốc loaded_at của chính bảng,
   và không sau kỳ cuối đang có (để cờ kỳ trọn vẹn, cột so sánh của kỳ cuối luôn đúng). cc_elt dựng lại toàn bộ. #}
{% macro refresh_from(period_sql, period_column) -%}
(
    select least(min({{ period_sql }}), (select max({{ period_column }}) from {{ this }}))
    from {{ ref('fct_transactions') }}
    where loaded_at >= (select max(loaded_at) from {{ this }})
)
{%- endmacro %}


{# Cột số đo của kpi_*, để giữ số của các kỳ không tính lại #}
{% macro kpi_columns() -%}
    txn_cnt, purchase_cnt, gross_amount, refund_amount, net_amount, avg_ticket, active_users, active_cards,
    online_rate, foreign_rate, fraud_rate, fraud_amount_rate, error_rate, loaded_at
{%- endmacro %}


{# Lượt cc_stream (--vars '{stream: true}'): test giao dịch chỉ xét dòng chưa lên gold (gold chỉ dựng sau khi test đạt,
   nên dòng cũ hơn đã đạt ở lượt trước). cc_elt: test cả bảng. #}
{% macro unpublished_transactions(alias=none) -%}
    {%- if var('stream', false) -%}
        {{ alias ~ '.' if alias }}loaded_at >= (select coalesce(max(loaded_at), '-infinity'::timestamptz) from gold.agg_txn_daily)
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
