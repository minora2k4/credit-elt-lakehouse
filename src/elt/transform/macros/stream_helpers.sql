{# B3: bản mới nhất của mỗi khoá trong bảng gốc ∪ bảng thay đổi (SCD1).
   Cùng khoá thì cùng partition Kafka, nên offset lớn hơn là thay đổi sau; dòng của bảng gốc đứng trước mọi thay đổi.
   UNION ALL BY NAME ghép theo tên cột: cột chỉ có ở một bên thành NULL ở bên kia. #}
{% macro latest_with_changes(table_name, key_columns) -%}
(
    select * exclude (_change_order)
    from (
        select *, -1::bigint as _change_order from {{ source('bronze', table_name) }}
        union all by name
        select *, _kafka_offset as _change_order from {{ source('bronze', table_name ~ '_changes') }}
    )
    qualify row_number() over (partition by {{ key_columns | join(', ') }} order by _change_order desc) = 1
)
{%- endmacro %}
