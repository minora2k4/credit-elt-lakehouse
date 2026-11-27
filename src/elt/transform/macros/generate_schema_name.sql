{# Dùng đúng tên schema ghi trong dbt_project.yml (silver, gold), không nối thêm tiền tố main_ #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
