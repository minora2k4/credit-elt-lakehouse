{# Tiền nguồn dạng "$59696" hoặc "$-77.00" thành DECIMAL #}
{% macro money_to_decimal(column) -%}
    replace({{ column }}, '$', '')::decimal(12, 2)
{%- endmacro %}


{# Ranh giới band cố định để cùng một người luôn rơi vào cùng một band #}
{% macro age_band(age) -%}
    case
        when {{ age }} < 25 then '18-24'
        when {{ age }} < 35 then '25-34'
        when {{ age }} < 45 then '35-44'
        when {{ age }} < 55 then '45-54'
        when {{ age }} < 65 then '55-64'
        else '65+'
    end
{%- endmacro %}


{% macro income_band(income) -%}
    case
        when {{ income }} < 25000 then '<25K'
        when {{ income }} < 50000 then '25-50K'
        when {{ income }} < 75000 then '50-75K'
        when {{ income }} < 100000 then '75-100K'
        else '100K+'
    end
{%- endmacro %}


{% macro fico_band(score) -%}
    case
        when {{ score }} < 580 then 'Poor'
        when {{ score }} < 670 then 'Fair'
        when {{ score }} < 740 then 'Good'
        when {{ score }} < 800 then 'Very good'
        else 'Exceptional'
    end
{%- endmacro %}
