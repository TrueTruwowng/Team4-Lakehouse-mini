{#- Dùng đúng tên schema khai báo (+schema: silver → silver), không ghép thành "silver_silver" như mặc định của dbt. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
