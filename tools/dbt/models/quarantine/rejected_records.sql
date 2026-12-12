{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        file_format='iceberg',
        on_schema_change='fail',
        full_refresh=false,
        tblproperties={
            'format-version': '2',
            'write.format.default': 'parquet',
            'write.parquet.compression-codec': 'zstd',
            'write.wap.enabled': 'false',
        },
        pre_hook="{% if is_incremental() %}delete from {{ this }} where run_id = '{{ var(\"silver_run_id\", \"\") }}'{% if var('quarantine_table', '') %} and table_name = '{{ var(\"quarantine_table\") }}'{% endif %}{% endif %}",
    )
}}

{# Quarantine writes directly to main (outside WAP) per table so retries never duplicate rows and Grafana sees failures immediately. #}
{% for name in silver_tables() %}
-- depends_on: {{ ref(name) }}
{% endfor %}

{{ silver_quarantine_rows(var('quarantine_table', '')) }}
