{{
    config(
        materialized='incremental',
        file_format='iceberg',
        unique_key=['review_id', 'order_id'],
        incremental_strategy=(
            'insert_overwrite' if var('silver_mode', 'FULL') == 'FULL' else 'merge'
        ),
        on_schema_change='fail',
        full_refresh=false,
    )
}}

{{ silver_clean_model('order_reviews') }}
