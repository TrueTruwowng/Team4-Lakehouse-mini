{# Silver v5: all 8 tables support cumulative _source_scn incremental, uniform projection for writes/quarantine/audits. #}
{% macro silver_spec(table_name) %}
  {% set specs = {
    "product_category_name_translation": {
      "columns": [
        "product_category_name",
        "product_category_name_english",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["product_category_name"],
      "required": [
        "product_category_name",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [],
      "fk": [],
      "projection": (
        "nullif(trim(product_category_name), '') as product_category_name,\n"
        ~ "    nullif(trim(product_category_name_english), '') as product_category_name_english,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "customers": {
      "columns": [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["customer_id"],
      "required": [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
      ],
      "fk": [],
      "projection": (
        "nullif(trim(customer_id), '') as customer_id,\n"
        ~ "    nullif(trim(customer_unique_id), '') as customer_unique_id,\n"
        ~ "    nullif(trim(customer_zip_code_prefix), '') as customer_zip_code_prefix,\n"
        ~ "    nullif(lower(trim(customer_city)), '') as customer_city,\n"
        ~ "    nullif(upper(trim(customer_state)), '') as customer_state,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "sellers": {
      "columns": [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["seller_id"],
      "required": [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
      ],
      "fk": [],
      "projection": (
        "nullif(trim(seller_id), '') as seller_id,\n"
        ~ "    nullif(trim(seller_zip_code_prefix), '') as seller_zip_code_prefix,\n"
        ~ "    nullif(lower(trim(seller_city)), '') as seller_city,\n"
        ~ "    nullif(upper(trim(seller_state)), '') as seller_state,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "products": {
      "columns": [
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["product_id"],
      "required": [
        "product_id",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [],
      "fk": [],
      "projection": (
        "nullif(trim(product_id), '') as product_id,\n"
        ~ "    nullif(trim(product_category_name), '') as product_category_name,\n"
        ~ "    cast(product_name_lenght as int) as product_name_lenght,\n"
        ~ "    cast(product_description_lenght as int) as product_description_lenght,\n"
        ~ "    cast(product_photos_qty as int) as product_photos_qty,\n"
        ~ "    cast(product_weight_g as int) as product_weight_g,\n"
        ~ "    cast(product_length_cm as int) as product_length_cm,\n"
        ~ "    cast(product_height_cm as int) as product_height_cm,\n"
        ~ "    cast(product_width_cm as int) as product_width_cm,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "orders": {
      "columns": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["order_id"],
      "required": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_estimated_delivery_date",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_estimated_delivery_date"
      ],
      "fk": [
        ["customer_id", "customers", "customer_id"]
      ],
      "projection": (
        "nullif(trim(order_id), '') as order_id,\n"
        ~ "    nullif(trim(customer_id), '') as customer_id,\n"
        ~ "    nullif(lower(trim(order_status)), '') as order_status,\n"
        ~ "    order_purchase_timestamp,\n"
        ~ "    order_approved_at,\n"
        ~ "    order_delivered_carrier_date,\n"
        ~ "    order_delivered_customer_date,\n"
        ~ "    order_estimated_delivery_date,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "order_items": {
      "columns": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["order_id", "order_item_id"],
      "required": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value"
      ],
      "fk": [
        ["order_id", "orders", "order_id"],
        ["product_id", "products", "product_id"],
        ["seller_id", "sellers", "seller_id"]
      ],
      "projection": (
        "nullif(trim(order_id), '') as order_id,\n"
        ~ "    cast(order_item_id as int) as order_item_id,\n"
        ~ "    nullif(trim(product_id), '') as product_id,\n"
        ~ "    nullif(trim(seller_id), '') as seller_id,\n"
        ~ "    shipping_limit_date,\n"
        ~ "    price,\n"
        ~ "    freight_value,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "order_payments": {
      "columns": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["order_id", "payment_sequential"],
      "required": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "payment_type",
        "payment_installments",
        "payment_value"
      ],
      "fk": [
        ["order_id", "orders", "order_id"]
      ],
      "projection": (
        "nullif(trim(order_id), '') as order_id,\n"
        ~ "    cast(payment_sequential as int) as payment_sequential,\n"
        ~ "    nullif(lower(trim(payment_type)), '') as payment_type,\n"
        ~ "    cast(payment_installments as int) as payment_installments,\n"
        ~ "    payment_value,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    },
    "order_reviews": {
      "columns": [
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "pk": ["review_id", "order_id"],
      "required": [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "_batch_id",
        "_source_scn",
        "_ingested_at"
      ],
      "required_non_pk": [
        "review_score",
        "review_creation_date"
      ],
      "fk": [
        ["order_id", "orders", "order_id"]
      ],
      "projection": (
        "nullif(trim(review_id), '') as review_id,\n"
        ~ "    nullif(trim(order_id), '') as order_id,\n"
        ~ "    cast(review_score as int) as review_score,\n"
        ~ "    review_comment_title,\n"
        ~ "    review_comment_message,\n"
        ~ "    review_creation_date,\n"
        ~ "    review_answer_timestamp,\n"
        ~ "    _batch_id,\n"
        ~ "    _source_scn,\n"
        ~ "    _ingested_at"
      )
    }
  } %}
  {% if table_name not in specs %}
    {{ exceptions.raise_compiler_error('Unknown Silver table') }}
  {% endif %}
  {{ return(specs[table_name]) }}
{% endmacro %}

{% macro silver_tables() %}
  {{ return([
    'product_category_name_translation',
    'customers',
    'sellers',
    'products',
    'orders',
    'order_items',
    'order_payments',
    'order_reviews'
  ]) }}
{% endmacro %}

{% macro silver_incremental_tables() %}
  {{ return(silver_tables()) }}
{% endmacro %}

{% macro silver_wap_branch() %}
  {% set branch = var('wap_branch', '') %}
  {% if execute and (
    branch is not string
    or not modules.re.fullmatch('wap_silver_[0-9a-f]{32}', branch)
  ) %}
    {{ exceptions.raise_compiler_error('Silver requires a canonical WAP branch from run_dbt.py') }}
  {% endif %}
  {{ return(branch) }}
{% endmacro %}

{% macro silver_candidate(table_name) %}
  {{ ref(table_name) }} version as of '{{ silver_wap_branch() }}'
{% endmacro %}

{% macro silver_source(table_name) %}
  {% if execute and var('silver_mode', '') not in ['FULL', 'INCREMENTAL'] %}
    {{ exceptions.raise_compiler_error('Unknown Silver mode') }}
  {% endif %}
  {% if var('silver_mode', 'FULL') == 'INCREMENTAL' %}
    {{ read_bronze_changes(table_name) }}
  {% else %}
    {{ read_bronze_snapshot(table_name) }}
  {% endif %}
{% endmacro %}

{% macro silver_normalized(table_name) %}
  {% set spec = silver_spec(table_name) %}
  select
    {{ spec['projection'] }},
    to_json(
      struct(bronze.*),
      map(
        'ignoreNullFields', 'false',
        'timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS',
        'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'
      )
    ) as _payload_json
  from ({{ silver_source(table_name) }}) bronze
{% endmacro %}

{% macro silver_previous(table_name) %}
  {% set spec = silver_spec(table_name) %}
  {% set sid = var('previous_silver_snapshots', {}).get(table_name) %}
  select {{ spec['columns'] | join(', ') }}
  from {{ ref(table_name) }}
  {% if sid is not none %}
    {% if execute and (
      sid is not string
      or not modules.re.fullmatch('[1-9][0-9]{0,18}', sid)
    ) %}
      {{ exceptions.raise_compiler_error('Invalid prior Silver snapshot') }}
    {% endif %}
  version as of {{ sid }}
  {% else %}
  where false
  {% endif %}
{% endmacro %}

{% macro silver_expected(table_name) %}
  {% set spec = silver_spec(table_name) %}
  {% if var('silver_mode', 'FULL') == 'INCREMENTAL' %}
  select
    {% for c in spec['columns'] %}
    old.{{ c }}{% if not loop.last %},{% endif %}
    {% endfor %}
  from ({{ silver_previous(table_name) }}) old
  where not exists (
    select 1
    from ({{ silver_classified(table_name) }}) fresh
    where fresh._reason_code is null
      and {% for k in spec['pk'] %}old.{{ k }} = fresh.{{ k }}{% if not loop.last %} and {% endif %}{% endfor %}
  )
  union all
  {% endif %}
  select {{ spec['columns'] | join(', ') }}
  from ({{ silver_classified(table_name) }}) good
  where _reason_code is null
{% endmacro %}

{% macro silver_clean_model(table_name) %}
  {{ silver_require_write_context() }}
  {% set spec = silver_spec(table_name) %}
  select {{ spec['columns'] | join(', ') }}
  from ({{ silver_classified(table_name) }}) classified
  where _reason_code is null
{% endmacro %}

{% macro silver_require_write_context() %}
  {% if execute %}
    {% if target.name != 'wap' %}
      {{ exceptions.raise_compiler_error('Write Silver through target wap and run_dbt.py') }}
    {% endif %}
    {% set actual = run_query('SET spark.wap.branch') %}
    {% if actual is none or actual.rows | length != 1 or actual.rows[0][1] != silver_wap_branch() %}
      {{ exceptions.raise_compiler_error('Thrift session has no matching WAP branch; check profile/session configuration') }}
    {% endif %}
    {% set ansi = run_query('SET spark.sql.ansi.enabled') %}
    {% if ansi is none or ansi.rows | length != 1 or ansi.rows[0][1] | string | lower != 'true' %}
      {{ exceptions.raise_compiler_error('Silver requires ANSI=true; rebuild the dbt image') }}
    {% endif %}
  {% endif %}
  {{ return('') }}
{% endmacro %}
