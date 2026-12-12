{# Silver v5: structural errors stop the run; all row-level data errors go to quarantine on main. #}

{% macro silver_pk_json_expr(table_name, alias='n') %}
  {% set spec = silver_spec(table_name) %}
  to_json(
    named_struct(
      {% for key in spec['pk'] %}
      '{{ key }}', {% if key in ['order_item_id', 'payment_sequential'] %}cast({{ alias }}.{{ key }} as int){% else %}nullif(trim({{ alias }}.{{ key }}), ''){% endif %}{% if not loop.last %},{% endif %}
      {% endfor %}
    ),
    map('ignoreNullFields', 'false')
  )
{% endmacro %}

{% macro silver_structural_invalid(table_name, alias='n') %}
  {% set s = silver_spec(table_name) %}
  (
    {% for k in s['pk'] %}
    {{ alias }}.{{ k }} is null or
    {% endfor %}
    {{ alias }}._batch_id is null
    or {{ alias }}._source_scn is null
    or {{ alias }}._source_scn <= 0
    or {{ alias }}._ingested_at is null
  )
{% endmacro %}

{% macro silver_row_reason(table_name, alias='n', mode='code') %}
  {% set s = silver_spec(table_name) %}
  {% set pol = var('policy', {}) %}
  {% set bounds = pol.get('date_bounds', {}) %}
  {# min_date = null: không có cận dưới. So sánh `x < NULL` cho NULL nên nhánh cận dưới không bao giờ đúng. #}
  {% set min_date = bounds.get('min_date') %}
  {% set max_future_days = bounds.get('max_future_days', 7) | int %}
  {% set max_est_days = bounds.get('max_estimated_future_days', 365) | int %}
  {% set as_of = var('as_of', '2030-01-01T00:00:00+00:00') %}
  {% set min_ts_sql = ("cast('" ~ min_date ~ " 00:00:00' as timestamp_ntz)") if min_date else "cast(null as timestamp_ntz)" %}
  {% set max_ts_sql = "cast(cast('" ~ as_of ~ "' as timestamp) + make_interval(0, 0, 0, " ~ max_future_days ~ ", 0, 0, 0) as timestamp_ntz)" %}
  {% set max_est_ts_sql = "cast(cast('" ~ as_of ~ "' as timestamp) + make_interval(0, 0, 0, " ~ max_est_days ~ ", 0, 0, 0) as timestamp_ntz)" %}
  case
    {# Nhánh luôn sai: bảng không có quy tắc nào (vd product_category_name_translation) vẫn sinh CASE hợp lệ;
       Spark không chấp nhận CASE chỉ có ELSE. #}
    when false then cast(null as string)
    {# 1. REQUIRED_NULL (non-PK required columns; strings already normalized via nullif(trim(...), '')) #}
    {% for c in s['required_non_pk'] %}
    when {{ alias }}.{{ c }} is null
      then {{ "'REQUIRED_NULL'" if mode == 'code' else ("'" ~ c ~ "'") }}
    {% endfor %}
    {% if table_name == 'orders' %}
    when {{ alias }}.order_status = 'delivered' and {{ alias }}.order_delivered_customer_date is null
      then {{ "'REQUIRED_NULL'" if mode == 'code' else "'order_delivered_customer_date_when_delivered'" }}
    {% endif %}

    {# 2. INVALID_FORMAT (zip ^[0-9]{5}$, state ^[A-Z]{2}$) #}
    {% if table_name in ['customers', 'sellers'] %}
      {% set prefix = 'customer' if table_name == 'customers' else 'seller' %}
    when not ({{ alias }}.{{ prefix }}_zip_code_prefix rlike '^[0-9]{5}$')
      then {{ "'INVALID_FORMAT'" if mode == 'code' else ("'" ~ prefix ~ "_zip_code_prefix'") }}
    when not ({{ alias }}.{{ prefix }}_state rlike '^[A-Z]{2}$')
      then {{ "'INVALID_FORMAT'" if mode == 'code' else ("'" ~ prefix ~ "_state'") }}
    {% endif %}

    {# 3. INVALID_RANGE #}
    {% if table_name == 'products' %}
      {% for c in ['product_name_lenght', 'product_description_lenght', 'product_photos_qty', 'product_weight_g', 'product_length_cm', 'product_height_cm', 'product_width_cm'] %}
    when {{ alias }}.{{ c }} < 0
      then {{ "'INVALID_RANGE'" if mode == 'code' else ("'" ~ c ~ "'") }}
      {% endfor %}
    {% elif table_name == 'order_items' %}
    when {{ alias }}.order_item_id < 1
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'order_item_id'" }}
    when {{ alias }}.price < 0
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'price'" }}
    when {{ alias }}.freight_value < 0
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'freight_value'" }}
    {% elif table_name == 'order_payments' %}
    when {{ alias }}.payment_sequential < 1
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'payment_sequential'" }}
    when {{ alias }}.payment_installments < 0
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'payment_installments'" }}
    when {{ alias }}.payment_value < 0
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'payment_value'" }}
    {% elif table_name == 'order_reviews' %}
    when {{ alias }}.review_score not between 1 and 5
      then {{ "'INVALID_RANGE'" if mode == 'code' else "'review_score'" }}
    {% endif %}

    {# 4. INVALID_DATE (against frozen as_of + date_bounds) #}
    {% if table_name == 'orders' %}
    when {{ alias }}.order_purchase_timestamp < {{ min_ts_sql }}
      or {{ alias }}.order_purchase_timestamp > {{ max_ts_sql }}
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_purchase_timestamp'" }}
    when {{ alias }}.order_approved_at is not null
      and ({{ alias }}.order_approved_at < {{ min_ts_sql }} or {{ alias }}.order_approved_at > {{ max_ts_sql }})
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_approved_at'" }}
    when {{ alias }}.order_delivered_carrier_date is not null
      and ({{ alias }}.order_delivered_carrier_date < {{ min_ts_sql }} or {{ alias }}.order_delivered_carrier_date > {{ max_ts_sql }})
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_delivered_carrier_date'" }}
    when {{ alias }}.order_delivered_customer_date is not null
      and ({{ alias }}.order_delivered_customer_date < {{ min_ts_sql }} or {{ alias }}.order_delivered_customer_date > {{ max_ts_sql }})
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_delivered_customer_date'" }}
    when {{ alias }}.order_estimated_delivery_date < {{ min_ts_sql }}
      or {{ alias }}.order_estimated_delivery_date > {{ max_est_ts_sql }}
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_estimated_delivery_date'" }}
    when ({{ alias }}.order_approved_at is not null and {{ alias }}.order_approved_at < {{ alias }}.order_purchase_timestamp)
      or ({{ alias }}.order_delivered_carrier_date is not null and {{ alias }}.order_approved_at is not null and {{ alias }}.order_delivered_carrier_date < {{ alias }}.order_approved_at)
      or ({{ alias }}.order_delivered_customer_date is not null and {{ alias }}.order_delivered_carrier_date is not null and {{ alias }}.order_delivered_customer_date < {{ alias }}.order_delivered_carrier_date)
      or ({{ alias }}.order_delivered_customer_date is not null and {{ alias }}.order_delivered_customer_date < {{ alias }}.order_purchase_timestamp)
      then {{ "'INVALID_DATE'" if mode == 'code' else "'order_timestamp_sequence'" }}
    {% elif table_name == 'order_items' %}
    when {{ alias }}.shipping_limit_date < {{ min_ts_sql }}
      or {{ alias }}.shipping_limit_date > {{ max_est_ts_sql }}
      then {{ "'INVALID_DATE'" if mode == 'code' else "'shipping_limit_date'" }}
    {% elif table_name == 'order_reviews' %}
    when {{ alias }}.review_creation_date < {{ min_ts_sql }}
      or {{ alias }}.review_creation_date > {{ max_ts_sql }}
      then {{ "'INVALID_DATE'" if mode == 'code' else "'review_creation_date'" }}
    when {{ alias }}.review_answer_timestamp is not null
      and ({{ alias }}.review_answer_timestamp < {{ min_ts_sql }} or {{ alias }}.review_answer_timestamp > {{ max_ts_sql }})
      then {{ "'INVALID_DATE'" if mode == 'code' else "'review_answer_timestamp'" }}
    {% endif %}

    {# 5. INVALID_ORDER_STATUS #}
    {% if table_name == 'orders' %}
    when {{ alias }}.order_status not in (
      'delivered', 'shipped', 'canceled', 'unavailable',
      'invoiced', 'processing', 'created', 'approved'
    )
      then {{ "'INVALID_ORDER_STATUS'" if mode == 'code' else "'order_status'" }}
    {% endif %}

    {# 6. INVALID_PAYMENT_TYPE #}
    {% if table_name == 'order_payments' %}
    when {{ alias }}.payment_type not in (
      'credit_card', 'boleto', 'voucher', 'debit_card', 'not_defined'
    )
      then {{ "'INVALID_PAYMENT_TYPE'" if mode == 'code' else "'payment_type'" }}
    {% endif %}

    {# 7. ORPHAN_FK (checks clean candidate rows on the WAP branch of parent tables) #}
    {% for fk in s['fk'] %}
    when {{ alias }}.{{ fk[0] }} is not null
      and not exists (
        select 1
        from {{ silver_candidate(fk[1]) }} p
        where {{ alias }}.{{ fk[0] }} = p.{{ fk[2] }}
      )
      then {{ "'ORPHAN_FK'" if mode == 'code' else ("'" ~ fk[0] ~ "->" ~ fk[1] ~ "." ~ fk[2] ~ "'") }}
    {% endfor %}

    else cast(null as string)
  end
{% endmacro %}

{% macro silver_classified(table_name) %}
  {% set spec = silver_spec(table_name) %}
  select
    n.*,
    to_json(
      named_struct(
        {% for key in spec['pk'] %}
        '{{ key }}', n.{{ key }}{% if not loop.last %},{% endif %}
        {% endfor %}
      ),
      map('ignoreNullFields', 'false')
    ) as _record_pk,
    {{ silver_row_reason(table_name, 'n', 'code') }} as _reason_code,
    {{ silver_row_reason(table_name, 'n', 'detail') }} as _reason_detail
  from ({{ silver_normalized(table_name) }}) n
{% endmacro %}

{% macro silver_quarantine_rows(target_table='') %}
  {% set tables = [target_table] if target_table else silver_tables() %}
  {% set pol = var('policy', {}) %}
  {% set replay_cfg = pol.get('replay', {}) %}
  {% set replay_enabled = replay_cfg.get('enabled', false) %}
  {% set max_retries = replay_cfg.get('max_retries', 3) | int %}
  {% set ttl_hours = replay_cfg.get('ttl_hours', 72) | int %}
  {% set q_snap = var('quarantine_snapshot_id', none) %}
  {% set cur_run = var('silver_run_id', '') %}
  {% set started_ts = "cast('" ~ var('silver_started_at', '1970-01-01T00:00:00Z') ~ "' as timestamp)" %}
  {% set has_prev_q = replay_enabled and (q_snap is not none) and (q_snap != '') %}
  {% for table_name in tables %}
  select
    '{{ cur_run }}' as run_id,
    '{{ table_name }}' as table_name,
    bad._record_pk as record_pk,
    bad._reason_code as reason_code,
    bad._reason_detail as reason_detail,
    bad._payload_json as payload_json,
    bad._batch_id,
    bad._source_scn,
    bad._ingested_at,
    {{ started_ts }} as quarantined_at,
    {% if has_prev_q %}
    case
      when bad._reason_code <> 'ORPHAN_FK' then 'DEAD'
      when coalesce(prev.max_retry_count + 1, 0) >= {{ max_retries }}
        or (unix_timestamp({{ started_ts }}) - unix_timestamp(coalesce(prev.min_first_failed_at, {{ started_ts }}))) >= {{ ttl_hours }} * 3600
      then 'DEAD'
      else 'PENDING'
    end as status,
    cast(coalesce(prev.max_retry_count + 1, 0) as int) as retry_count,
    coalesce(prev.min_first_failed_at, {{ started_ts }}) as first_failed_at,
    {% else %}
    case when bad._reason_code = 'ORPHAN_FK' then 'PENDING' else 'DEAD' end as status,
    cast(0 as int) as retry_count,
    {{ started_ts }} as first_failed_at,
    {% endif %}
    cast(null as timestamp) as resolved_at,
    cast(null as string) as resolved_run_id,
    false as accepted_on_abandon,
    cast(null as timestamp) as rejected_at,
    cast(null as string) as rejected_by,
    cast(null as string) as rejected_reason
  from ({{ silver_classified(table_name) }}) bad
  {% if has_prev_q %}
  left join (
    select
      record_pk,
      _source_scn,
      max(retry_count) as max_retry_count,
      min(first_failed_at) as min_first_failed_at
    from iceberg.silver_quarantine.rejected_records version as of {{ q_snap }}
    where table_name = '{{ table_name }}'
      and status = 'PENDING'
      and run_id <> '{{ cur_run }}'
    group by record_pk, _source_scn
  ) prev
    on prev.record_pk = bad._record_pk
   and prev._source_scn = bad._source_scn
  {% endif %}
  where bad._reason_code is not null
  {% if not loop.last %}
  union all
  {% endif %}
  {% endfor %}
{% endmacro %}

{% macro silver_policy_tier(table_name) %}
  {% set pol = var('policy', {}) %}
  {% set tiers = pol.get('tiers', {}) %}
  {% if table_name in tiers.get('dim', {}).get('tables', ['product_category_name_translation', 'customers', 'sellers', 'products']) %}
    {{ return(tiers.get('dim', {}).get('max_reject_bps', 50) | int) }}
  {% else %}
    {{ return(tiers.get('fact', {}).get('max_reject_bps', 200) | int) }}
  {% endif %}
{% endmacro %}

{% macro silver_policy_floor(table_name) %}
  {% set pol = var('policy', {}) %}
  {% set tiers = pol.get('tiers', {}) %}
  {% set default_floor = pol.get('min_reject_floor', 100) | int %}
  {% if table_name in tiers.get('dim', {}).get('tables', ['product_category_name_translation', 'customers', 'sellers', 'products']) %}
    {{ return(tiers.get('dim', {}).get('min_reject_floor', default_floor) | int) }}
  {% else %}
    {{ return(tiers.get('fact', {}).get('min_reject_floor', default_floor) | int) }}
  {% endif %}
{% endmacro %}
