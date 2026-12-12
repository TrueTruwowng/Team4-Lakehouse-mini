{# v6 inputs are references to complete, immutable published Bronze states. #}
{% macro silver_bronze_input(table_name) %}
  {% set tables = [
    'product_category_name_translation',
    'customers',
    'sellers',
    'products',
    'orders',
    'order_items',
    'order_payments',
    'order_reviews'
  ] %}
  {% if table_name not in tables %}
    {{ exceptions.raise_compiler_error('Unknown Bronze input') }}
  {% endif %}
  {% if not execute %}
    {{ return({'snapshot_id': none, 'target_count': 0}) }}
  {% endif %}
  {% if var('bronze_contract_version', '') != 'olist-v6-upsert-only'
        or var('silver_rule_version', '') != 'olist-silver-v5' %}
    {{ exceptions.raise_compiler_error('Use run_dbt.py silver with Bronze v6 / Silver v5 inputs') }}
  {% endif %}
  {% set inputs = var('bronze_inputs', {}) %}
  {% if inputs is not mapping or inputs.keys() | list | sort != tables | sort %}
    {{ exceptions.raise_compiler_error('Need exactly eight frozen Bronze inputs') }}
  {% endif %}
  {% set row = inputs[table_name] %}
  {% if row.get('target_table') != 'iceberg.bronze_olist.' ~ table_name %}
    {{ exceptions.raise_compiler_error('Unexpected Bronze namespace') }}
  {% endif %}
  {% if row.get('source_count') != row.get('captured_count')
        or row.get('target_count') is not integer
        or row['target_count'] < 0 %}
    {{ exceptions.raise_compiler_error('Invalid Bronze counts') }}
  {% endif %}
  {% set snapshot = row.get('snapshot_id') %}
  {% if snapshot is none %}
    {% if row['target_count'] != 0 %}
      {{ exceptions.raise_compiler_error('Nonempty input needs a snapshot') }}
    {% endif %}
  {% elif snapshot is not string
          or not modules.re.fullmatch('[1-9][0-9]{0,18}', snapshot)
          or snapshot | int > 9223372036854775807 %}
    {{ exceptions.raise_compiler_error('Invalid snapshot ID') }}
  {% endif %}
  {{ return(row) }}
{% endmacro %}

{% macro read_bronze_snapshot(table_name) %}
  {% set relation = source('bronze_olist', table_name) %}
  {% set input = silver_bronze_input(table_name) %}
  select *
  from {{ relation }}
  {% if input['snapshot_id'] is not none %}
  version as of {{ input['snapshot_id'] }}
  {% else %}
  where false
  {% endif %}
{% endmacro %}

{% macro read_bronze_batch(table_name) %}
  {{ read_bronze_snapshot(table_name) }}
{% endmacro %}

{% macro read_bronze_changes(table_name) %}
  {% set scn_floor = var('scn_floor', '0') | string %}
  {% set chain = var('chain', []) %}
  {% set spec = silver_spec(table_name) %}
  {% set pol = var('policy', {}) %}
  {% set replay_cfg = pol.get('replay', {}) %}
  {% set replay_enabled = replay_cfg.get('enabled', false) %}
  {% set q_snap = var('quarantine_snapshot_id', none) %}
  {% set cur_run = var('silver_run_id', '') %}
  {% if execute %}
    {% if not modules.re.fullmatch('0|[1-9][0-9]{0,19}', scn_floor) %}
      {{ exceptions.raise_compiler_error('scn_floor must be a non-negative integer string from run_dbt.py') }}
    {% endif %}
    {% if chain is not iterable or chain is string or chain | length == 0 %}
      {{ exceptions.raise_compiler_error('chain must be a non-empty list of Bronze batch UUIDs') }}
    {% endif %}
    {% for bid in chain %}
      {% if bid is not string or not modules.re.fullmatch('[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}', bid) %}
        {{ exceptions.raise_compiler_error('Invalid batch UUID in chain') }}
      {% endif %}
    {% endfor %}
    {% if q_snap is not none and q_snap != '' %}
      {% if q_snap is not string or not modules.re.fullmatch('[1-9][0-9]{0,18}', q_snap) %}
        {{ exceptions.raise_compiler_error('Invalid quarantine_snapshot_id') }}
      {% endif %}
    {% endif %}
  {% endif %}
  select b.*
  from ({{ read_bronze_snapshot(table_name) }}) b
  where b._source_scn > cast({{ scn_floor }} as decimal(20,0))
  {% if replay_enabled and (spec['fk'] | length > 0) and q_snap is not none and q_snap != '' %}
    or exists (
      select 1
      from iceberg.silver_quarantine.rejected_records version as of {{ q_snap }} q
      where q.table_name = '{{ table_name }}'
        and q.status = 'PENDING'
        and q.record_pk = {{ silver_pk_json_expr(table_name, 'b') }}
        and q._source_scn = b._source_scn
        and q.run_id <> '{{ cur_run }}'
    )
  {% endif %}
{% endmacro %}
