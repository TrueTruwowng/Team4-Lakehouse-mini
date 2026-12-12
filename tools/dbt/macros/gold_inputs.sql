{% macro read_silver_for_gold(table_name) %}
  {% set relation = source('gold_silver', table_name) %}
  {% if execute %}
    {% set inputs = var('gold_silver_inputs', {}) %}
    {% if var('gold_rule_version', '') != 'olist-gold-v3' or table_name not in inputs %}
      {{ exceptions.raise_compiler_error('Gold requires frozen Silver inputs from run_dbt.py gold (olist-gold-v3)') }}
    {% endif %}
    {% set row = inputs[table_name] %}
    {% if row.get('target_table') != 'iceberg.silver.' ~ table_name %}
      {{ exceptions.raise_compiler_error('Unexpected Silver target') }}
    {% endif %}
    {% set snapshot = row.get('snapshot_id') %}
    {% if snapshot is not none and (
      snapshot is not string
      or not modules.re.fullmatch('[1-9][0-9]{0,18}', snapshot)
      or snapshot | int > 9223372036854775807
    ) %}
      {{ exceptions.raise_compiler_error('Invalid Silver snapshot') }}
    {% endif %}
  {% else %}
    {% set snapshot = none %}
  {% endif %}
  select *
  from {{ relation }}
  {% if snapshot is not none %}
  version as of {{ snapshot }}
  {% else %}
  where false
  {% endif %}
{% endmacro %}

{% macro gold_candidate(model_name) %}
  {% set branch = var('wap_branch', '') %}
  {% if branch %}
    {% if execute and (
      branch is not string
      or not modules.re.fullmatch('wap_gold_[0-9a-f]{32}', branch)
    ) %}
      {{ exceptions.raise_compiler_error('Gold requires a canonical WAP branch from run_dbt.py') }}
    {% endif %}
    {{ ref(model_name) }} version as of '{{ branch }}'
  {% else %}
    {{ ref(model_name) }}
  {% endif %}
{% endmacro %}
