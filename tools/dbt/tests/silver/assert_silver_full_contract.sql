{{ config(tags=['silver_v5'], severity='error') }}

{% set scope_table = var('audit_table', '') %}
{% set scope_tables = [scope_table] if scope_table else silver_tables() %}

with checks as (
{% for table_name in scope_tables %}
  {% set s = silver_spec(table_name) %}
  select
    '{{ table_name }}' as table_name,
    'payload_or_lineage' as rule,
    count(*) as violations
  from (
    (
      select {{ s['columns'] | join(', ') }}
      from ({{ silver_expected(table_name) }}) e
      except all
      select {{ s['columns'] | join(', ') }}
      from {{ silver_candidate(table_name) }}
    )
    union all
    (
      select {{ s['columns'] | join(', ') }}
      from {{ silver_candidate(table_name) }}
      except all
      select {{ s['columns'] | join(', ') }}
      from ({{ silver_expected(table_name) }}) e
    )
  ) differences

  union all

  select
    '{{ table_name }}',
    'duplicate_pk',
    count(*)
  from (
    select {{ s['pk'] | join(', ') }}
    from {{ silver_candidate(table_name) }}
    group by {{ s['pk'] | join(', ') }}
    having count(*) > 1
  ) duplicates

  union all

  select
    '{{ table_name }}',
    'structural_invalid',
    count(*)
  from {{ silver_candidate(table_name) }} n
  where {{ silver_structural_invalid(table_name, 'n') }}

  union all

  select
    '{{ table_name }}',
    'row_quality_leak',
    count(*)
  from {{ silver_candidate(table_name) }} n
  where {{ silver_row_reason(table_name, 'n', 'code') }} is not null
  {% if var('silver_mode', 'FULL') == 'INCREMENTAL' %}
    and exists (
      select 1
      from ({{ silver_classified(table_name) }}) c
      where {% for k in s['pk'] %}n.{{ k }} = c.{{ k }} and {% endfor %}n._source_scn = c._source_scn
    )
  {% endif %}
  {% if not loop.last %}

  union all
  {% endif %}
{% endfor %}
)

select *
from checks
where violations <> 0
