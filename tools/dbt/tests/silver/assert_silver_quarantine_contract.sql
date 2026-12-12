{{ config(tags=['silver_v5'], severity='error') }}

{% set scope_table = var('audit_table', '') %}
{% set scope_tables = [scope_table] if scope_table else silver_tables() %}
{% set pol = var('policy', {}) %}
{% set cap_min_input = pol.get('cap_min_input', 100) | int %}
{% set cap_bps = pol.get('max_ratio_cap_bps', 1000) | int %}
{% set cur_run = var('silver_run_id', '') %}
{% set q_snap = var('quarantine_snapshot_id', none) %}
{% set prev_q_ref = ('iceberg.silver_quarantine.rejected_records version as of ' ~ q_snap) if (q_snap is not none and q_snap != '') else ref('rejected_records') %}

with actual as (
  select
    run_id,
    table_name,
    record_pk,
    reason_code,
    reason_detail,
    payload_json,
    _batch_id,
    _source_scn,
    _ingested_at,
    quarantined_at,
    status,
    retry_count,
    first_failed_at,
    resolved_at,
    resolved_run_id,
    accepted_on_abandon,
    rejected_at,
    rejected_by,
    rejected_reason
  from {{ ref('rejected_records') }}
  where run_id = '{{ cur_run }}'
  {% if scope_table %}
    and table_name = '{{ scope_table }}'
  {% endif %}
),

expected as (
  {{ silver_quarantine_rows(scope_table) }}
),

checks as (
  select
    'quarantine_payload_or_lineage' as rule,
    count(*) as violations
  from (
    (
      select * from expected
      except all
      select * from actual
    )
    union all
    (
      select * from actual
      except all
      select * from expected
    )
  ) differences

  union all

  select
    'quarantine_duplicate_key',
    count(*)
  from (
    select
      run_id,
      table_name,
      record_pk
    from {{ ref('rejected_records') }}
    where run_id = '{{ cur_run }}'
    {% if scope_table %}
      and table_name = '{{ scope_table }}'
    {% endif %}
    group by
      run_id,
      table_name,
      record_pk
    having count(*) > 1
  ) duplicates
  {% for table_name in scope_tables %}
  {% set s = silver_spec(table_name) %}
  {% set tier_bps = silver_policy_tier(table_name) %}
  {% set floor_rows = silver_policy_floor(table_name) %}

  union all

  select
    '{{ table_name }}_structural_input_violation',
    count(*)
  from ({{ silver_normalized(table_name) }}) n
  where {{ silver_structural_invalid(table_name) }}

  union all

  select
    '{{ table_name }}_duplicate_input_key',
    count(*)
  from (
    select {{ s['pk'] | join(', ') }}
    from ({{ silver_normalized(table_name) }}) n
    group by {{ s['pk'] | join(', ') }}
    having count(*) > 1
  ) duplicated_inputs

  union all

  select
    '{{ table_name }}_conservation_or_threshold',
    count(*)
  from (
    select
      count(*) as input_count,
      coalesce(sum(case when c._reason_code is null then 1 else 0 end), 0) as accepted_count,
      coalesce(sum(case when c._reason_code is not null then 1 else 0 end), 0) as rejected_count,
      coalesce(sum(
        case
          when c._reason_code is not null
            and not exists (
              select 1
              from {{ prev_q_ref }} old
              where old.table_name = '{{ table_name }}'
                and old.record_pk = c._record_pk
                and old._source_scn = c._source_scn
                and (
                  old.status = 'REJECTED'
                  or old.status = 'PENDING'
                  or (old.status = 'DEAD' and old.accepted_on_abandon = true)
                )
                and old.run_id <> '{{ cur_run }}'
            )
          then 1
          else 0
        end
      ), 0) as new_rejected_count
    from ({{ silver_classified(table_name) }}) c
  ) counts
  where input_count <> accepted_count + rejected_count
    or (new_rejected_count > 0 and input_count = 0)
    {# Policy v3 (khớp de_worker.exceeds_threshold):
       - Ngưỡng chuẩn theo hạng + sàn: vượt sàn VÀ vượt % hạng
       - Trần cứng (khi input >= cap_min_input): dừng bất kể sàn nếu vượt cap_bps (10%) #}
    or (new_rejected_count > {{ floor_rows }} and new_rejected_count * 10000 > input_count * {{ tier_bps }})
    or (input_count >= {{ cap_min_input }} and new_rejected_count * 10000 > input_count * {{ cap_bps }})
  {% endfor %}
)

select *
from checks
where violations <> 0
