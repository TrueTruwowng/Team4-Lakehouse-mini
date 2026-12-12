"""Opt-in end-to-end additive-schema acceptance on an isolated Oracle/Iceberg profile."""
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import time
from types import SimpleNamespace
import uuid

from .contract import IngestError, safe_error, unavailable_snapshot
from .schema import profile_tables, tables_from_snapshot
from .sink import read_result, current_snapshot
from .lab_source import setup_sql


def demand(value, message):
    if not value:
        raise IngestError('EVOLUTION_CHECK_FAILED', message)


def verify_evolution(spark, source, control, ingest_fn):
    control.acquire()
    control.require_clear()
    source.identity()
    profile = 'test_' + uuid.uuid4().hex[:10]
    tables, create, seed = setup_sql(profile)
    namespace = tables[0].namespace
    original = control.query(
        """SELECT batch_id::text,table_name,run_id::text,snapshot_id
        FROM accepted_ingestion_outputs WHERE source_profile='olist' ORDER BY batch_id,table_name"""
    )
    before_schema = source.resolve_schema(profile_tables(), allow_additions=True)
    from .schema import snapshot_for, schema_hash

    source_before_hash = schema_hash(snapshot_for(before_schema))
    for sql in create:
        control.guard()
        source.execute(sql)
    time.sleep(16)  # Oracle Flashback fixture readiness after CREATE, before first COMMIT.
    with source.transaction():
        for sql in seed:
            source.execute(sql)
    checks = []
    runs = []

    def run(mode='new', batch_id=None, **flags):
        ctx = {}
        args = SimpleNamespace(mode=mode, source_profile=profile, batch_id=batch_id, **flags)
        error = None
        try:
            ingest_fn(spark, source, control, args, ctx)
        except Exception as exc:
            error = exc
            if ctx.get('table'):
                control.table_update(
                    ctx['run_id'],
                    ctx['table'],
                    'UNKNOWN' if ctx.get('ambiguous') else 'FAILED',
                    error=safe_error(exc),
                )
            if ctx.get('run_id'):
                control.fail(
                    ctx['batch_id'],
                    ctx['run_id'],
                    safe_error(exc),
                    invalid=unavailable_snapshot(exc),
                    recovery=bool(ctx.get('ambiguous')),
                )
        finally:
            control.stop_monitor()
        if not ctx:
            return (control.batch(batch_id) if batch_id else None), None, error
        batch = control.batch(ctx['batch_id'])
        runs.append(
            {
                'batch_id': batch['batch_id'],
                'run_id': ctx['run_id'],
                'source_scn': int(batch['source_scn']),
                'schema_hash': batch['schema_hash'],
                'status': batch['status'],
                'error': safe_error(error) if error else None,
            }
        )
        return batch, ctx['run_id'], error

    def accepted_orders(batch):
        schema = tables_from_snapshot(batch['schema_snapshot'], batch['schema_hash'])
        table = next(t for t in schema if t.name == 'orders')
        rows = control.query(
            """SELECT snapshot_id,result_kind FROM accepted_ingestion_outputs
            WHERE batch_id=?::uuid AND table_name='orders'""",
            (batch['batch_id'],),
        )
        demand(len(rows) == 1, 'Thiếu output orders công bố.')
        return table, read_result(
            spark,
            table,
            batch['batch_id'],
            rows[0]['snapshot_id'],
            rows[0]['result_kind'],
        )

    first, _, error = run()
    demand(error is None and first['status'] == 'SUCCEEDED', 'Baseline 8 bảng không thành công.')
    order_table, baseline = accepted_orders(first)
    demand('sales_channel' not in baseline.columns, 'Baseline đã có cột chưa được thêm.')
    target = order_table.target

    def fields():
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession,
            target,
        )
        table.refresh()
        return {
            'schema_id': int(table.schema().schemaId()),
            'field_ids': {str(f.name()): int(f.fieldId()) for f in table.schema().columns()},
        }

    old_fields = fields()
    files_before = sorted(
        r.file_path for r in spark.sql(f'SELECT file_path FROM {target}.files').collect()
    )
    source.execute(
        f"""ALTER TABLE OLIST.{order_table.source_table} ADD (
        sales_channel VARCHAR2(20 CHAR),lab_counter NUMBER(18,0),
        lab_amount NUMBER(16,4),lab_time TIMESTAMP(6))"""
    )
    time.sleep(16)
    source.execute(
        f"""UPDATE OLIST.{order_table.source_table} SET sales_channel='WEB',
        lab_counter=3000000000,lab_amount=123456789012.3456,
        lab_time=TIMESTAMP '2018-01-02 12:34:56.123456'"""
    )
    failed, _, error = run(test_fail_after_schema=5)
    demand(
        isinstance(error, IngestError)
        and error.code == 'TEST_SCHEMA_FAILURE'
        and failed['status'] == 'FAILED',
        'Không tạo được lỗi giữa ALTER Iceberg và ghi dữ liệu.',
    )
    demand(
        control.query(
            'SELECT COUNT(*) n FROM ingestion_batch_tables WHERE batch_id=?::uuid',
            (failed['batch_id'],),
        )[0]['n']
        == 0,
        'Batch lỗi đã công bố.',
    )
    files_after = sorted(
        r.file_path for r in spark.sql(f'SELECT file_path FROM {target}.files').collect()
    )
    new_fields = fields()
    demand(files_before == files_after, 'ALTER ADD đã rewrite data files orders.')
    demand(
        all(new_fields['field_ids'].get(n) == i for n, i in old_fields['field_ids'].items()),
        'Field ID cũ đổi sau ADD COLUMN.',
    )
    demand('sales_channel' in new_fields['field_ids'], 'Cột chưa được thêm vào Iceberg.')
    checks.append('metadata_only_add_preserves_existing_files_and_field_ids')

    retry, _, error = run('retry', failed['batch_id'])
    demand(
        error is None and retry['status'] == 'SUCCEEDED',
        'Retry sau ALTER ADD không thành công.',
    )
    demand(
        retry['source_scn'] == failed['source_scn']
        and retry['schema_hash'] == failed['schema_hash'],
        'Retry thay SCN hoặc schema đã đóng băng.',
    )
    checks.append('same_scn_same_schema_retry_after_target_evolution')

    _, new = accepted_orders(retry)
    row = new.select('sales_channel', 'lab_counter', 'lab_amount', 'lab_time').first()
    demand(
        row.sales_channel == 'WEB'
        and row.lab_counter == 3000000000
        and row.lab_amount == Decimal('123456789012.3456')
        and row.lab_time == datetime(2018, 1, 2, 12, 34, 56, 123456),
        'Giá trị cột mới không được bảo toàn.',
    )
    checks.append('new_string_bigint_decimal_timestamp_payload_roundtrip')

    _, pinned_old = accepted_orders(first)
    demand(
        pinned_old.count() == 1 and 'sales_channel' not in pinned_old.columns,
        'Không đọc được snapshot/schema cũ.',
    )
    demand(
        spark.table(target).where(f"_batch_id='{first['batch_id']}'").count() == 0,
        'Full mới còn giữ dòng live của batch trước.',
    )
    checks.append('full_replaces_live_rows_and_preserves_old_pinned_snapshot')

    pending, _, error = run(test_fail_after_table=1)
    demand(
        isinstance(error, IngestError) and error.code == 'TEST_FAILURE',
        'Không tạo được batch thử frozen schema.',
    )
    source.execute(f'ALTER TABLE OLIST.{order_table.source_table} ADD (later_note VARCHAR2(20 CHAR))')
    time.sleep(16)
    source.execute(f"UPDATE OLIST.{order_table.source_table} SET later_note='LATER'")
    later, _, error = run()
    demand(
        error is None and later['status'] == 'SUCCEEDED',
        'Batch nhận cột nullable tiếp theo thất bại.',
    )
    resumed, _, error = run('retry', pending['batch_id'])
    demand(
        resumed['source_scn'] == pending['source_scn']
        and resumed['schema_hash'] == pending['schema_hash'],
        'Retry cũ đã tự đổi SCN/schema sau DDL nguồn.',
    )
    demand(
        isinstance(error, IngestError)
        and error.code == 'BATCH_SUPERSEDED'
        and resumed['status'] == 'FAILED',
        'Retry cũ phải bị chặn khi Full mới hơn đã thay trạng thái.',
    )
    checks.append('older_failed_batch_cannot_overwrite_newer_full_state')

    source.execute(f'ALTER TABLE OLIST.{order_table.source_table} ADD (lab_unsupported CLOB)')
    rejected, _, error = run()
    demand(
        isinstance(error, IngestError)
        and error.code == 'SCHEMA_DRIFT'
        and rejected['status'] == 'FAILED',
        'Kiểu không hỗ trợ không bị chặn.',
    )
    demand(
        control.query(
            'SELECT COUNT(*) n FROM ingestion_batch_tables WHERE batch_id=?::uuid',
            (rejected['batch_id'],),
        )[0]['n']
        == 0,
        'Schema không hợp lệ đã công bố.',
    )
    source.execute(f'ALTER TABLE OLIST.{order_table.source_table} DROP COLUMN lab_unsupported')
    checks.append('unsupported_new_type_rejected_before_publication')

    count_before = control.query(
        'SELECT COUNT(*) n FROM ingestion_runs WHERE batch_id=?::uuid',
        (retry['batch_id'],),
    )[0]['n']
    run('retry', retry['batch_id'])
    demand(
        control.query(
            'SELECT COUNT(*) n FROM ingestion_runs WHERE batch_id=?::uuid',
            (retry['batch_id'],),
        )[0]['n']
        == count_before,
        'Retry SUCCEEDED tạo thêm run.',
    )
    checks.append('succeeded_retry_is_noop')

    frozen_hash = retry['schema_hash']
    blocked = False
    try:
        with control.transaction():
            control.execute(
                "UPDATE ingestion_batches SET schema_hash=? WHERE batch_id=?::uuid",
                ('0' * 64, retry['batch_id']),
            )
    except Exception:
        blocked = True
    demand(
        blocked and control.batch(retry['batch_id'])['schema_hash'] == frozen_hash,
        'Có thể sửa schema của batch đã công bố.',
    )
    checks.append('sql_guard_preserves_frozen_schema_hash')

    after = control.query(
        """SELECT batch_id::text,table_name,run_id::text,snapshot_id
        FROM accepted_ingestion_outputs WHERE source_profile='olist' ORDER BY batch_id,table_name"""
    )
    demand(original == after, 'Đầu ra nghiệp vụ trước đó bị thay đổi.')
    source_after_hash = schema_hash(snapshot_for(source.resolve_schema(before_schema, True)))
    demand(source_before_hash == source_after_hash, 'Schema nghiệp vụ bị thay đổi.')
    demand(
        control.query(
            "SELECT COUNT(*) n FROM ingestion_runs WHERE status='RUNNING' OR recovery_required"
        )[0]['n']
        == 0,
        'Còn run chưa được phục hồi sau test.',
    )
    return {
        'profile': profile,
        'namespace': namespace,
        'checks': checks,
        'runs': runs,
        'baseline_batch_id': first['batch_id'],
        'evolved_batch_id': retry['batch_id'],
        'later_batch_id': later['batch_id'],
        'older_retry_status': resumed['status'],
        'field_ids_before': old_fields,
        'field_ids_after': new_fields,
        'orders_data_files_unchanged_during_schema_update': files_before == files_after,
        'business_accepted_references_unchanged': original == after,
        'business_accepted_outputs': len(after),
        'business_source_schema_unchanged': source_before_hash == source_after_hash,
        'fixture_source_tables': {t.name: t.source_table for t in tables},
        'note': (
            'Fixture riêng được giữ; không sửa Olist. '
            'Không gộp commit schema/data Iceberg với publish PostgreSQL.'
        ),
    }
