"""Opt-in incremental acceptance using isolated eight-table Oracle fixtures.

The coordinator, JDBC readers, Iceberg writers and PostgreSQL publication are
real. Only source names/profile select the private fixture. Results are emitted
to the normal runtime log; no evidence files are created by this module.
"""
import re
import time
from types import SimpleNamespace
import uuid

from .contract import IngestError, safe_error, unavailable_snapshot
from .delta import read_delta
from .sink import read_result
from .incremental import initialize
from .lab_source import setup_sql
from .schema import profile_tables, snapshot_for, schema_hash, tables_from_snapshot
from .source import Source


def demand(value, message):
    if not value:
        raise IngestError('INCREMENTAL_CHECK_FAILED', message)


def verify_incremental(spark, source, control, ingest_fn):
    control.acquire()
    control.require_clear()
    identity = source.identity()
    profile = 'test_' + uuid.uuid4().hex[:10]
    tables, create, seed = setup_sql(profile)
    by_name = {t.name: t for t in tables}
    clock = 'DE_IC_' + profile[5:].upper()
    demand(bool(re.fullmatch(r'DE_IC_[0-9A-F]{10}', clock)), 'Tên clock fixture không hợp lệ.')
    checks, runs, state_checks = [], [], []
    writer = None

    def accepted_business():
        return control.query(
            """SELECT batch_id::text,table_name,run_id::text,snapshot_id
            FROM accepted_ingestion_outputs WHERE source_profile='olist'
            ORDER BY batch_id,table_name"""
        )

    def business_counts():
        cutoff = source.scn()
        return {t.name: source.count(t, cutoff) for t in profile_tables()}

    before_accepted = accepted_business()
    before_schema = source.resolve_schema(profile_tables(), allow_additions=True)
    before_hash = schema_hash(snapshot_for(before_schema))
    before_counts = business_counts()

    for sql in create:
        control.guard()
        source.execute(sql)
    source.execute(f'CREATE TABLE OLIST.{clock} (id NUMBER(1) PRIMARY KEY,tick NUMBER(10) NOT NULL)')
    time.sleep(16)
    with source.transaction():
        for sql in seed:
            source.execute(sql)
        source.execute(f'INSERT INTO OLIST.{clock} VALUES (1,0)')

    def tick():
        control.guard()
        source.execute(f'UPDATE OLIST.{clock} SET tick=tick+1 WHERE id=1')
        return source.scn()

    def run(mode='new', batch_id=None, **flags):
        ctx = {}
        args = SimpleNamespace(mode=mode, source_profile=profile, batch_id=batch_id, **flags)
        error = None
        try:
            ingest_fn(spark, source, control, args, ctx)
        except Exception as exc:
            error = exc
            if ctx.get('table') and ctx.get('run_id'):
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
                    invalid=unavailable_snapshot(exc) or bool(ctx.get('invalid')),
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
                'mode': batch.get('mode', 'FULL'),
                'source_scn': int(batch['source_scn']),
                'scn_from': int(batch['scn_from']) if batch.get('scn_from') is not None else None,
                'schema_hash': batch['schema_hash'],
                'status': batch['status'],
                'error': safe_error(error) if error else None,
            }
        )
        return batch, ctx['run_id'], error

    def success(batch, error, message):
        detail = str(safe_error(error)) if error else ''
        demand(
            batch is not None and batch['status'] == 'SUCCEEDED' and error is None,
            message + (' ' + detail if detail else ''),
        )

    def accepted(batch):
        return control.query(
            """SELECT table_name,target_table,snapshot_id,result_kind,
            source_count,target_count,run_id::text FROM accepted_ingestion_outputs
            WHERE batch_id=?::uuid ORDER BY table_name""",
            (batch['batch_id'],),
        )

    def exact_state(batch):
        upper = int(batch['source_scn'])
        frozen = tables_from_snapshot(batch['schema_snapshot'], batch['schema_hash'])
        refs = control.state_outputs(batch['batch_id'])
        rows = {}
        for table in frozen:
            control.guard()
            names = [c.name for c in table.columns]
            oracle = source.read(table, upper).select(*names)
            ref = refs[table.name]
            bronze = read_result(
                spark,
                table,
                batch['batch_id'],
                ref['snapshot_id'],
                ref['result_kind'],
            ).select(*names)
            missing = oracle.exceptAll(bronze).count()
            extra = bronze.exceptAll(oracle).count()
            demand(missing == 0 and extra == 0, 'Trạng thái Bronze khác Oracle: ' + table.name)
            rows[table.name] = bronze.count()
        state_checks.append(
            {
                'source_scn': int(upper),
                'tables': len(rows),
                'rows': rows,
                'payload_equal': True,
            }
        )

    try:
        baseline, _, error = run()
        success(baseline, error, 'Full baseline fixture thất bại.')
        mark = initialize(control, source, baseline['batch_id'])
        demand(
            int(mark['current_scn']) == int(baseline['source_scn']),
            'Khởi tạo watermark sai baseline.',
        )
        checks.append('full_baseline_and_watermark_initialized')

        def physical(name):
            return 'OLIST.' + by_name[name].source_table

        # Two separately committed updates must collapse to the final state.
        source.execute(f"UPDATE {physical('orders')} SET order_status='paid'")
        with source.transaction():
            source.execute(
                f"UPDATE {physical('product_category_name_translation')} "
                "SET product_category_name_english='Changed category'"
            )
            source.execute(f"UPDATE {physical('customers')} SET customer_city='Changed customer'")
            source.execute(f"UPDATE {physical('sellers')} SET seller_city='Changed seller'")
            source.execute(f'UPDATE {physical("products")} SET product_weight_g=321')
            source.execute(f"UPDATE {physical('orders')} SET order_status='shipped'")
            source.execute(f'UPDATE {physical("order_items")} SET price=456.78')
            source.execute(f'UPDATE {physical("order_payments")} SET payment_value=456.78')
            source.execute(
                f"""INSERT INTO {physical('order_reviews')}
                (review_id,order_id,review_score,review_creation_date)
                VALUES ('{'n' * 32}','{'0' * 31 + '1'}',4,TIMESTAMP '2018-01-12 00:00:00')"""
            )
        tick()

        failed, _, error = run('incremental', test_fail_after_table=2)
        demand(
            isinstance(error, IngestError)
            and error.code == 'TEST_FAILURE'
            and failed is not None
            and failed['status'] == 'FAILED',
            'Không tạo được lỗi giữa các bảng current-state.',
        )
        demand(not accepted(failed), 'Batch lỗi đã công bố đầu ra.')
        demand(
            int(control.watermark(identity, profile)['current_scn']) == int(baseline['source_scn']),
            'Watermark đã tiến khi batch lỗi.',
        )
        checks.append('partial_write_failure_does_not_publish_or_advance_watermark')

        count_before = control.query(
            'SELECT COUNT(*) n FROM ingestion_batches WHERE source_profile=?',
            (profile,),
        )[0]['n']
        blocked, _, error = run('incremental')
        demand(
            blocked is None
            and isinstance(error, IngestError)
            and error.code == 'INCREMENTAL_RETRY_REQUIRED',
            'Job mới không bị chặn khi khoảng cũ cần retry.',
        )
        demand(
            control.query(
                'SELECT COUNT(*) n FROM ingestion_batches WHERE source_profile=?',
                (profile,),
            )[0]['n']
            == count_before,
            'Yêu cầu bị chặn đã tạo batch thừa.',
        )
        checks.append('failed_window_requires_retry_without_registering_new_batch')

        resumed, _, error = run('retry', failed['batch_id'], test_publish_ack_loss=True)
        demand(
            isinstance(error, IngestError)
            and error.code == 'TEST_ACK_LOSS'
            and resumed['status'] == 'SUCCEEDED',
            'Retry/publish ACK test không giữ kết quả thành công.',
        )
        demand(
            resumed['source_scn'] == failed['source_scn']
            and resumed['scn_from'] == failed['scn_from']
            and resumed['schema_hash'] == failed['schema_hash'],
            'Retry đổi khoảng SCN hoặc schema.',
        )
        mark = control.watermark(identity, profile)
        demand(
            int(mark['current_scn']) == int(resumed['source_scn'])
            and str(mark['last_batch_id']) == resumed['batch_id'],
            'Watermark không cùng batch đã công bố.',
        )
        outputs = accepted(resumed)
        demand(
            len(outputs) == 8
            and sum(int(x['source_count']) for x in outputs) == 8
            and sum(int(x['target_count']) for x in outputs) == 9,
            'Cần 8 bảng, 8 khóa thay đổi và 9 dòng trạng thái sau UPSERT.',
        )
        checks.append('same_window_retry_publishes_upsert_state')
        exact_state(resumed)
        checks.append('current_state_matches_oracle_after_changes')

        count_before = control.query(
            'SELECT COUNT(*) n FROM ingestion_runs WHERE batch_id=?::uuid',
            (resumed['batch_id'],),
        )[0]['n']
        completed, _, error = run('retry', resumed['batch_id'])
        success(completed, error, 'Retry SUCCEEDED không kết thúc thành công.')
        demand(
            control.query(
                'SELECT COUNT(*) n FROM ingestion_runs WHERE batch_id=?::uuid',
                (resumed['batch_id'],),
            )[0]['n']
            == count_before,
            'Retry SUCCEEDED tạo thêm run.',
        )
        checks.append('succeeded_retry_is_noop_after_lost_publication_ack')

        tick()
        empty, _, error = run('incremental')
        success(empty, error, 'Batch không có thay đổi thất bại.')
        empty_outputs = accepted(empty)
        previous_refs = {r['table_name']: r for r in outputs}
        demand(
            len(empty_outputs) == 8
            and all(
                int(x['source_count']) == 0
                and x['snapshot_id'] == previous_refs[x['table_name']]['snapshot_id']
                and all(x[k] == previous_refs[x['table_name']][k] for k in ('target_count',))
                and x['result_kind'] == previous_refs[x['table_name']]['result_kind']
                for x in empty_outputs
            ),
            'Khoảng không đổi phải giữ snapshot và toàn bộ trạng thái trước.',
        )
        demand(
            int(control.watermark(identity, profile)['current_scn'])
            == int(empty['source_scn'])
            > int(resumed['source_scn']),
            'Watermark không tiến qua khoảng không thay đổi.',
        )
        checks.append('zero_delta_keeps_published_snapshots_and_advances_watermark')

        # Keep a new order uncommitted while the first cutoff is published.
        writer = Source(spark, source.config)
        with writer.transaction():
            columns = ','.join(c.name for c in by_name['orders'].columns)
            values = ','.join(
                "'" + '0' * 31 + '2' + "'" if c.name == 'order_id' else c.name
                for c in by_name['orders'].columns
            )
            writer.execute(
                f"INSERT INTO {physical('orders')} ({columns}) SELECT {values} "
                f"FROM {physical('orders')} WHERE order_id='{'0' * 31 + '1'}'"
            )
            tick()
            before_commit, _, error = run('incremental')
            success(before_commit, error, 'Batch trước commit giao dịch dài thất bại.')
            demand(
                all(int(x['source_count']) == 0 for x in accepted(before_commit)),
                'Delta đã thấy giao dịch chưa commit.',
            )
        tick()
        after_commit, _, error = run('incremental')
        success(after_commit, error, 'Batch sau commit giao dịch qua biên thất bại.')
        after_outputs = accepted(after_commit)
        demand(
            len(after_outputs) == 8
            and sum(int(x['source_count']) for x in after_outputs) == 1
            and sum(int(x['target_count']) for x in after_outputs) == 10
            and next(x for x in after_outputs if x['table_name'] == 'orders')['target_count'] == 2,
            'Giao dịch qua biên không được lấy đúng ở batch sau.',
        )
        exact_state(after_commit)
        checks.append('uncommitted_transaction_excluded_then_included_after_commit_across_boundary')
        checks.append('current_state_matches_oracle_after_boundary_commit')

        after_accepted = accepted_business()
        after_schema = source.resolve_schema(before_schema, allow_additions=True)
        after_hash = schema_hash(snapshot_for(after_schema))
        after_counts = business_counts()
        demand(before_accepted == after_accepted, 'Tham chiếu đầu ra nghiệp vụ đã thay đổi.')
        demand(
            before_hash == after_hash and before_counts == after_counts,
            'Metadata/số dòng nghiệp vụ đã thay đổi.',
        )
        demand(source.identity() == identity, 'Nhận diện nguồn thay đổi trong acceptance.')
        demand(
            control.query(
                "SELECT COUNT(*) n FROM ingestion_runs WHERE status='RUNNING' OR recovery_required"
            )[0]['n']
            == 0,
            'Acceptance còn run chưa được phục hồi.',
        )
        checks.append('business_source_counts_schema_and_published_references_preserved')
        return {
            'profile': profile,
            'namespace': tables[0].namespace,
            'baseline_batch_id': baseline['batch_id'],
            'incremental_batch_id': resumed['batch_id'],
            'empty_batch_id': empty['batch_id'],
            'before_commit_batch_id': before_commit['batch_id'],
            'after_commit_batch_id': after_commit['batch_id'],
            'checks': checks,
            'runs': runs,
            'state_checks': state_checks,
            'watermark': control.watermark(identity, profile),
            'accepted_outputs': control.query(
                """SELECT batch_id::text,table_name,target_table,snapshot_id,
                result_kind,target_count FROM accepted_ingestion_outputs
                WHERE source_profile=? ORDER BY source_scn,table_name""",
                (profile,),
            ),
            'fixture_source_tables': {t.name: t.source_table for t in tables},
            'clock_table': clock,
            'business_rows_before': before_counts,
            'business_rows_after': after_counts,
            'business_accepted_references_unchanged': before_accepted == after_accepted,
            'business_source_schema_unchanged': before_hash == after_hash,
            'business_accepted_outputs': len(after_accepted),
            'note': (
                'Fixture riêng được giữ. Kiểm chứng PySpark/Oracle/Iceberg/control thật; '
                'không tạo evidence file.'
            ),
        }
    finally:
        control.stop_monitor()
        if writer is not None:
            writer.close()
