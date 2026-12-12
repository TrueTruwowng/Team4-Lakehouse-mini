#!/usr/bin/env python3
"""Container entrypoint. Invoke through tools/spark/run_ingest.py on the host."""
import argparse
from datetime import datetime, timezone
import json
import os
import sys
import time
import uuid

from bronze_ingest.contract import (
    TABLES,
    BY_NAME,
    CONTRACT_VERSION,
    IngestError,
    canonical_uuid,
    retry_action,
    safe_error,
    unavailable_snapshot,
)
from bronze_ingest.control import Control, owner_info
from bronze_ingest.source import Source
from bronze_ingest.schema import (
    profile_tables,
    snapshot_for,
    schema_hash,
    tables_from_snapshot,
)
from bronze_ingest.sink import (
    ensure_table,
    overwrite_state,
    read_result,
    with_metadata,
    state_counts,
    validate_state,
    validate_relations,
    DataQualityError,
    align_to_target,
    current_snapshot,
)
from bronze_ingest.schema_audit import (
    BronzeSchemaError,
    is_schema_runtime_error,
    raise_combined_schema_errors,
    scan_oracle_string_schema_errors,
    validate_frame_schema,
)


def emit(event, **fields):
    print(
        json.dumps(
            {
                'at': datetime.now(timezone.utc).isoformat(),
                'job': 'olist_oracle_bronze',
                'event': event,
                **fields,
            },
            ensure_ascii=False,
            default=str,
        ),
        flush=True,
    )


def config():
    def required(name):
        value = os.environ.get(name, '')
        if 'PASSWORD' not in name:
            value = value.strip()
        if not value:
            raise IngestError('MISSING_CONFIG', f'Thiếu biến môi trường {name}.')
        return value

    control = {
        'url': os.environ.get(
            'INGEST_CONTROL_JDBC_URL',
            'jdbc:postgresql://postgres:5432/lakehouse_control',
        ),
        'user': required('INGEST_CONTROL_USER'),
        'password': required('INGEST_CONTROL_PASSWORD'),
    }
    source = {
        'url': required('ORACLE_JDBC_URL'),
        'user': required('ORACLE_APP_USER'),
        'password': required('ORACLE_APP_PASSWORD'),
    }
    # Prevent accidentally storing ledger records in the Iceberg catalog database.
    if control['url'].split('?', 1)[0] != 'jdbc:postgresql://postgres:5432/lakehouse_control':
        raise IngestError('WRONG_CONTROL_DB', 'V1 yêu cầu lakehouse_control tại service postgres.')
    return source, control


def uuid_argument(value):
    try:
        return canonical_uuid(value)
    except IngestError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='mode', required=True)

    new = sub.add_parser('new')
    new.add_argument('--batch-id', type=uuid_argument)
    new.add_argument('--lab', action='store_true')
    new.add_argument('--migrate-current-state', action='store_true')
    new.add_argument('--test-fail-after-schema', type=int, choices=range(1, 9))
    new.add_argument('--test-fail-after-table', type=int, choices=range(1, 9))
    new.add_argument('--test-publish-ack-loss', action='store_true')
    new.add_argument('--test-interrupt-after-table', type=int, choices=range(1, 9))

    incremental = sub.add_parser('incremental')
    incremental.add_argument('--batch-id', type=uuid_argument)
    incremental.add_argument('--lookback-scn', type=int)
    incremental.add_argument('--lab', action='store_true')
    incremental.add_argument('--test-fail-after-table', type=int, choices=range(1, 9))
    incremental.add_argument('--test-publish-ack-loss', action='store_true')

    scn_window = sub.add_parser('scn-window')
    scn_window.add_argument('--at', required=True)
    scn_window.add_argument('--offset', default='+07:00')
    scn_window.add_argument('--lab', action='store_true')

    init = sub.add_parser('init-incremental')
    init.add_argument('--baseline-id', required=True, type=uuid_argument)
    init.add_argument('--replace-baseline', action='store_true')

    retry = sub.add_parser('retry')
    retry.add_argument('--batch-id', required=True, type=uuid_argument)
    retry.add_argument('--lab', action='store_true')
    retry.add_argument('--test-fail-after-schema', type=int, choices=range(1, 9))
    retry.add_argument('--test-fail-after-table', type=int, choices=range(1, 9))
    retry.add_argument('--test-publish-ack-loss', action='store_true')
    retry.add_argument('--test-interrupt-after-table', type=int, choices=range(1, 9))

    status = sub.add_parser('status')
    status.add_argument('--batch-id', type=uuid_argument)
    status.add_argument('--lab', action='store_true')

    recover = sub.add_parser('recover')
    recover.add_argument('--run-id', required=True, type=uuid_argument)
    recover.add_argument('--confirm-writer-stopped', action='store_true')

    abandon = sub.add_parser('abandon-batch')
    abandon.add_argument('--batch-id', required=True, type=uuid_argument)
    abandon.add_argument('--confirm-writer-stopped', action='store_true')
    abandon.add_argument('--reason', default='')

    sub.add_parser('source-init')
    sub.add_parser('probe')
    sub.add_parser('verify-control')
    sub.add_parser('verify-source')
    sub.add_parser('verify-schema')
    sub.add_parser('verify-evolution')
    sub.add_parser('verify-incremental')
    return p


def status(control, batch_id, profile=None):
    if not batch_id:
        rows = control.query(
            'SELECT batch_id::text FROM ingestion_batches '
            + ('WHERE source_profile=? ' if profile else '')
            + 'ORDER BY created_at DESC LIMIT 1',
            (profile,) if profile else (),
        )
        if not rows:
            return {'batches': []}
        batch_id = rows[0]['batch_id']
    batch = control.batch(batch_id)
    if profile and batch['source_profile'] != profile:
        raise IngestError('WRONG_PROFILE', 'Batch không thuộc profile yêu cầu.')
    return {
        'batch': batch,
        'watermarks': control.query(
            'SELECT to_jsonb(w) AS watermark FROM ingestion_watermarks w WHERE source_profile=?',
            (batch['source_profile'],),
        ),
        'runs': control.query(
            'SELECT to_jsonb(r) AS run FROM ingestion_runs r WHERE batch_id=?::uuid ORDER BY started_at',
            (batch_id,),
        ),
        'tables': control.query(
            'SELECT to_jsonb(t) AS result FROM ingestion_run_tables t WHERE batch_id=?::uuid ORDER BY run_id,table_name',
            (batch_id,),
        ),
        'accepted': control.query(
            'SELECT to_jsonb(a) AS output FROM accepted_ingestion_outputs a WHERE batch_id=?::uuid ORDER BY table_name',
            (batch_id,),
        ),
    }


def recover(control, spark, args):
    control.acquire()
    if not args.confirm_writer_stopped:
        raise IngestError(
            'CONFIRM_STOP_REQUIRED',
            'Kiểm tra writer cũ rồi dùng --confirm-writer-stopped.',
        )
    evidence = {}
    runs = control.query(
        'SELECT batch_id::text FROM ingestion_runs WHERE run_id=?::uuid',
        (args.run_id,),
    )
    if not runs:
        raise IngestError('RUN_NOT_FOUND', 'Run không tồn tại.')
    batch = control.batch(runs[0]['batch_id'])
    tables = (
        tables_from_snapshot(batch['schema_snapshot'], batch['schema_hash'])
        if batch['schema_snapshot']
        else profile_tables(batch['source_profile'])
    )
    for table in tables:
        current_layout = batch['contract_version'] in ('olist-v4-current', CONTRACT_VERSION)
        target = (
            table.target
            if current_layout or batch.get('mode') != 'INCREMENTAL'
            else 'iceberg.' + table.namespace + '_delta.' + table.name
        )
        if spark.catalog.tableExists(target):
            rows = spark.sql(f'SELECT snapshot_id,summary FROM {target}.snapshots').collect()
            evidence[table.name] = [
                int(r.snapshot_id) for r in rows if r.summary.get('run_id') == args.run_id
            ]
            if current_layout:
                head = current_snapshot(spark, target)
                if head not in evidence[table.name]:
                    evidence[table.name].append(head)
    return control.recover(args.run_id, args.confirm_writer_stopped, evidence)


def ingest(spark, source, control, args, ctx):
    if args.mode == 'incremental' or (
        args.mode == 'retry' and control.batch(args.batch_id).get('mode') == 'INCREMENTAL'
    ):
        from bronze_ingest.incremental import ingest_incremental

        return ingest_incremental(spark, source, control, args, ctx, emit)

    from pyspark import StorageLevel

    started = time.monotonic()
    control.acquire()
    requested_batch_id = getattr(args, 'batch_id', None)
    if args.mode == 'retry':
        batch = control.batch(requested_batch_id)
    elif requested_batch_id:
        batch = control.maybe_batch(requested_batch_id)
        if batch and batch.get('mode', 'FULL') != 'FULL':
            raise IngestError(
                'BATCH_MODE_CONFLICT',
                f"Batch {requested_batch_id} thuộc mode {batch.get('mode')}, không phải FULL.",
            )
    else:
        batch = None
    if batch and retry_action(batch['status']) == 'completed':
        emit('already_completed', batch_id=batch['batch_id'])
        return
    control.require_clear()
    identity = source.identity()
    profile = getattr(args, 'source_profile', None) or (
        'evolution_lab' if getattr(args, 'lab', False) else 'olist'
    )
    if batch:
        if getattr(args, 'lab', False) and batch['source_profile'] != 'evolution_lab':
            raise IngestError('WRONG_PROFILE', '--lab chỉ dành cho batch lab.')
        profile = batch['source_profile']
    scn = int(batch['source_scn']) if batch else source.scn()
    batch, run_id = control.register(
        identity,
        scn,
        owner_info(spark),
        spark.sparkContext.applicationId,
        requested_batch_id,
        profile=profile,
        mode='FULL',
        migrate_current=getattr(args, 'migrate_current_state', False),
    )
    batch_id = batch['batch_id']
    scn = int(batch['source_scn'])
    ctx.update(batch_id=batch_id, run_id=run_id)
    control.start_monitor()
    emit(
        'run_started',
        batch_id=batch_id,
        run_id=run_id,
        source_scn=scn,
        source_instance_id=batch['source_instance_id'],
        source_profile=profile,
        spark_application_id=spark.sparkContext.applicationId,
    )
    if any(batch[k] != identity[k] for k in ('source_instance_id', 'source_pdb', 'source_schema')):
        ctx['invalid'] = True
        raise IngestError('SOURCE_CHANGED', 'Nguồn hiện tại khác nguồn đã đóng băng cho batch.')
    frozen = (
        tables_from_snapshot(batch['schema_snapshot'], batch['schema_hash'])
        if batch['schema_snapshot']
        else None
    )
    reference = frozen or control.latest_schema(identity, profile)
    observed = source.resolve_schema(
        reference,
        allow_additions=not getattr(args, 'strict_schema', False),
    )
    tables = frozen or observed
    batch = control.freeze_schema(batch_id, tables)
    observed_hash = schema_hash(snapshot_for(observed, profile))
    emit(
        'schema_frozen',
        batch_id=batch_id,
        run_id=run_id,
        source_profile=profile,
        schema_hash=batch['schema_hash'],
        columns={t.name: len(t.columns) for t in tables},
    )
    allowed = {t.name: t for t in observed}
    outputs = {}
    schema_errors = []
    for ordinal, table in enumerate(tables, 1):
        control.guard()
        ctx.update(table=table.name, ambiguous=False)
        t0 = time.monotonic()
        captured = None
        control.table_update(run_id, table.name, 'RUNNING')
        try:
            count = source.count(table, scn)
            try:
                captured = source.read(table, scn).persist(StorageLevel.DISK_ONLY)
                received = captured.count()
                validate_frame_schema(captured, table, batch_id, run_id, emit)
            except BronzeSchemaError as exc:
                control.table_update(run_id, table.name, 'FAILED', error=safe_error(exc))
                schema_errors.append(exc)
                continue
            except Exception as exc:
                if is_schema_runtime_error(exc):
                    try:
                        scan_oracle_string_schema_errors(
                            source, table, scn, batch_id, run_id, emit
                        )
                    except BronzeSchemaError as sexc:
                        control.table_update(run_id, table.name, 'FAILED', error=safe_error(sexc))
                        schema_errors.append(sexc)
                        continue
                raise
            if schema_errors:
                continue
            if count != received:
                raise IngestError(
                    'SOURCE_COUNT_MISMATCH',
                    f'Số dòng nguồn/thu được lệch: {table.name}.',
                )
            added = ensure_table(spark, table, allowed[table.name], migrate=batch['layout_migration'])
            control.guard_target(batch, table)
            if added:
                emit(
                    'schema_evolved',
                    batch_id=batch_id,
                    run_id=run_id,
                    table=table.name,
                    added_columns=added,
                )
            if getattr(args, 'test_fail_after_schema', None) == ordinal:
                raise IngestError(
                    'TEST_SCHEMA_FAILURE',
                    'Lỗi thử sau khi đồng bộ schema, trước khi ghi dữ liệu.',
                )
            frame = align_to_target(
                spark,
                table,
                with_metadata(captured, batch_id, scn, batch['created_at']),
            )
            ctx['ambiguous'] = True
            snapshot = overwrite_state(
                spark,
                table.target,
                frame,
                batch_id,
                run_id,
                scn,
                batch['source_instance_id'],
                control.guard,
            )
            kind = 'EMPTY' if received == 0 else 'DATA'
            bronze = read_result(spark, table, batch_id, snapshot, kind)
            counts = state_counts(bronze)
            written = counts['target_count']
            kind = 'EMPTY' if counts['target_count'] == 0 else 'DATA'
            control.table_update(
                run_id,
                table.name,
                'WRITTEN',
                source_count=count,
                captured_count=received,
                snapshot_id=snapshot,
                result_kind=kind,
                **counts,
            )
            ctx['ambiguous'] = False
            checks = validate_state(frame, bronze, table, count, received)
            control.table_update(run_id, table.name, 'WRITTEN', checks=checks)
            outputs[table.name] = (bronze, checks)
            emit(
                'table_checked',
                batch_id=batch_id,
                run_id=run_id,
                table=table.name,
                source_scn=scn,
                source_count=count,
                captured_count=received,
                snapshot_id=snapshot,
                result_kind=kind,
                **counts,
                seconds=round(time.monotonic() - t0, 3),
            )
            if getattr(args, 'test_interrupt_after_table', None) == ordinal:
                emit('test_driver_interrupt', batch_id=batch_id, run_id=run_id, table=table.name)
                os._exit(86)  # Deliberately skip finally; opt-in recovery test only.
            if getattr(args, 'test_fail_after_table', None) == ordinal:
                raise IngestError('TEST_FAILURE', 'Lỗi kiểm thử có chủ đích sau khi ghi một số bảng.')
        except DataQualityError as exc:
            control.table_update(
                run_id,
                table.name,
                'FAILED',
                checks=exc.checks,
                error=safe_error(exc),
            )
            raise
        finally:
            if captured is not None:
                captured.unpersist(blocking=True)

    ctx['table'] = None
    if schema_errors:
        raise_combined_schema_errors(schema_errors, batch_id, run_id, emit)
    relation_results = validate_relations(outputs)
    for name, (_, checks) in outputs.items():
        extra = relation_results[name]
        checks.update(extra)
        checks['relations_valid'] = not any(extra['foreign_key_violations'].values())
        control.table_update(run_id, name, 'VALIDATED', checks=checks)

    if source.identity() != identity:
        ctx['invalid'] = True
        raise IngestError('SOURCE_CHANGED', 'Marker nguồn đã thay đổi trong khi chạy.')
    end_schema = source.resolve_schema(observed, allow_additions=True)
    if schema_hash(snapshot_for(end_schema, profile)) != observed_hash:
        raise IngestError(
            'SCHEMA_CHANGED_DURING_BATCH',
            'Schema nguồn thay đổi trong khi chạy; batch chưa được công bố.',
        )
    ctx['publish_attempted'] = True
    control.publish(batch_id, run_id)
    if getattr(args, 'test_publish_ack_loss', False):
        raise IngestError(
            'TEST_ACK_LOSS',
            'Mô phỏng không nhận được phản hồi sau khi công bố; tra cứu status.',
        )
    ctx['completed'] = True
    emit(
        'batch_succeeded',
        batch_id=batch_id,
        run_id=run_id,
        source_scn=scn,
        source_profile=profile,
        schema_hash=batch['schema_hash'],
        tables=len(outputs),
        rows=sum(x[1]['target_count'] for x in outputs.values()),
        seconds=round(time.monotonic() - started, 3),
        warnings=relation_results,
    )


def main():
    args = parser().parse_args()
    spark = None
    source = None
    control = None
    ctx = {}
    error = None
    exit_code = 0
    try:
        source_cfg, control_cfg = config()
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.appName('olist-oracle-bronze-' + args.mode)
            .config('spark.sql.ansi.enabled', 'true')
            .config('spark.sql.storeAssignmentPolicy', 'ANSI')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.timestampType', 'TIMESTAMP_LTZ')
            .config('spark.sql.catalog.iceberg.jdbc.user', os.environ.get('ICEBERG_CATALOG_USER', ''))
            .config(
                'spark.sql.catalog.iceberg.jdbc.password',
                os.environ.get('ICEBERG_CATALOG_PASSWORD', ''),
            )
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel('WARN')
        control = Control(spark, control_cfg)
        if args.mode == 'status':
            emit('status', **status(control, args.batch_id, 'evolution_lab' if args.lab else None))
        elif args.mode == 'recover':
            emit('recovered', **recover(control, spark, args))
        elif args.mode == 'abandon-batch':
            control.acquire()
            emit(
                'batch_abandoned',
                **control.abandon_batch(args.batch_id, args.confirm_writer_stopped, args.reason),
            )
        elif args.mode == 'verify-control':
            from bronze_ingest.runtime_checks import verify_control

            emit('control_verified', **verify_control(spark, control, control_cfg))
        else:
            source = Source(spark, source_cfg)
            if args.mode == 'source-init':
                control.acquire()
                control.require_clear()
                emit('source_initialized', **source.initialize_marker())
            elif args.mode == 'verify-source':
                from bronze_ingest.runtime_checks import verify_source

                control.acquire()
                control.require_clear()
                control.start_monitor()
                emit('source_verified', **verify_source(spark, source, control))
            elif args.mode == 'verify-schema':
                from bronze_ingest.runtime_checks import verify_schema

                emit('schema_verified', **verify_schema(spark, source, control, ingest))
            elif args.mode == 'verify-evolution':
                from bronze_ingest.evolution_checks import verify_evolution

                emit('evolution_verified', **verify_evolution(spark, source, control, ingest))
            elif args.mode == 'verify-incremental':
                from bronze_ingest.incremental_checks import verify_incremental

                emit('incremental_verified', **verify_incremental(spark, source, control, ingest))
            elif args.mode == 'init-incremental':
                from bronze_ingest.incremental import initialize

                emit(
                    'incremental_initialized',
                    **initialize(control, source, args.baseline_id, args.replace_baseline),
                )
            elif args.mode == 'scn-window':
                from bronze_ingest.window import plan_window

                profile = 'evolution_lab' if getattr(args, 'lab', False) else 'olist'
                emit(
                    'scn_window',
                    **plan_window(source, control, source.identity(), profile, args.at, args.offset),
                )
            elif args.mode == 'probe':
                from bronze_ingest.runtime_checks import probe

                control.acquire()
                control.require_clear()
                control.start_monitor()
                emit('probe_passed', **probe(spark, source, control))
            else:
                ingest(spark, source, control, args, ctx)
    except BaseException as exc:
        error = exc
        exit_code = 2 if isinstance(exc, IngestError) else 3
        if unavailable_snapshot(exc):
            ctx['invalid'] = True
        emit(
            'job_failed',
            **{k: v for k, v in ctx.items() if k in ('batch_id', 'run_id', 'table')},
            phase_unknown=bool(ctx.get('ambiguous')),
            error=safe_error(exc),
        )
        if control and ctx.get('run_id') and ctx.get('table'):
            try:
                control.table_update(
                    ctx['run_id'],
                    ctx['table'],
                    'UNKNOWN' if ctx.get('ambiguous') else 'FAILED',
                    error=safe_error(exc),
                )
            except Exception:
                pass
    finally:
        if control:
            control.stop_monitor()
        stopped = True
        if spark:
            try:
                spark.stop()
            except Exception:
                stopped = False
        if error and control and ctx.get('run_id') and not ctx.get('completed'):
            try:
                control.fail(
                    ctx['batch_id'],
                    ctx['run_id'],
                    safe_error(error),
                    invalid=bool(ctx.get('invalid')),
                    recovery=bool(ctx.get('ambiguous')) or not stopped,
                )
            except Exception:
                emit('recovery_required', batch_id=ctx.get('batch_id'), run_id=ctx.get('run_id'))
        for resource in (source, control):
            if resource:
                try:
                    resource.release() if isinstance(resource, Control) else resource.close()
                except Exception:
                    pass
    return exit_code


if __name__ == '__main__':
    sys.exit(main())
