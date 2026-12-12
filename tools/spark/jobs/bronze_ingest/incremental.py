"""Eight-table Oracle delta -> the same current-state Bronze tables."""
import time

from .contract import CONTRACT_VERSION, IngestError, retry_action, safe_error
from .control import owner_info
from .schema import tables_from_snapshot, snapshot_for, schema_hash
from .sink import (
    ensure_table,
    read_result,
    with_metadata,
    expected_state,
    merge_state,
    state_counts,
    validate_state,
    validate_relations,
    DataQualityError,
)


def initialize(control, source, baseline_id, replace=False):
    control.acquire()
    control.require_clear()
    identity = source.identity()
    baseline = control.batch(baseline_id)
    if baseline['contract_version'] != CONTRACT_VERSION:
        raise IngestError(
            'CURRENT_BASELINE_REQUIRED',
            'Tạo Full current-state mới trước khi khởi tạo incremental.',
        )
    if not baseline.get('schema_snapshot'):
        raise IngestError('BASELINE_SCHEMA_REQUIRED', 'Baseline cần schema đã đóng băng.')
    tables = tables_from_snapshot(baseline['schema_snapshot'], baseline['schema_hash'])
    source.resolve_schema(tables, allow_additions=False)
    return control.init_watermark(baseline_id, identity, replace=replace)


def ingest_incremental(spark, source, control, args, ctx, emit):
    from pyspark import StorageLevel
    from .delta import delta_counts, read_delta, validate_delta, _interval
    from .schema_audit import (
        BronzeSchemaError,
        is_schema_runtime_error,
        raise_combined_schema_errors,
        scan_oracle_string_schema_errors,
        validate_frame_schema,
    )

    started = time.monotonic()
    control.acquire()
    requested_batch_id = getattr(args, 'batch_id', None)
    if args.mode == 'retry':
        previous = control.batch(requested_batch_id)
    elif requested_batch_id:
        previous = control.maybe_batch(requested_batch_id)
        if previous and previous.get('mode') != 'INCREMENTAL':
            raise IngestError(
                'BATCH_MODE_CONFLICT',
                f"Batch {requested_batch_id} thuộc mode {previous.get('mode')}, không phải INCREMENTAL.",
            )
    else:
        previous = None
    if previous and getattr(args, 'lab', False) and previous['source_profile'] != 'evolution_lab':
        raise IngestError('WRONG_PROFILE', '--lab chỉ dành cho batch lab.')
    if previous and retry_action(previous['status']) == 'completed':
        emit('already_completed', batch_id=previous['batch_id'])
        return
    control.require_clear()
    identity = source.identity()
    profile = (
        previous['source_profile']
        if previous
        else getattr(args, 'source_profile', None)
        or ('evolution_lab' if getattr(args, 'lab', False) else 'olist')
    )
    if previous:
        baseline_id = previous['baseline_batch_id']
        lower, upper = int(previous['scn_from']), int(previous['source_scn'])
        lookback = int(previous['lookback_scn']) if previous.get('lookback_scn') is not None else None
    else:
        mark = control.watermark(identity, profile)
        baseline_id = mark['baseline_batch_id']
        lower, upper = int(mark['current_scn']), source.scn()
        if upper <= lower:
            raise IngestError('NO_NEW_SCN', 'Oracle chưa có SCN mới sau watermark.')
        raw_lookback = getattr(args, 'lookback_scn', None)
        lookback = int(raw_lookback) if raw_lookback is not None else None
        if lookback is not None:
            _interval(lower, upper, lookback)
    baseline = control.batch(baseline_id)
    if baseline['contract_version'] != CONTRACT_VERSION:
        raise IngestError(
            'CURRENT_BASELINE_REQUIRED',
            'Watermark vẫn trỏ layout cũ; chuyển baseline sau Full mới.',
        )
    tables = tables_from_snapshot(baseline['schema_snapshot'], baseline['schema_hash'])
    batch, run_id = control.register(
        identity,
        upper,
        owner_info(spark),
        spark.sparkContext.applicationId,
        requested_batch_id,
        profile=profile,
        mode='INCREMENTAL',
        baseline_batch_id=baseline_id,
        scn_from=lower,
        lookback_scn=lookback,
    )
    batch_id = batch['batch_id']
    ctx.update(batch_id=batch_id, run_id=run_id)
    control.start_monitor()
    emit(
        'run_started',
        batch_id=batch_id,
        run_id=run_id,
        mode='INCREMENTAL',
        source_scn=upper,
        scn_from=lower,
        lookback_scn=lookback,
        baseline_batch_id=baseline_id,
        source_profile=profile,
        contract_version=CONTRACT_VERSION,
    )
    if any(batch[k] != identity[k] for k in ('source_instance_id', 'source_pdb', 'source_schema')):
        ctx['invalid'] = True
        raise IngestError('SOURCE_CHANGED', 'Nguồn khác nhận diện đã đóng băng.')
    observed = source.resolve_schema(tables, allow_additions=False)
    digest = schema_hash(snapshot_for(observed, profile))
    if digest != baseline['schema_hash']:
        raise IngestError('SCHEMA_DRIFT', 'Incremental yêu cầu schema giống baseline.')
    batch = control.freeze_schema(batch_id, tables)
    outputs = {}
    schema_errors = []
    try:
        for ordinal, table in enumerate(tables, 1):
            control.guard()
            ctx.update(table=table.name, ambiguous=False)
            control.table_update(run_id, table.name, 'RUNNING')
            captured = before = expected = actual = None
            at = time.monotonic()
            try:
                count, deleted_ignored = delta_counts(source, table, lower, upper, lookback)
                try:
                    captured = read_delta(source, table, lower, upper, lookback).persist(StorageLevel.DISK_ONLY)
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
                                source, table, upper, batch_id, run_id, emit, lo=lower, lookback=lookback
                            )
                        except BronzeSchemaError as sexc:
                            control.table_update(run_id, table.name, 'FAILED', error=safe_error(sexc))
                            schema_errors.append(sexc)
                            continue
                    raise
                if schema_errors:
                    # Đã có bảng trước lỗi schema: chỉ quét nốt schema các bảng còn lại, không ghi thêm.
                    continue
                changes = validate_delta(
                    captured,
                    table,
                    count,
                    received,
                    deleted_keys_ignored=deleted_ignored,
                )
                ensure_table(spark, table)
                control.guard_target(batch, table)
                base = batch['input_snapshots'][table.name]
                before = read_result(
                    spark,
                    table,
                    batch_id,
                    int(base) if base is not None else None,
                    'EMPTY' if base is None else 'DATA',
                ).persist(StorageLevel.DISK_ONLY)
                changes['before_count'] = before.count()
                expected = expected_state(
                    before,
                    captured,
                    table,
                    batch_id,
                    upper,
                    batch['created_at'],
                ).persist(StorageLevel.DISK_ONLY)
                if received:
                    ctx['ambiguous'] = True
                    frame = with_metadata(captured, batch_id, upper, batch['created_at'])
                    snapshot = merge_state(spark, table, frame, control.guard)
                else:
                    # Empty delta is a no-op, not an empty target table.
                    snapshot = int(base) if base is not None else None
                actual = read_result(
                    spark,
                    table,
                    batch_id,
                    snapshot,
                    'EMPTY' if snapshot is None else 'DATA',
                ).persist(StorageLevel.DISK_ONLY)
                counts = state_counts(actual)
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
                checks = validate_state(expected, actual, table, count, received, changes)
                checks.update(
                    state_required_valid=checks['required_valid'],
                    state_keys_valid=checks['pk_valid'],
                )
                control.table_update(run_id, table.name, 'WRITTEN', checks=checks)
                outputs[table.name] = (actual, checks)
                actual = None
                emit(
                    'table_checked',
                    batch_id=batch_id,
                    run_id=run_id,
                    mode='INCREMENTAL',
                    table=table.name,
                    scn_from=lower,
                    lookback_scn=lookback,
                    source_scn=upper,
                    source_count=count,
                    captured_count=received,
                    deleted_keys_ignored=deleted_ignored,
                    snapshot_id=snapshot,
                    result_kind=kind,
                    **counts,
                    changes=changes,
                    seconds=round(time.monotonic() - at, 3),
                )
                if getattr(args, 'test_fail_after_table', None) == ordinal:
                    raise IngestError(
                        'TEST_FAILURE',
                        'Lỗi kiểm thử sau khi xử lý một số bảng current-state.',
                    )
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
                for frame in (captured, before, expected, actual):
                    if frame is not None:
                        frame.unpersist(blocking=True)

        ctx['table'] = None
        if schema_errors:
            raise_combined_schema_errors(schema_errors, batch_id, run_id, emit)
        relations = validate_relations(outputs)
        for name, (_, checks) in outputs.items():
            checks.update(relations[name])
            checks['relations_valid'] = not any(checks['foreign_key_violations'].values())
            control.table_update(run_id, name, 'VALIDATED', checks=checks)

        if source.identity() != identity:
            ctx['invalid'] = True
            raise IngestError('SOURCE_CHANGED', 'Nhận diện nguồn đổi trong khi chạy.')
        end = source.resolve_schema(tables, allow_additions=False)
        if schema_hash(snapshot_for(end, profile)) != digest:
            raise IngestError('SCHEMA_CHANGED_DURING_BATCH', 'Schema nguồn đổi trong khi chạy.')
        ctx['publish_attempted'] = True
        control.publish(batch_id, run_id)
        if getattr(args, 'test_publish_ack_loss', False):
            raise IngestError(
                'TEST_ACK_LOSS',
                'Mất phản hồi sau công bố; tra cứu status trước khi retry.',
            )
        ctx['completed'] = True
        emit(
            'batch_succeeded',
            batch_id=batch_id,
            run_id=run_id,
            mode='INCREMENTAL',
            baseline_batch_id=baseline_id,
            scn_from=lower,
            source_scn=upper,
            source_profile=profile,
            contract_version=CONTRACT_VERSION,
            tables=len(outputs),
            delta_rows=sum(c['captured_count'] for _, c in outputs.values()),
            state_rows=sum(c['target_count'] for _, c in outputs.values()),
            seconds=round(time.monotonic() - started, 3),
        )
    finally:
        for frame, _ in outputs.values():
            frame.unpersist(blocking=True)
