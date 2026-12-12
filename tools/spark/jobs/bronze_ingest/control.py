"""PostgreSQL ledger and cooperative, session-scoped pipeline admission."""
import json
import os
import socket
import threading
import uuid
from pathlib import Path

from .contract import (
    CONTRACT_VERSION,
    EXPECTED_TABLES,
    LOCK_ID,
    TABLES,
    IngestError,
    canonical_uuid,
    retry_action,
    checked_scn,
)
from .jdbc import Jdbc
from .schema import (
    profile_tables,
    snapshot_for,
    schema_hash,
    tables_from_snapshot,
)

INCREMENTAL_CONTRACT = CONTRACT_VERSION


def same_source(left, right):
    return all(
        left.get(name) == right.get(name)
        for name in ('source_instance_id', 'source_pdb', 'source_schema')
    )


def process_start(pid):
    try:
        # comm can contain spaces/parentheses; fields after the final ')' start at #3.
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return None if fields[0] == 'Z' else fields[19]
    except (FileNotFoundError, ProcessLookupError):
        return None


def owner_info(spark):
    java_pid = int(spark._jvm.java.lang.ProcessHandle.current().pid())
    return {
        'hostname': socket.gethostname(),
        'python_pid': os.getpid(),
        'python_start': process_start(os.getpid()),
        'java_pid': java_pid,
        'java_start': process_start(java_pid),
    }


class Control(Jdbc):
    def __init__(self, spark, config):
        super().__init__(spark, config['url'], config['user'], config['password'], 'postgres')
        self.spark = spark
        self.held = False
        self.lost = threading.Event()
        self.done = threading.Event()
        self.monitor = None
        self.run_id = None

    def acquire(self):
        if self.held:
            self.guard()
            return
        row = self.query('SELECT pg_try_advisory_lock(?) AS acquired', (LOCK_ID,))[0]
        if not row['acquired']:
            raise IngestError(
                'LOCK_BUSY',
                'Một job Olist khác đang giữ khóa; yêu cầu bị từ chối.',
            )
        self.held = True

    def guard(self):
        if not self.held or self.lost.is_set():
            raise IngestError(
                'LOCK_LOST',
                'Mất quyền giữ khóa; phải dừng và xác minh writer cũ.',
            )
        try:
            row = self.query(
                """SELECT EXISTS (SELECT FROM pg_locks
                WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted
                AND classid::bigint=? AND objid::bigint=? AND objsubid=1) AS held""",
                (LOCK_ID >> 32, LOCK_ID & 0xFFFFFFFF),
            )[0]
            if not row['held']:
                raise RuntimeError('lock missing')
        except Exception:
            self.lost.set()
            raise IngestError('LOCK_LOST', 'Mất kết nối/quyền giữ khóa; dừng xử lý.') from None

    def require_clear(self):
        self.guard()
        rows = self.query(
            """SELECT run_id::text FROM ingestion_runs
                WHERE status='RUNNING' OR recovery_required ORDER BY started_at LIMIT 1"""
        )
        if rows:
            raise IngestError(
                'RECOVERY_REQUIRED',
                f"Cần xác minh/phục hồi run {rows[0]['run_id']} trước khi nhận job mới.",
            )

    def maybe_batch(self, batch_id, for_update=False):
        rows = self.query(
            'SELECT to_jsonb(b) AS payload FROM ingestion_batches b '
            'WHERE batch_id=?::uuid' + (' FOR UPDATE' if for_update else ''),
            (batch_id,),
        )
        return rows[0]['payload'] if rows else None

    def batch(self, batch_id, for_update=False):
        row = self.maybe_batch(batch_id, for_update=for_update)
        if row is None:
            raise IngestError(
                'BATCH_NOT_FOUND',
                'Batch không tồn tại; không tự tạo batch thay thế.',
            )
        return row

    def watermark(self, identity, profile='olist'):
        rows = self.query(
            'SELECT to_jsonb(w) AS payload FROM ingestion_watermarks w '
            'WHERE source_profile=?',
            (profile,),
        )
        if not rows:
            raise IngestError(
                'WATERMARK_NOT_INITIALIZED',
                'Chọn full batch thành công và chạy init-incremental trước.',
            )
        result = rows[0]['payload']
        if not same_source(result, identity):
            raise IngestError(
                'SOURCE_CHANGED',
                'Nguồn hiện tại khác nguồn của watermark; cần baseline mới.',
            )
        return result

    def state_outputs(self, batch_id):
        batch = self.batch(batch_id)
        if batch['status'] != 'SUCCEEDED' or batch['contract_version'] != CONTRACT_VERSION:
            raise IngestError(
                'CURRENT_BASELINE_REQUIRED',
                'Cần batch current-state đã công bố; không đọc layout cũ như trạng thái hiện tại.',
            )
        rows = self.query(
            """SELECT table_name,target_table,result_kind,snapshot_id,target_count
            FROM accepted_ingestion_outputs WHERE batch_id=?::uuid""",
            (batch_id,),
        )
        tables = profile_tables(batch['source_profile'])
        if len(rows) != len(tables) or {r['table_name'] for r in rows} != {t.name for t in tables}:
            raise IngestError('INCOMPLETE_OUTPUTS', 'Batch phải có đủ tám đầu ra đã công bố.')
        result = {r['table_name']: r for r in rows}
        for table in tables:
            row = result[table.name]
            if row['target_table'] != table.target or row['result_kind'] not in ('DATA', 'EMPTY'):
                raise IngestError('CONTRACT_DRIFT', 'Đầu ra không phải bảng trạng thái của profile.')
            count = row['target_count']
            if count is None or count < 0 or (row['result_kind'] == 'EMPTY') != (count == 0):
                raise IngestError('CONTRACT_DRIFT', 'Số dòng trạng thái và DATA/EMPTY không khớp.')
            if count > 0 and row['snapshot_id'] is None:
                raise IngestError('MISSING_SNAPSHOT', 'Có dữ liệu phải có snapshot thật.')
        return result

    def init_watermark(self, baseline_id, identity, replace=False):
        self.require_clear()
        baseline = self.batch(canonical_uuid(baseline_id))
        if baseline.get('mode', 'FULL') != 'FULL' or baseline['status'] != 'SUCCEEDED':
            raise IngestError('INVALID_BASELINE', 'Baseline phải là full batch đã SUCCEEDED.')
        if not same_source(baseline, identity):
            raise IngestError('SOURCE_CHANGED', 'Baseline thuộc nguồn khác với Oracle hiện tại.')
        if not baseline.get('schema_snapshot') or not baseline.get('schema_hash'):
            raise IngestError(
                'INVALID_BASELINE',
                'Baseline cần schema snapshot/hash; chạy một full batch mới.',
            )
        if baseline['contract_version'] != CONTRACT_VERSION:
            raise IngestError(
                'CURRENT_BASELINE_REQUIRED',
                'Baseline cũ chỉ dùng truy vết; tạo Full current-state mới.',
            )
        marks = self.query(
            'SELECT to_jsonb(w) AS payload FROM ingestion_watermarks w WHERE source_profile=?',
            (baseline['source_profile'],),
        )
        check_batch = baseline['batch_id']
        if marks and str(marks[0]['payload']['baseline_batch_id']) == baseline['batch_id']:
            check_batch = marks[0]['payload']['last_batch_id']
        from .sink import current_snapshot

        for row in self.state_outputs(check_batch).values():
            if (
                not self.spark.catalog.tableExists(row['target_table'])
                or current_snapshot(self.spark, row['target_table']) != row['snapshot_id']
            ):
                raise IngestError(
                    'TARGET_HEAD_CHANGED',
                    'Latest Bronze khác bộ trạng thái đã công bố; phục hồi trước khi khởi tạo.',
                )
        return self.query(
            'SELECT init_ingestion_watermark(?::uuid,?) AS payload',
            (baseline['batch_id'], bool(replace)),
        )[0]['payload']

    def _check_incremental_window(self, source, profile, baseline_id, scn_from, scn_to):
        watermark = self.watermark(source, profile)
        if (
            str(watermark['baseline_batch_id']) != str(baseline_id)
            or int(watermark['current_scn']) != checked_scn(scn_from)
        ):
            raise IngestError(
                'WATERMARK_CONFLICT',
                'Baseline hoặc mốc đầu khác watermark hiện tại; không bỏ qua khoảng.',
            )
        if checked_scn(scn_to) <= int(watermark['current_scn']):
            raise IngestError(
                'EMPTY_SCN_INTERVAL',
                'Mốc cuối phải lớn hơn watermark; thử lại khi Oracle có SCN mới.',
            )
        return watermark

    def register(
        self,
        source,
        scn,
        owner,
        application_id,
        batch_id=None,
        profile='olist',
        mode='FULL',
        baseline_batch_id=None,
        scn_from=None,
        migrate_current=False,
        lookback_scn=None,
    ):
        self.require_clear()
        run_id = str(uuid.uuid4())
        with self.transaction():
            existing = self.maybe_batch(batch_id, True) if batch_id else None
            if existing is not None:
                batch = existing
                retry_action(batch['status'])
                if (
                    batch['contract_version'] != CONTRACT_VERSION
                    or tuple(batch['expected_tables']) != EXPECTED_TABLES
                ):
                    raise IngestError(
                        'ARCHIVED_BATCH',
                        'Không ghi lại batch layout cũ; giữ lịch sử và tạo Full current-state mới.',
                    )
                if not batch.get('input_snapshots'):
                    raise IngestError(
                        'CONTRACT_DRIFT',
                        'Batch chưa cố định bộ snapshot trước ghi.',
                    )
                if mode and batch['mode'] != mode:
                    raise IngestError(
                        'BATCH_MODE_CONFLICT',
                        f"Batch {batch['batch_id']} thuộc mode {batch['mode']}, không khớp {mode}.",
                    )
                profile = batch['source_profile']
                mode = batch['mode']
                if not same_source(batch, source):
                    raise IngestError('SOURCE_CHANGED', 'Không retry batch trên nguồn khác.')
                newer = self.query(
                    """SELECT batch_id::text FROM ingestion_batches
                    WHERE source_profile=? AND contract_version=? AND source_scn>?
                    ORDER BY source_scn DESC LIMIT 1""",
                    (profile, CONTRACT_VERSION, batch['source_scn']),
                )
                if newer:
                    raise IngestError(
                        'BATCH_SUPERSEDED',
                        'Có batch mới hơn; không ghi lùi trạng thái Bronze.',
                    )
                if mode == 'INCREMENTAL':
                    mark = self._check_incremental_window(
                        source,
                        profile,
                        batch['baseline_batch_id'],
                        batch['scn_from'],
                        batch['source_scn'],
                    )
                    if str(mark['last_batch_id']) != str(batch['input_batch_id']):
                        raise IngestError(
                            'WATERMARK_CONFLICT',
                            'Bộ đầu vào retry khác batch đã công bố tại mốc đầu.',
                        )
            else:
                if mode not in ('FULL', 'INCREMENTAL'):
                    raise IngestError(
                        'INVALID_MODE',
                        'Chế độ ingest phải là FULL hoặc INCREMENTAL.',
                    )
                if lookback_scn is not None:
                    if mode != 'INCREMENTAL':
                        raise IngestError(
                            'INVALID_MODE',
                            '--lookback-scn chỉ dùng với INCREMENTAL.',
                        )
                    lookback_scn = checked_scn(lookback_scn)
                    if lookback_scn >= checked_scn(scn_from):
                        raise IngestError(
                            'INVALID_SCN_RANGE',
                            'Mốc lùi (lookback) phải nhỏ hơn mốc đầu incremental.',
                        )
                input_batch_id = None
                if mode == 'INCREMENTAL':
                    mark = self._check_incremental_window(
                        source,
                        profile,
                        baseline_batch_id,
                        scn_from,
                        scn,
                    )
                    blocked = self.query(
                        """SELECT batch_id::text FROM ingestion_batches
                        WHERE mode='INCREMENTAL' AND baseline_batch_id=?::uuid AND scn_from=?
                          AND status IN ('PENDING','RUNNING','FAILED','INVALID') LIMIT 1""",
                        (baseline_batch_id, scn_from),
                    )
                    if blocked:
                        raise IngestError(
                            'INCREMENTAL_RETRY_REQUIRED',
                            f"Khoảng này đã có batch {blocked[0]['batch_id']}; "
                            "retry batch cũ hoặc tạo baseline mới.",
                        )
                    latest = self.query(
                        """SELECT batch_id::text FROM ingestion_batches
                        WHERE source_profile=? AND contract_version=? AND mode='FULL'
                          AND status='SUCCEEDED' AND source_scn>? LIMIT 1""",
                        (profile, CONTRACT_VERSION, mark['current_scn']),
                    )
                    if latest:
                        raise IngestError(
                            'BASELINE_SWITCH_REQUIRED',
                            'Có Full mới; khởi tạo watermark cho baseline mới trước.',
                        )
                    input_batch_id = str(mark['last_batch_id'])
                    refs = self.state_outputs(input_batch_id)
                    inputs = {
                        name: str(r['snapshot_id']) if r['snapshot_id'] is not None else None
                        for name, r in refs.items()
                    }
                elif baseline_batch_id is not None or scn_from is not None:
                    raise IngestError(
                        'INVALID_MODE',
                        'Full batch không có baseline hoặc mốc đầu incremental.',
                    )
                else:
                    from .sink import current_snapshot

                    inputs = {}
                    for table in profile_tables(profile):
                        head = (
                            current_snapshot(self.spark, table.target)
                            if self.spark.catalog.tableExists(table.target)
                            else None
                        )
                        inputs[table.name] = str(head) if head is not None else None
                batch_id = canonical_uuid(batch_id) if batch_id else str(uuid.uuid4())
                names = "ARRAY[" + ','.join("'" + n + "'" for n in EXPECTED_TABLES) + "]::text[]"
                self.execute(
                    f"""INSERT INTO ingestion_batches(batch_id,source_instance_id,
                    source_pdb,source_schema,source_scn,contract_version,source_profile,expected_tables,status,
                    mode,baseline_batch_id,scn_from,input_batch_id,input_snapshots,layout_migration,lookback_scn)
                    VALUES (?::uuid,?,?,?,?,?,?,{names},'PENDING',?,?::uuid,?,?::uuid,?::jsonb,?,?)""",
                    (
                        batch_id,
                        source['source_instance_id'],
                        source['source_pdb'],
                        source['source_schema'],
                        scn,
                        CONTRACT_VERSION,
                        profile,
                        mode,
                        baseline_batch_id,
                        scn_from,
                        input_batch_id,
                        inputs,
                        bool(migrate_current),
                        lookback_scn,
                    ),
                )
                batch = self.batch(batch_id)
            self.execute(
                """INSERT INTO ingestion_runs(run_id,batch_id,status,owner,spark_application_id)
                VALUES (?::uuid,?::uuid,'RUNNING',?::jsonb,?)""",
                (run_id, batch_id, owner, application_id),
            )
            for table in profile_tables(profile):
                before = batch['input_snapshots'][table.name]
                self.execute(
                    """INSERT INTO ingestion_run_tables
                    (run_id,batch_id,table_name,target_table,status,before_snapshot_id)
                    VALUES (?::uuid,?::uuid,?,?,'PENDING',?)""",
                    (
                        run_id,
                        batch_id,
                        table.name,
                        table.target,
                        int(before) if before is not None else None,
                    ),
                )
            self.execute(
                """UPDATE ingestion_batches SET status='RUNNING',
                updated_at=clock_timestamp(),error=NULL,finished_at=NULL WHERE batch_id=?::uuid""",
                (batch_id,),
            )
        self.run_id = run_id
        return self.batch(batch_id), run_id

    def guard_target(self, batch, table):
        """Only the frozen base, this batch's writes, or recovered heads may be resumed."""
        from .sink import current_snapshot

        self.guard()
        before = batch['input_snapshots'][table.name]
        allowed = {int(before) if before is not None else None}
        rows = self.query(
            """SELECT snapshot_id FROM ingestion_run_tables
            WHERE batch_id=?::uuid AND table_name=? AND snapshot_id IS NOT NULL""",
            (batch['batch_id'], table.name),
        )
        allowed.update(int(r['snapshot_id']) for r in rows)
        recovered = self.query(
            """SELECT recovery_evidence FROM ingestion_runs
            WHERE batch_id=?::uuid AND recovery_evidence IS NOT NULL""",
            (batch['batch_id'],),
        )
        for row in recovered:
            values = (row['recovery_evidence'].get('snapshots') or {}).get(table.name, [])
            allowed.update(int(value) if value is not None else None for value in values)
        current = current_snapshot(self.spark, table.target)
        if current not in allowed:
            raise IngestError(
                'TARGET_HEAD_CHANGED',
                'Snapshot latest nằm ngoài batch; xác minh writer và recover trước.',
            )
        return current

    def latest_schema(self, source, profile):
        rows = self.query(
            """SELECT schema_snapshot,schema_hash FROM ingestion_batches
            WHERE source_instance_id=? AND source_pdb=? AND source_schema=? AND source_profile=?
              AND mode='FULL' AND schema_snapshot IS NOT NULL ORDER BY created_at DESC LIMIT 1""",
            (
                source['source_instance_id'],
                source['source_pdb'],
                source['source_schema'],
                profile,
            ),
        )
        if not rows:
            return profile_tables(profile)
        return tables_from_snapshot(rows[0]['schema_snapshot'], rows[0]['schema_hash'])

    def freeze_schema(self, batch_id, tables):
        self.guard()
        with self.transaction():
            batch = self.batch(batch_id, True)
            snapshot = snapshot_for(tables, batch['source_profile'])
            digest = schema_hash(snapshot)
            if batch.get('mode', 'FULL') == 'INCREMENTAL':
                baseline = self.batch(batch['baseline_batch_id'])
                if snapshot != baseline['schema_snapshot'] or digest != baseline['schema_hash']:
                    raise IngestError(
                        'INCREMENTAL_SCHEMA_DRIFT',
                        'Incremental bản đầu giữ schema của baseline; cần baseline mới khi schema đổi.',
                    )
            if batch['schema_snapshot'] is None:
                self.execute(
                    """UPDATE ingestion_batches SET schema_snapshot=?::jsonb,schema_hash=?,
                    updated_at=clock_timestamp() WHERE batch_id=?::uuid""",
                    (snapshot, digest, batch_id),
                )
            elif batch['schema_snapshot'] != snapshot or batch['schema_hash'] != digest:
                raise IngestError('CONTRACT_DRIFT', 'Không thay schema đã đóng băng của batch.')
        return self.batch(batch_id)

    def start_monitor(self):
        if self.monitor and self.monitor.is_alive():
            return
        self.done.clear()

        def monitor():
            while not self.done.wait(5):
                try:
                    self.guard()
                    if self.run_id:
                        self.execute(
                            """UPDATE ingestion_runs SET heartbeat_at=clock_timestamp()
                            WHERE run_id=?::uuid AND status='RUNNING'""",
                            (self.run_id,),
                        )
                except Exception:
                    self.lost.set()
                    try:
                        self.spark.sparkContext.cancelAllJobs()
                    except Exception:
                        pass
                    return

        self.monitor = threading.Thread(target=monitor, name='ingest-lock-monitor', daemon=True)
        self.monitor.start()

    def stop_monitor(self):
        self.done.set()
        if self.monitor:
            self.monitor.join(timeout=25)
            if not self.monitor.is_alive():
                self.monitor = None

    def table_update(self, run_id, table_name, status, **fields):
        self.guard()
        allowed = {
            'source_count',
            'captured_count',
            'target_count',
            'snapshot_id',
            'result_kind',
            'checks',
            'error',
        }
        if not set(fields) <= allowed:
            raise ValueError('Unknown result fields')
        assignments = ['status=?']
        params = [status]
        for key, value in fields.items():
            assignments.append(key + '=?' + ('::jsonb' if key in ('checks', 'error') else ''))
            params.append(value)
        if status == 'RUNNING':
            assignments.append('started_at=clock_timestamp()')
        if status in ('VALIDATED', 'FAILED', 'UNKNOWN'):
            assignments.append('finished_at=clock_timestamp()')
        params.extend([run_id, table_name])
        updated = self.execute(
            'UPDATE ingestion_run_tables SET '
            + ','.join(assignments)
            + ' WHERE run_id=?::uuid AND table_name=?',
            params,
        )
        if updated != 1:
            raise IngestError('CONTROL_INVARIANT', 'Không cập nhật được đúng một kết quả bảng.')

    def publish(self, batch_id, run_id):
        self.guard()
        from .sink import current_snapshot

        refs = self.query(
            """SELECT target_table,snapshot_id FROM ingestion_run_tables
            WHERE batch_id=?::uuid AND run_id=?::uuid AND status='VALIDATED'""",
            (batch_id, run_id),
        )
        if len(refs) != len(EXPECTED_TABLES):
            raise IngestError('INCOMPLETE_OUTPUTS', 'Chưa đủ tám bảng VALIDATED.')
        for row in refs:
            if current_snapshot(self.spark, row['target_table']) != row['snapshot_id']:
                raise IngestError(
                    'TARGET_HEAD_CHANGED',
                    'Latest Bronze thay đổi trước công bố; giữ watermark cũ.',
                )
        # The publication transaction is independent of the eight Iceberg commits.
        row = self.query(
            'SELECT publish_ingestion(?::uuid,?::uuid) AS published',
            (batch_id, run_id),
        )[0]
        if not row['published']:
            raise IngestError('PUBLISH_REJECTED', 'Không thể công bố run này.')

    def fail(self, batch_id, run_id, error, invalid=False, recovery=False):
        self.guard()
        with self.transaction():
            batch = self.batch(batch_id, True)
            if batch['status'] == 'SUCCEEDED':
                return  # lost publication acknowledgement must not undo success
            self.execute(
                """UPDATE ingestion_runs SET status='FAILED',finished_at=clock_timestamp(),
                recovery_required=?,error=?::jsonb WHERE run_id=?::uuid AND status='RUNNING'""",
                (recovery, error, run_id),
            )
            self.execute(
                """UPDATE ingestion_batches SET status=?,updated_at=clock_timestamp(),
                finished_at=clock_timestamp(),error=?::jsonb WHERE batch_id=?::uuid
                AND status NOT IN ('SUCCEEDED','INVALID')""",
                ('INVALID' if invalid else 'FAILED', error, batch_id),
            )

    def recover(self, run_id, confirmed, snapshot_evidence):
        self.guard()
        if not confirmed:
            raise IngestError(
                'CONFIRM_STOP_REQUIRED',
                'Phục hồi cần --confirm-writer-stopped sau kiểm tra writer.',
            )
        rows = self.query(
            'SELECT to_jsonb(r) AS payload FROM ingestion_runs r WHERE run_id=?::uuid',
            (run_id,),
        )
        if not rows:
            raise IngestError('RUN_NOT_FOUND', 'Run không tồn tại.')
        run = rows[0]['payload']
        if run['status'] == 'SUCCEEDED':
            raise IngestError('ALREADY_SUCCEEDED', 'Run đã thành công; không phục hồi/ghi lại.')
        owner = run['owner']
        if owner.get('hostname') == socket.gethostname():
            for kind in ('python', 'java'):
                pid = owner.get(kind + '_pid')
                start = owner.get(kind + '_start')
                if pid and start and process_start(pid) == start:
                    raise IngestError(
                        'WRITER_ALIVE',
                        'Tiến trình writer cũ vẫn đang tồn tại; chưa được tiếp quản.',
                    )
        evidence = {
            'confirmed_stopped': True,
            'checked_by': owner_info(self.spark),
            'snapshots': snapshot_evidence,
        }
        with self.transaction():
            batch = self.batch(run['batch_id'], True)
            if batch['status'] == 'SUCCEEDED':
                raise IngestError('ALREADY_SUCCEEDED', 'Batch đã công bố; chỉ tra cứu kết quả.')
            self.execute(
                """UPDATE ingestion_run_tables SET status='UNKNOWN',finished_at=clock_timestamp(),
                error=?::jsonb WHERE run_id=?::uuid AND status='RUNNING'""",
                (
                    {
                        'code': 'INTERRUPTED',
                        'message': 'Kết quả ghi cần đối chiếu sau khi writer dừng.',
                    },
                    run_id,
                ),
            )
            self.execute(
                """UPDATE ingestion_runs SET status=CASE WHEN status='RUNNING' THEN 'INTERRUPTED'
                ELSE status END,recovery_required=FALSE,finished_at=coalesce(finished_at,clock_timestamp()),
                recovery_evidence=?::jsonb WHERE run_id=?::uuid""",
                (evidence, run_id),
            )
            if batch['status'] not in ('INVALID', 'FAILED'):
                self.execute(
                    """UPDATE ingestion_batches SET status='FAILED',updated_at=clock_timestamp(),
                    error=?::jsonb WHERE batch_id=?::uuid""",
                    (
                        {
                            'code': 'INTERRUPTED',
                            'message': 'Writer cũ đã được xác minh dừng; có thể xét retry.',
                        },
                        run['batch_id'],
                    ),
                )
        return {'run_id': run_id, 'batch_id': run['batch_id'], 'recovered': True}

    def abandon_batch(self, batch_id, confirmed, reason=''):
        """Explicitly abandon a FAILED/INVALID incremental batch after rolling back any partial heads to S0."""
        self.guard()
        if not confirmed:
            raise IngestError(
                'CONFIRM_STOP_REQUIRED',
                'Abandon batch cần --confirm-writer-stopped sau khi xác minh writer đã dừng.',
            )
        self.require_clear()
        bid = canonical_uuid(batch_id)
        batch = self.batch(bid)
        if batch['status'] == 'ABANDONED':
            return {'batch_id': bid, 'status': 'ABANDONED', 'already_abandoned': True, 'rolled_back_tables': []}
        if batch.get('mode') != 'INCREMENTAL' or batch['status'] not in ('FAILED', 'INVALID'):
            raise IngestError(
                'CANNOT_ABANDON_BATCH',
                f"Chỉ abandon được batch INCREMENTAL ở trạng thái FAILED/INVALID (hiện tại: mode={batch.get('mode')}, status={batch['status']}).",
            )
        inputs = batch.get('input_snapshots') or {}
        from .sink import current_snapshot

        rolled_back = []
        for table in profile_tables(batch['source_profile']):
            if not self.spark.catalog.tableExists(table.target):
                continue
            expected = inputs.get(table.name)
            expected_int = int(expected) if expected is not None else None
            actual = current_snapshot(self.spark, table.target)
            if actual != expected_int:
                if expected_int is None:
                    raise IngestError(
                        'CANNOT_ROLLBACK_EMPTY',
                        f'Bảng {table.name} trước batch chưa có snapshot; không thể rollback_to_snapshot.',
                    )
                short_name = table.target.removeprefix('iceberg.')
                self.spark.sql(
                    f"CALL iceberg.system.rollback_to_snapshot('{short_name}', {expected_int})"
                )
                if current_snapshot(self.spark, table.target) != expected_int:
                    raise IngestError(
                        'ROLLBACK_VERIFY_FAILED',
                        f'Rollback bảng {table.name} về snapshot {expected_int} thất bại.',
                    )
                rolled_back.append({'table': table.name, 'from_snapshot': actual, 'to_snapshot': expected_int})
        payload = {'code': 'ABANDONED', 'message': reason or 'Operator abandoned failed Bronze batch'}
        updated = self.query(
            'SELECT abandon_bronze_batch(?::uuid, ?::jsonb) AS payload',
            (bid, payload),
        )[0]['payload']
        return {
            'batch_id': bid,
            'status': updated['status'],
            'already_abandoned': False,
            'rolled_back_tables': rolled_back,
        }

    def release(self):
        self.stop_monitor()
        if self.held and not self.lost.is_set():
            try:
                self.query('SELECT pg_advisory_unlock(?) AS released', (LOCK_ID,))
            except Exception:
                pass
        self.close()
