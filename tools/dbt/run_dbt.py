#!/usr/bin/env python3
"""DE CLI v5: step-by-step WAP for Silver (per-table) & Gold (per-tier) with external UUID."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from state_store import StateStore, StateError, shared_directory, compact_checks, wap_branch

ROOT = Path(__file__).resolve().parents[2]
POLICY_PATH = Path(__file__).resolve().parent / 'quality_policy.json'
COMPOSE = [
    'docker',
    'compose',
    '--project-directory',
    str(ROOT),
    '--profile',
    'tools',
    '-f',
    str(ROOT / 'docker-compose.yml'),
]
LOCK_KEY = 74042809112027
DBT_SOURCE_CONTAINER = os.environ.get('LAKEHOUSE_DBT_SOURCE_CONTAINER', '').strip()

TABLES = (
    'product_category_name_translation',
    'customers',
    'sellers',
    'products',
    'orders',
    'order_items',
    'order_payments',
    'order_reviews',
)
SILVER_TARGETS = {name: 'iceberg.silver.' + name for name in TABLES}
SILVER_RULE = 'olist-silver-v5'
BRONZE_CONTRACT = 'olist-v6-upsert-only'
QUARANTINE_TARGET = 'iceberg.silver_quarantine.rejected_records'

SILVER_PARENTS = {
    'product_category_name_translation': (),
    'customers': (),
    'sellers': (),
    'products': ('product_category_name_translation',),
    'orders': ('customers',),
    'order_items': ('orders', 'products', 'sellers'),
    'order_payments': ('orders',),
    'order_reviews': ('orders',),
}

SILVER_COLUMNS = {
    'product_category_name_translation': [
        'product_category_name',
        'product_category_name_english',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'customers': [
        'customer_id',
        'customer_unique_id',
        'customer_zip_code_prefix',
        'customer_city',
        'customer_state',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'sellers': [
        'seller_id',
        'seller_zip_code_prefix',
        'seller_city',
        'seller_state',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'products': [
        'product_id',
        'product_category_name',
        'product_name_lenght',
        'product_description_lenght',
        'product_photos_qty',
        'product_weight_g',
        'product_length_cm',
        'product_height_cm',
        'product_width_cm',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'orders': [
        'order_id',
        'customer_id',
        'order_status',
        'order_purchase_timestamp',
        'order_approved_at',
        'order_delivered_carrier_date',
        'order_delivered_customer_date',
        'order_estimated_delivery_date',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'order_items': [
        'order_id',
        'order_item_id',
        'product_id',
        'seller_id',
        'shipping_limit_date',
        'price',
        'freight_value',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'order_payments': [
        'order_id',
        'payment_sequential',
        'payment_type',
        'payment_installments',
        'payment_value',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
    'order_reviews': [
        'review_id',
        'order_id',
        'review_score',
        'review_comment_title',
        'review_comment_message',
        'review_creation_date',
        'review_answer_timestamp',
        '_batch_id',
        '_source_scn',
        '_ingested_at',
    ],
}
INT_COLUMNS = [
    'product_name_lenght',
    'product_description_lenght',
    'product_photos_qty',
    'product_weight_g',
    'product_length_cm',
    'product_height_cm',
    'product_width_cm',
    'order_item_id',
    'payment_sequential',
    'payment_installments',
    'review_score',
]

GOLD_RULE = 'olist-gold-v3'
DIMS = (
    'dim_category',
    'dim_customer',
    'dim_date',
    'dim_order_status',
    'dim_payment_type',
    'dim_product',
    'dim_seller',
)
FACTS = (
    'fct_order_items',
    'fct_order_payments',
    'fct_order_reviews',
    'fct_orders',
)
MARTS = (
    'mart_orders_monthly',
    'mart_orders_by_state',
    'mart_order_status',
    'mart_product_sales',
    'mart_category_share_monthly',
    'mart_seller_sales',
    'mart_customer_value',
    'mart_delivery_performance',
    'mart_delivery_stages',
    'mart_delivery_review',
    'mart_payment_summary',
)
GOLD_TIERS = ('dims', 'facts', 'marts')
GOLD_TIER_MODELS = {'dims': DIMS, 'facts': FACTS, 'marts': MARTS}
GOLD_TIER_PARENTS = {'dims': (), 'facts': ('dims',), 'marts': ('dims', 'facts')}
GOLD_MODELS = DIMS + FACTS + MARTS
GOLD_TARGETS = {name: 'iceberg.gold.' + name for name in GOLD_MODELS}


class RunnerError(RuntimeError):
    def __init__(self, message, kind='INFRA', code=None, checks=None):
        super().__init__(message)
        self.kind = kind
        self.code = code or type(self).__name__
        self.checks = checks


class BlockedError(RunnerError):
    def __init__(self, message, blocking_run=None):
        super().__init__(message, kind='BLOCKED', code='BLOCKED')
        self.blocking_run = blocking_run


class WorkerError(RunnerError):
    def __init__(self, message, kind='AUDIT', uncertain=False, checks=None):
        super().__init__(
            message,
            kind='UNCERTAIN_WRITER' if uncertain else kind,
            code='WorkerError',
            checks=checks,
        )
        self.uncertain = uncertain


def load_policy(path=POLICY_PATH):
    try:
        data = json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise RunnerError('Không đọc được quality_policy.json: ' + str(exc), kind='INFRA') from exc
    tiers = data.get('tiers', {})
    covered = set()
    root_floor = data.get('min_reject_floor')
    for tier_name in ('dim', 'fact'):
        spec = tiers.get(tier_name)
        if not isinstance(spec, dict) or not isinstance(spec.get('max_reject_bps'), int):
            raise RunnerError('quality_policy.json thiếu cấu hình hạng ' + tier_name, kind='INFRA')
        t_floor = spec.get('min_reject_floor', root_floor)
        if not isinstance(t_floor, int) or t_floor < 0:
            raise RunnerError('quality_policy.json thiếu min_reject_floor hợp lệ cho hạng ' + tier_name, kind='INFRA')
        covered.update(spec.get('tables', []))
    if covered != set(TABLES):
        raise RunnerError('quality_policy.json không phủ đủ 8 bảng Silver.', kind='INFRA')
    cap_min_input = data.get('cap_min_input', 100)
    if not isinstance(cap_min_input, int) or cap_min_input < 0:
        raise RunnerError('quality_policy.json thiếu cap_min_input hợp lệ.', kind='INFRA')
    if not isinstance(data.get('max_ratio_cap_bps'), int) or not 0 < data['max_ratio_cap_bps'] <= 10000:
        raise RunnerError('quality_policy.json thiếu max_ratio_cap_bps hợp lệ.', kind='INFRA')
    replay = data.get('replay')
    if replay is not None:
        if not isinstance(replay, dict) or not isinstance(replay.get('enabled'), bool):
            raise RunnerError('quality_policy.json: replay.enabled phải là boolean.', kind='INFRA')
        for rkey in ('max_retries', 'ttl_hours'):
            if not isinstance(replay.get(rkey), int) or replay[rkey] < 1:
                raise RunnerError('quality_policy.json thiếu replay.' + rkey + ' hợp lệ (>= 1).', kind='INFRA')
    bounds = data.get('date_bounds', {})
    # min_date = null: không có cận dưới (nhóm trưởng chốt 10/12/2026: ngày cũ không có căn cứ để coi là sai).
    if bounds.get('min_date') is not None and not re.fullmatch(r'\d{4}-\d{2}-\d{2}', str(bounds['min_date'])):
        raise RunnerError('quality_policy.json: date_bounds.min_date phải là YYYY-MM-DD hoặc null.', kind='INFRA')
    for key in ('max_future_days', 'max_estimated_future_days'):
        if not isinstance(bounds.get(key), int) or bounds[key] < 0:
            raise RunnerError('quality_policy.json thiếu date_bounds.' + key + ' hợp lệ.', kind='INFRA')
    return data


def table_min_threshold(policy, table):
    tiers = (policy or {}).get('tiers') or {}
    root_floor = (policy or {}).get('min_reject_floor', 0)
    for spec in tiers.values():
        if table in (spec.get('tables') or ()):
            return int(spec.get('min_reject_floor', root_floor) or 0)
    return int(root_floor or 0)


def dbt_project_mount():
    if DBT_SOURCE_CONTAINER:
        return ['--volumes-from', DBT_SOURCE_CONTAINER + ':ro']
    return [
        '--mount',
        'type=bind,src=' + str(ROOT / 'tools/dbt') + ',dst=/usr/app,readonly',
    ]


def canonical_uuid(value, label='run-id'):
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError) as exc:
        raise RunnerError(label + ' phải là UUID hợp lệ.', kind='INFRA') from exc


def positive_number(value, limit, label):
    text = str(value)
    if not re.fullmatch(r'[1-9][0-9]*', text) or int(text) > limit:
        raise RunnerError(label + ' không hợp lệ.', kind='INFRA')
    return text


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def resolved_config():
    result = subprocess.run(
        COMPOSE + ['config', '--format', 'json'],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RunnerError(
            'Compose config chưa hợp lệ; kiểm tra .env và docker compose config --quiet.',
            kind='INFRA',
        )
    return json.loads(result.stdout)


class Postgres:
    """Persistent psql session: holds the advisory lock throughout a step."""

    def __init__(self, config):
        source = config['services']['spark-thrift-1']['environment']
        user = source.get('INGEST_CONTROL_USER', '')
        password = source.get('INGEST_CONTROL_PASSWORD', '')
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,50}', user) or not password:
            raise RunnerError(
                'Thiếu tài khoản control; chuẩn bị Bronze bootstrap và .env trước.',
                kind='INFRA',
            )
        self.secrets = [
            str(v)
            for svc in config['services'].values()
            for k, v in svc.get('environment', {}).items()
            if any(word in k.upper() for word in ('PASSWORD', 'SECRET', 'TOKEN')) and v
        ]
        child = os.environ.copy()
        child.update(PGPASSWORD=password, PGCONNECT_TIMEOUT='10')
        self.errors = tempfile.TemporaryFile(mode='w+', encoding='utf-8')
        self._io_lock = threading.RLock()
        self._pending = b''
        self.proc = subprocess.Popen(
            COMPOSE
            + [
                'exec',
                '-T',
                '-e',
                'PGPASSWORD',
                '-e',
                'PGCONNECT_TIMEOUT',
                'postgres',
                'psql',
                '-X',
                '-qAt',
                '-P',
                'pager=off',
                '-v',
                'ON_ERROR_STOP=1',
                '-h',
                '127.0.0.1',
                '-U',
                user,
                '-d',
                'lakehouse_control',
            ],
            cwd=ROOT,
            env=child,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.errors,
            text=True,
            bufsize=1,
        )

    def __enter__(self):
        try:
            self.execute(
                "SET application_name = 'de-json-launcher'; SET statement_timeout = '30s';"
            )
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def __exit__(self, *_):
        try:
            if self.proc.poll() is None:
                try:
                    self.proc.stdin.write('\\q\n')
                    self.proc.stdin.flush()
                except (BrokenPipeError, OSError):
                    pass
                self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()
            self.errors.close()

    def _error(self):
        self.errors.seek(0)
        message = self.errors.read()
        for secret in self.secrets:
            message = message.replace(secret, '[redacted]')
        lines = [
            line for line in message.splitlines() if 'ERROR:' in line or 'FATAL:' in line
        ]
        return RunnerError(
            'PostgreSQL control thất bại. '
            + (
                '; '.join(lines)[-800:]
                or 'Kiểm tra postgres đang chạy và Bronze bootstrap đã được thực hiện.'
            ),
            kind='INFRA',
        )

    def execute(self, sql):
        with self._io_lock:
            return self._execute(sql)

    def _execute(self, sql):
        marker = 'silver_end_' + uuid.uuid4().hex
        try:
            self.proc.stdin.write(
                sql.rstrip().rstrip(';') + ';\n\\echo ' + marker + '\n'
            )
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            raise self._error() from exc
        output = []
        if os.name == 'nt':
            while True:
                line = self.proc.stdout.readline()
                if not line:
                    self.proc.wait(timeout=5)
                    raise self._error()
                stripped = line.strip()
                if stripped == marker:
                    return output
                if stripped:
                    output.append(stripped)
        deadline = time.monotonic() + 45
        while True:
            while b'\n' in self._pending:
                raw, self._pending = self._pending.split(b'\n', 1)
                line = raw.decode('utf-8').strip()
                if line == marker:
                    return output
                if line:
                    output.append(line)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select(
                [self.proc.stdout], [], [], max(0, remaining)
            )[0]:
                self.proc.kill()
                raise RunnerError('PostgreSQL session timeout; khóa chưa được xác minh.', kind='INFRA')
            chunk = os.read(self.proc.stdout.fileno(), 65536)
            if not chunk:
                self.proc.wait(timeout=5)
                raise self._error()
            self._pending += chunk

    def query(self, sql):
        lines = self.execute(
            "SELECT coalesce(json_agg(q), '[]'::json)::text FROM ("
            + sql.rstrip(';')
            + ') q'
        )
        try:
            rows = json.loads('\n'.join(lines))
        except json.JSONDecodeError as exc:
            raise RunnerError('Phản hồi control không đúng giao thức JSON.', kind='INFRA') from exc
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise RunnerError('Phản hồi control phải là danh sách các bản ghi JSON.', kind='INFRA')
        return rows

    def lock(self):
        if not self.query(
            'SELECT pg_try_advisory_lock(' + str(LOCK_KEY) + ') AS locked'
        )[0]['locked']:
            raise BlockedError(
                'Một launcher Silver/Gold khác đang giữ khóa; đợi launcher đó hoàn thành.'
            )

    def guard(self):
        rows = self.query(
            'SELECT EXISTS (SELECT FROM pg_locks'
            ' WHERE pid=pg_backend_pid()'
            " AND locktype='advisory'"
            ' AND granted'
            ' AND classid::bigint=(74042809112027::bigint >> 32)'
            ' AND objid::bigint=(74042809112027::bigint & 4294967295::bigint)'
            ' AND objsubid=1) AS held'
        )
        if not rows[0]['held']:
            raise RunnerError('Mất khóa chung; dừng writer và kiểm tra trước retry.', kind='UNCERTAIN_WRITER')


def worker_name(layer, run_id):
    return 'lakehouse-' + layer + '-' + run_id


def require_stopped(name):
    proc = subprocess.run(
        ['docker', 'ps', '-a', '--filter', 'name=^/' + name + '$', '--format', '{{.State}}'],
        capture_output=True,
        text=True,
    )
    if proc.returncode or 'running' in proc.stdout.splitlines():
        raise RunnerError('Chưa xác minh container writer đã dừng: ' + name, kind='UNCERTAIN_WRITER')


def run_worker(config, request, db):
    service = config['services']['dbt']
    network_keys = list(service.get('networks', {}))
    if len(network_keys) != 1:
        raise RunnerError('dbt client cần một network dùng chung với Spark.', kind='INFRA')
    name = worker_name(request['layer'], request['run_id'])
    env = service.get('environment', {})
    command = [
        'docker',
        'run',
        '--rm',
        '-i',
        '--name',
        name,
        '--read-only',
        '--network',
        config['networks'][network_keys[0]]['name'],
        '--tmpfs',
        '/tmp:rw,nosuid,nodev,size=268435456',
        '--workdir',
        '/tmp',
        '--memory',
        '1g',
        '--cpus',
        '2',
    ] + dbt_project_mount()
    for key, value in {
        'HOME': '/tmp',
        'PYTHONDONTWRITEBYTECODE': '1',
        'DBT_SEND_ANONYMOUS_USAGE_STATS': 'false',
        'DO_NOT_TRACK': '1',
        'DBT_LOG_FORMAT': 'json',
        'DBT_USE_COLORS': 'false',
        'DBT_LOG_PATH': '/tmp/dbt-logs',
        'DBT_TARGET_PATH': '/tmp/dbt-target',
        'SPARK_THRIFT_HOST': env.get('SPARK_THRIFT_HOST', 'spark-thrift-1'),
        'SPARK_THRIFT_PORT': str(env.get('SPARK_THRIFT_PORT', '10000')),
    }.items():
        command += ['--env', key + '=' + value]
    command += ['--entrypoint', 'python', service['image'], '-B', '/usr/app/de_worker.py']
    secrets = [
        str(v)
        for svc in config['services'].values()
        for k, v in svc.get('environment', {}).items()
        if v and any(x in k.upper() for x in ['PASSWORD', 'SECRET', 'TOKEN'])
    ]

    def redact(text):
        for secret in secrets:
            text = text.replace(secret, '[redacted]')
        return text

    shared_directory(ROOT / 'tools/dbt/logs')
    logdir = shared_directory(ROOT / 'tools/dbt/logs' / request['layer'])
    db.guard()
    proc = subprocess.Popen(
        command,
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    done = threading.Event()
    lost = []

    def monitor():
        while not done.wait(5):
            try:
                db.guard()
            except Exception:
                lost.append(True)
                subprocess.run(['docker', 'rm', '-f', name], capture_output=True, text=True)
                return

    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    result = None
    failure = None
    try:
        with (logdir / (request['run_id'] + '.log')).open('a', encoding='utf-8') as log:
            if hasattr(os, 'geteuid') and os.fstat(log.fileno()).st_uid == os.geteuid():
                os.fchmod(log.fileno(), 0o664)
            proc.stdin.write(json.dumps(request))
            proc.stdin.close()
            for line in proc.stdout:
                if line.startswith('DE_RESULT '):
                    result = json.loads(line[len('DE_RESULT ') :])
                elif line.startswith('DE_FAILURE '):
                    failure = json.loads(line[len('DE_FAILURE ') :])
                else:
                    line = redact(line)
                    log.write(line)
                    log.flush()
                    print(line.rstrip(), file=sys.stderr, flush=True)
        code = proc.wait()
        if lost:
            raise WorkerError(
                'Mất khóa chung; xác minh Spark writer đã dừng trước retry.',
                kind='UNCERTAIN_WRITER',
                uncertain=True,
            )
        db.guard()
        if code or result is None:
            f = failure or {}
            raise WorkerError(
                redact(
                    f.get(
                        'message',
                        'Worker không trả kết quả; kiểm tra Spark trước retry.',
                    )
                ),
                kind=f.get('kind', 'AUDIT'),
                uncertain=not failure or f.get('uncertain', True),
                checks=f.get('checks'),
            )
        return result
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise WorkerError(
            'Lỗi giao tiếp dbt client; kiểm tra writer trước retry.',
            kind='UNCERTAIN_WRITER',
            uncertain=True,
        ) from exc
    finally:
        done.set()
        thread.join(timeout=40)
        if proc.poll() is None:
            subprocess.run(['docker', 'rm', '-f', name], capture_output=True, text=True)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        proc.stdout.close()


BATCH_SELECT = """SELECT batch_id::text,source_instance_id,source_pdb,source_schema,source_profile,
 mode,baseline_batch_id::text,scn_from::text,source_scn::text,schema_hash,contract_version,
 input_batch_id::text,status FROM public.ingestion_batches"""


def baseline_id(batch):
    return batch['batch_id'] if batch['mode'] == 'FULL' else batch['baseline_batch_id']


def validate_output(name, row):
    if row.get('target_table') != 'iceberg.bronze_olist.' + name:
        raise RunnerError('Đích Bronze không hợp lệ: ' + name, kind='AUDIT')
    for key in ('source_count', 'captured_count', 'target_count'):
        if type(row.get(key)) is not int or row[key] < 0:
            raise RunnerError('Số đếm Bronze không hợp lệ.', kind='AUDIT')
    if row['source_count'] != row['captured_count']:
        raise RunnerError('Nguồn và phần thu được không khớp.', kind='AUDIT')
    if row['result_kind'] != ('DATA' if row['target_count'] else 'EMPTY'):
        raise RunnerError('DATA/EMPTY không khớp trạng thái đích.', kind='AUDIT')
    value = row['snapshot_id']
    if value is None:
        if row['target_count']:
            raise RunnerError('Trạng thái có dữ liệu phải có snapshot.', kind='AUDIT')
    elif not isinstance(value, str):
        raise RunnerError('Snapshot ID phải là chuỗi.', kind='AUDIT')
    else:
        positive_number(value, 2**63 - 1, 'Snapshot')
    return row


def load_batch(db, batch_id):
    batch_id = canonical_uuid(batch_id, 'batch-id')
    rows = db.query(BATCH_SELECT + ' WHERE batch_id=' + literal(batch_id) + '::uuid')
    if len(rows) != 1:
        raise RunnerError('Không tìm thấy Bronze batch: ' + batch_id, kind='BLOCKED')
    batch = rows[0]
    if (
        batch['source_profile'] != 'olist'
        or batch['status'] != 'SUCCEEDED'
        or batch['contract_version'] != BRONZE_CONTRACT
    ):
        raise RunnerError(
            'Cần Bronze Olist v6 SUCCEEDED; reset và tạo baseline mới có chủ đích.',
            kind='BLOCKED',
        )
    if (
        batch['mode'] not in ('FULL', 'INCREMENTAL')
        or batch['source_schema'] != 'OLIST'
        or not batch['schema_hash']
    ):
        raise RunnerError('Bronze thiếu nhận diện/schema đã cố định.', kind='AUDIT')
    positive_number(batch['source_scn'], 10**20 - 1, 'SCN')
    rows = db.query(
        """SELECT a.table_name,a.target_table,a.result_kind,a.snapshot_id::text,
      a.source_count,t.captured_count,a.target_count FROM public.accepted_ingestion_outputs a
      JOIN public.ingestion_run_tables t ON (t.batch_id,t.run_id,t.table_name)=(a.batch_id,a.run_id,a.table_name)
      WHERE a.batch_id="""
        + literal(batch_id)
        + '::uuid'
    )
    if len(rows) != 8 or {row['table_name'] for row in rows} != set(TABLES):
        raise RunnerError('Bronze chưa công bố đủ tám đầu ra.', kind='AUDIT')
    batch['outputs'] = {
        row['table_name']: validate_output(row['table_name'], row) for row in rows
    }
    return batch


def latest_succeeded_bronze(db, mode=None):
    where = (
        " WHERE source_profile='olist' AND status='SUCCEEDED' AND contract_version="
        + literal(BRONZE_CONTRACT)
    )
    if mode:
        where += ' AND mode=' + literal(mode)
    rows = db.query(BATCH_SELECT + where + ' ORDER BY source_scn DESC, batch_id DESC LIMIT 1')
    if not rows:
        raise RunnerError('Chưa có Bronze v6 SUCCEEDED nào.', kind='BLOCKED')
    return load_batch(db, rows[0]['batch_id'])


def chain_to(db, state):
    """Build contiguous cumulative Bronze batch chain from Silver checkpoint SCN S0 to latest SUCCEEDED."""
    mark = state['silver']['checkpoint']
    if not mark:
        raise BlockedError('Chưa có checkpoint Silver; chạy silver begin --mode full trước.')
    if mark['inputs'].get('rule_version') != SILVER_RULE:
        raise BlockedError('Rule Silver đã đổi; cần silver begin --mode full --replace-checkpoint.')
    old = mark['inputs']['batch']
    rows = db.query(
        BATCH_SELECT
        + " WHERE source_profile='olist' AND status='SUCCEEDED' AND source_scn>"
        + old['source_scn']
        + ' ORDER BY source_scn ASC, batch_id ASC'
    )
    if not rows:
        return None
    prev = old
    chain = []
    for row in rows:
        if row['contract_version'] != BRONZE_CONTRACT:
            raise BlockedError('Chuỗi Bronze có contract khác v6; cần Full Silver.')
        if row['mode'] != 'INCREMENTAL' or baseline_id(row) != baseline_id(old):
            raise BlockedError('Bronze có baseline FULL mới; cần silver begin --mode full --replace-checkpoint.')
        if row['scn_from'] != prev['source_scn'] or row['input_batch_id'] != prev['batch_id']:
            raise BlockedError(
                f"Chuỗi Bronze đứt quãng tại batch {row['batch_id']} "
                f"(kỳ vọng scn_from={prev['source_scn']}, input={prev['batch_id']})."
            )
        for key in ('source_instance_id', 'source_pdb', 'source_schema', 'schema_hash'):
            if row[key] != old[key]:
                raise BlockedError('Nhận diện/schema nguồn đổi; cần Full Silver.')
        chain.append(row['batch_id'])
        prev = row
    latest = load_batch(db, rows[-1]['batch_id'])
    return {
        'batch': latest,
        'chain': chain,
        'scn_floor': old['source_scn'],
    }


def gold_inputs(state, silver_run=None):
    mark = state['silver']['checkpoint']
    if not mark or state['silver']['active_run']:
        raise BlockedError('Cần Silver đã commit và không có run Silver đang mở.')
    if silver_run and mark['run_id'] != silver_run:
        raise BlockedError('Gold chỉ chạy từ checkpoint Silver hiện hành; không tự rewind.')
    if mark['inputs'].get('rule_version') != SILVER_RULE:
        raise BlockedError('Cần Silver v5; chạy Full Silver lại trước.')
    counts = mark['checks']['row_counts']
    return {
        'silver_run_id': mark['run_id'],
        'source_scn': mark['inputs']['batch']['source_scn'],
        'rule_version': GOLD_RULE,
        'silver_inputs': {
            name: {
                'target_table': SILVER_TARGETS[name],
                'snapshot_id': mark['snapshots'][name],
                'target_count': counts[name],
            }
            for name in TABLES
        },
    }


def worker_spec(layer):
    if layer == 'silver':
        return {
            'layer': 'silver',
            'targets': SILVER_TARGETS,
            'input_tables': list(TABLES),
            'columns': SILVER_COLUMNS,
            'int_columns': INT_COLUMNS,
        }
    return {
        'layer': 'gold',
        'targets': GOLD_TARGETS,
        'input_tables': list(TABLES),
        'tier_models': {k: list(v) for k, v in GOLD_TIER_MODELS.items()},
    }


def inspect(config, db, layer):
    request = {**worker_spec(layer), 'run_id': str(uuid.uuid4()), 'action': 'inspect'}
    return run_worker(config, request, db)['snapshots']


def row_changes(before_counts, after_counts, details=None, incremental=True):
    """Số dòng trước/sau/thay đổi theo bảng, để Airflow in vào log.

    Silver incremental chỉ MERGE (không xóa) nên: thêm mới = sau - trước, cập nhật = chấp nhận - thêm mới.
    Gold/Full dựng lại toàn bảng: chỉ có chênh lệch ròng.
    """
    details = details or {}
    out = []
    for table, after in after_counts.items():
        before = before_counts.get(table)
        d = details.get(table) or {}
        row = {
            'table': table,
            'before': before,
            'after': after,
            'net': (after - before) if after is not None and before is not None else None,
        }
        for key in ('input_count', 'accepted_count', 'rejected_count', 'threshold_rows'):
            if key in d:
                row[key.removesuffix('_count')] = d[key]
        accepted = d.get('accepted_count')
        if incremental and accepted is not None and row['net'] is not None and row['net'] >= 0:
            row['inserted'] = row['net']
            row['updated'] = max(int(accepted) - row['net'], 0)
        out.append(row)
    return out


def silver_snapshot_ids(gold_inputs_doc):
    """Map bảng Silver -> snapshot_id mà Gold đã/đang đọc."""
    return {n: str(v.get('snapshot_id')) for n, v in (gold_inputs_doc.get('silver_inputs') or {}).items()}


def gold_up_to_date(gold_mark, inputs):
    """Gold không cần chạy lại khi checkpoint Gold đã đọc đúng các snapshot Silver hiện hành."""
    if not gold_mark:
        return False
    old = gold_mark.get('inputs') or {}
    if old.get('rule_version') != inputs.get('rule_version'):
        return False
    if old.get('silver_run_id') == inputs['silver_run_id']:
        return True
    old_snaps = silver_snapshot_ids(old)
    return bool(old_snaps) and old_snaps == silver_snapshot_ids(inputs)


def gold_stale(state):
    mark = state['gold']['checkpoint']
    silver = state['silver']['checkpoint']
    if not mark:
        return False
    if not silver:
        return True
    if mark['inputs'].get('silver_run_id') == silver['run_id']:
        return False
    current = {n: str(sid) for n, sid in silver['snapshots'].items()}
    return silver_snapshot_ids(mark['inputs']) != current


def silver_dbt_vars(record):
    values = record['inputs']
    batch = values['batch']
    return {
        'batch_id': batch['batch_id'],
        'source_scn': batch['source_scn'],
        'scn_floor': values['scn_floor'],
        'chain': values['chain'],
        'as_of': values['as_of'],
        'policy': values['policy'],
        'bronze_contract_version': BRONZE_CONTRACT,
        'silver_rule_version': SILVER_RULE,
        'silver_mode': record['mode'],
        'bronze_inputs': batch['outputs'],
        'silver_run_id': record['run_id'],
        'silver_started_at': record['started_at'],
        'quarantine_snapshot_id': values.get('quarantine_snapshot_id'),
        'wap_branch': record['wap']['branch'],
        'previous_silver_snapshots': {n: record['previous_snapshots'][n] for n in TABLES},
    }


def gold_dbt_vars(record):
    values = record['inputs']
    return {
        'gold_run_id': record['run_id'],
        'silver_run_id': values['silver_run_id'],
        'source_scn': values['source_scn'],
        'gold_rule_version': GOLD_RULE,
        'gold_silver_inputs': values['silver_inputs'],
        'wap_branch': record['wap']['branch'],
    }


def _response(run_id, layer, step, status, table=None, error=None, **extra):
    return {
        'run_id': run_id,
        'layer': layer,
        'step': step,
        'table': table,
        'status': status,
        'error': error,
        **extra,
    }


def _check_not_blocked_by_other(state, layer, rid):
    for other_layer in ('silver', 'gold'):
        active = state[other_layer]['active_run']
        if active is not None and not (other_layer == layer and active['run_id'] == rid):
            raise BlockedError(
                f"Pipeline bị chặn bởi run {other_layer} chưa xử lý: {active['run_id']} "
                f"(status={active['status']}, phase={active.get('phase')}). "
                f"Dùng DAG olist_recovery (action={other_layer}_abandon) hoặc `{other_layer} abandon --run-id {active['run_id']} --confirm-writer-stopped`.",
                blocking_run={'layer': other_layer, **active},
            )


def silver_begin(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    mode = 'INCREMENTAL' if args.mode == 'incremental' else 'FULL'
    if args.reinitialize_state:
        if mode != 'FULL' or not args.replace_checkpoint or not args.confirm_writer_stopped:
            raise RunnerError(
                'Khởi tạo lại state cần --mode full --replace-checkpoint --confirm-writer-stopped.',
                kind='BLOCKED',
            )
        store.reinitialize(confirm_stopped=True)
    state = store.load()
    existing = store.find_run('silver', rid)
    if existing is not None:
        if existing['status'] == 'SUCCEEDED':
            return _response(rid, 'silver', 'begin', 'ALREADY_DONE', mode=existing['mode'])
        if existing['status'] == 'ABANDONED':
            raise BlockedError(f'Run Silver {rid} đã bị ABANDONED; tạo DAG run mới để chạy tiếp.')
        active = state['silver']['active_run']
        if active and active['run_id'] == rid:
            return _response(
                rid,
                'silver',
                'begin',
                'NO_CHANGES' if existing.get('no_changes') else 'OK',
                mode=existing['mode'],
                resumed=True,
                inputs={
                    'scn_floor': existing['inputs'].get('scn_floor'),
                    'chain': existing['inputs'].get('chain'),
                    'as_of': existing['inputs'].get('as_of'),
                    'batch_id': (existing['inputs'].get('batch') or {}).get('batch_id'),
                },
                tables=existing['wap']['tables'],
            )
    _check_not_blocked_by_other(state, 'silver', rid)
    mark = state['silver']['checkpoint']
    if mode == 'FULL' and mark and not args.replace_checkpoint:
        raise BlockedError('Đã có checkpoint Silver; chạy Full lại cần --replace-checkpoint.')

    policy = load_policy()
    as_of = datetime.now(timezone.utc).isoformat()
    if mode == 'INCREMENTAL':
        chained = chain_to(db, state)
        if chained is None:
            record = store.start(
                'silver',
                inputs={
                    'batch': mark['inputs']['batch'],
                    'chain': [],
                    'scn_floor': mark['inputs']['batch']['source_scn'],
                    'as_of': as_of,
                    'policy': policy,
                    'rule_version': SILVER_RULE,
                },
                previous_snapshots=mark['snapshots'],
                mode='INCREMENTAL',
                run_id=rid,
                units=TABLES,
                no_changes=True,
            )
            return _response(
                rid,
                'silver',
                'begin',
                'NO_CHANGES',
                mode='INCREMENTAL',
                tables=record['wap']['tables'],
            )
        batch = chained['batch']
        chain = chained['chain']
        scn_floor = chained['scn_floor']
    else:
        if args.batch_id:
            batch = load_batch(db, args.batch_id)
        else:
            try:
                batch = load_batch(db, rid)
            except RunnerError:
                batch = latest_succeeded_bronze(db, mode='FULL')
        chain = [batch['batch_id']]
        scn_floor = '0'

    previous = inspect(config, db, 'silver')
    if mark and mode == 'INCREMENTAL' and previous != mark['snapshots']:
        raise RunnerError('Silver main heads khác checkpoint; kiểm tra writer.', kind='AUDIT')

    inputs = {
        'batch': batch,
        'chain': chain,
        'scn_floor': scn_floor,
        'as_of': as_of,
        'policy': policy,
        'rule_version': SILVER_RULE,
    }
    prep_vars = {
        'batch_id': batch['batch_id'],
        'source_scn': batch['source_scn'],
        'scn_floor': scn_floor,
        'chain': chain,
        'as_of': as_of,
        'policy': policy,
        'bronze_contract_version': BRONZE_CONTRACT,
        'silver_rule_version': SILVER_RULE,
        'silver_mode': mode,
        'bronze_inputs': batch['outputs'],
        'wap_branch': wap_branch('silver', rid),
    }
    prep = run_worker(
        config,
        {
            **worker_spec('silver'),
            'run_id': rid,
            'action': 'prepare',
            'branch': wap_branch('silver', rid),
            'dbt_vars': prep_vars,
            'previous_snapshots': previous,
        },
        db,
    )
    inputs['quarantine_snapshot_id'] = prep.get('quarantine_snapshot_id')
    delta_counts = prep.get('delta_counts', {})
    unit_no_changes = {
        t: (mode == 'INCREMENTAL' and int(delta_counts.get(t, 0)) == 0)
        for t in TABLES
    }
    if mode == 'INCREMENTAL' and all(unit_no_changes.values()):
        # Bronze có batch mới nhưng không bảng nào có dòng _source_scn > scn_floor: cả run NO_CHANGES.
        # Commit chỉ dời mốc đầu vào của checkpoint (batch/chain), giữ run_id và snapshot nên Gold cũng bỏ qua.
        record = store.start(
            'silver',
            inputs=inputs,
            previous_snapshots=previous,
            mode='INCREMENTAL',
            run_id=rid,
            units=TABLES,
            no_changes=True,
        )
        return _response(
            rid,
            'silver',
            'begin',
            'NO_CHANGES',
            mode='INCREMENTAL',
            batch_id=batch['batch_id'],
            source_scn=batch['source_scn'],
            scn_floor=scn_floor,
            delta_counts={t: int(delta_counts.get(t, 0)) for t in TABLES},
            tables=record['wap']['tables'],
        )
    record = store.start(
        'silver',
        inputs=inputs,
        previous_snapshots=previous,
        mode=mode,
        run_id=rid,
        units=TABLES,
        no_changes=False,
        unit_no_changes=unit_no_changes,
    )
    return _response(
        rid,
        'silver',
        'begin',
        'OK',
        mode=mode,
        batch_id=batch['batch_id'],
        source_scn=batch['source_scn'],
        scn_floor=scn_floor,
        chain=chain,
        as_of=as_of,
        delta_counts=delta_counts,
        tables=record['wap']['tables'],
    )


def silver_write(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    table = args.table
    existing = store.find_run('silver', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Silver run {rid}; chạy silver begin trước.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'silver', 'write', 'ALREADY_DONE', table=table)
    if existing.get('no_changes'):
        store.mark_written(
            'silver',
            rid,
            table,
            candidate_snapshot=existing['previous_snapshots'].get(table),
            no_changes=True,
        )
        return _response(rid, 'silver', 'write', 'NO_CHANGES', table=table)
    tstate = existing['wap']['tables'][table]
    for parent in SILVER_PARENTS.get(table, ()):
        pstate = existing['wap']['tables'][parent]
        if not pstate['written'] and not pstate['no_changes']:
            raise BlockedError(f'Phải hoàn thành write bảng cha {parent} trước khi write {table}.')
    if tstate.get('no_changes'):
        store.mark_written(
            'silver',
            rid,
            table,
            candidate_snapshot=existing['previous_snapshots'].get(table),
            no_changes=True,
        )
        return _response(rid, 'silver', 'write', 'NO_CHANGES', table=table)

    try:
        res = run_worker(
            config,
            {
                **worker_spec('silver'),
                'run_id': rid,
                'action': 'write-table',
                'table': table,
                'branch': existing['wap']['branch'],
                'dbt_vars': silver_dbt_vars(existing),
                'previous_snapshots': existing['previous_snapshots'],
            },
            db,
        )
        store.mark_written(
            'silver',
            rid,
            table,
            candidate_snapshot=res['candidate_snapshot'],
            no_changes=False,
        )
        return _response(
            rid,
            'silver',
            'write',
            'OK',
            table=table,
            previous_snapshot=existing['previous_snapshots'].get(table),
            candidate_snapshot=res['candidate_snapshot'],
            write_stats=res.get('write_stats') or {},
            log_file=f'tools/dbt/logs/silver/{rid}.log',
            state_file='tools/dbt/logs/runs/state.json',
        )
    except Exception as exc:
        _record_step_failure(store, 'silver', rid, 'write', table, exc)
        raise


def silver_audit(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    table = args.table
    existing = store.find_run('silver', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Silver run {rid}; chạy silver begin trước.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'silver', 'audit', 'ALREADY_DONE', table=table)
    tstate = existing['wap']['tables'][table]
    if existing.get('no_changes') or tstate.get('no_changes'):
        snap = existing['previous_snapshots'].get(table)
        min_thresh = table_min_threshold(existing.get('policy'), table)
        store.mark_audited(
            'silver',
            rid,
            table,
            checks={
                'row_count': None,
                'input_count': 0,
                'accepted_count': 0,
                'rejected_count': 0,
                'new_rejected_count': 0,
                'previously_accepted_dead_count': 0,
                'threshold_rows': min_thresh,
                'rejected_by_reason': {},
                'warnings': {},
                'tests': [],
                'dbt_invocations': [],
            },
            no_changes=True,
        )
        return _response(
            rid,
            'silver',
            'audit',
            'NO_CHANGES',
            table=table,
            candidate_snapshot=snap,
            checks={'input_count': 0, 'rejected_count': 0, 'new_rejected_count': 0, 'threshold_rows': min_thresh, 'rejected_by_reason': {}},
        )
    if not tstate['written']:
        raise BlockedError(f'Phải hoàn thành silver write --table {table} trước khi audit.')
    try:
        res = run_worker(
            config,
            {
                **worker_spec('silver'),
                'run_id': rid,
                'action': 'audit-table',
                'table': table,
                'branch': existing['wap']['branch'],
                'dbt_vars': silver_dbt_vars(existing),
                'previous_snapshots': existing['previous_snapshots'],
                'candidate_snapshot': tstate['candidate_snapshot'],
            },
            db,
        )
        store.mark_audited('silver', rid, table, checks=res['checks'], no_changes=False)
        return _response(
            rid,
            'silver',
            'audit',
            'OK',
            table=table,
            candidate_snapshot=res['candidate_snapshot'],
            checks=compact_checks(res['checks']),
            tests_passed=sorted(set(res['checks'].get('tests', []))),
        )
    except Exception as exc:
        _record_step_failure(store, 'silver', rid, 'audit', table, exc)
        raise


def silver_publish(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    table = args.table
    existing = store.find_run('silver', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Silver run {rid}.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'silver', 'publish', 'ALREADY_DONE', table=table)
    tstate = existing['wap']['tables'][table]
    if tstate['published']:
        return _response(rid, 'silver', 'publish', 'ALREADY_DONE', table=table)
    if existing.get('no_changes'):
        store.mark_published('silver', rid, table, no_changes=True)
        return _response(rid, 'silver', 'publish', 'NO_CHANGES', table=table)
    if not all(v['audited'] for v in existing['wap']['tables'].values()):
        pending = [k for k, v in existing['wap']['tables'].items() if not v['audited']]
        raise BlockedError('Chỉ publish khi cả 8 bảng đã audit đạt; còn thiếu: ' + ', '.join(pending))
    store.mark_publish_started('silver', rid)
    if tstate.get('no_changes'):
        store.mark_published('silver', rid, table, no_changes=True)
        return _response(rid, 'silver', 'publish', 'NO_CHANGES', table=table)
    mark = store.load()['silver']['checkpoint'] or {}
    before_count = ((mark.get('checks') or {}).get('row_counts') or {}).get(table)
    try:
        res = run_worker(
            config,
            {
                **worker_spec('silver'),
                'run_id': rid,
                'action': 'publish-table',
                'table': table,
                'branch': existing['wap']['branch'],
                'previous_snapshots': existing['previous_snapshots'],
                'candidate_snapshot': tstate['candidate_snapshot'],
            },
            db,
        )
        store.mark_published('silver', rid, table, no_changes=False)
        return _response(
            rid,
            'silver',
            'publish',
            'ALREADY_DONE' if res.get('already_published') else 'OK',
            table=table,
            snapshot_id=res['snapshot_id'],
            previous_snapshot=existing['previous_snapshots'].get(table),
            resolved_quarantine_rows=res.get('resolved_quarantine_rows', 0),
            changes=row_changes(
                {table: before_count},
                {table: (tstate.get('checks') or {}).get('row_count')},
                {table: tstate.get('checks') or {}},
                incremental=existing['mode'] == 'INCREMENTAL',
            ),
        )
    except Exception as exc:
        _record_step_failure(store, 'silver', rid, 'publish', table, exc)
        raise


def silver_commit(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    existing = store.find_run('silver', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Silver run {rid}.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'silver', 'commit', 'ALREADY_DONE')
    if existing.get('no_changes'):
        state = store.load()
        mark = state['silver']['checkpoint']
        new_batch = (existing['inputs'].get('batch') or {}).get('batch_id')
        old_batch = ((mark or {}).get('inputs', {}).get('batch') or {}).get('batch_id')
        advance = mark is not None and new_batch is not None and new_batch != old_batch
        unchanged_counts = ((mark or {}).get('checks') or {}).get('row_counts', {})
        store.finish(
            existing,
            no_changes=True,
            checkpoint_inputs=existing['inputs'] if advance else None,
        )
        return _response(
            rid,
            'silver',
            'commit',
            'NO_CHANGES',
            checkpoint_batch_id=new_batch if advance else old_batch,
            source_scn=(
                existing['inputs']['batch']['source_scn']
                if advance
                else ((mark or {}).get('inputs', {}).get('batch') or {}).get('source_scn')
            ),
            changes=row_changes(unchanged_counts, unchanged_counts),
        )
    tmap = existing['wap']['tables']
    unpub = [t for t in TABLES if not tmap[t]['published']]
    if unpub:
        raise BlockedError('Chưa publish đủ 8 bảng trước khi commit: ' + ', '.join(unpub))
    state = store.load()
    prev_counts = ((state['silver']['checkpoint'] or {}).get('checks') or {}).get('row_counts', {})
    snapshots = {t: tmap[t]['candidate_snapshot'] or existing['previous_snapshots'].get(t) for t in TABLES}
    row_counts = {}
    classification_counts = {}
    all_tests = set()
    all_invocations = []
    warnings = {}
    for t in TABLES:
        chk = tmap[t].get('checks') or {}
        rc = chk.get('row_count')
        if rc is None:
            rc = prev_counts.get(t, 0)
        row_counts[t] = rc
        classification_counts[t] = {
            'input_count': chk.get('input_count', 0),
            'accepted_count': chk.get('accepted_count', 0),
            'rejected_count': chk.get('rejected_count', 0),
            'new_rejected_count': chk.get('new_rejected_count', 0),
            'threshold_rows': chk.get('threshold_rows', 0),
            'rejected_by_reason': chk.get('rejected_by_reason', {}),
        }
        all_tests.update(chk.get('tests', []))
        all_invocations.extend(chk.get('dbt_invocations', []))
        warnings.update(chk.get('warnings', {}))
    proof = {
        'snapshots': snapshots,
        'checks': {
            'input_checks_passed': True,
            'output_checks_passed': True,
            'snapshots_unchanged': True,
            'row_counts': row_counts,
            'classification_counts': classification_counts,
            'warnings': warnings,
            'dbt_invocations': all_invocations,
            'tests': sorted(all_tests),
        },
    }
    store.finish(existing, proof=proof)
    return _response(
        rid,
        'silver',
        'commit',
        'OK',
        source_scn=existing['inputs']['batch']['source_scn'],
        snapshots=snapshots,
        checks=compact_checks(proof['checks']),
        changes=row_changes(
            prev_counts,
            row_counts,
            classification_counts,
            incremental=existing['mode'] == 'INCREMENTAL',
        ),
    )


def gold_begin(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    state = store.load()
    existing = store.find_run('gold', rid)
    if existing is not None:
        if existing['status'] == 'SUCCEEDED':
            return _response(rid, 'gold', 'begin', 'ALREADY_DONE')
        if existing['status'] == 'ABANDONED':
            raise BlockedError(f'Run Gold {rid} đã bị ABANDONED; tạo DAG run mới.')
        active = state['gold']['active_run']
        if active and active['run_id'] == rid:
            return _response(
                rid,
                'gold',
                'begin',
                'NO_CHANGES' if existing.get('no_changes') else 'OK',
                resumed=True,
                tiers=existing['wap']['tiers'],
            )
    _check_not_blocked_by_other(state, 'gold', rid)
    silver_run = canonical_uuid(args.silver_run_id, 'silver-run-id') if args.silver_run_id else None
    inputs = gold_inputs(state, silver_run)
    gold_mark = state['gold']['checkpoint']
    if gold_up_to_date(gold_mark, inputs):
        record = store.start(
            'gold',
            inputs=inputs,
            previous_snapshots=gold_mark['snapshots'],
            mode='FULL',
            run_id=rid,
            units=GOLD_TIERS,
            no_changes=True,
        )
        return _response(rid, 'gold', 'begin', 'NO_CHANGES', tiers=record['wap']['tiers'])

    previous = inspect(config, db, 'gold')
    if gold_mark and previous != gold_mark['snapshots']:
        raise RunnerError('Gold main heads khác checkpoint; kiểm tra writer.', kind='AUDIT')

    boot_vars = {
        'gold_run_id': rid,
        'silver_run_id': inputs['silver_run_id'],
        'source_scn': inputs['source_scn'],
        'gold_rule_version': GOLD_RULE,
        'gold_silver_inputs': inputs['silver_inputs'],
        'wap_branch': wap_branch('gold', rid),
    }
    run_worker(
        config,
        {
            **worker_spec('gold'),
            'run_id': rid,
            'action': 'gold-bootstrap',
            'branch': wap_branch('gold', rid),
            'dbt_vars': boot_vars,
            'previous_snapshots': previous,
        },
        db,
    )
    record = store.start(
        'gold',
        inputs=inputs,
        previous_snapshots=previous,
        mode='FULL',
        run_id=rid,
        units=GOLD_TIERS,
        no_changes=False,
    )
    return _response(
        rid,
        'gold',
        'begin',
        'OK',
        silver_run_id=inputs['silver_run_id'],
        source_scn=inputs['source_scn'],
        silver_snapshots={n: v['snapshot_id'] for n, v in inputs['silver_inputs'].items()},
        branch=record['wap']['branch'],
        tiers=record['wap']['tiers'],
    )


def gold_write(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    tier = args.tier
    existing = store.find_run('gold', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Gold run {rid}; chạy gold begin trước.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'gold', 'write', 'ALREADY_DONE', table=tier)
    if existing.get('no_changes'):
        store.mark_written('gold', rid, tier, no_changes=True)
        return _response(rid, 'gold', 'write', 'NO_CHANGES', table=tier)
    for parent_tier in GOLD_TIER_PARENTS[tier]:
        if not existing['wap']['tiers'][parent_tier]['written']:
            raise BlockedError(f'Phải hoàn thành gold write --tier {parent_tier} trước {tier}.')
    try:
        res = run_worker(
            config,
            {
                **worker_spec('gold'),
                'run_id': rid,
                'action': 'gold-write-tier',
                'tier': tier,
                'branch': existing['wap']['branch'],
                'dbt_vars': gold_dbt_vars(existing),
                'previous_snapshots': existing['previous_snapshots'],
            },
            db,
        )
        store.mark_written(
            'gold',
            rid,
            tier,
            candidate_snapshots=res['candidate_snapshots'],
            no_changes=False,
        )
        return _response(
            rid,
            'gold',
            'write',
            'OK',
            table=tier,
            previous_snapshots={m: existing['previous_snapshots'].get(m) for m in res['candidate_snapshots']},
            candidate_snapshots=res['candidate_snapshots'],
            row_counts=res.get('row_counts') or {},
            log_file=f'tools/dbt/logs/gold/{rid}.log',
            state_file='tools/dbt/logs/runs/state.json',
        )
    except Exception as exc:
        _record_step_failure(store, 'gold', rid, 'write', tier, exc)
        raise


def gold_audit(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    tier = args.tier
    existing = store.find_run('gold', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Gold run {rid}.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'gold', 'audit', 'ALREADY_DONE', table=tier)
    if existing.get('no_changes'):
        store.mark_audited('gold', rid, tier, checks={}, no_changes=True)
        return _response(rid, 'gold', 'audit', 'NO_CHANGES', table=tier)
    tstate = existing['wap']['tiers'][tier]
    if not tstate['written']:
        raise BlockedError(f'Phải hoàn thành gold write --tier {tier} trước audit.')
    try:
        res = run_worker(
            config,
            {
                **worker_spec('gold'),
                'run_id': rid,
                'action': 'gold-audit-tier',
                'tier': tier,
                'branch': existing['wap']['branch'],
                'dbt_vars': gold_dbt_vars(existing),
                'previous_snapshots': existing['previous_snapshots'],
                'candidate_snapshots': tstate['candidate_snapshots'],
            },
            db,
        )
        store.mark_audited('gold', rid, tier, checks=res['checks'], no_changes=False)
        return _response(
            rid,
            'gold',
            'audit',
            'OK',
            table=tier,
            checks=compact_checks(res['checks']),
            tests_passed=sorted(set(res['checks'].get('tests', []))),
        )
    except Exception as exc:
        _record_step_failure(store, 'gold', rid, 'audit', tier, exc)
        raise


def gold_publish(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    tier = args.tier
    existing = store.find_run('gold', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Gold run {rid}.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'gold', 'publish', 'ALREADY_DONE', table=tier)
    tstate = existing['wap']['tiers'][tier]
    if tstate['published']:
        return _response(rid, 'gold', 'publish', 'ALREADY_DONE', table=tier)
    if existing.get('no_changes'):
        store.mark_published('gold', rid, tier, no_changes=True)
        return _response(rid, 'gold', 'publish', 'NO_CHANGES', table=tier)
    if not all(v['audited'] for v in existing['wap']['tiers'].values()):
        pending = [k for k, v in existing['wap']['tiers'].items() if not v['audited']]
        raise BlockedError('Chỉ publish Gold khi cả 3 hạng đã audit đạt; còn thiếu: ' + ', '.join(pending))
    store.mark_publish_started('gold', rid)
    try:
        res = run_worker(
            config,
            {
                **worker_spec('gold'),
                'run_id': rid,
                'action': 'gold-publish-tier',
                'tier': tier,
                'branch': existing['wap']['branch'],
                'previous_snapshots': existing['previous_snapshots'],
                'candidate_snapshots': tstate['candidate_snapshots'],
            },
            db,
        )
        store.mark_published('gold', rid, tier, no_changes=False)
        gold_mark = store.load()['gold']['checkpoint'] or {}
        return _response(
            rid,
            'gold',
            'publish',
            'OK',
            table=tier,
            snapshots=res['snapshots'],
            previous_snapshots={m: existing['previous_snapshots'].get(m) for m in res['snapshots']},
            detail=res.get('detail', {}),
            changes=row_changes(
                (gold_mark.get('checks') or {}).get('row_counts') or {},
                (tstate.get('checks') or {}).get('row_counts') or {},
                incremental=False,
            ),
        )
    except Exception as exc:
        _record_step_failure(store, 'gold', rid, 'publish', tier, exc)
        raise


def gold_commit(store, db, config, args):
    rid = canonical_uuid(args.run_id, 'run-id')
    existing = store.find_run('gold', rid)
    if existing is None:
        raise BlockedError(f'Không tìm thấy Gold run {rid}.')
    if existing['status'] == 'SUCCEEDED':
        return _response(rid, 'gold', 'commit', 'ALREADY_DONE')
    if existing.get('no_changes'):
        gold_mark = store.load()['gold']['checkpoint']
        # Silver không đổi snapshot: dời silver_run_id/source_scn của checkpoint Gold theo Silver hiện hành.
        store.finish(
            existing,
            no_changes=True,
            checkpoint_inputs=existing['inputs'] if gold_mark else None,
        )
        unchanged_counts = ((gold_mark or {}).get('checks') or {}).get('row_counts', {})
        return _response(
            rid,
            'gold',
            'commit',
            'NO_CHANGES',
            changes=row_changes(unchanged_counts, unchanged_counts, incremental=False),
            source_scn=existing['inputs'].get('source_scn'),
        )
    prev_gold_counts = ((store.load()['gold']['checkpoint'] or {}).get('checks') or {}).get('row_counts', {})
    tiers = existing['wap']['tiers']
    unpub = [t for t in GOLD_TIERS if not tiers[t]['published']]
    if unpub:
        raise BlockedError('Chưa publish đủ 3 hạng Gold trước commit: ' + ', '.join(unpub))
    snapshots = {}
    row_counts = {}
    all_tests = set()
    all_invocations = []
    for t in GOLD_TIERS:
        snapshots.update(tiers[t]['candidate_snapshots'])
        chk = tiers[t].get('checks') or {}
        row_counts.update(chk.get('row_counts', {}))
        all_tests.update(chk.get('tests', []))
        all_invocations.extend(chk.get('dbt_invocations', []))
    proof = {
        'snapshots': snapshots,
        'checks': {
            'input_checks_passed': True,
            'output_checks_passed': True,
            'snapshots_unchanged': True,
            'row_counts': row_counts,
            'warnings': {},
            'dbt_invocations': all_invocations,
            'tests': sorted(all_tests),
        },
    }
    store.finish(existing, proof=proof)
    return _response(
        rid,
        'gold',
        'commit',
        'OK',
        silver_run_id=existing['inputs']['silver_run_id'],
        source_scn=existing['inputs']['source_scn'],
        snapshots=snapshots,
        checks=compact_checks(proof['checks']),
        changes=row_changes(prev_gold_counts, row_counts, incremental=False),
    )


def abandon_layer(store, db, config, layer, run_id, confirm):
    rid = canonical_uuid(run_id, 'run-id')
    if not confirm:
        raise BlockedError('Abandon run cần --confirm-writer-stopped.')
    record = store.find_run(layer, rid)
    if record is None:
        raise BlockedError(f'Không tìm thấy run {layer} {rid}.')
    if record['status'] == 'ABANDONED':
        return _response(rid, layer, 'abandon', 'ALREADY_DONE')
    # Kiểm tra quyền abandon (active_run == rid và phase in WRITE/AUDITED) TRƯỚC khi worker chạm bảng quarantine.
    store.assert_can_abandon(layer, rid)
    require_stopped(worker_name(layer, rid))
    run_worker(
        config,
        {
            **worker_spec(layer),
            'run_id': rid,
            'action': 'abandon-quarantine',
            'previous_snapshots': record['previous_snapshots'],
        },
        db,
    )
    result = store.abandon(layer, rid)
    return _response(
        rid,
        layer,
        'abandon',
        'OK',
        run_status=result['status'],
        next_action='Chạy lượt mới (tích lũy theo _source_scn, không cần Full).',
    )


def recover_state(store, config, db):
    if (
        isinstance(store, StateStore)
        and not store.path.exists()
        and not store.backup.exists()
        and not any(store.history.glob('*.json'))
    ):
        raise StateError(
            'Không còn JSON/backup/history để phục hồi; Full có chủ đích sau khi xác minh writer dừng.'
        )
    verified = False

    def verify(state):
        nonlocal verified
        for layer in ('silver', 'gold'):
            section = state[layer]
            mark = section['checkpoint']
            active = section['active_run']
            required = []
            targets = SILVER_TARGETS if layer == 'silver' else GOLD_TARGETS
            expected = mark['snapshots'] if mark else None
            extra = {}
            if mark:
                if set(mark['snapshots']) != set(targets):
                    return False
                required.extend(
                    {
                        'target_table': targets[n],
                        'snapshot_id': sid,
                        'target_count': mark['checks']['row_counts'][n],
                    }
                    for n, sid in mark['snapshots'].items()
                )
            if active:
                record = store.get_run(active['run_id'], layer=layer)
                require_stopped(worker_name(layer, record['run_id']))
                phase = record.get('wap', {}).get('phase')
                if phase == 'PUBLISH':
                    expected = None
                    if layer == 'silver':
                        cands = {
                            t: (
                                record['wap']['tables'][t]['candidate_snapshot']
                                or record['previous_snapshots'].get(t)
                            )
                            for t in TABLES
                        }
                    else:
                        cands = {}
                        for t in GOLD_TIERS:
                            cands.update(record['wap']['tiers'][t]['candidate_snapshots'])
                    extra = {
                        'branch': record['wap']['branch'],
                        'candidate_heads': cands,
                        'allowed_heads': {
                            n: [record['previous_snapshots'].get(n), sid]
                            for n, sid in cands.items()
                        },
                    }
                else:
                    expected = record['previous_snapshots']
            proof = run_worker(
                config,
                {
                    **worker_spec(layer),
                    'run_id': str(uuid.uuid4()),
                    'action': 'verify-state',
                    'required_snapshots': required,
                    'expected_heads': expected,
                    **extra,
                },
                db,
            )
            if proof.get('checks', {}).get('state_verified') is not True:
                return False
        verified = True
        return True

    state = store.load(verify=verify)
    if not verified and verify(state) is not True:
        raise StateError('Không đủ bằng chứng phục hồi JSON.')
    return state


def _record_step_failure(store, layer, rid, step, table, exc):
    err_payload = {
        'kind': getattr(exc, 'kind', 'INFRA'),
        'code': getattr(exc, 'code', type(exc).__name__),
        'message': str(exc),
        'step': step,
        'table': table,
        'recovery_required': getattr(exc, 'uncertain', False),
    }
    try:
        store.record_failure(layer, rid, err_payload)
    except Exception as state_error:
        print(
            json.dumps(
                {
                    'event': 'STATE_WRITE_FAILED',
                    'run_id': rid,
                    'error': type(state_error).__name__,
                }
            ),
            file=sys.stderr,
        )


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    layers = cli.add_subparsers(dest='layer', required=True)

    # Silver subcommands
    silver = layers.add_parser('silver').add_subparsers(dest='command', required=True)
    sb = silver.add_parser('begin')
    sb.add_argument('--run-id', required=True)
    sb.add_argument('--mode', required=True, choices=('incremental', 'full'))
    sb.add_argument('--batch-id')
    sb.add_argument('--replace-checkpoint', action='store_true')
    sb.add_argument('--reinitialize-state', action='store_true')
    sb.add_argument('--confirm-writer-stopped', action='store_true')

    for step in ('write', 'audit', 'publish'):
        sp = silver.add_parser(step)
        sp.add_argument('--run-id', required=True)
        sp.add_argument('--table', required=True, choices=TABLES)

    sc = silver.add_parser('commit')
    sc.add_argument('--run-id', required=True)

    sa = silver.add_parser('abandon')
    sa.add_argument('--run-id', required=True)
    sa.add_argument('--confirm-writer-stopped', action='store_true')

    silver.add_parser('status')

    # Gold subcommands
    gold = layers.add_parser('gold').add_subparsers(dest='command', required=True)
    gb = gold.add_parser('begin')
    gb.add_argument('--run-id', required=True)
    gb.add_argument('--silver-run-id')

    for step in ('write', 'audit', 'publish'):
        gp = gold.add_parser(step)
        gp.add_argument('--run-id', required=True)
        gp.add_argument('--tier', required=True, choices=GOLD_TIERS)

    gc = gold.add_parser('commit')
    gc.add_argument('--run-id', required=True)

    ga = gold.add_parser('abandon')
    ga.add_argument('--run-id', required=True)
    ga.add_argument('--confirm-writer-stopped', action='store_true')

    gold.add_parser('status')

    recover = layers.add_parser('recover-state')
    recover.add_argument('--confirm-writer-stopped', action='store_true', required=True)
    return cli


def main(argv=None):
    args = parser().parse_args(argv)
    layer = args.layer
    step = getattr(args, 'command', None) or layer
    run_id = getattr(args, 'run_id', None)
    table = getattr(args, 'table', None) or getattr(args, 'tier', None)
    try:
        store = StateStore(ROOT / 'tools/dbt/logs/runs')
        if step == 'status':
            state = store.peek()
            extra = {**state[layer]}
            if layer == 'gold':
                extra['stale'] = gold_stale(state)
            result = _response(None, layer, 'status', 'OK', **extra)
        else:
            config = resolved_config()
            with Postgres(config) as db:
                db.lock()
                store.guard = db.guard
                store.prepare()
                if layer == 'recover-state':
                    state = recover_state(store, config, db)
                    result = _response(None, 'system', 'recover-state', 'OK', revision=state['revision'])
                elif layer == 'silver':
                    handlers = {
                        'begin': silver_begin,
                        'write': silver_write,
                        'audit': silver_audit,
                        'publish': silver_publish,
                        'commit': silver_commit,
                        'abandon': lambda st, d, c, a: abandon_layer(
                            st, d, c, 'silver', a.run_id, a.confirm_writer_stopped
                        ),
                    }
                    result = handlers[step](store, db, config, args)
                elif layer == 'gold':
                    handlers = {
                        'begin': gold_begin,
                        'write': gold_write,
                        'audit': gold_audit,
                        'publish': gold_publish,
                        'commit': gold_commit,
                        'abandon': lambda st, d, c, a: abandon_layer(
                            st, d, c, 'gold', a.run_id, a.confirm_writer_stopped
                        ),
                    }
                    result = handlers[step](store, db, config, args)
                else:
                    raise RunnerError('Layer không hợp lệ: ' + str(layer), kind='INFRA')
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except KeyboardInterrupt:
        print(
            json.dumps(
                _response(
                    run_id,
                    layer,
                    step,
                    'FAILED',
                    table=table,
                    error={
                        'kind': 'UNCERTAIN_WRITER',
                        'code': 'KeyboardInterrupt',
                        'message': 'Đã ngắt; kiểm tra writer trước khi tiếp tục.',
                    },
                ),
                ensure_ascii=False,
            )
        )
        return 130
    except BlockedError as exc:
        print(
            json.dumps(
                _response(
                    run_id,
                    layer,
                    step,
                    'BLOCKED',
                    table=table,
                    error={'kind': 'BLOCKED', 'code': exc.code, 'message': str(exc)},
                    blocking_run=exc.blocking_run,
                ),
                ensure_ascii=False,
            )
        )
        return 1
    except (RunnerError, StateError, OSError, ValueError) as exc:
        kind = getattr(exc, 'kind', 'INFRA')
        code = getattr(exc, 'code', type(exc).__name__)
        extra = {}
        if getattr(exc, 'checks', None) is not None:
            extra['checks'] = exc.checks
        print(
            json.dumps(
                _response(
                    run_id,
                    layer,
                    step,
                    'FAILED',
                    table=table,
                    error={'kind': kind, 'code': code, 'message': str(exc)},
                    **extra,
                ),
                ensure_ascii=False,
            )
        )
        return 1


if __name__ == '__main__':
    sys.exit(main())
