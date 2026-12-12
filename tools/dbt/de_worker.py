"""Disposable Spark/dbt client supporting step-by-step Silver & Gold WAP."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import traceback

from state_store import wap_branch

SILVER_PK = {
    'product_category_name_translation': ('product_category_name',),
    'customers': ('customer_id',),
    'sellers': ('seller_id',),
    'products': ('product_id',),
    'orders': ('order_id',),
    'order_items': ('order_id', 'order_item_id'),
    'order_payments': ('order_id', 'payment_sequential'),
    'order_reviews': ('review_id', 'order_id'),
}

QUARANTINE_TARGET = 'iceberg.silver_quarantine.rejected_records'
QUARANTINE_SCHEMA = (
    'run_id string,table_name string,record_pk string,'
    'reason_code string,reason_detail string,payload_json string,'
    '_batch_id string,_source_scn decimal(20,0),_ingested_at timestamp,'
    'quarantined_at timestamp,status string,retry_count int,'
    'first_failed_at timestamp,resolved_at timestamp,resolved_run_id string,'
    'accepted_on_abandon boolean,'
    # REJECTED: người vận hành xác nhận bỏ hẳn dòng (DAG olist_recovery action quarantine_reject).
    'rejected_at timestamp,rejected_by string,rejected_reason string'
)

GOLD_TIER_SUBDIR = {
    'dims': 'dimensions',
    'facts': 'facts',
    'marts': 'marts',
}

GOLD_PARTITIONS = {
    'fct_orders': 'months(order_purchase_timestamp)',
}


class BuildError(RuntimeError):
    def __init__(self, message, kind='AUDIT', uncertain=False, checks=None):
        super().__init__(message)
        self.kind = kind
        self.uncertain = uncertain
        self.checks = checks


SILVER_FK_TABLES = ('orders', 'order_items', 'order_payments', 'order_reviews')
INT_PK_COLUMNS = ('order_item_id', 'payment_sequential')


def bronze_pk_json_expr(table, alias='b'):
    fields = []
    for k in SILVER_PK[table]:
        expr = f'cast({alias}.{k} as int)' if k in INT_PK_COLUMNS else f"nullif(trim({alias}.{k}), '')"
        fields.append(f"'{k}', {expr}")
    return f"to_json(named_struct({', '.join(fields)}), map('ignoreNullFields', 'false'))"


def compute_threshold(input_count, tier_bps, floor_rows, max_ratio_cap_bps, cap_min_input=100):
    """Số dòng cách ly tối đa còn được chạy (policy v3):
    - Ngưỡng chuẩn theo hạng + sàn chống nhiễu: max(sàn hạng, input * % hạng // 10000).
    - Khi input >= cap_min_input (100 dòng): áp trần cứng max_ratio_cap_bps (10%) bất kể sàn."""
    if input_count <= 0:
        return 0
    allowed = max(int(floor_rows), (input_count * int(tier_bps)) // 10000)
    if input_count >= int(cap_min_input):
        cap = (input_count * int(max_ratio_cap_bps)) // 10000
        return min(allowed, cap)
    return allowed


def exceeds_threshold(input_count, rejected_count, tier_bps, floor_rows, max_ratio_cap_bps, cap_min_input=100):
    if rejected_count <= 0:
        return False
    if input_count <= 0:
        return True
    if input_count >= int(cap_min_input) and rejected_count * 10000 > input_count * int(max_ratio_cap_bps):
        return True
    return rejected_count > int(floor_rows) and rejected_count * 10000 > input_count * int(tier_bps)


def policy_for_table(policy, table_name):
    tiers = policy['tiers']
    root_floor = policy.get('min_reject_floor', 100)
    cap_min_input = int(policy.get('cap_min_input', 100))
    for tier_name, spec in tiers.items():
        if table_name in spec['tables']:
            return {
                'tier': tier_name,
                'tier_bps': int(spec['max_reject_bps']),
                'floor_rows': int(spec.get('min_reject_floor', root_floor)),
                'max_ratio_cap_bps': int(policy['max_ratio_cap_bps']),
                'cap_min_input': cap_min_input,
            }
    raise BuildError('Table missing from quality policy: ' + table_name, kind='INFRA')


def main(request):
    from pyhive import hive

    layer = request['layer']
    if layer not in ('silver', 'gold'):
        raise BuildError('Unknown layer', kind='INFRA')

    targets = request.get('targets', {})
    for name, target in targets.items():
        allowed = 'iceberg.' + layer + '.' + name
        if not re.fullmatch('[a-z_]+', name) or target != allowed:
            raise BuildError('Invalid target: ' + str(name), kind='INFRA')
    if not targets:
        raise BuildError('Empty targets', kind='INFRA')

    variables = request.get('dbt_vars', {})
    action = request.get('action', 'inspect')
    branch = request.get('branch', variables.get('wap_branch'))
    if branch is not None and (
        not isinstance(branch, str) or not re.fullmatch('wap_(silver|gold)_[0-9a-f]{32}', branch)
    ):
        raise BuildError('Invalid branch reference', kind='INFRA')

    wap_actions = (
        'prepare',
        'write-table',
        'audit-table',
        'publish-table',
        'gold-bootstrap',
        'gold-write-tier',
        'gold-audit-tier',
        'gold-publish-tier',
    )
    if action in wap_actions:
        expected = wap_branch('gold' if action.startswith('gold-') else 'silver', request['run_id'])
        if not isinstance(branch, str) or branch != expected:
            raise BuildError('Invalid WAP branch', kind='INFRA')

    connection = hive.connect(
        host=os.environ.get('SPARK_THRIFT_HOST', 'spark-thrift-1'),
        port=int(os.environ.get('SPARK_THRIFT_PORT', '10000')),
        username='dbt',
        auth=None,
        database='bronze_olist',
        configuration={
            'set:spark.sql.ansi.enabled': 'true',
            'set:spark.sql.session.timeZone': 'UTC',
            'set:spark.sql.sources.partitionOverwriteMode': 'STATIC',
        },
    )

    def query(sql):
        with connection.cursor() as cursor:
            cursor.execute(sql)
            if sql.lstrip().upper().startswith(('SELECT', 'WITH', 'SHOW', 'DESCRIBE', 'CALL')):
                return cursor.fetchall()
            return []

    def table_exists(target):
        parts = target.split('.')
        if len(parts) != 3:
            return False
        _, ns, tbl = parts
        namespaces = {str(r[0]) for r in query('SHOW NAMESPACES IN iceberg')}
        if ns not in namespaces:
            return False
        tables = {r[1] for r in query('SHOW TABLES IN iceberg.' + ns)}
        return tbl in tables

    def heads(ref='main', subset=None):
        names_to_check = subset if subset is not None else targets
        namespaces = {str(r[0]) for r in query('SHOW NAMESPACES IN iceberg')}
        existing = {}
        out = {}
        for name, target in names_to_check.items():
            namespace = target.split('.')[1]
            if namespace not in namespaces:
                out[name] = None
                continue
            if namespace not in existing:
                existing[namespace] = {
                    r[1] for r in query('SHOW TABLES IN iceberg.' + namespace)
                }
            if name not in existing[namespace]:
                out[name] = None
                continue
            query('REFRESH TABLE ' + target)
            rows = query(
                "SELECT cast(snapshot_id as string) FROM "
                + target
                + ".refs WHERE name='"
                + ref
                + "' AND type='BRANCH'"
            )
            out[name] = str(rows[0][0]) if rows else None
        return out

    def pinned_count(target, snapshot):
        if not re.fullmatch(
            r'iceberg[.](bronze_olist|silver|gold|silver_quarantine)[.][a-z_]+',
            target,
        ):
            raise BuildError('Invalid snapshot target', kind='INFRA')
        if snapshot is None:
            return 0
        if not isinstance(snapshot, str) or not re.fullmatch('[1-9][0-9]{0,18}', snapshot):
            raise BuildError('Invalid snapshot ID', kind='INFRA')
        return int(query('SELECT count(*) FROM ' + target + ' VERSION AS OF ' + snapshot)[0][0])

    tests = []
    warned_tests = {}
    invocations = []

    def dbt(args, models=None, contracts=(), target='dev', extra_vars=None):
        child = os.environ.copy()
        if branch and target == 'wap':
            child['DBT_WAP_BRANCH'] = branch
        merged_vars = {**variables, **(extra_vars or {})}
        command = [
            'dbt',
            '--no-use-colors',
            '--no-send-anonymous-usage-stats',
            *args,
            '--target',
            target,
            '--project-dir',
            '/usr/app',
            '--profiles-dir',
            '/usr/app',
            '--vars',
            json.dumps(merged_vars),
        ]
        proc = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=child,
        )
        error_lines = []
        try:
            for line in proc.stdout:
                try:
                    info = json.loads(line).get('info', {})
                    message = info.get('msg', '')
                    if info.get('level') == 'error':
                        error_lines.append(message)
                    if info.get('level') in ('error', 'warn') or any(
                        t in message
                        for t in (
                            'Running with dbt',
                            'Found ',
                            'START ',
                            'OK ',
                            'PASS ',
                            'WARN ',
                            'FAIL ',
                            'Done.',
                            'Completed',
                        )
                    ):
                        print(message, flush=True)
                except ValueError:
                    print(line.rstrip(), flush=True)
            if proc.wait():
                kind = 'AUDIT' if args[0] == 'test' else 'INFRA'
                diagnostics = []
                for contract in contracts:
                    sub = 'silver' if layer == 'silver' else 'gold'
                    compiled = (
                        Path('/tmp/dbt-target/compiled/lakehouse/tests')
                        / sub
                        / (contract + '.sql')
                    )
                    if compiled.is_file():
                        try:
                            failures = query(
                                'SELECT * FROM ('
                                + compiled.read_text()
                                + ') diagnostic LIMIT 20'
                            )
                            diagnostics.extend(failures)
                            print(
                                'AUDIT_FAILURE '
                                + json.dumps(
                                    {
                                        'contract': contract,
                                        'checks': [list(r) for r in failures],
                                    },
                                    default=str,
                                ),
                                flush=True,
                            )
                        except Exception as diagnostic:
                            print(
                                'AUDIT_DIAGNOSTIC ' + type(diagnostic).__name__,
                                flush=True,
                            )
                # Classify failure kind from diagnostic rules / error output
                diag_text = ' '.join(str(x) for row in diagnostics for x in row)
                err_text = ' '.join(error_lines)
                if 'structural' in diag_text or 'duplicate_pk' in diag_text or 'duplicate_input_key' in diag_text:
                    kind = 'STRUCTURAL'
                elif 'threshold' in diag_text:
                    kind = 'THRESHOLD'
                elif any(
                    tok in err_text
                    for tok in ('CAST_INVALID_INPUT', 'CAST_OVERFLOW', 'NumberFormatException', 'SparkDateTimeException', 'AnalysisException')
                ):
                    kind = 'STRUCTURAL'
                detail = '; '.join(error_lines[-3:]) if error_lines else ''
                raise BuildError(
                    'dbt ' + args[0] + ' failed' + (': ' + detail if detail else ''),
                    kind=kind,
                )
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            proc.stdout.close()

        if args[0] == 'compile':
            return

        artifact = json.loads(Path('/tmp/dbt-target/run_results.json').read_text())
        rows = artifact.get('results', [])
        if not rows or not artifact.get('metadata', {}).get('invocation_id'):
            raise BuildError('Missing dbt evidence', kind='INFRA')
        if models is not None:
            actual = {
                r['unique_id']
                for r in rows
                if r['status'] == 'success' and r['unique_id'].startswith('model.')
            }
            if actual != {'model.lakehouse.' + n for n in models}:
                raise BuildError('Unexpected selected model results', kind='INFRA')
        else:
            if any(
                r['status'] not in ('pass', 'warn')
                or (r['status'] == 'pass' and r.get('failures') != 0)
                for r in rows
            ):
                raise BuildError('A selected test failed', kind='AUDIT')
            ids = {r['unique_id'] for r in rows}
            if any('test.lakehouse.' + c not in ids for c in contracts):
                raise BuildError('Missing aggregate contract test', kind='AUDIT')
            for r in rows:
                if r['status'] == 'warn':
                    warned_tests[r['unique_id']] = int(r.get('failures') or 0)
            tests.extend(sorted(ids))
        invocations.append(artifact['metadata']['invocation_id'])

    def ensure_quarantine_table():
        query('CREATE NAMESPACE IF NOT EXISTS iceberg.silver_quarantine')
        query(
            'CREATE TABLE IF NOT EXISTS '
            + QUARANTINE_TARGET
            + ' ('
            + QUARANTINE_SCHEMA
            + ") USING iceberg TBLPROPERTIES ("
            "'format-version'='2',"
            "'write.format.default'='parquet',"
            "'write.parquet.compression-codec'='zstd',"
            "'write.wap.enabled'='false')"
        )
        query(
            'ALTER TABLE '
            + QUARANTINE_TARGET
            + " SET TBLPROPERTIES ('write.wap.enabled'='false')"
        )

    def ensure_silver_branches(base):
        for name, target in targets.items():
            query('CREATE NAMESPACE IF NOT EXISTS ' + '.'.join(target.split('.')[:2]))
            described = {
                r[0]: r[1]
                for r in query('DESCRIBE iceberg.bronze_olist.' + name)
                if r and r[0]
            }
            fields = []
            for column in request['columns'][name]:
                typ = (
                    'int'
                    if column in request['int_columns']
                    else described.get(column, '')
                )
                if not re.fullmatch(
                    r'(string|bigint|int|timestamp_ntz|timestamp|decimal\([0-9]+,[0-9]+\))',
                    typ,
                ):
                    raise BuildError(
                        'Unsupported bootstrap type: ' + name + '.' + column,
                        kind='STRUCTURAL',
                    )
                fields.append('`' + column + '` ' + typ)
            schema = ','.join(fields)
            query(
                'CREATE TABLE IF NOT EXISTS '
                + target
                + ' ('
                + schema
                + ") USING iceberg TBLPROPERTIES ("
                "'format-version'='2',"
                "'write.format.default'='parquet',"
                "'write.parquet.compression-codec'='zstd',"
                "'write.wap.enabled'='true')"
            )
            query('ALTER TABLE ' + target + " SET TBLPROPERTIES ('write.wap.enabled'='true')")
            refs = query("SELECT name FROM " + target + ".refs WHERE name='" + branch + "'")
            if not refs:
                suffix = ' AS OF VERSION ' + base[name] if base[name] is not None else ''
                query('ALTER TABLE ' + target + ' CREATE BRANCH ' + branch + suffix)
        ensure_quarantine_table()
        if heads() != base:
            raise BuildError('main changed during bootstrap', kind='AUDIT')

    def pk_json_expr(table_name):
        keys = SILVER_PK[table_name]
        pairs = ', '.join(f"'{k}', `{k}`" for k in keys)
        return f"to_json(named_struct({pairs}), map('ignoreNullFields', 'false'))"

    try:
        if action == 'inspect':
            return {'snapshots': heads()}

        if action == 'verify-state':
            current = heads()
            expected = request.get('expected_heads')
            if expected is not None and current != expected:
                raise BuildError('Checkpoint heads differ', kind='AUDIT')
            for row in request.get('required_snapshots', []):
                if pinned_count(row['target_table'], row['snapshot_id']) != row['target_count']:
                    raise BuildError('Required snapshot missing/count changed', kind='AUDIT')
            allowed = request.get('allowed_heads')
            if allowed and any(current[n] not in values for n, values in allowed.items()):
                raise BuildError('Unrecognized publish progress', kind='AUDIT')
            expected_candidate = request.get('candidate_heads')
            if expected_candidate and heads(request['branch']) != expected_candidate:
                raise BuildError('Audited branch changed', kind='AUDIT')
            return {'snapshots': current, 'checks': {'state_verified': True}}

        if action == 'abandon-quarantine':
            current = heads()
            if current != request['previous_snapshots']:
                raise BuildError('main changed; cannot abandon pre-publish run', kind='AUDIT')
            if layer == 'silver' and table_exists(QUARANTINE_TARGET):
                query(
                    'UPDATE '
                    + QUARANTINE_TARGET
                    + " SET status = 'DEAD', accepted_on_abandon = true WHERE run_id = '"
                    + request['run_id']
                    + "'"
                )
            return {'abandoned_run_id': request['run_id'], 'snapshots': current}

        if action == 'prepare':
            before = heads()
            if before != request['previous_snapshots']:
                raise BuildError('Silver main heads changed before prepare', kind='AUDIT')
            inputs = variables['bronze_inputs']
            if set(inputs) != set(request['input_tables']):
                raise BuildError('Need eight Bronze input snapshots', kind='INFRA')
            for name, row in inputs.items():
                if pinned_count(row['target_table'], row['snapshot_id']) != row['target_count']:
                    raise BuildError('Pinned Bronze input count mismatch: ' + name, kind='AUDIT')
            query('CREATE NAMESPACE IF NOT EXISTS iceberg.default')
            ensure_silver_branches(before)
            ensure_quarantine_table()
            q_snap = heads(subset={'rejected_records': QUARANTINE_TARGET})['rejected_records']
            mode = variables['silver_mode']
            scn_floor = str(variables.get('scn_floor', '0'))
            replay_enabled = bool((variables.get('policy') or {}).get('replay', {}).get('enabled', False))
            delta_counts = {}
            for name, row in inputs.items():
                if mode == 'FULL':
                    delta_counts[name] = int(row['target_count'])
                elif row['snapshot_id'] is None:
                    delta_counts[name] = 0
                else:
                    replay_clause = ''
                    if replay_enabled and name in SILVER_FK_TABLES and q_snap is not None:
                        replay_clause = (
                            ' OR EXISTS (SELECT 1 FROM '
                            + QUARANTINE_TARGET
                            + ' VERSION AS OF '
                            + q_snap
                            + " q WHERE q.table_name = '"
                            + name
                            + "' AND q.status = 'PENDING' AND q.record_pk = "
                            + bronze_pk_json_expr(name, 'b')
                            + " AND q._source_scn = b._source_scn AND q.run_id <> '"
                            + request['run_id']
                            + "')"
                        )
                    delta_counts[name] = int(
                        query(
                            'SELECT count(*) FROM '
                            + row['target_table']
                            + ' VERSION AS OF '
                            + row['snapshot_id']
                            + ' b WHERE b._source_scn > cast('
                            + scn_floor
                            + ' as decimal(20,0))'
                            + replay_clause
                        )[0][0]
                    )
            return {'snapshots': before, 'delta_counts': delta_counts, 'quarantine_snapshot_id': q_snap}

        if action == 'write-table':
            table = request['table']
            if table not in targets:
                raise BuildError('Unknown Silver table: ' + str(table), kind='INFRA')
            subset = {table: targets[table]}
            before_t = heads(subset=subset)[table]
            if before_t != request['previous_snapshots'][table]:
                raise BuildError('main head changed before write: ' + table, kind='AUDIT')
            ensure_quarantine_table()
            print(
                f'[STEP] Silver write: ghi dòng sạch vào {targets[table]} (nhánh {branch}, target=wap)',
                flush=True,
            )
            dbt(['run', '--threads', '1', '--select', table], models=[table], target='wap')
            print(
                f'[STEP] Silver quarantine: ghi dòng lỗi bảng {table} vào {QUARANTINE_TARGET} (main, target=dev)',
                flush=True,
            )
            dbt(
                ['run', '--threads', '1', '--select', 'rejected_records'],
                models=['rejected_records'],
                target='dev',
                extra_vars={'quarantine_table': table},
            )
            if heads(subset=subset)[table] != before_t:
                raise BuildError('main changed during write; WAP routing failed: ' + table, kind='AUDIT')
            cand = heads(ref=branch, subset=subset)[table]
            if cand is None:
                raise BuildError('Missing candidate snapshot after write: ' + table, kind='INFRA')
            before_rows = pinned_count(targets[table], before_t)
            after_rows = pinned_count(targets[table], cand)
            q_by_reason = {
                str(r[0]): int(r[1])
                for r in query(
                    'SELECT reason_code, count(*) FROM '
                    + QUARANTINE_TARGET
                    + " WHERE run_id = '"
                    + request['run_id']
                    + "' AND table_name = '"
                    + table
                    + "' GROUP BY reason_code"
                )
            }
            q_total = sum(q_by_reason.values())
            q_samples = []
            if q_total > 0:
                for r in query(
                    'SELECT record_pk, reason_code, reason_detail, status FROM '
                    + QUARANTINE_TARGET
                    + " WHERE run_id = '"
                    + request['run_id']
                    + "' AND table_name = '"
                    + table
                    + "' ORDER BY record_pk LIMIT 10"
                ):
                    q_samples.append(
                        {
                            'record_pk': str(r[0]),
                            'reason_code': str(r[1]),
                            'reason_detail': str(r[2] or ''),
                            'status': str(r[3] or ''),
                        }
                    )
            return {
                'table': table,
                'candidate_snapshot': cand,
                'dbt_invocations': invocations,
                'write_stats': {
                    'target_table': targets[table],
                    'quarantine_table': QUARANTINE_TARGET,
                    'before_rows': before_rows,
                    'after_rows': after_rows,
                    'net_rows': after_rows - before_rows,
                    'quarantine_rows': q_total,
                    'quarantine_by_reason': q_by_reason,
                    'quarantine_samples': q_samples,
                },
            }

        if action == 'audit-table':
            table = request['table']
            if table not in targets:
                raise BuildError('Unknown Silver table: ' + str(table), kind='INFRA')
            subset = {table: targets[table]}
            before_t = heads(subset=subset)[table]
            if before_t != request['previous_snapshots'][table]:
                raise BuildError('main head changed before audit: ' + table, kind='AUDIT')
            cand = heads(ref=branch, subset=subset)[table]
            if cand != request['candidate_snapshot']:
                raise BuildError('Candidate snapshot changed before audit: ' + table, kind='AUDIT')

            mode = variables['silver_mode']
            row = variables['bronze_inputs'][table]
            scn_floor = str(variables.get('scn_floor', '0'))
            chain = list(variables.get('chain', [variables['batch_id']]))
            last_batch_id = variables['batch_id']
            q_snap = variables.get('quarantine_snapshot_id')
            replay_enabled = bool((variables.get('policy') or {}).get('replay', {}).get('enabled', False))
            if mode == 'FULL':
                input_count = int(row['target_count'])
            elif row['snapshot_id'] is None:
                input_count = 0
            else:
                replay_clause = ''
                if replay_enabled and table in SILVER_FK_TABLES and q_snap:
                    replay_clause = (
                        ' OR EXISTS (SELECT 1 FROM '
                        + QUARANTINE_TARGET
                        + ' VERSION AS OF '
                        + str(q_snap)
                        + " q WHERE q.table_name = '"
                        + table
                        + "' AND q.status = 'PENDING' AND q.record_pk = "
                        + bronze_pk_json_expr(table, 'b')
                        + " AND q._source_scn = b._source_scn AND q.run_id <> '"
                        + request['run_id']
                        + "')"
                    )
                input_count = int(
                    query(
                        'SELECT count(*) FROM '
                        + row['target_table']
                        + ' VERSION AS OF '
                        + row['snapshot_id']
                        + ' b WHERE b._source_scn > cast('
                        + scn_floor
                        + ' as decimal(20,0))'
                        + replay_clause
                    )[0][0]
                )
            reason_rows = query(
                'SELECT reason_code, count(*) FROM '
                + QUARANTINE_TARGET
                + " WHERE run_id = '"
                + request['run_id']
                + "' AND table_name = '"
                + table
                + "' GROUP BY reason_code"
            )
            rejected_by_reason = {str(r[0]): int(r[1]) for r in reason_rows}
            total_rejected = sum(rejected_by_reason.values())
            prev_q_src = (
                QUARANTINE_TARGET + ' VERSION AS OF ' + str(q_snap)
                if q_snap
                else QUARANTINE_TARGET
            )
            prev_dead = int(
                query(
                    'SELECT count(*) FROM '
                    + QUARANTINE_TARGET
                    + " cur WHERE cur.run_id = '"
                    + request['run_id']
                    + "' AND cur.table_name = '"
                    + table
                    + "' AND EXISTS (SELECT 1 FROM "
                    + prev_q_src
                    + " old WHERE old.table_name = cur.table_name"
                    " AND old.record_pk = cur.record_pk"
                    " AND old._source_scn = cur._source_scn"
                    # Phiên bản đã chấp nhận bỏ (DEAD abandon / REJECTED) hoặc đang Auto-Replay (PENDING cũ) không đếm lại vào ngưỡng.
                    " AND (old.status = 'REJECTED' OR old.status = 'PENDING' OR (old.status = 'DEAD' AND old.accepted_on_abandon = true))"
                    " AND old.run_id <> cur.run_id)"
                )[0][0]
            )
            new_rejected = total_rejected - prev_dead
            tpol = policy_for_table(variables['policy'], table)
            thresh = compute_threshold(
                input_count,
                tpol['tier_bps'],
                tpol['floor_rows'],
                tpol['max_ratio_cap_bps'],
                tpol['cap_min_input'],
            )
            fail_checks = {
                'input_count': input_count,
                'accepted_count': max(input_count - total_rejected, 0),
                'rejected_count': total_rejected,
                'new_rejected_count': new_rejected,
                'previously_accepted_dead_count': prev_dead,
                'threshold_rows': thresh,
                'tier': tpol['tier'],
                'rejected_by_reason': rejected_by_reason,
            }

            contracts = ['assert_silver_full_contract', 'assert_silver_quarantine_contract']
            try:
                dbt(
                    [
                        'test',
                        '--select',
                        table,
                        '--exclude',
                        *contracts,
                        '--indirect-selection',
                        'cautious',
                    ],
                    target='wap',
                    extra_vars={'audit_table': table},
                )
                dbt(
                    ['test', '--select', *contracts],
                    contracts=contracts,
                    target='dev',
                    extra_vars={'audit_table': table},
                )
            except BuildError as exc:
                if exc.checks is None:
                    exc.checks = fail_checks
                raise

            if mode != 'FULL' and row['snapshot_id'] is not None:
                chain_sql = ', '.join("'" + b + "'" for b in chain)
                unexpected = int(
                    query(
                        'SELECT count(*) FROM '
                        + row['target_table']
                        + ' VERSION AS OF '
                        + row['snapshot_id']
                        + ' WHERE _source_scn > cast('
                        + scn_floor
                        + ' as decimal(20,0)) AND _batch_id NOT IN ('
                        + chain_sql
                        + ')'
                    )[0][0]
                )
                if unexpected != 0:
                    raise BuildError(
                        f'Delta contains {unexpected} rows outside Bronze chain for {table}',
                        kind='AUDIT',
                        checks=fail_checks,
                    )
                last_cnt = int(
                    query(
                        'SELECT count(*) FROM '
                        + row['target_table']
                        + ' VERSION AS OF '
                        + row['snapshot_id']
                        + " WHERE _batch_id = '"
                        + last_batch_id
                        + "'"
                    )[0][0]
                )
                if last_cnt != int(row['captured_count']):
                    raise BuildError(
                        f'Last batch count mismatch for {table}: expected {row["captured_count"]}, got {last_cnt}',
                        kind='AUDIT',
                        checks=fail_checks,
                    )

            if total_rejected > input_count:
                raise BuildError('Quarantine count exceeds input for ' + table, kind='AUDIT', checks=fail_checks)
            if exceeds_threshold(
                input_count,
                new_rejected,
                tpol['tier_bps'],
                tpol['floor_rows'],
                tpol['max_ratio_cap_bps'],
                tpol['cap_min_input'],
            ):
                raise BuildError(
                    f'Quarantine threshold exceeded for {table}: '
                    f'new_rejected={new_rejected}, total_rejected={total_rejected}, '
                    f'input={input_count}, threshold={thresh}',
                    kind='THRESHOLD',
                    checks=fail_checks,
                )

            row_count = pinned_count(targets[table], cand)
            warnings = {}
            if warned_tests:
                warnings['dbt_warn_tests'] = dict(sorted(warned_tests.items()))
            if heads(ref=branch, subset=subset)[table] != cand or heads(subset=subset)[table] != before_t:
                raise BuildError('Snapshots changed during audit: ' + table, kind='AUDIT', checks=fail_checks)
            return {
                'table': table,
                'candidate_snapshot': cand,
                'checks': {
                    'row_count': row_count,
                    'input_count': input_count,
                    'accepted_count': input_count - total_rejected,
                    'rejected_count': total_rejected,
                    'new_rejected_count': new_rejected,
                    'previously_accepted_dead_count': prev_dead,
                    'threshold_rows': thresh,
                    'tier': tpol['tier'],
                    'rejected_by_reason': rejected_by_reason,
                    'warnings': warnings,
                    'dbt_invocations': invocations,
                    'tests': sorted(set(tests)),
                },
            }

        if action == 'publish-table':
            table = request['table']
            if table not in targets:
                raise BuildError('Unknown Silver table: ' + str(table), kind='INFRA')
            target = targets[table]
            cand = request['candidate_snapshot']
            base_snap = request['previous_snapshots'][table]
            rows = query(
                "SELECT name,cast(snapshot_id as string) FROM "
                + target
                + ".refs WHERE name IN ('main','"
                + branch
                + "')"
            )
            refs = {r[0]: str(r[1]) for r in rows}
            if refs.get(branch) != cand:
                raise BuildError('Candidate branch snapshot changed before publish: ' + table, kind='AUDIT')
            already_published = False
            now_main = refs.get('main')
            if now_main == cand:
                already_published = True
            elif now_main == base_snap:
                query(
                    "CALL iceberg.system.fast_forward('"
                    + target.removeprefix('iceberg.')
                    + "','main','"
                    + branch
                    + "')"
                )
            else:
                raise BuildError('main head diverged during publish: ' + table, kind='AUDIT')

            # Auto-RESOLVED (D7 + Auto-Replay):
            # - PENDING (ORPHAN_FK): tự động RESOLVED khi main đã có bản sạch cùng hoặc mới hơn (_source_scn >= q._source_scn).
            # - DEAD (lỗi giá trị): chỉ RESOLVED khi Oracle UPDATE bản mới hơn (_source_scn > q._source_scn).
            resolved_count = 0
            if cand is not None and table_exists(QUARANTINE_TARGET):
                unresolved = int(
                    query(
                        'SELECT count(*) FROM '
                        + QUARANTINE_TARGET
                        + " WHERE table_name = '"
                        + table
                        + "' AND status IN ('PENDING', 'DEAD')"
                    )[0][0]
                )
                if unresolved > 0:
                    query(
                        'MERGE INTO '
                        + QUARANTINE_TARGET
                        + ' q USING (SELECT '
                        + pk_json_expr(table)
                        + ' AS record_pk, max(_source_scn) AS _source_scn FROM '
                        + target
                        + ' VERSION AS OF '
                        + cand
                        + ' GROUP BY 1'
                        + ") s ON q.table_name = '"
                        + table
                        + "' AND q.record_pk = s.record_pk"
                        " AND ((q.status = 'PENDING' AND s._source_scn >= q._source_scn)"
                        " OR (q.status = 'DEAD' AND s._source_scn > q._source_scn))"
                        " WHEN MATCHED THEN UPDATE SET status = 'RESOLVED',"
                        " resolved_at = current_timestamp(),"
                        " resolved_run_id = '"
                        + request['run_id']
                        + "'"
                    )
                    after_merge_unresolved = int(
                        query(
                            'SELECT count(*) FROM '
                            + QUARANTINE_TARGET
                            + " WHERE table_name = '"
                            + table
                            + "' AND status IN ('PENDING', 'DEAD')"
                        )[0][0]
                    )
                    resolved_count = max(unresolved - after_merge_unresolved, 0)
                    # Thu gọn bản PENDING cũ đã được thay thế bằng bản retry mới (retry_count + 1 hoặc DEAD) trong run hiện tại.
                    query(
                        'DELETE FROM '
                        + QUARANTINE_TARGET
                        + " old WHERE old.table_name = '"
                        + table
                        + "' AND old.status = 'PENDING' AND old.run_id <> '"
                        + request['run_id']
                        + "' AND EXISTS (SELECT 1 FROM "
                        + QUARANTINE_TARGET
                        + " cur WHERE cur.run_id = '"
                        + request['run_id']
                        + "' AND cur.table_name = old.table_name"
                        " AND cur.record_pk = old.record_pk"
                        " AND cur._source_scn = old._source_scn)"
                    )
            return {
                'table': table,
                'snapshot_id': cand,
                'already_published': already_published,
                'resolved_quarantine_rows': resolved_count,
            }

        if action == 'gold-bootstrap':
            before = heads()
            if before != request['previous_snapshots']:
                raise BuildError('Gold main heads changed before bootstrap', kind='AUDIT')
            inputs = variables['gold_silver_inputs']
            if set(inputs) != set(request['input_tables']):
                raise BuildError('Need eight Silver input snapshots', kind='INFRA')
            for name, row in inputs.items():
                if pinned_count(row['target_table'], row['snapshot_id']) != row['target_count']:
                    raise BuildError('Pinned Silver input count mismatch: ' + name, kind='AUDIT')
            query('CREATE NAMESPACE IF NOT EXISTS iceberg.default')
            query('CREATE NAMESPACE IF NOT EXISTS iceberg.gold')
            existing = {r[1] for r in query('SHOW TABLES IN iceberg.gold')}
            missing = [m for m in targets if m not in existing]
            if missing:
                # Compile Gold SQL once without wap_branch so schema probes resolve against base catalog.
                dbt(
                    ['compile', '--select', 'models/gold'],
                    target='dev',
                    extra_vars={'wap_branch': ''},
                )
                for tier_name in ('dims', 'facts', 'marts'):
                    subdir = GOLD_TIER_SUBDIR[tier_name]
                    for m in request['tier_models'][tier_name]:
                        if m not in missing:
                            continue
                        compiled_path = (
                            Path('/tmp/dbt-target/compiled/lakehouse/models/gold')
                            / subdir
                            / (m + '.sql')
                        )
                        if not compiled_path.is_file():
                            raise BuildError('Compiled SQL missing for Gold model: ' + m, kind='INFRA')
                        sql_text = compiled_path.read_text(encoding='utf-8').strip().rstrip(';')
                        query('CREATE OR REPLACE TEMPORARY VIEW _gold_schema_probe AS ' + sql_text)
                        desc = query('DESCRIBE _gold_schema_probe')
                        cols = []
                        for r in desc:
                            cname = str(r[0]).strip() if r and r[0] else ''
                            ctype = str(r[1]).strip() if r and len(r) > 1 and r[1] else ''
                            if not cname or cname.startswith('#'):
                                break
                            cols.append(f'`{cname}` {ctype}')
                        if not cols:
                            raise BuildError('Unable to infer schema for Gold model: ' + m, kind='INFRA')
                        part_clause = (
                            f' PARTITIONED BY ({GOLD_PARTITIONS[m]})'
                            if m in GOLD_PARTITIONS
                            else ''
                        )
                        query(
                            'CREATE TABLE IF NOT EXISTS '
                            + targets[m]
                            + ' ('
                            + ', '.join(cols)
                            + ') USING iceberg'
                            + part_clause
                            + " TBLPROPERTIES ('format-version'='2',"
                            "'write.format.default'='parquet',"
                            "'write.parquet.compression-codec'='zstd',"
                            "'write.wap.enabled'='true')"
                        )
            for name, target in targets.items():
                query('ALTER TABLE ' + target + " SET TBLPROPERTIES ('write.wap.enabled'='true')")
                refs = query("SELECT name FROM " + target + ".refs WHERE name='" + branch + "'")
                if not refs:
                    suffix = ' AS OF VERSION ' + before[name] if before[name] is not None else ''
                    query('ALTER TABLE ' + target + ' CREATE BRANCH ' + branch + suffix)
            if heads() != before:
                raise BuildError('Gold main changed during bootstrap', kind='AUDIT')
            return {'snapshots': before}

        if action == 'gold-write-tier':
            tier = request['tier']
            models = list(request['tier_models'][tier])
            subset = {m: targets[m] for m in models}
            before_tier = heads(subset=subset)
            expected_before = {m: request['previous_snapshots'][m] for m in models}
            if before_tier != expected_before:
                raise BuildError('Gold main changed before write tier: ' + tier, kind='AUDIT')
            print(
                f'[STEP] Gold write ({tier}): dựng {len(models)} model ({", ".join(models)}) lên nhánh {branch} (target=wap)',
                flush=True,
            )
            dbt(['run', '--threads', '1', '--select', *models], models=models, target='wap')
            if heads(subset=subset) != expected_before:
                raise BuildError('Gold main changed during write; WAP routing failed: ' + tier, kind='AUDIT')
            cands = heads(ref=branch, subset=subset)
            if any(v is None for v in cands.values()):
                raise BuildError('Missing Gold candidate snapshots in tier: ' + tier, kind='INFRA')
            row_counts = {m: pinned_count(targets[m], cands[m]) for m in models}
            return {
                'tier': tier,
                'candidate_snapshots': cands,
                'row_counts': row_counts,
                'dbt_invocations': invocations,
            }

        if action == 'gold-audit-tier':
            tier = request['tier']
            models = list(request['tier_models'][tier])
            subset = {m: targets[m] for m in models}
            expected_before = {m: request['previous_snapshots'][m] for m in models}
            expected_cands = request['candidate_snapshots']
            if heads(subset=subset) != expected_before:
                raise BuildError('Gold main changed before audit tier: ' + tier, kind='AUDIT')
            if heads(ref=branch, subset=subset) != expected_cands:
                raise BuildError('Gold candidate changed before audit tier: ' + tier, kind='AUDIT')
            contracts = ['assert_gold_core_contract', 'assert_gold_marts_contract']
            dbt(
                [
                    'test',
                    '--select',
                    *models,
                    '--exclude',
                    *contracts,
                    '--indirect-selection',
                    'cautious',
                ],
                target='wap',
            )
            if tier == 'facts':
                dbt(
                    ['test', '--select', 'assert_gold_core_contract'],
                    contracts=['assert_gold_core_contract'],
                    target='dev',
                )
            elif tier == 'marts':
                dbt(
                    ['test', '--select', 'assert_gold_marts_contract'],
                    contracts=['assert_gold_marts_contract'],
                    target='dev',
                )
            row_counts = {m: pinned_count(targets[m], expected_cands[m]) for m in models}
            if heads(subset=subset) != expected_before or heads(ref=branch, subset=subset) != expected_cands:
                raise BuildError('Gold snapshots changed during audit tier: ' + tier, kind='AUDIT')
            gold_warnings = {}
            if warned_tests:
                gold_warnings['dbt_warn_tests'] = dict(sorted(warned_tests.items()))
            return {
                'tier': tier,
                'candidate_snapshots': expected_cands,
                'checks': {
                    'row_counts': row_counts,
                    'warnings': gold_warnings,
                    'dbt_invocations': invocations,
                    'tests': sorted(set(tests)),
                },
            }

        if action == 'gold-publish-tier':
            tier = request['tier']
            models = list(request['tier_models'][tier])
            expected_cands = request['candidate_snapshots']
            published = {}
            for m in models:
                target = targets[m]
                cand = expected_cands[m]
                base_snap = request['previous_snapshots'][m]
                rows = query(
                    "SELECT name,cast(snapshot_id as string) FROM "
                    + target
                    + ".refs WHERE name IN ('main','"
                    + branch
                    + "')"
                )
                refs = {r[0]: str(r[1]) for r in rows}
                if refs.get(branch) != cand:
                    raise BuildError('Gold candidate changed before publish: ' + m, kind='AUDIT')
                now_main = refs.get('main')
                if now_main == cand:
                    published[m] = 'already_published'
                elif now_main == base_snap:
                    query(
                        "CALL iceberg.system.fast_forward('"
                        + target.removeprefix('iceberg.')
                        + "','main','"
                        + branch
                        + "')"
                    )
                    published[m] = 'published'
                else:
                    raise BuildError('Gold main diverged during publish: ' + m, kind='AUDIT')
            return {'tier': tier, 'snapshots': expected_cands, 'detail': published}

        raise BuildError('Unsupported worker action: ' + str(action), kind='INFRA')
    finally:
        connection.close()


if __name__ == '__main__':
    try:
        proof = main(json.load(sys.stdin))
        print('DE_RESULT ' + json.dumps(proof), flush=True)
    except Exception as exc:
        for frame in traceback.extract_tb(exc.__traceback__):
            print(
                Path(frame.filename).name + ':' + str(frame.lineno) + ':' + frame.name,
                flush=True,
            )
        payload = {
            'kind': exc.kind if isinstance(exc, BuildError) else 'UNCERTAIN_WRITER',
            'message': (
                str(exc)
                if isinstance(exc, BuildError)
                else type(exc).__name__ + '; inspect runtime log'
            ),
            'uncertain': exc.uncertain if isinstance(exc, BuildError) else True,
        }
        if isinstance(exc, BuildError) and exc.checks is not None:
            payload['checks'] = exc.checks
        print('DE_FAILURE ' + json.dumps(payload), flush=True)
        sys.exit(1)
