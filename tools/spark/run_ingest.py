#!/usr/bin/env python3
"""Host launcher (stdlib only). Keeps credentials out of argv and console output."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import uuid
from urllib.parse import quote, quote_plus

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = [
    'docker',
    'compose',
    '--project-directory',
    str(ROOT),
    '--profile',
    'oracle',
    '-f',
    str(ROOT / 'docker-compose.yml'),
]


def secret_filter(services=None):
    """Mask configured secret values in logs/errors, including escaped forms."""
    environments = [os.environ]
    if services:
        environments.extend(service.get('environment', {}) for service in services.values())
    values = {
        str(value)
        for env in environments
        for name, value in env.items()
        if value
        and re.search(
            r'password|passwd|pwd|secret|token|access_?key|api_?key',
            name,
            re.IGNORECASE,
        )
    }
    variants = set()
    for value in values:
        variants.update(
            (
                value,
                repr(value)[1:-1],
                json.dumps(value)[1:-1],
                json.dumps(value, ensure_ascii=False)[1:-1],
                value.replace("'", "''"),
                value.replace("\\", "\\\\").replace("'", "''"),
                quote(value, safe=''),
                quote_plus(value, safe=''),
            )
        )
    pattern = (
        re.compile('|'.join(re.escape(value) for value in sorted(variants, key=len, reverse=True)))
        if variants
        else None
    )

    def redact(text):
        return pattern.sub('[REDACTED]', str(text)) if pattern else str(text)

    return redact


def resolved_config():
    result = subprocess.run(
        COMPOSE + ['config', '--format', 'json'],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(
            'Compose config không hợp lệ; kiểm tra .env bằng docker compose config --quiet.'
        )
    return json.loads(result.stdout)['services']


def generate_local_secret():
    path = ROOT / '.env'
    if not path.exists():
        raise RuntimeError('Tạo .env từ .env.example trước khi bootstrap.')
    text = path.read_text(encoding='utf-8')
    pattern = r'(?m)^INGEST_CONTROL_PASSWORD\s*=\s*(.*)$'
    match = re.search(pattern, text)
    if match and match.group(1).strip().strip('\"\''):
        return
    value = secrets.token_hex(24)
    if match:
        text = re.sub(pattern, 'INGEST_CONTROL_PASSWORD=' + value, text, count=1)
    else:
        text = (
            text.rstrip()
            + '\n\n# Local credential for the Bronze control database.\nINGEST_CONTROL_PASSWORD='
            + value
            + '\n'
        )
    path.write_text(text, encoding='utf-8', newline='\n')
    os.chmod(path, 0o600)
    print('Đã tạo credential control trong .env local; không in giá trị.', flush=True)


def bootstrap(services):
    env = services['spark-thrift-1']['environment']
    user = env.get('INGEST_CONTROL_USER', '')
    password = env.get('INGEST_CONTROL_PASSWORD', '')
    admin = services['postgres']['environment']['POSTGRES_USER']
    catalog = services['spark-thrift-1']['environment']['ICEBERG_CATALOG_USER']
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,50}', user) or user in (
        admin,
        catalog,
        'postgres',
        'lakehouse_control_reader',
    ):
        raise RuntimeError(
            'INGEST_CONTROL_USER phải là tài khoản riêng, tên chữ thường/số/gạch dưới.'
        )
    if not password:
        raise RuntimeError(
            'Thiếu INGEST_CONTROL_PASSWORD; dùng bootstrap --generate-password hoặc đặt trong .env.'
        )
    ddl = (ROOT / 'tools/spark/jobs/bronze_ingest/sql/control.sql').read_text()
    sql = (
        r"""\set ON_ERROR_STOP on
\getenv control_user INGEST_CONTROL_USER
\getenv control_password INGEST_CONTROL_PASSWORD
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'control_user', :'control_password')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'control_user') \gexec
SELECT format('CREATE DATABASE lakehouse_control OWNER %I',current_user)
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='lakehouse_control') \gexec
\connect lakehouse_control
SELECT pg_try_advisory_lock(74042809112026) AS locked \gset
\if :locked
\else
\echo A Bronze writer holds the lock. Bootstrap refused.
\quit 2
\endif
DO $$ BEGIN
 IF to_regclass('public.ingestion_runs') IS NOT NULL THEN
   IF EXISTS (SELECT FROM ingestion_runs WHERE status='RUNNING' OR recovery_required) THEN
     RAISE EXCEPTION 'Recover unresolved writers before bootstrap';
   END IF;
 END IF;
END $$;
"""
        + ddl
        + r"""
SELECT format('GRANT CONNECT ON DATABASE lakehouse_control TO %I',:'control_user') \gexec
SELECT format('GRANT USAGE ON SCHEMA public TO %I',:'control_user') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA public TO %I',:'control_user') \gexec
SELECT format('GRANT INSERT, UPDATE ON ingestion_batches,ingestion_runs,ingestion_run_tables TO %I',:'control_user') \gexec
SELECT format('GRANT EXECUTE ON FUNCTION publish_ingestion(UUID,UUID) TO %I',:'control_user') \gexec
SELECT format('GRANT EXECUTE ON FUNCTION init_ingestion_watermark(UUID,BOOLEAN) TO %I',:'control_user') \gexec
SELECT format('GRANT EXECUTE ON FUNCTION abandon_bronze_batch(UUID,JSONB) TO %I',:'control_user') \gexec
SELECT format('ALTER ROLE %I SET timezone TO %L',:'control_user','UTC') \gexec
SELECT 'CREATE ROLE lakehouse_control_reader NOLOGIN'
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lakehouse_control_reader') \gexec
GRANT CONNECT ON DATABASE lakehouse_control TO lakehouse_control_reader;
GRANT USAGE ON SCHEMA public TO lakehouse_control_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO lakehouse_control_reader;
"""
    )
    child = os.environ.copy()
    child.update({'INGEST_CONTROL_USER': user, 'INGEST_CONTROL_PASSWORD': password})
    command = COMPOSE + [
        'exec',
        '-T',
        '-e',
        'INGEST_CONTROL_USER',
        '-e',
        'INGEST_CONTROL_PASSWORD',
        'postgres',
        'sh',
        '-c',
        'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres',
    ]
    result = subprocess.run(command, cwd=ROOT, env=child, input=sql, text=True, capture_output=True)
    if result.returncode:
        # Never echo psql input (which can contain an expanded credential on errors).
        categories = re.findall(r'(?:ERROR|FATAL):[^\n]*', result.stderr)
        safe = '; '.join(x for x in categories if password not in x)[:500]
        raise RuntimeError('Bootstrap PostgreSQL thất bại. ' + safe)
    print(
        'Đã chuẩn bị lakehouse_control, sổ batch/run, watermark, quyền ứng dụng và role đọc.',
        flush=True,
    )
    return launch(services, ['source-init'], one_off=True)


def launch(services, args, one_off=False):
    env = services['spark-thrift-1']['environment']
    if not env.get('INGEST_CONTROL_PASSWORD'):
        raise RuntimeError('Chưa có credential control; chạy bootstrap --generate-password.')
    redact = secret_filter(services)
    child = os.environ.copy()
    names = (
        'INGEST_CONTROL_JDBC_URL',
        'INGEST_CONTROL_USER',
        'INGEST_CONTROL_PASSWORD',
        'ORACLE_JDBC_URL',
        'ORACLE_APP_USER',
        'ORACLE_APP_PASSWORD',
        'ICEBERG_CATALOG_USER',
        'ICEBERG_CATALOG_PASSWORD',
    )
    one_off = (
        one_off
        or bool(args and args[0] in ('verify-schema', 'verify-evolution', 'verify-incremental', 'scn-window'))
        or '--lab' in args
    )
    if one_off:
        # Schema preflight needs Oracle + control PostgreSQL, no persistent Spark daemon.
        command = COMPOSE + [
            'run',
            '--rm',
            '--no-deps',
            '-T',
            '--entrypoint',
            '/opt/spark/bin/spark-submit',
            '-e',
            'SPARK_CONF_DIR=/opt/spark/conf',
        ]
    else:
        command = COMPOSE + ['exec', '-T']
    for name in names:
        child[name] = str(env.get(name, ''))
        command += ['-e', name]
    command += ['spark-thrift-1']
    if not one_off:
        command += ['/opt/spark/bin/spark-submit']
    command += [
        '--master',
        'local[2]',
        '--driver-memory',
        '1g',
        '--conf',
        'spark.sql.shuffle.partitions=4',
    ]
    # Pass Iceberg catalog credentials explicitly as --conf so they reach the
    # JdbcCatalog regardless of env-var forwarding through the PowerShell/docker chain.
    catalog_user = str(env.get('ICEBERG_CATALOG_USER', ''))
    catalog_pass = str(env.get('ICEBERG_CATALOG_PASSWORD', ''))
    if catalog_user:
        command += ['--conf', f'spark.sql.catalog.iceberg.jdbc.user={catalog_user}']
    if catalog_pass:
        command += ['--conf', f'spark.sql.catalog.iceberg.jdbc.password={catalog_pass}']
    if one_off:
        command += [
            '--conf',
            'spark.eventLog.enabled=false',
            '--conf',
            'spark.ui.enabled=false',
            '--conf',
            'spark.sql.defaultCatalog=spark_catalog',
        ]
    command += ['/opt/lakehouse/jobs/ingest_olist.py', *args]
    directory = ROOT / 'tools/spark/logs/ingest'
    directory.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
    path = directory / (stamp + '.log')
    schema_err_path = directory / (stamp + '_schema_errors.jsonl')
    schema_err_count = 0
    with path.open('x', encoding='utf-8') as log:
        if hasattr(os, 'chmod'):
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
        proc = subprocess.Popen(
            command,
            cwd=ROOT,
            env=child,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        try:
            for line in proc.stdout:
                line = redact(line)
                log.write(line)
                log.flush()
                if line.startswith('{"at":'):
                    print(line, end='', flush=True)
                    try:
                        payload = json.loads(line)
                    except ValueError:
                        payload = None
                    if isinstance(payload, dict) and payload.get('event') in (
                        'schema_error_row',
                        'schema_errors_summary',
                    ):
                        with schema_err_path.open('a', encoding='utf-8') as err_log:
                            err_log.write(line)
                        if payload.get('event') == 'schema_error_row':
                            schema_err_count += 1
            code = proc.wait()
        except KeyboardInterrupt:
            # Do not assume terminating docker exec has killed the Spark writer.
            print(
                'Đã ngắt launcher; cần kiểm tra writer trong container trước khi recover.',
                file=sys.stderr,
            )
            raise
    if schema_err_count:
        print(
            f'Schema error log ({schema_err_count} rows): {schema_err_path}',
            flush=True,
        )
    print('Runtime log (local, không commit): ' + str(path), flush=True)
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        'mode',
        choices=(
            'bootstrap',
            'new',
            'incremental',
            'init-incremental',
            'retry',
            'status',
            'recover',
            'abandon-batch',
            'probe',
            'scn-window',
            'verify-control',
            'verify-source',
            'verify-schema',
            'verify-evolution',
            'verify-incremental',
        ),
    )
    parser.add_argument('--generate-password', action='store_true')
    parser.add_argument('--lab', action='store_true')
    parser.add_argument('--one-off', action='store_true')
    parser.add_argument('--migrate-current-state', action='store_true')
    parser.add_argument('--test-fail-after-schema', type=int, choices=range(1, 9))
    parser.add_argument('--batch-id')
    parser.add_argument('--lookback-scn', type=int)
    parser.add_argument('--at')
    parser.add_argument('--offset', default='+07:00')
    parser.add_argument('--baseline-id')
    parser.add_argument('--replace-baseline', action='store_true')
    parser.add_argument('--run-id')
    parser.add_argument('--confirm-writer-stopped', action='store_true')
    parser.add_argument('--reason', default='')
    parser.add_argument('--test-fail-after-table', type=int, choices=range(1, 9))
    parser.add_argument('--test-publish-ack-loss', action='store_true')
    parser.add_argument('--test-interrupt-after-table', type=int, choices=range(1, 9))
    args = parser.parse_args()

    if args.migrate_current_state and args.mode != 'new':
        parser.error('--migrate-current-state chỉ dùng với new')
    if args.mode in ('retry', 'abandon-batch') and not args.batch_id:
        parser.error(args.mode + ' cần --batch-id')
    if args.batch_id and args.mode not in ('new', 'incremental', 'retry', 'status', 'abandon-batch'):
        parser.error('--batch-id chỉ dùng với new/incremental/retry/status/abandon-batch')
    if args.lookback_scn is not None and args.mode != 'incremental':
        parser.error('--lookback-scn chỉ dùng với incremental')
    if args.mode == 'scn-window' and not args.at:
        parser.error('scn-window cần --at')
    if args.at and args.mode != 'scn-window':
        parser.error('--at chỉ dùng với scn-window')
    if args.mode == 'recover' and not args.run_id:
        parser.error('recover cần --run-id')
    if args.mode == 'init-incremental' and not args.baseline_id:
        parser.error('init-incremental cần --baseline-id')
    if (args.baseline_id or args.replace_baseline) and args.mode != 'init-incremental':
        parser.error('--baseline-id/--replace-baseline chỉ dùng với init-incremental')
    if (
        args.test_fail_after_schema
        or args.test_fail_after_table
        or args.test_publish_ack_loss
        or args.test_interrupt_after_table
    ) and args.mode not in ('new', 'incremental', 'retry'):
        parser.error('Fault injection chỉ dùng với new/incremental/retry')
    if args.mode == 'incremental' and (
        args.test_fail_after_schema or args.test_interrupt_after_table
    ):
        parser.error('Incremental hỗ trợ test-fail-after-table và test-publish-ack-loss')
    if args.generate_password and args.mode != 'bootstrap':
        parser.error('--generate-password chỉ dùng với bootstrap')
    if args.lab and args.mode not in ('new', 'incremental', 'retry', 'status', 'scn-window'):
        parser.error('--lab chỉ dùng với new/incremental/retry/status/scn-window')

    if args.batch_id:
        try:
            args.batch_id = str(uuid.UUID(args.batch_id))
        except ValueError:
            parser.error('--batch-id phải là UUID hợp lệ')
    if args.run_id:
        try:
            args.run_id = str(uuid.UUID(args.run_id))
        except ValueError:
            parser.error('--run-id phải là UUID hợp lệ')
    if args.baseline_id:
        try:
            args.baseline_id = str(uuid.UUID(args.baseline_id))
        except ValueError:
            parser.error('--baseline-id phải là UUID hợp lệ')

    redact = secret_filter()
    try:
        if args.generate_password:
            generate_local_secret()
        services = resolved_config()
        redact = secret_filter(services)
        if args.mode == 'bootstrap':
            return bootstrap(services)
        command = [args.mode]
        if args.lab:
            command += ['--lab']
        if args.migrate_current_state:
            command += ['--migrate-current-state']
        if args.test_fail_after_schema:
            command += ['--test-fail-after-schema', str(args.test_fail_after_schema)]
        if args.batch_id:
            command += ['--batch-id', args.batch_id]
        if args.lookback_scn is not None:
            command += ['--lookback-scn', str(args.lookback_scn)]
        if args.at:
            command += ['--at', args.at, '--offset', args.offset]
        if args.baseline_id:
            command += ['--baseline-id', args.baseline_id]
        if args.replace_baseline:
            command += ['--replace-baseline']
        if args.run_id:
            command += ['--run-id', args.run_id]
        if args.confirm_writer_stopped:
            command += ['--confirm-writer-stopped']
        if args.reason:
            command += ['--reason', args.reason]
        if args.test_fail_after_table:
            command += ['--test-fail-after-table', str(args.test_fail_after_table)]
        if args.test_publish_ack_loss:
            command += ['--test-publish-ack-loss']
        if args.test_interrupt_after_table:
            command += ['--test-interrupt-after-table', str(args.test_interrupt_after_table)]
        return launch(services, command, one_off=args.one_off)
    except Exception as exc:
        print('Lỗi: ' + redact(str(exc)), file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
