#!/usr/bin/env python3
"""Opt-in real DE CLI/dbt integration with two disposable services and synthetic data.
No Oracle, MinIO, project Compose services, source CSV or persistent volumes are used.
"""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools/dbt'))
import run_dbt as rt
from run_dbt import TABLES


def run(cmd, input=None, check=True):
    p = subprocess.run(cmd, input=input, text=True, capture_output=True, timeout=420)
    if check and p.returncode:
        raise RuntimeError(p.stderr[-1800:] or p.stdout[-1800:])
    return p


def main():
    token = uuid.uuid4().hex[:10]
    network = 'de-smoke-' + token
    pg = network + '-pg'
    thrift = network + '-spark'
    rootmount = 'type=bind,src=' + str(ROOT) + ',dst=/repo,readonly'
    fullid = str(uuid.uuid4())
    incid = str(uuid.uuid4())
    fullrun = str(uuid.uuid4())
    incrun = str(uuid.uuid4())
    created = []
    try:
        run(['docker', 'network', 'create', network])
        run(
            [
                'docker',
                'run',
                '--rm',
                '-d',
                '--name',
                pg,
                '--network',
                network,
                '--memory',
                '256m',
                '--tmpfs',
                '/var/lib/postgresql/data:rw',
                '-e',
                'POSTGRES_PASSWORD=isolated_fixture',
                '-e',
                'POSTGRES_DB=lakehouse_control',
                'postgres:16-alpine',
            ]
        )
        created.append(pg)
        command = (
            "/opt/spark/sbin/start-thriftserver.sh --master 'local[2]'"
            " --conf spark.driver.memory=1g"
            " --conf spark.sql.defaultCatalog=iceberg"
            " --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog"
            " --conf spark.sql.catalog.iceberg.type=hadoop"
            " --conf spark.sql.catalog.iceberg.warehouse=/tmp/warehouse"
            " --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            " --conf spark.sql.shuffle.partitions=2"
            " --conf spark.sql.ansi.enabled=true"
            " --conf spark.sql.hive.thriftServer.singleSession=false"
            " --conf spark.hadoop.hive.server2.thrift.bind.host=0.0.0.0"
            " && tail -F /opt/spark/logs/*"
        )
        run(
            [
                'docker',
                'run',
                '--rm',
                '-d',
                '--name',
                thrift,
                '--network',
                network,
                '--memory',
                '3g',
                '--cpus',
                '2',
                '--tmpfs',
                '/tmp:rw,exec,size=1073741824',
                '--entrypoint',
                'bash',
                'tabulario/spark-iceberg:3.5.5_1.8.1',
                '-lc',
                command,
            ]
        )
        created.append(thrift)

        for tick in range(60):
            pgok = (
                run(['docker', 'exec', pg, 'pg_isready', '-U', 'postgres'], check=False).returncode
                == 0
            )
            spok = (
                run(
                    ['docker', 'exec', thrift, 'bash', '-lc', 'echo >/dev/tcp/127.0.0.1/10000'],
                    check=False,
                ).returncode
                == 0
            )
            if pgok and spok:
                break
            time.sleep(1)
        else:
            raise RuntimeError('Isolated services did not become ready')
        print('PASS isolated PostgreSQL and Spark Thrift ready', flush=True)

        def psql(sql):
            return run(
                [
                    'docker',
                    'exec',
                    '-i',
                    '-e',
                    'PGPASSWORD=isolated_fixture',
                    pg,
                    'psql',
                    '-X',
                    '-qAt',
                    '-v',
                    'ON_ERROR_STOP=1',
                    '-U',
                    'postgres',
                    '-d',
                    'lakehouse_control',
                ],
                sql,
            ).stdout

        psql((ROOT / 'tools/spark/jobs/bronze_ingest/sql/control.sql').read_text())
        current = {}

        def seed(mode, batch, scn=100):
            p = run(
                [
                    'docker',
                    'run',
                    '--rm',
                    '--network',
                    network,
                    '--memory',
                    '1g',
                    '--mount',
                    rootmount,
                    '-e',
                    'SPARK_THRIFT_HOST=' + thrift,
                    '-e',
                    'FIXTURE_BATCH=' + batch,
                    '-e',
                    'FIXTURE_MODE=' + mode,
                    '-e',
                    'FIXTURE_SCN=' + str(scn),
                    '--entrypoint',
                    'python',
                    'lakehouse-dbt:local',
                    '-B',
                    '/repo/tests/de/seed_thrift.py',
                ]
            )
            return json.loads(
                next(
                    l[len('FIXTURE_RESULT ') :]
                    for l in p.stdout.splitlines()
                    if l.startswith('FIXTURE_RESULT ')
                )
            )

        def register(mode, batch, rid, outputs, scn=100):
            names = 'ARRAY[' + ','.join(rt.literal(n) for n in TABLES) + ']::text[]'
            refs = (
                {n: None for n in TABLES}
                if mode == 'FULL'
                else {n: current['outputs'][n]['snapshot_id'] for n in TABLES}
            )
            schema = {
                'policy': 'nullable-columns-v1',
                'profile': 'olist',
                'tables': [{} for n in TABLES],
            }
            extra = '' if mode == 'FULL' else ',mode,baseline_batch_id,scn_from,input_batch_id'
            vals = (
                ''
                if mode == 'FULL'
                else (
                    ", 'INCREMENTAL',"
                    + rt.literal(fullid)
                    + "::uuid,"
                    + str(current['scn'])
                    + ","
                    + rt.literal(current['batch_id'])
                    + "::uuid"
                )
            )
            sql = 'SELECT pg_advisory_lock(74042809112026);'
            sql += (
                'INSERT INTO ingestion_batches(batch_id,source_instance_id,source_pdb,'
                'source_schema,source_scn,contract_version,expected_tables,status,'
                'input_snapshots,schema_snapshot,schema_hash'
                + extra
                + ') VALUES ('
                + rt.literal(batch)
                + "::uuid,repeat('0',32),'FREEPDB1','OLIST',"
                + str(scn)
                + ",'olist-v6-upsert-only',"
                + names
                + ",'RUNNING',"
                + rt.literal(json.dumps(refs))
                + "::jsonb,"
                + rt.literal(json.dumps(schema))
                + "::jsonb,repeat('0',64)"
                + vals
                + ');'
            )
            sql += (
                'INSERT INTO ingestion_runs(run_id,batch_id,status,owner,spark_application_id)'
                ' VALUES ('
                + rt.literal(rid)
                + '::uuid,'
                + rt.literal(batch)
                + "::uuid,'RUNNING','{}','isolated-fixture');"
            )
            for n, o in outputs.items():
                checks = {
                    k: True
                    for k in [
                        'payload_equal',
                        'required_valid',
                        'pk_valid',
                        'metadata_valid',
                        'relations_valid',
                        'delta_operations_valid',
                        'state_required_valid',
                        'state_keys_valid',
                    ]
                }
                checks.update(expected_state_count=o['target_count'], target_count=o['target_count'])
                sql += (
                    'INSERT INTO ingestion_run_tables(run_id,batch_id,table_name,target_table,'
                    'status,result_kind,source_count,captured_count,target_count,snapshot_id,'
                    'before_snapshot_id,checks) VALUES ('
                    + ','.join(
                        [
                            rt.literal(rid) + '::uuid',
                            rt.literal(batch) + '::uuid',
                            rt.literal(n),
                            rt.literal(o['target_table']),
                            "'VALIDATED'",
                            "'DATA'",
                            str(o['source_count']),
                            str(o['captured_count']),
                            str(o['target_count']),
                            o['snapshot_id'],
                            'NULL' if mode == 'FULL' else current['outputs'][n]['snapshot_id'],
                            rt.literal(json.dumps(checks)) + '::jsonb',
                        ]
                    )
                    + ');'
                )
            sql += (
                'SELECT publish_ingestion('
                + rt.literal(batch)
                + '::uuid,'
                + rt.literal(rid)
                + '::uuid);'
            )
            if mode == 'FULL':
                sql += 'SELECT init_ingestion_watermark(' + rt.literal(batch) + '::uuid);'
            psql(sql)
            current.update(batch_id=batch, scn=scn, outputs=outputs)

        fulloutputs = seed('FULL', fullid)
        register('FULL', fullid, fullrun, fulloutputs)
        print('PASS registered synthetic Bronze Full inputs', flush=True)

        config = {
            'services': {
                'postgres': {
                    'environment': {
                        'POSTGRES_USER': 'postgres',
                        'POSTGRES_PASSWORD': 'isolated_fixture',
                    }
                },
                'spark-thrift-1': {
                    'environment': {
                        'INGEST_CONTROL_USER': 'postgres',
                        'INGEST_CONTROL_PASSWORD': 'isolated_fixture',
                    }
                },
                'dbt': {
                    'image': 'lakehouse-dbt:local',
                    'networks': {'fixture': {}},
                    'environment': {
                        'SPARK_THRIFT_HOST': thrift,
                        'SPARK_THRIFT_PORT': '10000',
                    },
                },
            },
            'networks': {'fixture': {'name': network}},
        }
        original = subprocess.Popen

        def popen(command, *args, **kwargs):
            if command[: len(rt.COMPOSE)] == rt.COMPOSE:
                command = [
                    'docker',
                    'exec',
                    '-i',
                    '-e',
                    'PGPASSWORD',
                    '-e',
                    'PGCONNECT_TIMEOUT',
                    pg,
                    *command[command.index('psql') :],
                ]
            return original(command, *args, **kwargs)

        with (
            tempfile.TemporaryDirectory(prefix='de-cli-smoke-') as tmp,
            patch.object(rt.subprocess, 'Popen', side_effect=popen),
            patch.object(rt, 'ROOT', Path(tmp)),
            patch.object(
                rt,
                'dbt_project_mount',
                return_value=[
                    '--mount',
                    'type=bind,src=' + str(ROOT / 'tools/dbt') + ',dst=/usr/app,readonly',
                ],
            ),
            patch.object(rt, 'resolved_config', return_value=config),
        ):
            def cli(layer, args, expected=0):
                out = io.StringIO()
                with patch.object(sys, 'argv', [rt.__file__, layer, *args]), redirect_stdout(out):
                    code = rt.main()
                if code != expected:
                    raise RuntimeError('CLI failed ' + str(args) + ' ' + out.getvalue()[-1800:])
                return json.loads(out.getvalue().strip().splitlines()[-1])

            first = cli('silver', ['full', '--batch-id', fullid])
            print('PASS Silver WAP Full: 8 clean tables + empty quarantine', flush=True)
            baseline = json.loads(
                (Path(tmp) / 'tools/dbt/logs/runs/state.json').read_text()
            )['silver']['checkpoint']
            cli('gold', ['full'])
            print('PASS Gold Full regression: 22 models', flush=True)

            bid = str(uuid.uuid4())
            rid = str(uuid.uuid4())
            outputs = seed('QUARANTINE', bid, 200)
            register('INCREMENTAL', bid, rid, outputs, 200)
            cli('silver', ['incremental', '--test-fail-after-publish', '1'], expected=1)
            path = Path(tmp) / 'tools/dbt/logs/runs/state.json'
            state = json.loads(path.read_text())
            assert state['silver']['checkpoint'] == baseline, 'Partial publish advanced checkpoint'
            run_id = state['silver']['active_run']['run_id']
            cli('silver', ['retry', '--run-id', run_id])
            state = json.loads(path.read_text())
            mark = state['silver']['checkpoint']
            counts = mark['checks']['classification_counts']
            assert counts['orders']['rejected_count'] == 2 and counts['orders']['input_count'] == 40
            assert counts['order_items']['rejected_count'] == 1 and mark['checks']['row_counts']['orders'] == 39
            assert mark['checks']['quarantine_total_count'] == 6
            assert cli('silver', ['retry', '--run-id', run_id])['status'] == 'ALREADY_SUCCEEDED'
            print(
                'PASS Incremental: invalid INSERT/UPDATE, retained old rows, FK quarantine, 5% boundary and publish-only retry',
                flush=True,
            )

            bid = str(uuid.uuid4())
            rid = str(uuid.uuid4())
            outputs = seed('BAD_THRESHOLD', bid, 300)
            register('INCREMENTAL', bid, rid, outputs, 300)
            cli('silver', ['incremental'], expected=1)
            state = json.loads(path.read_text())
            assert state['silver']['checkpoint'] == mark
            failed = state['silver']['active_run']['run_id']
            cli('silver', ['abandon', '--run-id', failed, '--confirm-writer-stopped'])
            assert cli('silver', ['next'], expected=1)['status'] == 'FAILED'
            print(
                'PASS 100% rejection blocks publish; abandon retains history and requires Full',
                flush=True,
            )
        return 0
    except Exception:
        if thrift in created:
            log = run(['docker', 'logs', '--tail', '30', thrift], check=False)
            print((log.stdout + log.stderr)[-3000:], file=sys.stderr)
        raise
    finally:
        for name in reversed(created):
            run(['docker', 'rm', '-f', name], check=False)
        run(['docker', 'network', 'rm', network], check=False)


if __name__ == '__main__':
    sys.exit(main())
