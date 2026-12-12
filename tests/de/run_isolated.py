#!/usr/bin/env python3
"""Optional Docker checks isolated from the project stack; no network or named volumes."""
import argparse
from collections import deque
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def command(suite):
    mount = ['--mount', 'type=bind,src=' + str(ROOT) + ',dst=/repo,readonly']
    base = ['docker', 'run', '--rm', '--network', 'none']
    if suite == 'permissions':
        return base + [
            '--read-only',
            '--tmpfs',
            '/tmp:rw,size=268435456',
            '--user',
            '0:0',
            *mount,
            '--mount',
            'type=bind,src=' + str(ROOT / 'tools/dbt') + ',dst=/usr/app,readonly',
            '--entrypoint',
            'python',
            'lakehouse-dbt:local',
            '-B',
            '/repo/tests/de/permissions_smoke.py',
        ]
    if suite == 'spark':
        return base + [
            '--memory',
            '3g',
            '--cpus',
            '2',
            '--tmpfs',
            '/tmp:rw,exec,size=1610612736',
            *mount,
            '-e',
            'SPARK_LOCAL_IP=127.0.0.1',
            '--entrypoint',
            'python',
            'tabulario/spark-iceberg:3.5.5_1.8.1',
            '-B',
            '/repo/tests/de/spark_smoke.py',
        ]
    if suite == 'postgres':
        return base + [
            '--read-only',
            '--tmpfs',
            '/tmp:rw,size=268435456',
            '--user',
            'postgres',
            *mount,
            '--entrypoint',
            'sh',
            'postgres:16-alpine',
            '-c',
            (
                "initdb -D /tmp/pgdata -A trust >/tmp/init.log"
                " && pg_ctl -D /tmp/pgdata -l /tmp/pg.log"
                " -o \"-k /tmp -c listen_addresses=''\" start >/dev/null"
                " && psql -h /tmp -U postgres -v ON_ERROR_STOP=1"
                " -f /repo/tools/spark/jobs/bronze_ingest/sql/control.sql"
                " -f /repo/tests/de/control_fixture.sql"
            ),
        ]
    return base + [
        '--read-only',
        '--tmpfs',
        '/tmp:rw,size=268435456',
        '--workdir',
        '/tmp',
        '--mount',
        'type=bind,src=' + str(ROOT / 'tools/dbt') + ',dst=/usr/app,readonly',
        '-e',
        'DBT_LOG_PATH=/tmp/dbt-logs',
        '-e',
        'DBT_TARGET_PATH=/tmp/dbt-target',
        '-e',
        'DBT_SEND_ANONYMOUS_USAGE_STATS=false',
        '-e',
        'DO_NOT_TRACK=1',
        '--entrypoint',
        'dbt',
        'lakehouse-dbt:local',
        'parse',
        '--no-partial-parse',
        '--project-dir',
        '/usr/app',
        '--profiles-dir',
        '/usr/app',
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('suite', choices=['dbt', 'postgres', 'spark', 'permissions'])
    args = parser.parse_args()
    tail = deque(maxlen=200)
    proc = subprocess.Popen(
        command(args.suite),
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        for line in proc.stdout:
            tail.append(line)
            if args.suite != 'spark' or line.startswith(('PASS', 'BUILT', 'Traceback')):
                print(line.rstrip(), flush=True)
        result = proc.wait()
        if result and args.suite == 'spark':
            print(''.join(tail), file=sys.stderr)
        print(args.suite.upper() + '_EXIT', result)
        return result
    finally:
        proc.stdout.close()


if __name__ == '__main__':
    sys.exit(main())
