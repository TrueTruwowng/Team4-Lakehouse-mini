#!/usr/bin/env python3
"""Audit local Trino, MinIO, PostgreSQL and Airflow RBAC configuration."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip("\"'")
    return values


ENV = read_env(ROOT / ".env")


def compose(*args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "--project-directory",
        str(ROOT),
        "--profile",
        "airflow",
        "--profile",
        "oracle",
        "-f",
        str(ROOT / "docker-compose.yml"),
        *args,
    ]


def run(
    command: list[str], input_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        cwd=ROOT,
        input=input_text,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )


def require_running(service: str) -> bool:
    result = run(compose("ps", "--status", "running", "-q", service))
    if result.returncode or not result.stdout.strip():
        print(f"FAIL {service}: service is not running")
        return False
    return True


def check_trino() -> bool:
    ok = True
    if not require_running("trino"):
        return False

    users = (
        ("trino_admin", ENV.get("TRINO_ADMIN_PASSWORD", "")),
        ("trino_analyst", ENV.get("TRINO_ANALYST_PASSWORD", "")),
        ("trino_pipeline", ENV.get("TRINO_PIPELINE_PASSWORD", "")),
        ("prometheus", ENV.get("TRINO_PROMETHEUS_PASSWORD", "")),
    )

    for username, password in users:
        if not password:
            print(f"FAIL Trino {username}: missing password")
            ok = False
            continue
        command = compose(
            "exec",
            "-T",
            "trino",
            "trino",
            "--server",
            "https://localhost:8443",
            "--user",
            username,
            "--password",
            "--insecure",
            "--execute",
            "SELECT 1",
        )
        result = run(command, password + "\n")
        if result.returncode:
            print(f"FAIL Trino {username}: login/query failed")
            ok = False
        else:
            print(f"PASS Trino {username}: login and SELECT 1")

    analyst_password = ENV.get("TRINO_ANALYST_PASSWORD", "")
    if analyst_password:
        schema = "rbac_probe_" + os.urandom(4).hex()
        command = compose(
            "exec",
            "-T",
            "trino",
            "trino",
            "--server",
            "https://localhost:8443",
            "--user",
            "trino_analyst",
            "--password",
            "--insecure",
            "--execute",
            f"CREATE SCHEMA iceberg.{schema}",
        )
        result = run(command, analyst_password + "\n")
        if result.returncode:
            print("PASS Trino trino_analyst: CREATE SCHEMA denied")
        else:
            print("FAIL Trino trino_analyst: CREATE SCHEMA unexpectedly allowed")
            ok = False

    return ok


def check_postgres() -> bool:
    ok = True
    if not require_running("postgres"):
        return False

    tls_sql = "SHOW ssl;"
    tls_result = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={ENV.get('POSTGRES_ADMIN_PASSWORD', '')}",
            "postgres",
            "psql",
            "-X",
            "-tAc",
            tls_sql,
            "-U",
            ENV.get("POSTGRES_ADMIN_USER", ""),
            "-d",
            "postgres",
        )
    )
    if tls_result.returncode or tls_result.stdout.strip() != "on":
        print("FAIL PostgreSQL: TLS is not enabled")
        ok = False
    else:
        print("PASS PostgreSQL: TLS enabled")

    ssl_sessions_sql = """
SELECT count(*)
FROM pg_stat_ssl s
JOIN pg_stat_activity a USING (pid)
WHERE a.usename='iceberg_app' AND s.ssl=true;
"""
    ssl_sessions = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={ENV.get('POSTGRES_ADMIN_PASSWORD', '')}",
            "postgres",
            "psql",
            "-X",
            "-tAc",
            ssl_sessions_sql,
            "-U",
            ENV.get("POSTGRES_ADMIN_USER", ""),
            "-d",
            "postgres",
        )
    )
    if ssl_sessions.returncode:
        print("FAIL PostgreSQL: cannot inspect active TLS sessions")
        ok = False
    elif int(ssl_sessions.stdout.strip() or "0") == 0:
        print("WARN PostgreSQL: no active iceberg_app TLS session detected")
    else:
        print(
            "PASS PostgreSQL: "
            + ssl_sessions.stdout.strip()
            + " active iceberg_app TLS session(s)"
        )

    admin_user = ENV.get("POSTGRES_ADMIN_USER", "")
    admin_password = ENV.get("POSTGRES_ADMIN_PASSWORD", "")
    if not admin_user or not admin_password:
        print("FAIL PostgreSQL: admin credentials missing")
        return False

    sql = """
SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolreplication
FROM pg_roles
WHERE rolname IN ('iceberg_app','iceberg','airflow_svc','olist_ingest','lakehouse_control_reader')
ORDER BY rolname;
"""
    result = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={admin_password}",
            "postgres",
            "psql",
            "-X",
            "-tAc",
            sql,
            "-U",
            admin_user,
            "-d",
            "postgres",
        )
    )
    if result.returncode:
        print("FAIL PostgreSQL: cannot inspect roles")
        return False

    rows = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    found = {line.split("|", 1)[0].strip() for line in rows}
    required = {
        "iceberg_app",
        "airflow_svc",
        "olist_ingest",
        "lakehouse_control_reader",
    }
    missing = required - found
    if missing:
        print("FAIL PostgreSQL: missing roles: " + ", ".join(sorted(missing)))
        ok = False
    else:
        print("PASS PostgreSQL: application/control roles exist")

    for line in rows:
        fields = [field.strip() for field in line.split("|")]
        if len(fields) == 5 and fields[0] in required:
            superuser = fields[1] == "t"
            if fields[0] == "iceberg_app" and superuser:
                print(
                    "FAIL PostgreSQL iceberg_app: superuser privilege unexpectedly enabled"
                )
                ok = False
            elif fields[0] != "iceberg_app" and fields[0] != "iceberg" and superuser:
                print(
                    f"FAIL PostgreSQL {fields[0]}: superuser privilege unexpectedly enabled"
                )
                ok = False

    catalog_user = ENV.get("ICEBERG_CATALOG_USER", "")
    catalog_password = ENV.get("ICEBERG_CATALOG_PASSWORD", "")
    if catalog_user and catalog_password:
        login = run(
            compose(
                "exec",
                "-T",
                "-e",
                f"PGPASSWORD={catalog_password}",
                "postgres",
                "psql",
                "-X",
                "-tAc",
                "SELECT 1",
                "-U",
                catalog_user,
                "-d",
                "iceberg",
            )
        )
        if login.returncode or login.stdout.strip() != "1":
            print("FAIL PostgreSQL iceberg_app: catalog login/query failed")
            ok = False
        else:
            print("PASS PostgreSQL iceberg_app: catalog login and SELECT 1")

    ownership_sql = """
SELECT tablename, tableowner
FROM pg_tables
WHERE schemaname='public'
  AND tablename IN ('iceberg_tables','iceberg_namespace_properties')
ORDER BY tablename;
"""
    ownership = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={admin_password}",
            "postgres",
            "psql",
            "-X",
            "-tA",
            "-F",
            "|",
            ownership_sql,
            "-U",
            admin_user,
            "-d",
            "iceberg",
        )
    )
    if ownership.returncode:
        print("FAIL PostgreSQL: cannot inspect Iceberg catalog table ownership")
        ok = False
    else:
        owners = {
            line.split("|", 1)[0].strip(): line.split("|", 1)[1].strip()
            for line in ownership.stdout.splitlines()
            if "|" in line
        }
        wrong = {
            table: owner
            for table, owner in owners.items()
            if owner != catalog_user
        }
        if wrong:
            print(
                "WARN PostgreSQL catalog table ownership differs from "
                + catalog_user
                + ": "
                + ", ".join(f"{table}={owner}" for table, owner in wrong.items())
            )
        elif catalog_user:
            print("PASS PostgreSQL catalog tables: owned by " + catalog_user)

    legacy_sql = """
SELECT rolsuper, rolcanlogin, rolcreatedb, rolcreaterole, rolreplication
FROM pg_roles WHERE rolname='iceberg';
"""
    legacy = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={admin_password}",
            "postgres",
            "psql",
            "-X",
            "-tA",
            "-F",
            "|",
            legacy_sql,
            "-U",
            admin_user,
            "-d",
            "postgres",
        )
    )
    if not legacy.returncode and legacy.stdout.strip():
        fields = [field.strip() for field in legacy.stdout.strip().split("|")]
        if fields and fields[0] == "t":
            print(
                "WARN PostgreSQL iceberg: legacy role remains superuser-capable; "
                "removal deferred"
            )
        else:
            print("INFO PostgreSQL iceberg: legacy role remains; removal deferred")

    active_app_sql = """
SELECT count(*)
FROM pg_stat_activity
WHERE usename IN ('iceberg','iceberg_app')
  AND pid <> pg_backend_pid()
  AND backend_type='client backend'
  AND datname='iceberg';
"""
    active_app = run(
        compose(
            "exec",
            "-T",
            "-e",
            f"PGPASSWORD={admin_password}",
            "postgres",
            "psql",
            "-X",
            "-tAc",
            active_app_sql,
            "-U",
            admin_user,
            "-d",
            "postgres",
        )
    )
    if not active_app.returncode:
        print(
            "INFO PostgreSQL Iceberg catalog sessions: "
            + active_app.stdout.strip()
        )
    return ok


def check_minio() -> bool:
    ok = True
    if not require_running("minio"):
        return False

    root_user = ENV.get("MINIO_ROOT_USER", "")
    root_password = ENV.get("MINIO_ROOT_PASSWORD", "")
    readonly_user = ENV.get("MINIO_READONLY_ACCESS_KEY", "")
    readonly_password = ENV.get("MINIO_READONLY_SECRET_KEY", "")
    writer_user = ENV.get("MINIO_READWRITE_ACCESS_KEY", "")
    writer_password = ENV.get("MINIO_READWRITE_SECRET_KEY", "")
    if not all(
        (
            root_user,
            root_password,
            readonly_user,
            readonly_password,
            writer_user,
            writer_password,
        )
    ):
        print("FAIL MinIO: required credentials missing")
        return False

    script = (
        'export MC_INSECURE=1; mc alias set local https://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; '
        'mc admin user info local "$MINIO_READONLY_ACCESS_KEY" >/dev/null && '
        'mc admin user info local "$MINIO_READWRITE_ACCESS_KEY" >/dev/null'
    )
    result = run(
        compose(
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "/bin/sh",
            "-e",
            f"MINIO_ROOT_USER={root_user}",
            "-e",
            f"MINIO_ROOT_PASSWORD={root_password}",
            "-e",
            f"MINIO_READONLY_ACCESS_KEY={readonly_user}",
            "-e",
            f"MINIO_READWRITE_ACCESS_KEY={writer_user}",
            "minio-init",
            "-c",
            script,
        )
    )
    if result.returncode:
        print("FAIL MinIO: reader/writer account inspection failed")
        ok = False
    else:
        print("PASS MinIO: reader/writer accounts exist")

    return ok


def check_airflow() -> bool:
    if not require_running("airflow-apiserver"):
        return False
    username = ENV.get("AIRFLOW_ADMIN_USERNAME", "")
    if not username:
        print("FAIL Airflow: AIRFLOW_ADMIN_USERNAME missing")
        return False

    result = run(
        compose(
            "exec",
            "-T",
            "airflow-apiserver",
            "airflow",
            "users",
            "list",
        )
    )
    if result.returncode:
        print("FAIL Airflow: cannot list users")
        return False
    if username not in result.stdout:
        print(f"FAIL Airflow: user {username} missing")
        return False
    print(f"PASS Airflow: user {username} exists")
    return True


def check_vault() -> bool:
    ok = True
    if not require_running("vault"):
        return False

    status = run(
        compose(
            "exec",
            "-T",
            "-e",
            "VAULT_ADDR=https://vault-tls-proxy:8443",
            "VAULT_CACERT=/vault/tls/ca.crt",
            "-e",
            "VAULT_SKIP_VERIFY=true",
            "vault",
            "vault",
            "status",
            "-format=json",
        )
    )
    if status.returncode:
        print("FAIL Vault: status check failed")
        return False
    try:
        status_data = json.loads(status.stdout)
    except json.JSONDecodeError:
        print("FAIL Vault: invalid status response")
        return False
    if status_data.get("sealed"):
        print("FAIL Vault: server is sealed")
        ok = False
    else:
        print("PASS Vault: server is initialized and unsealed")

    approle = run(
        compose(
            "exec",
            "-T",
            "-e",
            "VAULT_ADDR=https://vault-tls-proxy:8443",
            "VAULT_CACERT=/vault/tls/ca.crt",
            "-e",
            "VAULT_SKIP_VERIFY=true",
            "vault",
            "sh",
            "-c",
            'role_id="$(cat /runtime-vault/lakehouse-app.role-id)"; '
            'secret_id="$(cat /runtime-vault/lakehouse-app.secret-id)"; '
            'token="$(vault write -field=token auth/approle/login '
            'role_id="$role_id" secret_id="$secret_id")"; '
            'export VAULT_TOKEN="$token"; '
            'vault kv get -field=POSTGRES_ADMIN_PASSWORD lakehouse/postgres >/dev/null && '
            'vault read database/creds/iceberg_app_dynamic >/dev/null',
        )
    )
    if approle.returncode:
        print("FAIL Vault: AppRole static or dynamic credential access failed")
        ok = False
    else:
        print("PASS Vault: AppRole static secret and dynamic PostgreSQL credential access")

    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--component",
        choices=("all", "trino", "postgres", "minio", "airflow", "vault"),
        default="all",
    )
    args = parser.parse_args()

    checks = {
        "trino": check_trino,
        "postgres": check_postgres,
        "minio": check_minio,
        "airflow": check_airflow,
        "vault": check_vault,
    }
    selected = (
        checks if args.component == "all" else {args.component: checks[args.component]}
    )
    ok = True
    for name, check in selected.items():
        print(f"\n[{name}]")
        ok = check() and ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
