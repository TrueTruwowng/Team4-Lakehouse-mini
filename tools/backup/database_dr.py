#!/usr/bin/env python3
"""Database backup, verification, retention and restore for PostgreSQL and Oracle."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Iterable


def read_env(path: Path) -> dict[str, str]:
    """Read simple KEY=value settings without printing or returning secret values."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


ROOT = Path(__file__).resolve().parents[2]
ENV = read_env(ROOT / ".env")
# BACKUP_DIR may be relative to the repository or absolute on the host.
configured_backup_dir = Path(ENV.get("BACKUP_DIR", "./backups"))
BACKUP_ROOT = (
    configured_backup_dir
    if configured_backup_dir.is_absolute()
    else ROOT / configured_backup_dir
)
POSTGRES_DIR = BACKUP_ROOT / "postgres"
ORACLE_DIR = BACKUP_ROOT / "oracle"
MINIO_DIR = BACKUP_ROOT / "minio"
RECOVERY_DIR = BACKUP_ROOT / "recovery"
MANIFEST_NAME = "manifest.json"


def utc_stamp() -> str:
    """Create a sortable UTC timestamp for an isolated backup run directory."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def compose_command(*args: str) -> list[str]:
    """Build a Docker Compose command against this repository's compose project."""
    return [
        "docker",
        "compose",
        "--project-directory",
        str(ROOT),
        "-f",
        str(ROOT / "docker-compose.yml"),
        *args,
    ]


def run(
    command: list[str],
    *,
    input_bytes: bytes | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    """Run a host process without a shell and capture stdout/stderr safely."""
    child_env = os.environ.copy()
    if env:
        child_env.update(env)
    return subprocess.run(
        command,
        cwd=ROOT,
        env=child_env,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def compose_exec(
    service: str,
    args: Iterable[str],
    *,
    input_bytes: bytes | None = None,
    env: dict[str, str] | None = None,
    user: str | None = None,
) -> subprocess.CompletedProcess[bytes]:
    """Run a command inside one Compose service, optionally with env and user overrides."""
    command = compose_command("exec", "-T")
    if user:
        command += ["-u", user]
    if env:
        for key, value in env.items():
            command += ["-e", f"{key}={value}"]
    command += [service, *args]
    return run(command, input_bytes=input_bytes)


def fail(message: str) -> None:
    """Print a short operator-facing error and stop with a non-zero status."""
    print(f"ERROR: {message}", file=sys.stderr)
    raise SystemExit(1)


def sha256(path: Path) -> str:
    """Calculate a file checksum for manifest integrity and restore audit trails."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, value: dict) -> None:
    """Write a human-readable JSON manifest beside a database backup."""
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def safe_output(result: subprocess.CompletedProcess[bytes]) -> str:
    """Return a bounded, readable process error without dumping binary output."""
    text = result.stderr.decode("utf-8", "replace").strip()
    if not text:
        text = result.stdout.decode("utf-8", "replace").strip()
    return "\n".join(line for line in text.splitlines() if line)[:4000]


def require_running_service(service: str) -> None:
    """Refuse backup/restore if the target Docker Compose service is stopped."""
    result = run(compose_command("ps", "--status", "running", "-q", service))
    if result.returncode or not result.stdout.strip():
        fail(f"Service '{service}' is not running.")


def require_no_active_pipeline_writers() -> list[str]:
    """Stop a coordinated backup if a Bronze, Silver or Gold writer is active."""
    result = run(
        compose_command(
            "ps",
            "--status",
            "running",
            "--format",
            "json",
        )
    )
    if result.returncode:
        fail("Cannot inspect active Docker writers: " + safe_output(result))

    import json as json_module

    active = []
    for line in result.stdout.decode("utf-8", "replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json_module.loads(line)
        except json.JSONDecodeError:
            continue
        name = str(row.get("Name") or row.get("Service") or "")
        if any(
            marker in name
            for marker in (
                "lakehouse-dbt-run",
                "lakehouse-silver-run",
                "lakehouse-gold-run",
                "lakehouse-spark-thrift-1-run",
                "lakehouse-gold-run",
            )
        ):
            active.append(name)
    if active:
        fail(
            "Active pipeline writers detected: "
            + ", ".join(sorted(set(active)))
            + ". Stop them before a coordinated backup."
        )
    return active


def capture_oracle_scn() -> str | None:
    """Read the Oracle system change number without changing source data."""
    if run(compose_command("ps", "--status", "running", "-q", "oracle")).returncode:
        return None
    sql = (
        "ALTER SESSION SET CONTAINER=FREEPDB1;\n"
        "SELECT SYS.DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER AS scn FROM dual;\n"
        "EXIT;\n"
    )
    result = compose_exec(
        "oracle",
        ["sqlplus", "-s", "/", "as", "sysdba"],
        input_bytes=sql.encode("utf-8"),
    )
    if result.returncode:
        fail("Cannot capture Oracle SCN: " + safe_output(result))
    output = result.stdout.decode("utf-8", "replace")
    import re as re_module

    values = re_module.findall(r"\b\d{5,20}\b", output)
    return values[-1] if values else None


def capture_control_state(postgres_user: str, postgres_password: str) -> dict:
    """Capture Bronze, Silver and Gold publication state for the recovery record."""
    if not postgres_user or not postgres_password:
        fail("PostgreSQL credentials are required to capture control state.")
    sql = (
        "SELECT coalesce(json_agg(row_to_json(q)),'[]'::json)::text "
        "FROM ("
        "SELECT source_profile,baseline_batch_id::text,last_batch_id::text,"
        "current_scn::text,last_run_id::text,rule_version,"
        "created_at::text,updated_at::text "
        "FROM public.silver_watermarks ORDER BY source_profile"
        ") q"
    )
    silver = compose_exec(
        "postgres",
        [
            "psql",
            "-X",
            "-tAc",
            sql,
            "-U",
            postgres_user,
            "-d",
            "lakehouse_control",
        ],
        env={"PGPASSWORD": postgres_password},
    )
    if silver.returncode:
        fail("Cannot capture Silver control state: " + safe_output(silver))

    sql = (
        "SELECT coalesce(json_agg(row_to_json(q)),'[]'::json)::text "
        "FROM ("
        "SELECT source_profile,baseline_batch_id::text,last_batch_id::text,"
        "current_scn::text"
        " FROM public.ingestion_watermarks ORDER BY source_profile"
        ") q"
    )
    bronze = compose_exec(
        "postgres",
        [
            "psql",
            "-X",
            "-tAc",
            sql,
            "-U",
            postgres_user,
            "-d",
            "lakehouse_control",
        ],
        env={"PGPASSWORD": postgres_password},
    )
    if bronze.returncode:
        fail("Cannot capture Bronze control state: " + safe_output(bronze))

    sql = (
        "SELECT coalesce(json_agg(row_to_json(q)),'[]'::json)::text "
        "FROM ("
        "SELECT gold_run_id::text,silver_run_id::text,source_scn::text,"
        "status,gold_snapshot_ids,started_at::text,finished_at::text "
        "FROM public.gold_runs ORDER BY started_at DESC LIMIT 10"
        ") q"
    )
    gold = compose_exec(
        "postgres",
        [
            "psql",
            "-X",
            "-tAc",
            sql,
            "-U",
            postgres_user,
            "-d",
            "lakehouse_control",
        ],
        env={"PGPASSWORD": postgres_password},
    )
    if gold.returncode:
        fail("Cannot capture Gold control state: " + safe_output(gold))

    def parse_json_output(result: subprocess.CompletedProcess[bytes]) -> list:
        text = result.stdout.decode("utf-8", "replace").strip()
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            fail("Control state is not valid JSON.")
        return value if isinstance(value, list) else []

    return {
        "bronze": parse_json_output(bronze),
        "silver": parse_json_output(silver),
        "gold": parse_json_output(gold),
    }


def existing_postgres_databases(
    postgres_user: str, postgres_password: str
) -> list[str]:
    """Discover only the PostgreSQL databases supported by this project."""
    result = compose_exec(
        "postgres",
        [
            "psql",
            "-X",
            "-tAc",
            "SELECT datname FROM pg_database "
            "WHERE datname IN ('iceberg','lakehouse_control','airflow') "
            "AND datallowconn ORDER BY datname",
            "-U",
            postgres_user,
            "-d",
            "postgres",
        ],
        env={"PGPASSWORD": postgres_password},
    )
    if result.returncode:
        fail("Cannot query PostgreSQL databases: " + safe_output(result))
    return [
        line.strip()
        for line in result.stdout.decode("utf-8", "replace").splitlines()
        if line.strip()
    ]


def backup_postgres(retention_days: int, stamp: str | None = None) -> dict:
    """Create, verify, checksum and manifest custom-format PostgreSQL archives."""
    postgres_user = ENV.get("POSTGRES_ADMIN_USER", "")
    postgres_password = ENV.get("POSTGRES_ADMIN_PASSWORD", "")
    if not postgres_user or not postgres_password:
        fail("POSTGRES_ADMIN_USER and POSTGRES_ADMIN_PASSWORD are required in .env.")

    require_running_service("postgres")
    databases = existing_postgres_databases(postgres_user, postgres_password)
    if not databases:
        fail("No supported PostgreSQL databases are available.")

    stamp = stamp or utc_stamp()
    run_dir = POSTGRES_DIR / stamp
    run_dir.mkdir(parents=True, exist_ok=False)
    components = {}

    try:
        for database in databases:
            archive = run_dir / f"{database}.dump"
            # pg_dump writes inside the container; copy the file to the host afterward.
            container_archive = f"/tmp/{database}_{stamp}.dump"
            result = compose_exec(
                "postgres",
                [
                    "pg_dump",
                    "--format=custom",
                    "--no-owner",
                    "--no-acl",
                    "--dbname",
                    database,
                    "--username",
                    postgres_user,
                    "--file",
                    container_archive,
                ],
                env={"PGPASSWORD": postgres_password},
            )
            if result.returncode:
                fail(f"PostgreSQL dump failed for '{database}': " + safe_output(result))
            archive_result = compose_exec(
                "postgres",
                ["cat", container_archive],
            )
            if archive_result.returncode:
                fail(
                    f"Cannot copy PostgreSQL dump for '{database}' "
                    "from the container."
                )
            archive.write_bytes(archive_result.stdout)
            compose_exec(
                "postgres",
                ["rm", "-f", container_archive],
            )
            if not archive.stat().st_size:
                fail(f"PostgreSQL archive is empty: {archive}")

            # pg_restore --list validates archive structure without changing a database.
            with archive.open("rb") as stream:
                list_result = compose_exec(
                    "postgres",
                    ["pg_restore", "--list", "-"],
                    input_bytes=stream.read(),
                )
            if list_result.returncode:
                fail(f"PostgreSQL archive verification failed for '{database}'.")

            components[database] = {
                # The manifest is the audit record for one verified archive.
                "file": archive.name,
                "size_bytes": archive.stat().st_size,
                "sha256": sha256(archive),
                "verified": True,
            }
    finally:
        # Retention is applied only after the run directory exists.
        prune_directories(POSTGRES_DIR, retention_days)

    manifest = {
        "kind": "postgres",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "databases": components,
    }
    write_json(run_dir / MANIFEST_NAME, manifest)
    print(f"PostgreSQL backup created: {run_dir}")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


def prune_directories(parent: Path, retention_days: int) -> list[str]:
    """Remove backup run directories older than the configured retention period."""
    if retention_days < 1:
        return []
    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
    removed = []
    if not parent.exists():
        return removed
    for entry in parent.iterdir():
        if not entry.is_dir():
            continue
        changed = datetime.fromtimestamp(entry.stat().st_mtime, timezone.utc)
        if changed < cutoff:
            shutil.rmtree(entry)
            removed.append(str(entry.relative_to(ROOT)))
    return removed


def oracle_create_directory(run_dir: Path) -> None:
    """Prepare a host/container Data Pump directory and Oracle directory object."""
    container_dir = f"/opt/oracle/backup/{run_dir.name}"
    result = compose_exec(
        "oracle",
        [
            "bash",
            "-lc",
            f"mkdir -p {container_dir}; chmod 0777 {container_dir}",
        ],
        user="0:0",
    )
    if result.returncode:
        fail("Cannot prepare Oracle Data Pump directory: " + safe_output(result))

    sql = (
        "ALTER SESSION SET CONTAINER=FREEPDB1;\n"
        f"CREATE OR REPLACE DIRECTORY LAKEHOUSE_BACKUP AS '{container_dir}';\n"
        "GRANT READ, WRITE ON DIRECTORY LAKEHOUSE_BACKUP TO OLIST;\n"
        "EXIT;\n"
    )
    result = compose_exec(
        "oracle",
        ["sqlplus", "-s", "/", "as", "sysdba"],
        input_bytes=sql.encode("utf-8"),
    )
    if result.returncode:
        fail("Cannot configure Oracle Data Pump directory: " + safe_output(result))


def backup_oracle(retention_days: int, stamp: str | None = None) -> dict:
    """Export the OLIST schema and verify the dump before recording success."""
    require_running_service("oracle")
    if not ENV.get("ORACLE_APP_PASSWORD"):
        fail("ORACLE_APP_PASSWORD is required in .env.")
    stamp = stamp or utc_stamp()
    run_dir = ORACLE_DIR / stamp
    run_dir.mkdir(parents=True, exist_ok=False)
    dump_name = f"{stamp}_olist.dmp"
    log_name = f"{stamp}_olist.log"

    oracle_create_directory(run_dir)
    # Data Pump receives the dump/log names and writes them through a bind mount.
    export_command = (
        'expdp "$APP_USER/$APP_USER_PASSWORD@//localhost:1521/FREEPDB1" '
        "SCHEMAS=OLIST "
        "DIRECTORY=LAKEHOUSE_BACKUP "
        f"DUMPFILE={dump_name} "
        f"LOGFILE={log_name} "
        "REUSE_DUMPFILES=Y"
    )
    result = compose_exec(
        "oracle",
        ["bash", "-lc", export_command],
        env={
            "APP_USER": ENV.get("ORACLE_APP_USER", "olist"),
            "APP_USER_PASSWORD": ENV.get("ORACLE_APP_PASSWORD", ""),
        },
    )
    if result.returncode:
        fail("Oracle Data Pump export failed: " + safe_output(result))

    host_dump = run_dir / dump_name
    host_log = run_dir / log_name
    dump_check = compose_exec(
        "oracle",
        ["test", "-s", f"/opt/oracle/backup/{stamp}/{dump_name}"],
    )
    log_check = compose_exec(
        "oracle",
        ["cat", f"/opt/oracle/backup/{stamp}/{log_name}"],
    )
    if dump_check.returncode or log_check.returncode:
        fail("Oracle Data Pump artifacts could not be verified.")

    host_dump_data = run(
        compose_command(
            "exec",
            "-T",
            "oracle",
            "cat",
            f"/opt/oracle/backup/{stamp}/{dump_name}",
        )
    )
    if host_dump_data.returncode:
        fail(
            "Cannot copy Oracle dump metadata to the host: "
            + safe_output(host_dump_data)
        )
    host_dump.write_bytes(host_dump_data.stdout)
    host_log.write_bytes(log_check.stdout)

    # SQLFILE generation proves that the dump can be read without importing data.
    verify_name = f"{stamp}_verify.sql"
    verify_log = f"{stamp}_verify.log"
    verify_command = (
        'impdp "$APP_USER/$APP_USER_PASSWORD@//localhost:1521/FREEPDB1" '
        "DIRECTORY=LAKEHOUSE_BACKUP "
        f"DUMPFILE={dump_name} "
        f"LOGFILE={verify_log} "
        f"SQLFILE={verify_name}"
    )
    verify_result = compose_exec(
        "oracle",
        ["bash", "-lc", verify_command],
        env={
            "APP_USER": ENV.get("ORACLE_APP_USER", "olist"),
            "APP_USER_PASSWORD": ENV.get("ORACLE_APP_PASSWORD", ""),
        },
    )
    if verify_result.returncode:
        fail("Oracle Data Pump verification failed: " + safe_output(verify_result))
    host_verify = run(
        compose_command(
            "exec",
            "-T",
            "oracle",
            "cat",
            f"/opt/oracle/backup/{stamp}/{verify_log}",
        )
    )
    if host_verify.returncode:
        fail("Cannot read Oracle verification log.")
    (run_dir / verify_log).write_bytes(host_verify.stdout)

    manifest = {
        "kind": "oracle",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "schema": "OLIST",
        "container_directory": f"/opt/oracle/backup/{stamp}",
        "components": {
            "dump": {
                "file": dump_name,
                "size_bytes": host_dump.stat().st_size,
                "sha256": sha256(host_dump),
                "verified": True,
            },
            "log": {"file": log_name},
            "verification_log": {"file": verify_log},
        },
    }
    write_json(run_dir / MANIFEST_NAME, manifest)
    prune_directories(ORACLE_DIR, retention_days)
    print(f"Oracle backup created: {run_dir}")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


def directory_inventory(directory: Path) -> tuple[int, int]:
    """Count mirrored files and total bytes on the host backup filesystem."""
    object_count = 0
    size_bytes = 0
    if not directory.exists():
        return object_count, size_bytes
    for path in directory.rglob("*"):
        if path.is_file():
            object_count += 1
            size_bytes += path.stat().st_size
    return object_count, size_bytes


def backup_minio(retention_days: int, stamp: str | None = None) -> dict:
    """Mirror the lakehouse bucket to an isolated host directory."""
    require_running_service("minio")
    root_user = ENV.get("MINIO_ROOT_USER", "")
    root_password = ENV.get("MINIO_ROOT_PASSWORD", "")
    if not root_user or not root_password:
        fail("MINIO_ROOT_USER and MINIO_ROOT_PASSWORD are required in .env.")

    stamp = stamp or utc_stamp()
    run_dir = MINIO_DIR / stamp
    mirror_dir = run_dir / "lakehouse"
    mirror_dir.mkdir(parents=True, exist_ok=False)

    command = compose_command(
        "run",
        "--rm",
        "--no-deps",
        "-v",
        f"{run_dir}:/backup",
        "-e",
        f"MINIO_ROOT_USER={root_user}",
        "-e",
        f"MINIO_ROOT_PASSWORD={root_password}",
        "--entrypoint",
        "/bin/sh",
        "minio-init",
        "-c",
        'export MC_INSECURE=1; mc alias set backup https://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; '
        "mc mirror --overwrite backup/lakehouse /backup/lakehouse",
    )
    result = run(command)
    if result.returncode:
        fail("MinIO bucket mirror failed: " + safe_output(result))

    object_count, size_bytes = directory_inventory(mirror_dir)
    manifest = {
        "kind": "minio",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "bucket": "lakehouse",
        "components": {
            "mirror": {
                "directory": "lakehouse",
                "object_count": object_count,
                "size_bytes": size_bytes,
                "verified": True,
            }
        },
    }
    write_json(run_dir / MANIFEST_NAME, manifest)
    prune_directories(MINIO_DIR, retention_days)
    print(f"MinIO backup created: {run_dir}")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


def latest_minio_mirror() -> Path:
    """Select the newest MinIO lakehouse mirror directory."""
    candidates = sorted(
        (entry for entry in MINIO_DIR.glob("*/lakehouse") if entry.is_dir()),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    if not candidates:
        fail("No MinIO mirror found.")
    return candidates[0]


def restore_minio(mirror_dir: Path, confirm: str) -> None:
    """Mirror a host backup back into the lakehouse bucket after confirmation."""
    if confirm != "RESTORE_MINIO_LAKEHOUSE":
        fail("MinIO restore refused; pass --confirm RESTORE_MINIO_LAKEHOUSE.")
    if not mirror_dir.is_absolute():
        mirror_dir = ROOT / mirror_dir
    if not mirror_dir.is_dir():
        fail(f"MinIO mirror does not exist: {mirror_dir}")

    require_running_service("minio")
    root_user = ENV.get("MINIO_ROOT_USER", "")
    root_password = ENV.get("MINIO_ROOT_PASSWORD", "")
    if not root_user or not root_password:
        fail("MINIO_ROOT_USER and MINIO_ROOT_PASSWORD are required in .env.")

    run_dir = mirror_dir.parent
    command = compose_command(
        "run",
        "--rm",
        "--no-deps",
        "-v",
        f"{run_dir}:/backup",
        "-e",
        f"MINIO_ROOT_USER={root_user}",
        "-e",
        f"MINIO_ROOT_PASSWORD={root_password}",
        "--entrypoint",
        "/bin/sh",
        "minio-init",
        "-c",
        'export MC_INSECURE=1; mc alias set restore https://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; '
        "mc mirror --overwrite --remove /backup/lakehouse restore/lakehouse",
    )
    result = run(command)
    if result.returncode:
        fail("MinIO restore failed: " + safe_output(result))
    print(f"MinIO bucket 'lakehouse' restored from {mirror_dir}")


def coordinated_backup(
    retention_postgres: int, retention_oracle: int, retention_minio: int, confirm: str
) -> dict:
    """Create a timestamped PostgreSQL, Oracle and MinIO recovery set."""
    if confirm != "COORDINATED_BACKUP":
        fail("Coordinated backup refused; pass --confirm COORDINATED_BACKUP.")

    require_running_service("postgres")
    require_running_service("oracle")
    require_running_service("minio")
    require_no_active_pipeline_writers()

    postgres_user = ENV.get("POSTGRES_ADMIN_USER", "")
    postgres_password = ENV.get("POSTGRES_ADMIN_PASSWORD", "")
    stamp = utc_stamp()

    oracle_scn = capture_oracle_scn()
    control = capture_control_state(postgres_user, postgres_password)

    postgres_manifest = backup_postgres(retention_postgres, stamp)
    oracle_manifest = backup_oracle(retention_oracle, stamp)
    minio_manifest = backup_minio(retention_minio, stamp)

    recovery_dir = RECOVERY_DIR / stamp
    recovery_dir.mkdir(parents=True, exist_ok=False)
    manifest = {
        "kind": "coordinated-recovery",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "recovery_id": stamp,
        "oracle_scn": oracle_scn,
        "pipeline_state": control,
        "components": {
            "postgres": postgres_manifest,
            "oracle": oracle_manifest,
            "minio": minio_manifest,
        },
        "status": "complete",
    }
    write_json(recovery_dir / MANIFEST_NAME, manifest)
    print(f"Coordinated recovery set created: {recovery_dir}")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


def latest_postgres_archive(database: str) -> Path:
    """Choose the newest matching PostgreSQL archive unless the caller pins one."""
    candidates = sorted(
        POSTGRES_DIR.glob(f"*/{database}.dump"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    if not candidates:
        fail(f"No PostgreSQL archive found for database '{database}'.")
    return candidates[0]


def restore_postgres(database: str, archive: Path, confirm: str) -> None:
    """Safely restore one PostgreSQL database after explicit confirmation."""
    if confirm != "RESTORE_POSTGRES":
        fail("PostgreSQL restore refused; pass --confirm RESTORE_POSTGRES.")
    if not archive.is_absolute():
        archive = ROOT / archive
    if not archive.is_file():
        fail(f"PostgreSQL archive does not exist: {archive}")

    require_running_service("postgres")
    postgres_user = ENV.get("POSTGRES_ADMIN_USER", "")
    postgres_password = ENV.get("POSTGRES_ADMIN_PASSWORD", "")
    if not postgres_user or not postgres_password:
        fail("POSTGRES_ADMIN_USER and POSTGRES_ADMIN_PASSWORD are required.")

    # Verify the custom archive before sending destructive restore options.
    with archive.open("rb") as stream:
        verify = compose_exec(
            "postgres",
            ["pg_restore", "--list", "-"],
            input_bytes=stream.read(),
        )
    if verify.returncode:
        fail("PostgreSQL archive failed pre-restore verification.")

    with archive.open("rb") as stream:
        restore = compose_exec(
            "postgres",
            [
                "pg_restore",
                "--exit-on-error",
                "--clean",
                "--if-exists",
                "--no-owner",
                "--no-acl",
                "--dbname",
                database,
                "-",
            ],
            input_bytes=stream.read(),
            env={"PGPASSWORD": postgres_password},
        )
    if restore.returncode:
        fail("PostgreSQL restore failed: " + safe_output(restore))
    print(f"PostgreSQL database '{database}' restored from {archive}")


def oracle_verify_restore(container_dir: str) -> None:
    """Run non-destructive Oracle checks after a Data Pump import."""
    sql = (
        "ALTER SESSION SET CONTAINER=FREEPDB1;\n"
        "SELECT 'POST_RESTORE_MARKER', COUNT(*) FROM OLIST.INGEST_SOURCE_INSTANCE;\n"
        "SELECT 'POST_RESTORE_TABLES', COUNT(*) "
        "FROM all_tables WHERE owner='OLIST';\n"
        "EXIT;\n"
    )
    result = compose_exec(
        "oracle",
        ["sqlplus", "-s", "/", "as", "sysdba"],
        input_bytes=sql.encode("utf-8"),
    )
    if result.returncode:
        fail("Oracle post-restore verification failed: " + safe_output(result))
    output = result.stdout.decode("utf-8", "replace").strip()
    print(output)


def restore_oracle(dump_file: Path, confirm: str) -> None:
    """Restore the OLIST schema only after explicit confirmation."""
    if confirm != "RESTORE_ORACLE_OLIST":
        fail("Oracle restore refused; pass --confirm RESTORE_ORACLE_OLIST.")
    if not ENV.get("ORACLE_APP_PASSWORD"):
        fail("ORACLE_APP_PASSWORD is required in .env.")
    if not dump_file.is_absolute():
        dump_file = ROOT / dump_file
    if not dump_file.is_file():
        fail(f"Oracle dump does not exist: {dump_file}")

    require_running_service("oracle")
    stamp = utc_stamp()
    # Oracle Data Pump reads the dump through this mounted directory.
    container_dir = f"/opt/oracle/backup/{dump_file.parent.name}"
    result = compose_exec(
        "oracle",
        ["bash", "-lc", f"mkdir -p {container_dir}; chmod 0777 {container_dir}"],
        user="0:0",
    )
    if result.returncode:
        fail("Cannot prepare Oracle restore directory: " + safe_output(result))
    sql = (
        "ALTER SESSION SET CONTAINER=FREEPDB1;\n"
        f"CREATE OR REPLACE DIRECTORY LAKEHOUSE_RESTORE AS '{container_dir}';\n"
        "GRANT READ, WRITE ON DIRECTORY LAKEHOUSE_RESTORE TO OLIST;\n"
        "EXIT;\n"
    )
    result = compose_exec(
        "oracle",
        ["sqlplus", "-s", "/", "as", "sysdba"],
        input_bytes=sql.encode("utf-8"),
    )
    if result.returncode:
        fail("Cannot configure Oracle restore directory: " + safe_output(result))

    restore_log = f"{stamp}_restore.log"
    # TRUNCATE existing table contents before import; no writer should be active.
    restore_command = (
        'impdp "$APP_USER/$APP_USER_PASSWORD@//localhost:1521/FREEPDB1" '
        "SCHEMAS=OLIST "
        "DIRECTORY=LAKEHOUSE_RESTORE "
        f"DUMPFILE={dump_file.name} "
        f"LOGFILE={restore_log} "
        "TABLE_EXISTS_ACTION=TRUNCATE"
    )
    restore = compose_exec(
        "oracle",
        ["bash", "-lc", restore_command],
        env={
            "APP_USER": ENV.get("ORACLE_APP_USER", "olist"),
            "APP_USER_PASSWORD": ENV.get("ORACLE_APP_PASSWORD", ""),
        },
    )
    if restore.returncode:
        fail("Oracle restore failed: " + safe_output(restore))
    oracle_verify_restore(container_dir)
    print(f"Oracle OLIST schema restored from {dump_file}")


def status() -> None:
    """List recent database backup runs and whether each has a manifest."""
    print("Database backup status")
    for kind, parent in (
        ("PostgreSQL", POSTGRES_DIR),
        ("Oracle", ORACLE_DIR),
        ("MinIO", MINIO_DIR),
        ("Coordinated recovery", RECOVERY_DIR),
    ):
        print(f"\n{kind}:")
        if not parent.exists():
            print("- no backups")
            continue
        runs = sorted(
            (entry for entry in parent.iterdir() if entry.is_dir()),
            key=lambda entry: entry.stat().st_mtime,
            reverse=True,
        )
        if not runs:
            print("- no backups")
            continue
        for run_dir in runs[:10]:
            manifest = run_dir / MANIFEST_NAME
            state = "manifest-ok" if manifest.is_file() else "missing-manifest"
            print(f"- {run_dir.relative_to(ROOT)} ({state})")


def build_parser() -> argparse.ArgumentParser:
    """Define the PostgreSQL, Oracle and MinIO backup/restore CLI."""
    parser = argparse.ArgumentParser(
        description="Database backup and disaster recovery manager."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="List recent database backup runs.")
    sub.add_parser("backup-postgres", help="Back up supported PostgreSQL databases.")
    sub.add_parser("backup-oracle", help="Back up the Oracle OLIST schema.")
    sub.add_parser("backup-minio", help="Mirror the MinIO lakehouse bucket.")

    full = sub.add_parser("backup", help="Back up PostgreSQL, Oracle and MinIO.")
    full.add_argument("--skip-oracle", action="store_true")
    full.add_argument("--skip-postgres", action="store_true")
    full.add_argument("--skip-minio", action="store_true")
    full.add_argument("--confirm")

    restore_pg = sub.add_parser("restore-postgres")
    restore_pg.add_argument("--database", required=True)
    restore_pg.add_argument("--archive")
    restore_pg.add_argument("--confirm", required=True)

    restore_oracle = sub.add_parser("restore-oracle")
    restore_oracle.add_argument("--dump")
    restore_oracle.add_argument("--confirm", required=True)

    restore_minio = sub.add_parser("restore-minio")
    restore_minio.add_argument("--mirror")
    restore_minio.add_argument("--confirm", required=True)

    prune = sub.add_parser("prune")
    prune.add_argument(
        "--kind",
        choices=("postgres", "oracle", "minio", "recovery", "all"),
        default="all",
    )
    prune.add_argument("--retention-days", type=int)
    return parser


def main() -> int:
    """Resolve environment defaults and dispatch the selected DR operation."""
    args = build_parser().parse_args()
    retention_postgres = int(
        ENV.get(
            "POSTGRES_BACKUP_RETENTION_DAYS",
            "30",
        )
    )
    retention_oracle = int(
        ENV.get(
            "ORACLE_BACKUP_RETENTION_DAYS",
            "30",
        )
    )
    retention_minio = int(
        ENV.get(
            "MINIO_BACKUP_RETENTION_DAYS",
            "30",
        )
    )

    if args.command == "status":
        status()
    elif args.command == "backup-postgres":
        backup_postgres(retention_postgres)
    elif args.command == "backup-oracle":
        backup_oracle(retention_oracle)
    elif args.command == "backup-minio":
        backup_minio(retention_minio)
    elif args.command == "backup":
        if not args.skip_postgres and not args.skip_oracle and not args.skip_minio:
            coordinated_backup(
                retention_postgres,
                retention_oracle,
                retention_minio,
                args.confirm,
            )
        else:
            if not args.skip_postgres:
                backup_postgres(retention_postgres)
            if not args.skip_oracle:
                backup_oracle(retention_oracle)
            if not args.skip_minio:
                backup_minio(retention_minio)
    elif args.command == "restore-postgres":
        archive = (
            Path(args.archive)
            if args.archive
            else latest_postgres_archive(args.database)
        )
        restore_postgres(args.database, archive, args.confirm)
    elif args.command == "restore-oracle":
        if args.dump:
            dump_file = Path(args.dump)
        else:
            candidates = sorted(
                ORACLE_DIR.glob("*/**_olist.dmp"),
                key=lambda path: path.stat().st_mtime,
                reverse=True,
            )
            if not candidates:
                fail("No Oracle dump found.")
            dump_file = candidates[0]
        restore_oracle(dump_file, args.confirm)
    elif args.command == "restore-minio":
        mirror_dir = Path(args.mirror) if args.mirror else latest_minio_mirror()
        restore_minio(mirror_dir, args.confirm)
    elif args.command == "prune":
        kind = args.kind
        if kind in ("postgres", "all"):
            days = (
                args.retention_days
                if args.retention_days is not None
                else retention_postgres
            )
            print(
                "Removed:",
                *prune_directories(POSTGRES_DIR, days),
                sep="\n",
            )
        if kind in ("oracle", "all"):
            days = (
                args.retention_days
                if args.retention_days is not None
                else retention_oracle
            )
            print(
                "Removed:",
                *prune_directories(ORACLE_DIR, days),
                sep="\n",
            )
        if kind in ("minio", "all"):
            days = (
                args.retention_days
                if args.retention_days is not None
                else retention_minio
            )
            print(
                "Removed:",
                *prune_directories(MINIO_DIR, days),
                sep="\n",
            )
        if kind in ("recovery", "all"):
            days = (
                args.retention_days
                if args.retention_days is not None
                else retention_minio
            )
            print(
                "Removed:",
                *prune_directories(RECOVERY_DIR, days),
                sep="\n",
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
