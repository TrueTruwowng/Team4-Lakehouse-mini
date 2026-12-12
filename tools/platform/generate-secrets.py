#!/usr/bin/env python3
"""Generate local Docker Secret files from the ignored .env file."""

from pathlib import Path
import os
import stat


ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / ".env"
SECRET_DIR = ROOT / ".runtime" / "secrets"

SECRET_KEYS = (
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "MINIO_READONLY_ACCESS_KEY",
    "MINIO_READONLY_SECRET_KEY",
    "MINIO_READWRITE_ACCESS_KEY",
    "MINIO_READWRITE_SECRET_KEY",
    "POSTGRES_ADMIN_USER",
    "POSTGRES_ADMIN_PASSWORD",
    "ICEBERG_CATALOG_USER",
    "ICEBERG_CATALOG_PASSWORD",
    "TRINO_ADMIN_PASSWORD",
    "TRINO_ANALYST_PASSWORD",
    "TRINO_PIPELINE_PASSWORD",
    "TRINO_PROMETHEUS_PASSWORD",
    "TRINO_TLS_KEYSTORE_PASSWORD",
    "TRINO_INTERNAL_SHARED_SECRET",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_REDIS_PASSWORD",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_JWT_SECRET",
    "GRAFANA_ADMIN_USER",
    "GRAFANA_ADMIN_PASSWORD",
)


def read_env() -> dict[str, str]:
    if not ENV_FILE.exists():
        raise SystemExit(".env is missing; copy .env.example and configure secrets")

    values = {}
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip("\"'")
    return values


def main() -> int:
    env = read_env()
    SECRET_DIR.mkdir(parents=True, exist_ok=True)

    missing = [key for key in SECRET_KEYS if not env.get(key)]
    if missing:
        raise SystemExit("Missing secret values: " + ", ".join(missing))

    placeholders = [
        key
        for key in SECRET_KEYS
        if "CHANGE_ME_" in env[key] or "GENERATE_" in env[key]
    ]
    if placeholders:
        raise SystemExit(
            "Replace placeholders before generating secrets: "
            + ", ".join(placeholders)
        )

    for key in SECRET_KEYS:
        destination = SECRET_DIR / key
        destination.write_text(env[key], encoding="utf-8")
        os.chmod(destination, stat.S_IRUSR | stat.S_IWUSR)

    print(f"Generated {len(SECRET_KEYS)} Docker Secret files in {SECRET_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
