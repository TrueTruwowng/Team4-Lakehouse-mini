#!/usr/bin/env python3
"""Validate the local .env file without printing any secret values."""

from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / ".env"

REQUIRED = (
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
    "GRAFANA_ADMIN_USER",
    "GRAFANA_ADMIN_PASSWORD",
    "AIRFLOW_DB_USER",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_REDIS_PASSWORD",
    "AIRFLOW_ADMIN_USERNAME",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_JWT_SECRET",
    "ORACLE_PASSWORD",
    "ORACLE_APP_USER",
    "ORACLE_APP_PASSWORD",
)

MIN_LENGTH = {
    "MINIO_ROOT_PASSWORD": 8,
    "MINIO_READONLY_SECRET_KEY": 8,
    "MINIO_READWRITE_SECRET_KEY": 8,
    "POSTGRES_ADMIN_PASSWORD": 8,
    "ICEBERG_CATALOG_PASSWORD": 8,
    "TRINO_ADMIN_PASSWORD": 6,
    "TRINO_ANALYST_PASSWORD": 6,
    "TRINO_PIPELINE_PASSWORD": 6,
    "TRINO_PROMETHEUS_PASSWORD": 6,
    "TRINO_TLS_KEYSTORE_PASSWORD": 6,
    "TRINO_INTERNAL_SHARED_SECRET": 32,
    "GRAFANA_ADMIN_PASSWORD": 8,
    "AIRFLOW_DB_PASSWORD": 8,
    "AIRFLOW_REDIS_PASSWORD": 8,
    "AIRFLOW_ADMIN_PASSWORD": 8,
    "AIRFLOW_FERNET_KEY": 44,
    "AIRFLOW_API_JWT_SECRET": 32,
    "ORACLE_PASSWORD": 8,
    "ORACLE_APP_PASSWORD": 8,
}


def read_env(path):
    values = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def main():
    values = read_env(ENV_FILE)
    errors = []
    for key in REQUIRED:
        value = values.get(key, "")
        if not value:
            errors.append(f"{key}: missing")
        elif "CHANGE_ME_" in value or "GENERATE_" in value:
            errors.append(f"{key}: placeholder not replaced")
        minimum = MIN_LENGTH.get(key)
        if minimum and len(value) < minimum:
            errors.append(f"{key}: expected at least {minimum} characters")
    if errors:
        print("Environment validation failed:")
        print("\n".join(f"- {error}" for error in errors))
        return 1
    print("Environment validation passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
