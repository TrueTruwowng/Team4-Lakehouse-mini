#!/usr/bin/env bash
set -euo pipefail

: "${ICEBERG_CATALOG_USER:?ICEBERG_CATALOG_USER is required}"
: "${ICEBERG_CATALOG_PASSWORD:?ICEBERG_CATALOG_PASSWORD is required}"

mkdir -p "${SPARK_CONF_DIR}"
cp /opt/airflow/spark-defaults.conf "${SPARK_CONF_DIR}/spark-defaults.conf"

python - <<'PY'
import os
from pathlib import Path


def escape_property(value: str) -> str:
    escapes = {
        "\\": "\\\\",
        "\t": "\\t",
        "\n": "\\n",
        "\r": "\\r",
        "\f": "\\f",
        " ": "\\ ",
        ":": "\\:",
        "=": "\\=",
        "#": "\\#",
        "!": "\\!",
    }
    return "".join(escapes.get(char, char) for char in value)


config_path = Path(os.environ["SPARK_CONF_DIR"]) / "spark-defaults.conf"
with config_path.open("a", encoding="utf-8") as config:
    config.write(
        "\nspark.sql.catalog.iceberg.jdbc.user "
        + escape_property(os.environ["ICEBERG_CATALOG_USER"])
        + "\nspark.sql.catalog.iceberg.jdbc.password "
        + escape_property(os.environ["ICEBERG_CATALOG_PASSWORD"])
        + "\n"
    )
PY

exec airflow celery worker
