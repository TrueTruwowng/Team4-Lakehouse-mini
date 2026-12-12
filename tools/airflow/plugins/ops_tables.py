"""Iceberg operational tables: iceberg.ops.run_failures (append-only, 7d retention)
and iceberg.ops.run_status (current status per (run_id, layer) via MERGE for Grafana Trino panels).

Pure helpers have no Airflow/Spark imports so unit tests run offline.
"""
from __future__ import annotations

import os
import re
import subprocess
from datetime import datetime, timedelta, timezone

from task_logging import get_logger

log = get_logger("failure_log")

RETENTION_DAYS = 7
TABLE = "iceberg.ops.run_failures"
STATUS_TABLE = "iceberg.ops.run_status"
# Mỗi DAG run một dòng (bắt đầu, kết thúc, trạng thái cuối): panel Run History vẽ cả khoảng chạy theo kết quả cuối.
RUNS_TABLE = "iceberg.ops.pipeline_runs"
SPARK_MASTER_CONTAINER = os.environ.get("SPARK_MASTER_CONTAINER", "lakehouse-spark-master-1-1")
THRIFT_URL = os.environ.get("SPARK_THRIFT_JDBC", "jdbc:hive2://spark-thrift-1:10000")
BEELINE_TIMEOUT = 180

COLUMNS = (
    ("event_time", "timestamp"),
    ("event", "string"),
    ("layer", "string"),
    ("dag_id", "string"),
    ("task_id", "string"),
    ("airflow_run_id", "string"),
    ("run_id", "string"),
    ("batch_id", "string"),
    ("category", "string"),
    ("error_code", "string"),
    ("message", "string"),
    ("details", "string"),
    ("snapshots", "string"),
)
STATUS_COLUMNS = (
    ("run_id", "string"),
    ("layer", "string"),
    ("status", "string"),
    ("dag_id", "string"),
    ("airflow_run_id", "string"),
    ("mode", "string"),
    ("error_kind", "string"),
    ("error_message", "string"),
    ("updated_at", "timestamp"),
    ("started_at", "timestamp"),
    ("finished_at", "timestamp"),
)
RUNS_COLUMNS = (
    ("run_id", "string"),
    ("dag_id", "string"),
    ("airflow_run_id", "string"),
    ("mode", "string"),
    ("status", "string"),
    ("started_at", "timestamp"),
    ("finished_at", "timestamp"),
    ("error_code", "string"),
    ("updated_at", "timestamp"),
)
RUN_FINAL_STATUSES = ("RUNNING", "SUCCEEDED", "FAILED")
EVENTS = ("FAILED", "ABANDONED", "RESOLVED", "REJECTED")
RUN_STATUSES = ("RUNNING", "SUCCEEDED", "FAILED", "ABANDONED", "NO_CHANGES")


# --------------------------------------------------------------------------- pure helpers
def sql_str(value) -> str:
    if value is None:
        return "NULL"
    text = re.sub(r"\s+", " ", str(value)).strip()[:2000]
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


_FRAME = re.compile(r"\s+at\s+[\w$.<>]+\([^)]*\)")
_MORE = re.compile(r"\s*\.\.\.\s*\d+\s+(?:more|common frames omitted)")
_EXC = re.compile(r"((?:[A-Za-z_$][\w$]*\.)*([A-Za-z_$][\w$]*(?:Exception|Error)))\s*:\s*")


def summarize_error(message, limit: int = 220) -> str:
    text = re.sub(r"\s+", " ", str(message or "")).strip()
    has_trace = bool(_FRAME.search(text)) or "Caused by:" in text
    if not has_trace and not _EXC.search(text):
        return text if len(text) <= limit else text[: limit - 1] + "…"
    segment = text.split("Caused by:")[-1]
    segment = _MORE.sub("", _FRAME.split(segment)[0]).strip()
    matches = list(_EXC.finditer(segment))
    if matches:
        last = matches[-1]
        cause = f"{last.group(2)}: {segment[last.end():].strip()}".strip(" :")
    else:
        cause = segment
    cause = re.sub(r"\s*\(state=[^)]*\)\s*$", "", cause).strip()
    fragment = not matches and re.search(r"\w+:\d+\)", cause)
    if len(cause) < 8 or cause.endswith(":") or fragment:
        cause = "không có nguyên nhân gốc trong log (xem log task Airflow)"
    return cause if len(cause) <= limit else cause[: limit - 1] + "…"


def format_details(value) -> str:
    def scalar(v):
        return "" if v is None else str(v)

    def one(v):
        if isinstance(v, dict):
            return ", ".join(f"{k}={one(x)}" for k, x in v.items())
        if isinstance(v, (list, tuple)):
            return " | ".join(one(x) for x in v)
        return scalar(v)

    if isinstance(value, dict):
        return "; ".join(f"{k}={one(v)}" for k, v in value.items())
    return one(value)


def ts_literal(moment: datetime) -> str:
    return "TIMESTAMP '" + moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + "'"


def ddl_statements() -> list[str]:
    cols = ", ".join(f"{name} {kind}" for name, kind in COLUMNS)
    scols = ", ".join(f"{name} {kind}" for name, kind in STATUS_COLUMNS)
    rcols = ", ".join(f"{name} {kind}" for name, kind in RUNS_COLUMNS)
    return [
        "CREATE NAMESPACE IF NOT EXISTS iceberg.ops",
        f"CREATE TABLE IF NOT EXISTS {TABLE} ({cols}) USING iceberg PARTITIONED BY (days(event_time)) "
        "TBLPROPERTIES ('format-version'='2')",
        f"CREATE TABLE IF NOT EXISTS {STATUS_TABLE} ({scols}) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')",
        f"CREATE TABLE IF NOT EXISTS {RUNS_TABLE} ({rcols}) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')",
    ]


def insert_statement(record: dict, now: datetime) -> str:
    if record.get("event") not in EVENTS:
        raise ValueError(f"event phải thuộc {EVENTS}")
    details = record.get("details")
    if details is not None and not isinstance(details, str):
        details = format_details(details)
    values = [ts_literal(now)] + [
        sql_str(record.get(k))
        for k in (
            "event",
            "layer",
            "dag_id",
            "task_id",
            "airflow_run_id",
            "run_id",
            "batch_id",
            "category",
            "error_code",
        )
    ]
    values.append(
        sql_str(summarize_error(record.get("message")) if record.get("message") is not None else None)
    )
    values += [sql_str(details), sql_str(record.get("snapshots"))]
    return f"INSERT INTO {TABLE} SELECT {', '.join(values)}"


def upsert_status_statement(
    run_id: str,
    layer: str,
    status: str,
    now: datetime,
    dag_id: str = "",
    airflow_run_id: str = "",
    mode: str = "",
    error_kind: str = "",
    error_message: str = "",
) -> str:
    if status not in RUN_STATUSES:
        raise ValueError(f"status phải thuộc {RUN_STATUSES}")
    err_msg = summarize_error(error_message) if error_message else ""
    now_sql = ts_literal(now)
    finish_sql = "CAST(NULL AS TIMESTAMP)" if status == "RUNNING" else now_sql
    finish_update = (
        "CAST(NULL AS TIMESTAMP)"
        if status == "RUNNING"
        else ("coalesce(t.finished_at, s.finished_at)" if status == "ABANDONED" else "s.finished_at")
    )
    return (
        f"MERGE INTO {STATUS_TABLE} t USING ("
        f"SELECT {sql_str(run_id)} AS run_id, {sql_str(layer)} AS layer, "
        f"{sql_str(status)} AS status, {sql_str(dag_id)} AS dag_id, "
        f"{sql_str(airflow_run_id)} AS airflow_run_id, {sql_str(mode)} AS mode, "
        f"{sql_str(error_kind)} AS error_kind, {sql_str(err_msg)} AS error_message, "
        f"{now_sql} AS updated_at, {now_sql} AS started_at, {finish_sql} AS finished_at"
        f") s ON t.run_id = s.run_id AND t.layer = s.layer "
        "WHEN MATCHED THEN UPDATE SET "
        "status = s.status, dag_id = CASE WHEN s.dag_id <> '' THEN s.dag_id ELSE t.dag_id END, "
        "airflow_run_id = CASE WHEN s.airflow_run_id <> '' THEN s.airflow_run_id ELSE t.airflow_run_id END, "
        "mode = CASE WHEN s.mode <> '' THEN s.mode ELSE t.mode END, "
        "error_kind = s.error_kind, error_message = s.error_message, updated_at = s.updated_at, "
        f"started_at = coalesce(t.started_at, s.started_at), finished_at = {finish_update} "
        "WHEN NOT MATCHED THEN INSERT (run_id, layer, status, dag_id, airflow_run_id, mode, error_kind, error_message, updated_at, started_at, finished_at) "
        "VALUES (s.run_id, s.layer, s.status, s.dag_id, s.airflow_run_id, s.mode, s.error_kind, s.error_message, s.updated_at, s.started_at, s.finished_at)"
    )


def retention_statement(now: datetime, days: int = RETENTION_DAYS) -> str:
    return f"DELETE FROM {TABLE} WHERE event_time < {ts_literal(now - timedelta(days=days))}"


def parse_csv2(stdout: str) -> list[list[str]]:
    rows = []
    for line in (stdout or "").splitlines():
        line = line.rstrip()
        if not line or line.startswith(
            ("SLF4J", "WARNING", "\tat ", "Caused", "Connecting", "Connected", "Driver", "Transaction", "Closing")
        ):
            continue
        rows.append(line.split(","))
    return rows


def rows_after_header(stdout: str, header: tuple[str, ...]) -> list[list[str]]:
    lines = [ln.rstrip() for ln in (stdout or "").splitlines()]
    mark = ",".join(header)
    positions = [i for i, ln in enumerate(lines) if ln == mark]
    if not positions:
        return []
    return [ln.split(",") for ln in lines[positions[-1] + 1 :] if ln and not ln.startswith(("SLF4J", "0: jdbc"))]


# --------------------------------------------------------------------------- Spark beeline helpers
def beeline_command(statements: list[str]) -> list[str]:
    script = ";\n".join(s.rstrip(";") for s in statements) + ";"
    return [
        "docker",
        "exec",
        SPARK_MASTER_CONTAINER,
        "/opt/spark/bin/beeline",
        "-u",
        THRIFT_URL,
        "-n",
        "dbt",
        "--silent=true",
        "--outputformat=csv2",
        "-e",
        script,
    ]


def run_sql(
    statements: list[str],
    timeout: int = BEELINE_TIMEOUT,
    header: tuple[str, ...] | None = None,
) -> list[list[str]]:
    proc = subprocess.run(beeline_command(statements), capture_output=True, text=True, timeout=timeout)
    out = (proc.stdout or "") + (proc.stderr or "")
    if proc.returncode != 0 or re.search(r"^(Error|Exception)|Error:|ParseException|AnalysisException", out, re.M):
        raise RuntimeError("beeline lỗi: " + summarize_error(out))
    return rows_after_header(proc.stdout, header) if header else parse_csv2(proc.stdout)


def layer_of(pipeline_or_dag: str) -> str:
    text = (pipeline_or_dag or "").lower()
    for layer in ("silver", "gold", "bronze"):
        if layer in text:
            return layer
    return "other"


def upsert_pipeline_run_statement(
    run_id: str,
    status: str,
    now: datetime,
    dag_id: str = "",
    airflow_run_id: str = "",
    mode: str = "",
    started_at: datetime | None = None,
    error_code: str = "",
) -> str:
    """MERGE một dòng pipeline_runs. RUNNING: giữ giờ bắt đầu ban đầu (nếu đã có) và xóa giờ kết thúc để mở lại thanh Running.
    SUCCEEDED/FAILED: ghi giờ kết thúc = now, giữ giờ bắt đầu đã có."""
    if status not in RUN_FINAL_STATUSES:
        raise ValueError(f"status phải thuộc {RUN_FINAL_STATUSES}")
    start_sql = ts_literal(started_at or now)
    finish_sql = "CAST(NULL AS TIMESTAMP)" if status == "RUNNING" else ts_literal(now)
    return (
        f"MERGE INTO {RUNS_TABLE} t USING ("
        f"SELECT {sql_str(run_id)} AS run_id, {sql_str(dag_id)} AS dag_id, {sql_str(airflow_run_id)} AS airflow_run_id, "
        f"{sql_str(mode)} AS mode, {sql_str(status)} AS status, {start_sql} AS started_at, {finish_sql} AS finished_at, "
        f"{sql_str(error_code)} AS error_code, {ts_literal(now)} AS updated_at"
        f") s ON t.run_id = s.run_id "
        "WHEN MATCHED THEN UPDATE SET "
        "status = s.status, "
        "started_at = coalesce(t.started_at, s.started_at), "
        "finished_at = s.finished_at, "
        "error_code = CASE WHEN s.status = 'FAILED' AND s.error_code = '' THEN t.error_code ELSE s.error_code END, "
        "mode = CASE WHEN s.mode <> '' THEN s.mode ELSE t.mode END, "
        "updated_at = s.updated_at "
        "WHEN NOT MATCHED THEN INSERT (run_id, dag_id, airflow_run_id, mode, status, started_at, finished_at, error_code, updated_at) "
        "VALUES (s.run_id, s.dag_id, s.airflow_run_id, s.mode, s.status, s.started_at, s.finished_at, s.error_code, s.updated_at)"
    )


def upsert_pipeline_run(
    run_id: str,
    status: str,
    dag_id: str = "",
    airflow_run_id: str = "",
    mode: str = "",
    started_at: datetime | None = None,
    error_code: str = "",
) -> None:
    if os.environ.get("LAKEHOUSE_FAILURE_LOG", "1") == "0" or not run_id:
        return
    try:
        stmt = upsert_pipeline_run_statement(
            run_id, status, datetime.now(timezone.utc), dag_id, airflow_run_id, mode, started_at, error_code
        )
        run_sql(ddl_statements() + [stmt])
    except Exception as exc:  # noqa: BLE001
        log.warning("Pipeline run upsert skipped (%s): %s", status, exc)


def upsert_run_status(
    run_id: str,
    layer: str,
    status: str,
    dag_id: str = "",
    airflow_run_id: str = "",
    mode: str = "",
    error_kind: str = "",
    error_message: str = "",
) -> None:
    if os.environ.get("LAKEHOUSE_FAILURE_LOG", "1") == "0" or not run_id:
        return
    try:
        now = datetime.now(timezone.utc)
        stmt = upsert_status_statement(
            run_id,
            layer,
            status,
            now,
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=mode,
            error_kind=error_kind,
            error_message=error_message,
        )
        run_sql(ddl_statements() + [stmt])
    except Exception as exc:  # noqa: BLE001
        log.warning("Run status upsert skipped (%s): %s", status, exc)


def record_event(
    event: str,
    layer: str,
    run_id: str | None,
    dag_id: str = "",
    task_id: str = "",
    airflow_run_id: str = "",
    category: str = "",
    error_code: str = "",
    message: str = "",
    details: dict | str | None = None,
) -> None:
    if os.environ.get("LAKEHOUSE_FAILURE_LOG", "1") == "0":
        return
    try:
        record = {
            "event": event,
            "layer": layer,
            "dag_id": dag_id,
            "task_id": task_id,
            "airflow_run_id": airflow_run_id,
            "run_id": run_id,
            "batch_id": run_id,
            "category": category,
            "error_code": error_code,
            "message": message,
            "details": details,
        }
        run_sql(ddl_statements() + [insert_statement(record, datetime.now(timezone.utc))])
        log.info("Run failure log: ghi %s (%s/%s, run_id=%s)", event, layer, error_code, run_id)
    except Exception as exc:  # noqa: BLE001
        log.warning("Run failure log: không ghi được sự kiện %s (%s)", event, exc)


def record_failure(context, layer: str | None = None, run_id: str | None = None) -> None:
    if os.environ.get("LAKEHOUSE_FAILURE_LOG", "1") == "0":
        return
    ti = context.get("ti")
    dag_id = getattr(ti, "dag_id", "") or (context["dag"].dag_id if context.get("dag") else "")
    task_id = getattr(ti, "task_id", "") or ""
    airflow_run_id = context.get("run_id") or getattr(getattr(ti, "dag_run", None), "run_id", "") or ""
    if not run_id and dag_id and airflow_run_id:
        try:
            import dbt_runner as runner

            run_id = runner.run_uuid(dag_id, airflow_run_id)
        except Exception:  # noqa: BLE001
            run_id = None
    layer = layer or layer_of(dag_id + " " + task_id)
    exc = context.get("exception")
    message = re.sub(r"^\[ERROR_CODE=[^\]]*\]\s*\[CATEGORY=[^\]]*\]\s*", "", str(exc)) if exc else ""
    category = getattr(exc, "category", "unknown")
    code = getattr(exc, "code", type(exc).__name__ if exc else "UNKNOWN")
    record_event(
        "FAILED",
        layer=layer,
        run_id=run_id,
        dag_id=dag_id,
        task_id=task_id,
        airflow_run_id=airflow_run_id,
        category=category,
        error_code=code,
        message=message,
    )
    if run_id:
        upsert_run_status(
            run_id,
            layer,
            "FAILED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            # Lưu mã lỗi (vd BRONZE_SCHEMA_ERROR) để tra runbook mục 6; mã chung "unknown" thì giữ category.
            error_kind=str(code or category),
            error_message=message,
        )
