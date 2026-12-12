"""DAG-level metrics, schedule helpers, and generic process runner for Airflow callbacks.

All Silver/Gold step execution now lives in dbt_runner.py (calling tools/dbt/run_dbt.py).
Rollback/verify/mark_run_failed helpers have been removed per unified pipeline design (D8).
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
from dataclasses import dataclass, field

from task_logging import echo, get_logger

log = get_logger("transform")

REPO = os.environ.get("LAKEHOUSE_REPO_MOUNT_PATH", "/opt/lakehouse-repo").rstrip("/")
LAUNCHER_TIMEOUT = int(os.environ.get("OLIST_LAUNCHER_TIMEOUT_SECONDS", "3600"))
FULL_RUN_TASK = "dag_run"
RUN_FAILED, RUN_SUCCESS, RUN_RUNNING = 0, 1, 2


@dataclass
class LauncherResult:
    code: int
    doc: dict | None
    stderr_lines: list[str] = field(default_factory=list)
    timed_out: bool = False


def parse_result(stdout: str) -> dict | None:
    text = (stdout or "").strip()
    if not text:
        return None
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
            if isinstance(doc, dict):
                return doc
        except json.JSONDecodeError:
            continue
    try:
        doc = json.loads(text)
        return doc if isinstance(doc, dict) else None
    except json.JSONDecodeError:
        return None


def run_process(cmd: list[str], timeout: int = LAUNCHER_TIMEOUT, echo_stdout: bool = False) -> LauncherResult:
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1, cwd=REPO)
    stderr_lines: list[str] = []
    stdout_lines: list[str] = []
    timed_out = threading.Event()

    def pump():
        for line in proc.stderr:
            stderr_lines.append(line.rstrip("\n"))
            echo(log, line)

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    timer = threading.Timer(timeout, lambda: (timed_out.set(), proc.kill()))
    timer.start()
    try:
        for line in proc.stdout:
            stdout_lines.append(line)
            if echo_stdout:
                echo(log, line)
        proc.wait()
    finally:
        timer.cancel()
    reader.join(timeout=5)
    stdout = "".join(stdout_lines)
    if echo_stdout:
        stderr_lines += [ln for ln in stdout.splitlines() if ln.strip()][-5:]
    return LauncherResult(proc.returncode, parse_result(stdout), stderr_lines, timed_out.is_set())


def _run_base(dag_id: str) -> str:
    return f'pipeline="olist_full",dag_id="{dag_id}"'


def cron_period_seconds(expression: str) -> int:
    try:
        from datetime import datetime, timezone as _tz
        from croniter import croniter

        it = croniter(expression, datetime(2026, 1, 1, tzinfo=_tz.utc))
        first, second = it.get_next(float), it.get_next(float)
        return int(second - first)
    except Exception:  # noqa: BLE001
        return 0


def schedule_seconds(context) -> int:
    expression = getattr(getattr(context.get("dag"), "timetable", None), "expression", None)
    return cron_period_seconds(expression) if isinstance(expression, str) else 0


def describe_cron(expression: str, tz_name: str = "") -> str:
    suffix = ""
    if tz_name:
        try:
            from datetime import datetime
            from zoneinfo import ZoneInfo

            offset = datetime.now(ZoneInfo(tz_name)).utcoffset().total_seconds() / 3600
            suffix = f" (UTC{offset:+g})"
        except Exception:  # noqa: BLE001
            suffix = f" ({tz_name})"
    parts = expression.split()
    if len(parts) == 5 and parts[2:] == ["*", "*", "*"] and parts[0].isdigit() and parts[1].isdigit():
        return f"Daily at {int(parts[1]):02d}:{int(parts[0]):02d}{suffix}"
    return expression + suffix


def schedule_label(context) -> str:
    timetable = getattr(context.get("dag"), "timetable", None)
    expression = getattr(timetable, "expression", None)
    if not isinstance(expression, str):
        return "Manual"
    tz = getattr(timetable, "timezone", None)
    return describe_cron(expression, getattr(tz, "name", None) or (tz if isinstance(tz, str) else ""))


def dag_run_lines(
    dag_id: str,
    ok: bool,
    now: int,
    seconds: float | None = None,
    schedule_interval: int | None = None,
    schedule_text: str | None = None,
    run_id: str | None = None,
    mode: str | None = None,
) -> list[str]:
    base = _run_base(dag_id)
    lines = [
        f"lakehouse_run_state{{{base}}} {RUN_SUCCESS if ok else RUN_FAILED}",
        f"lakehouse_job_last_status{{{base}}} {1 if ok else 0}",
        f"lakehouse_job_last_run_timestamp{{{base}}} {now}",
    ]
    if ok:
        lines.append(f"lakehouse_job_last_success_timestamp{{{base}}} {now}")
    if seconds is not None:
        lines.append(f"lakehouse_job_duration_seconds{{{base}}} {seconds:.1f}")
    if schedule_interval is not None:
        lines.append(f"lakehouse_job_schedule_interval_seconds{{{base}}} {int(schedule_interval)}")
    if schedule_text:
        lines.append(f'lakehouse_job_schedule_info{{{base},schedule="{schedule_text}"}} 1')
    if run_id:
        lines.append(f'lakehouse_run_info{{{base},run_id="{run_id}",mode="{mode or "daily"}"}} 1')
    return lines


def run_started_lines(
    dag_id: str,
    started: int,
    schedule_interval: int | None = None,
    schedule_text: str | None = None,
    run_id: str | None = None,
    mode: str | None = None,
) -> list[str]:
    base = _run_base(dag_id)
    lines = [
        f"lakehouse_run_state{{{base}}} {RUN_RUNNING}",
        f"lakehouse_run_started_timestamp{{{base}}} {started}",
    ]
    if schedule_interval is not None:
        lines.append(f"lakehouse_job_schedule_interval_seconds{{{base}}} {int(schedule_interval)}")
    if schedule_text:
        lines.append(f'lakehouse_job_schedule_info{{{base},schedule="{schedule_text}"}} 1')
    if run_id:
        lines.append(f'lakehouse_run_info{{{base},run_id="{run_id}",mode="{mode or "daily"}"}} 1')
    return lines


def _post_run_metrics(dag_id: str, lines: list[str]):
    import bronze_ingest_tasks as ops

    ops._post_metrics(f"{dag_id}/task_id/{FULL_RUN_TASK}", "POST", lines)


def _dag_id(context) -> str:
    return (
        getattr(context.get("dag"), "dag_id", None)
        or getattr(context.get("dag_run"), "dag_id", None)
        or getattr(context.get("ti"), "dag_id", None)
        or ""
    )


def _ctx_run_meta(context) -> tuple[str | None, str]:
    dag_id = _dag_id(context)
    airflow_run_id = context.get("run_id") or getattr(context.get("dag_run"), "run_id", None) or ""
    mode = str((context.get("params") or {}).get("mode", "daily"))
    if dag_id and airflow_run_id:
        try:
            import dbt_runner as runner

            return runner.run_uuid(dag_id, airflow_run_id), mode
        except Exception:  # noqa: BLE001
            pass
    return None, mode


def _push_dag_run(context, ok: bool):
    try:
        dag_run = context.get("dag_run")
        seconds = None
        start, end = getattr(dag_run, "start_date", None), getattr(dag_run, "end_date", None)
        if start and not end:  # gọi từ task cuối (run chưa đóng): tính tới hiện tại
            from datetime import datetime

            end = datetime.now(start.tzinfo)
        if start and end:
            seconds = (end - start).total_seconds()
        uid, mode = _ctx_run_meta(context)
        _post_run_metrics(
            _dag_id(context),
            dag_run_lines(
                _dag_id(context),
                ok,
                int(time.time()),
                seconds,
                schedule_seconds(context),
                schedule_label(context),
                run_id=uid,
                mode=mode,
            ),
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không đẩy được trạng thái run: %s", exc)


def on_dag_success(context):
    mark_run_finished(context, True)


def mark_run_finished(context, ok: bool) -> None:
    """Đặt trạng thái DAG run (Success/Failed) từ task trên worker.

    Callback cấp DAG (on_dag_success/on_dag_failure) chạy trong dag-processor; nếu callback đó lỗi (vd plugin vừa sửa
    mà dag-processor chưa nạp lại) thì lakehouse_run_state kẹt ở Running. Task cuối (gold_commit) và callback lỗi của
    task (chỉ gọi khi đã hết retry) cũng đặt trạng thái, nên panel Run History luôn về Success/Failed.
    """
    _push_dag_run(context, ok)
    try:
        import ops_tables as flog

        uid, mode = _ctx_run_meta(context)
        exc = context.get("exception")
        flog.upsert_pipeline_run(
            uid,
            "SUCCEEDED" if ok else "FAILED",
            dag_id=_dag_id(context),
            airflow_run_id=context.get("run_id") or getattr(context.get("dag_run"), "run_id", "") or "",
            mode=mode,
            error_code="" if ok else str(getattr(exc, "code", type(exc).__name__ if exc else "")),
        )
    except Exception as exc2:  # noqa: BLE001
        log.warning("Không ghi được pipeline_runs: %s", exc2)


def on_dag_failure(context):
    mark_run_finished(context, False)


def on_task_start(context):
    try:
        start = getattr(context.get("dag_run"), "start_date", None)
        started = int(start.timestamp()) if start else int(time.time())
        uid, mode = _ctx_run_meta(context)
        _post_run_metrics(
            _dag_id(context),
            run_started_lines(
                _dag_id(context),
                started,
                schedule_seconds(context),
                schedule_label(context),
                run_id=uid,
                mode=mode,
            ),
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không đẩy được trạng thái running: %s", exc)


def on_failure(context):
    import bronze_ingest_tasks as ops
    import ops_tables as flog

    exc = context.get("exception")
    message = re.sub(r"^\[ERROR_CODE=[^\]]*\]\s*\[CATEGORY=[^\]]*\]\s*", "", str(exc)) if exc else ""
    category = getattr(exc, "category", "unknown")
    code = getattr(exc, "code", type(exc).__name__ if exc else "UNKNOWN")
    dag_id = _dag_id(context)
    ti = context.get("ti")
    task_id = getattr(ti, "task_id", "") or ""
    airflow_run_id = context.get("run_id") or getattr(context.get("dag_run"), "run_id", "") or ""
    uid, _ = _ctx_run_meta(context)
    layer = flog.layer_of(dag_id + " " + task_id)
    pipeline = f"olist_{layer}" if layer in ("bronze", "silver", "gold") else dag_id
    base = ops._labels(pipeline=pipeline, dag_id=dag_id, task_id=task_id)
    err_labels = ops._labels(
        category=category,
        error_code=code,
        error_message=ops._clean(message),
        run_id=uid or "",
        airflow_run_id=airflow_run_id,
    )
    now = int(time.time())
    lines = [
        f"lakehouse_job_last_status{{{base}}} 0",
        f"lakehouse_job_last_run_timestamp{{{base}}} {now}",
        f"lakehouse_job_last_error_info{{{base},{err_labels}}} 1",
    ]
    ops._post_metrics(dag_id, "POST", lines)
    flog.record_failure(context, layer)
    mark_run_finished(context, False)


def on_success(context):
    import bronze_ingest_tasks as ops

    try:
        dag_id = _dag_id(context)
        ti = context.get("ti")
        base = ops._labels(pipeline=dag_id, dag_id=dag_id, task_id=getattr(ti, "task_id", ""))
        now = int(time.time())
        lines = [
            f"lakehouse_job_last_status{{{base}}} 1",
            f"lakehouse_job_last_run_timestamp{{{base}}} {now}",
            f"lakehouse_job_last_success_timestamp{{{base}}} {now}",
            f"lakehouse_job_last_error_info{{{base},{ops._labels(category='ok', error_code='OK', error_message='')}}} 0",
        ]
        ops._post_metrics(dag_id, "PUT", lines)
    except Exception as exc:  # noqa: BLE001
        log.warning("Không đẩy được trạng thái thành công: %s", exc)
