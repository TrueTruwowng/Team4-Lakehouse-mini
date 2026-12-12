"""Bronze v6 ingestion operations for Airflow (upsert-only, external UUID batch_id, lookback window)."""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone

from task_logging import echo, get_logger, local_time_str, local_tz

log = get_logger("bronze")

JOBS_DIR = os.environ.get("OLIST_BRONZE_JOBS_DIR", "/opt/airflow/spark-jobs")
APP = f"{JOBS_DIR}/ingest_olist.py"
PROFILE = "olist"
EXPECTED_TABLES = 8
PUSHGATEWAY_URL = os.environ.get("PUSHGATEWAY_URL", "http://pushgateway:9091").rstrip("/")
CLUSTER_POLL_SECONDS = int(os.environ.get("OLIST_BRONZE_CLUSTER_POLL", "15"))
NO_WORKER_GRACE_SECONDS = int(os.environ.get("OLIST_BRONZE_NO_WORKER_GRACE", "120"))

NO_CHANGE_CODES = {"NO_NEW_SCN", "EMPTY_SCN_INTERVAL"}
SUCCESS_CODES = {"ALREADY_SUCCEEDED"}
RETRY_CODES = {"LOCK_BUSY"}
RETRYABLE_CATEGORIES = {"infrastructure", "transient"}
HISTORY_CODES = {"ORA-01555", "ORA-08180", "ORA-08181", "ORA-01466", "ORA-08103", "ORA-30052"}


def _undo_exhausted(error: dict) -> bool:
    code = str(error.get("code", ""))
    if code in HISTORY_CODES:
        return True
    try:
        sys.path.insert(0, JOBS_DIR)
        from bronze_ingest.contract import unavailable_snapshot

        return unavailable_snapshot(Exception(code + " " + str(error.get("message", ""))))
    except Exception:
        return False
    finally:
        if sys.path and sys.path[0] == JOBS_DIR:
            sys.path.pop(0)


def _category(code: str, error: dict) -> str:
    if "SCHEMA" in code or code in {"CONTRACT_DRIFT", "INVALID_BASELINE", "BASELINE_SCHEMA_REQUIRED", "BRONZE_SCHEMA_ERROR"}:
        return "schema"
    if _undo_exhausted(error) or code == "BATCH_INVALID":
        return "history"
    if code in {
        "DATA_QUALITY_FAILED",
        "SOURCE_COUNT_MISMATCH",
        "RECONCILIATION_FAILED",
        "INCOMPLETE_OUTPUTS",
        "INVALID_VIEW",
    }:
        return "data_quality"
    if (
        code
        in {
            "RECOVERY_REQUIRED",
            "COMMIT_UNKNOWN",
            "LOCK_LOST",
            "LAYOUT_MIGRATION_REQUIRED",
            "BASELINE_SWITCH_REQUIRED",
            "CURRENT_BASELINE_REQUIRED",
            "BATCH_SUPERSEDED",
            "ARCHIVED_BATCH",
            "TARGET_HEAD_CHANGED",
            "INCREMENTAL_RETRY_REQUIRED",
            "BATCH_MODE_CONFLICT",
        }
        or code.startswith("WATERMARK")
    ):
        return "state"
    return "ingest_error"


def schema_error_rows(events: list[dict] | None, limit: int = 5) -> str:
    """Tóm tắt các dòng lỗi schema (sự kiện schema_error_row) để đưa vào thông báo lỗi / Grafana / Discord."""
    rows = [e for e in events or [] if e.get("event") == "schema_error_row"]
    parts = []
    for e in rows[:limit]:
        pk = json.dumps(e.get("record_pk") or {}, ensure_ascii=False, separators=(",", ":"))
        parts.append(f"{e.get('table')} {pk} ({', '.join(e.get('schema_errors') or [])})")
    if len(rows) > limit:
        parts.append(f"... và {len(rows) - limit} dòng khác (xem log task)")
    return "; ".join(parts)


def is_retryable(action: str, category: str) -> bool:
    """Airflow có nên tự retry không: chỉ lỗi tạm thời/hạ tầng (cùng --batch-id nên retry chạy tiếp đúng batch)."""
    return action == "retry" or category in RETRYABLE_CATEGORIES


def classify(exit_code: int, failure: dict | None, events: list[dict] | None = None) -> tuple[str, str, str]:
    if exit_code == 0:
        return "success", "ok", "OK"
    if not failure:
        return "fail", "infrastructure", f"SPARK_SUBMIT_EXIT_{exit_code}"
    error = failure.get("error") or {}
    code = str(error.get("code") or "UNKNOWN")
    if code in SUCCESS_CODES:
        return "success", "ok", code
    if code in NO_CHANGE_CODES:
        return "no_changes", "no_change", code
    if code in RETRY_CODES:
        return "retry", "transient", code
    if _undo_exhausted(error):
        return "fail", "history", code
    return "fail", _category(code, error), code


def _connect_postgres():
    import psycopg

    user, password = os.environ.get("INGEST_CONTROL_USER", ""), os.environ.get("INGEST_CONTROL_PASSWORD", "")
    if not user or not password:
        raise _fail("config", "MISSING_CONFIG", "INGEST_CONTROL_USER/PASSWORD not set in airflow-worker.")
    return psycopg.connect(
        host="postgres",
        port=5432,
        dbname="lakehouse_control",
        user=user,
        password=password,
        connect_timeout=10,
    )


def _fetch_one_query(cur, sql, params=()):
    cur.execute(sql, params)
    row = cur.fetchone()
    return dict(zip([d.name for d in cur.description], row)) if row else None


def _spark_master() -> str:
    try:
        try:
            from airflow.sdk import BaseHook
        except ImportError:
            from airflow.hooks.base import BaseHook
        c = BaseHook.get_connection("spark_default")
        if c.host:
            host = c.host if c.host.startswith("spark://") else f"spark://{c.host}"
            return f"{host}:{c.port}" if c.port else host
    except Exception:
        pass
    return "spark://spark-master-1:7077"


def _py_files() -> str:
    path = f"/tmp/olist_bronze_ingest_{os.getpid()}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        root = f"{JOBS_DIR}/bronze_ingest"
        for base, _, files in os.walk(root):
            for name in files:
                if name.endswith((".py", ".sql")):
                    full = os.path.join(base, name)
                    z.write(full, os.path.relpath(full, JOBS_DIR))
    return path


def _alive_workers() -> int | None:
    host = _spark_master().replace("spark://", "").split(":")[0].split(",")[0]
    try:
        with urllib.request.urlopen(f"http://{host}:8080/json/", timeout=5) as resp:
            data = json.loads(resp.read().decode())
        if data.get("status") != "ALIVE":
            return None
        return int(data.get("aliveworkers", 0))
    except Exception:
        return None


def _stop_driver(proc, reason: str):
    if proc.poll() is not None:
        return
    log.warning("Stopping spark-submit: %s", reason)
    try:
        proc.send_signal(signal.SIGINT)
        proc.wait(timeout=60)
    except Exception:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except Exception:
            proc.kill()


def run_job(job_args: list[str], name: str, app: str = APP, keep_events: bool = False) -> dict:
    alive = _alive_workers()
    if not alive:
        raise _retry("infrastructure", "SPARK_NO_WORKERS", "Spark master unreachable or 0 workers ALIVE.")
    if alive < 2:
        log.warning("Only %s/2 Spark workers ALIVE.", alive)
    py_files = _py_files()
    cmd = [
        "spark-submit",
        "--master",
        _spark_master(),
        "--deploy-mode",
        "client",
        "--name",
        name,
        "--py-files",
        py_files,
        app,
        *job_args,
    ]
    log.info("Command: %s", " ".join(cmd))
    started = time.monotonic()
    events, failure = [], None
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        env=os.environ.copy(),
    )
    done, lost_all = threading.Event(), threading.Event()

    def watchdog():
        since = None
        while not done.wait(CLUSTER_POLL_SECONDS):
            alive_now = _alive_workers()
            if alive_now:
                since = None
                continue
            since = since or time.monotonic()
            if time.monotonic() - since >= NO_WORKER_GRACE_SECONDS:
                lost_all.set()
                _stop_driver(proc, f"0 workers ALIVE for over {NO_WORKER_GRACE_SECONDS}s")
                return

    threading.Thread(target=watchdog, name="spark-cluster-watchdog", daemon=True).start()
    try:
        for line in proc.stdout:
            echo(log, line)
            if line.startswith('{"at":'):
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                events.append(event)
                if event.get("event") == "job_failed":
                    failure = event
        code = proc.wait()
    finally:
        done.set()
        _stop_driver(proc, "task ended or cancelled while driver was running")
        try:
            os.remove(py_files)
        except OSError:
            pass

    if lost_all.is_set():
        raise _retry("infrastructure", "SPARK_NO_WORKERS_DURING_RUN", "All Spark workers lost during run.")

    action, category, error_code = classify(code, failure, events)
    result = {
        "exit_code": code,
        "seconds": round(time.monotonic() - started, 1),
        "action": action,
        "category": category,
        "code": error_code,
    }
    for e in events:
        if e.get("event") in (
            "run_started",
            "batch_succeeded",
            "already_completed",
            "incremental_initialized",
            "scn_window",
        ):
            result.update(
                {
                    k: e[k]
                    for k in (
                        "batch_id",
                        "run_id",
                        "source_scn",
                        "scn_from",
                        "lookback_scn",
                        "mode",
                        "rows",
                        "delta_rows",
                        "state_rows",
                        "tables",
                    )
                    if k in e
                }
            )
    if failure:
        result.update({k: failure[k] for k in ("batch_id", "run_id", "table") if failure.get(k)})
        err_obj = failure.get("error") or {}
        if err_obj.get("message"):
            result["error_message"] = err_obj["message"]
        bad_rows = schema_error_rows(events)
        if bad_rows:
            result["error_message"] = (result.get("error_message") or "") + " Dòng lỗi: " + bad_rows
    if keep_events:
        result["events"] = events
    if action in ("success", "no_changes"):
        return result
    msg = result.get("error_message") or (
        f"[{category}/{error_code}] {os.path.basename(app)} {' '.join(job_args)} exited with {code}"
    )
    # Lỗi tạm thời/hạ tầng thì để Airflow retry (cùng --batch-id nên Bronze chạy tiếp đúng batch);
    # lỗi dữ liệu/schema/lịch sử undo/cấu hình thì fail ngay vì retry cũng ra cùng kết quả.
    if is_retryable(action, category):
        raise _retry(category, error_code, msg)
    raise _fail(category, error_code, msg)


def _exc_classes():
    try:
        from airflow.sdk.exceptions import AirflowException, AirflowFailException, AirflowSkipException
    except ImportError:
        from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
    return AirflowException, AirflowFailException, AirflowSkipException


def _fail(category, code, message):
    """Lỗi cần người xử lý (dữ liệu, cấu hình, trạng thái): AirflowFailException, Airflow KHÔNG retry."""
    _, fail_cls, _ = _exc_classes()
    exc = fail_cls(f"[ERROR_CODE={code}] [CATEGORY={category}] {message}")
    exc.category, exc.code = category, code
    return exc


def _retry(category, code, message):
    """Lỗi hạ tầng/tạm thời: AirflowException thường, Airflow retry theo `retries` của task (pipeline: 2 lần)."""
    base, _, _ = _exc_classes()
    exc = base(f"[ERROR_CODE={code}] [CATEGORY={category}] {message}")
    exc.category, exc.code = category, code
    return exc


def _backfill_already_covered(scn_at: int, current_scn: int, watermark_scn: int) -> bool:
    """Return True if a recent SUCCEEDED incremental batch already covered scn_at and no newer SCN exists."""
    if current_scn > watermark_scn:
        return False
    try:
        with _connect_postgres() as conn, conn.cursor() as cur:
            row = _fetch_one_query(
                cur,
                """SELECT batch_id::text FROM ingestion_batches
                   WHERE source_profile = %s AND status = 'SUCCEEDED' AND mode = 'INCREMENTAL'
                     AND source_scn >= %s
                     AND coalesce(lookback_scn, scn_from) <= %s
                   ORDER BY created_at DESC LIMIT 1""",
                (PROFILE, watermark_scn, scn_at),
            )
            return row is not None
    except Exception:  # noqa: BLE001
        return False


def run_bronze_for_mode(**context) -> dict:
    """Unified Bronze task for olist_lakehouse_pipeline (Single Run daily/full & native Airflow 3 Backfill)."""
    import ops_tables as flog
    import dbt_runner as runner

    guard_plan = context["ti"].xcom_pull(task_ids="guard") or {}
    params = context.get("params") or {}
    effective_mode = guard_plan.get("effective_mode") or str(params.get("mode", "daily")).strip().lower()
    backfill_at_vn = guard_plan.get("backfill_at_vn")
    backfill_offset = guard_plan.get("backfill_offset") or "+07:00"  # run tạo trước khi có backfill_offset
    dag_id = context["dag"].dag_id
    airflow_run_id = context["run_id"]
    uid = runner.run_uuid(dag_id, airflow_run_id)

    flog.upsert_run_status(
        uid, "bronze", "RUNNING", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=effective_mode
    )
    ti = context.get("ti")
    if ti is not None and int(getattr(ti, "try_number", 1) or 1) > 1:
        flog.upsert_pipeline_run(
            uid, "RUNNING", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=effective_mode
        )

    if effective_mode == "full":
        res = run_job(["new", "--batch-id", uid], "olist-bronze-full", keep_events=True)
        log.info("%s", bronze_summary(res, effective_mode))
        res.pop("events", None)
        run_job(
            ["init-incremental", "--baseline-id", uid, "--replace-baseline"],
            "olist-bronze-init-incremental",
        )
        flog.upsert_run_status(
            uid, "bronze", "SUCCEEDED", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=effective_mode
        )
        return {**res, "batch_id": uid, "mode": "FULL", "status": "OK"}

    if effective_mode == "backfill_window":
        if not backfill_at_vn:
            raise _fail("config", "INVALID_BACKFILL", "Thiếu backfill_at_vn từ task guard.")
        probe = run_job(
            ["scn-window", "--at", backfill_at_vn, "--offset", backfill_offset],
            "olist-bronze-scn-window",
            keep_events=True,
        )
        ev = next((e for e in probe.get("events", []) if e.get("event") == "scn_window"), None)
        if not ev:
            raise _fail("state", "PLAN_MISSING", "scn-window không trả kết quả.")
        if ev.get("expired"):
            raise _fail(
                "history",
                "UNDO_EXPIRED",
                f"Undo Oracle hết hạn cho mốc {backfill_at_vn} ({backfill_offset}): {ev.get('why')}. "
                "Thu hẹp khoảng ngày Backfill hoặc dùng Single Run (mode=full, confirm=FULL_RESYNC).",
            )
        scn_at = int(ev["scn_at"])
        current_scn = int(ev["current_scn"])
        watermark_scn = int(ev["watermark_scn"])
        if _backfill_already_covered(scn_at, current_scn, watermark_scn):
            log.info(
                "Backfill slot %s (SCN %s) đã được phủ bởi batch trước (watermark=%s, current=%s) -> NO_CHANGES.",
                backfill_at_vn,
                scn_at,
                watermark_scn,
                current_scn,
            )
            flog.upsert_run_status(
                uid, "bronze", "NO_CHANGES", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=effective_mode
            )
            return {"batch_id": uid, "mode": "INCREMENTAL", "status": "NO_CHANGES", "covered_by_prior_batch": True}
        lookback = ev.get("lookback_scn")
        args = ["incremental", "--batch-id", uid]
        if lookback is not None:
            args += ["--lookback-scn", str(int(lookback))]
        res = run_job(args, "olist-bronze-backfill-window", keep_events=True)
    else:
        res = run_job(["incremental", "--batch-id", uid], "olist-bronze-incremental", keep_events=True)

    status = "NO_CHANGES" if res.get("action") == "no_changes" else "OK"
    log.info("%s", bronze_summary(res, effective_mode))
    res.pop("events", None)
    flog.upsert_run_status(
        uid,
        "bronze",
        "NO_CHANGES" if status == "NO_CHANGES" else "SUCCEEDED",
        dag_id=dag_id,
        airflow_run_id=airflow_run_id,
        mode=effective_mode,
    )
    return {**res, "batch_id": uid, "mode": "INCREMENTAL", "status": status}


def bronze_summary(res: dict, mode: str) -> str:
    """Tổng kết một lần chạy Bronze cho log: batch, khoảng SCN, thời lượng và bảng số dòng theo bảng."""
    from task_logging import format_row_changes

    head = [
        f"Bronze [{res.get('code') or res.get('action')}] batch_id={res.get('batch_id')} mode={res.get('mode') or mode}",
        f"  SCN: {res.get('scn_from') or '-'} -> {res.get('source_scn') or '-'}"
        + (f" (đọc lại từ SCN {res['lookback_scn']} - Backfill)" if res.get("lookback_scn") else ""),
        f"  Thời lượng spark-submit: {res.get('seconds')} giây; số dòng thay đổi (delta): {res.get('delta_rows', '-')}; "
        f"tổng số dòng Bronze sau batch: {res.get('state_rows', '-')}",
    ]
    rows, deleted = [], []
    for e in res.get("events") or []:
        if e.get("event") != "table_checked":
            continue
        ch = e.get("changes") or {}
        before, after = ch.get("before_count"), e.get("target_count")
        captured = int(e.get("captured_count") or 0)
        row = {"table": e.get("table"), "before": before, "after": after, "input": captured}
        if before is not None and after is not None:
            row["net"] = int(after) - int(before)
            if row["net"] >= 0:
                row["inserted"] = row["net"]
                row["updated"] = max(int(ch.get("upsert_count", captured) or 0) - row["net"], 0)
        rows.append(row)
        if int(e.get("deleted_keys_ignored") or 0):
            deleted.append(f"{e.get('table')}={e.get('deleted_keys_ignored')}")
    if rows:
        head.append(format_row_changes("  Số dòng theo bảng (Đầu vào = số dòng đổi ở Oracle được ghi vào batch):", rows))
    if deleted:
        head.append("  Khóa bị XÓA ở Oracle, Bronze bỏ qua theo thiết kế (chỉ nhận thêm/sửa): " + ", ".join(deleted))
    return "\n".join(head)


# --------------------------------------------------------------------------- Pushgateway helpers
def _labels(**kv) -> str:
    return ",".join(
        f'{k}="{str(v).replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"'
        for k, v in kv.items()
    )


def _schedule_interval(context) -> int:
    try:
        return max(int((context["data_interval_end"] - context["data_interval_start"]).total_seconds()), 0)
    except Exception:
        return 0


def _base_labels(context, pipeline="olist_bronze") -> str:
    ti = context.get("ti")
    return _labels(pipeline=pipeline, dag_id=getattr(ti, "dag_id", ""), task_id=getattr(ti, "task_id", ""))


def _clean(text, limit: int = 220) -> str:
    try:
        import ops_tables as _flog

        text = _flog.summarize_error(text, limit)
    except Exception:  # noqa: BLE001
        pass
    text = re.sub(r"\s+", " ", str(text)).strip()
    return text if len(text) <= limit else text[: limit - 1] + "…"


FRESHNESS_LAYERS = ("bronze", "silver", "gold")


def data_as_of_lines(layer: str, as_of_epoch: float, source_scn) -> list[str]:
    """Metric độ mới: tầng `layer` đang phản ánh Oracle tới thời điểm vật lý `as_of_epoch`.

    Mốc là `ingestion_batches.created_at` của batch Bronze có `source_scn` tương ứng: batch được đăng ký
    ngay sau khi lấy SCN hiện tại của Oracle, nên đó là giờ thật lúc chụp dữ liệu nguồn.
    Độ trễ (giây) = time() - metric; lệch giữa hai tầng = hiệu hai metric.
    """
    if layer not in FRESHNESS_LAYERS:
        raise ValueError(f"layer phải thuộc {FRESHNESS_LAYERS}")
    base = _labels(layer=layer)
    now = datetime.now(timezone.utc)
    tz = local_tz()
    offset = int(now.astimezone(tz).utcoffset().total_seconds())
    return [
        "# TYPE lakehouse_timezone_offset_seconds gauge",
        f"lakehouse_timezone_offset_seconds{{{_labels(timezone=tz.key)}}} {offset}",
        "# TYPE lakehouse_data_as_of_timestamp gauge",
        f"lakehouse_data_as_of_timestamp{{{base}}} {float(as_of_epoch):.0f}",
        "# TYPE lakehouse_data_source_scn gauge",
        f"lakehouse_data_source_scn{{{base}}} {int(source_scn)}",
    ]


def push_data_as_of(layer: str, source_scn) -> float | None:
    """Tra giờ chụp của batch Bronze có `source_scn` rồi đẩy metric độ mới. Lỗi chỉ ghi cảnh báo, không làm fail task."""
    if source_scn in (None, ""):
        log.warning("Freshness %s: thiếu source_scn, bỏ qua.", layer)
        return None
    try:
        with _connect_postgres() as conn, conn.cursor() as cur:
            row = _fetch_one_query(
                cur,
                """SELECT EXTRACT(EPOCH FROM created_at) AS as_of FROM ingestion_batches
                    WHERE source_profile = %s AND status = 'SUCCEEDED' AND source_scn = %s
                    ORDER BY created_at LIMIT 1""",
                (PROFILE, int(source_scn)),
            )
        if not row:
            log.warning("Freshness %s: không tìm thấy batch Bronze SUCCEEDED có source_scn=%s.", layer, source_scn)
            return None
        as_of = float(row["as_of"])
        _post_metrics(f"olist_freshness_{layer}", "PUT", data_as_of_lines(layer, as_of, source_scn))
        log.info(
            "Freshness %s: dữ liệu phản ánh Oracle tới %s (SCN %s), trễ %.0f phút so với hiện tại.",
            layer,
            local_time_str(as_of),
            source_scn,
            (time.time() - as_of) / 60,
        )
        return as_of
    except Exception as exc:  # noqa: BLE001 - metric phụ trợ, không chặn pipeline
        log.warning("Freshness %s: không đẩy được metric: %s", layer, exc)
        return None


def _post_metrics(job_name: str, method: str, lines: list[str]):
    body = ("\n".join(lines) + "\n").encode()
    req = urllib.request.Request(
        f"{PUSHGATEWAY_URL}/metrics/job/{job_name}",
        data=body,
        method=method,
        headers={"Content-Type": "text/plain; version=0.0.4"},
    )
    try:
        urllib.request.urlopen(req, timeout=10).read()
    except Exception as exc:
        log.warning("Pushgateway push failed: %s", exc)


def push_metrics(
    job_name,
    status,
    context,
    category="ok",
    code="OK",
    batch=None,
    rows=None,
    checks=None,
    batch_id="",
    message="",
):
    base = _base_labels(context)
    now = int(time.time())
    dag_id = getattr(context.get("dag"), "dag_id", "") or getattr(context.get("ti"), "dag_id", "")
    airflow_run_id = context.get("run_id") or getattr(context.get("dag_run"), "run_id", "") or ""
    run_uid = batch_id
    if not run_uid and dag_id and airflow_run_id:
        try:
            import dbt_runner as _runner

            run_uid = _runner.run_uuid(dag_id, airflow_run_id)
        except Exception:  # noqa: BLE001
            run_uid = ""
    err = _labels(
        category=category,
        error_code=code,
        error_message=_clean(message),
        run_id=run_uid or "",
        airflow_run_id=airflow_run_id,
    )
    lines = [
        f"lakehouse_job_last_status{{{base}}} {status}",
        f"lakehouse_job_last_run_timestamp{{{base}}} {now}",
        f"lakehouse_job_last_error_info{{{base},{err}}} {0 if status else 1}",
    ]
    interval = _schedule_interval(context)
    if interval:
        lines.append(f"lakehouse_job_schedule_interval_seconds{{{base}}} {interval}")
    if status:
        lines.append(f"lakehouse_job_last_success_timestamp{{{base}}} {now}")
    if batch:
        lines.append(
            f"lakehouse_job_batch_info{{{base},{_labels(batch_id=batch_id, mode=batch.get('mode', 'INCREMENTAL'))}}} 1"
        )
        if batch.get("seconds") is not None:
            lines.append(f"lakehouse_job_duration_seconds{{{base}}} {float(batch['seconds']):.1f}")
        if batch.get("source_scn") is not None:
            lines.append(f"lakehouse_job_watermark_scn{{{base}}} {int(batch['source_scn'])}")
    for r in rows or []:
        t = _labels(table=r["table"], result_kind=r.get("result_kind", "DATA"))
        for kind, key in (
            ("source", "source_count"),
            ("captured", "captured_count"),
            ("bronze_live", "target_count"),
        ):
            if key in r and r[key] is not None:
                lines.append(f"lakehouse_job_rows{{{base},{t},{_labels(kind=kind)}}} {int(r[key])}")
    for name, ok in (checks or {}).items():
        lines.append(f"lakehouse_job_check_status{{{base},{_labels(check=name)}}} {int(bool(ok))}")
    _post_metrics(job_name, "PUT" if status else "POST", lines)


def on_failure(context):
    exc = context.get("exception")
    category = getattr(exc, "category", "unknown")
    code = getattr(exc, "code", type(exc).__name__ if exc else "UNKNOWN")
    job_name = context["dag"].dag_id if context.get("dag") else "olist_bronze"
    message = re.sub(r"^\[ERROR_CODE=[^\]]*\]\s*\[CATEGORY=[^\]]*\]\s*", "", str(exc)) if exc else ""
    push_metrics(job_name, 0, context, category=category, code=code, message=message)
    try:
        import ops_tables as flog

        flog.record_failure(context, "bronze")
    except Exception as exc2:  # noqa: BLE001
        log.warning("Run failure log: bỏ qua (%s)", exc2)
    try:
        import dag_callbacks as tops

        tops.mark_run_finished(context, False)
    except Exception as exc3:  # noqa: BLE001
        log.warning("Pipeline run status (FAILED): bỏ qua (%s)", exc3)
