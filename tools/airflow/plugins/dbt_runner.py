"""Airflow runner calling tools/dbt/run_dbt.py step-by-step with shared UUID5 and structured error.kind."""
from __future__ import annotations

import os
import sys
import time
import uuid

from task_logging import format_row_changes, get_logger, local_tz, utc_offset_str
import dag_callbacks as tops

log = get_logger("runner")

REPO = os.environ.get("LAKEHOUSE_REPO_MOUNT_PATH", "/opt/lakehouse-repo").rstrip("/")
RUN_DBT_SCRIPT = f"{REPO}/tools/dbt/run_dbt.py"
RUN_UUID_NAMESPACE = uuid.UUID("7f3b9a40-9e42-4c2d-9f31-4169c25b8d01")

SUCCESS_STATUSES = {"OK", "NO_CHANGES", "ALREADY_DONE"}

ERROR_KIND_TO_CATEGORY = {
    "THRESHOLD": "data_quality",
    "STRUCTURAL": "schema",
    "AUDIT": "data_quality",
    "BLOCKED": "state",
    "UNCERTAIN_WRITER": "ops",
    "INFRA": "infrastructure",
}
# Chỉ lỗi hạ tầng được Airflow tự retry. THRESHOLD/STRUCTURAL/AUDIT (dữ liệu), BLOCKED (run khác đang chặn)
# và UNCERTAIN_WRITER (writer cũ có thể còn chạy) phải có người xử lý nên fail ngay.
RETRYABLE_KINDS = frozenset({"INFRA"})


def run_uuid(dag_id: str, airflow_run_id: str) -> str:
    """Deterministic UUID5 shared across Bronze batch_id, Silver/Gold run_id, wap_silver_<uuid>/wap_gold_<uuid>, quarantine, and ops tables."""
    return str(uuid.uuid5(RUN_UUID_NAMESPACE, f"{dag_id}:{airflow_run_id}"))


def validate_pipeline_params(params: dict, run_type: str = "manual") -> str:
    """Validate Single Run params or native Airflow 3 Backfill run_type; return effective_mode."""
    rtype = str(getattr(run_type, "value", run_type) or "manual").strip().lower()
    if rtype == "backfill":
        return "backfill_window"
    mode = str((params or {}).get("mode", "daily") or "daily").strip().lower()
    if mode not in ("daily", "full"):
        raise ValueError(
            f"Single Run chỉ hỗ trợ mode=daily hoặc mode=full (nhận '{mode}'). "
            "Muốn replay theo khoảng ngày hãy dùng tab Backfill (From → To)."
        )
    confirm = str((params or {}).get("confirm") or "").strip()
    if mode == "full" and confirm != "FULL_RESYNC":
        raise ValueError("mode=full yêu cầu confirm=FULL_RESYNC.")
    return mode


def invoke_dbt(args: list[str], timeout: int = tops.LAUNCHER_TIMEOUT) -> tops.LauncherResult:
    log.info("run_dbt.py %s", " ".join(args))
    return tops.run_process([sys.executable, "-u", RUN_DBT_SCRIPT, *args], timeout=timeout)


def _fail_from_result(layer: str, step: str, res: tops.LauncherResult):
    import bronze_ingest_tasks as ops

    if res.timed_out:
        # Quá giờ thì writer có thể còn chạy: không tự retry, người vận hành kiểm tra rồi clear task.
        return ops._fail("ops", f"{layer.upper()}_{step.upper()}_TIMEOUT", "run_dbt.py vượt timeout; kiểm tra writer.")
    doc = res.doc or {}
    err = doc.get("error") or {}
    kind = str(err.get("kind") or "INFRA")
    code = f"{layer.upper()}_{kind}"
    category = ERROR_KIND_TO_CATEGORY.get(kind, "infrastructure")
    msg = err.get("message") or (res.stderr_lines[-1] if res.stderr_lines else f"run_dbt.py {layer} {step} thất bại (exit {res.code}).")
    if kind in RETRYABLE_KINDS:
        # Lỗi hạ tầng: Airflow retry theo `retries` của task; cùng UUID nên runner chạy tiếp đúng bước đó (idempotent).
        return ops._retry(category, code, msg)
    return ops._fail(category, code, msg)


def _push_silver_table_metrics(
    table: str,
    checks: dict,
    status_ok: bool,
    run_id: str = "",
    airflow_run_id: str = "",
):
    import bronze_ingest_tasks as ops

    base = ops._labels(
        pipeline="olist_silver",
        table=table,
        run_id=run_id,
        airflow_run_id=airflow_run_id,
    )
    if not status_ok and not checks:
        # Lỗi hạ tầng / fail sớm chưa thu thập được thống kê: chỉ đánh dấu audit_status=0 bằng POST, không ghi đè các bộ đếm về 0.
        ops._post_metrics(
            f"olist_silver_table/table/{table}",
            "POST",
            [f"lakehouse_silver_audit_status{{{base}}} 0"],
        )
        return
    inp = int(checks.get("input_count") or 0)
    rej = int(checks.get("rejected_count") or 0)
    new_rej = int(checks.get("new_rejected_count") or 0)
    thresh = int(checks.get("threshold_rows") or 0)
    by_reason = checks.get("rejected_by_reason") or {}
    lines = [
        f"lakehouse_silver_input_rows{{{base}}} {inp}",
        f"lakehouse_silver_threshold_rows{{{base}}} {thresh}",
        f"lakehouse_silver_new_rejected_rows{{{base}}} {new_rej}",
        f"lakehouse_silver_audit_status{{{base}}} {1 if status_ok else 0}",
    ]
    if by_reason:
        for reason, cnt in sorted(by_reason.items()):
            lines.append(
                f"lakehouse_silver_rejected_rows{{{base},{ops._labels(reason=reason)}}} {int(cnt)}"
            )
    else:
        lines.append(f'lakehouse_silver_rejected_rows{{{base},reason="NONE"}} 0')
    if rej == 0:
        lines.append(f"lakehouse_silver_rejected_total_rows{{{base}}} 0")
    else:
        lines.append(f"lakehouse_silver_rejected_total_rows{{{base}}} {rej}")
    ops._post_metrics(f"olist_silver_table/table/{table}", "PUT", lines)


def _push_unresolved_metric(layer: str, run_id: str | None, blocked: bool):
    import bronze_ingest_tasks as ops

    val = 1 if blocked else 0
    lines = [
        f'lakehouse_unresolved_run{{layer="{layer}",run_id="{run_id or ""}"}} {val}'
    ]
    ops._post_metrics(f"olist_unresolved/layer/{layer}", "PUT", lines)


def commit_metric_lines(layer: str, dag_id: str, doc: dict, seconds: float, now: int | None = None) -> tuple[list[str], str]:
    """Metric tổng kết tầng sau commit và phương thức đẩy (PUT thay cả nhóm / POST chỉ cập nhật metric có trong lần đẩy).

    - row_counts lấy từ checks (commit OK) hoặc từ bảng changes (NO_CHANGES vẫn biết số dòng hiện tại).
    - ALREADY_DONE (chạy lại run đã commit) không có số dòng: dùng POST để không xóa mất số dòng/check của lần commit thật.
    - Đẩy kèm lakehouse_job_check_status (panel Checks) và lakehouse_job_batch_info (panel Last ... Batch).
    """
    import bronze_ingest_tasks as ops

    now = int(time.time()) if now is None else now
    status = doc.get("status")
    base = ops._labels(pipeline=f"olist_{layer}", dag_id=dag_id, task_id=f"{layer}_commit")
    checks = doc.get("checks") or {}
    rows = dict(checks.get("row_counts") or {})
    if not rows:
        rows = {c["table"]: c.get("after") for c in doc.get("changes") or [] if c.get("table")}
    lines = [
        f"lakehouse_job_last_status{{{base}}} 1",
        f"lakehouse_job_last_run_timestamp{{{base}}} {now}",
        f"lakehouse_job_last_success_timestamp{{{base}}} {now}",
        f"lakehouse_job_duration_seconds{{{base}}} {seconds:.1f}",
        f'lakehouse_job_last_error_info{{{base},category="ok",error_code="OK",error_message=""}} 0',
    ]
    if doc.get("source_scn"):
        lines.append(f"lakehouse_job_watermark_scn{{{base}}} {int(doc['source_scn'])}")
    for tbl, cnt in sorted(rows.items()):
        if isinstance(cnt, int):
            lines.append(f"lakehouse_job_rows{{{base},{ops._labels(table=tbl, kind=layer)}}} {cnt}")
    if status in ("OK", "NO_CHANGES"):
        # Commit chỉ xảy ra khi mọi audit (test dbt + hợp đồng + đối soát + ngưỡng) đã đạt.
        check_values = {
            "audit_passed": 1,
            "tests_passed": 1 if checks.get("tests_total", 0) == checks.get("tests_passed", 0) else 0,
            "snapshots_unchanged": 1 if checks.get("snapshots_unchanged", True) else 0,
        }
        for name, value in check_values.items():
            lines.append(f"lakehouse_job_check_status{{{base},{ops._labels(check=name)}}} {value}")
        info = ops._labels(batch_id=doc.get("run_id") or "", mode=status, source_scn=str(doc.get("source_scn") or ""))
        lines.append(f"lakehouse_job_batch_info{{{base},{info}}} 1")
    return lines, ("PUT" if status in ("OK", "NO_CHANGES") else "POST")


def _push_layer_commit_metrics(layer: str, context, doc: dict, seconds: float):
    import bronze_ingest_tasks as ops

    lines, method = commit_metric_lines(layer, context["dag"].dag_id, doc, seconds)
    ops._post_metrics(f"olist_{layer}_commit", method, lines)


def _push_freshness(layer: str, doc: dict) -> None:
    """Sau commit OK hoặc NO_CHANGES: đẩy giờ vật lý mà tầng đang phản ánh Oracle (ALREADY_DONE đã đẩy ở lần trước)."""
    import bronze_ingest_tasks as ops

    if doc.get("status") in ("OK", "NO_CHANGES"):
        ops.push_data_as_of(layer, doc.get("source_scn"))


def guard_pipeline(**context) -> dict:
    """Validate Single Run / native Airflow 3 Backfill, compute shared UUID5, and block if unresolved run exists."""
    from datetime import datetime, timedelta, timezone
    import bronze_ingest_tasks as ops

    dag_id = context["dag"].dag_id
    airflow_run_id = context["run_id"]
    dag_run = context.get("dag_run")
    raw_run_type = getattr(dag_run, "run_type", "manual")
    run_type = str(getattr(raw_run_type, "value", raw_run_type) or "manual").strip().lower()
    uid = run_uuid(dag_id, airflow_run_id)

    try:
        effective_mode = validate_pipeline_params(context.get("params") or {}, run_type=run_type)
    except ValueError as exc:
        raise ops._fail("config", "INVALID_PARAMS", str(exc))

    backfill_at_vn = None
    backfill_offset = None
    if effective_mode == "backfill_window":
        backfill_obj = getattr(dag_run, "backfill", None)
        if getattr(backfill_obj, "run_backwards", False):
            raise ops._fail(
                "config",
                "INVALID_BACKFILL",
                "Không hỗ trợ Run Backwards cho pipeline theo SCN watermark. Tắt tùy chọn Run Backwards rồi chạy lại.",
            )
        logical_date = getattr(dag_run, "logical_date", None) or context.get("logical_date")
        if logical_date is None:
            raise ops._fail("config", "INVALID_BACKFILL", "Thiếu logical_date cho lượt Backfill.")
        now_utc = datetime.now(timezone.utc)
        ld_utc = logical_date.astimezone(timezone.utc) if logical_date.tzinfo else logical_date.replace(tzinfo=timezone.utc)
        if ld_utc > now_utc + timedelta(minutes=5):
            raise ops._fail(
                "config",
                "INVALID_BACKFILL",
                f"Mốc Backfill {ld_utc.isoformat()} nằm ở tương lai; chỉ được replay tới thời điểm hiện tại.",
            )
        # Mốc của slot theo múi giờ vận hành (.env LAKEHOUSE_TIMEZONE) kèm độ lệch UTC để Bronze dò SCN đúng giờ.
        backfill_at_vn = ld_utc.astimezone(local_tz()).strftime("%Y-%m-%d %H:%M:%S")
        backfill_offset = utc_offset_str(ld_utc)

    for layer in ("silver", "gold"):
        res = invoke_dbt([layer, "status"])
        if res.code != 0 or not res.doc:
            raise _fail_from_result(layer, "status", res)
        active = res.doc.get("active_run")
        if active and active.get("run_id") != uid:
            _push_unresolved_metric(layer, active.get("run_id"), True)
            raise ops._fail(
                "state",
                f"{layer.upper()}_BLOCKED",
                f"Có run {layer} chưa xử lý: {active.get('run_id')} (status={active.get('status')}, "
                f"phase={active.get('phase')}). Dùng DAG olist_recovery (action={layer}_abandon hoặc {layer}_resume_publish) trước.",
            )
        _push_unresolved_metric(layer, None, False)

    # Lịch sử run (iceberg.ops.pipeline_runs): ghi RUNNING + giờ bắt đầu thật của DAG run.
    flog_start = getattr(dag_run, "start_date", None)
    try:
        import ops_tables as flog

        flog.upsert_pipeline_run(
            uid, "RUNNING", dag_id=context["dag"].dag_id, airflow_run_id=context["run_id"],
            mode=effective_mode, started_at=flog_start,
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không ghi được pipeline_runs (RUNNING): %s", exc)
    mode_text = {
        "daily": "daily: Bronze incremental (dòng đổi từ lần trước) -> Silver tích lũy -> Gold",
        "full": "full: Bronze chụp lại toàn bộ Oracle -> Silver full (thay checkpoint) -> Gold",
        "backfill_window": f"backfill: đọc lại mọi khóa đổi ở Oracle từ mốc {backfill_at_vn} ({backfill_offset}) tới hiện tại",
    }.get(effective_mode, effective_mode)
    log.info(
        "Guard OK\n  UUID của run (Bronze batch_id = Silver/Gold run_id): %s\n  Airflow run_type: %s\n  Chế độ: %s\n"
        "  Không có run Silver/Gold nào khác đang dở (đã kiểm state Silver và Gold).",
        uid,
        run_type,
        mode_text,
    )
    return {
        "run_id": uid,
        "run_type": run_type,
        "effective_mode": effective_mode,
        "backfill_at_vn": backfill_at_vn,
        "backfill_offset": backfill_offset,
    }


UNIT_STEPS = ("write", "audit", "publish")


def mark_running_after_retry(layer: str, step: str, uid: str, context, mode: str) -> None:
    """Một bước write/audit/publish chạy lại (retry hoặc clear) thành công: đưa run về RUNNING.

    Lần thử trước đã ghi FAILED vào iceberg.ops.run_status; nếu không ghi đè, Grafana hiện run đang chạy là FAILED
    cho tới khi commit. Chỉ gọi khi try_number > 1 để không tốn một lệnh beeline cho mọi task.
    """
    import ops_tables as flog

    ti = context.get("ti")
    if step not in UNIT_STEPS or ti is None or int(getattr(ti, "try_number", 1) or 1) <= 1:
        return
    flog.upsert_run_status(
        uid, layer, "RUNNING", dag_id=context["dag"].dag_id, airflow_run_id=context["run_id"], mode=mode
    )
    flog.upsert_pipeline_run(
        uid, "RUNNING", dag_id=context["dag"].dag_id, airflow_run_id=context["run_id"], mode=mode
    )


def begin_unchanged(layer: str, step: str, context) -> dict | None:
    """Khi `<layer>_begin` đã trả NO_CHANGES cho cả run, write/audit/publish không cần gọi runner.

    Commit của run NO_CHANGES không đòi từng bảng/hạng đã publish, nên bỏ qua an toàn; tiết kiệm
    một lần khởi động container runner cho mỗi task (24 task Silver + 9 task Gold).
    """
    if step not in UNIT_STEPS:
        return None
    ti = context.get("ti")
    begin = (ti.xcom_pull(task_ids=f"{layer}_begin") if ti else None) or {}
    if begin.get("status") != "NO_CHANGES":
        return None
    return {"status": "NO_CHANGES", "layer": layer, "step": step, "skipped_runner": True}


# Test hợp đồng (singular test) gom nhiều quy tắc trong một câu SQL; in kèm danh sách quy tắc để log tự giải thích.
CONTRACT_RULES = {
    "assert_silver_full_contract": "ứng viên khớp đúng tập kỳ vọng (payload_or_lineage), không trùng khóa chính (duplicate_pk), "
    "không lỗi cấu trúc (structural_invalid), không còn dòng mang mã lỗi trên Silver (row_quality_leak)",
    "assert_silver_quarantine_contract": "quarantine khớp đúng tập dòng lỗi kỳ vọng (quarantine_payload_or_lineage), không trùng đầu vào, "
    "bảo toàn số dòng đầu vào = chấp nhận + cách ly, chưa vượt ngưỡng dừng (conservation_or_threshold)",
    "assert_gold_core_contract": "tổng hợp theo đơn (số item/payment/review, tổng tiền) khớp Silver (order_aggregate_payload)",
    "assert_gold_marts_contract": "fact/mart không trùng khóa, công thức giá trị đơn và các chỉ số M01–M40 khớp dữ liệu nguồn",
}


def test_label(unique_id: str) -> str:
    """test.lakehouse.not_null_orders_order_id.5fb22c2782 -> not_null_orders_order_id."""
    name = unique_id.removeprefix("test.lakehouse.")
    head, _, tail = name.rpartition(".")
    return head if head and len(tail) == 10 and all(c in "0123456789abcdef" for c in tail) else name


def format_tests_passed(unit: str, tests: list[str]) -> str:
    labels = sorted({test_label(t) for t in tests})
    lines = [f"Test đạt [{unit}] ({len(labels)}):"]
    for name in labels:
        rules = CONTRACT_RULES.get(name)
        lines.append(f"  PASS {name}" + (f" — {rules}" if rules else ""))
    return "\n".join(lines)


def format_silver_begin(doc: dict, uid: str) -> str:
    status = doc.get("status")
    lines = [f"Silver begin [{status}] run_id={uid} mode={doc.get('mode')}"]
    if status == "ALREADY_DONE":
        lines.append("  Run này đã commit xong trước đó: các bước sau trả ALREADY_DONE, không ghi lại gì.")
        return "\n".join(lines)
    lines.append(
        f"  Đọc Bronze batch {doc.get('batch_id')}: các dòng có _source_scn > {doc.get('scn_floor')} "
        f"(checkpoint Silver) tới SCN {doc.get('source_scn')}; chuỗi batch: {doc.get('chain') or '-'}"
    )
    deltas = doc.get("delta_counts") or {}
    if deltas:
        lines.append("  Số dòng thay đổi (delta) theo bảng: " + ", ".join(f"{t}={n}" for t, n in deltas.items()))
    if status == "NO_CHANGES":
        lines.append("  Không bảng nào có dòng mới: write/audit/publish bỏ qua, commit chỉ dời mốc batch, giữ snapshot Silver.")
    else:
        lines.append(f"  Nhánh WAP: wap_silver_{uid.replace('-', '')} (ghi + audit trên nhánh, main chỉ đổi ở publish)")
    return "\n".join(lines)


def format_gold_begin(doc: dict) -> str:
    status = doc.get("status")
    lines = [f"Gold begin [{status}] run_id={doc.get('run_id')}"]
    if status == "NO_CHANGES":
        lines.append("  Snapshot Silver không đổi so với lần dựng Gold trước: bỏ qua dựng lại Gold.")
    elif status == "ALREADY_DONE":
        lines.append("  Run này đã commit Gold trước đó: không ghi lại gì.")
    else:
        lines.append(f"  Đọc checkpoint Silver run {doc.get('silver_run_id')} (dữ liệu Oracle tới SCN {doc.get('source_scn')})")
        snaps = doc.get("silver_snapshots") or {}
        if snaps:
            lines.append("  Snapshot Silver được ghim (Gold đọc đúng các snapshot này, không đọc main đang chạy):")
            lines += [f"    {t}: {sid}" for t, sid in snaps.items()]
        if doc.get("branch"):
            lines.append(f"  Nhánh WAP Gold: {doc['branch']}")
    return "\n".join(lines)


def format_write(layer: str, unit: str, doc: dict, uid: str, delta: int | None) -> str:
    status = doc.get("status")
    branch = f"wap_{layer}_{uid.replace('-', '')}"
    if status == "NO_CHANGES":
        return f"Write {layer} {unit} [NO_CHANGES]: không có dòng thay đổi, không ghi."
    if status == "ALREADY_DONE":
        return f"Write {layer} {unit} [ALREADY_DONE]: run đã commit, không ghi lại."
    if layer == "silver":
        ws = doc.get("write_stats") or {}
        prev_snap = doc.get("previous_snapshot")
        cand_snap = doc.get("candidate_snapshot")
        target_tbl = ws.get("target_table") or f"iceberg.silver.{unit}"
        q_tbl = ws.get("quarantine_table") or "iceberg.silver_quarantine.rejected_records"
        lines = [
            f"Write silver {unit} [{status}]: ghi lên nhánh {branch}, snapshot ứng viên {cand_snap}"
            + (f" (trước: {prev_snap})" if prev_snap else "")
            + (f"; đầu vào {delta} dòng thay đổi (dòng sạch lên nhánh, dòng lỗi vào quarantine)." if delta is not None else ".")
        ]
        if ws:
            q_rows = int(ws.get("quarantine_rows") or 0)
            net = ws.get("net_rows")
            net_txt = f"{int(net):+d}" if net is not None else "-"
            lines.append(
                f"  Đích Silver (WAP): {target_tbl} | trước={ws.get('before_rows', '-')} -> sau={ws.get('after_rows', '-')} (chênh lệch {net_txt})"
            )
            by_reason = ws.get("quarantine_by_reason") or {}
            reason_txt = ", ".join(f"{k}={v}" for k, v in sorted(by_reason.items())) if by_reason else "không có"
            lines.append(
                f"  Đích Quarantine (main): {q_tbl} | vào quarantine={q_rows} dòng ({reason_txt})"
            )
            for s in ws.get("quarantine_samples") or []:
                lines.append(
                    f"    - [{s.get('status')}] {s.get('reason_code')} | pk={s.get('record_pk')} | {s.get('reason_detail')}"
                )
        if doc.get("log_file") or doc.get("state_file"):
            lines.append(
                f"  Lưu vết: log={doc.get('log_file', '-')} | state={doc.get('state_file', '-')}"
            )
        return "\n".join(lines)
    snaps = doc.get("candidate_snapshots") or {}
    rcounts = doc.get("row_counts") or {}
    body = "\n".join(
        f"    iceberg.gold.{m}: snapshot={sid}" + (f" ({rcounts[m]:,} dòng)" if m in rcounts else "")
        for m, sid in snaps.items()
    )
    extra = (
        f"\n  Lưu vết: log={doc.get('log_file', '-')} | state={doc.get('state_file', '-')}"
        if (doc.get("log_file") or doc.get("state_file"))
        else ""
    )
    return f"Write gold {unit} [{status}]: dựng {len(snaps)} model lên nhánh {branch}, snapshot ứng viên:\n{body}{extra}"


def format_publish(layer: str, unit: str, doc: dict) -> str | None:
    if doc.get("status") not in ("OK", "ALREADY_DONE"):
        return None
    if layer == "silver" and doc.get("snapshot_id"):
        return f"Publish silver {unit}: main {doc.get('previous_snapshot')} -> {doc.get('snapshot_id')} (fast_forward)"
    snaps, prev = doc.get("snapshots") or {}, doc.get("previous_snapshots") or {}
    if snaps:
        return "Publish gold " + unit + ": main của từng bảng\n" + "\n".join(
            f"    {m}: {prev.get(m)} -> {sid}" for m, sid in snaps.items()
        )
    return None


def log_step_result(layer: str, step: str, unit: str | None, doc: dict) -> None:
    """In số dòng ra log task: audit (đầu vào/chấp nhận/cách ly), publish và commit (bảng trước/sau/thay đổi)."""
    status = doc.get("status")
    if step == "audit" and unit:
        chk = doc.get("checks") or {}
        if layer == "silver":
            log.info(
                "Audit %s %s [%s]: đầu vào=%s, chấp nhận=%s, cách ly=%s (mới=%s), ngưỡng dừng=%s, số dòng ứng viên=%s",
                layer, unit, status, chk.get("input_count"), chk.get("accepted_count"),
                chk.get("rejected_count"), chk.get("new_rejected_count"), chk.get("threshold_rows"),
                chk.get("row_count"),
            )
            reasons = chk.get("rejected_by_reason") or {}
            if reasons:
                log.info("Cách ly theo mã lỗi [%s]: %s", unit, ", ".join(f"{k}={v}" for k, v in sorted(reasons.items())))
        elif chk.get("row_counts"):
            log.info("Audit %s %s [%s]: số dòng ứng viên %s", layer, unit, status, chk.get("row_counts"))
        if doc.get("tests_passed"):
            log.info("%s", format_tests_passed(f"{layer} {unit}", doc["tests_passed"]))
        warn_tests = (chk.get("warnings") or {}).get("dbt_warn_tests") or {}
        if warn_tests:
            summary = ", ".join(f"{k.split('.')[-1]}={v}" for k, v in sorted(warn_tests.items()))
            log.warning("Cảnh báo DQ nghiệp vụ (dbt severity=warn) [%s %s]: %s", layer, unit, summary)
        elif status == "NO_CHANGES":
            log.info("Audit %s %s: không có dòng thay đổi nên không chạy test.", layer, unit)
        return
    if step == "publish" and unit:
        text = format_publish(layer, unit, doc)
        if text:
            log.info("%s", text)
    changes = doc.get("changes")
    if step in ("publish", "commit") and changes:
        title = f"{layer.capitalize()} {step}{' ' + unit if unit else ''} [{status}] run_id={doc.get('run_id')}"
        log.info("%s", format_row_changes(title, changes))
        if step == "publish" and doc.get("resolved_quarantine_rows"):
            log.info("Dòng quarantine tự RESOLVED nhờ lần publish này: %s", doc["resolved_quarantine_rows"])


def silver_step(step: str, table: str | None = None, **context) -> dict:
    import ops_tables as flog

    dag_id = context["dag"].dag_id
    airflow_run_id = context["run_id"]
    uid = run_uuid(dag_id, airflow_run_id)
    mode = str((context.get("params") or {}).get("mode", "daily")).strip().lower()
    started = time.monotonic()

    skipped = begin_unchanged("silver", step, context)
    if skipped is not None:
        log.info("Silver %s %s: silver_begin trả NO_CHANGES (không có dòng Bronze mới) -> bỏ qua, không gọi runner.", step, table or "")
        return {**skipped, "run_id": uid, "table": table}

    args = ["silver", step, "--run-id", uid]
    if step == "begin":
        silver_mode = "full" if mode == "full" else "incremental"
        args += ["--mode", silver_mode]
        if silver_mode == "full":
            args += ["--batch-id", uid, "--replace-checkpoint"]
        flog.upsert_run_status(
            uid, "silver", "RUNNING", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=mode
        )
    elif table:
        args += ["--table", table]

    res = invoke_dbt(args)
    if res.code != 0 or not res.doc or res.doc.get("status") not in SUCCESS_STATUSES:
        err = (res.doc or {}).get("error") or {}
        if step == "audit" and table:
            fail_checks = (res.doc or {}).get("checks") or {}
            if fail_checks:
                log.warning(
                    "Audit silver %s [FAILED]: đầu vào=%s, chấp nhận=%s, cách ly=%s (mới=%s), ngưỡng dừng=%s, theo mã lỗi=%s",
                    table,
                    fail_checks.get("input_count"),
                    fail_checks.get("accepted_count"),
                    fail_checks.get("rejected_count"),
                    fail_checks.get("new_rejected_count"),
                    fail_checks.get("threshold_rows"),
                    fail_checks.get("rejected_by_reason"),
                )
            _push_silver_table_metrics(
                table,
                fail_checks,
                status_ok=False,
                run_id=uid,
                airflow_run_id=airflow_run_id,
            )
        if err.get("kind") in ("THRESHOLD", "STRUCTURAL", "AUDIT", "UNCERTAIN_WRITER"):
            _push_unresolved_metric("silver", uid, True)
        flog.upsert_run_status(
            uid,
            "silver",
            "FAILED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=mode,
            error_kind=f'SILVER_{err.get("kind") or "INFRA"}',
            error_message=str(err.get("message") or ""),
        )
        raise _fail_from_result("silver", step, res)

    doc = res.doc
    if step == "begin":
        log.info("%s", format_silver_begin(doc, uid))
    log_step_result("silver", step, table, doc)
    if step == "write" and table:
        begin = (context["ti"].xcom_pull(task_ids="silver_begin") or {}) if context.get("ti") else {}
        log.info("%s", format_write("silver", table, doc, uid, (begin.get("delta_counts") or {}).get(table)))
    mark_running_after_retry("silver", step, uid, context, mode)
    if step == "audit" and table:
        _push_silver_table_metrics(
            table,
            doc.get("checks") or {},
            status_ok=True,
            run_id=uid,
            airflow_run_id=airflow_run_id,
        )
    elif step == "commit":
        _push_unresolved_metric("silver", None, False)
        _push_layer_commit_metrics("silver", context, doc, time.monotonic() - started)
        _push_freshness("silver", doc)
        flog.upsert_run_status(
            uid,
            "silver",
            "NO_CHANGES" if doc.get("status") == "NO_CHANGES" else "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=mode,
        )
    return doc


def gold_step(step: str, tier: str | None = None, **context) -> dict:
    import ops_tables as flog

    dag_id = context["dag"].dag_id
    airflow_run_id = context["run_id"]
    uid = run_uuid(dag_id, airflow_run_id)
    mode = str((context.get("params") or {}).get("mode", "daily")).strip().lower()
    started = time.monotonic()

    skipped = begin_unchanged("gold", step, context)
    if skipped is not None:
        log.info("Gold %s %s: gold_begin trả NO_CHANGES (snapshot Silver không đổi) -> bỏ qua, không gọi runner.", step, tier or "")
        return {**skipped, "run_id": uid, "table": tier}

    args = ["gold", step, "--run-id", uid]
    if step == "begin":
        flog.upsert_run_status(
            uid, "gold", "RUNNING", dag_id=dag_id, airflow_run_id=airflow_run_id, mode=mode
        )
    elif tier:
        args += ["--tier", tier]

    res = invoke_dbt(args)
    if res.code != 0 or not res.doc or res.doc.get("status") not in SUCCESS_STATUSES:
        err = (res.doc or {}).get("error") or {}
        if err.get("kind") in ("AUDIT", "STRUCTURAL", "UNCERTAIN_WRITER"):
            _push_unresolved_metric("gold", uid, True)
        flog.upsert_run_status(
            uid,
            "gold",
            "FAILED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=mode,
            error_kind=f'GOLD_{err.get("kind") or "INFRA"}',
            error_message=str(err.get("message") or ""),
        )
        raise _fail_from_result("gold", step, res)

    doc = res.doc
    if step == "begin":
        log.info("%s", format_gold_begin(doc))
    log_step_result("gold", step, tier, doc)
    if step == "write" and tier:
        log.info("%s", format_write("gold", tier, doc, uid, None))
    mark_running_after_retry("gold", step, uid, context, mode)
    if step == "commit":
        _push_unresolved_metric("gold", None, False)
        _push_layer_commit_metrics("gold", context, doc, time.monotonic() - started)
        _push_freshness("gold", doc)
        tops.mark_run_finished(context, True)  # gold_commit là task cuối của DAG run
        flog.upsert_run_status(
            uid,
            "gold",
            "NO_CHANGES" if doc.get("status") == "NO_CHANGES" else "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=mode,
        )
    return doc

