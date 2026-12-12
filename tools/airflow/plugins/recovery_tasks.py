"""Diagnosis and recovery operations for the unified Olist Lakehouse pipeline (Bronze / Silver / Gold / JSON state).

Pure helpers (`validate_recovery_params`, `build_diagnosis`, `format_diagnosis_report`)
have no Airflow/Spark/Postgres imports so unit tests run offline.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import uuid
from typing import Any

from task_logging import get_logger
from pipeline_dag_builder import GOLD_TIERS, SILVER_TABLE_ORDER

log = get_logger("recovery")

ACTIONS = (
    "diagnose",
    "bronze_recover_writer",
    "bronze_retry_batch",
    "bronze_abandon_batch",
    "silver_abandon",
    "silver_resume_publish",
    "gold_abandon",
    "gold_resume_publish",
    "recover_state",
    "quarantine_reject",
)

ACTIONS_REQUIRING_TARGET = frozenset(
    {
        "bronze_recover_writer",
        "bronze_retry_batch",
        "bronze_abandon_batch",
        "silver_abandon",
        "silver_resume_publish",
        "gold_abandon",
        "gold_resume_publish",
        "quarantine_reject",
    }
)

# quarantine_reject: đánh dấu REJECTED (bỏ hẳn) các dòng quarantine đang PENDING/DEAD của một run Silver đã kết thúc.
QUARANTINE_TABLE = "iceberg.silver_quarantine.rejected_records"
REJECTABLE_STATUSES = ("PENDING", "DEAD")
REASON_CODES = (
    "REQUIRED_NULL",
    "INVALID_FORMAT",
    "INVALID_RANGE",
    "INVALID_DATE",
    "INVALID_ORDER_STATUS",
    "INVALID_PAYMENT_TYPE",
    "ORPHAN_FK",
)
MIN_REJECT_REASON_CHARS = 10

ACTIONS_REQUIRING_CONFIRM = frozenset(
    {
        "bronze_recover_writer",
        "bronze_abandon_batch",
        "silver_abandon",
        "gold_abandon",
        "recover_state",
    }
)

BRANCH_TASK_IDS = {action: ("diagnose_only" if action == "diagnose" else action) for action in ACTIONS}

BRONZE_ABANDON_ERROR_CODES = frozenset(
    {
        "BRONZE_SCHEMA_ERROR",
        "BATCH_INVALID",
        "DATA_QUALITY_FAILED",
        "SOURCE_COUNT_MISMATCH",
        "ORA-01555",
        "ORA-08180",
        "ORA-08181",
        "ORA-01466",
    }
)


# --------------------------------------------------------------------------- Pure / offline helpers
def validate_recovery_params(
    action: str | None,
    target_id: str | None = None,
    confirm_writer_stopped: bool = False,
) -> dict[str, Any]:
    """Validate and normalize olist_recovery parameters."""
    act = str(action or "diagnose").strip().lower()
    if act not in ACTIONS:
        raise ValueError(f"action không hợp lệ '{act}'. Hỗ trợ: {', '.join(ACTIONS)}.")

    tid = str(target_id).strip() if target_id is not None else ""
    if act in ACTIONS_REQUIRING_TARGET:
        if not tid:
            raise ValueError(f"action={act} bắt buộc phải nhập target_id (UUID).")
        try:
            uuid.UUID(tid)
        except ValueError as exc:
            raise ValueError(f"target_id '{tid}' không phải UUID hợp lệ.") from exc

    confirmed = bool(confirm_writer_stopped)
    if act in ACTIONS_REQUIRING_CONFIRM and not confirmed:
        raise ValueError(
            f"action={act} yêu cầu confirm_writer_stopped=true "
            "(xác nhận mọi Spark/dbt writer liên quan đã dừng hẳn)."
        )

    return {
        "action": act,
        "target_id": tid or None,
        "confirm_writer_stopped": confirmed,
        "branch_task_id": BRANCH_TASK_IDS[act],
    }


# Khóa chính của 8 bảng Silver, đúng thứ tự cột mà Silver dùng để dựng record_pk (de_worker.SILVER_PK / to_json(named_struct)).
# Bộ cột khóa của các bảng khác nhau, nên một record_pk tự cho biết nó thuộc bảng nào.
SILVER_PK = {
    "product_category_name_translation": ("product_category_name",),
    "customers": ("customer_id",),
    "sellers": ("seller_id",),
    "products": ("product_id",),
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
}
INT_PK_COLUMNS = frozenset({"order_item_id", "payment_sequential"})
_TABLE_BY_PK_KEYS = {frozenset(cols): table for table, cols in SILVER_PK.items()}


def normalize_record_pk(text: str) -> tuple[str, str]:
    """Chuẩn hóa một record_pk người dùng nhập về đúng chuỗi Silver lưu. Trả (bảng, record_pk chuẩn).

    Chấp nhận khoảng trắng tùy ý, thứ tự khóa tùy ý, số viết dạng chuỗi ("1"); xuất JSON gọn
    {"cột":giá_trị,...} theo thứ tự cột khóa của bảng, số nguyên không có ngoặc kép (giống to_json của Spark).
    """
    try:
        parsed = json.loads(text)
    except ValueError as exc:
        raise ValueError(f"record_pk không phải JSON hợp lệ (chép cột record_pk trên Grafana): {text}") from exc
    if not isinstance(parsed, dict) or not parsed:
        raise ValueError(f'record_pk phải là object JSON khóa chính, ví dụ {{"order_id":"..."}}: {text}')
    table = _TABLE_BY_PK_KEYS.get(frozenset(parsed))
    if table is None:
        known = "; ".join(f"{t}: {', '.join(c)}" for t, c in SILVER_PK.items())
        raise ValueError(f"record_pk {text} không khớp bộ cột khóa của bảng Silver nào ({known}).")
    ordered = {}
    for col in SILVER_PK[table]:
        value = parsed[col]
        if col in INT_PK_COLUMNS:
            try:
                value = int(str(value).strip())
            except ValueError as exc:
                raise ValueError(f"{col} trong record_pk phải là số nguyên: {text}") from exc
        elif value is None or not str(value).strip():
            raise ValueError(f"{col} trong record_pk không được rỗng: {text}")
        else:
            value = str(value).strip()
        ordered[col] = value
    return table, json.dumps(ordered, separators=(",", ":"), ensure_ascii=False)


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [x for x in value.splitlines()]
    return [str(x) for x in value]


def validate_reject_selection(
    table_names: Any = None,
    record_pks: Any = None,
    reason_code: str | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """Kiểm tra lựa chọn dòng cho quarantine_reject.

    - table_names: một hoặc nhiều bảng Silver (chuỗi, danh sách, hoặc mỗi dòng một bảng). Để trống = mọi bảng của run
      (khi có record_pks thì lấy đúng các bảng mà các khóa thuộc về).
    - record_pks: mỗi dòng một khóa JSON; tự chuẩn hóa (khoảng trắng, thứ tự cột, số). Khóa phải thuộc bảng đã chọn.
    - reason_code: chọn mọi dòng có mã lỗi này trong các bảng đã chọn. Cần record_pks hoặc reason_code (hoặc cả hai).
    - reason: bắt buộc, ít nhất MIN_REJECT_REASON_CHARS ký tự.
    """
    tables: list[str] = []
    for raw in _as_list(table_names):
        for name in re.split(r"[,\s]+", raw.strip()):
            if not name:
                continue
            if name not in SILVER_PK:
                raise ValueError(f"Bảng '{name}' không phải bảng Silver. Chọn trong: {', '.join(SILVER_TABLE_ORDER)}.")
            if name not in tables:
                tables.append(name)
    pks: list[str] = []
    pk_tables: list[str] = []
    for raw in _as_list(record_pks):
        text = raw.strip()
        if not text:
            continue
        table, pk = normalize_record_pk(text)
        if tables and table not in tables:
            raise ValueError(f"record_pk {text} thuộc bảng {table}, không nằm trong table_names đã chọn ({', '.join(tables)}).")
        if pk not in pks:
            pks.append(pk)
        if table not in pk_tables:
            pk_tables.append(table)
    code = str(reason_code or "").strip().upper() or None
    if code is not None and code not in REASON_CODES:
        raise ValueError(f"reason_code không hợp lệ '{code}'. Hỗ trợ: {', '.join(REASON_CODES)}.")
    if not pks and code is None:
        raise ValueError("quarantine_reject cần record_pks (một hoặc nhiều dòng) hoặc reason_code để chọn dòng.")
    why = re.sub(r"\s+", " ", str(reason or "")).strip()
    if len(why) < MIN_REJECT_REASON_CHARS:
        raise ValueError(f"quarantine_reject bắt buộc ghi lý do (tối thiểu {MIN_REJECT_REASON_CHARS} ký tự).")
    if not tables:
        tables = pk_tables if pks and code is None else list(SILVER_TABLE_ORDER)
    ordered_tables = [t for t in SILVER_TABLE_ORDER if t in tables]
    return {"table_names": ordered_tables, "record_pks": pks, "reason_code": code, "reason": why}


def build_reject_sql(run_id: str, selection: dict[str, Any], actor: str) -> tuple[str, str]:
    """Trả (câu đếm theo bảng, câu UPDATE) đánh REJECTED đúng các dòng PENDING/DEAD đã chọn của run."""
    from ops_tables import sql_str

    rid = str(uuid.UUID(str(run_id)))
    tables = selection.get("table_names") or []
    if not tables:
        raise ValueError("Thiếu table_names trong lựa chọn quarantine_reject.")
    where = [
        f"run_id = {sql_str(rid)}",
        "table_name IN (" + ", ".join(sql_str(t) for t in tables) + ")",
        "status IN (" + ", ".join(sql_str(s) for s in REJECTABLE_STATUSES) + ")",
    ]
    if selection.get("record_pks"):
        where.append("record_pk IN (" + ", ".join(sql_str(pk) for pk in selection["record_pks"]) + ")")
    if selection.get("reason_code"):
        where.append(f"reason_code = {sql_str(selection['reason_code'])}")
    cond = " AND ".join(where)
    count_sql = f"SELECT table_name, count(*) AS n FROM {QUARANTINE_TABLE} WHERE {cond} GROUP BY table_name"
    update_sql = (
        f"UPDATE {QUARANTINE_TABLE} SET status = 'REJECTED', rejected_at = current_timestamp(), "
        f"rejected_by = {sql_str(actor)}, rejected_reason = {sql_str(selection['reason'])} WHERE {cond}"
    )
    return count_sql, update_sql


def _extract_error_code(error_obj: Any) -> str:
    if isinstance(error_obj, dict):
        return str(error_obj.get("code") or error_obj.get("kind") or "").strip()
    return str(error_obj or "").strip()


def build_diagnosis(
    bronze_unresolved: list[dict] | None,
    bronze_failed_batches: list[dict] | None,
    bronze_watermark: dict | None,
    silver_status: dict | None,
    gold_status: dict | None,
    live_containers: list[str] | None = None,
    errors: list[str] | None = None,
) -> dict[str, Any]:
    """Analyze Bronze/Silver/Gold health and produce prioritized recovery recommendations."""
    unresolved = list(bronze_unresolved or [])
    failed_batches = list(bronze_failed_batches or [])
    containers = list(live_containers or [])
    err_list = list(errors or [])
    recommendations: list[dict[str, Any]] = []

    if err_list and any("state" in e.lower() or "json" in e.lower() for e in err_list):
        recommendations.append(
            {
                "priority": 1,
                "layer": "system",
                "action": "recover_state",
                "target_id": None,
                "confirm_writer_stopped": True,
                "reason": "Không đọc được state.json của Silver/Gold; cần recover_state để đối chiếu Iceberg và dựng lại JSON.",
            }
        )

    for run in unresolved:
        recommendations.append(
            {
                "priority": 10,
                "layer": "bronze",
                "action": "bronze_recover_writer",
                "target_id": run.get("run_id"),
                "confirm_writer_stopped": True,
                "reason": (
                    f"Run Bronze {run.get('run_id')} (batch={run.get('batch_id')}) đang ở "
                    f"status={run.get('status')}, recovery_required={run.get('recovery_required')}."
                ),
            }
        )

    for batch in failed_batches:
        bid = batch.get("batch_id")
        bstatus = str(batch.get("status") or "")
        ecode = _extract_error_code(batch.get("error"))
        if bstatus == "INVALID" or ecode in BRONZE_ABANDON_ERROR_CODES:
            recommendations.append(
                {
                    "priority": 20,
                    "layer": "bronze",
                    "action": "bronze_abandon_batch",
                    "target_id": bid,
                    "confirm_writer_stopped": True,
                    "reason": (
                        f"Batch Bronze {bid} đang {bstatus} (lỗi={ecode or 'DATA/SCHEMA'}). "
                        "Sửa dữ liệu nguồn trên Oracle rồi chạy bronze_abandon_batch (tự trả các bảng ghi dở về S0)."
                    ),
                }
            )
        else:
            recommendations.append(
                {
                    "priority": 20,
                    "layer": "bronze",
                    "action": "bronze_retry_batch",
                    "target_id": bid,
                    "confirm_writer_stopped": False,
                    "reason": (
                        f"Batch Bronze {bid} đang {bstatus} (lỗi={ecode or 'INFRA'}). "
                        "Dùng bronze_retry_batch nếu lỗi hạ tầng tạm thời, hoặc bronze_abandon_batch nếu đã sửa nguồn Oracle."
                    ),
                }
            )

    for layer, st in (("silver", silver_status), ("gold", gold_status)):
        active = (st or {}).get("active_run")
        if not active:
            continue
        rid = active.get("run_id")
        phase = str(active.get("phase") or "").upper()
        astatus = str(active.get("status") or "")
        if phase == "PUBLISH":
            recommendations.append(
                {
                    "priority": 30 if layer == "silver" else 40,
                    "layer": layer,
                    "action": f"{layer}_resume_publish",
                    "target_id": rid,
                    "confirm_writer_stopped": False,
                    "reason": (
                        f"Run {layer} {rid} đang dừng giữa pha PUBLISH (status={astatus}). "
                        f"KHÔNG abandon; dùng {layer}_resume_publish để publish nốt và commit."
                    ),
                }
            )
        else:
            recommendations.append(
                {
                    "priority": 30 if layer == "silver" else 40,
                    "layer": layer,
                    "action": f"{layer}_abandon",
                    "target_id": rid,
                    "confirm_writer_stopped": True,
                    "reason": (
                        f"Run {layer} {rid} lỗi trước publish (phase={phase or 'UNKNOWN'}, status={astatus}). "
                        f"Dùng {layer}_abandon để đánh DEAD quarantine và mở chặn (lượt sau chạy tích lũy không cần Full)."
                    ),
                }
            )

    recommendations.sort(key=lambda item: item["priority"])
    healthy = len(recommendations) == 0 and len(err_list) == 0
    diag = {
        "healthy": healthy,
        "live_writer_containers": containers,
        "bronze": {
            "watermark": bronze_watermark,
            "unresolved_runs": unresolved,
            "failed_batches": failed_batches,
        },
        "silver": {
            "active_run": (silver_status or {}).get("active_run"),
            "checkpoint": (silver_status or {}).get("checkpoint"),
        },
        "gold": {
            "active_run": (gold_status or {}).get("active_run"),
            "checkpoint": (gold_status or {}).get("checkpoint"),
            "stale": (gold_status or {}).get("stale"),
        },
        "errors": err_list,
        "recommendations": recommendations,
    }
    diag["summary"] = format_diagnosis_report(diag)
    return diag


def format_diagnosis_report(diag: dict[str, Any]) -> str:
    """Format a readable Vietnamese diagnostic report for Airflow task logs."""
    lines = ["=== BÁO CÁO CHẨN ĐOÁN LAKEHOUSE (Bronze / Silver / Gold) ==="]
    lines.append(f"Trạng thái tổng thể: {'SẠCH (không bị chặn)' if diag['healthy'] else 'CẦN XỬ LÝ'}")

    containers = diag.get("live_writer_containers") or []
    if containers:
        lines.append(f"CẢNH BÁO — Container writer đang chạy: {', '.join(containers)}")
    else:
        lines.append("Container writer (lakehouse-silver/gold-*): không có container đang chạy.")

    wm = (diag.get("bronze") or {}).get("watermark")
    if wm:
        lines.append(
            f"Bronze watermark: current_scn={wm.get('current_scn')} | last_batch={wm.get('last_batch_id')} | baseline={wm.get('baseline_batch_id')}"
        )
    else:
        lines.append("Bronze watermark: CHƯA KHỞI TẠO (cần chạy mode=full lần đầu).")

    b_unres = (diag.get("bronze") or {}).get("unresolved_runs") or []
    b_fail = (diag.get("bronze") or {}).get("failed_batches") or []
    lines.append(f"Bronze unresolved runs: {len(b_unres)} | failed/pending/invalid batches: {len(b_fail)}")

    for layer in ("silver", "gold"):
        sec = diag.get(layer) or {}
        act = sec.get("active_run")
        chk = sec.get("checkpoint")
        chk_txt = f"run={chk.get('run_id')} scn={chk.get('source_scn')}" if chk else "chưa có"
        act_txt = (
            f"run={act.get('run_id')} status={act.get('status')} phase={act.get('phase')}"
            if act
            else "không có"
        )
        stale_txt = f" | stale={sec.get('stale')}" if layer == "gold" and sec.get("stale") is not None else ""
        lines.append(f"{layer.capitalize()}: active_run=({act_txt}) | checkpoint=({chk_txt}){stale_txt}")

    for err in diag.get("errors") or []:
        lines.append(f"LỖI ĐỌC TRẠNG THÁI: {err}")

    recs = diag.get("recommendations") or []
    if recs:
        lines.append("--- KHUYẾN NGHỊ HÀNH ĐỘNG ---")
        for idx, rec in enumerate(recs, 1):
            lines.append(
                f"  {idx}. [{rec['layer'].upper()}] action={rec['action']} "
                f"target_id={rec['target_id'] or '(để trống)'} "
                f"confirm_writer_stopped={rec['confirm_writer_stopped']} — {rec['reason']}"
            )
    else:
        lines.append("Không có run/batch nào đang chặn pipeline.")
    return "\n".join(lines)


# --------------------------------------------------------------------------- Live collectors
def _query_bronze_state() -> tuple[list[dict], list[dict], dict | None, list[str]]:
    import bronze_ingest_tasks as ops

    errors: list[str] = []
    unresolved: list[dict] = []
    failed_batches: list[dict] = []
    watermark: dict | None = None
    try:
        with ops._connect_postgres() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT source_profile, baseline_batch_id::text AS baseline_batch_id,
                          current_scn::text AS current_scn, last_batch_id::text AS last_batch_id,
                          updated_at::text AS updated_at
                   FROM ingestion_watermarks WHERE source_profile = %s""",
                (ops.PROFILE,),
            )
            row = cur.fetchone()
            if row:
                watermark = dict(zip([d.name for d in cur.description], row))

            cur.execute(
                """SELECT r.run_id::text AS run_id, r.batch_id::text AS batch_id, r.status,
                          r.recovery_required, r.spark_application_id,
                          r.started_at::text AS started_at, r.heartbeat_at::text AS heartbeat_at, r.error
                   FROM ingestion_runs r
                   JOIN ingestion_batches b ON b.batch_id = r.batch_id
                   WHERE b.source_profile = %s AND (r.status = 'RUNNING' OR r.recovery_required = TRUE)
                   ORDER BY r.started_at DESC LIMIT 20""",
                (ops.PROFILE,),
            )
            cols = [d.name for d in cur.description]
            unresolved = [dict(zip(cols, r)) for r in cur.fetchall()]

            cur.execute(
                """SELECT batch_id::text AS batch_id, mode, status,
                          scn_from::text AS scn_from, source_scn::text AS source_scn,
                          lookback_scn::text AS lookback_scn, created_at::text AS created_at, error
                   FROM ingestion_batches
                   WHERE source_profile = %s AND status IN ('PENDING','RUNNING','FAILED','INVALID')
                   ORDER BY created_at DESC LIMIT 20""",
                (ops.PROFILE,),
            )
            cols = [d.name for d in cur.description]
            failed_batches = [dict(zip(cols, r)) for r in cur.fetchall()]
    except Exception as exc:  # noqa: BLE001
        errors.append(f"Bronze PostgreSQL control: {exc}")
    return unresolved, failed_batches, watermark, errors


def _query_dbt_status(layer: str) -> tuple[dict | None, str | None]:
    import dbt_runner as runner

    try:
        res = runner.invoke_dbt([layer, "status"], timeout=120)
        if res.code == 0 and res.doc:
            return res.doc, None
        err = (res.doc or {}).get("error") or {}
        msg = err.get("message") or (res.stderr_lines[-1] if res.stderr_lines else f"exit={res.code}")
        return None, f"{layer} state/status lỗi ({err.get('kind', 'INFRA')}): {msg}"
    except Exception as exc:  # noqa: BLE001
        return None, f"{layer} status exception: {exc}"


def _list_live_writer_containers() -> list[str]:
    try:
        proc = subprocess.run(
            ["docker", "ps", "--filter", "name=lakehouse-", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        if proc.returncode != 0:
            return []
        return [
            name.strip()
            for name in proc.stdout.splitlines()
            if name.strip().startswith(("lakehouse-silver-", "lakehouse-gold-"))
        ]
    except Exception:  # noqa: BLE001
        return []


def collect_diagnosis() -> dict[str, Any]:
    unresolved, failed_batches, watermark, errors = _query_bronze_state()
    silver_status, silver_err = _query_dbt_status("silver")
    gold_status, gold_err = _query_dbt_status("gold")
    if silver_err:
        errors.append(silver_err)
    if gold_err:
        errors.append(gold_err)
    containers = _list_live_writer_containers()
    return build_diagnosis(
        bronze_unresolved=unresolved,
        bronze_failed_batches=failed_batches,
        bronze_watermark=watermark,
        silver_status=silver_status,
        gold_status=gold_status,
        live_containers=containers,
        errors=errors,
    )


# --------------------------------------------------------------------------- Airflow task callables
def validate_and_diagnose(**context) -> str:
    """Validate recovery params, run full diagnosis, push plan to XCom, and return target branch task_id."""
    import bronze_ingest_tasks as ops

    params = context.get("params") or {}
    try:
        validated = validate_recovery_params(
            action=params.get("action"),
            target_id=params.get("target_id"),
            confirm_writer_stopped=bool(params.get("confirm_writer_stopped", False)),
        )
        reject = None
        if validated["action"] == "quarantine_reject":
            reject = validate_reject_selection(
                params.get("table_names") if params.get("table_names") is not None else params.get("table_name"),
                params.get("record_pks"),
                params.get("reason_code"),
                params.get("reason"),
            )
    except ValueError as exc:
        raise ops._fail("config", "INVALID_PARAMS", str(exc))

    reason = str(params.get("reason") or "").strip() or "Operator recovery via Airflow DAG olist_recovery"
    try:
        import dbt_runner as runner
        import ops_tables as flog

        dag_id = context["dag"].dag_id
        airflow_run_id = context["run_id"]
        uid = runner.run_uuid(dag_id, airflow_run_id)
        flog.upsert_pipeline_run(
            uid,
            "RUNNING",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=validated["action"],
            started_at=getattr(context.get("dag_run"), "start_date", None),
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không ghi được pipeline_runs cho olist_recovery (RUNNING): %s", exc)
    diag = collect_diagnosis()
    log.info("\n%s", diag["summary"])

    plan = {
        **validated,
        "reason": reason,
        "diagnosis": diag,
        "reject": reject,
    }
    context["ti"].xcom_push(key="recovery_plan", value=plan)
    log.info("Recovery branch selected: %s (target_id=%s)", validated["branch_task_id"], validated["target_id"])
    return validated["branch_task_id"]


def _get_plan(context) -> dict[str, Any]:
    plan = context["ti"].xcom_pull(task_ids="validate_and_diagnose", key="recovery_plan")
    if not isinstance(plan, dict):
        import bronze_ingest_tasks as ops

        raise ops._fail("state", "RECOVERY_PLAN_MISSING", "Không tìm thấy recovery_plan từ task validate_and_diagnose.")
    return plan


def run_diagnose_only(**context) -> dict[str, Any]:
    plan = _get_plan(context)
    diag = plan["diagnosis"]
    log.info("Chẩn đoán hoàn tất (healthy=%s, recommendations=%d).", diag["healthy"], len(diag["recommendations"]))
    return {"action": "diagnose", "status": "OK", "healthy": diag["healthy"], "recommendations": diag["recommendations"]}


def run_bronze_recover_writer(**context) -> dict[str, Any]:
    import bronze_ingest_tasks as ops

    plan = _get_plan(context)
    res = ops.run_job(
        ["recover", "--run-id", plan["target_id"], "--confirm-writer-stopped"],
        "olist-recovery-bronze-writer",
    )
    return {"action": "bronze_recover_writer", "target_id": plan["target_id"], "status": "OK", "result": res}


def run_bronze_retry_batch(**context) -> dict[str, Any]:
    import bronze_ingest_tasks as ops

    plan = _get_plan(context)
    res = ops.run_job(
        ["retry", "--batch-id", plan["target_id"]],
        "olist-recovery-bronze-retry",
    )
    return {"action": "bronze_retry_batch", "target_id": plan["target_id"], "status": "OK", "result": res}


def run_bronze_abandon_batch(**context) -> dict[str, Any]:
    import bronze_ingest_tasks as ops

    plan = _get_plan(context)
    res = ops.run_job(
        [
            "abandon-batch",
            "--batch-id",
            plan["target_id"],
            "--confirm-writer-stopped",
            "--reason",
            plan["reason"],
        ],
        "olist-recovery-bronze-abandon",
    )
    return {"action": "bronze_abandon_batch", "target_id": plan["target_id"], "status": "OK", "result": res}


def _run_dbt_abandon(layer: str, context) -> dict[str, Any]:
    import dbt_runner as runner

    plan = _get_plan(context)
    res = runner.invoke_dbt([layer, "abandon", "--run-id", plan["target_id"], "--confirm-writer-stopped"])
    if res.code != 0 or not res.doc or res.doc.get("status") not in runner.SUCCESS_STATUSES:
        raise runner._fail_from_result(layer, "abandon", res)
    return {"action": f"{layer}_abandon", "target_id": plan["target_id"], "status": "OK", "result": res.doc}


def run_silver_abandon(**context) -> dict[str, Any]:
    return _run_dbt_abandon("silver", context)


def run_gold_abandon(**context) -> dict[str, Any]:
    return _run_dbt_abandon("gold", context)


def run_silver_resume_publish(**context) -> dict[str, Any]:
    import dbt_runner as runner

    plan = _get_plan(context)
    rid = plan["target_id"]
    published: dict[str, str] = {}
    for tbl in SILVER_TABLE_ORDER:
        res = runner.invoke_dbt(["silver", "publish", "--run-id", rid, "--table", tbl])
        if res.code != 0 or not res.doc or res.doc.get("status") not in runner.SUCCESS_STATUSES:
            raise runner._fail_from_result("silver", f"publish:{tbl}", res)
        published[tbl] = str(res.doc.get("status"))
    commit_res = runner.invoke_dbt(["silver", "commit", "--run-id", rid])
    if commit_res.code != 0 or not commit_res.doc or commit_res.doc.get("status") not in runner.SUCCESS_STATUSES:
        raise runner._fail_from_result("silver", "commit", commit_res)
    return {
        "action": "silver_resume_publish",
        "target_id": rid,
        "status": "OK",
        "tables": published,
        "commit": commit_res.doc,
    }


def run_gold_resume_publish(**context) -> dict[str, Any]:
    import dbt_runner as runner

    plan = _get_plan(context)
    rid = plan["target_id"]
    published: dict[str, str] = {}
    for tier in GOLD_TIERS:
        res = runner.invoke_dbt(["gold", "publish", "--run-id", rid, "--tier", tier])
        if res.code != 0 or not res.doc or res.doc.get("status") not in runner.SUCCESS_STATUSES:
            raise runner._fail_from_result("gold", f"publish:{tier}", res)
        published[tier] = str(res.doc.get("status"))
    commit_res = runner.invoke_dbt(["gold", "commit", "--run-id", rid])
    if commit_res.code != 0 or not commit_res.doc or commit_res.doc.get("status") not in runner.SUCCESS_STATUSES:
        raise runner._fail_from_result("gold", "commit", commit_res)
    return {
        "action": "gold_resume_publish",
        "target_id": rid,
        "status": "OK",
        "tiers": published,
        "commit": commit_res.doc,
    }


def run_recover_state(**context) -> dict[str, Any]:
    import dbt_runner as runner

    res = runner.invoke_dbt(["recover-state", "--confirm-writer-stopped"])
    if res.code != 0 or not res.doc or res.doc.get("status") not in runner.SUCCESS_STATUSES:
        raise runner._fail_from_result("system", "recover-state", res)
    return {"action": "recover_state", "target_id": None, "status": "OK", "result": res.doc}


def run_quarantine_reject(**context) -> dict[str, Any]:
    """Đánh REJECTED các dòng quarantine đã chọn của một run Silver đã kết thúc (không xóa, giữ dấu vết)."""
    import bronze_ingest_tasks as ops
    import ops_tables as flog

    plan = _get_plan(context)
    rid = plan["target_id"]
    selection = plan.get("reject") or {}
    active = ((plan.get("diagnosis") or {}).get("silver") or {}).get("active_run") or {}
    if active.get("run_id"):
        # Run đang mở có thể ghi lại quarantine của nó (xóa + ghi theo run_id) và làm mất dấu REJECTED.
        raise ops._fail(
            "state",
            "SILVER_RUN_ACTIVE",
            f"Đang có run Silver chưa kết thúc ({active.get('run_id')}, {active.get('status')}). "
            "Xử lý xong run đó (retry/abandon) rồi mới reject dòng quarantine.",
        )
    actor = f"{context['dag'].dag_id}:{context['run_id']}"
    count_sql, update_sql = build_reject_sql(rid, selection, actor)
    rows = flog.run_sql([count_sql], header=("table_name", "n"))
    per_table = {r[0]: int(r[1]) for r in rows if len(r) >= 2 and str(r[1]).isdigit()}
    matched = sum(per_table.values())
    tables_txt = ", ".join(selection.get("table_names") or [])
    if matched == 0:
        raise ops._fail(
            "config",
            "NOTHING_TO_REJECT",
            f"Không có dòng PENDING/DEAD nào khớp (run {rid}, bảng {tables_txt}). "
            "Kiểm tra target_id có đúng run_id của dòng lỗi, record_pk và reason_code.",
        )
    if selection.get("record_pks") and matched < len(selection["record_pks"]):
        log.warning(
            "Chỉ %d/%d record_pk khớp dòng PENDING/DEAD; các khóa còn lại không có trong run này hoặc đã RESOLVED/REJECTED.",
            matched,
            len(selection["record_pks"]),
        )
    flog.run_sql([update_sql])
    log.info(
        "Đã đánh REJECTED %d dòng quarantine của run %s: %s",
        matched,
        rid,
        ", ".join(f"{t}={n}" for t, n in sorted(per_table.items())),
    )
    return {
        "action": "quarantine_reject",
        "target_id": rid,
        "status": "OK",
        "rejected_rows": matched,
        "rejected_by_table": per_table,
        "table_names": selection.get("table_names"),
        "reason_code": selection.get("reason_code"),
        "record_pks": len(selection.get("record_pks") or []),
    }


def finalize_recovery(**context) -> dict[str, Any]:
    """Update ops.run_status, ops.run_failures, and unresolved-run Pushgateway gauges after recovery."""
    import ops_tables as flog
    import dbt_runner as runner

    plan = _get_plan(context)
    action = plan["action"]
    target_id = plan["target_id"]
    reason = plan["reason"]
    dag_id = context["dag"].dag_id
    airflow_run_id = context["run_id"]
    task_id = context["ti"].task_id

    if action == "diagnose":
        diag = plan["diagnosis"]
        for layer in ("silver", "gold"):
            active = (diag.get(layer) or {}).get("active_run")
            runner._push_unresolved_metric(layer, active.get("run_id") if active else None, bool(active))
        flog.upsert_pipeline_run(
            runner.run_uuid(dag_id, airflow_run_id),
            "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode=action,
        )
        return {"action": action, "recorded": False, "healthy": diag["healthy"]}

    if action == "bronze_abandon_batch":
        flog.upsert_run_status(
            target_id,
            "bronze",
            "ABANDONED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            error_kind="ABANDONED",
            error_message=reason,
        )
        flog.record_event(
            "ABANDONED",
            layer="bronze",
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code="BRONZE_ABANDONED",
            message=reason,
        )
    elif action == "bronze_retry_batch":
        flog.upsert_run_status(
            target_id,
            "bronze",
            "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
        )
        flog.record_event(
            "RESOLVED",
            layer="bronze",
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code="BRONZE_RETRIED",
            message=reason,
        )
    elif action == "bronze_recover_writer":
        flog.record_event(
            "RESOLVED",
            layer="bronze",
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code="BRONZE_WRITER_RECOVERED",
            message=reason,
        )
    elif action in ("silver_abandon", "gold_abandon"):
        layer = "silver" if action.startswith("silver") else "gold"
        flog.upsert_run_status(
            target_id,
            layer,
            "ABANDONED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            error_kind="ABANDONED",
            error_message=reason,
        )
        flog.record_event(
            "ABANDONED",
            layer=layer,
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code=f"{layer.upper()}_ABANDONED",
            message=reason,
        )
        runner._push_unresolved_metric(layer, None, False)
    elif action in ("silver_resume_publish", "gold_resume_publish"):
        layer = "silver" if action.startswith("silver") else "gold"
        flog.upsert_run_status(
            target_id,
            layer,
            "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
        )
        flog.record_event(
            "RESOLVED",
            layer=layer,
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code=f"{layer.upper()}_PUBLISH_RESUMED",
            message=reason,
        )
        if action == "gold_resume_publish":
            flog.upsert_pipeline_run(
                target_id,
                "SUCCEEDED",
                dag_id="olist_lakehouse_pipeline",
            )
        runner._push_unresolved_metric(layer, None, False)
    elif action == "quarantine_reject":
        result = context["ti"].xcom_pull(task_ids="quarantine_reject") or {}
        sel = plan.get("reject") or {}
        flog.record_event(
            "REJECTED",
            layer="silver",
            run_id=target_id,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="data_quality",
            error_code="QUARANTINE_REJECTED",
            message=f"{result.get('rejected_rows', '?')} dòng {result.get('rejected_by_table') or sel.get('table_names')} "
            f"(reason_code={sel.get('reason_code') or '-'}, record_pks={len(sel.get('record_pks') or [])}): {sel.get('reason')}",
        )
    elif action == "recover_state":
        flog.record_event(
            "RESOLVED",
            layer="other",
            run_id=None,
            dag_id=dag_id,
            task_id=task_id,
            airflow_run_id=airflow_run_id,
            category="ops",
            error_code="STATE_RECOVERED",
            message=reason,
        )

    flog.upsert_pipeline_run(
        runner.run_uuid(dag_id, airflow_run_id),
        "SUCCEEDED",
        dag_id=dag_id,
        airflow_run_id=airflow_run_id,
        mode=action,
    )
    log.info("Recovery finalized: action=%s target_id=%s", action, target_id)
    return {"action": action, "target_id": target_id, "recorded": True}
