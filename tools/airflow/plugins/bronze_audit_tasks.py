"""Bronze v6 delta audit: verify completeness on the delta + v6 schema contract (no full-table Oracle=Bronze check)."""
from __future__ import annotations

import json

from task_logging import format_row_changes, get_logger

log = get_logger("bronze_audit")

EXPECTED_TABLES = (
    "product_category_name_translation",
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
)
CONTRACT_VERSION = "olist-v6-upsert-only"


def evaluate_delta_audit(batch: dict, outputs: list[dict], batch_counts: dict[str, int] | None = None) -> dict:
    """Pure audit evaluation (testable offline).

    Checks:
    1. Batch SUCCEEDED with contract_version == olist-v6-upsert-only and non-null schema_snapshot/schema_hash.
    2. All 8 tables present.
    3. For every table: source_count == captured_count == upsert_count (in incremental) and
       payload_equal, pk_valid, metadata_valid all True.
    4. If Iceberg snapshot _batch_id counts are provided: count(_batch_id = U) == captured_count.
    """
    failures = []
    if not batch or batch.get("status") != "SUCCEEDED":
        failures.append({"rule": "batch_succeeded", "table": "*", "detail": f"status={batch and batch.get('status')}"})
    if not batch or batch.get("contract_version") != CONTRACT_VERSION:
        failures.append({"rule": "contract_version", "table": "*", "detail": f"version={batch and batch.get('contract_version')}"})
    schema_ok = bool(batch and batch.get("schema_hash") and batch.get("schema_snapshot"))
    if not schema_ok:
        failures.append({"rule": "schema_frozen", "table": "*", "detail": "missing schema_snapshot/schema_hash"})

    by_table = {row["table_name"]: row for row in outputs}
    if set(by_table) != set(EXPECTED_TABLES):
        missing = sorted(set(EXPECTED_TABLES) - set(by_table))
        failures.append({"rule": "eight_tables", "table": "*", "detail": f"missing={missing}"})

    mode = (batch or {}).get("mode", "INCREMENTAL")
    delta_ok = True
    for name in EXPECTED_TABLES:
        row = by_table.get(name)
        if not row:
            delta_ok = False
            continue
        src = int(row.get("source_count") or 0)
        cap = int(row.get("captured_count") or 0)
        checks = row.get("checks") or {}
        if isinstance(checks, str):
            checks = json.loads(checks)
        if src != cap:
            delta_ok = False
            failures.append({"rule": "delta_completeness", "table": name, "detail": f"source={src} != captured={cap}"})
        if mode == "INCREMENTAL":
            upsert = checks.get("upsert_count")
            if upsert is not None and int(upsert) != cap:
                delta_ok = False
                failures.append({"rule": "upsert_count", "table": name, "detail": f"upsert={upsert} != captured={cap}"})
        for flag in ("payload_equal", "pk_valid", "metadata_valid"):
            if checks.get(flag) is not True:
                delta_ok = False
                failures.append({"rule": flag, "table": name, "detail": f"{flag}={checks.get(flag)}"})
        if batch_counts is not None and name in batch_counts:
            actual_in_snap = int(batch_counts[name])
            if actual_in_snap != cap:
                delta_ok = False
                failures.append(
                    {
                        "rule": "snapshot_batch_count",
                        "table": name,
                        "detail": f"iceberg_batch_rows={actual_in_snap} != captured={cap}",
                    }
                )
        deleted_ignored = int(checks.get("deleted_keys_ignored") or 0)
        if deleted_ignored:
            log.info("Bronze audit [%s]: deleted_keys_ignored=%s (bỏ qua theo D6)", name, deleted_ignored)

    return {
        "ok": len(failures) == 0,
        "by_check": {
            "delta_completeness": delta_ok and len(by_table) == 8,
            "schema": schema_ok and all(f["rule"] != "contract_version" for f in failures),
        },
        "failed": failures,
    }


def format_bronze_checks_passed(batch: dict, outputs: list[dict], batch_counts: dict[str, int] | None) -> str:
    """Danh sách kiểm tra Bronze đã đạt (chỉ gọi khi evaluate_delta_audit trả ok)."""
    incremental = (batch or {}).get("mode", "INCREMENTAL") == "INCREMENTAL"
    checks = [
        ("batch_succeeded", "batch ở trạng thái SUCCEEDED"),
        ("contract_version", f"contract = {CONTRACT_VERSION}"),
        ("schema_frozen", "có schema_snapshot + schema_hash đóng băng"),
        ("eight_tables", "đủ 8 bảng trong batch"),
        ("delta_completeness", "mỗi bảng: số dòng đổi ở nguồn = số dòng nhận (source_count = captured_count)"),
    ]
    if incremental:
        checks.append(("upsert_count", "mỗi bảng: số dòng upsert = số dòng nhận"))
    checks += [
        ("payload_equal", "mỗi bảng: nội dung ghi vào Bronze khớp nguồn"),
        ("pk_valid", "mỗi bảng: khóa chính không NULL, không trùng"),
        ("metadata_valid", "mỗi bảng: cột kỹ thuật (_batch_id, _source_scn, _ingested_at) hợp lệ"),
    ]
    if batch_counts is not None:
        checks.append(("snapshot_batch_count", "mỗi bảng: số dòng mang _batch_id của batch trong snapshot Iceberg = captured_count"))
    lines = [f"Kiểm tra Bronze đạt ({len(checks)}, trên {len(outputs)} bảng):"]
    lines += [f"  PASS {name} — {desc}" for name, desc in checks]
    return "\n".join(lines)


def bronze_row_changes(outputs: list[dict], incremental: bool = True) -> list[dict]:
    """Bronze chỉ upsert (không xóa): thêm mới = sau - trước, cập nhật = số dòng nhận - thêm mới."""
    order = {name: i for i, name in enumerate(EXPECTED_TABLES)}
    result = []
    for o in sorted(outputs, key=lambda r: order.get(r["table_name"], 99)):
        before = o.get("before_count")
        before = int(before) if before is not None else None
        after = int(o["target_count"]) if o.get("target_count") is not None else None
        captured = int(o.get("captured_count") or 0)
        row = {
            "table": o["table_name"],
            "before": before,
            "after": after,
            "net": (after - before) if before is not None and after is not None else None,
            "input": captured,
        }
        if incremental and row["net"] is not None and row["net"] >= 0:
            row["inserted"] = row["net"]
            row["updated"] = max(captured - row["net"], 0)
        result.append(row)
    return result


def _count_batch_rows_in_iceberg(batch_id: str, outputs: list[dict]) -> dict[str, int]:
    import ops_tables as flog

    parts = []
    for row in outputs:
        name = row["table_name"]
        snap = row.get("snapshot_id")
        if snap is None:
            parts.append(f"SELECT '{name}' AS t, 0 AS c")
        else:
            parts.append(
                f"SELECT '{name}' AS t, count(*) AS c FROM iceberg.bronze_olist.{name} "
                f"VERSION AS OF {int(snap)} WHERE _batch_id = '{batch_id}'"
            )
    sql = " UNION ALL ".join(parts)
    rows = flog.run_sql([sql], header=("t", "c"))
    return {r[0]: int(r[1]) for r in rows if len(r) >= 2 and r[1].isdigit()}


def audit_bronze_delta(source_task: str = "bronze_ingest", **context) -> dict:
    import bronze_ingest_tasks as bronze

    upstream = context["ti"].xcom_pull(task_ids=source_task) or {}
    if upstream.get("status") == "NO_CHANGES":
        log.info("Bronze audit: NO_CHANGES (Oracle chưa có SCN mới).")
        return {"status": "NO_CHANGES", "batch_id": upstream.get("batch_id")}

    batch_id = upstream.get("batch_id")
    if not batch_id:
        raise bronze._fail("state", "BATCH_NOT_FOUND", f"Task {source_task} không trả về batch_id.")

    with bronze._connect_postgres() as conn, conn.cursor() as cur:
        batch = bronze._fetch_one_query(
            cur,
            """SELECT mode, status, scn_from, source_scn, contract_version,
                      schema_hash, schema_snapshot,
                      EXTRACT(EPOCH FROM finished_at - created_at) AS seconds
                 FROM ingestion_batches WHERE batch_id = %s::uuid""",
            (batch_id,),
        )
        cur.execute(
            """SELECT a.table_name, a.target_table, a.result_kind, a.snapshot_id,
                      a.source_count, t.captured_count, a.target_count, t.checks,
                      p.target_count AS before_count
                 FROM accepted_ingestion_outputs a
                 JOIN ingestion_run_tables t
                   ON (t.batch_id, t.run_id, t.table_name) = (a.batch_id, a.run_id, a.table_name)
                 LEFT JOIN accepted_ingestion_outputs p
                   ON p.batch_id = a.input_batch_id AND p.table_name = a.table_name
                WHERE a.batch_id = %s::uuid
                ORDER BY a.table_name""",
            (batch_id,),
        )
        outputs = [dict(zip([d.name for d in cur.description], r)) for r in cur.fetchall()]

    batch_counts = _count_batch_rows_in_iceberg(batch_id, outputs) if len(outputs) == 8 else None
    result = evaluate_delta_audit(batch or {}, outputs, batch_counts)
    dag_id = context["ti"].dag_id
    if not result["ok"]:
        summary = "; ".join(f"{f['rule']}[{f['table']}]: {f['detail']}" for f in result["failed"][:5])
        bronze.push_metrics(
            dag_id,
            0,
            context,
            category="data_quality",
            code="BRONZE_DELTA_AUDIT_FAILED",
            batch=batch,
            checks=result["by_check"],
            batch_id=batch_id,
            message=summary,
        )
        raise bronze._fail("data_quality", "BRONZE_DELTA_AUDIT_FAILED", f"Batch {batch_id}: {summary}")

    rows = [
        {
            "table": o["table_name"],
            "result_kind": o["result_kind"],
            "source_count": int(o["source_count"]),
            "captured_count": int(o["captured_count"]),
            "target_count": int(o["target_count"]),
        }
        for o in outputs
    ]
    bronze.push_metrics(
        dag_id,
        1,
        context,
        batch=batch,
        rows=rows,
        checks=result["by_check"],
        batch_id=batch_id,
    )
    log.info("Bronze delta audit OK: batch=%s mode=%s delta_rows=%s", batch_id, batch["mode"], sum(r["captured_count"] for r in rows))
    log.info("%s", format_bronze_checks_passed(batch, outputs, batch_counts))
    bronze.push_data_as_of("bronze", batch["source_scn"])
    log.info(
        "%s",
        format_row_changes(
            f"Bronze batch {batch_id} [{batch['mode']}] — số dòng theo bảng",
            bronze_row_changes(outputs, incremental=batch["mode"] == "INCREMENTAL"),
        ),
    )
    return {
        "status": "OK",
        "batch_id": batch_id,
        "mode": batch["mode"],
        "source_scn": int(batch["source_scn"]),
        "delta_rows": sum(r["captured_count"] for r in rows),
        "state_rows": sum(r["target_count"] for r in rows),
    }
