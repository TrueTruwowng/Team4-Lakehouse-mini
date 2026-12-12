"""Cleanup operations for Iceberg WAP branches, failure log retention, and snapshot expiration.

Rules:
- Drop `wap_*` branches on Silver (8 tables) & Gold (22 tables) belonging to terminal runs
  (SUCCEEDED/ABANDONED) older than `older_than_days` (default 7); never touch active runs.
- Delete rows in `iceberg.ops.run_failures` older than `older_than_days`.
- Expire snapshots older than `older_than_days` (dry_run=True by default; dry_run=False requires
  confirm=EXPIRE_SNAPSHOTS). Keeps all snapshots referenced by main, checkpoints, or active runs.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from task_logging import get_logger

log = get_logger("cleanup")

RETENTION_DAYS = 7
CONFIRM = "EXPIRE_SNAPSHOTS"
REPO = os.environ.get("LAKEHOUSE_REPO_MOUNT_PATH", "/opt/lakehouse-repo").rstrip("/")
RUNS_DIR = Path(REPO) / "tools/dbt/logs/runs"

SILVER_TABLES = (
    "product_category_name_translation",
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
)
GOLD_TABLES = (
    "dim_category",
    "dim_customer",
    "dim_date",
    "dim_order_status",
    "dim_payment_type",
    "dim_product",
    "dim_seller",
    "fct_order_items",
    "fct_order_payments",
    "fct_order_reviews",
    "fct_orders",
    "mart_orders_monthly",
    "mart_orders_by_state",
    "mart_order_status",
    "mart_product_sales",
    "mart_category_share_monthly",
    "mart_seller_sales",
    "mart_customer_value",
    "mart_delivery_performance",
    "mart_delivery_stages",
    "mart_delivery_review",
    "mart_payment_summary",
)


def silver_gold_tables() -> dict[str, str]:
    out = {f"silver.{t}": f"iceberg.silver.{t}" for t in SILVER_TABLES}
    out.update({f"gold.{t}": f"iceberg.gold.{t}" for t in GOLD_TABLES})
    return out


def bronze_tables() -> dict[str, str]:
    return {f"bronze.{t}": f"iceberg.bronze_olist.{t}" for t in SILVER_TABLES}


def validate_params(dry_run: bool, confirm: str | None, days: int = RETENTION_DAYS) -> list[str]:
    problems = []
    if not isinstance(days, int) or days < 1:
        problems.append(f"older_than_days phải là số nguyên >= 1, nhận '{days}'")
    if dry_run is False and confirm != CONFIRM:
        problems.append(f"expire_snapshots xóa file trên MinIO: gõ confirm={CONFIRM} khi dry_run=false")
    return problems


def cutoff_literal(days: int, now: datetime | None = None) -> str:
    cutoff = (now or datetime.now(timezone.utc)).astimezone(timezone.utc) - timedelta(days=int(days))
    return f"TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}'"


def expire_statement(ident: str, days: int, now: datetime | None = None) -> str:
    table = ident.removeprefix("iceberg.")
    return (
        f"CALL iceberg.system.expire_snapshots(table => '{table}', "
        f"older_than => {cutoff_literal(days, now)}, retain_last => 1)"
    )


def preview_statement(tables: dict[str, str], days: int) -> str:
    cutoff = f"current_timestamp() - INTERVAL {int(days)} DAYS"
    parts = [
        f"SELECT '{label}' AS t, count(*) AS c FROM {ident}.snapshots s "
        f"WHERE s.committed_at < ({cutoff}) AND s.snapshot_id NOT IN (SELECT snapshot_id FROM {ident}.refs)"
        for label, ident in tables.items()
    ]
    return " UNION ALL ".join(parts)


def parse_counts(rows: list[list[str]]) -> dict[str, int]:
    return {row[0]: int(row[1]) for row in rows if len(row) >= 2 and row[1].isdigit()}


def expired_wap_branches(runs_dir: Path = RUNS_DIR, days: int = RETENTION_DAYS, now: datetime | None = None) -> dict[str, list[str]]:
    """Return {'silver': [branch, ...], 'gold': [branch, ...]} for terminal runs older than `days`."""
    cutoff = (now or datetime.now(timezone.utc)).astimezone(timezone.utc) - timedelta(days=int(days))
    history = runs_dir / "history"
    state_file = runs_dir / "state.json"
    active_ids = set()
    if state_file.is_file():
        try:
            st = json.loads(state_file.read_text(encoding="utf-8"))
            for layer in ("silver", "gold"):
                act = (st.get(layer) or {}).get("active_run")
                if act and act.get("run_id"):
                    active_ids.add(act["run_id"])
        except Exception:  # noqa: BLE001
            pass

    branches = {"silver": [], "gold": []}
    if not history.is_dir():
        return branches
    for path in sorted(history.glob("*.json")):
        try:
            rec = json.loads(path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            continue
        rid = rec.get("run_id")
        layer = rec.get("layer")
        if layer not in branches or rid in active_ids:
            continue
        if rec.get("status") not in ("SUCCEEDED", "ABANDONED"):
            continue
        finished = rec.get("finished_at")
        if not finished:
            continue
        try:
            ts = datetime.fromisoformat(str(finished).replace("Z", "+00:00"))
        except ValueError:
            continue
        if ts < cutoff:
            branch = (rec.get("wap") or {}).get("branch")
            if branch and branch not in branches[layer]:
                branches[layer].append(branch)
    return branches


def run_drop_branches_and_logs(**context) -> dict:
    """Drop expired wap_* branches (> older_than_days) and purge old run_failures rows."""
    import ops_tables as flog

    params = context.get("params") or {}
    days = int(params.get("older_than_days", RETENTION_DAYS))
    try:
        import dbt_runner as runner

        dag_id = context["dag"].dag_id
        airflow_run_id = context["run_id"]
        dry_run = params.get("dry_run", True) is not False
        flog.upsert_pipeline_run(
            runner.run_uuid(dag_id, airflow_run_id),
            "RUNNING",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode="dry_run" if dry_run else "expire",
            started_at=getattr(context.get("dag_run"), "start_date", None),
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không ghi được pipeline_runs cho olist_cleanup (RUNNING): %s", exc)
    now = datetime.now(timezone.utc)
    expired = expired_wap_branches(RUNS_DIR, days=days, now=now)
    stmts = []
    for branch in expired["silver"]:
        for t in SILVER_TABLES:
            stmts.append(f"ALTER TABLE iceberg.silver.{t} DROP BRANCH IF EXISTS {branch}")
    for branch in expired["gold"]:
        for t in GOLD_TABLES:
            stmts.append(f"ALTER TABLE iceberg.gold.{t} DROP BRANCH IF EXISTS {branch}")
    stmts.extend(flog.ddl_statements())
    stmts.append(flog.retention_statement(now, days=days))
    if stmts:
        flog.run_sql(stmts)
    log.info(
        "Cleanup branches/logs: dropped silver=%d gold=%d expired wap branches; pruned run_failures > %d days.",
        len(expired["silver"]),
        len(expired["gold"]),
        days,
    )
    return {"dropped_branches": expired, "retention_days": days}


def _active_runs() -> dict[str, dict]:
    import dbt_runner as runner

    busy = {}
    for layer in ("silver", "gold"):
        res = runner.invoke_dbt([layer, "status"])
        if res.code == 0 and res.doc and res.doc.get("active_run"):
            busy[layer] = res.doc["active_run"]
    return busy


def expire(dry_run: bool = True, days: int = RETENTION_DAYS, include_bronze: bool = False) -> dict:
    import ops_tables as flog

    busy = _active_runs()
    if busy:
        raise RuntimeError(f"Còn run chưa xử lý {busy}: không expire snapshot khi run đang mở.")
    tables = silver_gold_tables()
    if include_bronze:
        tables = {**tables, **bronze_tables()}
    counts = parse_counts(flog.run_sql([preview_statement(tables, days)], header=("t", "c")))
    total = sum(counts.values())
    log.info("Snapshot cũ hơn %s ngày không còn ref tham chiếu: %s", days, total)
    if dry_run:
        return {"dry_run": True, "expirable": total, "by_table": counts}
    now = datetime.now(timezone.utc)
    stmts = [expire_statement(ident, days, now) for label, ident in tables.items() if counts.get(label)]
    if stmts:
        flog.run_sql(stmts)
    return {"dry_run": False, "expirable": total, "by_table": counts}


def run_expire(**context):
    import bronze_ingest_tasks as ops

    params = context.get("params") or {}
    dry_run = params.get("dry_run", True) is not False
    days = int(params.get("older_than_days", RETENTION_DAYS))
    problems = validate_params(dry_run, params.get("confirm"), days)
    if problems:
        raise ops._fail("config", "INVALID_PARAMS", "; ".join(problems))
    res = expire(dry_run, days, params.get("include_bronze", False) is True)
    try:
        import dbt_runner as runner
        import ops_tables as flog

        dag_id = context["dag"].dag_id
        airflow_run_id = context["run_id"]
        flog.upsert_pipeline_run(
            runner.run_uuid(dag_id, airflow_run_id),
            "SUCCEEDED",
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
            mode="dry_run" if dry_run else "expire",
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Không ghi được pipeline_runs cho olist_cleanup (SUCCEEDED): %s", exc)
    return res
