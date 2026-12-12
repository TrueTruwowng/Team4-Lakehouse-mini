#!/usr/bin/env python3
"""Tiện ích chạy kịch bản qua Airflow (chạy trên host, tại gốc repo). DỮ LIỆU THỬ.

  python tests/scenario/af.py trigger <thu_muc_kich_ban> <nhan> <dag_id> [conf_json]
      Trigger DAG, chờ xong, ghi mốc thời gian từng task (giờ VN) + xuất log task vào <thu_muc>/logs/<nhan>/.
  python tests/scenario/af.py clear <thu_muc_kich_ban> <nhan> <dag_id> <run_id>
      Clear toàn bộ task của một DAG run có sẵn (cùng UUID) rồi chờ xong, ghi như trên.
  python tests/scenario/af.py now
      In giờ hiện tại theo múi giờ vận hành (.env LAKEHOUSE_TIMEZONE).
  python tests/scenario/af.py wait <thu_muc_kich_ban> <nhan> <dag_id> <run_id>
      Chỉ chờ một run đang chạy rồi ghi kết quả.

Kết quả mỗi lần: <thu_muc>/logs/<nhan>/RUN.md (run_id, trạng thái, bắt đầu/kết thúc, bảng task) và log từng task.
"""
from __future__ import annotations

import glob
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone



def _env_timezone() -> str:
    """Đọc LAKEHOUSE_TIMEZONE từ môi trường hoặc .env ở gốc repo (một nơi cấu hình múi giờ)."""
    if os.environ.get("LAKEHOUSE_TIMEZONE"):
        return os.environ["LAKEHOUSE_TIMEZONE"]
    try:
        for line in open(".env", encoding="utf-8"):
            if line.startswith("LAKEHOUSE_TIMEZONE="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return "Asia/Ho_Chi_Minh"


from zoneinfo import ZoneInfo  # noqa: E402

VN = ZoneInfo(_env_timezone())
EXPORT = "tests/scenario/export_logs.py"


def sh(args: list[str], check: bool = True, input_text: str | None = None) -> str:
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    proc = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, input=input_text)
    if check and proc.returncode != 0:
        raise SystemExit(f"Lỗi lệnh {' '.join(args[:6])}...: {proc.stderr.strip()[-800:]}")
    return proc.stdout


def af(*args: str, check: bool = True) -> str:
    return sh(["docker", "compose", "exec", "-T", "airflow-worker", "airflow", *args], check=check)


def json_out(text: str):
    start = min([i for i in (text.find("["), text.find("{")) if i >= 0], default=-1)
    return json.loads(text[start:]) if start >= 0 else []


def vn(ts: str | None) -> str:
    if not ts:
        return "-"
    try:
        d = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return ts
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(VN).strftime("%Y-%m-%d %H:%M:%S")


def secs(a: str | None, b: str | None) -> str:
    if not a or not b:
        return "-"
    da = datetime.fromisoformat(a.replace("Z", "+00:00"))
    db = datetime.fromisoformat(b.replace("Z", "+00:00"))
    s = int((db - da).total_seconds())
    return f"{s // 60}m{s % 60:02d}s"


def run_state(dag_id: str, run_id: str) -> dict:
    runs = json_out(af("dags", "list-runs", dag_id, "-o", "json"))
    for r in runs:
        if r.get("run_id") == run_id:
            return r
    return {}


def wait(dag_id: str, run_id: str, poll: int = 30, timeout: int = 4 * 3600) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        r = run_state(dag_id, run_id)
        state = r.get("state")
        if state != last:
            print(f"[{datetime.now(VN):%H:%M:%S}] {run_id}: {state}", flush=True)
            last = state
        if state in ("success", "failed"):
            return r
        time.sleep(poll)
    raise SystemExit(f"Hết thời gian chờ {run_id}")


PROOF_HEADING = "## Dòng log kiểm chứng chính"
_LOG_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+\s+(?:INFO|WARNING|ERROR)\s+")
_ATTEMPT_RE = re.compile(r"^(?P<task>.+?)\.attempt=(?P<num>\d+)\.log$")
_SPARK_NOISE = (
    "WARN NativeCodeLoader",
    "WARN CacheManager",
    "WARN S3FileIO",
    "INFO SparkEnv",
    "INFO SparkContext",
    "INFO ResourceProfile",
    "INFO StandaloneAppClient",
    "INFO StandaloneSchedulerBackend",
    "INFO TransportClientFactory",
    "INFO NettyBlockTransferService",
    "INFO BlockManager",
    "INFO MemoryStore",
    "INFO SecurityManager",
    "INFO ShutdownHook",
    "from central in [default]",
)


def _strip_prefix(line: str) -> str:
    return _LOG_PREFIX_RE.sub("", line).rstrip()


def _latest_task_logs(tasks_dir: str) -> dict[str, str]:
    latest: dict[str, tuple[str, int, str]] = {}
    if not os.path.isdir(tasks_dir):
        return {}
    for path in glob.glob(os.path.join(tasks_dir, "*.log")):
        bn = os.path.basename(path)
        m = _ATTEMPT_RE.match(bn)
        if not m:
            continue
        task_id = m.group("task")
        attempt = int(m.group("num"))
        try:
            first_line = open(path, encoding="utf-8", errors="replace").readline()[:23]
        except OSError:
            first_line = ""
        key = (first_line, attempt)
        if task_id not in latest or key > (latest[task_id][0], latest[task_id][1]):
            latest[task_id] = (first_line, attempt, path)
    return {k: v[2] for k, v in latest.items()}


def _extract_table_block(raw_lines: list[str], keep_all_rows: bool) -> list[str]:
    out: list[str] = []
    in_tbl = False
    for raw in raw_lines:
        s = raw.rstrip()
        st = s.strip()
        if not in_tbl:
            if st.startswith("Bảng ") and ("Trước" in st or "Bảng" in st):
                in_tbl = True
                out.append(s)
            continue
        if st.startswith("---"):
            out.append(s)
            continue
        if st.startswith("TỔNG "):
            out.append(s)
            in_tbl = False
            continue
        if not st or _LOG_PREFIX_RE.match(s):
            in_tbl = False
            continue
        if keep_all_rows:
            out.append(s)
        else:
            parts = st.split()
            if len(parts) >= 4 and parts[3] not in ("0", "+0"):
                out.append(s)
    return out


def _extract_error_summary(raw_lines: list[str]) -> list[str]:
    picked: list[str] = []
    for raw in raw_lines:
        s = _strip_prefix(raw).strip()
        if not s or any(n in s for n in _SPARK_NOISE):
            continue
        if s.startswith("-> Airflow") or "AirflowFailException:" in s or "AirflowException:" in s:
            picked.append(s[:320])
        elif "AUDIT_FAILURE" in s or "Run failure log:" in s:
            picked.append(s[:320])
        elif re.search(r"\bFAIL\s+\d+\b", s) or s.startswith("[ERROR]:"):
            picked.append(s[:320])
        elif "Database Error" in s or "IllegalArgumentException:" in s or "PARSE_SYNTAX_ERROR" in s:
            picked.append(s[:320])
    # Khử trùng lặp giữ nguyên thứ tự, giới hạn 6 dòng lỗi cô đọng nhất
    dedup: list[str] = []
    for item in picked:
        if item not in dedup:
            dedup.append(item)
    return dedup[:6]


def _format_bronze_json_event(s: str) -> str | None:
    idx = s.find("{")
    if idx < 0:
        return None
    try:
        ev = json.loads(s[idx:])
    except Exception:
        return None
    kind = ev.get("event")
    if kind in ("schema_error_row", "schema_errors_summary", "schema_errors_batch_summary", "batch_abandoned", "batch_succeeded", "job_failed", "recover_writer_done"):
        return json.dumps(ev, ensure_ascii=False)[:800]
    if kind == "table_checked":
        d_ign = ev.get("deleted_keys_ignored", 0) or 0
        cap = ev.get("captured_count", 0) or 0
        if d_ign > 0 or cap > 0:
            return (
                f"table_checked table={ev.get('table')} source_count={ev.get('source_count')} "
                f"captured_count={cap} upsert_count={ev.get('upsert_count')} deleted_keys_ignored={d_ign}"
            )
    if kind == "batch_skipped" or ev.get("already_completed"):
        return json.dumps(ev, ensure_ascii=False)[:300]
    return None


def extract_proof_section(tasks_dir: str, failed_tasks: set[str] | None = None) -> list[str]:
    """Trích các dòng log kiểm chứng cốt lõi từ tasks/*.log để gắn thẳng vào RUN.md."""
    task_logs = _latest_task_logs(tasks_dir)
    if not task_logs:
        return []
    failed_tasks = failed_tasks or set()
    blocks: list[tuple[str, list[str]]] = []

    def add(task_id: str, lines: list[str]) -> None:
        clean = [l for l in lines if l and l.strip()]
        if clean:
            blocks.append((task_id, clean))

    # 1. guard
    if "guard" in task_logs:
        raw = open(task_logs["guard"], encoding="utf-8", errors="replace").read().splitlines()
        hits = [
            _strip_prefix(l).strip()
            for l in raw
            if any(k in l for k in ("UUID của run", "Chế độ chạy", "Backfill", "AirflowFailException", "BLOCKED"))
        ]
        add("guard", hits[:6])

    # 2. bronze_ingest
    if "bronze_ingest" in task_logs:
        raw = open(task_logs["bronze_ingest"], encoding="utf-8", errors="replace").read().splitlines()
        hits: list[str] = []
        for l in raw:
            s = _strip_prefix(l).strip()
            if not s or any(n in s for n in _SPARK_NOISE):
                continue
            ev_line = _format_bronze_json_event(s)
            if ev_line:
                hits.append(ev_line)
            elif any(k in s for k in ("already_completed", "NO_NEW_SCN", "Bronze [OK]", "Bronze batch", "-> Airflow", "Run failure log:")):
                hits.append(s[:600])
        if not hits and "bronze_ingest" in failed_tasks:
            hits = _extract_error_summary(raw)
        add("bronze_ingest", hits[:16])

    # 3. bronze_audit
    if "bronze_audit" in task_logs:
        raw = open(task_logs["bronze_audit"], encoding="utf-8", errors="replace").read().splitlines()
        hits = []
        for l in raw:
            s = _strip_prefix(l).strip()
            if any(k in s for k in ("Bronze delta audit", "Kiểm tra Bronze", "Freshness bronze:", "PASS ", "FAIL ", "-> Airflow", "Run failure log:")):
                if "START test" not in s and "PASS not_null" not in s:
                    hits.append(s[:300])
        add("bronze_audit", hits[:12])

    # 4. silver_begin
    if "silver_begin" in task_logs:
        raw = open(task_logs["silver_begin"], encoding="utf-8", errors="replace").read().splitlines()
        hits = [
            _strip_prefix(l).strip()[:300]
            for l in raw
            if any(k in l for k in ("Silver begin", "-> Airflow", "Run failure log:"))
        ]
        add("silver_begin", hits[:4])

    # 5. *_silver_audit (chỉ bảng thực sự có audit, quarantine hoặc fail)
    silver_audits = sorted(t for t in task_logs if t.endswith("_silver_audit"))
    audit_lines: list[str] = []
    skipped_cnt = 0
    already_cnt = 0
    for t in silver_audits:
        raw = open(task_logs[t], encoding="utf-8", errors="replace").read().splitlines()
        local: list[str] = []
        is_skip = False
        is_already = False
        for l in raw:
            s = _strip_prefix(l).strip()
            if "trả NO_CHANGES" in s or "[NO_CHANGES]" in s or "không có dòng thay đổi nên không chạy test" in s:
                is_skip = True
            elif "ALREADY_DONE" in s:
                is_already = True
            elif any(k in s for k in ("Audit silver ", "Cách ly theo mã lỗi", "AUDIT_FAILURE", "-> Airflow", "Run failure log:")):
                local.append(f"[{t}] {s[:600]}")
            elif re.search(r"\bFAIL\s+\d+\s+assert_silver_", s):
                local.append(f"[{t}] {s[:600]}")
        if local:
            audit_lines.extend(local)
        elif is_already:
            already_cnt += 1
        elif is_skip:
            skipped_cnt += 1
    if already_cnt:
        audit_lines.append(f"Các bảng Silver còn lại ({already_cnt} bảng): ALREADY_DONE (cùng UUID đã commit).")
    if skipped_cnt:
        audit_lines.append(f"Các bảng Silver không có dòng đổi ({skipped_cnt} bảng): NO_CHANGES (bỏ qua nhanh).")
    add("silver_audit", audit_lines[:24])

    # 6. silver_commit
    if "silver_commit" in task_logs:
        raw = open(task_logs["silver_commit"], encoding="utf-8", errors="replace").read().splitlines()
        hits = [
            _strip_prefix(l).strip()[:300]
            for l in raw
            if any(k in l for k in ("Silver commit", "Freshness silver:"))
        ]
        hits.extend(_extract_table_block(raw, keep_all_rows=True))
        add("silver_commit", hits[:20])

    # 7. gold_begin + gold_*_audit
    if "gold_begin" in task_logs:
        raw = open(task_logs["gold_begin"], encoding="utf-8", errors="replace").read().splitlines()
        hits = [
            _strip_prefix(l).strip()[:300]
            for l in raw
            if any(k in l for k in ("Gold begin", "-> Airflow", "Run failure log:"))
        ]
        add("gold_begin", hits[:4])

    gold_audits = sorted(t for t in task_logs if t.startswith("gold_") and t.endswith("_audit"))
    g_lines: list[str] = []
    for t in gold_audits:
        raw = open(task_logs[t], encoding="utf-8", errors="replace").read().splitlines()
        for l in raw:
            s = _strip_prefix(l).strip()
            if any(k in s for k in ("Audit gold ", "WARN ", "FAIL ", "AUDIT_FAILURE", "-> Airflow", "trả NO_CHANGES", "ALREADY_DONE")):
                if not any(n in s for n in _SPARK_NOISE) and "WARN=0" not in s:
                    g_lines.append(f"[{t}] {s[:700]}")
    add("gold_audit", g_lines[:16])

    # 8. gold_commit
    if "gold_commit" in task_logs:
        raw = open(task_logs["gold_commit"], encoding="utf-8", errors="replace").read().splitlines()
        hits = [
            _strip_prefix(l).strip()[:300]
            for l in raw
            if any(k in l for k in ("Gold commit", "Freshness gold:"))
        ]
        hits.extend(_extract_table_block(raw, keep_all_rows=False))
        add("gold_commit", hits[:24])

    # 9. Các task của olist_recovery
    recovery_tasks = [
        "validate_and_diagnose",
        "bronze_recover_writer",
        "bronze_retry_batch",
        "bronze_abandon_batch",
        "silver_abandon",
        "silver_resume_publish",
        "gold_abandon",
        "gold_resume_publish",
        "quarantine_reject",
        "finalize_recovery",
    ]
    for rt in recovery_tasks:
        if rt not in task_logs:
            continue
        raw = open(task_logs[rt], encoding="utf-8", errors="replace").read().splitlines()
        hits = []
        for l in raw:
            s = _strip_prefix(l).strip()
            if not s or any(n in s for n in _SPARK_NOISE):
                continue
            ev_line = _format_bronze_json_event(s)
            if ev_line:
                hits.append(ev_line)
            elif any(
                k in s
                for k in (
                    "Bronze unresolved",
                    "Silver unresolved",
                    "Gold unresolved",
                    "action=",
                    "Đã đánh REJECTED",
                    "Run failure log:",
                    "run_dbt.py ",
                    "Done. Returned value was:",
                    "-> Airflow",
                )
            ):
                hits.append(s[:700])
        add(rt, hits[:12])

    # 10. Bất kỳ task nào khác bị failed (vd gold_dims_write lỗi trùng nhánh)
    covered = {b[0] for b in blocks}
    for t in sorted(failed_tasks):
        if t in covered or t.endswith("_silver_audit") or t.startswith("gold_") and t.endswith("_audit"):
            continue
        if t in task_logs:
            raw = open(task_logs[t], encoding="utf-8", errors="replace").read().splitlines()
            add(t, _extract_error_summary(raw))

    if not blocks:
        return []
    out = ["", PROOF_HEADING, ""]
    for label, lines in blocks:
        out.append(f"### `{label}`")
        out.append("```text")
        out.extend(lines)
        out.append("```")
        out.append("")
    return out


def record(scen: str, label: str, dag_id: str, run_id: str, run: dict, conf: str = "") -> None:
    out = os.path.join(scen, "logs", label)
    os.makedirs(out, exist_ok=True)
    tasks = json_out(af("tasks", "states-for-dag-run", dag_id, run_id, "-o", "json"))
    tasks.sort(key=lambda t: (t.get("start_date") or "9999", t.get("task_id")))
    # Xuất log task trước để có thể trích dòng log kiểm chứng gắn ngay vào RUN.md.
    tmp = f"/tmp/export_{label}"
    sh(["docker", "compose", "exec", "-T", "airflow-worker", "rm", "-rf", tmp], check=False)
    script = open(EXPORT, encoding="utf-8").read().replace(
        'ROOT = "/opt/airflow/logs/dag_id=olist_lakehouse_pipeline"', f'ROOT = "/opt/airflow/logs/dag_id={dag_id}"'
    )
    sh(["docker", "compose", "exec", "-T", "airflow-worker", "python3", "-", tmp, f"tasks={run_id}"], input_text=script)
    cid = sh(["docker", "compose", "ps", "-q", "airflow-worker"]).strip()
    sh(["docker", "cp", f"{cid}:{tmp}/tasks", out], check=False)

    lines = [
        f"# {label}",
        "",
        f"- DAG: `{dag_id}`",
        f"- run_id: `{run_id}`",
        f"- Trạng thái: **{run.get('state')}**",
        f"- Bắt đầu (giờ VN): {vn(run.get('start_date'))}",
        f"- **Hoàn thành (giờ VN): {vn(run.get('end_date'))}**",
        f"- Thời lượng: {secs(run.get('start_date'), run.get('end_date'))}",
        f"- Tham số: `{conf or json.dumps(run.get('conf') or {}, ensure_ascii=False)}`",
        "",
        "| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |",
        "|---|---|---|---|---:|",
    ]
    failed_tasks = set()
    for t in tasks:
        if t.get("state") == "failed":
            failed_tasks.add(t.get("task_id"))
        lines.append(
            f"| `{t.get('task_id')}` | {t.get('state')} | {vn(t.get('start_date'))} | {vn(t.get('end_date'))} | "
            f"{secs(t.get('start_date'), t.get('end_date'))} |"
        )
    lines.extend(extract_proof_section(os.path.join(out, "tasks"), failed_tasks))
    with open(os.path.join(out, "RUN.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines).rstrip() + "\n")
    print(f"-> {out}/RUN.md (hoàn thành {vn(run.get('end_date'))}, {run.get('state')})")


def enrich_run_md(run_md_path: str) -> bool:
    """Bổ sung hoặc cập nhật mục Dòng log kiểm chứng chính cho một file RUN.md đã có."""
    run_dir = os.path.dirname(run_md_path)
    tasks_dir = os.path.join(run_dir, "tasks")
    if not os.path.isdir(tasks_dir):
        return False
    text = open(run_md_path, encoding="utf-8").read()
    # Bỏ mục cũ nếu chạy lại
    if PROOF_HEADING in text:
        text = text.split(PROOF_HEADING, 1)[0].rstrip() + "\n"
    failed_tasks = set(re.findall(r"^\|\s*`([^`]+)`\s*\|\s*failed\s*\|", text, re.M))
    proof = extract_proof_section(tasks_dir, failed_tasks)
    if not proof:
        return False
    new_text = text.rstrip() + "\n" + "\n".join(proof).rstrip() + "\n"
    with open(run_md_path, "w", encoding="utf-8") as fh:
        fh.write(new_text)
    return True


def main() -> None:
    if len(sys.argv) == 2 and sys.argv[1] == "now":
        print(f"{datetime.now(VN):%Y-%m-%d %H:%M:%S} ({VN.key})")
        return
    if len(sys.argv) >= 2 and sys.argv[1] == "enrich":
        root = sys.argv[2] if len(sys.argv) >= 3 else "tests/scenario"
        count = 0
        for dirpath, _, filenames in os.walk(root):
            if "archive_v3_" in dirpath:
                continue
            if "RUN.md" in filenames:
                p = os.path.join(dirpath, "RUN.md")
                if enrich_run_md(p):
                    count += 1
                    print(f"OK: {p}")
        print(f"Đã cập nhật {count} file RUN.md.")
        return
    if len(sys.argv) < 5:
        print(__doc__)
        raise SystemExit(2)
    cmd, scen, label, dag_id = sys.argv[1:5]
    conf = ""
    if cmd == "trigger":
        conf = sys.argv[5] if len(sys.argv) > 5 else "{}"
        now = datetime.now(timezone.utc).replace(microsecond=0)
        run_id = f"manual__{label}__{now:%Y%m%dT%H%M%S}"
        # Đặt logical_date rõ ràng để có thể clear đúng run này bằng CLI (-s/-e theo logical_date).
        af("dags", "trigger", dag_id, "--run-id", run_id, "--conf", conf, "--logical-date", now.isoformat())
        print(f"Đã trigger {dag_id} run_id={run_id} conf={conf}", flush=True)
    elif cmd in ("clear", "wait"):
        run_id = sys.argv[5]
        if cmd == "clear":
            run = run_state(dag_id, run_id)
            logical = run.get("logical_date") or run.get("execution_date")
            if not logical:
                raise SystemExit(f"Run {run_id} không có logical_date; không clear được bằng CLI.")
            extra = sys.argv[6:]  # vd: -t 'orders_silver_.*' hoặc -f (chỉ task lỗi)
            af("tasks", "clear", dag_id, "-y", "-s", logical, "-e", logical, *extra)
            print(f"Đã clear {dag_id} {run_id} {' '.join(extra)}", flush=True)
    else:
        raise SystemExit(__doc__)
    run = wait(dag_id, run_id)
    record(scen, label, dag_id, run_id, run, conf)


if __name__ == "__main__":
    main()
