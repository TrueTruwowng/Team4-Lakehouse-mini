#!/usr/bin/env python3
"""Xuat log task Airflow (JSON lines) ra van ban doc duoc de luu lam minh chung. Chay TRONG container airflow-worker:
   python3 export_logs.py <thu_muc_dich> <nhan>=<run_id> [...]
Moi task -> <dich>/<nhan>/<task_id>.log (gio UTC, muc, noi dung; loi kem loai + thong diep). Che mat khau truststore cua lab."""
import json, os, re, sys

ROOT = "/opt/airflow/logs/dag_id=olist_lakehouse_pipeline"
MASK = re.compile(r"(trustStorePassword=)\S+")


def render(path):
    out = []
    for line in open(path, encoding="utf-8", errors="replace"):
        try:
            d = json.loads(line)
        except Exception:
            out.append(line.rstrip()); continue
        ts = str(d.get("timestamp", ""))[:23].replace("T", " ")
        out.append(f"{ts} {str(d.get('level','')).upper():7} {d.get('event','')}")
        for e in (d.get("error_detail") or []):
            if isinstance(e, dict):
                out.append(f"{'':31}-> {e.get('exc_type')}: {str(e.get('exc_value'))[:900]}")
    return MASK.sub(r"\1***", "\n".join(out)) + "\n"


dest = sys.argv[1]
for arg in sys.argv[2:]:
    label, run_id = arg.split("=", 1)
    run_dir = f"{ROOT}/run_id={run_id}"
    for task in sorted(os.listdir(run_dir)):
        tdir = f"{run_dir}/{task}"
        if not task.startswith("task_id="):
            continue
        name = task[len("task_id="):]
        for att in sorted(os.listdir(tdir)):
            target = f"{dest}/{label}"
            os.makedirs(target, exist_ok=True)
            with open(f"{target}/{name}.{att.replace('.log','')}.log", "w", encoding="utf-8") as fh:
                fh.write(render(f"{tdir}/{att}"))
print("ok")
