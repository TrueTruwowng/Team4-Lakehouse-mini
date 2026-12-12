#!/usr/bin/env python3
"""Kiểm toàn bộ Grafana + Prometheus (DataOps). Chạy trên host tại gốc repo: python tools/grafana/check_dashboards.py

1. Mọi panel của mọi dashboard: gửi từng truy vấn qua API Grafana (/api/ds/query), để Grafana tự xử lý macro như
   $__timeFilter giống khi hiển thị. Biến dashboard thay bằng giá trị "All". Báo OK / NO DATA / LỖI.
2. Rule cảnh báo: health của từng rule (ok/error/nodata) và rule đang firing.
3. Prometheus: target nào đang down.
Chỉ đọc. Dùng GRAFANA_PORT, GRAFANA_ADMIN_USER/PASSWORD, PROMETHEUS_PORT trong .env.
"""
from __future__ import annotations

import base64
import json
import ssl
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CTX = ssl._create_unverified_context()  # lab dùng chứng chỉ tự ký


def env() -> dict[str, str]:
    out = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


E = env()
GRAFANA = f"https://127.0.0.1:{E.get('GRAFANA_PORT', '3000')}"
PROM = f"https://127.0.0.1:{E.get('PROMETHEUS_PORT', '9090')}"
AUTH = "Basic " + base64.b64encode(f"{E['GRAFANA_ADMIN_USER']}:{E['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
# Giá trị "All" của biến dashboard (olist-pipeline): pipeline/job/dag_type là regex, status là phép so sánh.
VARS = {"$pipeline": ".*", "$job": ".*", "$dag_type": ".*", "$status": ">= 0"}


def call(url: str, body: dict | None = None, auth: bool = True):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method="POST" if body is not None else "GET")
    req.add_header("Content-Type", "application/json")
    if auth:
        req.add_header("Authorization", AUTH)
    try:
        with urllib.request.urlopen(req, timeout=120, context=CTX) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode())
        except Exception:  # noqa: BLE001
            return e.code, {}


def walk(panels):
    for p in panels:
        yield p
        yield from walk(p.get("panels", []))


def subst(text: str, now_ms: int, from_ms: int) -> str:
    for k, v in VARS.items():
        text = text.replace(k, v)
    return text.replace("${__from}", str(from_ms)).replace("${__to}", str(now_ms))


def check_dashboards() -> int:
    now_ms = int(time.time() * 1000)
    from_ms = now_ms - 15 * 365 * 86400 * 1000  # khoảng rộng để panel theo thời gian có dữ liệu
    _, found = call(f"{GRAFANA}/api/search?type=dash-db")
    bad = 0
    for item in found:
        _, dash = call(f"{GRAFANA}/api/dashboards/uid/{item['uid']}")
        d = dash["dashboard"]
        print(f"\n== Dashboard: {d['title']} ({item['uid']})")
        for p in walk(d.get("panels", [])):
            if p.get("type") == "row" or not p.get("targets"):
                continue
            for t in p["targets"]:
                ds = t.get("datasource") or p.get("datasource") or {}
                q = {k: (subst(v, now_ms, from_ms) if isinstance(v, str) else v) for k, v in t.items()}
                q["datasource"] = ds
                q.setdefault("refId", "A")
                q["intervalMs"], q["maxDataPoints"] = 60000, 500
                # Prometheus chỉ giữ dữ liệu ngắn hạn: khoảng quá rộng làm bước nhảy lớn và bỏ lọt điểm gần đây.
                start = now_ms - 6 * 3600 * 1000 if ds.get("type") == "prometheus" else from_ms
                status, res = call(
                    f"{GRAFANA}/api/ds/query", {"queries": [q], "from": str(start), "to": str(now_ms)}
                )
                r = (res.get("results") or {}).get(q["refId"], {})
                err = r.get("error") or (res.get("message") if status >= 400 else None)
                frames = r.get("frames") or []
                rows = sum(len((f.get("data") or {}).get("values", [[]])[0] or []) for f in frames if (f.get("data") or {}).get("values"))
                if err:
                    bad += 1
                    print(f"  LỖI    [{p.get('id')}] {p.get('title')} ({ds.get('type')}): {str(err)[:220]}")
                elif rows == 0:
                    print(f"  NODATA [{p.get('id')}] {p.get('title')} ({ds.get('type')})")
                else:
                    print(f"  OK     [{p.get('id')}] {p.get('title')} ({rows} dòng)")
    return bad


def check_alerts() -> int:
    _, res = call(f"{GRAFANA}/api/prometheus/grafana/api/v1/rules")
    bad = 0
    print("\n== Rule cảnh báo Grafana")
    for g in res.get("data", {}).get("groups", []):
        for r in g.get("rules", []):
            health, state = r.get("health"), r.get("state")
            firing = [a for a in r.get("alerts") or [] if a.get("state", "").lower() in ("alerting", "firing")]
            mark = "OK  " if health == "ok" else "LỖI "
            if health != "ok":
                bad += 1
            extra = f" | đang báo: {len(firing)}" if firing else ""
            err = f" | {r.get('lastError')}" if r.get("lastError") else ""
            print(f"  {mark} {r['name']} (health={health}, state={state}){extra}{err}")
            for a in firing:
                lab = {k: v for k, v in a.get("labels", {}).items() if k in ("job", "task_id", "table", "layer", "service", "instance")}
                print(f"         -> {lab} từ {a.get('activeAt')}")
    return bad


def check_prometheus() -> int:
    _, res = call(f"{PROM}/api/v1/targets", auth=False)
    bad = 0
    print("\n== Target Prometheus")
    for t in res.get("data", {}).get("activeTargets", []):
        job, health = t.get("labels", {}).get("job"), t.get("health")
        if health != "up":
            bad += 1
            print(f"  DOWN {job} {t.get('scrapeUrl')} | {t.get('lastError')}")
    total = len(res.get("data", {}).get("activeTargets", []))
    print(f"  {total - bad}/{total} target up")
    return bad


if __name__ == "__main__":
    errors = check_dashboards() + check_alerts() + check_prometheus()
    print(f"\nTổng số lỗi: {errors}")
    sys.exit(1 if errors else 0)
