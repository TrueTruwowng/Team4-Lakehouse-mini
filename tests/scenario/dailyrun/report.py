#!/usr/bin/env python3
"""Bao cao KPI 3 pha: Truoc | Du kien | Thuc te (Gold). Chi dung thu vien chuan.

Dau vao (thu muc out/, CSV 'kpi,dim,val'):
  oracle_before.csv  oracle_exp0.csv  oracle_exp1.csv     KPI tinh tu bang NGUON (Oracle): hien tai, du kien sau giai doan 0, du kien sau giai doan chinh
  gold_before.csv    gold_after0.csv  gold_after1.csv     KPI tinh tu bang GOLD (thuc te): truoc khi nap, sau pipeline giai doan 0, sau pipeline giai doan chinh
File nao chua co thi cot do hien '-'. Ket qua: out/STATS.md
"""
import csv
import sys
from pathlib import Path

OUT = Path(__file__).parent / "out"
FILES = {
    "ob": "oracle_before.csv", "e0": "oracle_exp0.csv", "e1": "oracle_exp1.csv",
    "gb": "gold_before.csv", "a0": "gold_after0.csv", "a1": "gold_after1.csv",
}
FLOAT_KPIS = ("M22", "M27", "M27_month", "M33_band", "M35_band")


def load(name):
    path = OUT / FILES[name]
    if not path.exists():
        return None
    data = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.reader(handle):
            if len(row) < 3 or row[0] in ("kpi", "KPI") or not row[0]:
                continue
            label = "NA" if row[1] == "Chưa xác định" else row[1]  # Gold ghi 'Chưa xác định' cho san pham khong co danh muc, Oracle ghi NA
            try:
                data[(row[0], row[1] if label == row[1] else label)] = float(row[2])
            except ValueError:
                pass
    return data


def same(kpi, a, b):
    if a is None or b is None:
        return None
    if kpi in FLOAT_KPIS:
        return abs(a - b) <= 1e-5  # ty le: Gold lam tron 5 chu so thap phan
    return abs(a - b) <= 0.005  # tien/so dem: sai so duoi 1 cent


def fmt(value, kpi=""):
    if value is None:
        return "-"
    if kpi in FLOAT_KPIS:
        return f"{value:.6f}"
    if float(value).is_integer():
        return f"{int(value):,}"
    return f"{value:,.2f}"


def main():
    d = {k: load(k) for k in FILES}
    keys = set()
    for v in d.values():
        if v:
            keys |= set(v)
    headline = [("ROWS", x) for x in ("orders", "customers", "order_items", "order_payments", "order_reviews", "products", "sellers")]
    headline += [("M01", "ALL"), ("M01_month", "2026-11"), ("M01_month", "2026-12"), ("M02", "ALL"), ("M02_month", "2026-11"), ("M02_month", "2026-12"),
                 ("M07_month", "2026-11"), ("M07_month", "2026-12")]
    headline += [("M08_status", s) for s in ("delivered", "shipped", "invoiced", "processing", "approved", "created", "canceled", "unavailable")]
    headline += [("M20", "ALL"), ("M21", "ALL"), ("M22", "ALL"), ("M25", "ALL"), ("M27", "ALL")]
    headline += [("M28_band", b) for b in ("0", "1-3", "4-7", "8+")] + [("M33_band", b) for b in ("0", "1-3", "4-7", "8+")]

    lines = ["# Thong ke KPI: Truoc | Du kien | Thuc te", "",
             "Truoc = Oracle/Gold hien tai. Du kien = tinh tu bang NGUON (Oracle) sau khi ap dung du lieu thu. Thuc te = tinh tu bang GOLD sau pipeline.",
             "Cot 'Khop?' so Thuc te voi Du kien cua cung pha (OK / LECH / -: chua co thuc te).", "",
             "| KPI | Chieu | Truoc (Oracle) | Truoc (Gold) | Du kien P0 | Thuc te P0 | Khop? | Du kien P1 | Thuc te P1 | Khop? | Thay doi du kien (P1-Truoc) |",
             "|---|---|---:|---:|---:|---:|:--:|---:|---:|:--:|---:|"]

    def cell(name, key):
        return d[name].get(key) if d[name] is not None else None

    def verdict(kpi, e, a):
        r = same(kpi, e, a)
        return "-" if r is None else ("OK" if r else "LECH")

    for key in headline:
        kpi, dim = key
        ob, gb, e0, a0, e1, a1 = (cell(n, key) for n in ("ob", "gb", "e0", "a0", "e1", "a1"))
        delta = None if (e1 is None or ob is None) else e1 - ob
        lines.append(f"| {kpi} | {dim} | {fmt(ob, kpi)} | {fmt(gb, kpi)} | {fmt(e0, kpi)} | {fmt(a0, kpi)} | {verdict(kpi, e0, a0)} | "
                     f"{fmt(e1, kpi)} | {fmt(a1, kpi)} | {verdict(kpi, e1, a1)} | {fmt(delta, kpi)} |")

    lines += ["", "## So khop toan bo KPI (moi chieu: thang, bang, danh muc, nhom tre...)", "",
              "| Pha | So KPI so sanh | Khop | Lech | Thieu o Gold |", "|---|---:|---:|---:|---:|"]
    for phase, e, a in (("Truoc (Oracle vs Gold)", "ob", "gb"), ("Giai doan 0", "e0", "a0"), ("Giai doan chinh", "e1", "a1")):
        if d[e] is None or d[a] is None:
            lines.append(f"| {phase} | - | - | - | - |")
            continue
        ok = bad = missing = 0
        mismatches = []
        for key, value in d[e].items():
            other = d[a].get(key)
            if other is None:
                missing += 1
            elif same(key[0], value, other):
                ok += 1
            else:
                bad += 1
                mismatches.append((key, value, other))
        lines.append(f"| {phase} | {len(d[e])} | {ok} | {bad} | {missing} |")
        if mismatches:
            lines += ["", f"Lech o pha '{phase}' (toi da 30 dong):", "", "| KPI | Chieu | Du kien | Thuc te |", "|---|---|---:|---:|"]
            lines += [f"| {k[0]} | {k[1]} | {fmt(v, k[0])} | {fmt(o, k[0])} |" for k, v, o in mismatches[:30]]
            lines.append("")
    (OUT / "STATS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    sys.exit(main())
