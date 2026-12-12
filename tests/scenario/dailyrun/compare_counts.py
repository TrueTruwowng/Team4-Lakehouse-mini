#!/usr/bin/env python3
"""So sanh so dong: Oracle nguon vs Bronze v6 (upsert-only) vs Silver v5 vs Gold v3.

Quy uoc moi (D6 + quarantine):
  - Bronze >= Oracle (khop bang sau Full; >= sau khi Oracle co DELETE)
  - Silver == Bronze - quarantined_active (hoac <= Bronze)
  - Gold == Silver
Dung: python compare_counts.py <nhan>
"""
import re
import sys
from pathlib import Path

OUT = Path(__file__).parent / "out"
GOLD = {
    "product_category_name_translation": "dim_category",
    "customers": "dim_customer",
    "sellers": "dim_seller",
    "products": "dim_product",
    "orders": "fct_orders",
    "order_items": "fct_order_items",
    "order_payments": "fct_order_payments",
    "order_reviews": "fct_order_reviews",
}
TABLES = [
    "product_category_name_translation",
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
]


def parse_oracle(text):
    return {m.group(1): int(m.group(2)) for m in re.finditer(r"^\s*([a-z_]+)\s+(\d+)\s*$", text, re.M)}


def parse_trino(text):
    rows = {}
    for line in text.splitlines():
        parts = [p.strip() for p in line.split("|")]
        if len(parts) == 3 and parts[2].isdigit() and parts[0] in ("bronze", "silver", "gold", "quarantine"):
            rows[(parts[0], parts[1])] = int(parts[2])
    return rows


def main(label):
    ora = parse_oracle((OUT / f"counts_{label}_oracle.txt").read_text(encoding="utf-8", errors="replace"))
    tri = parse_trino((OUT / f"counts_{label}_trino.txt").read_text(encoding="utf-8", errors="replace"))
    lines = [
        "| Bang | Oracle | Bronze v6 | Silver v5 | Quarantine | Gold v3 | Ket qua |",
        "|---|---:|---:|---:|---:|---:|:--:|",
    ]
    all_ok = True
    for t in TABLES:
        o = ora.get(t)
        b = tri.get(("bronze", t))
        s = tri.get(("silver", t))
        q = tri.get(("quarantine", t), 0)
        g = tri.get(("gold", GOLD[t]))
        bronze_ok = o is not None and b is not None and b >= o
        silver_ok = b is not None and s is not None and s <= b
        # dim_category = bản dịch + danh mục chưa dịch + dòng '__UNKNOWN__' nên chỉ cần >= Silver.
        gold_ok = s is not None and g is not None and (g >= s if t == 'product_category_name_translation' else g == s)
        ok = bronze_ok and silver_ok and gold_ok
        all_ok &= ok
        cells = [("-" if v is None else f"{v:,}") for v in (o, b, s, q, g)]
        lines.append(f"| {t} -> {GOLD[t]} | " + " | ".join(cells) + f" | {'PASS' if ok else 'FAIL'} |")
    lines.append(f"\nGold dim_date: {tri.get(('gold', 'dim_date'), '-')} ngay.")
    lines.append(f"\n**Tong ket: {'PASS - tat ca cac bang dat chuan v6/v5/v3' if all_ok else 'FAIL - co bang lech'}**")
    text = "\n".join(lines)
    (OUT / f"counts_{label}.md").write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
