#!/usr/bin/env python3
"""Sinh DỮ LIỆU THỬ Olist cho N ngày liên tiếp → một file SQL nạp vào Oracle (schema OLIST) trong MỘT transaction.

Chỉ dùng thư viện chuẩn Python 3.11+. Không kết nối database: đọc dữ liệu tham chiếu do export_reference.sql xuất ra.
Random có seed cố định → cùng seed + cùng dữ liệu tham chiếu thì ra đúng cùng một bộ dữ liệu (tái lập được).

Quy tắc (theo yêu cầu nhóm trưởng DO, 25/11/2026):
- Mỗi ngày D là "ảnh chụp cuối ngày D", chỉ INSERT. Mọi timestamp sự kiện ≤ D 23:59:59
  (purchase, approved, carrier, delivered, shipping_limit, review creation/answer).
  Riêng order_estimated_delivery_date (ngày giao dự kiến) được phép ở tương lai, để 00:00:00 như Olist gốc.
- Chuỗi thời gian: purchase ≤ approved ≤ carrier ≤ delivered ≤ review_creation ≤ review_answer.
- Chưa giao xong → order_delivered_customer_date = NULL; null theo trạng thái giống Olist gốc.
- Mô hình khách hàng Olist: mỗi đơn một customer_id mới; khách quen dùng lại customer_unique_id + địa chỉ của họ;
  mỗi ngày có ít nhất 1 người mua 2–3 đơn; người mua mới (unique_id mới) chỉ 1–2/ngày.
- customers/sellers/products mới: tần suất thấp; zip/city/state và danh mục CHÉP từ dữ liệu có sẵn, không tạo mã mới.
- Đơn có 1–3 item (có thể lặp cùng sản phẩm); giá/phí ship lấy theo trung vị của cặp sản phẩm–seller trong dữ liệu gốc.
- Tổng payment_value của đơn = tổng (price + freight_value) của đơn, chính xác tới cent.
- Review: ~80% đơn delivered, ~50% đơn canceled/unavailable; tạo sau mua (và sau giao nếu đã giao), trong ngày.
  Lệch có chủ đích so với Olist gốc: review_creation_date có giờ cụ thể (Olist gốc để 00:00 ngày hôm sau),
  vì ngày hôm sau sẽ vượt quá ngày được sinh.

Cách dùng: xem tests/synthetic_olist/README.md (công cụ chạy tay tại gốc repo; DAG tự sinh dữ liệu đã bỏ 10/12/2026).
"""
from __future__ import annotations

import argparse
import csv
import io
import random
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

# Mặc định cho chạy tay tại gốc repo; DAG luôn truyền --reference/--out-dir nên không dùng các giá trị này.
WORK_DEFAULT = Path("tests/synthetic_olist/work")
CENT = Decimal("0.01")

# Trọng số lấy gần theo phân bố Olist gốc nhưng nâng tỉ lệ các trạng thái hiếm để kiểm thử có đủ trường hợp.
STATUS_WEIGHTS = {"delivered": 50, "shipped": 15, "invoiced": 7, "processing": 7, "approved": 4,
                  "created": 5, "canceled": 8, "unavailable": 4}
PAYMENT_WEIGHTS = {"credit_card": 74, "boleto": 19, "voucher": 5, "debit_card": 2}
INSTALLMENT_WEIGHTS = {1: 50, 2: 12, 3: 10, 4: 7, 5: 5, 6: 4, 8: 4, 10: 8}
ITEM_COUNT_WEIGHTS = {1: 60, 2: 25, 3: 15}
SCORE_DELIVERED = {5: 64, 4: 20, 3: 8, 2: 3, 1: 5}
SCORE_PROBLEM = {1: 60, 2: 20, 3: 10, 4: 5, 5: 5}

# Câu nhận xét tự viết (không chép từ dữ liệu gốc), theo nhóm điểm.
COMMENT_TITLES = {"good": ["Recomendo", "Muito bom", "Gostei", "Ótimo produto"],
                  "mid": ["Razoável", "Poderia ser melhor"],
                  "bad": ["Não recomendo", "Decepcionado", "Problema com o pedido"]}
COMMENT_MESSAGES = {"good": ["Produto chegou bem embalado e dentro do prazo.", "Tudo certo com a compra, obrigado.",
                             "Qualidade boa, igual ao anúncio."],
                    "mid": ["Produto ok, mas a embalagem veio amassada.", "Atendeu, porém esperava um pouco mais."],
                    "bad": ["O pedido foi cancelado e ninguém me explicou o motivo.",
                            "Produto indisponível depois do pagamento.", "Ainda aguardo retorno da loja."]}


def weighted(rng: random.Random, weights: dict):
    keys = list(weights)
    return rng.choices(keys, weights=[weights[k] for k in keys], k=1)[0]


# ----------------------------------------------------------------------------- dữ liệu tham chiếu
def read_reference(path: Path) -> dict[str, list[dict]]:
    """reference.csv gồm nhiều khối '#TABLE <tên>' + CSV có header (sqlplus MARKUP CSV)."""
    blocks: dict[str, list[str]] = {}
    current = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("#TABLE "):
            current = line.split(" ", 1)[1].strip()
            blocks[current] = []
        elif current and line.strip():
            blocks[current].append(line)
    out = {}
    for name, lines in blocks.items():
        rows = list(csv.DictReader(io.StringIO("\n".join(lines))))
        out[name] = [{k.lower(): v for k, v in r.items()} for r in rows]
    missing = {"persons", "seller_addresses", "pairs", "product_templates", "guard"} - out.keys()
    if missing:
        sys.exit(f"reference.csv thiếu khối: {sorted(missing)} — chạy lại export_reference.sql")
    return out


@dataclass
class Person:
    unique_id: str
    zip: str
    city: str
    state: str
    synthetic: bool = False


@dataclass
class Pair:
    product_id: str
    seller_id: str
    category: str
    price: Decimal
    freight: Decimal


# ----------------------------------------------------------------------------- bản ghi sinh ra
@dataclass
class Day:
    day: date
    sellers: list[dict] = field(default_factory=list)
    products: list[dict] = field(default_factory=list)
    customers: list[dict] = field(default_factory=list)
    orders: list[dict] = field(default_factory=list)
    items: list[dict] = field(default_factory=list)
    payments: list[dict] = field(default_factory=list)
    reviews: list[dict] = field(default_factory=list)


class Generator:
    def __init__(self, ref: dict, seed: int, start: date, days: int, orders_per_day: int | None = None):
        self.rng = random.Random(seed)
        self.orders_per_day = orders_per_day
        self.start, self.days = start, days
        self.persons = [Person(r["customer_unique_id"], r["zip"], r["city"], r["state"]) for r in ref["persons"]]
        # Bảng sellers gốc có 17 zip mang 2 bang khác nhau (vd 88301 itajai ghi cả SC lẫn SP); customers thì không.
        # → Seller mới chỉ chép bộ (zip, city, state) cũng xuất hiện ở customers, để không nhân bản lỗi nguồn.
        person_triples = {(p.zip, p.city, p.state) for p in self.persons}
        self.seller_addresses = [a for a in ref["seller_addresses"]
                                 if (a["zip"], a["city"], a["state"]) in person_triples]
        self.pairs = [Pair(r["product_id"], r["seller_id"], r["category"], Decimal(r["price"]), Decimal(r["freight"]))
                      for r in ref["pairs"]]
        self.pairs_by_cat: dict[str, list[Pair]] = defaultdict(list)
        for p in self.pairs:
            self.pairs_by_cat[p.category].append(p)
        self.templates_by_cat: dict[str, list[dict]] = defaultdict(list)
        for t in ref["product_templates"]:
            self.templates_by_cat[t["category"]].append(t)
        self.categories = sorted(c for c in self.pairs_by_cat if self.templates_by_cat.get(c))
        self.synthetic_persons: list[Person] = []
        self.used_ids: set[str] = set()
        # Ngày có seller mới / sản phẩm mới (tần suất thấp): 2 và 3 ngày trong khoảng, cố định theo seed.
        all_days = [start + timedelta(d) for d in range(days)]
        self.new_seller_days = set(self.rng.sample(all_days, k=min(2, days)))
        self.new_product_days = set(self.rng.sample(all_days, k=min(3, days)))

    def new_id(self) -> str:
        while True:
            v = f"{self.rng.getrandbits(128):032x}"
            if v not in self.used_ids:
                self.used_ids.add(v)
                return v

    def seconds(self, lo_min: float, hi_min: float) -> timedelta:
        return timedelta(seconds=self.rng.randint(int(lo_min * 60), int(hi_min * 60)))

    # ---- một ngày
    def generate_day(self, d: date) -> Day:
        rng, out = self.rng, Day(d)
        day_start = datetime(d.year, d.month, d.day)
        day_end = day_start + timedelta(days=1) - timedelta(seconds=1)

        # Seller mới (chép địa chỉ của một seller có sẵn)
        day_new_sellers = []
        if d in self.new_seller_days:
            a = rng.choice(self.seller_addresses)
            s = {"seller_id": self.new_id(), "zip": a["zip"], "city": a["city"], "state": a["state"]}
            out.sellers.append(s)
            day_new_sellers.append(s["seller_id"])

        # Sản phẩm mới (danh mục có sẵn; kích thước chép từ một sản phẩm cùng danh mục; giá theo một cặp cùng danh mục)
        mandatory: list[Pair] = []
        if d in self.new_product_days:
            cat = rng.choice(self.categories)
            t = rng.choice(self.templates_by_cat[cat])
            ref_pair = rng.choice(self.pairs_by_cat[cat])
            seller = day_new_sellers[0] if day_new_sellers else ref_pair.seller_id
            pid = self.new_id()
            out.products.append({"product_id": pid, "category": cat, **{k: t[k] for k in (
                "product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g",
                "product_length_cm", "product_height_cm", "product_width_cm")}})
            mandatory.append(Pair(pid, seller, cat, ref_pair.price, ref_pair.freight))
        elif day_new_sellers:  # seller mới không có sản phẩm mới → bán một sản phẩm có sẵn (cặp mới)
            p = rng.choice(self.pairs)
            mandatory.append(Pair(p.product_id, day_new_sellers[0], p.category, p.price, p.freight))

        # Người mua trong ngày
        n_orders = self.orders_per_day or rng.randint(8, 12)
        new_people = []
        for _ in range(rng.randint(1, 2)):
            src = rng.choice(self.persons)  # chép địa chỉ có sẵn
            new_people.append(Person(self.new_id(), src.zip, src.city, src.state, synthetic=True))

        def existing_person() -> Person:
            if self.synthetic_persons and rng.random() < 0.3:  # khách thử của các ngày trước quay lại
                return rng.choice(self.synthetic_persons)
            return rng.choice(self.persons)

        multi = rng.choice(new_people) if rng.random() < 0.5 else existing_person()
        buyers = [multi] * rng.randint(2, 3)
        buyers += [p for p in new_people if p is not multi]
        while len(buyers) < n_orders:
            p = existing_person()
            if p is not multi:
                buyers.append(p)
        rng.shuffle(buyers)

        for idx, person in enumerate(buyers):
            self.make_order(out, person, day_start, day_end, mandatory if idx == 0 else [])
        self.synthetic_persons.extend(new_people)
        return out

    # ---- một đơn hàng
    def make_order(self, out: Day, person: Person, day_start: datetime, day_end: datetime, mandatory: list[Pair]):
        rng = self.rng
        status = weighted(rng, STATUS_WEIGHTS)
        pay_type = weighted(rng, PAYMENT_WEIGHTS)
        has_review = rng.random() < (0.8 if status == "delivered" else 0.5 if status in ("canceled", "unavailable") else 0)

        latest_purchase = {"delivered": 13 * 60, "shipped": 19 * 60, "created": 23 * 60 + 50}.get(status, 22 * 60)
        for _ in range(10_000):  # sinh lại tới khi cả chuỗi sự kiện nằm trong ngày
            purchase = day_start + self.seconds(5, latest_purchase)
            approved = carrier = delivered = None
            needs_approved = status not in ("created",) and not (status == "canceled" and rng.random() < 0.25)
            if needs_approved:
                approved = purchase + (self.seconds(60, 240) if pay_type == "boleto" else self.seconds(2, 60))
            if status in ("shipped", "delivered") or (status == "canceled" and approved and rng.random() < 0.1):
                carrier = approved + self.seconds(60, 300)
            if status == "delivered":
                delivered = carrier + self.seconds(60, 360)
            last = delivered or carrier or approved or purchase
            review_created = review_answered = None
            if has_review:
                review_created = last + self.seconds(15, 120)
                answer = review_created + self.seconds(10, 240)
                review_answered = answer if answer <= day_end else None
            limit_base = approved or purchase
            shipping_limit = min(day_end, limit_base + self.seconds(120, 360))
            if max(x for x in (last, review_created, shipping_limit) if x) <= day_end:
                break
        else:
            raise RuntimeError("không xếp được chuỗi thời gian trong ngày")

        estimated = datetime.combine(purchase.date(), datetime.min.time()) + timedelta(days=rng.randint(7, 30))
        customer_id, order_id = self.new_id(), self.new_id()
        out.customers.append({"customer_id": customer_id, "customer_unique_id": person.unique_id,
                              "zip": person.zip, "city": person.city, "state": person.state})
        out.orders.append({"order_id": order_id, "customer_id": customer_id, "status": status, "purchase": purchase,
                           "approved": approved, "carrier": carrier, "delivered": delivered, "estimated": estimated})

        # Items
        n_items = max(len(mandatory), weighted(rng, ITEM_COUNT_WEIGHTS))
        chosen = list(mandatory)
        while len(chosen) < n_items:
            chosen.append(chosen[-1] if chosen and rng.random() < 0.4 else rng.choice(self.pairs))
        total = Decimal("0")
        for i, p in enumerate(chosen, start=1):
            out.items.append({"order_id": order_id, "order_item_id": i, "product_id": p.product_id,
                              "seller_id": p.seller_id, "shipping_limit": shipping_limit,
                              "price": p.price, "freight": p.freight})
            total += p.price + p.freight

        # Payments: tổng khớp chính xác tới cent
        if pay_type == "credit_card" and rng.random() < 0.1 and total > Decimal("1.00"):
            voucher = (total * Decimal(str(rng.uniform(0.1, 0.5)))).quantize(CENT, ROUND_HALF_UP)
            parts = [("voucher", 1, voucher), ("credit_card", weighted(rng, INSTALLMENT_WEIGHTS), total - voucher)]
        else:
            inst = weighted(rng, INSTALLMENT_WEIGHTS) if pay_type == "credit_card" else 1
            parts = [(pay_type, inst, total)]
        for seq, (ptype, inst, value) in enumerate(parts, start=1):
            out.payments.append({"order_id": order_id, "seq": seq, "type": ptype, "installments": inst, "value": value})

        # Review
        if has_review:
            score = weighted(rng, SCORE_DELIVERED if status == "delivered" else SCORE_PROBLEM)
            mood = "good" if score >= 4 else "mid" if score == 3 else "bad"
            out.reviews.append({
                "review_id": self.new_id(), "order_id": order_id, "score": score,
                "title": rng.choice(COMMENT_TITLES[mood]) if rng.random() < 0.15 else None,
                "message": rng.choice(COMMENT_MESSAGES[mood]) if rng.random() < 0.45 else None,
                "created": review_created, "answered": review_answered})

    def run(self) -> list[Day]:
        return [self.generate_day(self.start + timedelta(d)) for d in range(self.days)]


# ----------------------------------------------------------------------------- tự kiểm tra trước khi ghi SQL
def self_check(days: list[Day]) -> list[str]:
    errors = []
    for day in days:
        end = datetime(day.day.year, day.day.month, day.day.day) + timedelta(days=1) - timedelta(seconds=1)
        items_by_order = defaultdict(list)
        for it in day.items:
            items_by_order[it["order_id"]].append(it)
        pay_by_order = defaultdict(Decimal)
        for p in day.payments:
            pay_by_order[p["order_id"]] += p["value"]
        reviews = {r["order_id"]: r for r in day.reviews}
        for o in day.orders:
            chain = [o["purchase"], o["approved"], o["carrier"], o["delivered"]]
            r = reviews.get(o["order_id"])
            if r:
                chain += [r["created"], r["answered"]]
            present = [t for t in chain if t]
            if any(t > end for t in present):
                errors.append(f"{o['order_id']}: timestamp vượt {end}")
            if present != sorted(present):
                errors.append(f"{o['order_id']}: chuỗi thời gian không tăng dần")
            if (o["status"] == "delivered") != (o["delivered"] is not None):
                errors.append(f"{o['order_id']}: delivered/status không khớp")
            its = items_by_order[o["order_id"]]
            if not its or [i["order_item_id"] for i in its] != list(range(1, len(its) + 1)):
                errors.append(f"{o['order_id']}: order_item_id sai")
            if any(i["shipping_limit"] > end or i["shipping_limit"] < o["purchase"] for i in its):
                errors.append(f"{o['order_id']}: shipping_limit ngoài ngày")
            if sum((i["price"] + i["freight"] for i in its), Decimal("0")) != pay_by_order[o["order_id"]]:
                errors.append(f"{o['order_id']}: payment ≠ items")
            if o["estimated"].date() <= o["purchase"].date():
                errors.append(f"{o['order_id']}: estimated không sau ngày mua")
    return errors


# ----------------------------------------------------------------------------- ghi SQL
def q(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, datetime):
        return f"TIMESTAMP '{v:%Y-%m-%d %H:%M:%S}'"
    if isinstance(v, (int, Decimal)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def ins(table: str, cols: list[str], vals: list) -> str:
    return f"INSERT INTO olist.{table} ({', '.join(cols)}) VALUES ({', '.join(q(v) for v in vals)});"


def render_sql(days: list[Day], start: date, n_days: int, seed: int, append: bool = False) -> str:
    end_excl = start + timedelta(n_days)
    tot = Counter()
    for d in days:
        for k in ("sellers", "products", "customers", "orders", "items", "payments", "reviews"):
            tot[k] += len(getattr(d, k))
    new_sellers = [s["seller_id"] for d in days for s in d.sellers]
    new_products = [p["product_id"] for d in days for p in d.products]
    S = (f"o.order_purchase_timestamp >= TIMESTAMP '{start:%Y-%m-%d} 00:00:00' "
         f"AND o.order_purchase_timestamp < TIMESTAMP '{end_excl:%Y-%m-%d} 00:00:00'")
    if append:
        ids = [o["order_id"] for d in days for o in d.orders]
        S = "o.order_id IN (" + ",\n".join(", ".join(q(x) for x in ids[k:k + 6]) for k in range(0, len(ids), 6)) + ")"
    DAY_END = "TRUNC(o.order_purchase_timestamp) + INTERVAL '1' DAY - INTERVAL '1' SECOND"
    in_list = lambda ids: ", ".join(q(i) for i in ids) or "NULL"  # noqa: E731

    L = [f"-- DỮ LIỆU THỬ Olist {start} → {end_excl - timedelta(1)} (seed {seed}). Sinh bởi tests/synthetic_olist/generate_olist_days.py",
         "-- KHÔNG phải dữ liệu thật. Nhận diện: order_purchase_timestamp từ 2026-11-25; id dòng mới trong manifest.csv.",
         "WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK", "WHENEVER OSERROR EXIT FAILURE ROLLBACK",
         "SET DEFINE OFF", "SET FEEDBACK OFF", "SET SERVEROUTPUT ON", "",
         ] + ([] if append else [
         "-- Chặn nạp chồng: đã có đơn trong khoảng ngày này thì dừng, không ghi gì.",
         "DECLARE n NUMBER; BEGIN",
         f"  SELECT COUNT(*) INTO n FROM olist.orders o WHERE {S};",
         "  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20001, 'Đã có ' || n || ' đơn trong khoảng ngày thử — xóa bằng cleanup.sql trước khi nạp lại'); END IF;",
         "END;", "/", ""])
    for d in days:
        L.append(f"-- ===== {d.day} =====")
        for s in d.sellers:
            L.append(ins("sellers", ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
                         [s["seller_id"], s["zip"], s["city"], s["state"]]))
        for p in d.products:
            L.append(ins("products", ["product_id", "product_category_name", "product_name_lenght",
                                      "product_description_lenght", "product_photos_qty", "product_weight_g",
                                      "product_length_cm", "product_height_cm", "product_width_cm"],
                         [p["product_id"], p["category"]] + [int(p[k]) for k in (
                             "product_name_lenght", "product_description_lenght", "product_photos_qty",
                             "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm")]))
        for c in d.customers:
            L.append(ins("customers", ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                                       "customer_city", "customer_state"],
                         [c["customer_id"], c["customer_unique_id"], c["zip"], c["city"], c["state"]]))
        for o in d.orders:
            L.append(ins("orders", ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                                    "order_approved_at", "order_delivered_carrier_date",
                                    "order_delivered_customer_date", "order_estimated_delivery_date"],
                         [o["order_id"], o["customer_id"], o["status"], o["purchase"], o["approved"],
                          o["carrier"], o["delivered"], o["estimated"]]))
        for i in d.items:
            L.append(ins("order_items", ["order_id", "order_item_id", "product_id", "seller_id",
                                         "shipping_limit_date", "price", "freight_value"],
                         [i["order_id"], i["order_item_id"], i["product_id"], i["seller_id"],
                          i["shipping_limit"], i["price"], i["freight"]]))
        for p in d.payments:
            L.append(ins("order_payments", ["order_id", "payment_sequential", "payment_type",
                                            "payment_installments", "payment_value"],
                         [p["order_id"], p["seq"], p["type"], p["installments"], p["value"]]))
        for r in d.reviews:
            L.append(ins("order_reviews", ["review_id", "order_id", "review_score", "review_comment_title",
                                           "review_comment_message", "review_creation_date",
                                           "review_answer_timestamp"],
                         [r["review_id"], r["order_id"], r["score"], r["title"], r["message"],
                          r["created"], r["answered"]]))
        L.append("")

    # Kiểm tra trong cùng transaction: có lỗi → RAISE → WHENEVER SQLERROR → ROLLBACK, không ghi gì.
    checks = [
        ("so_don", f"SELECT ABS(COUNT(*) - {tot['orders']}) FROM olist.orders o WHERE {S}"),
        ("so_item", f"SELECT ABS(COUNT(*) - {tot['items']}) FROM olist.order_items i JOIN olist.orders o ON o.order_id = i.order_id WHERE {S}"),
        ("so_payment", f"SELECT ABS(COUNT(*) - {tot['payments']}) FROM olist.order_payments p JOIN olist.orders o ON o.order_id = p.order_id WHERE {S}"),
        ("so_review", f"SELECT ABS(COUNT(*) - {tot['reviews']}) FROM olist.order_reviews r JOIN olist.orders o ON o.order_id = r.order_id WHERE {S}"),
        ("so_customer", f"SELECT ABS(COUNT(DISTINCT o.customer_id) - {tot['customers']}) FROM olist.orders o WHERE {S}"),
        ("timestamp_don_vuot_ngay", f"SELECT COUNT(*) FROM olist.orders o WHERE {S} AND (o.order_approved_at > {DAY_END} OR o.order_delivered_carrier_date > {DAY_END} OR o.order_delivered_customer_date > {DAY_END})"),
        ("shipping_limit_ngoai_ngay", f"SELECT COUNT(*) FROM olist.order_items i JOIN olist.orders o ON o.order_id = i.order_id WHERE {S} AND (i.shipping_limit_date > {DAY_END} OR i.shipping_limit_date < o.order_purchase_timestamp)"),
        ("review_vuot_ngay", f"SELECT COUNT(*) FROM olist.order_reviews r JOIN olist.orders o ON o.order_id = r.order_id WHERE {S} AND (r.review_creation_date > {DAY_END} OR r.review_answer_timestamp > {DAY_END})"),
        ("thu_tu_thoi_gian", f"SELECT COUNT(*) FROM olist.orders o WHERE {S} AND (o.order_approved_at < o.order_purchase_timestamp OR o.order_delivered_carrier_date < NVL(o.order_approved_at, o.order_purchase_timestamp) OR o.order_delivered_customer_date < o.order_delivered_carrier_date)"),
        ("review_truoc_mua_hoac_giao", f"SELECT COUNT(*) FROM olist.order_reviews r JOIN olist.orders o ON o.order_id = r.order_id WHERE {S} AND (r.review_creation_date < GREATEST(o.order_purchase_timestamp, NVL(o.order_approved_at, o.order_purchase_timestamp), NVL(o.order_delivered_carrier_date, o.order_purchase_timestamp), NVL(o.order_delivered_customer_date, o.order_purchase_timestamp)) OR r.review_answer_timestamp < r.review_creation_date)"),
        ("estimated_khong_sau_ngay_mua", f"SELECT COUNT(*) FROM olist.orders o WHERE {S} AND o.order_estimated_delivery_date < TRUNC(o.order_purchase_timestamp) + 1"),
        ("null_theo_trang_thai", f"""SELECT COUNT(*) FROM olist.orders o WHERE {S} AND NOT (
             (o.order_status = 'delivered' AND o.order_approved_at IS NOT NULL AND o.order_delivered_carrier_date IS NOT NULL AND o.order_delivered_customer_date IS NOT NULL)
          OR (o.order_status = 'shipped' AND o.order_approved_at IS NOT NULL AND o.order_delivered_carrier_date IS NOT NULL AND o.order_delivered_customer_date IS NULL)
          OR (o.order_status IN ('approved','invoiced','processing','unavailable') AND o.order_approved_at IS NOT NULL AND o.order_delivered_carrier_date IS NULL AND o.order_delivered_customer_date IS NULL)
          OR (o.order_status = 'created' AND o.order_approved_at IS NULL AND o.order_delivered_carrier_date IS NULL AND o.order_delivered_customer_date IS NULL)
          OR (o.order_status = 'canceled' AND o.order_delivered_customer_date IS NULL AND (o.order_delivered_carrier_date IS NULL OR o.order_approved_at IS NOT NULL)))"""),
        ("payment_khac_items", f"SELECT COUNT(*) FROM (SELECT o.order_id, (SELECT NVL(SUM(price + freight_value), 0) FROM olist.order_items i WHERE i.order_id = o.order_id) it, (SELECT NVL(SUM(payment_value), 0) FROM olist.order_payments p WHERE p.order_id = o.order_id) pay FROM olist.orders o WHERE {S}) WHERE it <> pay OR it = 0"),
        ("order_item_id_khong_lien_tuc", f"SELECT COUNT(*) FROM (SELECT i.order_id FROM olist.order_items i JOIN olist.orders o ON o.order_id = i.order_id WHERE {S} GROUP BY i.order_id HAVING MAX(i.order_item_id) <> COUNT(*) OR MIN(i.order_item_id) <> 1)"),
        ("dia_chi_customer_moi_tao", f"SELECT COUNT(*) FROM olist.orders o JOIN olist.customers c ON c.customer_id = o.customer_id WHERE {S} AND NOT EXISTS (SELECT 1 FROM olist.customers c2 WHERE c2.customer_zip_code_prefix = c.customer_zip_code_prefix AND c2.customer_city = c.customer_city AND c2.customer_state = c.customer_state AND NOT EXISTS (SELECT 1 FROM olist.orders o2 WHERE o2.customer_id = c2.customer_id AND o2.order_purchase_timestamp >= TIMESTAMP '{start:%Y-%m-%d} 00:00:00'))"),
        ("dia_chi_seller_moi_tao", f"SELECT COUNT(*) FROM olist.sellers s WHERE s.seller_id IN ({in_list(new_sellers)}) AND (NOT EXISTS (SELECT 1 FROM olist.sellers s2 WHERE s2.seller_id NOT IN ({in_list(new_sellers)}) AND s2.seller_zip_code_prefix = s.seller_zip_code_prefix AND s2.seller_city = s.seller_city AND s2.seller_state = s.seller_state) OR NOT EXISTS (SELECT 1 FROM olist.customers c WHERE c.customer_zip_code_prefix = s.seller_zip_code_prefix AND c.customer_city = s.seller_city AND c.customer_state = s.seller_state))"),
        ("zip_mang_nhieu_bang", f"SELECT COUNT(*) FROM olist.orders o JOIN olist.customers c ON c.customer_id = o.customer_id WHERE {S} AND EXISTS (SELECT 1 FROM olist.customers c2 WHERE c2.customer_zip_code_prefix = c.customer_zip_code_prefix AND c2.customer_state <> c.customer_state)"),
        ("danh_muc_moi_tao", f"SELECT COUNT(*) FROM olist.products p WHERE p.product_id IN ({in_list(new_products)}) AND p.product_category_name NOT IN (SELECT product_category_name FROM olist.product_category_name_translation)"),
        ("seller_product_moi_khong_duoc_ban", f"SELECT {len(new_sellers) + len(new_products)} - (SELECT COUNT(DISTINCT seller_id) FROM olist.order_items WHERE seller_id IN ({in_list(new_sellers)})) - (SELECT COUNT(DISTINCT product_id) FROM olist.order_items WHERE product_id IN ({in_list(new_products)})) FROM dual"),
    ]
    L += ["-- ===== Kiểm tra (kỳ vọng mọi giá trị = 0) =====", "DECLARE", "  n NUMBER; bad NUMBER := 0;", "BEGIN"]
    for name, sql in checks:
        L += [f"  EXECUTE IMMEDIATE q'[{sql.strip()}]' INTO n;",
              f"  DBMS_OUTPUT.PUT_LINE(RPAD('{name}', 36) || CASE WHEN n = 0 THEN 'PASS' ELSE 'FAIL (' || n || ')' END);",
              "  IF n <> 0 THEN bad := bad + 1; END IF;"]
    L += ["  IF bad > 0 THEN RAISE_APPLICATION_ERROR(-20002, bad || ' kiểm tra FAIL — ROLLBACK, không ghi gì'); END IF;",
          "END;", "/", "", "COMMIT;", "PROMPT COMMIT OK", "EXIT", ""]
    return "\n".join(L)


def render_cleanup(days: list[Day], start: date, n_days: int) -> str:
    """Xóa đúng các dòng đã sinh (theo id), thứ tự con → cha. Chỉ ghi ra file, KHÔNG tự chạy."""
    end_excl = start + timedelta(n_days)
    orders = [o["order_id"] for d in days for o in d.orders]
    customers = [c["customer_id"] for d in days for c in d.customers]
    sellers = [s["seller_id"] for d in days for s in d.sellers]
    products = [p["product_id"] for d in days for p in d.products]
    lst = lambda ids: ", ".join(q(i) for i in ids) or "NULL"  # noqa: E731
    return "\n".join([
        f"-- ⚠️ XÓA dữ liệu thử Olist {start} → {end_excl - timedelta(1)} khỏi Oracle (theo id trong manifest).",
        "-- Chỉ chạy khi chắc chắn; sau COMMIT không hoàn tác được. Dữ liệu Olist gốc không bị đụng tới.",
        "WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK", "SET DEFINE OFF",
        f"DELETE FROM olist.order_reviews  WHERE order_id IN ({lst(orders)});",
        f"DELETE FROM olist.order_payments WHERE order_id IN ({lst(orders)});",
        f"DELETE FROM olist.order_items    WHERE order_id IN ({lst(orders)});",
        f"DELETE FROM olist.orders         WHERE order_id IN ({lst(orders)});",
        f"DELETE FROM olist.customers      WHERE customer_id IN ({lst(customers)});",
        f"DELETE FROM olist.products       WHERE product_id IN ({lst(products)});",
        f"DELETE FROM olist.sellers        WHERE seller_id  IN ({lst(sellers)});",
        "COMMIT;", "PROMPT CLEANUP OK", "EXIT", ""])


def write_manifest(days: list[Day], path: Path):
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["day", "table", "id"])
        for d in days:
            for s in d.sellers:
                w.writerow([d.day, "sellers", s["seller_id"]])
            for p in d.products:
                w.writerow([d.day, "products", p["product_id"]])
            for c in d.customers:
                w.writerow([d.day, "customers", c["customer_id"]])
            for o in d.orders:
                w.writerow([d.day, "orders", o["order_id"]])
            for r in d.reviews:
                w.writerow([d.day, "order_reviews", f"{r['review_id']}|{r['order_id']}"])


def summary(days: list[Day]) -> str:
    rows = ["ngày        sellers products customers người_mua max_đơn/người orders items payments reviews  trạng thái"]
    tot = Counter()
    for d in days:
        st = Counter(o["status"] for o in d.orders)
        per_person = Counter(c["customer_unique_id"] for c in d.customers)
        rows.append(f"{d.day}  {len(d.sellers):7} {len(d.products):8} {len(d.customers):9} {len(per_person):9}"
                    f" {max(per_person.values()):13} {len(d.orders):6} {len(d.items):5} {len(d.payments):8}"
                    f" {len(d.reviews):7}  " + ", ".join(f"{k}={v}" for k, v in sorted(st.items())))
        for k in ("sellers", "products", "customers", "orders", "items", "payments", "reviews"):
            tot[k] += len(getattr(d, k))
    rows.append("TỔNG        " + "  ".join(f"{k}={v}" for k, v in tot.items()))
    return "\n".join(rows)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--reference", type=Path, default=WORK_DEFAULT / "reference.csv")
    ap.add_argument("--out-dir", type=Path, default=WORK_DEFAULT)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2026, 11, 25))
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--seed", type=int, default=20261125)
    ap.add_argument("--orders-per-day", type=int, default=None, help="số đơn mỗi ngày (mặc định ngẫu nhiên 8–12)")
    ap.add_argument("--append", action="store_true", help="bổ sung vào ngày đã có đơn: bỏ chốt chặn nạp chồng, kiểm tra theo đúng các đơn mới")
    a = ap.parse_args(argv)

    ref = read_reference(a.reference)
    if not a.append and int(ref["guard"][0]["synthetic_orders_already_loaded"]) > 0:
        print("CẢNH BÁO: Oracle đã có đơn từ 2026-11-25 (lúc xuất tham chiếu). File SQL sẽ tự dừng khi nạp.", file=sys.stderr)
    days = Generator(ref, a.seed, a.start, a.days, a.orders_per_day).run()
    errors = self_check(days)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    a.out_dir.mkdir(parents=True, exist_ok=True)
    tag = f"{a.start:%Y%m%d}_{a.days}d_seed{a.seed}" + ("_append" if a.append else "")
    (a.out_dir / f"olist_synthetic_{tag}.sql").write_text(render_sql(days, a.start, a.days, a.seed, a.append), encoding="utf-8")
    (a.out_dir / f"cleanup_{tag}.sql").write_text(render_cleanup(days, a.start, a.days), encoding="utf-8")
    write_manifest(days, a.out_dir / f"manifest_{tag}.csv")
    print(summary(days))
    print(f"\nĐã ghi: {a.out_dir / f'olist_synthetic_{tag}.sql'}, cleanup_{tag}.sql, manifest_{tag}.csv")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
