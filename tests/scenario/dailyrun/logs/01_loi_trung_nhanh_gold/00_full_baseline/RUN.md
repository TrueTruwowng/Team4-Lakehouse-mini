# 00_full_baseline

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__00_full_baseline__20261210T033913`
- Trạng thái: **failed**
- Bắt đầu (giờ VN): 2026-12-10 10:39:23
- **Hoàn thành (giờ VN): 2026-12-10 11:10:56**
- Thời lượng: 31m32s
- Tham số: `{"mode":"full","confirm":"FULL_RESYNC"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 10:39:24 | 2026-12-10 10:39:26 | 0m01s |
| `bronze_ingest` | success | 2026-12-10 10:39:26 | 2026-12-10 10:45:08 | 5m41s |
| `bronze_audit` | success | 2026-12-10 10:45:09 | 2026-12-10 10:45:24 | 0m15s |
| `silver_begin` | success | 2026-12-10 10:45:25 | 2026-12-10 10:45:46 | 0m21s |
| `customers_silver_write` | success | 2026-12-10 10:45:47 | 2026-12-10 10:46:24 | 0m36s |
| `orders_silver_write` | success | 2026-12-10 10:46:24 | 2026-12-10 10:47:01 | 0m36s |
| `sellers_silver_write` | success | 2026-12-10 10:47:25 | 2026-12-10 10:47:49 | 0m24s |
| `order_reviews_silver_write` | success | 2026-12-10 10:47:50 | 2026-12-10 10:48:21 | 0m30s |
| `order_payments_silver_write` | success | 2026-12-10 10:48:21 | 2026-12-10 10:48:56 | 0m34s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 10:50:51 | 2026-12-10 10:51:24 | 0m32s |
| `products_silver_write` | success | 2026-12-10 10:51:24 | 2026-12-10 10:51:54 | 0m30s |
| `order_items_silver_write` | success | 2026-12-10 10:51:56 | 2026-12-10 10:52:28 | 0m32s |
| `silver_write_done` | success | 2026-12-10 10:52:29 | 2026-12-10 10:52:29 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 10:52:29 | 2026-12-10 10:52:59 | 0m29s |
| `customers_silver_audit` | success | 2026-12-10 10:52:59 | 2026-12-10 10:53:37 | 0m37s |
| `sellers_silver_audit` | success | 2026-12-10 10:53:38 | 2026-12-10 10:54:07 | 0m29s |
| `products_silver_audit` | success | 2026-12-10 10:54:08 | 2026-12-10 10:54:39 | 0m31s |
| `orders_silver_audit` | success | 2026-12-10 10:54:39 | 2026-12-10 10:55:19 | 0m39s |
| `order_items_silver_audit` | success | 2026-12-10 10:55:19 | 2026-12-10 10:56:00 | 0m40s |
| `order_payments_silver_audit` | success | 2026-12-10 10:56:00 | 2026-12-10 10:56:37 | 0m36s |
| `order_reviews_silver_audit` | success | 2026-12-10 10:56:37 | 2026-12-10 10:57:12 | 0m35s |
| `silver_audit_gate` | success | 2026-12-10 10:57:14 | 2026-12-10 10:57:14 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 10:57:15 | 2026-12-10 10:57:20 | 0m05s |
| `customers_silver_publish` | success | 2026-12-10 10:57:21 | 2026-12-10 10:57:24 | 0m02s |
| `sellers_silver_publish` | success | 2026-12-10 10:57:24 | 2026-12-10 10:57:30 | 0m05s |
| `products_silver_publish` | success | 2026-12-10 10:57:31 | 2026-12-10 10:57:34 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 10:57:34 | 2026-12-10 10:57:38 | 0m03s |
| `order_items_silver_publish` | success | 2026-12-10 10:57:38 | 2026-12-10 10:57:42 | 0m03s |
| `order_payments_silver_publish` | success | 2026-12-10 10:57:42 | 2026-12-10 10:57:45 | 0m03s |
| `order_reviews_silver_publish` | success | 2026-12-10 10:57:46 | 2026-12-10 10:57:49 | 0m03s |
| `silver_commit` | success | 2026-12-10 10:57:50 | 2026-12-10 10:58:10 | 0m19s |
| `gold_begin` | success | 2026-12-10 10:58:10 | 2026-12-10 10:58:49 | 0m39s |
| `gold_dims_write` | failed | 2026-12-10 11:10:00 | 2026-12-10 11:10:27 | 0m27s |
| `gold_facts_write` | upstream_failed | 2026-12-10 11:10:49 | 2026-12-10 11:10:49 | 0m00s |
| `gold_marts_write` | upstream_failed | 2026-12-10 11:10:49 | 2026-12-10 11:10:49 | 0m00s |
| `gold_write_done` | upstream_failed | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_dims_audit` | upstream_failed | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_facts_audit` | upstream_failed | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_marts_audit` | upstream_failed | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_audit_gate` | upstream_failed | 2026-12-10 11:10:51 | 2026-12-10 11:10:51 | 0m00s |
| `gold_dims_publish` | upstream_failed | 2026-12-10 11:10:52 | 2026-12-10 11:10:52 | 0m00s |
| `gold_facts_publish` | upstream_failed | 2026-12-10 11:10:53 | 2026-12-10 11:10:53 | 0m00s |
| `gold_marts_publish` | upstream_failed | 2026-12-10 11:10:54 | 2026-12-10 11:10:54 | 0m00s |
| `gold_commit` | upstream_failed | 2026-12-10 11:10:55 | 2026-12-10 11:10:55 | 0m00s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
table_checked table=product_category_name_translation source_count=71 captured_count=71 upsert_count=None deleted_keys_ignored=0
table_checked table=customers source_count=108277 captured_count=108277 upsert_count=None deleted_keys_ignored=0
table_checked table=sellers source_count=3101 captured_count=3101 upsert_count=None deleted_keys_ignored=0
table_checked table=products source_count=32959 captured_count=32959 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=108277 captured_count=108277 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=126391 captured_count=126391 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=113346 captured_count=113346 upsert_count=None deleted_keys_ignored=0
table_checked table=order_reviews source_count=103273 captured_count=103273 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T03:43:59.146093+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "run_id": "e277d1e1-37a8-41a2-af83-4ee7466d82f1", "source_scn": 22321482, "source_profile": "olist", "schema_hash": "912592693037826b1e81834ee2560c298ee3343e2d5961c83fe57a70bb8c24b4", "tables": 8, "rows": 595695, "seconds": 235.668, "warnings": {"product_category_name_translation": {"foreign_key_violations": {}, "warnings": {"fk_orphans": 0}}, "customers": {"foreign_key_violations": {}, "warnings": {"fk_orphans": 0}}, "sellers": {"foreign_key_violations": {}, "warnings": {"fk_orphans": 0}}, "products": {"foreign_key_violations": {}, "warnings": {"fk_orphans": 0, "missing_category_translation": 13}}, "orders": {"foreign_key_violations": {"c
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=c80191e3-3a8e-5761-af2d-53cb7182da34 mode=FULL delta_rows=595695
Freshness bronze: dữ liệu phản ánh Oracle tới 2026-12-10T03:40:11+00:00 (SCN 22321482), trễ 5 phút so với hiện tại.
```

### `silver_begin`
```text
Silver begin [OK]: batch=c80191e3-3a8e-5761-af2d-53cb7182da34 scn_floor=0 source_scn=22321482, số dòng thay đổi theo bảng (delta)={'customers': 108277, 'order_items': 126391, 'order_payments': 113346, 'order_reviews': 103273, 'orders': 108277, 'product_category_name_translation': 71, 'products': 329
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=108277, chấp nhận=108277, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=108277
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=126391, chấp nhận=126391, cách ly=0 (mới=0), ngưỡng dừng=3791, số dòng ứng viên=126391
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=113346, chấp nhận=113346, cách ly=0 (mới=0), ngưỡng dừng=3400, số dòng ứng viên=113346
[order_reviews_silver_audit] Audit silver order_reviews [OK]: đầu vào=103273, chấp nhận=103273, cách ly=0 (mới=0), ngưỡng dừng=3098, số dòng ứng viên=103273
[orders_silver_audit] Audit silver orders [OK]: đầu vào=108277, chấp nhận=108277, cách ly=0 (mới=0), ngưỡng dừng=3248, số dòng ứng viên=108277
[product_category_name_translation_silver_audit] Audit silver product_category_name_translation [OK]: đầu vào=71, chấp nhận=71, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=71
[products_silver_audit] Audit silver products [OK]: đầu vào=32959, chấp nhận=32959, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=32959
[sellers_silver_audit] Audit silver sellers [OK]: đầu vào=3101, chấp nhận=3101, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=3101
```

### `silver_commit`
```text
Silver commit [OK] run_id=c80191e3-3a8e-5761-af2d-53cb7182da34
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10T03:40:11+00:00 (SCN 22321482), trễ 18 phút so với hiện tại.
Bảng                               Trước      Sau  Chênh lệch  Đầu vào  Chấp nhận  Cách ly
---------------------------------  -----  -------  ----------  -------  ---------  -------
product_category_name_translation      -       71           -       71         71        0
customers                              -  108.277           -  108.277    108.277        0
sellers                                -    3.101           -    3.101      3.101        0
products                               -   32.959           -   32.959     32.959        0
orders                                 -  108.277           -  108.277    108.277        0
order_items                            -  126.391           -  126.391    126.391        0
order_payments                         -  113.346           -  113.346    113.346        0
order_reviews                          -  103.273           -  103.273    103.273        0
TỔNG                                      595.695              595.695    595.695        0
```

### `gold_begin`
```text
Gold begin [OK]: silver_run_id=c80191e3-3a8e-5761-af2d-53cb7182da34 source_scn=22321482
```

### `gold_dims_write`
```text
-> AirflowException: [ERROR_CODE=GOLD_INFRA] [CATEGORY=infrastructure] Invalid WAP branch
Run failure log: ghi FAILED (gold/GOLD_INFRA, run_id=c80191e3-3a8e-5761-af2d-53cb7182da34)
```
