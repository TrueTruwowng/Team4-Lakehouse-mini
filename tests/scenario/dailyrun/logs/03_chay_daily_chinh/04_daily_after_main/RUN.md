# 04_daily_after_main

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__04_daily_after_main__20261210T045643`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 11:56:49
- **Hoàn thành (giờ VN): 2026-12-10 12:18:26**
- Thời lượng: 21m37s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 11:56:54 | 2026-12-10 11:56:56 | 0m02s |
| `bronze_ingest` | success | 2026-12-10 11:56:57 | 2026-12-10 12:04:23 | 7m25s |
| `bronze_audit` | success | 2026-12-10 12:04:24 | 2026-12-10 12:04:37 | 0m13s |
| `silver_begin` | success | 2026-12-10 12:04:39 | 2026-12-10 12:05:02 | 0m22s |
| `customers_silver_write` | success | 2026-12-10 12:05:03 | 2026-12-10 12:05:34 | 0m31s |
| `orders_silver_write` | success | 2026-12-10 12:05:35 | 2026-12-10 12:06:17 | 0m41s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 12:06:17 | 2026-12-10 12:06:19 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 12:06:21 | 2026-12-10 12:06:23 | 0m01s |
| `products_silver_write` | success | 2026-12-10 12:06:23 | 2026-12-10 12:06:25 | 0m01s |
| `order_payments_silver_write` | success | 2026-12-10 12:06:26 | 2026-12-10 12:06:56 | 0m30s |
| `order_reviews_silver_write` | success | 2026-12-10 12:06:57 | 2026-12-10 12:07:23 | 0m26s |
| `order_items_silver_write` | success | 2026-12-10 12:07:24 | 2026-12-10 12:07:57 | 0m33s |
| `silver_write_done` | success | 2026-12-10 12:07:58 | 2026-12-10 12:07:58 | 0m00s |
| `customers_silver_audit` | success | 2026-12-10 12:07:59 | 2026-12-10 12:08:42 | 0m43s |
| `sellers_silver_audit` | success | 2026-12-10 12:08:43 | 2026-12-10 12:08:45 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 12:08:46 | 2026-12-10 12:08:47 | 0m01s |
| `orders_silver_audit` | success | 2026-12-10 12:08:47 | 2026-12-10 12:09:32 | 0m44s |
| `order_items_silver_audit` | success | 2026-12-10 12:09:32 | 2026-12-10 12:10:21 | 0m48s |
| `order_payments_silver_audit` | success | 2026-12-10 12:10:22 | 2026-12-10 12:11:06 | 0m44s |
| `order_reviews_silver_audit` | success | 2026-12-10 12:11:07 | 2026-12-10 12:11:51 | 0m43s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 12:11:51 | 2026-12-10 12:11:53 | 0m01s |
| `silver_audit_gate` | success | 2026-12-10 12:11:54 | 2026-12-10 12:11:54 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 12:11:55 | 2026-12-10 12:11:58 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 12:11:58 | 2026-12-10 12:12:03 | 0m04s |
| `sellers_silver_publish` | success | 2026-12-10 12:12:03 | 2026-12-10 12:12:05 | 0m01s |
| `products_silver_publish` | success | 2026-12-10 12:12:05 | 2026-12-10 12:12:06 | 0m01s |
| `orders_silver_publish` | success | 2026-12-10 12:12:07 | 2026-12-10 12:12:11 | 0m03s |
| `order_items_silver_publish` | success | 2026-12-10 12:12:12 | 2026-12-10 12:12:14 | 0m02s |
| `order_payments_silver_publish` | success | 2026-12-10 12:12:16 | 2026-12-10 12:12:18 | 0m02s |
| `order_reviews_silver_publish` | success | 2026-12-10 12:12:19 | 2026-12-10 12:12:21 | 0m02s |
| `silver_commit` | success | 2026-12-10 12:12:22 | 2026-12-10 12:12:34 | 0m12s |
| `gold_begin` | success | 2026-12-10 12:12:35 | 2026-12-10 12:12:58 | 0m23s |
| `gold_dims_write` | success | 2026-12-10 12:12:59 | 2026-12-10 12:13:22 | 0m23s |
| `gold_facts_write` | success | 2026-12-10 12:13:23 | 2026-12-10 12:14:07 | 0m44s |
| `gold_marts_write` | success | 2026-12-10 12:14:07 | 2026-12-10 12:15:15 | 1m07s |
| `gold_write_done` | success | 2026-12-10 12:15:15 | 2026-12-10 12:15:15 | 0m00s |
| `gold_marts_audit` | success | 2026-12-10 12:15:16 | 2026-12-10 12:16:27 | 1m10s |
| `gold_dims_audit` | success | 2026-12-10 12:16:28 | 2026-12-10 12:16:52 | 0m24s |
| `gold_facts_audit` | success | 2026-12-10 12:16:53 | 2026-12-10 12:17:57 | 1m03s |
| `gold_audit_gate` | success | 2026-12-10 12:17:57 | 2026-12-10 12:17:58 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 12:17:58 | 2026-12-10 12:18:03 | 0m04s |
| `gold_facts_publish` | success | 2026-12-10 12:18:03 | 2026-12-10 12:18:06 | 0m03s |
| `gold_marts_publish` | success | 2026-12-10 12:18:07 | 2026-12-10 12:18:11 | 0m04s |
| `gold_commit` | success | 2026-12-10 12:18:12 | 2026-12-10 12:18:25 | 0m13s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
table_checked table=customers source_count=190000 captured_count=190000 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=200000 captured_count=200000 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=266186 captured_count=266186 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=205196 captured_count=205196 upsert_count=None deleted_keys_ignored=0
table_checked table=order_reviews source_count=110179 captured_count=110179 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T05:03:55.277879+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "6cbbab21-363a-54b2-87b0-4d4be361bd01", "run_id": "1b4f492b-70ef-453e-8b0a-2212b739b62a", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 22330396, "source_scn": 22356966, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 971561, "state_rows": 1602385, "seconds": 343.332}
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=6cbbab21-363a-54b2-87b0-4d4be361bd01 mode=INCREMENTAL delta_rows=971561
Kiểm tra Bronze đạt (10, trên 8 bảng):
PASS batch_succeeded — batch ở trạng thái SUCCEEDED
PASS contract_version — contract = olist-v6-upsert-only
PASS schema_frozen — có schema_snapshot + schema_hash đóng băng
PASS eight_tables — đủ 8 bảng trong batch
PASS delta_completeness — mỗi bảng: số dòng đổi ở nguồn = số dòng nhận (source_count = captured_count)
PASS upsert_count — mỗi bảng: số dòng upsert = số dòng nhận
PASS payload_equal — mỗi bảng: nội dung ghi vào Bronze khớp nguồn
PASS pk_valid — mỗi bảng: khóa chính không NULL, không trùng
PASS metadata_valid — mỗi bảng: cột kỹ thuật (_batch_id, _source_scn, _ingested_at) hợp lệ
PASS snapshot_batch_count — mỗi bảng: số dòng mang _batch_id của batch trong snapshot Iceberg = captured_count
```

### `silver_begin`
```text
Silver begin [OK]: batch=6cbbab21-363a-54b2-87b0-4d4be361bd01 scn_floor=22330396 source_scn=22356966, số dòng thay đổi theo bảng (delta)={'customers': 190000, 'order_items': 266186, 'order_payments': 205196, 'order_reviews': 110179, 'orders': 200000, 'product_category_name_translation': 0, 'products
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=190000, chấp nhận=190000, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=308277
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=266186, chấp nhận=266186, cách ly=0 (mới=0), ngưỡng dừng=7985, số dòng ứng viên=406537
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=205196, chấp nhận=205196, cách ly=0 (mới=0), ngưỡng dừng=6155, số dòng ứng viên=329361
[order_reviews_silver_audit] Audit silver order_reviews [OK]: đầu vào=110179, chấp nhận=110179, cách ly=0 (mới=0), ngưỡng dừng=3305, số dòng ứng viên=213452
[orders_silver_audit] Audit silver orders [OK]: đầu vào=200000, chấp nhận=200000, cách ly=0 (mới=0), ngưỡng dừng=6000, số dòng ứng viên=308277
Các bảng Silver không có dòng đổi (3 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=6cbbab21-363a-54b2-87b0-4d4be361bd01
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 11:57:55 (Asia/Ho_Chi_Minh) (SCN 22356966), trễ 14 phút so với hiện tại.
Bảng                                 Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  -------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation       71         71           0         0         0        0          0        0
customers                          118.277    308.277    +190.000   190.000         0  190.000    190.000        0
sellers                              3.151      3.151           0         0         0        0          0        0
products                            33.259     33.259           0         0         0        0          0        0
orders                             118.277    308.277    +190.000   190.000    10.000  200.000    200.000        0
order_items                        140.351    406.537    +266.186   266.186         0  266.186    266.186        0
order_payments                     124.165    329.361    +205.196   205.196         0  205.196    205.196        0
order_reviews                      103.273    213.452    +110.179   110.179         0  110.179    110.179        0
TỔNG                               640.824  1.602.385    +961.561   961.561    10.000  971.561    971.561        0
```

### `gold_begin`
```text
Gold begin [OK]: silver_run_id=6cbbab21-363a-54b2-87b0-4d4be361bd01 source_scn=22356966
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308277, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406537, 'fct_order_payments': 329361, 'fct_order_reviews': 213452, 'fct_orders': 308277}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=6cbbab21-363a-54b2-87b0-4d4be361bd01
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 11:57:55 (Asia/Ho_Chi_Minh) (SCN 22356966), trễ 20 phút so với hiện tại.
Bảng                           Trước        Sau  Chênh lệch
---------------------------  -------  ---------  ----------
dim_customer                 118.277    308.277    +190.000
fct_order_items              140.351    406.537    +266.186
fct_order_payments           124.165    329.361    +205.196
fct_order_reviews            103.273    213.452    +110.179
fct_orders                   118.277    308.277    +190.000
mart_category_share_monthly    1.399      1.424         +25
mart_customer_value           94.475    195.280    +100.805
mart_delivery_performance        610        613          +3
mart_orders_by_state             610        613          +3
mart_seller_sales              3.000      3.151        +151
TỔNG                         745.022  1.807.570  +1.062.548
```
