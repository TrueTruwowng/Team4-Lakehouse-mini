# B5_20_daily_replay_seed

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B5_20_daily_replay_seed__20261210T162435`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 23:24:40
- **Hoàn thành (giờ VN): 2026-12-10 23:42:32**
- Thời lượng: 17m52s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 23:24:41 | 2026-12-10 23:25:05 | 0m23s |
| `bronze_ingest` | success | 2026-12-10 23:25:06 | 2026-12-10 23:30:34 | 5m28s |
| `bronze_audit` | success | 2026-12-10 23:30:35 | 2026-12-10 23:30:47 | 0m12s |
| `silver_begin` | success | 2026-12-10 23:30:47 | 2026-12-10 23:31:14 | 0m27s |
| `customers_silver_write` | success | 2026-12-10 23:31:15 | 2026-12-10 23:31:17 | 0m01s |
| `orders_silver_write` | success | 2026-12-10 23:31:18 | 2026-12-10 23:31:56 | 0m37s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 23:31:56 | 2026-12-10 23:31:58 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 23:31:59 | 2026-12-10 23:32:02 | 0m02s |
| `products_silver_write` | success | 2026-12-10 23:32:02 | 2026-12-10 23:32:03 | 0m01s |
| `order_reviews_silver_write` | success | 2026-12-10 23:32:04 | 2026-12-10 23:32:06 | 0m01s |
| `order_payments_silver_write` | success | 2026-12-10 23:32:06 | 2026-12-10 23:32:09 | 0m02s |
| `order_items_silver_write` | success | 2026-12-10 23:32:10 | 2026-12-10 23:32:46 | 0m35s |
| `silver_write_done` | success | 2026-12-10 23:32:47 | 2026-12-10 23:32:47 | 0m00s |
| `customers_silver_audit` | success | 2026-12-10 23:32:48 | 2026-12-10 23:32:49 | 0m01s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 23:32:50 | 2026-12-10 23:32:52 | 0m01s |
| `sellers_silver_audit` | success | 2026-12-10 23:32:52 | 2026-12-10 23:32:53 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 23:32:54 | 2026-12-10 23:32:56 | 0m01s |
| `orders_silver_audit` | success | 2026-12-10 23:32:57 | 2026-12-10 23:33:56 | 0m58s |
| `order_items_silver_audit` | success | 2026-12-10 23:33:56 | 2026-12-10 23:34:50 | 0m54s |
| `order_payments_silver_audit` | success | 2026-12-10 23:34:51 | 2026-12-10 23:34:56 | 0m05s |
| `order_reviews_silver_audit` | success | 2026-12-10 23:34:57 | 2026-12-10 23:35:02 | 0m04s |
| `silver_audit_gate` | success | 2026-12-10 23:35:02 | 2026-12-10 23:35:03 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 23:35:03 | 2026-12-10 23:35:05 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 23:35:06 | 2026-12-10 23:35:09 | 0m02s |
| `sellers_silver_publish` | success | 2026-12-10 23:35:09 | 2026-12-10 23:35:11 | 0m01s |
| `products_silver_publish` | success | 2026-12-10 23:35:11 | 2026-12-10 23:35:13 | 0m01s |
| `orders_silver_publish` | success | 2026-12-10 23:35:14 | 2026-12-10 23:35:22 | 0m08s |
| `order_items_silver_publish` | success | 2026-12-10 23:35:23 | 2026-12-10 23:35:29 | 0m06s |
| `order_payments_silver_publish` | success | 2026-12-10 23:35:30 | 2026-12-10 23:35:33 | 0m02s |
| `order_reviews_silver_publish` | success | 2026-12-10 23:35:34 | 2026-12-10 23:35:38 | 0m04s |
| `silver_commit` | success | 2026-12-10 23:35:38 | 2026-12-10 23:35:48 | 0m10s |
| `gold_begin` | success | 2026-12-10 23:35:48 | 2026-12-10 23:36:16 | 0m27s |
| `gold_dims_write` | success | 2026-12-10 23:36:17 | 2026-12-10 23:36:44 | 0m27s |
| `gold_facts_write` | success | 2026-12-10 23:36:45 | 2026-12-10 23:37:37 | 0m52s |
| `gold_marts_write` | success | 2026-12-10 23:37:38 | 2026-12-10 23:38:48 | 1m10s |
| `gold_write_done` | success | 2026-12-10 23:38:49 | 2026-12-10 23:38:50 | 0m00s |
| `gold_dims_audit` | success | 2026-12-10 23:38:50 | 2026-12-10 23:39:16 | 0m25s |
| `gold_facts_audit` | success | 2026-12-10 23:39:17 | 2026-12-10 23:40:26 | 1m09s |
| `gold_marts_audit` | success | 2026-12-10 23:40:27 | 2026-12-10 23:41:46 | 1m19s |
| `gold_audit_gate` | success | 2026-12-10 23:41:47 | 2026-12-10 23:41:47 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 23:41:48 | 2026-12-10 23:41:54 | 0m05s |
| `gold_facts_publish` | success | 2026-12-10 23:41:54 | 2026-12-10 23:41:58 | 0m04s |
| `gold_marts_publish` | success | 2026-12-10 23:41:58 | 2026-12-10 23:42:03 | 0m04s |
| `gold_commit` | success | 2026-12-10 23:42:03 | 2026-12-10 23:42:32 | 0m28s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): 07b19ea6-4216-5439-970c-174247f15028
```

### `bronze_ingest`
```text
table_checked table=orders source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T16:30:04.193091+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "07b19ea6-4216-5439-970c-174247f15028", "run_id": "408a2f0f-0370-4cc5-b278-3ad6f166d770", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 24467996, "source_scn": 24476980, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 4, "state_rows": 1605104, "seconds": 256.727}
Bronze [OK] batch_id=07b19ea6-4216-5439-970c-174247f15028 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=07b19ea6-4216-5439-970c-174247f15028 mode=INCREMENTAL delta_rows=4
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
Silver begin [OK] run_id=07b19ea6-4216-5439-970c-174247f15028 mode=INCREMENTAL
```

### `silver_audit`
```text
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=2, chấp nhận=0, cách ly=2 (mới=2), ngưỡng dừng=100, số dòng ứng viên=406539
[order_items_silver_audit] Cách ly theo mã lỗi [order_items]: ORPHAN_FK=2
[orders_silver_audit] Audit silver orders [OK]: đầu vào=2, chấp nhận=0, cách ly=2 (mới=2), ngưỡng dừng=100, số dòng ứng viên=309781
[orders_silver_audit] Cách ly theo mã lỗi [orders]: INVALID_DATE=1, REQUIRED_NULL=1
Các bảng Silver không có dòng đổi (6 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=07b19ea6-4216-5439-970c-174247f15028
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 23:25:48 (Asia/Ho_Chi_Minh) (SCN 24476980), trễ 10 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.279    308.279           0         0         0        0          0        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               309.781    309.781           0         0         0        2          0        2
order_items                          406.539    406.539           0         0         0        2          0        2
order_payments                       329.363    329.363           0         0         0        0          0        0
order_reviews                        213.453    213.453           0         0         0        0          0        0
TỔNG                               1.603.896  1.603.896           0         0         0        4          0        4
```

### `gold_begin`
```text
Gold begin [OK] run_id=07b19ea6-4216-5439-970c-174247f15028
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308279, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] 55 of 55 WARN 13562 warn_orders_payment_item_mismatch .......................... [WARN 13562 in 1.99s]
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406539, 'fct_order_payments': 329363, 'fct_order_reviews': 213453, 'fct_orders': 309781}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=07b19ea6-4216-5439-970c-174247f15028
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 23:25:48 (Asia/Ho_Chi_Minh) (SCN 24476980), trễ 16 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
TỔNG                         1.809.081  1.809.081           0
```
