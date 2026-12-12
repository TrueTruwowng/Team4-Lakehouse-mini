# B1_50_daily_sau_abandon

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B1_50_daily_sau_abandon__20261210T063122`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 13:31:28
- **Hoàn thành (giờ VN): 2026-12-10 13:50:47**
- Thời lượng: 19m19s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 13:31:28 | 2026-12-10 13:31:29 | 0m00s |
| `bronze_ingest` | success | 2026-12-10 13:31:29 | 2026-12-10 13:37:35 | 6m05s |
| `bronze_audit` | success | 2026-12-10 13:37:36 | 2026-12-10 13:37:49 | 0m13s |
| `silver_begin` | success | 2026-12-10 13:37:50 | 2026-12-10 13:38:14 | 0m23s |
| `customers_silver_write` | success | 2026-12-10 13:38:14 | 2026-12-10 13:38:48 | 0m33s |
| `orders_silver_write` | success | 2026-12-10 13:38:49 | 2026-12-10 13:39:29 | 0m39s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 13:39:29 | 2026-12-10 13:39:31 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 13:39:31 | 2026-12-10 13:39:34 | 0m03s |
| `products_silver_write` | success | 2026-12-10 13:39:35 | 2026-12-10 13:39:37 | 0m02s |
| `order_payments_silver_write` | success | 2026-12-10 13:39:38 | 2026-12-10 13:39:39 | 0m01s |
| `order_reviews_silver_write` | success | 2026-12-10 13:39:40 | 2026-12-10 13:39:41 | 0m01s |
| `order_items_silver_write` | success | 2026-12-10 13:39:42 | 2026-12-10 13:39:44 | 0m01s |
| `silver_write_done` | success | 2026-12-10 13:39:44 | 2026-12-10 13:39:45 | 0m00s |
| `customers_silver_audit` | success | 2026-12-10 13:39:45 | 2026-12-10 13:40:36 | 0m50s |
| `sellers_silver_audit` | success | 2026-12-10 13:40:36 | 2026-12-10 13:40:38 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 13:40:39 | 2026-12-10 13:40:41 | 0m01s |
| `orders_silver_audit` | success | 2026-12-10 13:40:41 | 2026-12-10 13:41:34 | 0m53s |
| `order_items_silver_audit` | success | 2026-12-10 13:41:36 | 2026-12-10 13:41:39 | 0m03s |
| `order_payments_silver_audit` | success | 2026-12-10 13:41:39 | 2026-12-10 13:41:41 | 0m01s |
| `order_reviews_silver_audit` | success | 2026-12-10 13:41:42 | 2026-12-10 13:41:43 | 0m01s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 13:41:44 | 2026-12-10 13:41:47 | 0m02s |
| `silver_audit_gate` | success | 2026-12-10 13:41:47 | 2026-12-10 13:41:48 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 13:41:48 | 2026-12-10 13:41:50 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 13:41:51 | 2026-12-10 13:41:55 | 0m03s |
| `sellers_silver_publish` | success | 2026-12-10 13:41:55 | 2026-12-10 13:41:58 | 0m02s |
| `products_silver_publish` | success | 2026-12-10 13:41:58 | 2026-12-10 13:42:01 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 13:42:02 | 2026-12-10 13:42:04 | 0m02s |
| `order_items_silver_publish` | success | 2026-12-10 13:42:05 | 2026-12-10 13:42:07 | 0m01s |
| `order_payments_silver_publish` | success | 2026-12-10 13:42:08 | 2026-12-10 13:42:09 | 0m01s |
| `order_reviews_silver_publish` | success | 2026-12-10 13:42:10 | 2026-12-10 13:42:13 | 0m02s |
| `silver_commit` | success | 2026-12-10 13:42:14 | 2026-12-10 13:42:34 | 0m19s |
| `gold_begin` | success | 2026-12-10 13:42:34 | 2026-12-10 13:43:03 | 0m28s |
| `gold_dims_write` | success | 2026-12-10 13:43:04 | 2026-12-10 13:43:39 | 0m35s |
| `gold_facts_write` | success | 2026-12-10 13:43:40 | 2026-12-10 13:44:49 | 1m09s |
| `gold_marts_write` | success | 2026-12-10 13:44:50 | 2026-12-10 13:46:25 | 1m35s |
| `gold_write_done` | success | 2026-12-10 13:46:26 | 2026-12-10 13:46:27 | 0m01s |
| `gold_marts_audit` | success | 2026-12-10 13:46:28 | 2026-12-10 13:47:57 | 1m29s |
| `gold_dims_audit` | success | 2026-12-10 13:47:58 | 2026-12-10 13:48:25 | 0m26s |
| `gold_facts_audit` | success | 2026-12-10 13:48:25 | 2026-12-10 13:49:49 | 1m24s |
| `gold_audit_gate` | success | 2026-12-10 13:49:53 | 2026-12-10 13:49:54 | 0m01s |
| `gold_dims_publish` | success | 2026-12-10 13:49:55 | 2026-12-10 13:50:03 | 0m07s |
| `gold_facts_publish` | success | 2026-12-10 13:50:03 | 2026-12-10 13:50:09 | 0m05s |
| `gold_marts_publish` | success | 2026-12-10 13:50:09 | 2026-12-10 13:50:15 | 0m05s |
| `gold_commit` | success | 2026-12-10 13:50:16 | 2026-12-10 13:50:47 | 0m30s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): fbb421e7-c424-5829-acde-5b680ff1f8ce
```

### `bronze_ingest`
```text
table_checked table=customers source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T06:36:57.210359+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "fbb421e7-c424-5829-acde-5b680ff1f8ce", "run_id": "0e2a43dd-42b8-465d-8d52-5ca9cbef19a4", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23440429, "source_scn": 23442037, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 2, "state_rows": 1602387, "seconds": 292.716}
Bronze [OK] batch_id=fbb421e7-c424-5829-acde-5b680ff1f8ce mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=fbb421e7-c424-5829-acde-5b680ff1f8ce mode=INCREMENTAL delta_rows=2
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
Silver begin [OK] run_id=fbb421e7-c424-5829-acde-5b680ff1f8ce mode=INCREMENTAL
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=308278
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=308278
Các bảng Silver không có dòng đổi (6 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=fbb421e7-c424-5829-acde-5b680ff1f8ce
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 13:31:59 (Asia/Ho_Chi_Minh) (SCN 23442037), trễ 10 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.277    308.278          +1         1         0        1          1        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               308.277    308.278          +1         1         0        1          1        0
order_items                          406.537    406.537           0         0         0        0          0        0
order_payments                       329.361    329.361           0         0         0        0          0        0
order_reviews                        213.452    213.452           0         0         0        0          0        0
TỔNG                               1.602.385  1.602.387          +2         2         0        2          2        0
```

### `gold_begin`
```text
Gold begin [OK] run_id=fbb421e7-c424-5829-acde-5b680ff1f8ce
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308278, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406537, 'fct_order_payments': 329361, 'fct_order_reviews': 213452, 'fct_orders': 308278}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=fbb421e7-c424-5829-acde-5b680ff1f8ce
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 13:31:59 (Asia/Ho_Chi_Minh) (SCN 23442037), trễ 18 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
dim_customer                   308.277    308.278          +1
fct_orders                     308.277    308.278          +1
TỔNG                         1.807.570  1.807.572          +2
```
