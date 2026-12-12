# B5_40_daily_auto_replay

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B5_40_daily_auto_replay__20261211T010939`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-11 08:09:43
- **Hoàn thành (giờ VN): 2026-12-11 08:36:34**
- Thời lượng: 26m50s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-11 08:09:43 | 2026-12-11 08:09:52 | 0m09s |
| `bronze_ingest` | success | 2026-12-11 08:09:53 | 2026-12-11 08:16:45 | 6m51s |
| `bronze_audit` | success | 2026-12-11 08:16:47 | 2026-12-11 08:17:02 | 0m15s |
| `silver_begin` | success | 2026-12-11 08:17:03 | 2026-12-11 08:17:51 | 0m47s |
| `customers_silver_write` | success | 2026-12-11 08:17:52 | 2026-12-11 08:17:54 | 0m01s |
| `orders_silver_write` | success | 2026-12-11 08:17:54 | 2026-12-11 08:19:04 | 1m09s |
| `product_category_name_translation_silver_write` | success | 2026-12-11 08:19:05 | 2026-12-11 08:19:07 | 0m01s |
| `products_silver_write` | success | 2026-12-11 08:19:08 | 2026-12-11 08:19:12 | 0m04s |
| `sellers_silver_write` | success | 2026-12-11 08:19:13 | 2026-12-11 08:19:17 | 0m04s |
| `order_items_silver_write` | success | 2026-12-11 08:19:18 | 2026-12-11 08:20:35 | 1m17s |
| `order_payments_silver_write` | success | 2026-12-11 08:20:36 | 2026-12-11 08:20:38 | 0m01s |
| `order_reviews_silver_write` | success | 2026-12-11 08:20:39 | 2026-12-11 08:20:41 | 0m01s |
| `silver_write_done` | success | 2026-12-11 08:20:41 | 2026-12-11 08:20:42 | 0m00s |
| `customers_silver_audit` | success | 2026-12-11 08:20:43 | 2026-12-11 08:20:44 | 0m01s |
| `product_category_name_translation_silver_audit` | success | 2026-12-11 08:20:45 | 2026-12-11 08:20:47 | 0m01s |
| `sellers_silver_audit` | success | 2026-12-11 08:20:48 | 2026-12-11 08:20:50 | 0m01s |
| `products_silver_audit` | success | 2026-12-11 08:20:50 | 2026-12-11 08:20:52 | 0m01s |
| `orders_silver_audit` | success | 2026-12-11 08:20:53 | 2026-12-11 08:23:04 | 2m11s |
| `order_items_silver_audit` | success | 2026-12-11 08:23:05 | 2026-12-11 08:25:53 | 2m48s |
| `order_payments_silver_audit` | success | 2026-12-11 08:25:54 | 2026-12-11 08:25:58 | 0m03s |
| `order_reviews_silver_audit` | success | 2026-12-11 08:25:58 | 2026-12-11 08:26:01 | 0m02s |
| `silver_audit_gate` | success | 2026-12-11 08:26:01 | 2026-12-11 08:26:01 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-11 08:26:02 | 2026-12-11 08:26:04 | 0m02s |
| `customers_silver_publish` | success | 2026-12-11 08:26:05 | 2026-12-11 08:26:07 | 0m02s |
| `sellers_silver_publish` | success | 2026-12-11 08:26:08 | 2026-12-11 08:26:11 | 0m02s |
| `products_silver_publish` | success | 2026-12-11 08:26:12 | 2026-12-11 08:26:16 | 0m03s |
| `orders_silver_publish` | success | 2026-12-11 08:26:17 | 2026-12-11 08:26:42 | 0m24s |
| `order_items_silver_publish` | success | 2026-12-11 08:26:43 | 2026-12-11 08:26:57 | 0m13s |
| `order_payments_silver_publish` | success | 2026-12-11 08:26:57 | 2026-12-11 08:26:59 | 0m02s |
| `order_reviews_silver_publish` | success | 2026-12-11 08:27:00 | 2026-12-11 08:27:02 | 0m02s |
| `silver_commit` | success | 2026-12-11 08:27:02 | 2026-12-11 08:27:22 | 0m19s |
| `gold_begin` | success | 2026-12-11 08:27:22 | 2026-12-11 08:27:48 | 0m26s |
| `gold_dims_write` | success | 2026-12-11 08:27:49 | 2026-12-11 08:28:27 | 0m38s |
| `gold_facts_write` | success | 2026-12-11 08:28:29 | 2026-12-11 08:30:53 | 2m24s |
| `gold_marts_write` | success | 2026-12-11 08:30:55 | 2026-12-11 08:32:48 | 1m53s |
| `gold_write_done` | success | 2026-12-11 08:32:48 | 2026-12-11 08:32:49 | 0m00s |
| `gold_dims_audit` | success | 2026-12-11 08:32:49 | 2026-12-11 08:33:18 | 0m28s |
| `gold_facts_audit` | success | 2026-12-11 08:33:19 | 2026-12-11 08:34:22 | 1m03s |
| `gold_marts_audit` | success | 2026-12-11 08:34:23 | 2026-12-11 08:35:47 | 1m24s |
| `gold_audit_gate` | success | 2026-12-11 08:35:48 | 2026-12-11 08:35:48 | 0m00s |
| `gold_dims_publish` | success | 2026-12-11 08:35:48 | 2026-12-11 08:35:53 | 0m04s |
| `gold_facts_publish` | success | 2026-12-11 08:35:54 | 2026-12-11 08:36:00 | 0m06s |
| `gold_marts_publish` | success | 2026-12-11 08:36:00 | 2026-12-11 08:36:06 | 0m05s |
| `gold_commit` | success | 2026-12-11 08:36:07 | 2026-12-11 08:36:32 | 0m25s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): 1c6e1b4c-fbeb-50cf-9f5a-7524369fe115
```

### `bronze_ingest`
```text
table_checked table=orders source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-11T01:16:13.615014+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "1c6e1b4c-fbeb-50cf-9f5a-7524369fe115", "run_id": "ef0f6097-217b-4597-ac53-353144273040", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 24476980, "source_scn": 25514820, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 1, "state_rows": 1605104, "seconds": 351.842}
Bronze [OK] batch_id=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115 mode=INCREMENTAL delta_rows=1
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
Silver begin [OK] run_id=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115 mode=INCREMENTAL
```

### `silver_audit`
```text
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=2, chấp nhận=1, cách ly=1 (mới=0), ngưỡng dừng=100, số dòng ứng viên=406540
[order_items_silver_audit] Cách ly theo mã lỗi [order_items]: ORPHAN_FK=1
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=100, số dòng ứng viên=309782
Các bảng Silver không có dòng đổi (6 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-11 08:10:25 (Asia/Ho_Chi_Minh) (SCN 25514820), trễ 17 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.279    308.279           0         0         0        0          0        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               309.781    309.782          +1         1         0        1          1        0
order_items                          406.539    406.540          +1         1         0        2          1        1
order_payments                       329.363    329.363           0         0         0        0          0        0
order_reviews                        213.453    213.453           0         0         0        0          0        0
TỔNG                               1.603.896  1.603.898          +2         2         0        3          2        1
```

### `gold_begin`
```text
Gold begin [OK] run_id=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308279, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] 55 of 55 WARN 13562 warn_orders_payment_item_mismatch .......................... [WARN 13562 in 1.89s]
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406540, 'fct_order_payments': 329363, 'fct_order_reviews': 213453, 'fct_orders': 309782}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195281, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=1c6e1b4c-fbeb-50cf-9f5a-7524369fe115
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-11 08:10:25 (Asia/Ho_Chi_Minh) (SCN 25514820), trễ 26 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
fct_order_items                406.539    406.540          +1
fct_orders                     309.781    309.782          +1
mart_customer_value            195.280    195.281          +1
TỔNG                         1.809.081  1.809.084          +3
```
