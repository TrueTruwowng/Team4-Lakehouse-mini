# B2_30_daily_sau_sua_gia_tri

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B2_30_daily_sau_sua_gia_tri__20261210T073655`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 14:37:01
- **Hoàn thành (giờ VN): 2026-12-10 14:58:32**
- Thời lượng: 21m31s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 14:37:02 | 2026-12-10 14:37:33 | 0m31s |
| `bronze_ingest` | success | 2026-12-10 14:37:34 | 2026-12-10 14:43:46 | 6m11s |
| `bronze_audit` | success | 2026-12-10 14:43:47 | 2026-12-10 14:44:00 | 0m12s |
| `silver_begin` | success | 2026-12-10 14:44:00 | 2026-12-10 14:44:28 | 0m28s |
| `customers_silver_write` | success | 2026-12-10 14:44:30 | 2026-12-10 14:45:04 | 0m34s |
| `orders_silver_write` | success | 2026-12-10 14:45:05 | 2026-12-10 14:45:42 | 0m37s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 14:45:43 | 2026-12-10 14:45:46 | 0m03s |
| `sellers_silver_write` | success | 2026-12-10 14:45:46 | 2026-12-10 14:45:50 | 0m03s |
| `products_silver_write` | success | 2026-12-10 14:45:51 | 2026-12-10 14:45:53 | 0m02s |
| `order_payments_silver_write` | success | 2026-12-10 14:45:53 | 2026-12-10 14:46:26 | 0m32s |
| `order_reviews_silver_write` | success | 2026-12-10 14:46:26 | 2026-12-10 14:46:28 | 0m01s |
| `order_items_silver_write` | success | 2026-12-10 14:46:29 | 2026-12-10 14:46:30 | 0m01s |
| `silver_write_done` | success | 2026-12-10 14:46:31 | 2026-12-10 14:46:32 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 14:46:33 | 2026-12-10 14:46:35 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 14:46:35 | 2026-12-10 14:47:41 | 1m05s |
| `sellers_silver_audit` | success | 2026-12-10 14:47:43 | 2026-12-10 14:47:48 | 0m05s |
| `products_silver_audit` | success | 2026-12-10 14:47:48 | 2026-12-10 14:47:51 | 0m02s |
| `orders_silver_audit` | success | 2026-12-10 14:47:51 | 2026-12-10 14:48:57 | 1m05s |
| `order_items_silver_audit` | success | 2026-12-10 14:48:58 | 2026-12-10 14:49:01 | 0m02s |
| `order_payments_silver_audit` | success | 2026-12-10 14:49:01 | 2026-12-10 14:49:56 | 0m54s |
| `order_reviews_silver_audit` | success | 2026-12-10 14:49:57 | 2026-12-10 14:49:59 | 0m02s |
| `silver_audit_gate` | success | 2026-12-10 14:50:00 | 2026-12-10 14:50:01 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 14:50:02 | 2026-12-10 14:50:05 | 0m03s |
| `customers_silver_publish` | success | 2026-12-10 14:50:06 | 2026-12-10 14:50:15 | 0m09s |
| `sellers_silver_publish` | success | 2026-12-10 14:50:16 | 2026-12-10 14:50:18 | 0m02s |
| `products_silver_publish` | success | 2026-12-10 14:50:18 | 2026-12-10 14:50:20 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 14:50:21 | 2026-12-10 14:50:27 | 0m05s |
| `order_items_silver_publish` | success | 2026-12-10 14:50:27 | 2026-12-10 14:50:46 | 0m18s |
| `order_payments_silver_publish` | success | 2026-12-10 14:50:48 | 2026-12-10 14:50:55 | 0m06s |
| `order_reviews_silver_publish` | success | 2026-12-10 14:50:56 | 2026-12-10 14:50:58 | 0m01s |
| `silver_commit` | success | 2026-12-10 14:50:59 | 2026-12-10 14:51:17 | 0m17s |
| `gold_begin` | success | 2026-12-10 14:51:18 | 2026-12-10 14:51:43 | 0m25s |
| `gold_dims_write` | success | 2026-12-10 14:51:43 | 2026-12-10 14:52:12 | 0m28s |
| `gold_facts_write` | success | 2026-12-10 14:52:12 | 2026-12-10 14:53:16 | 1m04s |
| `gold_marts_write` | success | 2026-12-10 14:53:17 | 2026-12-10 14:54:36 | 1m19s |
| `gold_write_done` | success | 2026-12-10 14:54:37 | 2026-12-10 14:54:37 | 0m00s |
| `gold_dims_audit` | success | 2026-12-10 14:54:38 | 2026-12-10 14:55:01 | 0m23s |
| `gold_facts_audit` | success | 2026-12-10 14:55:02 | 2026-12-10 14:56:08 | 1m06s |
| `gold_marts_audit` | success | 2026-12-10 14:56:09 | 2026-12-10 14:57:44 | 1m34s |
| `gold_audit_gate` | success | 2026-12-10 14:57:45 | 2026-12-10 14:57:46 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 14:57:48 | 2026-12-10 14:57:52 | 0m04s |
| `gold_facts_publish` | success | 2026-12-10 14:57:53 | 2026-12-10 14:57:57 | 0m04s |
| `gold_marts_publish` | success | 2026-12-10 14:57:57 | 2026-12-10 14:58:02 | 0m04s |
| `gold_commit` | success | 2026-12-10 14:58:02 | 2026-12-10 14:58:31 | 0m29s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): ae9c7715-d935-53e4-b392-14c5fac96ca4
```

### `bronze_ingest`
```text
table_checked table=customers source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T07:43:07.365084+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "ae9c7715-d935-53e4-b392-14c5fac96ca4", "run_id": "7c7bf0e3-3943-444b-94bb-a545d0ca4767", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23445224, "source_scn": 23448577, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 3, "state_rows": 1602399, "seconds": 288.469}
Bronze [OK] batch_id=ae9c7715-d935-53e4-b392-14c5fac96ca4 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=ae9c7715-d935-53e4-b392-14c5fac96ca4 mode=INCREMENTAL delta_rows=3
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
Silver begin [OK] run_id=ae9c7715-d935-53e4-b392-14c5fac96ca4 mode=INCREMENTAL
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=308279
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=329362
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=308280
Các bảng Silver không có dòng đổi (5 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=ae9c7715-d935-53e4-b392-14c5fac96ca4
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 14:38:11 (Asia/Ho_Chi_Minh) (SCN 23448577), trễ 13 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.278    308.279          +1         1         0        1          1        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               308.279    308.280          +1         1         0        1          1        0
order_items                          406.538    406.538           0         0         0        0          0        0
order_payments                       329.361    329.362          +1         1         0        1          1        0
order_reviews                        213.452    213.452           0         0         0        0          0        0
TỔNG                               1.602.389  1.602.392          +3         3         0        3          3        0
```

### `gold_begin`
```text
Gold begin [OK] run_id=ae9c7715-d935-53e4-b392-14c5fac96ca4
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308279, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406538, 'fct_order_payments': 329362, 'fct_order_reviews': 213452, 'fct_orders': 308280}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=ae9c7715-d935-53e4-b392-14c5fac96ca4
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 14:38:11 (Asia/Ho_Chi_Minh) (SCN 23448577), trễ 20 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
dim_customer                   308.278    308.279          +1
fct_order_payments             329.361    329.362          +1
fct_orders                     308.279    308.280          +1
TỔNG                         1.807.574  1.807.577          +3
```
