# B2_20_daily_duoi_nguong

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B2_20_daily_duoi_nguong__20261210T070550`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 14:05:55
- **Hoàn thành (giờ VN): 2026-12-10 14:32:50**
- Thời lượng: 26m55s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 14:05:56 | 2026-12-10 14:06:25 | 0m28s |
| `bronze_ingest` | success | 2026-12-10 14:06:25 | 2026-12-10 14:13:14 | 6m48s |
| `bronze_audit` | success | 2026-12-10 14:13:15 | 2026-12-10 14:13:30 | 0m14s |
| `silver_begin` | success | 2026-12-10 14:13:31 | 2026-12-10 14:14:04 | 0m32s |
| `customers_silver_write` | success | 2026-12-10 14:14:04 | 2026-12-10 14:14:35 | 0m30s |
| `orders_silver_write` | success | 2026-12-10 14:14:36 | 2026-12-10 14:15:16 | 0m40s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 14:15:17 | 2026-12-10 14:15:21 | 0m04s |
| `sellers_silver_write` | success | 2026-12-10 14:15:21 | 2026-12-10 14:15:50 | 0m29s |
| `products_silver_write` | success | 2026-12-10 14:15:51 | 2026-12-10 14:15:53 | 0m02s |
| `order_reviews_silver_write` | success | 2026-12-10 14:15:54 | 2026-12-10 14:16:36 | 0m41s |
| `order_payments_silver_write` | success | 2026-12-10 14:16:37 | 2026-12-10 14:17:24 | 0m47s |
| `order_items_silver_write` | success | 2026-12-10 14:17:25 | 2026-12-10 14:18:03 | 0m37s |
| `silver_write_done` | success | 2026-12-10 14:18:04 | 2026-12-10 14:18:05 | 0m00s |
| `order_items_silver_audit` | success | 2026-12-10 14:18:06 | 2026-12-10 14:19:11 | 1m05s |
| `order_payments_silver_audit` | success | 2026-12-10 14:19:12 | 2026-12-10 14:20:00 | 0m48s |
| `order_reviews_silver_audit` | success | 2026-12-10 14:20:01 | 2026-12-10 14:20:58 | 0m56s |
| `customers_silver_audit` | success | 2026-12-10 14:21:00 | 2026-12-10 14:21:46 | 0m46s |
| `orders_silver_audit` | success | 2026-12-10 14:21:46 | 2026-12-10 14:22:42 | 0m55s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 14:22:42 | 2026-12-10 14:22:44 | 0m02s |
| `sellers_silver_audit` | success | 2026-12-10 14:22:44 | 2026-12-10 14:23:15 | 0m30s |
| `products_silver_audit` | success | 2026-12-10 14:23:15 | 2026-12-10 14:23:17 | 0m01s |
| `silver_audit_gate` | success | 2026-12-10 14:23:17 | 2026-12-10 14:23:17 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 14:23:18 | 2026-12-10 14:23:21 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 14:23:21 | 2026-12-10 14:23:31 | 0m09s |
| `sellers_silver_publish` | success | 2026-12-10 14:23:32 | 2026-12-10 14:23:37 | 0m05s |
| `products_silver_publish` | success | 2026-12-10 14:23:38 | 2026-12-10 14:23:40 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 14:23:41 | 2026-12-10 14:23:48 | 0m07s |
| `order_items_silver_publish` | success | 2026-12-10 14:23:48 | 2026-12-10 14:23:55 | 0m06s |
| `order_payments_silver_publish` | success | 2026-12-10 14:23:56 | 2026-12-10 14:24:03 | 0m07s |
| `order_reviews_silver_publish` | success | 2026-12-10 14:24:05 | 2026-12-10 14:24:13 | 0m08s |
| `silver_commit` | success | 2026-12-10 14:24:14 | 2026-12-10 14:24:32 | 0m18s |
| `gold_begin` | success | 2026-12-10 14:24:33 | 2026-12-10 14:24:59 | 0m25s |
| `gold_dims_write` | success | 2026-12-10 14:24:59 | 2026-12-10 14:25:31 | 0m31s |
| `gold_facts_write` | success | 2026-12-10 14:25:32 | 2026-12-10 14:26:38 | 1m05s |
| `gold_marts_write` | success | 2026-12-10 14:26:38 | 2026-12-10 14:28:36 | 1m58s |
| `gold_write_done` | success | 2026-12-10 14:28:37 | 2026-12-10 14:28:39 | 0m01s |
| `gold_dims_audit` | success | 2026-12-10 14:28:40 | 2026-12-10 14:29:10 | 0m30s |
| `gold_facts_audit` | success | 2026-12-10 14:29:11 | 2026-12-10 14:30:21 | 1m10s |
| `gold_marts_audit` | success | 2026-12-10 14:30:22 | 2026-12-10 14:31:54 | 1m31s |
| `gold_audit_gate` | success | 2026-12-10 14:31:55 | 2026-12-10 14:31:56 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 14:31:57 | 2026-12-10 14:32:04 | 0m06s |
| `gold_facts_publish` | success | 2026-12-10 14:32:05 | 2026-12-10 14:32:09 | 0m04s |
| `gold_marts_publish` | success | 2026-12-10 14:32:10 | 2026-12-10 14:32:18 | 0m08s |
| `gold_commit` | success | 2026-12-10 14:32:19 | 2026-12-10 14:32:50 | 0m30s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): c429f25b-122a-5fdd-9481-06cee4871427
```

### `bronze_ingest`
```text
table_checked table=customers source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
table_checked table=sellers source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=3 captured_count=3 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
table_checked table=order_reviews source_count=2 captured_count=2 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T07:12:34.485073+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "c429f25b-122a-5fdd-9481-06cee4871427", "run_id": "458f5720-0620-4643-8e3e-c52c0ee03830", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23442037, "source_scn": 23445224, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 12, "state_rows": 1602399, "seconds": 321.954}
Bronze [OK] batch_id=c429f25b-122a-5fdd-9481-06cee4871427 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=c429f25b-122a-5fdd-9481-06cee4871427 mode=INCREMENTAL delta_rows=12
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
Silver begin [OK] run_id=c429f25b-122a-5fdd-9481-06cee4871427 mode=INCREMENTAL
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=2, chấp nhận=0, cách ly=2 (mới=2), ngưỡng dừng=1000, số dòng ứng viên=308278
[customers_silver_audit] Cách ly theo mã lỗi [customers]: INVALID_FORMAT=1, REQUIRED_NULL=1
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=2, chấp nhận=1, cách ly=1 (mới=1), ngưỡng dừng=1000, số dòng ứng viên=406538
[order_items_silver_audit] Cách ly theo mã lỗi [order_items]: ORPHAN_FK=1
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=2, chấp nhận=0, cách ly=2 (mới=2), ngưỡng dừng=1000, số dòng ứng viên=329361
[order_payments_silver_audit] Cách ly theo mã lỗi [order_payments]: INVALID_PAYMENT_TYPE=1, ORPHAN_FK=1
[order_reviews_silver_audit] Audit silver order_reviews [OK]: đầu vào=2, chấp nhận=0, cách ly=2 (mới=2), ngưỡng dừng=1000, số dòng ứng viên=213452
[order_reviews_silver_audit] Cách ly theo mã lỗi [order_reviews]: INVALID_DATE=1, ORPHAN_FK=1
[orders_silver_audit] Audit silver orders [OK]: đầu vào=3, chấp nhận=1, cách ly=2 (mới=2), ngưỡng dừng=1000, số dòng ứng viên=308279
[orders_silver_audit] Cách ly theo mã lỗi [orders]: INVALID_DATE=1, INVALID_ORDER_STATUS=1
[sellers_silver_audit] Audit silver sellers [OK]: đầu vào=1, chấp nhận=0, cách ly=1 (mới=1), ngưỡng dừng=1000, số dòng ứng viên=3151
[sellers_silver_audit] Cách ly theo mã lỗi [sellers]: INVALID_FORMAT=1
Các bảng Silver không có dòng đổi (2 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=c429f25b-122a-5fdd-9481-06cee4871427
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 14:07:05 (Asia/Ho_Chi_Minh) (SCN 23445224), trễ 17 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.278    308.278           0         0         0        2          0        2
sellers                                3.151      3.151           0         0         0        1          0        1
products                              33.259     33.259           0         0         0        0          0        0
orders                               308.278    308.279          +1         1         0        3          1        2
order_items                          406.537    406.538          +1         1         0        2          1        1
order_payments                       329.361    329.361           0         0         0        2          0        2
order_reviews                        213.452    213.452           0         0         0        2          0        2
TỔNG                               1.602.387  1.602.389          +2         2         0       12          2       10
```

### `gold_begin`
```text
Gold begin [OK] run_id=c429f25b-122a-5fdd-9481-06cee4871427
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308278, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406538, 'fct_order_payments': 329361, 'fct_order_reviews': 213452, 'fct_orders': 308279}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=c429f25b-122a-5fdd-9481-06cee4871427
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 14:07:05 (Asia/Ho_Chi_Minh) (SCN 23445224), trễ 25 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
fct_order_items                406.537    406.538          +1
fct_orders                     308.278    308.279          +1
TỔNG                         1.807.572  1.807.574          +2
```
