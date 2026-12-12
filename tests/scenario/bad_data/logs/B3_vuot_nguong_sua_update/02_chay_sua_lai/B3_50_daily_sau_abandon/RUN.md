# B3_50_daily_sau_abandon

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B3_50_daily_sau_abandon__20261210T083233`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 15:32:39
- **Hoàn thành (giờ VN): 2026-12-10 15:58:09**
- Thời lượng: 25m29s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 15:32:40 | 2026-12-10 15:32:58 | 0m18s |
| `bronze_ingest` | success | 2026-12-10 15:32:59 | 2026-12-10 15:39:25 | 6m26s |
| `bronze_audit` | success | 2026-12-10 15:39:26 | 2026-12-10 15:39:40 | 0m14s |
| `silver_begin` | success | 2026-12-10 15:39:41 | 2026-12-10 15:40:06 | 0m24s |
| `customers_silver_write` | success | 2026-12-10 15:40:06 | 2026-12-10 15:40:08 | 0m01s |
| `orders_silver_write` | success | 2026-12-10 15:40:09 | 2026-12-10 15:40:49 | 0m40s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 15:40:50 | 2026-12-10 15:40:52 | 0m01s |
| `products_silver_write` | success | 2026-12-10 15:40:52 | 2026-12-10 15:40:54 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 15:40:54 | 2026-12-10 15:40:57 | 0m02s |
| `order_payments_silver_write` | success | 2026-12-10 15:40:57 | 2026-12-10 15:41:32 | 0m35s |
| `order_reviews_silver_write` | success | 2026-12-10 15:41:33 | 2026-12-10 15:42:07 | 0m34s |
| `order_items_silver_write` | success | 2026-12-10 15:42:08 | 2026-12-10 15:42:56 | 0m48s |
| `silver_write_done` | success | 2026-12-10 15:42:57 | 2026-12-10 15:42:57 | 0m00s |
| `sellers_silver_audit` | success | 2026-12-10 15:42:58 | 2026-12-10 15:43:00 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 15:43:00 | 2026-12-10 15:43:03 | 0m02s |
| `orders_silver_audit` | success | 2026-12-10 15:43:04 | 2026-12-10 15:44:09 | 1m05s |
| `order_items_silver_audit` | success | 2026-12-10 15:44:10 | 2026-12-10 15:45:26 | 1m16s |
| `order_payments_silver_audit` | success | 2026-12-10 15:45:27 | 2026-12-10 15:46:19 | 0m52s |
| `order_reviews_silver_audit` | success | 2026-12-10 15:46:20 | 2026-12-10 15:47:05 | 0m45s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 15:47:06 | 2026-12-10 15:47:09 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 15:47:10 | 2026-12-10 15:47:11 | 0m01s |
| `silver_audit_gate` | success | 2026-12-10 15:47:12 | 2026-12-10 15:47:12 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 15:47:12 | 2026-12-10 15:47:14 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 15:47:15 | 2026-12-10 15:47:17 | 0m01s |
| `sellers_silver_publish` | success | 2026-12-10 15:47:17 | 2026-12-10 15:47:19 | 0m02s |
| `products_silver_publish` | success | 2026-12-10 15:47:20 | 2026-12-10 15:47:22 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 15:47:22 | 2026-12-10 15:47:33 | 0m10s |
| `order_items_silver_publish` | success | 2026-12-10 15:47:34 | 2026-12-10 15:47:42 | 0m07s |
| `order_payments_silver_publish` | success | 2026-12-10 15:47:43 | 2026-12-10 15:47:49 | 0m06s |
| `order_reviews_silver_publish` | success | 2026-12-10 15:47:52 | 2026-12-10 15:48:00 | 0m08s |
| `silver_commit` | success | 2026-12-10 15:48:00 | 2026-12-10 15:48:20 | 0m19s |
| `gold_begin` | success | 2026-12-10 15:48:21 | 2026-12-10 15:48:52 | 0m31s |
| `gold_dims_write` | success | 2026-12-10 15:48:53 | 2026-12-10 15:49:29 | 0m36s |
| `gold_facts_write` | success | 2026-12-10 15:49:30 | 2026-12-10 15:50:59 | 1m28s |
| `gold_marts_write` | success | 2026-12-10 15:51:01 | 2026-12-10 15:52:50 | 1m48s |
| `gold_write_done` | success | 2026-12-10 15:52:57 | 2026-12-10 15:53:04 | 0m07s |
| `gold_marts_audit` | success | 2026-12-10 15:53:05 | 2026-12-10 15:55:23 | 2m17s |
| `gold_dims_audit` | success | 2026-12-10 15:55:25 | 2026-12-10 15:55:56 | 0m30s |
| `gold_facts_audit` | success | 2026-12-10 15:55:56 | 2026-12-10 15:57:12 | 1m15s |
| `gold_audit_gate` | success | 2026-12-10 15:57:14 | 2026-12-10 15:57:15 | 0m01s |
| `gold_dims_publish` | success | 2026-12-10 15:57:15 | 2026-12-10 15:57:21 | 0m06s |
| `gold_facts_publish` | success | 2026-12-10 15:57:23 | 2026-12-10 15:57:27 | 0m04s |
| `gold_marts_publish` | success | 2026-12-10 15:57:28 | 2026-12-10 15:57:36 | 0m07s |
| `gold_commit` | success | 2026-12-10 15:57:36 | 2026-12-10 15:58:08 | 0m32s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): 0139af72-4407-584c-9013-820eab9c7c4c
```

### `bronze_ingest`
```text
table_checked table=orders source_count=1500 captured_count=1500 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T08:38:47.264202+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "0139af72-4407-584c-9013-820eab9c7c4c", "run_id": "4ac2cfae-99b1-49c8-8af2-49227be55d6a", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23452294, "source_scn": 23454530, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 1500, "state_rows": 1603899, "seconds": 301.415}
Bronze [OK] batch_id=0139af72-4407-584c-9013-820eab9c7c4c mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=0139af72-4407-584c-9013-820eab9c7c4c mode=INCREMENTAL delta_rows=1500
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
Silver begin [OK] run_id=0139af72-4407-584c-9013-820eab9c7c4c mode=INCREMENTAL
```

### `silver_audit`
```text
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=406539
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=329363
[order_reviews_silver_audit] Audit silver order_reviews [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=213453
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1500, chấp nhận=1500, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=309780
Các bảng Silver không có dòng đổi (4 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=0139af72-4407-584c-9013-820eab9c7c4c
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 15:33:38 (Asia/Ho_Chi_Minh) (SCN 23454530), trễ 14 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.279    308.279           0         0         0        0          0        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               308.280    309.780      +1.500     1.500         0    1.500      1.500        0
order_items                          406.538    406.539          +1         1         0        1          1        0
order_payments                       329.362    329.363          +1         1         0        1          1        0
order_reviews                        213.452    213.453          +1         1         0        1          1        0
TỔNG                               1.602.392  1.603.895      +1.503     1.503         0    1.503      1.503        0
```

### `gold_begin`
```text
Gold begin [OK] run_id=0139af72-4407-584c-9013-820eab9c7c4c
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308279, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406539, 'fct_order_payments': 329363, 'fct_order_reviews': 213453, 'fct_orders': 309780}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=0139af72-4407-584c-9013-820eab9c7c4c
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 15:33:38 (Asia/Ho_Chi_Minh) (SCN 23454530), trễ 24 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
fct_order_items                406.538    406.539          +1
fct_order_payments             329.362    329.363          +1
fct_order_reviews              213.452    213.453          +1
fct_orders                     308.280    309.780      +1.500
TỔNG                         1.807.577  1.809.080      +1.503
```
