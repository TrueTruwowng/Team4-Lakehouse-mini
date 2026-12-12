# B4_50_daily_sau_delete

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B4_50_daily_sau_delete__20261210T150922`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 22:09:26
- **Hoàn thành (giờ VN): 2026-12-10 22:26:59**
- Thời lượng: 17m32s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 22:09:26 | 2026-12-10 22:09:37 | 0m10s |
| `bronze_ingest` | success | 2026-12-10 22:09:39 | 2026-12-10 22:14:37 | 4m57s |
| `bronze_audit` | success | 2026-12-10 22:14:38 | 2026-12-10 22:14:56 | 0m18s |
| `silver_begin` | success | 2026-12-10 22:14:57 | 2026-12-10 22:15:22 | 0m24s |
| `customers_silver_write` | success | 2026-12-10 22:15:22 | 2026-12-10 22:15:24 | 0m01s |
| `orders_silver_write` | success | 2026-12-10 22:15:25 | 2026-12-10 22:16:00 | 0m34s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 22:16:01 | 2026-12-10 22:16:03 | 0m01s |
| `products_silver_write` | success | 2026-12-10 22:16:04 | 2026-12-10 22:16:05 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 22:16:06 | 2026-12-10 22:16:08 | 0m01s |
| `order_payments_silver_write` | success | 2026-12-10 22:16:09 | 2026-12-10 22:16:10 | 0m01s |
| `order_reviews_silver_write` | success | 2026-12-10 22:16:11 | 2026-12-10 22:16:17 | 0m05s |
| `order_items_silver_write` | success | 2026-12-10 22:16:18 | 2026-12-10 22:16:23 | 0m05s |
| `silver_write_done` | success | 2026-12-10 22:16:24 | 2026-12-10 22:16:24 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 22:16:25 | 2026-12-10 22:16:27 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 22:16:28 | 2026-12-10 22:16:30 | 0m01s |
| `sellers_silver_audit` | success | 2026-12-10 22:16:30 | 2026-12-10 22:16:32 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 22:16:33 | 2026-12-10 22:16:35 | 0m02s |
| `orders_silver_audit` | success | 2026-12-10 22:16:36 | 2026-12-10 22:17:34 | 0m58s |
| `order_items_silver_audit` | success | 2026-12-10 22:17:35 | 2026-12-10 22:17:37 | 0m02s |
| `order_payments_silver_audit` | success | 2026-12-10 22:17:38 | 2026-12-10 22:17:39 | 0m01s |
| `order_reviews_silver_audit` | success | 2026-12-10 22:17:40 | 2026-12-10 22:17:42 | 0m01s |
| `silver_audit_gate` | success | 2026-12-10 22:17:42 | 2026-12-10 22:17:43 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 22:17:44 | 2026-12-10 22:17:46 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 22:17:47 | 2026-12-10 22:17:48 | 0m01s |
| `sellers_silver_publish` | success | 2026-12-10 22:17:49 | 2026-12-10 22:17:51 | 0m02s |
| `products_silver_publish` | success | 2026-12-10 22:17:52 | 2026-12-10 22:17:54 | 0m02s |
| `orders_silver_publish` | success | 2026-12-10 22:17:55 | 2026-12-10 22:18:03 | 0m07s |
| `order_items_silver_publish` | success | 2026-12-10 22:18:03 | 2026-12-10 22:18:05 | 0m01s |
| `order_payments_silver_publish` | success | 2026-12-10 22:18:06 | 2026-12-10 22:18:09 | 0m02s |
| `order_reviews_silver_publish` | success | 2026-12-10 22:18:10 | 2026-12-10 22:18:11 | 0m01s |
| `silver_commit` | success | 2026-12-10 22:18:12 | 2026-12-10 22:18:29 | 0m16s |
| `gold_begin` | success | 2026-12-10 22:18:29 | 2026-12-10 22:19:07 | 0m37s |
| `gold_dims_write` | success | 2026-12-10 22:19:07 | 2026-12-10 22:19:45 | 0m38s |
| `gold_facts_write` | success | 2026-12-10 22:19:46 | 2026-12-10 22:21:00 | 1m14s |
| `gold_marts_write` | success | 2026-12-10 22:21:02 | 2026-12-10 22:22:52 | 1m50s |
| `gold_write_done` | success | 2026-12-10 22:22:53 | 2026-12-10 22:22:54 | 0m01s |
| `gold_marts_audit` | success | 2026-12-10 22:22:55 | 2026-12-10 22:24:29 | 1m34s |
| `gold_dims_audit` | success | 2026-12-10 22:24:30 | 2026-12-10 22:24:57 | 0m26s |
| `gold_facts_audit` | success | 2026-12-10 22:24:58 | 2026-12-10 22:26:06 | 1m08s |
| `gold_audit_gate` | success | 2026-12-10 22:26:07 | 2026-12-10 22:26:07 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 22:26:09 | 2026-12-10 22:26:14 | 0m05s |
| `gold_facts_publish` | success | 2026-12-10 22:26:14 | 2026-12-10 22:26:20 | 0m05s |
| `gold_marts_publish` | success | 2026-12-10 22:26:20 | 2026-12-10 22:26:26 | 0m05s |
| `gold_commit` | success | 2026-12-10 22:26:26 | 2026-12-10 22:26:58 | 0m31s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): 6efca59e-8d16-5927-a070-02f295ce7811
```

### `bronze_ingest`
```text
table_checked table=orders source_count=0 captured_count=0 upsert_count=None deleted_keys_ignored=1200
{"at": "2026-12-10T15:14:13.333545+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "6efca59e-8d16-5927-a070-02f295ce7811", "run_id": "719681bc-e942-4783-a858-d69a59dabd44", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 24464172, "source_scn": 24467996, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 0, "state_rows": 1605100, "seconds": 240.367}
Bronze [OK] batch_id=6efca59e-8d16-5927-a070-02f295ce7811 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=6efca59e-8d16-5927-a070-02f295ce7811 mode=INCREMENTAL delta_rows=0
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
Silver begin [OK] run_id=6efca59e-8d16-5927-a070-02f295ce7811 mode=INCREMENTAL
```

### `silver_audit`
```text
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1201, chấp nhận=1, cách ly=1200 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=309781
[orders_silver_audit] Cách ly theo mã lỗi [orders]: INVALID_ORDER_STATUS=1200
Các bảng Silver không có dòng đổi (7 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=6efca59e-8d16-5927-a070-02f295ce7811
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 22:10:16 (Asia/Ho_Chi_Minh) (SCN 24467996), trễ 8 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  ---------  ---------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation         71         71           0         0         0        0          0        0
customers                            308.279    308.279           0         0         0        0          0        0
sellers                                3.151      3.151           0         0         0        0          0        0
products                              33.259     33.259           0         0         0        0          0        0
orders                               309.780    309.781          +1         1         0    1.201          1    1.200
order_items                          406.539    406.539           0         0         0        0          0        0
order_payments                       329.363    329.363           0         0         0        0          0        0
order_reviews                        213.453    213.453           0         0         0        0          0        0
TỔNG                               1.603.895  1.603.896          +1         1         0    1.201          1    1.200
```

### `gold_begin`
```text
Gold begin [OK] run_id=6efca59e-8d16-5927-a070-02f295ce7811
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 308279, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 406539, 'fct_order_payments': 329363, 'fct_order_reviews': 213453, 'fct_orders': 309781}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 613, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1424, 'mart_seller_sales': 3151, 'mart_customer_value': 195280, 'mart_delivery_performance': 613, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=6efca59e-8d16-5927-a070-02f295ce7811
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 22:10:16 (Asia/Ho_Chi_Minh) (SCN 24467996), trễ 16 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
fct_orders                     309.780    309.781          +1
TỔNG                         1.809.080  1.809.081          +1
```
