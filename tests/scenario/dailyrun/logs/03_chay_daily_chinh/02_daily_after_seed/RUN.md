# 02_daily_after_seed

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__02_daily_after_seed__20261210T042814`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 11:28:20
- **Hoàn thành (giờ VN): 2026-12-10 11:47:42**
- Thời lượng: 19m21s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 11:28:25 | 2026-12-10 11:28:28 | 0m02s |
| `bronze_ingest` | success | 2026-12-10 11:28:28 | 2026-12-10 11:34:11 | 5m42s |
| `bronze_audit` | success | 2026-12-10 11:34:12 | 2026-12-10 11:34:25 | 0m13s |
| `silver_begin` | success | 2026-12-10 11:34:25 | 2026-12-10 11:34:54 | 0m28s |
| `customers_silver_write` | success | 2026-12-10 11:34:55 | 2026-12-10 11:35:23 | 0m27s |
| `orders_silver_write` | success | 2026-12-10 11:35:24 | 2026-12-10 11:35:56 | 0m31s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 11:35:56 | 2026-12-10 11:35:58 | 0m01s |
| `products_silver_write` | success | 2026-12-10 11:35:58 | 2026-12-10 11:36:24 | 0m25s |
| `sellers_silver_write` | success | 2026-12-10 11:36:24 | 2026-12-10 11:36:47 | 0m22s |
| `order_payments_silver_write` | success | 2026-12-10 11:36:47 | 2026-12-10 11:37:13 | 0m25s |
| `order_items_silver_write` | success | 2026-12-10 11:37:13 | 2026-12-10 11:37:47 | 0m33s |
| `order_reviews_silver_write` | success | 2026-12-10 11:37:47 | 2026-12-10 11:37:48 | 0m01s |
| `silver_write_done` | success | 2026-12-10 11:37:49 | 2026-12-10 11:37:50 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 11:37:51 | 2026-12-10 11:37:53 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 11:37:55 | 2026-12-10 11:38:32 | 0m37s |
| `sellers_silver_audit` | success | 2026-12-10 11:38:32 | 2026-12-10 11:38:59 | 0m26s |
| `products_silver_audit` | success | 2026-12-10 11:39:00 | 2026-12-10 11:39:28 | 0m28s |
| `orders_silver_audit` | success | 2026-12-10 11:39:28 | 2026-12-10 11:40:09 | 0m40s |
| `order_items_silver_audit` | success | 2026-12-10 11:40:09 | 2026-12-10 11:40:50 | 0m40s |
| `order_payments_silver_audit` | success | 2026-12-10 11:40:51 | 2026-12-10 11:41:26 | 0m34s |
| `order_reviews_silver_audit` | success | 2026-12-10 11:41:26 | 2026-12-10 11:41:27 | 0m01s |
| `silver_audit_gate` | success | 2026-12-10 11:41:28 | 2026-12-10 11:41:28 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 11:41:31 | 2026-12-10 11:41:33 | 0m02s |
| `customers_silver_publish` | success | 2026-12-10 11:41:34 | 2026-12-10 11:41:37 | 0m03s |
| `sellers_silver_publish` | success | 2026-12-10 11:41:37 | 2026-12-10 11:41:41 | 0m03s |
| `products_silver_publish` | success | 2026-12-10 11:41:41 | 2026-12-10 11:41:46 | 0m04s |
| `orders_silver_publish` | success | 2026-12-10 11:41:47 | 2026-12-10 11:41:50 | 0m02s |
| `order_items_silver_publish` | success | 2026-12-10 11:41:50 | 2026-12-10 11:41:53 | 0m02s |
| `order_payments_silver_publish` | success | 2026-12-10 11:41:53 | 2026-12-10 11:41:56 | 0m03s |
| `order_reviews_silver_publish` | success | 2026-12-10 11:41:57 | 2026-12-10 11:42:00 | 0m02s |
| `silver_commit` | success | 2026-12-10 11:42:00 | 2026-12-10 11:42:18 | 0m17s |
| `gold_begin` | success | 2026-12-10 11:42:18 | 2026-12-10 11:42:41 | 0m23s |
| `gold_dims_write` | success | 2026-12-10 11:42:43 | 2026-12-10 11:43:05 | 0m22s |
| `gold_facts_write` | success | 2026-12-10 11:43:06 | 2026-12-10 11:43:46 | 0m40s |
| `gold_marts_write` | success | 2026-12-10 11:43:47 | 2026-12-10 11:44:46 | 0m59s |
| `gold_write_done` | success | 2026-12-10 11:44:47 | 2026-12-10 11:44:47 | 0m00s |
| `gold_facts_audit` | success | 2026-12-10 11:44:48 | 2026-12-10 11:45:38 | 0m49s |
| `gold_marts_audit` | success | 2026-12-10 11:45:39 | 2026-12-10 11:46:43 | 1m03s |
| `gold_dims_audit` | success | 2026-12-10 11:46:44 | 2026-12-10 11:47:06 | 0m21s |
| `gold_audit_gate` | success | 2026-12-10 11:47:06 | 2026-12-10 11:47:06 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 11:47:07 | 2026-12-10 11:47:11 | 0m03s |
| `gold_facts_publish` | success | 2026-12-10 11:47:11 | 2026-12-10 11:47:14 | 0m03s |
| `gold_marts_publish` | success | 2026-12-10 11:47:15 | 2026-12-10 11:47:19 | 0m04s |
| `gold_commit` | success | 2026-12-10 11:47:20 | 2026-12-10 11:47:41 | 0m21s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
table_checked table=customers source_count=10000 captured_count=10000 upsert_count=None deleted_keys_ignored=0
table_checked table=sellers source_count=50 captured_count=50 upsert_count=None deleted_keys_ignored=0
table_checked table=products source_count=300 captured_count=300 upsert_count=None deleted_keys_ignored=0
table_checked table=orders source_count=10000 captured_count=10000 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=13960 captured_count=13960 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=10819 captured_count=10819 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T04:33:43.659179+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "fc4bae3b-f06f-5430-aebf-45b2dbd4095f", "run_id": "1552a6d5-c3e3-417b-87e4-5d459eb5791f", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 22326914, "source_scn": 22330396, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 45129, "state_rows": 640824, "seconds": 257.927}
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=fc4bae3b-f06f-5430-aebf-45b2dbd4095f mode=INCREMENTAL delta_rows=45129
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
Silver begin [OK]: batch=fc4bae3b-f06f-5430-aebf-45b2dbd4095f scn_floor=22326914 source_scn=22330396, số dòng thay đổi theo bảng (delta)={'product_category_name_translation': 0, 'sellers': 50, 'orders': 10000, 'order_payments': 10819, 'order_reviews': 0, 'customers': 10000, 'products': 300, 'order_i
```

### `silver_audit`
```text
[customers_silver_audit] Audit silver customers [OK]: đầu vào=10000, chấp nhận=10000, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=118277
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=13960, chấp nhận=13960, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=140351
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=10819, chấp nhận=10819, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=124165
[orders_silver_audit] Audit silver orders [OK]: đầu vào=10000, chấp nhận=10000, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=118277
[products_silver_audit] Audit silver products [OK]: đầu vào=300, chấp nhận=300, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=33259
[sellers_silver_audit] Audit silver sellers [OK]: đầu vào=50, chấp nhận=50, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=3151
Các bảng Silver không có dòng đổi (2 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [OK] run_id=fc4bae3b-f06f-5430-aebf-45b2dbd4095f
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10T04:29:13+00:00 (SCN 22330396), trễ 13 phút so với hiện tại.
Bảng                                 Trước      Sau  Chênh lệch  Thêm mới  Cập nhật  Đầu vào  Chấp nhận  Cách ly
---------------------------------  -------  -------  ----------  --------  --------  -------  ---------  -------
product_category_name_translation       71       71           0         0         0        0          0        0
customers                          108.277  118.277     +10.000    10.000         0   10.000     10.000        0
sellers                              3.101    3.151         +50        50         0       50         50        0
products                            32.959   33.259        +300       300         0      300        300        0
orders                             108.277  118.277     +10.000    10.000         0   10.000     10.000        0
order_items                        126.391  140.351     +13.960    13.960         0   13.960     13.960        0
order_payments                     113.346  124.165     +10.819    10.819         0   10.819     10.819        0
order_reviews                      103.273  103.273           0         0         0        0          0        0
TỔNG                               595.695  640.824     +45.129    45.129         0   45.129     45.129        0
```

### `gold_begin`
```text
Gold begin [OK]: silver_run_id=fc4bae3b-f06f-5430-aebf-45b2dbd4095f source_scn=22330396
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 118277, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 33259, 'dim_seller': 3151}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 140351, 'fct_order_payments': 124165, 'fct_order_reviews': 103273, 'fct_orders': 118277}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 610, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1399, 'mart_seller_sales': 3000, 'mart_customer_value': 94475, 'mart_delivery_performance': 610, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=fc4bae3b-f06f-5430-aebf-45b2dbd4095f
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10T04:29:13+00:00 (SCN 22330396), trễ 18 phút so với hiện tại.
Bảng                           Trước      Sau  Chênh lệch
---------------------------  -------  -------  ----------
dim_customer                 108.277  118.277     +10.000
dim_product                   32.959   33.259        +300
dim_seller                     3.101    3.151         +50
fct_order_items              126.391  140.351     +13.960
fct_order_payments           113.346  124.165     +10.819
fct_orders                   108.277  118.277     +10.000
TỔNG                         699.893  745.022     +45.129
```
