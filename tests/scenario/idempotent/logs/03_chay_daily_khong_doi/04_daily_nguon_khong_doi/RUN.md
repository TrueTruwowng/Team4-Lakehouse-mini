# 04_daily_nguon_khong_doi

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__04_daily_nguon_khong_doi__20261210T061250`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 13:12:54
- **Hoàn thành (giờ VN): 2026-12-10 13:22:04**
- Thời lượng: 9m09s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 13:12:55 | 2026-12-10 13:12:57 | 0m01s |
| `bronze_ingest` | success | 2026-12-10 13:12:57 | 2026-12-10 13:19:53 | 6m55s |
| `bronze_audit` | success | 2026-12-10 13:19:54 | 2026-12-10 13:20:06 | 0m11s |
| `silver_begin` | success | 2026-12-10 13:20:06 | 2026-12-10 13:20:37 | 0m31s |
| `customers_silver_write` | success | 2026-12-10 13:20:39 | 2026-12-10 13:20:39 | 0m00s |
| `orders_silver_write` | success | 2026-12-10 13:20:40 | 2026-12-10 13:20:41 | 0m01s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 13:20:43 | 2026-12-10 13:20:44 | 0m01s |
| `products_silver_write` | success | 2026-12-10 13:20:45 | 2026-12-10 13:20:46 | 0m01s |
| `sellers_silver_write` | success | 2026-12-10 13:20:46 | 2026-12-10 13:20:47 | 0m01s |
| `order_payments_silver_write` | success | 2026-12-10 13:20:48 | 2026-12-10 13:20:50 | 0m01s |
| `order_items_silver_write` | success | 2026-12-10 13:20:50 | 2026-12-10 13:20:50 | 0m00s |
| `order_reviews_silver_write` | success | 2026-12-10 13:20:51 | 2026-12-10 13:20:52 | 0m00s |
| `silver_write_done` | success | 2026-12-10 13:20:52 | 2026-12-10 13:20:53 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 13:20:54 | 2026-12-10 13:20:54 | 0m00s |
| `customers_silver_audit` | success | 2026-12-10 13:20:55 | 2026-12-10 13:20:55 | 0m00s |
| `sellers_silver_audit` | success | 2026-12-10 13:20:56 | 2026-12-10 13:20:57 | 0m00s |
| `products_silver_audit` | success | 2026-12-10 13:20:57 | 2026-12-10 13:20:58 | 0m00s |
| `orders_silver_audit` | success | 2026-12-10 13:20:59 | 2026-12-10 13:20:59 | 0m00s |
| `order_items_silver_audit` | success | 2026-12-10 13:20:59 | 2026-12-10 13:21:00 | 0m00s |
| `order_payments_silver_audit` | success | 2026-12-10 13:21:01 | 2026-12-10 13:21:01 | 0m00s |
| `order_reviews_silver_audit` | success | 2026-12-10 13:21:02 | 2026-12-10 13:21:02 | 0m00s |
| `silver_audit_gate` | success | 2026-12-10 13:21:03 | 2026-12-10 13:21:03 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 13:21:04 | 2026-12-10 13:21:05 | 0m00s |
| `customers_silver_publish` | success | 2026-12-10 13:21:05 | 2026-12-10 13:21:05 | 0m00s |
| `sellers_silver_publish` | success | 2026-12-10 13:21:06 | 2026-12-10 13:21:09 | 0m02s |
| `products_silver_publish` | success | 2026-12-10 13:21:10 | 2026-12-10 13:21:10 | 0m00s |
| `orders_silver_publish` | success | 2026-12-10 13:21:11 | 2026-12-10 13:21:11 | 0m00s |
| `order_items_silver_publish` | success | 2026-12-10 13:21:12 | 2026-12-10 13:21:13 | 0m00s |
| `order_payments_silver_publish` | success | 2026-12-10 13:21:13 | 2026-12-10 13:21:13 | 0m00s |
| `order_reviews_silver_publish` | success | 2026-12-10 13:21:14 | 2026-12-10 13:21:15 | 0m00s |
| `silver_commit` | success | 2026-12-10 13:21:15 | 2026-12-10 13:21:27 | 0m12s |
| `gold_begin` | success | 2026-12-10 13:21:28 | 2026-12-10 13:21:37 | 0m08s |
| `gold_dims_write` | success | 2026-12-10 13:21:37 | 2026-12-10 13:21:38 | 0m00s |
| `gold_facts_write` | success | 2026-12-10 13:21:39 | 2026-12-10 13:21:39 | 0m00s |
| `gold_marts_write` | success | 2026-12-10 13:21:39 | 2026-12-10 13:21:40 | 0m00s |
| `gold_write_done` | success | 2026-12-10 13:21:41 | 2026-12-10 13:21:41 | 0m00s |
| `gold_dims_audit` | success | 2026-12-10 13:21:42 | 2026-12-10 13:21:42 | 0m00s |
| `gold_facts_audit` | success | 2026-12-10 13:21:43 | 2026-12-10 13:21:43 | 0m00s |
| `gold_marts_audit` | success | 2026-12-10 13:21:44 | 2026-12-10 13:21:45 | 0m00s |
| `gold_audit_gate` | success | 2026-12-10 13:21:45 | 2026-12-10 13:21:46 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 13:21:46 | 2026-12-10 13:21:47 | 0m00s |
| `gold_facts_publish` | success | 2026-12-10 13:21:48 | 2026-12-10 13:21:48 | 0m00s |
| `gold_marts_publish` | success | 2026-12-10 13:21:49 | 2026-12-10 13:21:49 | 0m00s |
| `gold_commit` | success | 2026-12-10 13:21:50 | 2026-12-10 13:22:03 | 0m13s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
{"at": "2026-12-10T06:19:24.168815+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "d9904c0b-2982-59ce-b6e9-320884e3c36d", "run_id": "30b400c5-4679-481d-b89f-8fbb27caf4fd", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 22356966, "source_scn": 23440429, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 0, "state_rows": 1602385, "seconds": 315.803}
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=d9904c0b-2982-59ce-b6e9-320884e3c36d mode=INCREMENTAL delta_rows=0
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
Silver begin [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d mode=INCREMENTAL
```

### `silver_audit`
```text
Các bảng Silver không có dòng đổi (8 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10 13:14:03 (Asia/Ho_Chi_Minh) (SCN 23440429), trễ 7 phút so với hiện tại.
Bảng                                   Trước        Sau  Chênh lệch
---------------------------------  ---------  ---------  ----------
customers                            308.277    308.277           0
order_items                          406.537    406.537           0
order_payments                       329.361    329.361           0
order_reviews                        213.452    213.452           0
orders                               308.277    308.277           0
product_category_name_translation         71         71           0
products                              33.259     33.259           0
sellers                                3.151      3.151           0
TỔNG                               1.602.385  1.602.385           0
```

### `gold_begin`
```text
Gold begin [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d
```

### `gold_audit`
```text
[gold_dims_audit] Gold audit dims: gold_begin trả NO_CHANGES (snapshot Silver không đổi) -> bỏ qua, không gọi runner.
[gold_facts_audit] Gold audit facts: gold_begin trả NO_CHANGES (snapshot Silver không đổi) -> bỏ qua, không gọi runner.
[gold_marts_audit] Gold audit marts: gold_begin trả NO_CHANGES (snapshot Silver không đổi) -> bỏ qua, không gọi runner.
```

### `gold_commit`
```text
Gold commit [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 13:14:03 (Asia/Ho_Chi_Minh) (SCN 23440429), trễ 8 phút so với hiện tại.
Bảng                             Trước        Sau  Chênh lệch
---------------------------  ---------  ---------  ----------
TỔNG                         1.807.570  1.807.570           0
```
