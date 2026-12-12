# B3_20_daily_vuot_nguong

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B3_20_daily_vuot_nguong__20261210T081004`
- Trạng thái: **failed**
- Bắt đầu (giờ VN): 2026-12-10 15:10:11
- **Hoàn thành (giờ VN): 2026-12-10 15:24:45**
- Thời lượng: 14m33s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 15:10:12 | 2026-12-10 15:10:25 | 0m12s |
| `bronze_ingest` | success | 2026-12-10 15:10:26 | 2026-12-10 15:16:53 | 6m27s |
| `bronze_audit` | success | 2026-12-10 15:16:54 | 2026-12-10 15:17:12 | 0m17s |
| `silver_begin` | success | 2026-12-10 15:17:12 | 2026-12-10 15:17:37 | 0m24s |
| `customers_silver_write` | success | 2026-12-10 15:17:38 | 2026-12-10 15:17:39 | 0m01s |
| `orders_silver_write` | success | 2026-12-10 15:17:41 | 2026-12-10 15:18:20 | 0m39s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 15:18:21 | 2026-12-10 15:18:23 | 0m01s |
| `products_silver_write` | success | 2026-12-10 15:18:23 | 2026-12-10 15:18:26 | 0m02s |
| `sellers_silver_write` | success | 2026-12-10 15:18:26 | 2026-12-10 15:18:28 | 0m02s |
| `order_payments_silver_write` | success | 2026-12-10 15:18:29 | 2026-12-10 15:19:09 | 0m40s |
| `order_items_silver_write` | success | 2026-12-10 15:19:10 | 2026-12-10 15:19:44 | 0m34s |
| `order_reviews_silver_write` | success | 2026-12-10 15:19:45 | 2026-12-10 15:20:17 | 0m32s |
| `silver_write_done` | success | 2026-12-10 15:20:18 | 2026-12-10 15:20:19 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 15:20:19 | 2026-12-10 15:20:21 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 15:20:22 | 2026-12-10 15:20:25 | 0m02s |
| `sellers_silver_audit` | success | 2026-12-10 15:20:25 | 2026-12-10 15:20:27 | 0m01s |
| `products_silver_audit` | success | 2026-12-10 15:20:28 | 2026-12-10 15:20:30 | 0m01s |
| `orders_silver_audit` | failed | 2026-12-10 15:20:31 | 2026-12-10 15:21:55 | 1m24s |
| `silver_audit_gate` | upstream_failed | 2026-12-10 15:22:19 | 2026-12-10 15:22:19 | 0m00s |
| `order_items_silver_audit` | success | 2026-12-10 15:22:19 | 2026-12-10 15:23:12 | 0m53s |
| `product_category_name_translation_silver_publish` | upstream_failed | 2026-12-10 15:22:19 | 2026-12-10 15:22:19 | 0m00s |
| `customers_silver_publish` | upstream_failed | 2026-12-10 15:22:20 | 2026-12-10 15:22:20 | 0m00s |
| `sellers_silver_publish` | upstream_failed | 2026-12-10 15:22:21 | 2026-12-10 15:22:21 | 0m00s |
| `products_silver_publish` | upstream_failed | 2026-12-10 15:22:22 | 2026-12-10 15:22:22 | 0m00s |
| `orders_silver_publish` | upstream_failed | 2026-12-10 15:22:23 | 2026-12-10 15:22:23 | 0m00s |
| `order_items_silver_publish` | upstream_failed | 2026-12-10 15:22:24 | 2026-12-10 15:22:24 | 0m00s |
| `order_payments_silver_publish` | upstream_failed | 2026-12-10 15:22:25 | 2026-12-10 15:22:25 | 0m00s |
| `order_reviews_silver_publish` | upstream_failed | 2026-12-10 15:22:27 | 2026-12-10 15:22:27 | 0m00s |
| `silver_commit` | upstream_failed | 2026-12-10 15:22:28 | 2026-12-10 15:22:28 | 0m00s |
| `gold_begin` | upstream_failed | 2026-12-10 15:22:29 | 2026-12-10 15:22:29 | 0m00s |
| `gold_dims_write` | upstream_failed | 2026-12-10 15:22:30 | 2026-12-10 15:22:30 | 0m00s |
| `gold_facts_write` | upstream_failed | 2026-12-10 15:22:30 | 2026-12-10 15:22:30 | 0m00s |
| `gold_marts_write` | upstream_failed | 2026-12-10 15:22:31 | 2026-12-10 15:22:31 | 0m00s |
| `gold_write_done` | upstream_failed | 2026-12-10 15:22:32 | 2026-12-10 15:22:32 | 0m00s |
| `gold_dims_audit` | upstream_failed | 2026-12-10 15:22:33 | 2026-12-10 15:22:33 | 0m00s |
| `gold_facts_audit` | upstream_failed | 2026-12-10 15:22:33 | 2026-12-10 15:22:33 | 0m00s |
| `gold_marts_audit` | upstream_failed | 2026-12-10 15:22:33 | 2026-12-10 15:22:33 | 0m00s |
| `gold_audit_gate` | upstream_failed | 2026-12-10 15:22:34 | 2026-12-10 15:22:34 | 0m00s |
| `gold_dims_publish` | upstream_failed | 2026-12-10 15:22:35 | 2026-12-10 15:22:35 | 0m00s |
| `gold_facts_publish` | upstream_failed | 2026-12-10 15:22:36 | 2026-12-10 15:22:36 | 0m00s |
| `gold_marts_publish` | upstream_failed | 2026-12-10 15:22:37 | 2026-12-10 15:22:37 | 0m00s |
| `gold_commit` | upstream_failed | 2026-12-10 15:22:38 | 2026-12-10 15:22:38 | 0m00s |
| `order_payments_silver_audit` | success | 2026-12-10 15:23:12 | 2026-12-10 15:23:58 | 0m45s |
| `order_reviews_silver_audit` | success | 2026-12-10 15:23:59 | 2026-12-10 15:24:45 | 0m46s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): 21b7d636-c559-53cd-be43-5fe5c2b6c5ce
```

### `bronze_ingest`
```text
table_checked table=orders source_count=1500 captured_count=1500 upsert_count=None deleted_keys_ignored=0
table_checked table=order_items source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=order_payments source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
table_checked table=order_reviews source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T08:16:14.883481+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "21b7d636-c559-53cd-be43-5fe5c2b6c5ce", "run_id": "49992c73-16ca-47e3-bb1e-503044b03796", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23448577, "source_scn": 23452294, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 1503, "state_rows": 1603899, "seconds": 294.554}
Bronze [OK] batch_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=21b7d636-c559-53cd-be43-5fe5c2b6c5ce mode=INCREMENTAL delta_rows=1503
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
Silver begin [OK] run_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce mode=INCREMENTAL
```

### `silver_audit`
```text
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=406539
[order_payments_silver_audit] Audit silver order_payments [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=329363
[order_reviews_silver_audit] Audit silver order_reviews [OK]: đầu vào=1, chấp nhận=1, cách ly=0 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=213453
[orders_silver_audit] 2 of 2 FAIL 1 assert_silver_quarantine_contract ................................ [FAIL 1 in 5.68s]
[orders_silver_audit] AUDIT_FAILURE {"contract": "assert_silver_full_contract", "checks": []}
[orders_silver_audit] AUDIT_FAILURE {"contract": "assert_silver_quarantine_contract", "checks": [["orders_conservation_or_threshold", 1]]}
[orders_silver_audit] -> AirflowFailException: [ERROR_CODE=SILVER_THRESHOLD] [CATEGORY=data_quality] dbt test failed: 2 of 2 FAIL 1 assert_silver_quarantine_contract ................................ [FAIL 1 in 5.68s]; [ERROR]: in test assert_silver_quarantine_contract (tests/silver/assert_silver_quarantine_contract.sql);   Got 1 result, configured to fail if != 0
[orders_silver_audit] Run failure log: ghi FAILED (silver/SILVER_THRESHOLD, run_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce)
Các bảng Silver không có dòng đổi (4 bảng): NO_CHANGES (bỏ qua nhanh).
```
