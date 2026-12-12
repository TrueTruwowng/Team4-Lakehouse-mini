# B4_20_daily_vuot_nguong_del

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B4_20_daily_vuot_nguong_del__20261210T145417`
- Trạng thái: **failed**
- Bắt đầu (giờ VN): 2026-12-10 21:54:22
- **Hoàn thành (giờ VN): 2026-12-10 22:05:04**
- Thời lượng: 10m41s
- Tham số: `{"mode": "daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 21:54:24 | 2026-12-10 21:55:34 | 1m09s |
| `bronze_ingest` | success | 2026-12-10 21:55:34 | 2026-12-10 22:00:30 | 4m56s |
| `bronze_audit` | success | 2026-12-10 22:00:32 | 2026-12-10 22:00:50 | 0m17s |
| `silver_begin` | success | 2026-12-10 22:00:51 | 2026-12-10 22:01:21 | 0m30s |
| `customers_silver_write` | success | 2026-12-10 22:01:22 | 2026-12-10 22:01:24 | 0m01s |
| `orders_silver_write` | success | 2026-12-10 22:01:25 | 2026-12-10 22:02:11 | 0m45s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 22:02:12 | 2026-12-10 22:02:14 | 0m02s |
| `products_silver_write` | success | 2026-12-10 22:02:14 | 2026-12-10 22:02:16 | 0m02s |
| `sellers_silver_write` | success | 2026-12-10 22:02:17 | 2026-12-10 22:02:19 | 0m02s |
| `order_payments_silver_write` | success | 2026-12-10 22:02:19 | 2026-12-10 22:02:21 | 0m01s |
| `order_items_silver_write` | success | 2026-12-10 22:02:22 | 2026-12-10 22:02:25 | 0m03s |
| `order_reviews_silver_write` | success | 2026-12-10 22:02:26 | 2026-12-10 22:02:29 | 0m02s |
| `silver_write_done` | success | 2026-12-10 22:02:30 | 2026-12-10 22:02:30 | 0m00s |
| `order_items_silver_audit` | success | 2026-12-10 22:02:31 | 2026-12-10 22:02:32 | 0m01s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 22:02:33 | 2026-12-10 22:02:35 | 0m02s |
| `customers_silver_audit` | success | 2026-12-10 22:02:36 | 2026-12-10 22:02:38 | 0m02s |
| `sellers_silver_audit` | success | 2026-12-10 22:02:39 | 2026-12-10 22:02:41 | 0m02s |
| `products_silver_audit` | success | 2026-12-10 22:02:42 | 2026-12-10 22:02:44 | 0m01s |
| `orders_silver_audit` | failed | 2026-12-10 22:02:45 | 2026-12-10 22:04:22 | 1m36s |
| `silver_audit_gate` | upstream_failed | 2026-12-10 22:04:46 | 2026-12-10 22:04:46 | 0m00s |
| `order_payments_silver_audit` | success | 2026-12-10 22:04:46 | 2026-12-10 22:04:47 | 0m01s |
| `product_category_name_translation_silver_publish` | upstream_failed | 2026-12-10 22:04:46 | 2026-12-10 22:04:46 | 0m00s |
| `customers_silver_publish` | upstream_failed | 2026-12-10 22:04:47 | 2026-12-10 22:04:47 | 0m00s |
| `sellers_silver_publish` | upstream_failed | 2026-12-10 22:04:48 | 2026-12-10 22:04:48 | 0m00s |
| `order_reviews_silver_audit` | success | 2026-12-10 22:04:48 | 2026-12-10 22:04:50 | 0m01s |
| `products_silver_publish` | upstream_failed | 2026-12-10 22:04:48 | 2026-12-10 22:04:48 | 0m00s |
| `orders_silver_publish` | upstream_failed | 2026-12-10 22:04:49 | 2026-12-10 22:04:49 | 0m00s |
| `order_items_silver_publish` | upstream_failed | 2026-12-10 22:04:50 | 2026-12-10 22:04:50 | 0m00s |
| `order_payments_silver_publish` | upstream_failed | 2026-12-10 22:04:50 | 2026-12-10 22:04:50 | 0m00s |
| `order_reviews_silver_publish` | upstream_failed | 2026-12-10 22:04:51 | 2026-12-10 22:04:51 | 0m00s |
| `silver_commit` | upstream_failed | 2026-12-10 22:04:53 | 2026-12-10 22:04:53 | 0m00s |
| `gold_begin` | upstream_failed | 2026-12-10 22:04:54 | 2026-12-10 22:04:54 | 0m00s |
| `gold_dims_write` | upstream_failed | 2026-12-10 22:04:55 | 2026-12-10 22:04:55 | 0m00s |
| `gold_facts_write` | upstream_failed | 2026-12-10 22:04:56 | 2026-12-10 22:04:56 | 0m00s |
| `gold_marts_write` | upstream_failed | 2026-12-10 22:04:57 | 2026-12-10 22:04:57 | 0m00s |
| `gold_write_done` | upstream_failed | 2026-12-10 22:04:58 | 2026-12-10 22:04:58 | 0m00s |
| `gold_dims_audit` | upstream_failed | 2026-12-10 22:04:59 | 2026-12-10 22:04:59 | 0m00s |
| `gold_facts_audit` | upstream_failed | 2026-12-10 22:04:59 | 2026-12-10 22:04:59 | 0m00s |
| `gold_marts_audit` | upstream_failed | 2026-12-10 22:04:59 | 2026-12-10 22:04:59 | 0m00s |
| `gold_audit_gate` | upstream_failed | 2026-12-10 22:05:00 | 2026-12-10 22:05:00 | 0m00s |
| `gold_dims_publish` | upstream_failed | 2026-12-10 22:05:00 | 2026-12-10 22:05:00 | 0m00s |
| `gold_facts_publish` | upstream_failed | 2026-12-10 22:05:01 | 2026-12-10 22:05:01 | 0m00s |
| `gold_marts_publish` | upstream_failed | 2026-12-10 22:05:01 | 2026-12-10 22:05:01 | 0m00s |
| `gold_commit` | upstream_failed | 2026-12-10 22:05:03 | 2026-12-10 22:05:03 | 0m00s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): fba5cfc4-0e07-568d-b381-c6ecaa91d611
```

### `bronze_ingest`
```text
table_checked table=orders source_count=1201 captured_count=1201 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T15:00:04.333555+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "fba5cfc4-0e07-568d-b381-c6ecaa91d611", "run_id": "16500880-1a0a-409b-b0e1-1de2eb1c1699", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 23454530, "source_scn": 24464172, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 1201, "state_rows": 1605100, "seconds": 237.507}
Bronze [OK] batch_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611 mode=INCREMENTAL
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=fba5cfc4-0e07-568d-b381-c6ecaa91d611 mode=INCREMENTAL delta_rows=1201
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
Silver begin [OK] run_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611 mode=INCREMENTAL
```

### `silver_audit`
```text
[orders_silver_audit] 2 of 2 FAIL 1 assert_silver_quarantine_contract ................................ [FAIL 1 in 6.76s]
[orders_silver_audit] AUDIT_FAILURE {"contract": "assert_silver_full_contract", "checks": []}
[orders_silver_audit] AUDIT_FAILURE {"contract": "assert_silver_quarantine_contract", "checks": [["orders_conservation_or_threshold", 1]]}
[orders_silver_audit] -> AirflowFailException: [ERROR_CODE=SILVER_THRESHOLD] [CATEGORY=data_quality] dbt test failed: 2 of 2 FAIL 1 assert_silver_quarantine_contract ................................ [FAIL 1 in 6.76s]; [ERROR]: in test assert_silver_quarantine_contract (tests/silver/assert_silver_quarantine_contract.sql);   Got 1 result, configured to fail if != 0
[orders_silver_audit] Run failure log: ghi FAILED (silver/SILVER_THRESHOLD, run_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611)
Các bảng Silver không có dòng đổi (7 bảng): NO_CHANGES (bỏ qua nhanh).
```
