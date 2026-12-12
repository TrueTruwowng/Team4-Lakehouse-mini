# B1_20_daily_bronze_loi

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__B1_20_daily_bronze_loi__20261210T062319`
- Trạng thái: **failed**
- Bắt đầu (giờ VN): 2026-12-10 13:23:25
- **Hoàn thành (giờ VN): 2026-12-10 13:27:16**
- Thời lượng: 3m51s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 13:23:26 | 2026-12-10 13:23:27 | 0m00s |
| `bronze_ingest` | failed | 2026-12-10 13:23:28 | 2026-12-10 13:26:24 | 2m55s |
| `bronze_audit` | upstream_failed | 2026-12-10 13:26:50 | 2026-12-10 13:26:50 | 0m00s |
| `silver_begin` | upstream_failed | 2026-12-10 13:26:51 | 2026-12-10 13:26:51 | 0m00s |
| `customers_silver_write` | upstream_failed | 2026-12-10 13:26:53 | 2026-12-10 13:26:53 | 0m00s |
| `product_category_name_translation_silver_write` | upstream_failed | 2026-12-10 13:26:53 | 2026-12-10 13:26:53 | 0m00s |
| `sellers_silver_write` | upstream_failed | 2026-12-10 13:26:53 | 2026-12-10 13:26:53 | 0m00s |
| `order_items_silver_write` | upstream_failed | 2026-12-10 13:26:54 | 2026-12-10 13:26:54 | 0m00s |
| `orders_silver_write` | upstream_failed | 2026-12-10 13:26:54 | 2026-12-10 13:26:54 | 0m00s |
| `products_silver_write` | upstream_failed | 2026-12-10 13:26:54 | 2026-12-10 13:26:54 | 0m00s |
| `order_payments_silver_write` | upstream_failed | 2026-12-10 13:26:55 | 2026-12-10 13:26:55 | 0m00s |
| `order_reviews_silver_write` | upstream_failed | 2026-12-10 13:26:55 | 2026-12-10 13:26:55 | 0m00s |
| `silver_write_done` | upstream_failed | 2026-12-10 13:26:55 | 2026-12-10 13:26:55 | 0m00s |
| `customers_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `order_items_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `order_payments_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `order_reviews_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `orders_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `product_category_name_translation_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `products_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `sellers_silver_audit` | upstream_failed | 2026-12-10 13:26:56 | 2026-12-10 13:26:56 | 0m00s |
| `silver_audit_gate` | upstream_failed | 2026-12-10 13:26:57 | 2026-12-10 13:26:57 | 0m00s |
| `product_category_name_translation_silver_publish` | upstream_failed | 2026-12-10 13:26:58 | 2026-12-10 13:26:58 | 0m00s |
| `customers_silver_publish` | upstream_failed | 2026-12-10 13:26:59 | 2026-12-10 13:26:59 | 0m00s |
| `sellers_silver_publish` | upstream_failed | 2026-12-10 13:27:00 | 2026-12-10 13:27:00 | 0m00s |
| `products_silver_publish` | upstream_failed | 2026-12-10 13:27:01 | 2026-12-10 13:27:01 | 0m00s |
| `orders_silver_publish` | upstream_failed | 2026-12-10 13:27:02 | 2026-12-10 13:27:02 | 0m00s |
| `order_items_silver_publish` | upstream_failed | 2026-12-10 13:27:03 | 2026-12-10 13:27:03 | 0m00s |
| `order_payments_silver_publish` | upstream_failed | 2026-12-10 13:27:04 | 2026-12-10 13:27:04 | 0m00s |
| `order_reviews_silver_publish` | upstream_failed | 2026-12-10 13:27:05 | 2026-12-10 13:27:05 | 0m00s |
| `silver_commit` | upstream_failed | 2026-12-10 13:27:06 | 2026-12-10 13:27:06 | 0m00s |
| `gold_begin` | upstream_failed | 2026-12-10 13:27:06 | 2026-12-10 13:27:06 | 0m00s |
| `gold_dims_write` | upstream_failed | 2026-12-10 13:27:07 | 2026-12-10 13:27:07 | 0m00s |
| `gold_facts_write` | upstream_failed | 2026-12-10 13:27:08 | 2026-12-10 13:27:08 | 0m00s |
| `gold_marts_write` | upstream_failed | 2026-12-10 13:27:09 | 2026-12-10 13:27:09 | 0m00s |
| `gold_write_done` | upstream_failed | 2026-12-10 13:27:10 | 2026-12-10 13:27:10 | 0m00s |
| `gold_dims_audit` | upstream_failed | 2026-12-10 13:27:11 | 2026-12-10 13:27:11 | 0m00s |
| `gold_facts_audit` | upstream_failed | 2026-12-10 13:27:11 | 2026-12-10 13:27:11 | 0m00s |
| `gold_marts_audit` | upstream_failed | 2026-12-10 13:27:11 | 2026-12-10 13:27:11 | 0m00s |
| `gold_audit_gate` | upstream_failed | 2026-12-10 13:27:12 | 2026-12-10 13:27:12 | 0m00s |
| `gold_dims_publish` | upstream_failed | 2026-12-10 13:27:13 | 2026-12-10 13:27:13 | 0m00s |
| `gold_facts_publish` | upstream_failed | 2026-12-10 13:27:14 | 2026-12-10 13:27:14 | 0m00s |
| `gold_marts_publish` | upstream_failed | 2026-12-10 13:27:15 | 2026-12-10 13:27:15 | 0m00s |
| `gold_commit` | upstream_failed | 2026-12-10 13:27:16 | 2026-12-10 13:27:16 | 0m00s |

## Dòng log kiểm chứng chính

### `guard`
```text
UUID của run (Bronze batch_id = Silver/Gold run_id): fd885b1c-eb5c-5cae-8775-e20abf62277f
```

### `bronze_ingest`
```text
table_checked table=customers source_count=1 captured_count=1 upsert_count=None deleted_keys_ignored=0
{"at": "2026-12-10T06:26:22.561354+00:00", "job": "olist_oracle_bronze", "event": "schema_error_row", "batch_id": "fd885b1c-eb5c-5cae-8775-e20abf62277f", "run_id": "fce79d01-7edd-4338-9b3b-92e279369d1d", "table": "orders", "row_index": 1, "record_pk": {"order_id": "S3B-O1-ts1500"}, "schema_errors": ["TIMESTAMP_OUT_OF_SCHEMA_RANGE:order_purchase_timestamp", "TIMESTAMP_OUT_OF_SCHEMA_RANGE:order_estimated_delivery_date"], "row": {"order_id": "S3B-O1-ts1500", "customer_id": "S3B-K1-ok", "order_status": "created", "order_purchase_timestamp": "1500-01-10 00:00:00", "order_approved_at": null, "order_delivered_carrier_date": null, "order_delivered_customer_date": null, "order_estimated_delivery_date": "1500-02-10 00:00:00"}}
{"at": "2026-12-10T06:26:22.561454+00:00", "job": "olist_oracle_bronze", "event": "schema_errors_summary", "batch_id": "fd885b1c-eb5c-5cae-8775-e20abf62277f", "run_id": "fce79d01-7edd-4338-9b3b-92e279369d1d", "table": "orders", "total_error_rows": 1, "logged_rows": 1, "truncated": false}
{"at": "2026-12-10T06:26:22.577634+00:00", "job": "olist_oracle_bronze", "event": "job_failed", "batch_id": "fd885b1c-eb5c-5cae-8775-e20abf62277f", "run_id": "fce79d01-7edd-4338-9b3b-92e279369d1d", "table": "orders", "phase_unknown": false, "error": {"code": "BRONZE_SCHEMA_ERROR", "message": "Phát hiện 1 dòng lỗi schema/định dạng khi ingest bảng orders (đã ghi 1 dòng vào log)."}}
-> AirflowFailException: [ERROR_CODE=BRONZE_SCHEMA_ERROR] [CATEGORY=schema] Phát hiện 1 dòng lỗi schema/định dạng khi ingest bảng orders (đã ghi 1 dòng vào log).
Run failure log: ghi FAILED (bronze/BRONZE_SCHEMA_ERROR, run_id=fd885b1c-eb5c-5cae-8775-e20abf62277f)
```
