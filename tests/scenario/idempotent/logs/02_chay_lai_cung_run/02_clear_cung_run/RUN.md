# 02_clear_cung_run

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__04_daily_after_main__20261210T045643`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 12:59:17
- **Hoàn thành (giờ VN): 2026-12-10 13:08:49**
- Thời lượng: 9m32s
- Tham số: `{}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 12:59:21 | 2026-12-10 12:59:43 | 0m21s |
| `bronze_ingest` | success | 2026-12-10 12:59:43 | 2026-12-10 13:01:14 | 1m31s |
| `bronze_audit` | success | 2026-12-10 13:01:15 | 2026-12-10 13:01:27 | 0m12s |
| `silver_begin` | success | 2026-12-10 13:01:28 | 2026-12-10 13:01:40 | 0m12s |
| `customers_silver_write` | success | 2026-12-10 13:01:41 | 2026-12-10 13:01:55 | 0m14s |
| `orders_silver_write` | success | 2026-12-10 13:01:56 | 2026-12-10 13:02:06 | 0m09s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 13:02:06 | 2026-12-10 13:02:19 | 0m12s |
| `sellers_silver_write` | success | 2026-12-10 13:02:19 | 2026-12-10 13:02:35 | 0m15s |
| `products_silver_write` | success | 2026-12-10 13:02:35 | 2026-12-10 13:02:46 | 0m10s |
| `order_reviews_silver_write` | success | 2026-12-10 13:02:47 | 2026-12-10 13:02:58 | 0m10s |
| `order_payments_silver_write` | success | 2026-12-10 13:02:59 | 2026-12-10 13:03:09 | 0m10s |
| `order_items_silver_write` | success | 2026-12-10 13:03:10 | 2026-12-10 13:03:19 | 0m08s |
| `silver_write_done` | success | 2026-12-10 13:03:20 | 2026-12-10 13:03:20 | 0m00s |
| `sellers_silver_audit` | success | 2026-12-10 13:03:21 | 2026-12-10 13:03:30 | 0m09s |
| `products_silver_audit` | success | 2026-12-10 13:03:31 | 2026-12-10 13:03:42 | 0m11s |
| `orders_silver_audit` | success | 2026-12-10 13:03:43 | 2026-12-10 13:03:53 | 0m09s |
| `order_items_silver_audit` | success | 2026-12-10 13:03:53 | 2026-12-10 13:04:05 | 0m12s |
| `order_payments_silver_audit` | success | 2026-12-10 13:04:06 | 2026-12-10 13:04:18 | 0m12s |
| `order_reviews_silver_audit` | success | 2026-12-10 13:04:19 | 2026-12-10 13:04:31 | 0m12s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 13:04:31 | 2026-12-10 13:04:42 | 0m11s |
| `customers_silver_audit` | success | 2026-12-10 13:04:43 | 2026-12-10 13:04:53 | 0m10s |
| `silver_audit_gate` | success | 2026-12-10 13:04:54 | 2026-12-10 13:04:54 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 13:04:54 | 2026-12-10 13:05:07 | 0m12s |
| `customers_silver_publish` | success | 2026-12-10 13:05:08 | 2026-12-10 13:05:19 | 0m11s |
| `sellers_silver_publish` | success | 2026-12-10 13:05:20 | 2026-12-10 13:05:29 | 0m09s |
| `products_silver_publish` | success | 2026-12-10 13:05:30 | 2026-12-10 13:05:41 | 0m10s |
| `orders_silver_publish` | success | 2026-12-10 13:05:42 | 2026-12-10 13:05:52 | 0m09s |
| `order_items_silver_publish` | success | 2026-12-10 13:05:53 | 2026-12-10 13:06:02 | 0m09s |
| `order_payments_silver_publish` | success | 2026-12-10 13:06:03 | 2026-12-10 13:06:16 | 0m12s |
| `order_reviews_silver_publish` | success | 2026-12-10 13:06:16 | 2026-12-10 13:06:28 | 0m11s |
| `silver_commit` | success | 2026-12-10 13:06:28 | 2026-12-10 13:06:41 | 0m13s |
| `gold_begin` | success | 2026-12-10 13:06:42 | 2026-12-10 13:06:54 | 0m11s |
| `gold_dims_write` | success | 2026-12-10 13:06:54 | 2026-12-10 13:07:08 | 0m13s |
| `gold_facts_write` | success | 2026-12-10 13:07:09 | 2026-12-10 13:07:19 | 0m10s |
| `gold_marts_write` | success | 2026-12-10 13:07:20 | 2026-12-10 13:07:29 | 0m09s |
| `gold_write_done` | success | 2026-12-10 13:07:31 | 2026-12-10 13:07:31 | 0m00s |
| `gold_marts_audit` | success | 2026-12-10 13:07:32 | 2026-12-10 13:07:42 | 0m09s |
| `gold_dims_audit` | success | 2026-12-10 13:07:42 | 2026-12-10 13:07:51 | 0m08s |
| `gold_facts_audit` | success | 2026-12-10 13:07:51 | 2026-12-10 13:08:01 | 0m10s |
| `gold_audit_gate` | success | 2026-12-10 13:08:02 | 2026-12-10 13:08:03 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 13:08:03 | 2026-12-10 13:08:15 | 0m12s |
| `gold_facts_publish` | success | 2026-12-10 13:08:15 | 2026-12-10 13:08:25 | 0m09s |
| `gold_marts_publish` | success | 2026-12-10 13:08:26 | 2026-12-10 13:08:37 | 0m11s |
| `gold_commit` | success | 2026-12-10 13:08:38 | 2026-12-10 13:08:49 | 0m11s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
{"at": "2026-12-10T06:01:01.463417+00:00", "job": "olist_oracle_bronze", "event": "already_completed", "batch_id": "6cbbab21-363a-54b2-87b0-4d4be361bd01"}
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=6cbbab21-363a-54b2-87b0-4d4be361bd01 mode=INCREMENTAL delta_rows=971561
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
Silver begin [ALREADY_DONE]: batch=None scn_floor=None source_scn=None, số dòng thay đổi theo bảng (delta)=None
```

### `silver_audit`
```text
Các bảng Silver còn lại (8 bảng): ALREADY_DONE (cùng UUID đã commit).
```

### `gold_begin`
```text
Gold begin [ALREADY_DONE]: silver_run_id=None source_scn=None
```

### `gold_audit`
```text
[gold_dims_audit] Done. Returned value was: {'run_id': '6cbbab21-363a-54b2-87b0-4d4be361bd01', 'layer': 'gold', 'step': 'audit', 'table': 'dims', 'status': 'ALREADY_DONE', 'error': None}
[gold_facts_audit] Done. Returned value was: {'run_id': '6cbbab21-363a-54b2-87b0-4d4be361bd01', 'layer': 'gold', 'step': 'audit', 'table': 'facts', 'status': 'ALREADY_DONE', 'error': None}
[gold_marts_audit] Done. Returned value was: {'run_id': '6cbbab21-363a-54b2-87b0-4d4be361bd01', 'layer': 'gold', 'step': 'audit', 'table': 'marts', 'status': 'ALREADY_DONE', 'error': None}
```
