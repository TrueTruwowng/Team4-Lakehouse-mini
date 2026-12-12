# B1_40_recovery_bronze_abandon

- DAG: `olist_recovery`
- run_id: `manual__B1_40_recovery_bronze_abandon__20261210T062939`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 13:29:44
- **Hoàn thành (giờ VN): 2026-12-10 13:31:09**
- Thời lượng: 1m24s
- Tham số: `{"action":"bronze_abandon_batch","target_id":"fd885b1c-eb5c-5cae-8775-e20abf62277f","confirm_writer_stopped":true,"reason":"Da sua ngay 1500 cua don S3B-O1-ts1500 tren Oracle; bo batch Bronze loi schema"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 13:29:44 | 2026-12-10 13:29:46 | 0m01s |
| `bronze_recover_writer` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `diagnose_only` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `recover_state` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `silver_abandon` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 13:29:46 | 2026-12-10 13:29:46 | 0m00s |
| `bronze_abandon_batch` | success | 2026-12-10 13:29:46 | 2026-12-10 13:30:34 | 0m47s |
| `finalize_recovery` | success | 2026-12-10 13:30:34 | 2026-12-10 13:31:08 | 0m34s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 1
1. [BRONZE] action=bronze_abandon_batch target_id=fd885b1c-eb5c-5cae-8775-e20abf62277f confirm_writer_stopped=True — Batch Bronze fd885b1c-eb5c-5cae-8775-e20abf62277f đang FAILED (lỗi=BRONZE_SCHEMA_ERROR). Sửa dữ liệu nguồn trên Oracle rồi chạy bronze_abandon_batch (tự trả các bảng ghi dở về S0).
Done. Returned value was: bronze_abandon_batch
```

### `bronze_abandon_batch`
```text
{"at": "2026-12-10T06:30:33.109890+00:00", "job": "olist_oracle_bronze", "event": "batch_abandoned", "batch_id": "fd885b1c-eb5c-5cae-8775-e20abf62277f", "status": "ABANDONED", "already_abandoned": false, "rolled_back_tables": [{"table": "customers", "from_snapshot": 3713002650589685134, "to_snapshot": 6687684796566874891}]}
Done. Returned value was: {'action': 'bronze_abandon_batch', 'target_id': 'fd885b1c-eb5c-5cae-8775-e20abf62277f', 'status': 'OK', 'result': {'exit_code': 0, 'seconds': 45.2, 'action': 'success', 'category': 'ok', 'code': 'OK'}}
```

### `finalize_recovery`
```text
Run failure log: ghi ABANDONED (bronze/BRONZE_ABANDONED, run_id=fd885b1c-eb5c-5cae-8775-e20abf62277f)
Recovery finalized: action=bronze_abandon_batch target_id=fd885b1c-eb5c-5cae-8775-e20abf62277f
Done. Returned value was: {'action': 'bronze_abandon_batch', 'target_id': 'fd885b1c-eb5c-5cae-8775-e20abf62277f', 'recorded': True}
```
