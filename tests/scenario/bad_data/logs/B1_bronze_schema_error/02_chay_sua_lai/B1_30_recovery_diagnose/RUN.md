# B1_30_recovery_diagnose

- DAG: `olist_recovery`
- run_id: `manual__B1_30_recovery_diagnose__20261210T062839`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 13:28:43
- **Hoàn thành (giờ VN): 2026-12-10 13:28:53**
- Thời lượng: 0m09s
- Tham số: `{"action":"diagnose"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 13:28:44 | 2026-12-10 13:28:49 | 0m05s |
| `bronze_abandon_batch` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `recover_state` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `silver_abandon` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 13:28:49 | 2026-12-10 13:28:49 | 0m00s |
| `diagnose_only` | success | 2026-12-10 13:28:50 | 2026-12-10 13:28:50 | 0m00s |
| `finalize_recovery` | success | 2026-12-10 13:28:52 | 2026-12-10 13:28:52 | 0m00s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 1
1. [BRONZE] action=bronze_abandon_batch target_id=fd885b1c-eb5c-5cae-8775-e20abf62277f confirm_writer_stopped=True — Batch Bronze fd885b1c-eb5c-5cae-8775-e20abf62277f đang FAILED (lỗi=BRONZE_SCHEMA_ERROR). Sửa dữ liệu nguồn trên Oracle rồi chạy bronze_abandon_batch (tự trả các bảng ghi dở về S0).
Done. Returned value was: diagnose_only
```

### `finalize_recovery`
```text
Done. Returned value was: {'action': 'diagnose', 'recorded': False, 'healthy': False}
```
