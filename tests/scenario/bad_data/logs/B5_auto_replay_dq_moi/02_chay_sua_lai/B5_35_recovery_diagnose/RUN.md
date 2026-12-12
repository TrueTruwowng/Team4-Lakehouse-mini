# B5_35_recovery_diagnose

- DAG: `olist_recovery`
- run_id: `manual__B5_35_recovery_diagnose__20261211T010224`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-11 08:02:29
- **Hoàn thành (giờ VN): 2026-12-11 08:02:53**
- Thời lượng: 0m24s
- Tham số: `{"action": "diagnose"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-11 08:02:29 | 2026-12-11 08:02:39 | 0m10s |
| `bronze_abandon_batch` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `gold_abandon` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `recover_state` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `silver_abandon` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-11 08:02:39 | 2026-12-11 08:02:39 | 0m00s |
| `diagnose_only` | success | 2026-12-11 08:02:40 | 2026-12-11 08:02:41 | 0m00s |
| `finalize_recovery` | success | 2026-12-11 08:02:42 | 2026-12-11 08:02:53 | 0m11s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 1 | failed/pending/invalid batches: 1
1. [BRONZE] action=bronze_recover_writer target_id=2fab24ae-b581-4cbf-aa1c-e929d677f2cf confirm_writer_stopped=True — Run Bronze 2fab24ae-b581-4cbf-aa1c-e929d677f2cf (batch=737a5d82-a243-5194-b1d0-c08dbcb681d6) đang ở status=RUNNING, recovery_required=True.
2. [BRONZE] action=bronze_retry_batch target_id=737a5d82-a243-5194-b1d0-c08dbcb681d6 confirm_writer_stopped=False — Batch Bronze 737a5d82-a243-5194-b1d0-c08dbcb681d6 đang RUNNING (lỗi=INFRA). Dùng bronze_retry_batch nếu lỗi hạ tầng tạm thời, hoặc bronze_abandon_batch nếu đã sửa nguồn Oracle.
Done. Returned value was: diagnose_only
```

### `finalize_recovery`
```text
Done. Returned value was: {'action': 'diagnose', 'recorded': False, 'healthy': False}
```
