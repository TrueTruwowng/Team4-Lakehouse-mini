# B3_30_recovery_diagnose

- DAG: `olist_recovery`
- run_id: `manual__B3_30_recovery_diagnose__20261210T082733`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 15:27:39
- **Hoàn thành (giờ VN): 2026-12-10 15:27:48**
- Thời lượng: 0m09s
- Tham số: `{"action": "diagnose"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 15:27:41 | 2026-12-10 15:27:45 | 0m04s |
| `bronze_abandon_batch` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `recover_state` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `silver_abandon` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 15:27:45 | 2026-12-10 15:27:45 | 0m00s |
| `diagnose_only` | success | 2026-12-10 15:27:46 | 2026-12-10 15:27:46 | 0m00s |
| `finalize_recovery` | success | 2026-12-10 15:27:47 | 2026-12-10 15:27:47 | 0m00s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 0
1. [SILVER] action=silver_abandon target_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce confirm_writer_stopped=True — Run silver 21b7d636-c559-53cd-be43-5fe5c2b6c5ce lỗi trước publish (phase=WRITE, status=RUNNING). Dùng silver_abandon để đánh DEAD quarantine và mở chặn (lượt sau chạy tích lũy không cần Full).
Done. Returned value was: diagnose_only
```

### `finalize_recovery`
```text
Done. Returned value was: {'action': 'diagnose', 'recorded': False, 'healthy': False}
```
