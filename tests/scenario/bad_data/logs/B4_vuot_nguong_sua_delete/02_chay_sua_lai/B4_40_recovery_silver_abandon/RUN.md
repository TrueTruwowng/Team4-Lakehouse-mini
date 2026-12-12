# B4_40_recovery_silver_abandon

- DAG: `olist_recovery`
- run_id: `manual__B4_40_recovery_silver_abandon__20261210T150711`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 22:07:16
- **Hoàn thành (giờ VN): 2026-12-10 22:08:05**
- Thời lượng: 0m49s
- Tham số: `{"action": "silver_abandon", "target_id": "fba5cfc4-0e07-568d-b381-c6ecaa91d611", "confirm_writer_stopped": true, "reason": "Kich ban B4 da xoa 1200 don sai o Oracle"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 22:07:16 | 2026-12-10 22:07:27 | 0m10s |
| `bronze_abandon_batch` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `diagnose_only` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `recover_state` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 22:07:26 | 2026-12-10 22:07:26 | 0m00s |
| `silver_abandon` | success | 2026-12-10 22:07:27 | 2026-12-10 22:07:34 | 0m06s |
| `finalize_recovery` | success | 2026-12-10 22:07:35 | 2026-12-10 22:08:05 | 0m29s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 0
1. [SILVER] action=silver_abandon target_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611 confirm_writer_stopped=True — Run silver fba5cfc4-0e07-568d-b381-c6ecaa91d611 lỗi trước publish (phase=WRITE, status=RUNNING). Dùng silver_abandon để đánh DEAD quarantine và mở chặn (lượt sau chạy tích lũy không cần Full).
Done. Returned value was: silver_abandon
```

### `silver_abandon`
```text
run_dbt.py silver abandon --run-id fba5cfc4-0e07-568d-b381-c6ecaa91d611 --confirm-writer-stopped
Done. Returned value was: {'action': 'silver_abandon', 'target_id': 'fba5cfc4-0e07-568d-b381-c6ecaa91d611', 'status': 'OK', 'result': {'run_id': 'fba5cfc4-0e07-568d-b381-c6ecaa91d611', 'layer': 'silver', 'step': 'abandon', 'table': None, 'status': 'OK', 'error': None, 'run_status': 'ABANDONED', 'next_action': 'Chạy lượt mới (tích lũy theo _source_scn, không cần Full).'}}
```

### `finalize_recovery`
```text
Run failure log: ghi ABANDONED (silver/SILVER_ABANDONED, run_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611)
Recovery finalized: action=silver_abandon target_id=fba5cfc4-0e07-568d-b381-c6ecaa91d611
Done. Returned value was: {'action': 'silver_abandon', 'target_id': 'fba5cfc4-0e07-568d-b381-c6ecaa91d611', 'recorded': True}
```
