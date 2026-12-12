# 00b_recovery_gold_abandon

- DAG: `olist_recovery`
- run_id: `manual__00b_recovery_gold_abandon__20261210T040922`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 11:09:50
- **Hoàn thành (giờ VN): 2026-12-10 11:11:21**
- Thời lượng: 1m31s
- Tham số: `{}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 11:10:48 | 2026-12-10 11:10:50 | 0m01s |
| `bronze_abandon_batch` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `diagnose_only` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `recover_state` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `silver_abandon` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 11:10:50 | 2026-12-10 11:10:50 | 0m00s |
| `gold_abandon` | success | 2026-12-10 11:10:50 | 2026-12-10 11:10:57 | 0m06s |
| `finalize_recovery` | success | 2026-12-10 11:10:58 | 2026-12-10 11:11:21 | 0m22s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 0
1. [GOLD] action=gold_abandon target_id=c80191e3-3a8e-5761-af2d-53cb7182da34 confirm_writer_stopped=True — Run gold c80191e3-3a8e-5761-af2d-53cb7182da34 lỗi trước publish (phase=WRITE, status=FAILED). Dùng gold_abandon để đánh DEAD quarantine và mở chặn (lượt sau chạy tích lũy không cần Full).
Done. Returned value was: gold_abandon
```

### `gold_abandon`
```text
run_dbt.py gold abandon --run-id c80191e3-3a8e-5761-af2d-53cb7182da34 --confirm-writer-stopped
Done. Returned value was: {'action': 'gold_abandon', 'target_id': 'c80191e3-3a8e-5761-af2d-53cb7182da34', 'status': 'OK', 'result': {'run_id': 'c80191e3-3a8e-5761-af2d-53cb7182da34', 'layer': 'gold', 'step': 'abandon', 'table': None, 'status': 'OK', 'error': None, 'run_status': 'ABANDONED', 'next_action': 'Chạy lượt mới (tích lũy theo _source_scn, không cần Full).'}}
```

### `finalize_recovery`
```text
Run failure log: ghi ABANDONED (gold/GOLD_ABANDONED, run_id=c80191e3-3a8e-5761-af2d-53cb7182da34)
Recovery finalized: action=gold_abandon target_id=c80191e3-3a8e-5761-af2d-53cb7182da34
Done. Returned value was: {'action': 'gold_abandon', 'target_id': 'c80191e3-3a8e-5761-af2d-53cb7182da34', 'recorded': True}
```
