# B3_40_recovery_silver_abandon

- DAG: `olist_recovery`
- run_id: `manual__B3_40_recovery_silver_abandon__20261210T082953`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 15:29:58
- **Hoàn thành (giờ VN): 2026-12-10 15:31:03**
- Thời lượng: 1m04s
- Tham số: `{"action": "silver_abandon", "target_id": "21b7d636-c559-53cd-be43-5fe5c2b6c5ce", "confirm_writer_stopped": true, "reason": "Da sua 1500 don S3B-T tren Oracle; abandon run Silver vuot nguong de chay tiep daily khong can Full"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 15:29:58 | 2026-12-10 15:29:59 | 0m01s |
| `bronze_abandon_batch` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `diagnose_only` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `recover_state` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 15:29:59 | 2026-12-10 15:29:59 | 0m00s |
| `silver_abandon` | success | 2026-12-10 15:30:00 | 2026-12-10 15:30:30 | 0m30s |
| `finalize_recovery` | success | 2026-12-10 15:30:31 | 2026-12-10 15:31:02 | 0m30s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 0
1. [SILVER] action=silver_abandon target_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce confirm_writer_stopped=True — Run silver 21b7d636-c559-53cd-be43-5fe5c2b6c5ce lỗi trước publish (phase=WRITE, status=RUNNING). Dùng silver_abandon để đánh DEAD quarantine và mở chặn (lượt sau chạy tích lũy không cần Full).
Done. Returned value was: silver_abandon
```

### `silver_abandon`
```text
run_dbt.py silver abandon --run-id 21b7d636-c559-53cd-be43-5fe5c2b6c5ce --confirm-writer-stopped
Done. Returned value was: {'action': 'silver_abandon', 'target_id': '21b7d636-c559-53cd-be43-5fe5c2b6c5ce', 'status': 'OK', 'result': {'run_id': '21b7d636-c559-53cd-be43-5fe5c2b6c5ce', 'layer': 'silver', 'step': 'abandon', 'table': None, 'status': 'OK', 'error': None, 'run_status': 'ABANDONED', 'next_action': 'Chạy lượt mới (tích lũy theo _source_scn, không cần Full).'}}
```

### `finalize_recovery`
```text
Run failure log: ghi ABANDONED (silver/SILVER_ABANDONED, run_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce)
Recovery finalized: action=silver_abandon target_id=21b7d636-c559-53cd-be43-5fe5c2b6c5ce
Done. Returned value was: {'action': 'silver_abandon', 'target_id': '21b7d636-c559-53cd-be43-5fe5c2b6c5ce', 'recorded': True}
```
