# B5_37_recovery_bronze_abandon

- DAG: `olist_recovery`
- run_id: `manual__B5_37_recovery_bronze_abandon__20261211T010723`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-11 08:07:28
- **Hoàn thành (giờ VN): 2026-12-11 08:08:39**
- Thời lượng: 1m11s
- Tham số: `{"action": "bronze_abandon_batch", "target_id": "737a5d82-a243-5194-b1d0-c08dbcb681d6", "confirm_writer_stopped": true, "reason": "Dong batch Bronze bi ngat qua dem de chay lai B5 sach"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-11 08:07:28 | 2026-12-11 08:07:40 | 0m11s |
| `bronze_recover_writer` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `diagnose_only` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `gold_abandon` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `quarantine_reject` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `recover_state` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `silver_abandon` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-11 08:07:40 | 2026-12-11 08:07:40 | 0m00s |
| `bronze_abandon_batch` | success | 2026-12-11 08:07:40 | 2026-12-11 08:08:05 | 0m24s |
| `finalize_recovery` | success | 2026-12-11 08:08:06 | 2026-12-11 08:08:39 | 0m33s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 1
1. [BRONZE] action=bronze_retry_batch target_id=737a5d82-a243-5194-b1d0-c08dbcb681d6 confirm_writer_stopped=False — Batch Bronze 737a5d82-a243-5194-b1d0-c08dbcb681d6 đang FAILED (lỗi=INTERRUPTED). Dùng bronze_retry_batch nếu lỗi hạ tầng tạm thời, hoặc bronze_abandon_batch nếu đã sửa nguồn Oracle.
Done. Returned value was: bronze_abandon_batch
```

### `bronze_abandon_batch`
```text
{"at": "2026-12-11T01:08:04.181436+00:00", "job": "olist_oracle_bronze", "event": "batch_abandoned", "batch_id": "737a5d82-a243-5194-b1d0-c08dbcb681d6", "status": "ABANDONED", "already_abandoned": false, "rolled_back_tables": [{"table": "orders", "from_snapshot": 5447790137843177018, "to_snapshot": 4943833527274290002}]}
Done. Returned value was: {'action': 'bronze_abandon_batch', 'target_id': '737a5d82-a243-5194-b1d0-c08dbcb681d6', 'status': 'OK', 'result': {'exit_code': 0, 'seconds': 24.1, 'action': 'success', 'category': 'ok', 'code': 'OK'}}
```

### `finalize_recovery`
```text
Run failure log: ghi ABANDONED (bronze/BRONZE_ABANDONED, run_id=737a5d82-a243-5194-b1d0-c08dbcb681d6)
Recovery finalized: action=bronze_abandon_batch target_id=737a5d82-a243-5194-b1d0-c08dbcb681d6
Done. Returned value was: {'action': 'bronze_abandon_batch', 'target_id': '737a5d82-a243-5194-b1d0-c08dbcb681d6', 'recorded': True}
```
