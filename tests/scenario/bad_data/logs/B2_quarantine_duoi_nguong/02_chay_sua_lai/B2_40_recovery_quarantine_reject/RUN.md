# B2_40_recovery_quarantine_reject

- DAG: `olist_recovery`
- run_id: `manual__B2_40_recovery_quarantine_reject__20261210T080634`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 15:06:43
- **Hoàn thành (giờ VN): 2026-12-10 15:07:27**
- Thời lượng: 0m44s
- Tham số: `{"action": "quarantine_reject", "target_id": "c429f25b-122a-5fdd-9481-06cee4871427", "table_names": ["orders"], "record_pks": ["{\"order_id\":\"S3B-O3-future\"}"], "reason_code": "INVALID_DATE", "reason": "Don test S3B-O3-future ngay 2099 co y bo han qua quarantine_reject"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `validate_and_diagnose` | success | 2026-12-10 15:06:43 | 2026-12-10 15:06:44 | 0m01s |
| `bronze_abandon_batch` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `bronze_recover_writer` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `bronze_retry_batch` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `diagnose_only` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `gold_abandon` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `gold_resume_publish` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `recover_state` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `silver_abandon` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `silver_resume_publish` | skipped | 2026-12-10 15:06:44 | 2026-12-10 15:06:44 | 0m00s |
| `quarantine_reject` | success | 2026-12-10 15:06:45 | 2026-12-10 15:07:12 | 0m26s |
| `finalize_recovery` | success | 2026-12-10 15:07:14 | 2026-12-10 15:07:27 | 0m13s |

## Dòng log kiểm chứng chính

### `validate_and_diagnose`
```text
run_dbt.py silver status
run_dbt.py gold status
Bronze unresolved runs: 0 | failed/pending/invalid batches: 0
Done. Returned value was: quarantine_reject
```

### `quarantine_reject`
```text
Đã đánh REJECTED 1 dòng quarantine của run c429f25b-122a-5fdd-9481-06cee4871427: orders=1
Done. Returned value was: {'action': 'quarantine_reject', 'target_id': 'c429f25b-122a-5fdd-9481-06cee4871427', 'status': 'OK', 'rejected_rows': 1, 'rejected_by_table': {'orders': 1}, 'table_names': ['orders'], 'reason_code': 'INVALID_DATE', 'record_pks': 1}
```

### `finalize_recovery`
```text
Run failure log: ghi REJECTED (silver/QUARANTINE_REJECTED, run_id=c429f25b-122a-5fdd-9481-06cee4871427)
Recovery finalized: action=quarantine_reject target_id=c429f25b-122a-5fdd-9481-06cee4871427
Done. Returned value was: {'action': 'quarantine_reject', 'target_id': 'c429f25b-122a-5fdd-9481-06cee4871427', 'recorded': True}
```
