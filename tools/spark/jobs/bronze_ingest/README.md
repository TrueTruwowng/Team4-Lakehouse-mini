# Bronze Oracle → Iceberg v6

PySpark đọc Full tại một SCN; incremental dùng Flashback Versions lấy PK đổi trong (S0,S1], INNER JOIN trạng thái AS OF SCN S1 rồi MERGE UPSERT vào cùng 8 bảng. Nguồn lab chỉ INSERT/UPDATE; không có logic DELETE hoặc soft-delete.

Metadata: `_batch_id`, `_source_scn`, `_ingested_at`. Counter: source_count/captured_count là phần thu của lượt; target_count là tổng trạng thái đích. Retry giữ SCN/schema và đầu vào snapshot S0. Batch không thay đổi giữ dữ liệu cũ.

Schema nullable additions của Full vẫn được kiểm soát; incremental dùng schema baseline. Bảng/layout v5 cần reset có chủ đích trước baseline v6, không tự đổi layout cũ tại chỗ.

[Full](../../../../docs/de/runbooks/full-load.md) · [incremental](../../../../docs/de/runbooks/incremental.md) · [recovery](../../../../docs/de/runbooks/recovery.md)
