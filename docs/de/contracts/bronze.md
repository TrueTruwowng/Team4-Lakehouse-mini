# Bronze — olist-v6-upsert-only

| Nội dung | Quy tắc |
| --- | --- |
| Nguồn | Oracle OLIST, 8 bảng; giả định chỉ INSERT/UPDATE, không xây xử lý DELETE. |
| Full | Đọc toàn bộ tại một SCN, ghi lại trạng thái 8 bảng. |
| Incremental | Lấy PK đổi trong (S0,S1], đọc trạng thái AS OF SCN S1, MERGE UPSERT theo PK. |
| Đích | iceberg.bronze_olist.*, current-state chưa partition; giữ snapshot lịch sử. |
| Metadata | _batch_id STRING, _source_scn DECIMAL(20,0), _ingested_at TIMESTAMP; không có is_deleted. |
| Counter | source_count=captured_count là đầu vào của lượt; target_count là tổng trạng thái sau ghi. |
| Chất lượng | Payload, PK, required, FK và metadata; đủ 8 bảng mới công bố. |
| Retry | Cùng SCN/schema/input snapshot; không nhân đôi; không công bố thiếu bảng. |
| Schema | Full cho thêm nullable có kiểm soát; incremental cùng schema baseline. |
| Lưu ý | Layout cũ cần reset có chủ đích trước baseline v6; không migrate âm thầm. |


---

## Cập nhật v6 (Pipeline thống nhất — 09/12/2026)

- **DELETE ở Oracle không làm fail Bronze (D6)**: `delta_counts()` dùng `LEFT JOIN AS OF SCN hi` để đếm riêng `source_count` (khóa còn sống) và `deleted_keys_ignored` (khóa bị xóa, chỉ ghi log để truy vết).
- **NULL cột bắt buộc (không phải PK) và FK mồ côi** hạ thành cảnh báo ở Bronze để dòng lỗi đi xuống Silver và được cách ly theo chính sách quarantine.
- **Lỗi schema/kiểu dữ liệu/định dạng ngày ở Oracle→Bronze**: dừng run với `BRONZE_SCHEMA_ERROR`, đồng thời quét và ghi log **đầy đủ mọi dòng lỗi** (`schema_error_row` trong log runtime và file `*_schema_errors.jsonl`).
- Hỗ trợ `--batch-id <uuid>` truyền từ ngoài (idempotent), `--lookback-scn` và lệnh chỉ đọc `scn-window`.
