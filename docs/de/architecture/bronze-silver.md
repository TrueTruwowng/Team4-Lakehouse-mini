# Bronze → Silver v4

8 snapshot Bronze SUCCEEDED → JSON RUNNING → 9 nhánh WAP (8 Silver + quarantine) → chuẩn hóa/phân loại → YAML/SQL audit → JSON AUDITED → publish 9 bảng → checkpoint.

Incremental chỉ ghi 5 bảng; 3 bảng Full giữ nguyên hoặc yêu cầu Full nếu nguồn đổi. Giữ bản hợp lệ cũ của UPDATE bị cách ly. Trước publish, main chưa đổi dữ liệu; publish nhiều bảng vẫn tuần tự. Retry dùng bằng chứng audit để tiếp tục.

[Hợp đồng](../contracts/silver-wap-quarantine.md) · [Runbook](../runbooks/silver-wap-quarantine.md)
