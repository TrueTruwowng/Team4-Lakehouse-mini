# Silver v4

8 bảng trực tiếp có WAP. 5 bảng incremental MERGE phần hợp lệ; 3 bảng Full dùng STATIC overwrite và giữ nguyên khi Incremental. UPDATE bị quarantine giữ bản cũ trong Incremental; Full chỉ lấy phần hợp lệ hiện tại. Không base/view hoặc soft delete.

[Hợp đồng](../../../../docs/de/contracts/silver-wap-quarantine.md) · [Runbook](../../../../docs/de/runbooks/silver-wap-quarantine.md)
