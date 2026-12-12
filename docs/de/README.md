# Data Engineering — CLI refactor

| Phần | Thiết kế mới |
| --- | --- |
| Bronze | Oracle SCN/Flashback → PySpark/Iceberg, contract v6, UPSERT-only. |
| Silver | 8 bảng trực tiếp, 5 incremental + 3 Full; rule v4, WAP + quarantine; 3 bảng Full giữ nguyên trong Incremental. |
| Gold | 7 dimension + 4 fact + 11 mart Full theo CĐTN; rule v2. |
| State | JSON local, khóa phiên PostgreSQL; không còn bảng control Silver/Gold. |
| Ngoài đợt này | Đồng bộ Airflow/dashboard/metrics, plugin rollback/cleanup. |

- [Silver WAP + Quarantine](runbooks/silver-wap-quarantine.md)
- [Hợp đồng WAP + Quarantine](contracts/silver-wap-quarantine.md)
- [Full load](runbooks/full-load.md)
- [Incremental](runbooks/incremental.md)
- [Retry, phục hồi JSON và reset](runbooks/recovery.md)
- [Control và JSON](control.md)
- [Cơ chế và giá trị](mechanisms.md)
- [Kiểm thử DE](../../tests/de/README.md)

Tình trạng chạy thực tế phải dựa vào kết quả đúng môi trường. Fixture Docker cô lập không chứng minh Oracle/MinIO/JDBC Catalog của lab đã được reset/chạy lại.
