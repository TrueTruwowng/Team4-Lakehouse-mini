# Oracle → Bronze

Oracle AS OF SCN → PySpark → 8 bảng Iceberg Bronze v6 → kiểm tra → accepted outputs/watermark PostgreSQL.

Lỗi giữ active_run cần retry và không tiến checkpoint. Chưa đồng bộ Airflow/dashboard/WAP. Xem [runbook DE](../README.md).
