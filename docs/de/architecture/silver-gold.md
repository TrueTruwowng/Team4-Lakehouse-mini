# Silver → Gold

8 snapshot Silver → JSON RUNNING/inputs → 7 dim + 4 fact → test core → 11 mart → test marts → checkpoint JSON.

Lỗi giữ active_run cần retry và không tiến checkpoint. Silver chỉ bàn giao checkpoint sau khi publish đủ 9 đầu ra WAP; Gold vẫn Full và chưa áp dụng WAP. Airflow/dashboard đồng bộ sau. Xem [runbook DE](../README.md).
