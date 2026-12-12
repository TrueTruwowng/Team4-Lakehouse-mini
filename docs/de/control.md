# Control và JSON DE

PostgreSQL `lakehouse_control` chỉ giữ sổ batch/run/accepted outputs và watermark Bronze. PostgreSQL Iceberg JDBC Catalog giữ đăng ký bảng; không thay cho state pipeline.

Silver/Gold lưu `tools/dbt/logs/runs/state.json`: revision, checkpoint, active_run, recent_runs theo tầng. Mỗi lượt có `history/<timestamp>_<layer>_<run8>.json` chứa đầu vào, snapshot trước/sau, rule, checks và lỗi. Một run được cập nhật khi retry; không tạo chuỗi bảng control thay thế.

Ghi history trước rồi backup và thay state nguyên tử; fsync cả file/thư mục. Mất hoặc lệch state yêu cầu xác minh bằng history/snapshot; không tự dùng main hiện tại làm bằng chứng.

CLI giữ `pg_try_advisory_lock(74042809112027)` từ đầu đến hết ghi/test/cập nhật JSON. Mất khóa thì dừng client và giữ lượt cần phục hồi. Bronze dùng khóa riêng hiện có. Khóa chống đồng thời; active_run chống nhận lượt mới sau một lỗi chưa giải quyết.

Snapshot ID và SCN dùng chuỗi trong JSON để không mất độ chính xác. JSON và runtime log được Git ignore, không chứa payload khách hàng hoặc credential. Xem [recovery](runbooks/recovery.md).

## Giao diện và quyền truy cập

- CLI: run_dbt.py silver/gold ...; recover-state là lệnh chung. Kết quả JSON trên stdout, lỗi exit 1, ngắt tay exit 130; runtime log trên stderr. Không coi exit 130 là bằng chứng Spark đã dừng.
- state.recent_runs giữ UUID; đọc StateStore.get_run(UUID) để lấy chi tiết. Checkpoint giữ counts và test summary; danh sách test ID đầy đủ chỉ ở history.
- File JSON/log dùng 0664, thư mục dùng 2775 (setgid). Các tiến trình phải cùng UID hoặc cùng shared GID có quyền ghi; không dùng 0777. Khi đổi từ file 0600 cũ, chạy CLI lần đầu bằng owner hiện có để chuẩn hóa quyền.
- Cấu hình hiện tại host UID 1000 và airflow-worker UID 1000 tương thích. Nếu dùng UID Airflow 50000, cần đồng bộ AIRFLOW_UID hoặc bổ sung shared group/GID khi nối DataOps. Việc đổi quyền file một mình không thay thế điều kiện này.
- status đọc thẳng state nguyên tử nên không báo nhầm lỗi khi history đã ghi còn state đang chờ thay. Load có ghi/phục hồi vẫn đối chiếu history dưới khóa; chi phí còn tuyến tính theo số lượt, phù hợp lab. Chưa thêm DB/index quản lý history.

## Silver v4 WAP

Run có wap.branch/phase; wap.proof giữ 9 candidate snapshots và checks, được ghi bền vững trước PUBLISH. Checkpoint snapshots vẫn chỉ gồm 8 Silver để bàn giao Gold; quarantine_snapshot được lưu riêng. Phase AUDITED/PUBLISH retry chỉ publish, không build lại. ABANDONED chỉ cho lỗi trước publish và yêu cầu Full tiếp theo. Runtime payload lỗi ở Iceberg quarantine, không trong JSON. Xem [runbook](runbooks/silver-wap-quarantine.md).
