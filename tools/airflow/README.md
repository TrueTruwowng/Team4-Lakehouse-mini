# Airflow orchestration

Airflow 3.4.0 được thêm dưới Compose profile `airflow`, dùng CeleryExecutor:

- API server, scheduler, DAG processor, triggerer và một Celery worker.
- Redis 7.2 làm broker Celery.
- PostgreSQL server hiện có nhưng DB `airflow` và role `airflow_svc` riêng; DB catalog `iceberg` không bị dùng chung.
- FAB auth manager cho RBAC; bootstrap một admin từ `.env`. Tạo tài khoản riêng cho từng người và cấp quyền tối thiểu.
- Worker cài `SparkSubmitOperator`, Java 17 và Spark 3.5.5 client. Connection `spark_default` dùng `spark-master-1:7077`; PySpark submit dùng client deploy mode. Worker/master/driver đều nằm trong Docker network.

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `Dockerfile`, `requirements.txt` | Image Airflow + Java 17 + Spark client (build context là thư mục này) |
| `dags/` | DAG pipeline |
| `plugins/` | Plugin/operator tự viết |
| `config/spark-defaults.conf` | Cấu hình Spark client của worker |
| `scripts/worker-entrypoint.sh` | Entrypoint Celery worker: ghép credential catalog vào config Spark lúc khởi động |
| `init/airflow-db.sql` | Tạo DB/role metadata Airflow trên PostgreSQL |
| *(named volume `airflow_logs`)* | Log Airflow tại `/opt/airflow/logs`; xem trên UI hoặc `docker compose cp airflow-worker:/opt/airflow/logs <đích>` |

## Khởi động

1. Copy `.env.example` thành `.env`; đặt password riêng cho Airflow DB, Redis và admin. Sinh Fernet key:

   ```bash
   docker run --rm apache/airflow:3.4.0-python3.11 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   docker run --rm apache/airflow:3.4.0-python3.11 python -c "import secrets; print(secrets.token_urlsafe(48))"
   ```

   Đặt lần lượt kết quả vào `AIRFLOW_FERNET_KEY` và `AIRFLOW_API_JWT_SECRET`. Các password trong connection URI nên dùng ký tự URL-safe hoặc được percent-encode.

2. Kiểm tra Compose rồi bật profile:

   ```bash
   docker compose config --quiet
   docker compose --profile airflow up -d --build --wait
   ```

3. Mở `https://localhost:8081` và đăng nhập bằng `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`.

Profile chỉ bind Airflow UI vào loopback máy chạy Docker. Muốn thành viên khác truy cập, cần thiết kế ingress/TLS và xác thực phù hợp; không nên chỉ đổi bind address để phơi UI ra mạng.

## Retry mặc định

- `.env.example` đặt mặc định `AIRFLOW_DEFAULT_TASK_RETRIES=2` và `AIRFLOW_DEFAULT_TASK_RETRY_DELAY=300` (giây); Compose chuyển chúng thành Airflow config `AIRFLOW__CORE__DEFAULT_TASK_RETRIES` và `AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY`.
- Các giá trị này là mặc định toàn Airflow, áp dụng cho mọi task không khai báo retry riêng; DAG/task có thể ghi đè. Đặt retries về `0` để tắt mặc định.
- Đây chỉ là cơ chế chạy lại task, không bảo đảm batch ghi idempotent. Job ingest cần tự xử lý batch ID/overwrite hoặc merge an toàn trước khi bật retry trên dữ liệu thật.
- Spark cho phép tối đa 4 lần lỗi liên tiếp mỗi task và 4 lần thử liên tiếp mỗi stage. Một Standalone master điều phối hai workers; worker/client dùng `spark-master-1:7077`.
- Một Spark Thrift Server kết nối với Standalone cluster. dbt dùng `spark-thrift-1:10000`; container Thrift lỗi làm mất session/query đang chạy và client phải kết nối lại.
- Compose stack mặc định chạy một Spark master, hai workers và một Thrift Server. Profile `airflow` chỉ thêm Airflow/Celery. Spark log/process data được giữ trong named volumes.

## Nối DAG với Spark

- Đặt DAG trong `tools/airflow/dags/`, plugin trong `tools/airflow/plugins/`; cả hai được mount read-only vào Airflow.
- Đặt ứng dụng Spark trong `tools/spark/jobs/`; worker thấy chúng tại `/opt/airflow/spark-jobs/`.
- Log task/scheduler ghi vào named volume `airflow_logs` (`/opt/airflow/logs`), xem trên Airflow UI.
- DAG có thể dùng `SparkSubmitOperator` với `conn_id="spark_default"` và submit PySpark bằng `deploy_mode="client"`.
- Worker tạo Spark client config lúc khởi động, lấy JDBC catalog user/password từ môi trường; secret không được ghi vào file trong repo. Oracle JDBC credentials được truyền riêng từ `.env`.
- Cấu hình Spark client cùng phiên bản Spark 3.5.5/Iceberg 1.8.1; driver PostgreSQL và Oracle được nạp cùng Ivy cache trong named volume `airflow_ivy`. Bật thêm Compose profile `oracle` nếu job cần nguồn Oracle.

Repo đã có core DE chạy qua CLI theo
[Full load](../../docs/de/runbooks/full-load.md).

## Phiên bản Python, PySpark và provider

- Airflow runtime: Python 3.11.
- Spark runtime: Python 3.11.
- PySpark in Airflow: `3.5.5`.
- Spark engine: `3.5.5`.
- Airflow Spark provider: `apache-airflow-providers-apache-spark==5.3.4`.
- pandas: `2.2.3` in Spark and Airflow.
- pyarrow: `18.0.0` in Spark and Airflow.

Airflow và Spark đều dùng Python 3.11. PySpark phải cùng phiên bản engine để
SparkSubmitOperator không gửi client API tương thích sai.

Provider `6.3.4` đã được thay bằng `5.3.4` vì provider mới yêu cầu
pyspark-client 4.x và có thể che/xung đột package PySpark 3.5.5.

Runtime packages đã được pin theo Spark:

- PySpark `3.5.5`
- pandas `2.2.3`
- pyarrow `18.0.0`

Airflow chỉ submit; Spark thực thi Python/PySpark job. Không gửi Python object
trực tiếp qua boundary; dùng file, SQL, JSON và Spark API.

Thư mục dags chưa có DAG nghiệp vụ tích hợp core này.
Cấu hình retry Airflow chuẩn bị cho các DAG/task được bổ sung sau;
kết quả pipeline qua CLI không tự chứng minh luồng Airflow đã nghiệm thu.

Khi nối DAG, giữ batch/input và publication theo
[control DE](../../docs/de/control.md), phối hợp chủ sở hữu từng phần.

## Phạm vi bảo mật/vận hành

Đây là cấu hình lab một máy, không phải production-ready. Cần bổ sung SSO/IdP, quản lý secret, TLS, backup/restore và diễn tập, giám sát, phân quyền MinIO least-privilege thay cho MinIO root credentials, sizing theo tải, cũng như cách triển khai bền vững hơn trước khi dùng production. Airflow quickstart Compose của Apache cũng được xác định là cấu hình phát triển/thử nghiệm.

`airflow-db-init` có thể chạy lại và chỉ tạo/cập nhật role/database Airflow; không xóa volume hoặc sửa DB Iceberg. Nếu PostgreSQL volume hiện tại không còn chấp nhận `POSTGRES_ADMIN_*` trong `.env`, cần khôi phục đúng thông tin quản trị trước khi bật profile.
