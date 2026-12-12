# Runbook Vận Hành Nền Tảng Olist Data Lakehouse

> **Tài liệu vận hành chuẩn cho đội Platform & DataOps.**
> Mọi quy trình, lệnh, truy vấn, mã cảnh báo và mã lỗi trong tài liệu này đều được đối chiếu trực tiếp với cấu hình và mã nguồn đang chạy của hệ thống.

| Thuộc tính | Giá trị |
|---|---|
| **Phạm vi** | Hạ tầng Docker Compose (MinIO, PostgreSQL, Oracle, Spark, Trino, Airflow, Prometheus, Pushgateway, Grafana, cAdvisor) & Pipeline `Bronze → Silver (WAP + Quarantine + Auto-Replay) → Gold (WAP)` |
| **Múi giờ vận hành** | `Asia/Ho_Chi_Minh` (`GMT+7`, cấu hình duy nhất tại `.env` → `LAKEHOUSE_TIMEZONE`) |
| **Lịch chạy & SLA** | Pipeline chính `olist_lakehouse_pipeline`: **02:00** hằng ngày — SLA Gold sẵn sàng trước **08:00**; bảo trì `olist_cleanup`: **03:00** hằng ngày |
| **Tài liệu liên quan** | [Full load DE](de/runbooks/full-load.md) · [Incremental DE](de/runbooks/incremental.md) · [Recovery DE](de/runbooks/recovery.md) · [WAP & Quarantine DE](de/runbooks/silver-wap-quarantine.md) · [Hợp đồng nguồn](de/contracts/source.md) · [Trạng thái nền tảng](platform-status.md) · [Backup & DR](database-backup-dr.md) · [Grafana](grafana.md) |

---

## Tham chiếu nhanh khi nhận sự cố (3 phút đầu)

### 1. Quy trình phản ứng nhanh (Triage)

```text
Nhận cảnh báo Discord / phát hiện lỗi
  │
  ├─► Bước 1: Đọc 4 thông tin trên bản tin Discord (hoặc Grafana → Olist Pipeline → "Lịch sử run"):
  │            (1) alert_code   (2) error_code   (3) run_id (UUID)   (4) task_id / bảng lỗi
  │
  ├─► Bước 2: Phân loại nhanh theo nguồn gốc:
  │            • Lỗi hạ tầng (SERVICE_DOWN, CONTAINER_OOM, BATCH_INFRA_FAILED) ──► Mục 1, 2, 7.7
  │            • Lỗi dữ liệu / ngưỡng / trạng thái run (BATCH_NEEDS_ACTION,
  │              QUARANTINE_THRESHOLD, RUN_BLOCKING, DATA_CHECK_FAILED)        ──► Mục 5, 6, 7.1–7.14
  │            • Chưa rõ nguyên nhân / trạng thái dở dang                      ──► Chạy `olist_recovery` (`action=diagnose`)
  │
  └─► Bước 3: Thực hiện đúng quy trình ở Mục 7 và xác nhận đủ 4 tiêu chí sau khi sửa:
               (1) DAG run mới xanh toàn bộ   (2) Số dòng đối soát Trino khớp
               (3) Panel "Run lỗi và dòng lỗi" sạch run cũ   (4) Cảnh báo Discord chuyển RESOLVED
```

### 2. Danh mục dịch vụ, cổng truy cập và phân công phụ trách

| Dịch vụ | Địa chỉ truy cập (host `127.0.0.1`) | Profile Compose | Vai trò | Owner |
|---|---|---|---|---|
| **Airflow 3 UI** (`airflow-tls-proxy`) | `https://127.0.0.1:8081` | `airflow` | Điều phối 3 DAG (`olist_lakehouse_pipeline`, `olist_recovery`, `olist_cleanup`) | DataOps |
| **Grafana 11.1** (`grafana`) | `https://127.0.0.1:3000` | *(mặc định)* | 4 dashboard vận hành/BI & 15 quy tắc cảnh báo gửi Discord | DataOps |
| **Prometheus** (`prometheus`) | `https://127.0.0.1:9090` | *(mặc định)* | Thu thập metric 12 target (chu kỳ `15s`, lưu `7d`) | Platform / DataOps |
| **Pushgateway** (`pushgateway-tls-proxy`) | `https://127.0.0.1:9091` | *(mặc định)* | Nhận metric batch từ Airflow (lưu bền vững ra `/pushgateway/metrics.db`) | DataOps |
| **cAdvisor** (`cadvisor-tls-proxy`) | `https://127.0.0.1:8088` | `resources` | Đo CPU/RAM/OOM kill từng container (tùy chọn) | Platform |
| **Trino 484** (`trino`) | `https://127.0.0.1:8080` *(nội bộ `8443`)* | *(mặc định)* | Truy vấn SQL phân tán trên Iceberg (`trino_analyst` chỉ đọc) | Platform / DE |
| **MinIO 4-node** (`minio`) | API `https://127.0.0.1:9000` · Console `https://127.0.0.1:9001` | *(mặc định)* | Lưu trữ Parquet ZSTD & metadata Iceberg (`bucket: lakehouse`) | Platform |
| **Spark Standalone & Thrift** | UI `http://127.0.0.1:4040` · History `18080` · Thrift `10000` | *(mặc định)* | Xử lý PySpark Bronze & SQL dbt Silver/Gold | Platform / DE |
| **PostgreSQL 16** (`postgres`) | Nội bộ `postgres:5432` | *(mặc định)* | 3 DB: `iceberg` (catalog), `lakehouse_control` (Bronze), `airflow` | Platform |
| **Oracle Free 23** (`oracle`) | `127.0.0.1:1521/FREEPDB1` | `oracle` | Hệ thống nguồn OLTP (`schema OLIST`, undo retention 7 ngày) | Platform / Chủ nguồn |

### 3. Lệnh kiểm tra nhanh & cảnh báo an toàn

```bash
docker compose ps -a
docker compose logs --since 30m <service>
```

> **Cảnh báo mất dữ liệu:**
> - **Tuyệt đối không** chạy `docker compose down -v` trên môi trường có dữ liệu cần giữ (lệnh `-v` xóa sạch toàn bộ volume MinIO, PostgreSQL catalog, Prometheus, Grafana).
> - `docker compose down` (không `-v`) giữ nguyên volume nhưng xóa log của container — luôn lưu log sự cố trước khi dựng lại container.

---

## 0. Khởi động, quy tắc mật khẩu và bí mật trong `.env`

Áp dụng cho mọi biến `*_PASSWORD`, `*_SECRET*`, `*_KEY` trong `.env` (tạo từ `.env.example`, tuyệt đối không commit `.env` lên Git).

### 0.1 Khởi động và dừng cụm chuẩn

```bash
# Kiểm tra cú pháp .env và docker-compose.yml trước khi chạy
docker compose --profile oracle --profile airflow --profile resources config --quiet

# Khởi động đầy đủ cụm (thêm --profile resources khi cần biểu đồ CPU/RAM/OOM từ cAdvisor)
docker compose --profile oracle --profile airflow --profile resources up -d

# Dừng an toàn (giữ nguyên toàn bộ dữ liệu trong volume)
docker compose --profile oracle --profile airflow --profile resources down
```

### 0.2 Quy tắc đặt mật khẩu / secret

- Dài **≥ 16 ký tự**, ngẫu nhiên, mỗi dịch vụ một giá trị riêng — không dùng lại mật khẩu giữa các dịch vụ, không để nguyên `CHANGE_ME_...`.
- Chỉ dùng **chữ cái và số** (`A–Z`, `a–z`, `0–9`). Mật khẩu Airflow DB và Redis được nhúng trực tiếp trong connection URI (`postgresql+psycopg://...`, `rediss://:...`), nên các ký tự `@ : / # ? % &` sẽ làm hỏng URI và `$` bị Docker Compose hiểu là biến môi trường.
- Không đặt dấu nháy hay khoảng trắng quanh giá trị (`KEY=value`).
- Lệnh sinh nhanh 24 ký tự trên PowerShell:
  ```powershell
  -join ((48..57)+(65..90)+(97..122) | Get-Random -Count 24 | % {[char]$_})
  ```

### 0.3 Ràng buộc riêng theo công cụ (đã kiểm chứng thực tế)

| Biến trong `.env` | Yêu cầu tối thiểu | Dấu hiệu lỗi khi vi phạm |
|---|---|---|
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | user ≥ 3 ký tự, password ≥ 8 ký tự | Node MinIO `Restarting`: `FATAL Unable to validate credentials ... length at least 8 characters` |
| `MINIO_READONLY_SECRET_KEY`, `MINIO_READWRITE_SECRET_KEY` | ≥ 8 ký tự | Container `minio-init` lỗi khi tạo service account |
| `TRINO_TLS_KEYSTORE_PASSWORD` | ≥ 6 ký tự | `trino-tls-init` thoát mã 1: `keytool error: ... Key password must be at least 6 characters` |
| `AIRFLOW_FERNET_KEY` | Đúng chuẩn Fernet 32 byte base64 URL-safe (**không tự đặt tay**, sinh theo `tools/airflow/README.md`) | Airflow không mã hóa/giải mã được connection và variable |
| `AIRFLOW_API_JWT_SECRET`, `TRINO_INTERNAL_SHARED_SECRET` | Chuỗi ngẫu nhiên ≥ 32 ký tự | Lỗi xác thực nội bộ / không đọc được log task đang chạy trên UI Airflow |

### 0.4 Dịch vụ không tự cập nhật mật khẩu sau lần khởi tạo đầu

Đổi mật khẩu trong `.env` sau khi volume đã tồn tại **không tự đổi mật khẩu trong DB/volume**:

| Dịch vụ | Nơi lưu mật khẩu | Cách đổi đúng khi đã có volume |
|---|---|---|
| **Grafana admin** | DB trong volume `grafana_data` | `docker compose exec grafana sh -c 'grafana cli admin reset-admin-password "$GF_SECURITY_ADMIN_PASSWORD"'` *(tên đăng nhập giữ nguyên tên lúc khởi tạo đầu)* |
| **PostgreSQL** (`POSTGRES_ADMIN_*`, `ICEBERG_CATALOG_*`, `AIRFLOW_DB_*`, `INGEST_CONTROL_*`) | Volume `postgres_catalog_data` | Script init chỉ chạy trên volume rỗng → đổi bằng `ALTER ROLE <user> WITH PASSWORD '...'` |
| **User MinIO** (`lakehouse_reader`, `lakehouse_writer`) | Volume dữ liệu MinIO | Xóa user trong MinIO Console/Admin API rồi `docker compose up -d minio-init` (xem `tools/minio/README.md`) |
| **Airflow admin** | DB `airflow` trên PostgreSQL | Đổi trên Airflow UI hoặc container `airflow-init` tự đồng bộ lại bằng `airflow users reset-password` |

---

## 1. Xử lý sự cố hạ tầng & dịch vụ nền (Platform)

| Hiện tượng | Chẩn đoán | Khắc phục | Phòng ngừa | Owner |
|---|---|---|---|---|
| **Port host bị chiếm** (`ports are not available ... bind`) | PowerShell: `Get-NetTCPConnection -LocalPort <port> -State Listen` để tìm PID; `netsh interface ipv4 show excludedportrange protocol=tcp` để kiểm dải cổng Windows giữ trước (ví dụ service `postgresql-x64-18` chiếm cổng `5432`). | Dừng tiến trình/service đang chiếm cổng (quyền Admin) hoặc đổi cổng host tương ứng trong `.env` (`POSTGRES_PORT`, `TRINO_PORT`, `AIRFLOW_PORT`...). | Kiểm tra cổng trống trước lần dựng đầu tiên trên máy mới. | Platform |
| **Container `Restarting` liên tục ngay khi dựng** | `docker compose ps -a` và `docker compose logs --tail 50 <service>`. | Kiểm tra và sửa lại định dạng/độ dài mật khẩu theo [Mục 0.3](#03-ràng-buộc-riêng-theo-công-cụ-đã-kiểm-chứng-thực-tế). | Validate `.env` trước khi chạy `up -d`. | Platform |
| **Thiếu RAM / đĩa hoặc `OOMKilled`** | Chạy `docker stats --no-stream`, `docker system df`, kiểm `docker inspect <container> --format '{{.State.OOMKilled}}'` và `Get-PSDrive C` (Windows) / `free -h; df -h` (WSL). | Tắt profile chưa dùng, tăng `mem_limit` trong `docker-compose.yml` (hoặc RAM WSL/Docker Desktop), dọn image/build cache thừa bằng `docker system prune` (không dùng `--volumes`). | Giữ `mem_limit` hợp lý (`spark-thrift-1` 2 GB, Trino JVM heap 50%), bật `profile resources` để theo dõi cAdvisor trên Grafana. | Platform |
| **Sai đường dẫn volume hoặc lỗi quyền ghi** | Chạy `docker compose config` kiểm tra mount; đọc `docker compose logs <service>`. Với Trino thường là quyền thư mục `tools/trino/logs`. | Sửa bind mount hoặc phân quyền thư mục trên host rồi `docker compose up -d --force-recreate <service>` (không dùng `down -v`). | Dùng named volume cho PostgreSQL, MinIO, TLS và kiểm tra quyền ngay trong bước khởi tạo. | Platform |
| **Grafana/Trino báo `INTERNAL_ERROR: Cannot check and eventually update SQL schema`** | Lỗi kết nối cũ tới catalog Iceberg JDBC (thường xảy ra đúng 1 lần sau khi PostgreSQL restart trong lúc Trino vẫn đang chạy). Kiểm tra: (1) `SHOW SCHEMAS FROM iceberg;` trên Trino CLI; (2) so giờ khởi động `postgres` với giờ lỗi; (3) xác nhận 2 bảng `iceberg_tables` và `iceberg_namespace_properties` còn đủ trong DB `iceberg`. | Chạy lại truy vấn/panel. Nếu lỗi lặp lại: `docker compose restart trino` để mở phiên JDBC mới. Nếu mất bảng catalog: **không tự tạo tay**, báo Platform khôi phục từ backup. *(Lưu ý: ngay sau reset, panel báo chưa có `iceberg.ops.run_status` là bình thường, tự hết sau lần chạy đầu.)* | Luôn `docker compose restart trino` sau mỗi lần restart hoặc reset PostgreSQL. | Platform |
| **Trino không kết nối được Catalog / MinIO S3** | Kiểm `docker compose ps trino postgres minio minio1 minio2 minio3 minio4`, đối chiếu `tools/trino/etc/catalog/iceberg.properties` (`sslmode=verify-full`, `https://minio:9000`, `s3.path-style-access=true`), thử `SHOW CATALOGS; SHOW TABLES FROM iceberg.bronze_olist;`. | Khởi động lại service `unhealthy`, chạy lại `minio-init` nếu thiếu bucket/user, đối chiếu mật khẩu trong `.env` với DB/MinIO ([Mục 0.4](#04-dịch-vụ-không-tự-cập-nhật-mật-khẩu-sau-lần-khởi-tạo-đầu)). | Tách riêng service account `lakehouse_writer` cho catalog, không dùng khóa root MinIO. | Platform / DE |

---

## 2. Xử lý sự cố cụm lưu trữ MinIO (Platform)

| Hiện tượng | Chẩn đoán | Khắc phục | Phòng ngừa | Owner |
|---|---|---|---|---|
| **Mất 1 node MinIO** | Chạy `docker compose ps minio1 minio2 minio3 minio4` và `docker compose logs --tail 100 <node>`; xem target `minio-node` trên Prometheus. Cụm vẫn đủ quorum để đọc/ghi tạm thời. | Dựng lại node lỗi: `docker compose up -d --wait --wait-timeout 600 <node>`. Chờ erasure healing hoàn tất trước khi bảo trì node khác. | Giữ healthcheck từng node, scrape `minio-node` trên Prometheus và tách volume riêng cho 4 node. | Platform |
| **Mất từ 2 node MinIO trở lên** | Kiểm tra log 4 node và cảnh báo MinIO trên Grafana/Prometheus. Cụm mất quorum ghi (và có thể mất quyền đọc tùy số node chết). | Tạm dừng (pause) DAG `olist_lakehouse_pipeline`; khôi phục lần lượt từng node cho tới khi `healthy` và chạy `mc admin heal` kiểm tra toàn vẹn trước khi ghi lại. Nếu hỏng volume, khôi phục từ backup theo [database-backup-dr.md](database-backup-dr.md), **không** xóa khởi tạo lại cụm. | Lưu ý 4 node trên cùng 1 host chỉ mô phỏng erasure coding (không phải HA đa máy chủ); luôn duy trì backup ngoài cụm. | Platform |

---

## 3. Cơ chế thực thi, Retry phân tầng và Bảo trì định kỳ

### 3.1 Chính sách tự động thử lại (Retry) của Airflow

| Loại lỗi | Ví dụ thực tế | Hành vi của Airflow | Việc người vận hành cần làm |
|---|---|---|---|
| **Hạ tầng / tạm thời** | Mất kết nối Spark master/worker, `spark-submit` thoát bất thường, Bronze `LOCK_BUSY`, runner Silver/Gold trả `error.kind=INFRA` (mất Thrift Server, lỗi tạo container dbt) | **Tự retry tối đa 2 lần**, giãn cách lũy thừa: chờ ~**2 phút** rồi ~**4 phút** (có jitter, tối đa 10 phút) | Nếu hết 2 lần vẫn lỗi (nhận cảnh báo `BATCH_INFRA_FAILED`): khắc phục dịch vụ lỗi rồi **Clear task** trong **cùng DAG run** ([Quy trình 7.7](#77-hạ-tầng-sau-khi-hết-retry-spark_no_workers-spark_submit_exit_n-lock_busy-silver_infra-gold_infra)) |
| **Dữ liệu & Chất lượng** | Vượt ngưỡng quarantine (`SILVER_THRESHOLD`), lỗi cấu trúc (`STRUCTURAL`), audit lệch (`AUDIT`), Bronze `BRONZE_SCHEMA_ERROR`, `DATA_QUALITY_FAILED`, `UNDO_EXPIRED` | **Fail ngay, không retry** (`AirflowFailException`) vì chạy lại sẽ ra cùng kết quả | Tra mã lỗi tại [Mục 6](#6-tra-cứu-mã-lỗi) và xử lý theo [Mục 5](#5-quản-trị-quarantine-auto-replay-và-kịch-bản-vận-hành) / [Mục 7](#7-quy-trình-xử-lý-sự-cố-chi-tiết-incident-playbooks) |
| **Trạng thái / cấu hình** | Run cũ chưa đóng đang chặn (`SILVER_BLOCKED`, `GOLD_BLOCKED`), tham số DAG/Backfill sai (`INVALID_PARAMS`, `INVALID_BACKFILL`), thiếu `.env` | **Fail ngay, không retry** | Xử lý run đang chặn bằng `olist_recovery` hoặc sửa tham số rồi trigger lại |
| **Không chắc writer đã dừng** | `*_UNCERTAIN_WRITER` (mất khóa chung, task quá `execution_timeout`) | **Fail ngay, không retry** (tránh 2 writer chạy chồng lên nhau) | Kiểm tra chắc chắn không còn container writer đang chạy ([Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung)) rồi **Clear task** hoặc chạy `diagnose` |

**Lưu ý cốt lõi:**
- Retry hay Clear trong **cùng DAG run** giữ nguyên **UUID5** (`Bronze batch_id = Silver/Gold run_id`), nên chạy tiếp an toàn mà không nhân đôi dữ liệu. Trigger một DAG run **mới** sẽ sinh UUID mới và bị cổng `guard` chặn nếu run cũ chưa kết thúc.
- Pipeline **không dùng task rollback tự động**: Silver và Gold ghi trên nhánh WAP riêng theo tầng (`wap_silver_<uuid>`, `wap_gold_<uuid>`), nhánh `main` chỉ thay đổi ở bước `publish` sau khi 100% bảng/hạng đạt audit.
- Các DAG thao tác thủ công/bảo trì (`olist_recovery`, `olist_cleanup`) đặt `retries=0`.

### 3.2 Đặc tính chịu lỗi cụm Spark

- Một `spark-master-1` điều phối hai `spark-worker-*`; một `spark-thrift-1` (`singleSession=false`) phục vụ dbt tại cổng nội bộ `10000`. Toàn bộ task Spark/dbt trên Airflow đi qua pool `spark_slot` (1 khe) để tránh tranh chấp RAM/CPU.
- Spark tự retry task/stage nội bộ (`spark.task.maxFailures=4`, `spark.stage.maxConsecutiveAttempts=4`). Khi `spark-thrift-1` restart, phiên SQL đang chạy bị ngắt → Airflow nhận `*_INFRA` và tự thử lại (hoặc báo `*_UNCERTAIN_WRITER` nếu mất khóa).

### 3.3 Bảo trì vòng đời lưu trữ định kỳ (`olist_cleanup`)

- Chạy tự động lúc **03:00** giờ VN hằng ngày (2 task: `drop_expired_wap_branches_and_logs` → `expire_old_snapshots`).
- Tự động xóa nhánh `wap_*` của các run đã kết thúc (`SUCCEEDED`/`ABANDONED`) và bản ghi `iceberg.ops.run_failures` cũ hơn `older_than_days` (mặc định **7 ngày**); tuyệt đối không đụng run đang mở.
- Task `expire_old_snapshots` mặc định chạy ở chế độ **`dry_run=true`** (chỉ đếm số snapshot cũ sẽ giải phóng). Khi cần xóa vật lý tệp cũ trên MinIO: Trigger tay `olist_cleanup` với `dry_run=false` và `confirm=EXPIRE_SNAPSHOTS` (chỉ bật `include_bronze=true` khi không có run Silver/Gold nào đang mở; hệ thống luôn bảo lưu snapshot thuộc `main`, checkpoint và run đang chạy).

---

## 4. Cảnh báo Grafana

Toàn bộ **15 quy tắc cảnh báo** được quản lý bằng Git tại `tools/grafana/provisioning/alerting/lakehouse-rules.yml` (đánh giá mỗi **1 phút**, cấu hình định tuyến & mẫu tin tại `contact-points.yml` — chi tiết xem [grafana.md](grafana.md)).

| Mã cảnh báo (`alert_code`) | Tên quy tắc | Mức | Điều kiện / Ý nghĩa | Giữ (`for`) | Discord & Nhắc | Xử lý & Quy trình | Owner |
|---|---|:--:|---|:--:|---|---|---|
| `SERVICE_DOWN` | Service down | **critical** | Target Prometheus `up{job!="cadvisor"} == 0` (dịch vụ chết hoặc mất kết nối) | `1m` | Có | `docker compose ps` → xem log → dựng lại service ([Mục 1](#1-xử-lý-sự-cố-hạ-tầng--dịch-vụ-nền-platform)) | Platform |
| `CONTAINER_OOM` | Container OOM kill | **critical** | Kernel vừa kill tiến trình trong container do thiếu RAM (cần `profile resources`) | `0s` | Có | Xem `docker logs`, tăng `mem_limit` hoặc giảm tải ([Mục 1](#1-xử-lý-sự-cố-hạ-tầng--dịch-vụ-nền-platform)) | Platform |
| `CONTAINER_MEMORY_HIGH` | Container near memory limit | warning | Container dùng `> 90%` `mem_limit` liên tục | `5m` | Chỉ UI Grafana | Theo dõi hoặc nâng `mem_limit` rồi `docker compose up -d <service>` | Platform |
| `DOCKER_MEMORY_HIGH` | Docker VM memory high | warning | Tổng RAM container vượt `90%` RAM Docker/WSL | `5m` | Chỉ UI Grafana | Tắt profile không dùng hoặc tăng RAM cho Docker/WSL | Platform |
| `DOCKER_CPU_HIGH` | Docker CPU high | warning | Tổng CPU container vượt `90%` CPU Docker/WSL | `10m` | Chỉ UI Grafana | Dùng `docker stats` hoặc dashboard *Olist Platform* tìm container tải cao | Platform |
| `SPARK_TASK_FAILED` | Spark task failures | warning | Có task Spark lỗi trên `spark-thrift-1` trong 15 phút gần nhất | `0s` | Chỉ UI Grafana | Đọc `docker compose logs spark-thrift-1` và Spark UI | Platform |
| `JOB_FAILED` | Job failed | **critical** | Lần chạy gần nhất của một job lỗi ở 1 task | `0s` | Có | Lấy `error_code` từ Discord hoặc panel *Lịch sử run* / *Run lỗi và dòng lỗi* → tra [Mục 6](#6-tra-cứu-mã-lỗi) | DataOps |
| `BATCH_NEEDS_ACTION` | Batch failed: manual action needed | **critical** | Lỗi dữ liệu, schema, lịch sử hoặc trạng thái — cần người xử lý, không tự retry | `0s` | Có | Tra `error_code` ở [Mục 6](#6-tra-cứu-mã-lỗi) → thường là sửa nguồn + `olist_recovery` abandon + `daily` | DataOps |
| `BATCH_INFRA_FAILED` | Batch failed: infrastructure | **critical** | Lỗi hạ tầng đã hết 2 lần retry tự động | `0s` | **Có, nhắc mỗi 1h** | Sửa hạ tầng rồi Clear task trong cùng DAG run — [Quy trình 7.7](#77-hạ-tầng-sau-khi-hết-retry-spark_no_workers-spark_submit_exit_n-lock_busy-silver_infra-gold_infra) | DataOps |
| `BATCH_OVERDUE` | Batch overdue | **critical** | Job có lịch chưa thành công quá chu kỳ + 30 phút | `5m` | **Có, nhắc mỗi 1h** | Kiểm tra DAG có bị pause, scheduler/worker — [Quy trình 7.12](#712-pipeline-chưa-chạy-đúng-giờ-hoặc-trễ-sla-batch_overdue-gold_sla_missed) | DataOps |
| `GOLD_SLA_MISSED` | Gold data not ready by 08:00 (SLA) | **critical** | Đã quá 08:00 giờ VN nhưng Gold chưa phản ánh lượt 02:00 hôm nay | `0s` | **Có, nhắc mỗi 1h** | Kiểm tra run 02:00 trên Airflow, xử lý task lỗi — [Quy trình 7.12](#712-pipeline-chưa-chạy-đúng-giờ-hoặc-trễ-sla-batch_overdue-gold_sla_missed) | DataOps |
| `DATA_CHECK_FAILED` | Data check failed | **critical** | Kiểm tra chất lượng/đối soát báo FAIL (Job Success ≠ Data Success) | `0s` | Có | Xem panel *Checks* và log `bronze_audit` — [Quy trình 7.2](#72-bronze-lệch-số-dòng-data_quality_failed-source_count_mismatch-bronze_delta_audit_failed) | DataOps |
| `QUARANTINE_THRESHOLD` | Silver quarantine threshold exceeded | **critical** | Một bảng Silver vượt ngưỡng cách ly; chặn publish toàn bộ, `main` giữ nguyên | `0s` | Có | Sửa nguồn → `silver_abandon` → `daily` — [Quy trình 7.8](#78-silver-vượt-ngưỡng-cách-ly-silver_threshold-cảnh-báo-quarantine_threshold) | DataOps |
| `QUARANTINE_NEAR_THRESHOLD` | Silver quarantine near threshold (>= 80%) | warning | Số dòng lỗi mới chạm `≥ 80%` ngưỡng dừng (run vẫn xanh) | `0s` | Chỉ UI Grafana | Xem sớm panel *Run lỗi và dòng lỗi* — [Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code) | DataOps |
| `RUN_BLOCKING` | Unresolved run blocking pipeline | **critical** | Có run Silver/Gold chưa đóng đang chặn mọi lượt chạy sau | `5m` | Có | Xử lý run cũ (Clear / `resume_publish` / `abandon`) — [Quy trình 7.10](#710-run-cũ-chặn-run-mới-silver_blocked-gold_blocked-cảnh-báo-run_blocking) | DataOps |

**Quy tắc định tuyến cảnh báo:**
- Chỉ cảnh báo mức **`critical`** gửi ra Discord (kèm đầy đủ giờ `GMT+7`, `run_id`, `airflow_run_id`, vị trí task/bảng, `error_code` và bản tin **`RESOLVED`** khi khắc phục xong). Mức `warning` bị chặn gửi bằng `grafana-ui-only` nhưng luôn hiển thị trong Grafana Alerting.
- Chu kỳ nhắc lại mặc định: **168 giờ**; riêng 3 quy tắc vận hành khẩn (`BATCH_INFRA_FAILED`, `BATCH_OVERDUE`, `GOLD_SLA_MISSED`) nhắc lại mỗi **1 giờ** cho tới khi hết lỗi.
- Các cảnh báo CPU/RAM/OOM yêu cầu bật `profile resources` (`cAdvisor`).

---

## 5. Quản trị Quarantine, Auto-Replay và kịch bản vận hành

Tầng Silver kiểm định từng dòng đầu vào: dòng vi phạm chất lượng mức dòng **không làm hỏng run** mà được ghi thẳng vào `iceberg.silver_quarantine.rejected_records` (trên nhánh `main`, ngoài WAP) để Grafana hiển thị tức thời; các dòng sạch vẫn được công bố bình thường.

**Chính sách ngưỡng dừng (`tools/dbt/quality_policy.json` — quy mô 100k–200k đơn/ngày):**
- **Hạng danh mục (`dim`: `customers`, `sellers`, `products`, `product_category_name_translation`):** dừng khi số lỗi mới `> max(20, 0,5% × đầu vào)`.
- **Hạng giao dịch (`fact`: `orders`, `order_items`, `order_payments`, `order_reviews`):** dừng khi số lỗi mới `> max(100, 2% × đầu vào)`.
- **Trần tỷ lệ cứng (`hard cap`):** dừng ngay khi tỷ lệ lỗi mới `> 10%` áp dụng với lô có từ `100` dòng trở lên.
- **Lỗi cấu trúc:** PK NULL/trùng, sai schema hoặc lệch đối soát bảo toàn luôn dừng run ngay.
- **Auto-Replay:** dòng `PENDING` (`ORPHAN_FK`) tự động kiểm tra lại ở các lượt `daily` kế tiếp (tối đa **3 lượt** hoặc **72 giờ**, không cộng lại vào ngưỡng lỗi mới).

**Tra cứu dòng đang cách ly:** Grafana → *Olist Pipeline* → panel **"Run lỗi và dòng lỗi"**, hoặc truy vấn Trino:

```sql
SELECT run_id, table_name, record_pk, reason_code, reason_detail,
       status, retry_count, accepted_on_abandon, quarantined_at
FROM iceberg.silver_quarantine.rejected_records
WHERE status IN ('PENDING', 'DEAD')
ORDER BY quarantined_at DESC
LIMIT 100;
```

**Vòng đời 4 trạng thái trong `rejected_records`:**

| Trạng thái (`status`) | Ý nghĩa | Tự Auto-Replay? | Cách chuyển sang kết thúc |
|---|---|:--:|---|
| **`PENDING`** | Lỗi `ORPHAN_FK` (dòng con không tự sai, chỉ chờ bản ghi cha lên Silver) | **Có** (tối đa 3 lượt / 72h; quá hạn chuyển `DEAD`) | Khi cha lên Silver, dòng con tự lên theo và chuyển **`RESOLVED`** (`_source_scn >= q._source_scn`) |
| **`DEAD`** | Dòng tự thân sai dữ liệu (`REQUIRED_NULL`, `INVALID_FORMAT`, `INVALID_RANGE`, `INVALID_DATE`, `INVALID_ORDER_STATUS`, `INVALID_PAYMENT_TYPE`) hoặc `PENDING` quá hạn. *(Nếu thuộc run đã `silver_abandon` thì có thêm cờ `accepted_on_abandon = true` để không đếm lại vào ngưỡng ở lượt sau.)* | Không | Sửa (`UPDATE`) đúng ở Oracle → lượt `daily` sau nhận bản mới (`_source_scn > q._source_scn`) tự chuyển **`RESOLVED`**; hoặc đóng bằng `quarantine_reject` → **`REJECTED`** |
| **`RESOLVED`** | Đã có bản sạch tương ứng trên `main` Silver (kèm `resolved_at`, `resolved_run_id`) | — | Trạng thái kết thúc (thành công) |
| **`REJECTED`** | Người vận hành xác nhận đóng vĩnh viễn qua `olist_recovery` (`quarantine_reject`) vì không sửa được hoặc đã xóa ở nguồn (giữ đủ `rejected_at`, `rejected_by`, `rejected_reason`) | Không | Trạng thái kết thúc (ẩn khỏi panel tồn đọng, giữ nguyên dấu vết kiểm toán) |

### 5.0 Thuật ngữ vận hành cốt lõi

| Thuật ngữ | Giải thích ngắn gọn |
|---|---|
| **UUID chung (`batch_id` = `run_id`)** | Sinh bằng `UUID5` từ `(dag_id, airflow_run_id)`, gắn xuyên suốt Bronze, Silver, Gold, quarantine và sổ lỗi. |
| **WAP (Write–Audit–Publish)** | Silver/Gold ghi lên nhánh tạm (`wap_silver_<uuid>`, `wap_gold_<uuid>`), chạy đủ audit rồi mới `fast_forward` lên `main`. |
| **`diagnose`** | Hành động **chỉ đọc** mặc định của `olist_recovery`: kiểm tra Bronze control, `state.json` Silver/Gold và tiến trình đang ghi, in khuyến nghị `action` + `target_id`. |
| **Writer** | Tiến trình đang ghi dữ liệu (job Spark Bronze, container `lakehouse-silver-*` / `lakehouse-gold-*`). Các hành động ghi/hủy bắt buộc xác nhận `confirm_writer_stopped=true`. |
| **`abandon`** | Đóng hẳn batch/run lỗi để mở chặn. Bronze: `rollback_to_snapshot` các bảng ghi dở về trước batch. Silver/Gold: chỉ áp dụng khi **chưa publish**; bật `accepted_on_abandon=true` cho dòng lỗi Silver để lượt sau đọc tích lũy không cần Full. |
| **`resume_publish`** | Run đã qua audit nhưng dừng giữa pha Publish: công bố nốt các bảng/hạng còn lại rồi commit (idempotent). |
| **`recover_writer` / `recover_state`** | Giải phóng khóa batch Bronze bị treo / dựng lại `state.json` Silver/Gold từ `history/*.json` đối chiếu snapshot thật. |
| **`quarantine_reject`** | Đánh dấu `REJECTED` (không xóa vật lý) cho dòng cách ly không sửa được. |

### 5.1 Các cách chạy lại pipeline và đọc log số dòng

DAG `olist_lakehouse_pipeline` hỗ trợ 2 chế độ ở tab **Single Run** (`daily` mặc định và `full`) cùng tab **Backfill (`From` → `To`)** gốc của Airflow 3:

| Cách chạy | Dùng khi nào | Thao tác trên Airflow UI | UUID sinh ra |
|---|---|---|---|
| **Clear task (cùng run)** | Lỗi hạ tầng hết retry, container chết giữa chừng, hoặc kiểm chứng idempotent | Grid → chọn task lỗi → **Clear task** (chọn kèm **Downstream**) | **Giữ nguyên** → chạy tiếp đúng run đó, không nhân đôi |
| **Trigger `mode=daily`** | Chạy tăng trưởng ngay sau khi đã sửa dữ liệu nguồn hoặc abandon run cũ | Trigger → Single Run → `mode=daily` | **Mới** (bị `guard` chặn nếu còn run cũ chưa xử lý) |
| **Tab Backfill (`From` → `To`)** | Cần đọc bù thay đổi ở Oracle trong vòng **≤ 7 ngày** (giới hạn undo Oracle), vd dòng `ORPHAN_FK` đã quá hạn Auto-Replay | Trigger → Backfill → chọn `From`/`To` (**tắt** *Run Backwards*, không chọn tương lai) | Mỗi slot 1 UUID mới; chạy tuần tự (`max_active_runs=1`) |
| **Trigger `mode=full`** | Cần nạp lại quá 7 ngày, `UNDO_EXPIRED`, sau reset hoặc cần gỡ vật lý dòng đã `DELETE` ở Oracle khỏi Bronze | Trigger → Single Run → `mode=full`, `confirm=FULL_RESYNC` | **Mới** (Bronze Full → `init-incremental` → Silver Full → Gold) |

**Cách hoạt động của Backfill:** Mốc mỗi slot là `logical_date` quy đổi sang giờ VN (`02:00`). Task `bronze_ingest` dò `scn-window`: nếu hết undo báo `UNDO_EXPIRED`; nếu đã được slot trước phủ và không có SCN mới thì trả `NO_CHANGES` (xanh ngay); ngược lại đọc `--lookback-scn` từ mốc tới hiện tại. Thông thường chỉ cần chọn `From = To = ngày trước ngày dòng lỗi được ghi` (xem cột `_ingested_at`).

**Đọc bảng tổng hợp số dòng trong log task Airflow:**
- `bronze_audit`: số dòng trước/sau, `delta_rows`, 10 kiểm tra toàn vẹn (đủ 8 bảng, `source_count = captured_count = upsert_count`, `payload_equal`, `pk_valid`, `snapshot_batch_count`).
- `silver_begin`: `batch_id`, `scn_floor`, số dòng delta từng bảng.
- `<bảng>_silver_audit`: `đầu vào`, `chấp nhận`, `cách ly (mới)`, `ngưỡng dừng`, phân bổ theo `reason_code`.
- `silver_commit` / `gold_commit`: bảng đối chiếu `Trước / Sau / Chênh lệch / Thêm mới / Cập nhật` kèm mốc độ tươi dữ liệu (`Freshness`).

### 5.2 Xử lý theo kịch bản

| # | Kịch bản | Hệ thống tự làm | Người vận hành làm | Xác nhận |
|---|---|---|---|---|
| 1 | Lô có dòng lỗi **dưới ngưỡng** | Dòng sạch publish; dòng lỗi vào quarantine (`PENDING`/`DEAD`); run **SUCCESS**, checkpoint tiến | Theo dõi panel *Run lỗi và dòng lỗi*, xử lý từng dòng theo kịch bản 7, 10, 12 hoặc 13 | Panel hiện dòng lỗi; có warning nếu `≥ 80%` ngưỡng |
| 2 | Một bảng **vượt ngưỡng** | Audit bảng đó fail (`SILVER_THRESHOLD`), các bảng còn lại vẫn chạy nốt audit để gom đủ lỗi; `silver_audit_gate` **chặn toàn bộ publish**, `main` giữ nguyên | 1) Xem panel tìm bảng/mã lỗi; 2) Sửa ở Oracle (`UPDATE`); 3) `olist_recovery`: `silver_abandon` (`confirm_writer_stopped=true`); 4) Trigger `mode=daily` *(nếu chấp nhận bỏ lô lỗi thì bỏ bước 2)* | Run cũ `ABANDONED` (`accepted_on_abandon=true`); run mới đọc tích lũy nhận bản sửa, **không cần Full** |
| 3 | Dừng do **hạ tầng** (hết 2 lần retry) | Retry 2 lần (2 → 4 phút), gửi `BATCH_INFRA_FAILED` | Khôi phục dịch vụ lỗi → kiểm writer đã dừng → **Clear task** trong cùng DAG run *(nếu dừng ở pha publish có thể dùng `*_resume_publish`)* | Run **SUCCESS**, không nhân đôi số dòng |
| 4 | Clear lại run **đã SUCCESS** | Cùng UUID: Bronze `already_completed`, Silver/Gold `ALREADY_DONE` | Không cần làm gì | Snapshot `main` và số dòng 100% không đổi |
| 5 | Run `daily` mới, **nguồn không đổi** | Bronze delta `0`; Silver/Gold đi nhánh nhanh `NO_CHANGES` | Không cần làm gì | Snapshot `main` không đổi, chênh lệch `0` |
| 6 | **Backfill** khi nguồn không đổi | Bronze đóng dấu `_source_scn` mới; Silver ghi lại cùng giá trị, dòng lỗi cũ bị cách ly lại dưới `run_id` mới | Nếu dòng đã `REJECTED`/`DEAD` hiện lại dưới `run_id` mới thì chạy `quarantine_reject` lại | Dữ liệu Silver/Gold không đổi giá trị |
| 7 | Dòng lỗi được **sửa đúng** ở Oracle (`UPDATE`) | Lượt `daily` sau nhận bản mới lên Silver; dòng quarantine cũ tự chuyển **`RESOLVED`** | Chỉ `UPDATE` ở Oracle, chờ lịch hoặc trigger `mode=daily` | `status = 'RESOLVED'` và khóa có trên Silver/Gold |
| 8 | Sửa ở Oracle nhưng **vẫn sai** | Bản mới bị cách ly dưới `run_id` mới; dòng cũ giữ `DEAD`/`PENDING` | Sửa tiếp ở Oracle (về #7) hoặc `quarantine_reject` cho **từng** `run_id` | Panel hiển thị bản ghi mới nhất |
| 9 | Dòng **đang tốt bị sửa thành sai** ở Oracle | Silver/Gold **giữ bản tốt cũ**; bản sai nằm trong quarantine (`DEAD`), không tự `RESOLVED` | Sửa lại ở Oracle (về #7) hoặc giữ bản cũ bằng `quarantine_reject` | Silver vẫn giữ giá trị tốt cũ |
| 10 | Dòng lỗi bị **xóa (`DELETE`) ở Oracle** | Bronze bỏ qua `DELETE` (ghi `deleted_keys_ignored` vào log); dòng không bao giờ lên Silver | Chạy `quarantine_reject` (ghi lý do đã xóa ở nguồn). Nếu vừa vượt ngưỡng thì chạy `silver_abandon` rồi `daily` (như B4) | Dòng thành `REJECTED` (hoặc `DEAD` đã chấp nhận), biến khỏi tồn đọng |
| 11 | Dòng **tốt** bị xóa ở Oracle | Bronze/Silver/Gold vẫn giữ dòng (chính sách chỉ nhận thêm/sửa) | Chỉ chạy `mode=full` (`confirm=FULL_RESYNC`) nếu thật sự cần gỡ vật lý | Sau Full: số dòng Bronze = Oracle |
| 12 | `ORPHAN_FK` (`PENDING`), **cha tới sau** | Tự động **Auto-Replay** ở lượt `daily` kế tiếp (tối đa 3 lượt / 72h) → tự `RESOLVED` | Trong hạn 3 lượt/72h: **không cần chạm dòng con**, chỉ nạp/sửa cha. Quá hạn (`DEAD`): dùng Backfill (≤ 7 ngày) hoặc `UPDATE` chạm dòng con | Dòng con lên Silver/Gold, tự `RESOLVED` |
| 13 | `ORPHAN_FK` **dây chuyền** (đơn lỗi kéo theo item/payment/review) | Đơn cha `DEAD`, các dòng con `PENDING` cùng `run_id` | Chỉ cần **sửa đúng đơn cha ở Oracle** rồi chạy `daily`: cha và toàn bộ con `PENDING` tự lên Silver/Gold và `RESOLVED` cùng lúc. Nếu bỏ cả đơn: gom khóa cha+con trong **1 lần** `quarantine_reject` | Không còn `PENDING`; cả cha và con có mặt trên Silver/Gold |
| 14 | Lỗi **cấu trúc** Silver/Gold (`*_STRUCTURAL`, `*_AUDIT`) | Fail ngay, không retry, không publish | Xem log task: do dữ liệu → sửa Oracle + `abandon` + `daily`; do code/contract → báo DE giữ nguyên run tới khi sửa xong | Run mới **SUCCESS** |
| 15 | Bronze lỗi dữ liệu/schema (`BRONZE_SCHEMA_ERROR`, `DATA_QUALITY_FAILED`) | Quét đủ 8 bảng ghi log mọi dòng lỗi rồi fail ngay; Silver không chạy | `diagnose` lấy `batch_id` → sửa Oracle → `bronze_abandon_batch` (`confirm_writer_stopped=true`) → trigger `mode=daily` | Batch cũ `ABANDONED`, batch mới `SUCCEEDED` |
| 16 | Không rõ nguyên nhân / trạng thái | — | Chạy `olist_recovery` với `action=diagnose` (chỉ đọc) | Log `validate_and_diagnose` in khuyến nghị `action` + `target_id` |

**Hướng dẫn đóng vĩnh viễn dòng lỗi (`quarantine_reject`):**
1. Lấy `run_id` và `record_pk` từ panel Grafana *"Run lỗi và dòng lỗi"* (hoặc truy vấn Trino ở đầu Mục 5).
2. Trigger DAG `olist_recovery`:
   - `action = quarantine_reject`, `target_id = <run_id của dòng lỗi>`, `reason` bắt buộc **≥ 10 ký tự**.
   - Chọn dòng bằng `record_pks` (mỗi dòng 1 chuỗi JSON khóa chính, **cho phép trộn nhiều bảng** vì hệ thống tự nhận diện bảng theo tập cột khóa và tự chuẩn hóa khoảng trắng/thứ tự cột) và/hoặc `reason_code` (tùy chọn giới hạn bằng `table_names`).
3. Kiểm tra log task `quarantine_reject`: xác nhận số dòng chuyển `REJECTED` theo từng bảng (nếu đang có run Silver chưa kết thúc, thao tác bị từ chối với mã `SILVER_RUN_ACTIVE`).

### 5.3 Giới hạn hệ thống đã biết

1. Backfill đọc lại cả dòng không đổi và đóng dấu `_source_scn` mới nên tạo snapshot Silver mới và kích hoạt dựng lại Gold (dữ liệu đúng, chỉ tốn thêm thời gian chạy).
2. Do trạng thái `REJECTED` và `accepted_on_abandon` gắn với `(bảng, record_pk, _source_scn)`, Backfill sinh `_source_scn` mới có thể làm dòng lỗi cũ xuất hiện lại và bị đếm lại vào ngưỡng — cần `quarantine_reject` lại nếu còn giữ ở nguồn.
3. Auto-Replay chỉ chạy tối đa **3 lượt `daily`** hoặc **72 giờ** kể từ `first_failed_at`; quá hạn dòng `PENDING` chuyển `DEAD` để tránh vòng lặp vô hạn.

### 5.4 Quy tắc cấm tuyệt đối (Hard Guardrails)

- **Cấm `DELETE`/`UPDATE` tay trên bảng Bronze (`iceberg.bronze_olist.*`):** Batch Bronze kế tiếp đối chiếu trạng thái kỳ vọng từ `lakehouse_control` và sẽ fail lệch dữ liệu (`payload_equal=false`), làm tắc pipeline. Muốn loại bỏ vật lý: xóa ở Oracle rồi chạy `mode=full`.
- **Cấm sửa tay cột `status` trong `iceberg.silver_quarantine.rejected_records`:** Luôn dùng `olist_recovery` (`quarantine_reject`) để có đủ lý do, người thực hiện và ghi nhận vào `iceberg.ops.run_failures`.
- **Cấm chạy hành động hủy/phục hồi (`abandon`, `recover_writer`, `recover_state`) khi writer chưa dừng hẳn:** Luôn kiểm tra trước theo [Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung).

---

## 6. Tra cứu mã lỗi

Mã lỗi (`error_code`) hiển thị đồng nhất ở: đầu thông báo lỗi task Airflow (`[ERROR_CODE=...] [CATEGORY=...]`), tin nhắn Discord (**Mã lỗi**), panel Grafana **"Lịch sử run"** / **"Run lỗi và dòng lỗi"** và bảng `iceberg.ops.run_failures`.

### 6.1 Bronze (`bronze_ingest`, `bronze_audit`)

| Mã lỗi | Tự retry | Ý nghĩa | Hướng xử lý & Quy trình |
|---|:--:|---|---|
| `BRONZE_SCHEMA_ERROR` | Không | Dòng nguồn sai kiểu/miền hợp đồng (ngày `< 1582-10-15`, ngày lịch sai, tràn số, chuỗi quá dài, PK NULL/trùng); log ghi đủ mọi dòng lỗi (`schema_error_row`) | Sửa ở Oracle → `bronze_abandon_batch` → `daily` — [Quy trình 7.1](#71-bronze-dòng-sai-schemađịnh-dạng-bronze_schema_error) |
| `CONTRACT_DRIFT`, `SCHEMA_DRIFT`, `TARGET_SCHEMA_DRIFT`, `SCHEMA_CHANGED_DURING_BATCH` | Không | Cấu trúc cột bảng nguồn/đích khác hợp đồng đóng băng | Trả schema về cũ hoặc cập nhật hợp đồng rồi `mode=full` — [Quy trình 7.3](#73-bronze-thay-đổi-cấu-trúc-bảng-contract_drift-schema_drift-target_schema_drift-schema_changed_during_batch) |
| `DATA_QUALITY_FAILED`, `SOURCE_COUNT_MISMATCH`, `BRONZE_DELTA_AUDIT_FAILED` | Không | Số dòng đổi ở nguồn lệch số dòng nhận/upsert hoặc nội dung ghi lệch nguồn | Đọc log `bronze_audit` → xử lý nguyên nhân → `bronze_abandon_batch` → `daily` — [Quy trình 7.2](#72-bronze-lệch-số-dòng-data_quality_failed-source_count_mismatch-bronze_delta_audit_failed) |
| `UNDO_EXPIRED`, `ORA-01555`, `ORA-08180` *(category `history`)* | Không | Hết lịch sử undo Oracle cho mốc SCN cần đọc (Backfill quá 7 ngày) | Chọn mốc Backfill gần hơn hoặc `mode=full` — [Quy trình 7.4](#74-bronze-hết-lịch-sử-undo-oracle-undo_expired-ora-01555--category-history) |
| `WATERMARK_NOT_INITIALIZED` | Không | Chưa có baseline Bronze (ngay sau reset) | `bootstrap` → `mode=full` — [Quy trình 7.5](#75-bronze-chưa-có-baseline-watermark_not_initialized) |
| `RECOVERY_REQUIRED`, `LOCK_LOST`, `COMMIT_UNKNOWN`, `INCREMENTAL_RETRY_REQUIRED`, `BATCH_NOT_FOUND`, `PLAN_MISSING`, `BATCH_*` | Không | Batch trước bị ngắt giữa chừng, chưa rõ trạng thái ghi | Chạy `olist_recovery` (`diagnose`) → làm theo khuyến nghị — [Quy trình 7.6](#76-bronze-trạng-thái-dở-dang-recovery_required-lock_lost-commit_unknown) |
| `LOCK_BUSY` | **Có** | Có tiến trình Bronze khác đang giữ khóa | Chờ retry; lặp lại thì kiểm tra Spark UI — [Quy trình 7.7](#77-hạ-tầng-sau-khi-hết-retry-spark_no_workers-spark_submit_exit_n-lock_busy-silver_infra-gold_infra) |
| `SPARK_NO_WORKERS`, `SPARK_NO_WORKERS_DURING_RUN`, `SPARK_SUBMIT_EXIT_<n>` | **Có** | Cụm Spark không có/mất worker hoặc `spark-submit` thoát bất thường | Khởi động lại Spark → Clear task cùng run — [Quy trình 7.7](#77-hạ-tầng-sau-khi-hết-retry-spark_no_workers-spark_submit_exit_n-lock_busy-silver_infra-gold_infra) |
| `NO_NEW_SCN` | — | Không phải lỗi: Oracle chưa có SCN mới (`NO_CHANGES`) | Không cần thao tác |
| `INVALID_BACKFILL`, `MISSING_CONFIG` | Không | Mốc Backfill ở tương lai / bật Run Backwards hoặc thiếu biến `.env` | Sửa mốc Backfill hoặc bổ sung `.env` (rồi `up -d` Airflow) → trigger lại |

### 6.2 Silver và Gold (`*_silver_*`, `gold_*`)

| Mã lỗi | Tự retry | Ý nghĩa | Hướng xử lý & Quy trình |
|---|:--:|---|---|
| `SILVER_THRESHOLD` | Không | Một bảng có lỗi mới vượt ngưỡng (`dim`: `> 0,5%` & sàn `20`; `fact`: `> 2%` & sàn `100`; hoặc trần cứng `10%` khi lô `≥ 100`). Chặn publish toàn bộ, `main` giữ nguyên | Sửa nguồn → `silver_abandon` → `daily` — [Quy trình 7.8](#78-silver-vượt-ngưỡng-cách-ly-silver_threshold-cảnh-báo-quarantine_threshold) |
| `SILVER_STRUCTURAL`, `GOLD_STRUCTURAL` | Không | Lỗi cấu trúc: PK NULL/trùng, lỗi ép kiểu hoặc lệch schema | Do dữ liệu: sửa nguồn → `abandon` → `daily`; do code: báo DE — [Quy trình 7.9](#79-silvergold-lỗi-cấu-trúc-hoặc-audit-_structural-_audit) |
| `SILVER_AUDIT`, `GOLD_AUDIT` | Không | Test dbt/hợp đồng fail, đối soát bảo toàn lệch hoặc `main`/nhánh bị ghi chen | Xem bài test lỗi trong log audit — [Quy trình 7.9](#79-silvergold-lỗi-cấu-trúc-hoặc-audit-_structural-_audit) |
| `SILVER_BLOCKED`, `GOLD_BLOCKED` | Không | Run Silver/Gold cũ chưa đóng chặn run mới tại task `guard` | Xử lý run cũ (Clear / `resume_publish` / `abandon`) — [Quy trình 7.10](#710-run-cũ-chặn-run-mới-silver_blocked-gold_blocked-cảnh-báo-run_blocking) |
| `SILVER_UNCERTAIN_WRITER`, `GOLD_UNCERTAIN_WRITER` | Không | Mất khóa hoặc quá `execution_timeout`, không chắc writer cũ đã dừng | Kiểm tra writer đã tắt → Clear task — [Quy trình 7.11](#711-không-chắc-writer-cũ-đã-dừng-_uncertain_writer) |
| `SILVER_INFRA`, `GOLD_INFRA` | **Có** | Lỗi hạ tầng tạm thời (mất Thrift Server, lỗi container dbt; lưu ý lỗi cú pháp SQL/macro dbt cũng rơi vào nhóm này) | Khởi động lại Thrift/Spark → Clear task; nếu lỗi SQL thì báo DE — [Quy trình 7.7](#77-hạ-tầng-sau-khi-hết-retry-spark_no_workers-spark_submit_exit_n-lock_busy-silver_infra-gold_infra) |

### 6.3 DAG phục hồi (`olist_recovery`)

| Mã lỗi | Ý nghĩa | Hướng xử lý & Quy trình |
|---|---|---|
| `INVALID_PARAMS` | Tham số sai (thiếu `target_id`, chưa tick `confirm_writer_stopped`, JSON `record_pk` sai, `reason < 10` ký tự...) | Sửa tham số theo thông báo → trigger lại — [Quy trình 7.14](#714-tham-số-dag-phục-hồi-sai-invalid_params-nothing_to_reject-silver_run_active-recovery_plan_missing) |
| `NOTHING_TO_REJECT` | `quarantine_reject` không tìm thấy dòng `PENDING`/`DEAD` khớp điều kiện | Kiểm `target_id = run_id` của dòng lỗi và khóa còn mở — [Quy trình 7.14](#714-tham-số-dag-phục-hồi-sai-invalid_params-nothing_to_reject-silver_run_active-recovery_plan_missing) |
| `SILVER_RUN_ACTIVE` | Còn run Silver chưa đóng nên chưa cho `quarantine_reject` | Đóng/xử lý run Silver trước — [Quy trình 7.14](#714-tham-số-dag-phục-hồi-sai-invalid_params-nothing_to_reject-silver_run_active-recovery_plan_missing) |
| `RECOVERY_PLAN_MISSING` | Task hành động không đọc được kế hoạch từ `validate_and_diagnose` | Trigger lại `olist_recovery` từ đầu — [Quy trình 7.14](#714-tham-số-dag-phục-hồi-sai-invalid_params-nothing_to_reject-silver_run_active-recovery_plan_missing) |

### 6.4 Mã lý do cách ly mức dòng (`reason_code`)

Chỉ áp dụng cho từng dòng trong `iceberg.silver_quarantine.rejected_records` (không phải lỗi dừng run khi dưới ngưỡng):

| `reason_code` | Trạng thái đầu | Ý nghĩa vi phạm | Cách xử lý |
|---|:--:|---|---|
| `REQUIRED_NULL` | `DEAD` | Cột bắt buộc NULL hoặc chỉ gồm khoảng trắng (gồm cả đơn `delivered` thiếu `order_delivered_customer_date`) | Sửa ở Oracle (tự `RESOLVED`) hoặc `quarantine_reject` — [Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code) |
| `INVALID_FORMAT` | `DEAD` | Mã bưu chính không đủ 5 chữ số (`^[0-9]{5}$`) hoặc mã bang không gồm 2 chữ cái in hoa (`^[A-Z]{2}$`) | Sửa ở Oracle hoặc `quarantine_reject` ([Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code)) |
| `INVALID_RANGE` | `DEAD` | Số âm (giá/cước/kích thước/số kỳ), `review_score` ngoài 1–5, `order_item_id`/`payment_sequential < 1` | Sửa ở Oracle hoặc `quarantine_reject` ([Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code)) |
| `INVALID_DATE` | `DEAD` | Mốc ngày vượt quá `as_of + 7 ngày` (ngày dự kiến/`shipping_limit_date`: `+ 365 ngày`) hoặc đảo ngược thứ tự thời gian đơn hàng (`order_timestamp_sequence`) | Sửa ở Oracle hoặc `quarantine_reject` ([Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code)) |
| `INVALID_ORDER_STATUS`, `INVALID_PAYMENT_TYPE` | `DEAD` | Giá trị nằm ngoài danh mục nghiệp vụ hợp lệ (8 trạng thái đơn / 5 loại thanh toán) | Sửa ở Oracle hoặc `quarantine_reject` ([Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code)) |
| `ORPHAN_FK` | `PENDING` | Bản ghi cha chưa có trên Silver (cha đến muộn hoặc cha vừa bị cách ly) | Chỉ cần sửa/bổ sung bản ghi cha → tự **Auto-Replay** (tối đa 3 lượt / 72h); quá hạn mới cần Backfill hoặc chạm dòng con — [Quy trình 7.13](#713-dòng-bị-cách-ly-reason_code) |

---

## 7. Quy trình xử lý sự cố chi tiết (Incident Playbooks)

Mỗi quy trình theo đúng 4 bước chuẩn: **Dấu hiệu → Kiểm tra → Sửa từng bước → Xác nhận**.

### 7.0 Các thao tác vận hành tiêu chuẩn dùng chung

- **Lấy UUID của run/batch:** Xem cột `run_id` trên Grafana (*Lịch sử run* / *Run lỗi và dòng lỗi*), log task `guard`, bản tin Discord, hoặc chạy `olist_recovery` (`action=diagnose`).
- **Chẩn đoán chỉ đọc (`olist_recovery` — `action=diagnose`):** Airflow (`https://127.0.0.1:8081`) → DAG `olist_recovery` → **Trigger** → `action=diagnose` → Trigger. Đọc mục *"Khuyến nghị"* trong log task `validate_and_diagnose`.
- **Chạy hành động phục hồi (`olist_recovery`):** Trigger `olist_recovery` → chọn `action`, nhập `target_id` (UUID), tick `confirm_writer_stopped=true` nếu hành động yêu cầu (sau khi kiểm tra writer bên dưới), điền `reason` → Trigger. Đạt khi task hành động và `finalize_recovery` đều xanh.
- **Kiểm tra writer đã dừng hẳn** *(bắt buộc trước khi tick `confirm_writer_stopped=true`)*:
  ```bash
  docker ps --filter "name=lakehouse-silver-" --filter "name=lakehouse-gold-" --format "{{.Names}} ({{.Status}})"
  ```
  Kết quả phải **trống** (chạy giống nhau trên PowerShell, CMD và Bash), đồng thời trên Airflow không còn task nào của run đó ở trạng thái `running` hoặc `up_for_retry`.
- **Clear task trong cùng DAG run:** Airflow → `olist_lakehouse_pipeline` → tab **Grid** → bấm ô task lỗi → **Clear task** → chọn **Downstream** → Confirm.
- **Trigger run mới:** Airflow → `olist_lakehouse_pipeline` → **Trigger** → tab **Single Run** → `mode=daily` (hoặc `mode=full` + `confirm=FULL_RESYNC`) → Trigger.
- **Xác nhận sau khi khắc phục:** Run mới xanh 44/44 task; log `silver_commit`/`gold_commit` hợp lệ; panel *"Run lỗi và dòng lỗi"* sạch run cũ; Discord báo **RESOLVED**. Đối soát nhanh trên Trino:
  ```sql
  SELECT 'bronze' AS layer, count(*) AS orders_cnt FROM iceberg.bronze_olist.orders UNION ALL
  SELECT 'silver',          count(*)               FROM iceberg.silver.orders       UNION ALL
  SELECT 'gold',            count(*)               FROM iceberg.gold.fct_orders;
  ```

### 7.1 Bronze: dòng sai schema/định dạng (`BRONZE_SCHEMA_ERROR`)
- **Dấu hiệu:** `bronze_ingest` fail ngay; thông báo nêu rõ số dòng lỗi và từng bảng bị lỗi schema. Silver/Gold không chạy.
- **Kiểm tra:** Mở log task `bronze_ingest`, tìm sự kiện `schema_error_row` (liệt kê đầy đủ `table`, `record_pk`, `schema_errors`, giá trị dòng gốc) và `schema_errors_batch_summary`. Các lỗi phổ biến: `TIMESTAMP_OUT_OF_SCHEMA_RANGE` (ngày `< 1582-10-15`), `INVALID_CALENDAR_DATE`, tràn số, chuỗi vượt độ dài hợp đồng, PK NULL/trùng.
- **Sửa từng bước:**
  1. Phối hợp chủ nguồn `UPDATE` (hoặc `DELETE`) các dòng sai ngay tại Oracle `OLIST` (không sửa trực tiếp trong Bronze).
  2. Kiểm tra writer đã dừng ([Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung)) → chạy `olist_recovery` với `action=bronze_abandon_batch`, `target_id=<batch_id lỗi>`, `confirm_writer_stopped=true` (tự rollback các bảng lỡ ghi dở về `input_snapshots` trước batch và đánh `ABANDONED`).
  3. Trigger `olist_lakehouse_pipeline` với `mode=daily`.
- **Xác nhận:** Run mới xanh toàn bộ, cảnh báo **RESOLVED**, đối soát số dòng Trino khớp và các khóa vừa sửa xuất hiện trên Silver/Gold.

### 7.2 Bronze: lệch số dòng (`DATA_QUALITY_FAILED`, `SOURCE_COUNT_MISMATCH`, `BRONZE_DELTA_AUDIT_FAILED`)
- **Dấu hiệu:** `bronze_ingest` hoặc `bronze_audit` fail; cảnh báo `BATCH_NEEDS_ACTION` / `DATA_CHECK_FAILED`.
- **Kiểm tra:** Đọc log `bronze_audit` xem quy tắc nào fail (`delta_completeness`, `upsert_count`, `payload_equal`, `snapshot_batch_count`) và panel *"Bronze Delta Completeness"*. Kiểm tra chi tiết batch: `python -B tools/spark/run_ingest.py status --batch-id <batch_id>`.
- **Sửa từng bước:**
  1. Kiểm tra có tiến trình nạp lớn nào đang ghi song song vào Oracle không → chờ nạp xong.
  2. Nếu nghi có thao tác ghi/xóa tay trực tiếp vào bảng Bronze ngoài pipeline → **không tự sửa tay**, báo DE/Platform ([Mục 5.4](#54-quy-tắc-cấm-tuyệt-đối-hard-guardrails)).
  3. Nếu chưa rõ nguyên nhân → chuyển log `bronze_audit` cho DE.
  4. Sau khi xử lý nguyên nhân: kiểm tra writer đã dừng → chạy `olist_recovery` (`action=bronze_abandon_batch`, `confirm_writer_stopped=true`) → trigger `mode=daily`.
- **Xác nhận:** Run mới xanh toàn bộ, panel *Bronze Delta Completeness* chênh lệch `0`, Discord báo **RESOLVED**.

### 7.3 Bronze: thay đổi cấu trúc bảng (`CONTRACT_DRIFT`, `SCHEMA_DRIFT`, `TARGET_SCHEMA_DRIFT`, `SCHEMA_CHANGED_DURING_BATCH`)
- **Dấu hiệu:** `bronze_ingest` fail ngay, category `schema`.
- **Kiểm tra:** Đọc tên bảng/cột trong thông báo lỗi; đối chiếu cấu trúc Oracle hiện tại với [docs/de/contracts/source.md](de/contracts/source.md).
- **Sửa từng bước:**
  - Đổi cấu trúc do nhầm lẫn: hoàn trả cấu trúc Oracle về hợp đồng cũ → `bronze_abandon_batch` → `mode=daily`.
  - Đổi cấu trúc có chủ đích: báo DE cập nhật hợp đồng + model dbt → `bronze_abandon_batch` → trigger `mode=full`, `confirm=FULL_RESYNC`.
  - `SCHEMA_CHANGED_DURING_BATCH`: chờ DDL ở Oracle hoàn tất → `bronze_abandon_batch` → `mode=daily`.
- **Xác nhận:** Run mới xanh toàn bộ, đối soát Trino khớp, Discord **RESOLVED**.

### 7.4 Bronze: hết lịch sử undo Oracle (`UNDO_EXPIRED`, `ORA-01555`, … category `history`)
- **Dấu hiệu:** Backfill (hoặc `daily` sau thời gian dài ngừng chạy) fail báo undo Oracle đã hết hạn.
- **Sửa từng bước:**
  - Đang Backfill: chọn mốc `From` gần hơn (trong vòng **≤ 7 ngày**, tương ứng `undo_retention = 604800s`).
  - `daily` bị gián đoạn quá 7 ngày: trigger `olist_lakehouse_pipeline` với `mode=full`, `confirm=FULL_RESYNC` để dựng lại baseline mới.
- **Xác nhận:** Run mới xanh toàn bộ, đối soát Trino khớp và Discord **RESOLVED**.

### 7.5 Bronze: chưa có baseline (`WATERMARK_NOT_INITIALIZED`)
- **Dấu hiệu:** Ngay sau reset môi trường, mọi lượt `daily` fail ở `bronze_ingest`.
- **Sửa từng bước:** Chạy `python -B tools/spark/run_ingest.py bootstrap` (khi DB `lakehouse_control` trống) → trigger `olist_lakehouse_pipeline` với `mode=full`, `confirm=FULL_RESYNC`.
- **Xác nhận:** Run `full` xanh toàn bộ; các lượt `daily` sau hoạt động bình thường.

### 7.6 Bronze: trạng thái dở dang (`RECOVERY_REQUIRED`, `LOCK_LOST`, `COMMIT_UNKNOWN`)
- **Dấu hiệu:** `bronze_ingest` fail category `state` (thường sau khi container/Spark tắt đột ngột giữa batch).
- **Sửa từng bước:** Chạy `olist_recovery` với `action=diagnose`, sau đó làm đúng khuyến nghị trong log:
  - `bronze_recover_writer`: kiểm tra writer đã dừng → chạy `bronze_recover_writer` (`confirm_writer_stopped=true`) → chạy `bronze_abandon_batch` (nếu batch đã fail) hoặc trigger `mode=daily`.
  - `bronze_retry_batch`: dùng khi lỗi tạm thời đã hết để chạy tiếp đúng batch cũ.
  - `bronze_abandon_batch`: dùng khi batch chứa lỗi dữ liệu (tương tự [Quy trình 7.1](#71-bronze-dòng-sai-schemađịnh-dạng-bronze_schema_error)).
- **Xác nhận:** Run mới xanh toàn bộ, đối soát Trino khớp, Discord **RESOLVED**.

### 7.7 Hạ tầng sau khi hết retry (`SPARK_NO_WORKERS*`, `SPARK_SUBMIT_EXIT_<n>`, `LOCK_BUSY`, `SILVER_INFRA`, `GOLD_INFRA`)
- **Dấu hiệu:** Task đã tự retry 2 lần (2 → 4 phút) vẫn thất bại; nhận cảnh báo `BATCH_INFRA_FAILED`.
- **Kiểm tra:** Chạy `docker compose ps -a` tìm container dừng/`unhealthy`; xem `docker compose logs --tail 100 <service>` (`spark-master-1`, `spark-worker-*`, `spark-thrift-1`, `minio*`, `postgres`, `oracle`); kiểm tra worker `ALIVE` trên Spark UI.
- **Sửa từng bước:**
  1. Khởi động lại dịch vụ lỗi: `docker compose up -d <service>` và chờ trạng thái `healthy` (nếu OOM/đầy đĩa xem [Mục 1](#1-xử-lý-sự-cố-hạ-tầng--dịch-vụ-nền-platform)).
  2. Nếu `LOCK_BUSY` lặp lại: kiểm tra Spark UI chắc chắn không còn job Bronze cũ đang chạy.
  3. Nếu `*_INFRA` có `PARSE_SYNTAX_ERROR` / `AnalysisException` trong log dbt: đây là lỗi code SQL/macro → báo DE sửa trước khi làm bước 4.
  4. **Clear task** lỗi (kèm **Downstream**) trong **cùng DAG run** trên Airflow Grid ([Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung)).
- **Xác nhận:** Run xanh toàn bộ, số dòng không nhân đôi, Discord **RESOLVED**.

### 7.8 Silver: vượt ngưỡng cách ly (`SILVER_THRESHOLD`; cảnh báo `QUARANTINE_THRESHOLD`)
- **Dấu hiệu:** `<bảng>_silver_audit` fail; các bảng còn lại vẫn hoàn tất audit để hiển thị đủ lỗi; `silver_audit_gate` chặn toàn bộ publish; `main` Silver/Gold hoàn toàn nguyên vẹn.
- **Kiểm tra:** Đọc log audit (đầu vào / chấp nhận / lỗi mới / ngưỡng dừng / mã lỗi); mở panel Grafana *"Run lỗi và dòng lỗi"* hoặc truy vấn Trino:
  ```sql
  SELECT table_name, reason_code, count(*) AS cnt
  FROM iceberg.silver_quarantine.rejected_records
  WHERE run_id = '<run_id>'
  GROUP BY 1, 2 ORDER BY 3 DESC;
  ```
- **Sửa từng bước:**
  1. Sửa dữ liệu nguồn ở Oracle (`UPDATE`) theo `reason_code` ([Mục 6.4](#64-mã-lý-do-cách-ly-mức-dòng-reason_code)). *(Nếu nghiệp vụ xác nhận bỏ qua hoặc xóa ở Oracle thì xóa ở Oracle hoặc bỏ bước này.)*
  2. Kiểm tra writer đã dừng ([Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung)) → chạy `olist_recovery` với `action=silver_abandon`, `target_id=<run_id>`, `confirm_writer_stopped=true` (đánh `accepted_on_abandon=true` cho các dòng lỗi của run để không bị đếm lại vào ngưỡng).
  3. Trigger `olist_lakehouse_pipeline` với `mode=daily` — Silver đọc tích lũy từ checkpoint cũ, nhận ngay bản sửa mà **không cần chạy Full**.
- **Xác nhận:** Run mới xanh toàn bộ, các dòng đã sửa chuyển **`RESOLVED`**, Discord **RESOLVED**.

### 7.9 Silver/Gold: lỗi cấu trúc hoặc audit (`*_STRUCTURAL`, `*_AUDIT`)
- **Dấu hiệu:** Task write/audit/publish fail ngay, không retry.
- **Kiểm tra:** Mở log task tìm bài test fail (`FAIL ...`) hoặc cảnh báo `Snapshots changed during audit`, `main head diverged`, `Silver main heads khác checkpoint` (dấu hiệu có ghi chen ngoài pipeline).
- **Sửa từng bước:**
  - Do dữ liệu nguồn (PK NULL/trùng lọt qua): sửa Oracle → kiểm tra writer đã dừng → `silver_abandon` → `mode=daily`.
  - Do ghi tay ngoài pipeline vào Silver/Gold: **không sửa tay**, báo Platform/DE khôi phục bảng về snapshot của checkpoint rồi **Clear task** trong cùng DAG run.
  - Do lỗi bài test/hợp đồng trong code: báo DE, giữ nguyên run cho tới khi có bản sửa rồi **Clear task** (hoặc `abandon` + `daily` theo chỉ định của DE).
- **Xác nhận:** Run xanh toàn bộ, đối soát Trino khớp, Discord **RESOLVED**.

### 7.10 Run cũ chặn run mới (`SILVER_BLOCKED`, `GOLD_BLOCKED`; cảnh báo `RUN_BLOCKING`)
- **Dấu hiệu:** Run mới fail ngay ở `guard`: *"Có run silver/gold chưa xử lý: `<run_id>` (status, phase)"*.
- **Sửa từng bước:** Xử lý **run cũ đang chặn** (không tác động run mới):
  1. Run cũ lỗi hạ tầng có thể tiếp tục → **Clear task** lỗi (kèm Downstream) trên **DAG run cũ**.
  2. Run cũ dừng giữa pha publish (`phase=PUBLISH`) → chạy `olist_recovery` (`silver_resume_publish` hoặc `gold_resume_publish`, `target_id=<run_id cũ>`).
  3. Run cũ lỗi dữ liệu/không tiếp tục được → kiểm tra writer đã dừng → `silver_abandon` hoặc `gold_abandon` (`confirm_writer_stopped=true`).
  4. Sau khi run cũ đã đóng/hoàn tất, trigger run mới `mode=daily`.
- **Xác nhận:** Task `guard` của run mới xanh và pipeline chạy trọn vẹn.

### 7.11 Không chắc writer cũ đã dừng (`*_UNCERTAIN_WRITER`)
- **Kiểm tra & Sửa:** Kiểm tra danh sách container writer ([Mục 7.0](#70-các-thao-tác-vận-hành-tiêu-chuẩn-dùng-chung)) và trạng thái task trên Airflow. Nếu còn container `lakehouse-silver-*`/`lakehouse-gold-*`, chờ tự kết thúc (hoặc `docker stop <tên>` sau khi chắc chắn task Airflow đã dừng), rồi **Clear task** lỗi trong cùng DAG run. Nếu chưa rõ trạng thái, chạy `olist_recovery` (`action=diagnose`) trước.
- **Xác nhận:** Task chạy tiếp thành công, không trùng lặp dữ liệu.

### 7.12 Pipeline chưa chạy đúng giờ hoặc trễ SLA (`BATCH_OVERDUE`, `GOLD_SLA_MISSED`)
- **Kiểm tra:** Kiểm tra công tắc DAG `olist_lakehouse_pipeline` có đang bị **pause**; kiểm tra run 02:00 hôm nay đã sinh chưa / dừng ở task nào; chạy `docker compose ps airflow-scheduler airflow-worker` đảm bảo đều `healthy`.
- **Sửa từng bước:** Bật lại DAG nếu bị pause; khởi động lại `airflow-scheduler`/`airflow-worker` nếu `unhealthy`; nếu run 02:00 đang lỗi thì tra `error_code` ở [Mục 6](#6-tra-cứu-mã-lỗi) và xử lý theo quy trình tương ứng; nếu chưa có run nào thì trigger `mode=daily`.
- **Xác nhận:** Panel *"Gold: dữ liệu Oracle tới lúc"* hiển thị mốc hôm nay và cảnh báo Discord chuyển **RESOLVED**.

### 7.13 Dòng bị cách ly (`reason_code`)
- **Lỗi giá trị sửa được ở nguồn (`DEAD`):** `UPDATE` giá trị đúng tại Oracle → chờ lịch hoặc trigger `mode=daily` → dòng tự chuyển **`RESOLVED`** ([Mục 5.2 #7](#52-xử-lý-theo-kịch-bản)).
- **Lỗi khóa ngoại mồ côi (`ORPHAN_FK` / `PENDING`):** Chỉ cần sửa/bổ sung bản ghi cha ở Oracle rồi chạy `daily` — trong vòng **3 lượt** hoặc **72 giờ**, dòng con tự được **Auto-Replay** lên Silver và chuyển **`RESOLVED`** ([Mục 5.2 #12, #13](#52-xử-lý-theo-kịch-bản)). Chỉ khi đã quá hạn chuyển `DEAD` mới cần Backfill (≤ 7 ngày) hoặc `UPDATE` chạm dòng con.
- **Không sửa được / đã xóa ở nguồn:** Chạy `olist_recovery` (`action=quarantine_reject`, hướng dẫn cuối [Mục 5.2](#52-xử-lý-theo-kịch-bản)).

### 7.14 Tham số DAG phục hồi sai (`INVALID_PARAMS`, `NOTHING_TO_REJECT`, `SILVER_RUN_ACTIVE`, `RECOVERY_PLAN_MISSING`)
- `INVALID_PARAMS`: Đọc thông báo lỗi (thiếu `target_id`, chưa tick `confirm_writer_stopped`, JSON `record_pk` sai, `reason < 10` ký tự...) → sửa tham số → trigger lại.
- `NOTHING_TO_REJECT`: Kiểm `target_id` phải đúng `run_id` của **dòng lỗi** (cột `run_id` trên panel) và dòng vẫn đang `PENDING`/`DEAD`.
- `SILVER_RUN_ACTIVE`: Đóng/xử lý run Silver đang mở ([Quy trình 7.10](#710-run-cũ-chặn-run-mới-silver_blocked-gold_blocked-cảnh-báo-run_blocking)) rồi chạy lại `quarantine_reject`.
- `RECOVERY_PLAN_MISSING`: Trigger lại DAG `olist_recovery` từ đầu.
