# Hướng dẫn Docker Compose và giao diện quản lý container

Hướng dẫn Platform: Docker Compose và giao diện container. Người triển khai pipeline DE lần đầu đi theo [Full load liền mạch](de/runbooks/full-load.md); lệnh tại đó chỉ bật các dịch vụ cần thiết.

## Yêu cầu

- Đã cài đặt và khởi động Docker Desktop (Docker Engine và Compose v2).
- Đã clone repository này về máy.
- Đủ bộ nhớ và dung lượng đĩa cho các dịch vụ bạn định bật. Airflow và Oracle bổ sung nhiều container tiêu tốn bộ nhớ.

Chạy các lệnh bên dưới từ thư mục gốc của repository, nơi có file `docker-compose.yml`.

## 1. Cấu hình môi trường

Trong PowerShell, tạo file cấu hình môi trường trên máy:

```powershell
Copy-Item .env.example .env
```

Mở `.env` và thay các giá trị mẫu bằng giá trị riêng, đủ mạnh. Tối thiểu, hãy đặt giá trị thật cho:

- `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD`
- `MINIO_READONLY_ACCESS_KEY` / `MINIO_READONLY_SECRET_KEY`
- `MINIO_READWRITE_ACCESS_KEY` / `MINIO_READWRITE_SECRET_KEY`
- `POSTGRES_ADMIN_USER` và `POSTGRES_ADMIN_PASSWORD`
- `ICEBERG_CATALOG_USER` và `ICEBERG_CATALOG_PASSWORD`
- `GRAFANA_ADMIN_USER` và `GRAFANA_ADMIN_PASSWORD`
- `TRINO_ADMIN_PASSWORD`, `TRINO_ANALYST_PASSWORD`, `TRINO_PIPELINE_PASSWORD` và `TRINO_PROMETHEUS_PASSWORD`
- `TRINO_TLS_KEYSTORE_PASSWORD` và `TRINO_INTERNAL_SHARED_SECRET`

Nếu đã có `.env` từ trước, hãy bổ sung các biến mới từ `.env.example` vào file hiện tại; không chép đè để tránh mất cấu hình riêng.

Không commit hoặc chia sẻ file `.env` vì file này chứa thông tin đăng nhập. Tạo một giá trị ngẫu nhiên dài cho `TRINO_INTERNAL_SHARED_SECRET`. Có thể tạo bằng PowerShell:

```powershell
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 64
$rng.GetBytes($bytes)
[BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
$rng.Dispose()
```

Chép kết quả vào `.env`. Compose tự tạo một chứng chỉ TLS tự ký để dùng trong môi trường local. Chứng chỉ này không dành cho môi trường production; trình duyệt sẽ cảnh báo vì chứng chỉ chưa được CA tin cậy.

Các profile tùy chọn Airflow và Oracle cần thêm thông tin xác thực. Với Airflow, hãy tạo `AIRFLOW_FERNET_KEY` và `AIRFLOW_API_JWT_SECRET`, đồng thời đặt mật khẩu database, Redis và tài khoản quản trị Airflow. Nên dùng mật khẩu an toàn cho URL (chữ cái, chữ số, `_`, `-`) cho database và Redis; nếu có ký tự đặc biệt, hãy percent-encode các ký tự đó.

Tạo hai giá trị Airflow riêng biệt bằng Docker (PowerShell):

```powershell
# Sinh AIRFLOW_FERNET_KEY
docker run --rm apache/airflow:3.4.0-python3.11 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Sinh AIRFLOW_API_JWT_SECRET
docker run --rm apache/airflow:3.4.0-python3.11 python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Chép từng kết quả vào biến tương ứng trong `.env`. Giữ các giá trị này bí mật; không commit `.env` hoặc chia sẻ kết quả trong ảnh/log. **Giữ ổn định `AIRFLOW_FERNET_KEY` sau khi Airflow đã lưu connections/variables**: nếu đổi key, Airflow có thể không giải mã được các giá trị đã mã hóa. Việc xoay key cần có quy trình giải mã/mã hóa lại theo hướng dẫn Airflow, không chỉ sửa `.env`.

Kiểm tra cấu hình Compose và môi trường trước khi khởi chạy:

```powershell
docker compose config --quiet
```

Nếu Compose báo thiếu biến, hãy kiểm tra `.env` nằm trong thư mục gốc repository và đã điền các giá trị bắt buộc.

Host-facing UI and database ports are bound to `127.0.0.1` where possible:

- PostgreSQL
- Trino
- Airflow
- MinIO API/Console
- Prometheus, Pushgateway and Grafana
- Spark UI and History Server
- cAdvisor
- Oracle
- Vault

Kiểm tra toàn bộ mật khẩu và secret mà không in giá trị ra terminal:

```powershell
python tools/platform/validate-env.py
```

Sau khi `.env` đã được xác thực, tạo Docker Secret runtime files cho các init service:

```powershell
python tools/platform/generate-secrets.py
```

Kiểm tra inventory chứng chỉ local-TLS:

```powershell
python tools/platform/check-tls-certificates.py
```

Các file này nằm trong `.runtime/secrets/` và được `.gitignore` loại khỏi Git.
`.env` là nguồn bootstrap local; Docker Secret mount là lớp delivery cho container.
Vault là source of truth tùy chọn và được cấu hình ở phần [Vault và Docker Secrets](#vault-và-docker-secrets).

Các init service đã tách command dài ra script trong `tools/<tool>/`:

- `tools/minio/init.sh`
- `tools/trino/init-auth.sh`
- `tools/trino/init-tls.sh`
- `tools/airflow/init/init-airflow-db.sh`
- `tools/airflow/init/init-airflow.sh`

Healthcheck Compose được tập trung tại `tools/platform/healthcheck.sh`; Compose chỉ chọn target, ví dụ `thrift`, `postgres`, `redis`, `spark-master` hoặc `airflow-scheduler`.

## 2. Khởi chạy stack

Khởi chạy stack mặc định ở chế độ nền và chờ các bước kiểm tra tình trạng sẵn sàng:

```powershell
docker compose up -d --wait
```

Stack mặc định gồm MinIO, PostgreSQL, Spark, Trino, Prometheus, Pushgateway và Grafana. Có thể khởi chạy các dịch vụ tùy chọn bằng profile:

```powershell
# Bổ sung Airflow và các dịch vụ Celery (đồng thời build image Airflow)
docker compose --profile airflow up -d --build --wait

# Bổ sung Oracle cùng các dịch vụ mặc định
docker compose --profile oracle up -d --wait

# Bổ sung Vault local bootstrap và seed secret
docker compose --profile vault up -d --wait vault vault-init

# Bật cả Airflow và Oracle
docker compose --profile airflow --profile oracle up -d --build --wait

# Bổ sung cAdvisor để theo dõi tài nguyên máy chủ/container
docker compose --profile resources up -d --wait
```

`dbt` là dịch vụ chạy theo yêu cầu trong profile `tools`. Ví dụ, sau khi Spark đã chạy:

```powershell
docker compose --profile tools run --rm --no-deps dbt debug
```

debug chỉ kiểm kết nối; build Silver/Gold dùng vars và thứ tự trong [Full load](de/runbooks/full-load.md), không chạy model bằng vars tự đoán.

## 3. Quản lý container trong Docker Desktop

1. Mở Docker Desktop và chọn **Containers**.
2. Tìm ứng dụng Compose có tên **lakehouse**.
3. Mở rộng ứng dụng để xem các service cùng trạng thái hoạt động/sức khỏe.
4. Chọn một service để xem log, mở shell hoặc xem thông tin chi tiết. Dùng các nút điều khiển trên dòng để dừng, chạy hoặc khởi động lại từng container.
5. Để quản lý toàn bộ stack từ terminal, dùng các lệnh bên dưới thay vì dừng từng service riêng lẻ.

Các lệnh Compose thường dùng:

```powershell
docker compose ps -a                 # liệt kê service, bao gồm cả container chạy một lần đã thoát
docker compose logs -f               # theo dõi log của tất cả service
docker compose logs -f grafana       # theo dõi log của một service
docker compose stop                  # dừng container nhưng giữ lại chúng
docker compose start                 # chạy lại các container đã dừng
docker compose down                  # dừng, xóa container và network; giữ named volume
```

Sau khi sửa cấu hình Compose hoặc build lại image, áp dụng thay đổi bằng lệnh:

```powershell
docker compose config --quiet
docker compose up -d --build --force-recreate --wait
```

`--force-recreate` tạo lại container để đọc lại giá trị mới trong `.env` và `docker-compose.yml`; `docker compose up -d` có thể giữ nguyên container nếu Compose không phát hiện thay đổi. Thêm các cờ `--profile` tương ứng nếu bạn đang chạy dịch vụ tùy chọn. Ví dụ, khi sửa cấu hình Airflow:

```powershell
docker compose --profile airflow up -d --build --force-recreate --wait
```

Để tạo lại một service duy nhất:

```powershell
docker compose up -d --force-recreate <service-name>
```

Sau khi áp dụng, có thể kiểm tra giới hạn bộ nhớ runtime:

```powershell
docker compose ps -q | ForEach-Object {
    docker inspect --format '{{.Name}} mem_limit={{.HostConfig.Memory}}' $_
}
```

### Giới hạn CPU/RAM đã cấu hình

Stack mặc định sử dụng `mem_limit` và `cpus` để tránh một container chiếm toàn bộ Docker Desktop.

| Nhóm container | Memory limit | CPU limit |
|---|---:|---:|
| PostgreSQL | 384 MiB | 1 CPU |
| Redis | 128 MiB | 0.25 CPU |
| Four MinIO nodes | 384 MiB/node | 0.5 CPU/node |
| Spark Master | 512 MiB | 0.5 CPU |
| Spark Worker | 1 GiB/worker | 1 CPU/worker |
| Spark Thrift | 2 GiB | 1.5 CPU |
| Spark History | 512 MiB | 0.5 CPU |
| Trino | 2 GiB | 2 CPU |
| Vault | 512 MiB | 0.5 CPU |
| Airflow API/Scheduler/DAG/Worker/Triggerer | 512 MiB–1 GiB | 0.5–1 CPU |
| Prometheus/Grafana | 512 MiB/256 MiB | 0.5 CPU |
| Pushgateway and proxies | 128 MiB | 0.25–0.5 CPU |

Spark mặc định tăng `spark.cores.max` từ `1` lên `2` để benchmark job nhanh hơn.
Airflow worker vẫn concurrency `1` để tránh nhiều Spark job cùng chạy và tăng
resource spike. Giới hạn CPU không thay thế việc test job thật; nếu Spark job
cần nhiều core, giảm bớt profile Airflow/Oracle/Prometheus trước hoặc tăng Docker
Desktop CPU allocation.

### Khi thay đổi `.env`

Thay đổi `.env` chỉ cập nhật container đã chạy sau khi container đó được tạo lại. Không cần xóa named volume cho thay đổi thông thường của biến cổng, bộ nhớ hoặc image. Tuy nhiên, một số tài khoản lưu trong volume database hoặc storage không tự đổi khi `.env` thay đổi:

- PostgreSQL chạy script khởi tạo chỉ khi volume `postgres_catalog_data` còn trống. Nếu đã tồn tại, đồng bộ role bằng bootstrap idempotent hoặc `ALTER ROLE ... PASSWORD`; giá trị mới trong `.env` không tự cập nhật mật khẩu PostgreSQL hiện hữu.
- Trino TLS tạo lại keystore nếu password hiện tại không mở được volume keystore hiện hữu.
- MinIO `tools/minio/init.sh` reconcile reader/writer đã tồn tại. Sau khi tạo lại Docker Secret và init service, cần chạy kiểm tra RBAC để xác nhận account/policy.
- Grafana không tự đổi mật khẩu admin trong database hiện hữu.

`docker compose down` dừng và xóa container/network nhưng giữ named volume. `docker compose down -v` xóa toàn bộ volume và dữ liệu lab; chỉ dùng khi chủ ý bắt đầu lại từ dữ liệu rỗng.

## 4. Mở giao diện dịch vụ

Truy cập các URL sau trên máy đang chạy Docker:

| Dịch vụ | Địa chỉ | Ghi chú |
|---|---|---|
| MinIO Console | <https://localhost:9001> | Đăng nhập bằng `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD`. Chấp nhận cảnh báo chứng chỉ local. |
| Grafana | <https://localhost:3000> | Đăng nhập bằng `GRAFANA_ADMIN_USER` và `GRAFANA_ADMIN_PASSWORD`. |
| Prometheus | <https://localhost:9090> | Xem metrics và các target được scrape tại `/targets`. |
| Pushgateway | <https://localhost:9091> | Nhận metrics từ các batch job. |
| Trino | <https://localhost:8080> | Đăng nhập bằng `trino_admin`, `trino_analyst` hoặc `trino_pipeline` và mật khẩu tương ứng trong `.env`. Chấp nhận cảnh báo chứng chỉ tự ký trong môi trường local. |
| Spark Thrift UI | <https://127.0.0.1:4040> | Metrics và giao diện của Thrift Server qua TLS proxy. |
| Spark History Server | <https://127.0.0.1:18080> | Xem lại các Spark application đã hoàn tất qua TLS proxy. |
| Airflow | <https://localhost:8081> | Chỉ khả dụng khi bật profile `airflow`; đăng nhập bằng tài khoản quản trị Airflow đã cấu hình. |
| Vault | <https://127.0.0.1:8200> | Chỉ khả dụng khi bật profile `vault`; local AppRole bootstrap qua TLS proxy. |
| cAdvisor | <https://127.0.0.1:8088> | Chỉ khả dụng khi bật profile `resources`, qua TLS proxy. |

Một số cổng đã publish không phải giao diện web:

- MinIO API: `https://localhost:9000`
- PostgreSQL catalog: `127.0.0.1:5432` (chỉ bind trên máy cục bộ)
- Oracle: `localhost:1521` (chỉ khả dụng khi bật profile `oracle`)

Spark Thrift/JDBC dùng endpoint nội bộ Docker `spark-thrift-1:10000`; dbt kết nối từ cùng Docker network. Compose hiện chưa publish cổng JDBC 10000 ra host.

Nếu cổng đã được sử dụng, hãy đổi giá trị `*_PORT` tương ứng trong `.env`, sau đó tạo lại các service bị ảnh hưởng bằng `docker compose up -d`.

### Các role truy cập

| Dịch vụ | Tài khoản | Quyền |
|---|---|---|
| MinIO | `MINIO_ROOT_USER` | Quản trị MinIO; chỉ dùng để quản trị hoặc khởi tạo. |
| MinIO | `MINIO_READONLY_ACCESS_KEY` | Đọc và liệt kê object trong bucket `lakehouse`. |
| MinIO | `MINIO_READWRITE_ACCESS_KEY` | Đọc, ghi và xóa object trong bucket `lakehouse`; dùng bởi Spark, Airflow và Trino. |
| PostgreSQL | `POSTGRES_ADMIN_USER` (mặc định `postgres_admin`) | Tài khoản quản trị/superuser trong database `iceberg`; chỉ dùng khởi tạo và bảo trì. Mật khẩu: `POSTGRES_ADMIN_PASSWORD`. |
| PostgreSQL | `ICEBERG_CATALOG_USER` (mặc định `iceberg_app`) | Role ứng dụng không superuser, dùng bởi Spark và Trino để lưu metadata JDBC Catalog. Database: `iceberg`. Mật khẩu: `ICEBERG_CATALOG_PASSWORD`. |
| PostgreSQL | `AIRFLOW_DB_USER` (mặc định `airflow_svc`) | Chỉ dùng khi bật profile `airflow`; chủ sở hữu database riêng `airflow`, không dùng chung role catalog. Mật khẩu: `AIRFLOW_DB_PASSWORD`. |
| Trino | `trino_admin` | Đọc/ghi mọi schema Iceberg và truy cập catalog `system`. |
| Trino | `trino_analyst` | Chỉ đọc dữ liệu trong catalog `iceberg`. |
| Trino | `trino_pipeline` | Đọc/ghi dữ liệu trong catalog `iceberg`. |
| Trino | `prometheus` | Chỉ đọc system information để Prometheus scrape metrics; không có quyền catalog. |
| Vault lab | `lakehouse-app` policy | Đọc các nhóm secret PostgreSQL, MinIO, Trino, Airflow và Grafana; không dùng root token cho workload. |

Để kết nối từ DBeaver trên máy host, chọn PostgreSQL với Host `localhost`, Port `${POSTGRES_PORT}` (mặc định `5432`), Database `iceberg`, Username `ICEBERG_CATALOG_USER` hoặc `POSTGRES_ADMIN_USER`, cùng mật khẩu tương ứng trong `.env` hoặc Docker Secret. Database chỉ publish trên loopback (`127.0.0.1`). Trong DBeaver local-lab, cấu hình SSL ở chế độ `require` hoặc `verify-full`; nếu dùng `verify-full`, xuất CA bằng `docker compose run --rm --no-deps postgres-tls-init cat /certs/ca.crt > postgres-ca.crt` rồi đăng ký file đó vào truststore của máy host. Từ container trong Compose network, hostname PostgreSQL là `postgres`, cổng `5432`.

Quyền Trino được kiểm tra theo username đã xác thực; user khác bị từ chối truy cập catalog. Policy MinIO không cấp quyền ra ngoài bucket `lakehouse`. `tools/minio/init.sh` reconcile cả MinIO reader/writer đã tồn tại sau khi chạy lại init service, nhưng thay đổi secret vẫn yêu cầu chạy reconcile và kiểm tra audit.

Kết nối Trino CLI từ bên trong container (CLI sẽ hỏi mật khẩu):

```powershell
docker compose exec trino trino --server https://localhost:8443 --user trino_analyst --password --insecure
```

### Vault và Docker Secrets

Vault và Docker Secrets có vai trò khác nhau:

- Docker Secrets là cơ chế delivery; container nhận secret qua `/run/secrets/...`
  hoặc bind-mounted runtime file.
- Vault là source of truth; Vault lưu static secrets, áp dụng policy, ghi audit và
  là nền tảng cho dynamic database credentials hoặc PKI sau này.

Khởi tạo lab:

```powershell
python tools/platform/generate-secrets.py
docker compose --profile vault up -d --wait vault vault-init
python tools/platform/check-rbac.py --component vault
```

Vault lab dùng:

- URL: `https://127.0.0.1:8200`
- Storage: local in-memory dev storage; no persistence guarantee
- Authentication: AppRole credentials under `.runtime/vault/`
- KV mount: `lakehouse`
- Audit: `/vault/audit/vault-audit.log` in the `vault_audit` volume
- Dynamic PostgreSQL role: `iceberg_app_dynamic`

Vault local hiện dùng dev storage và fixed bootstrap token. AppRole limits workload
access after bootstrap, but restart can reset Vault state and the init container
recreates the configuration. Production requires persisted storage, unseal bằng
KMS/HSM, external TLS, audit shipping và secret rotation.

## 5. Tắt stack và bảo toàn dữ liệu

Dừng và xóa container nhưng giữ lại named volume bằng lệnh:

```powershell
docker compose down
```

Named volume giữ lại các object MinIO, dữ liệu PostgreSQL catalog, trạng thái Grafana và dữ liệu bền vững khác khi tạo lại container.

**Cảnh báo:** `docker compose down -v` xóa named volume và toàn bộ dữ liệu lab được lưu trong đó. Chỉ dùng lệnh này khi bạn chủ ý muốn xóa sạch dữ liệu để bắt đầu lại.

Khi cần xử lý sự cố, hãy bắt đầu bằng các lệnh:

```powershell
docker compose ps -a
docker compose logs --since 30m <service-name>
```

Thay `<service-name>` bằng tên service Compose, ví dụ `minio`, `spark-thrift-1` hoặc `grafana`. Nếu khởi chạy thất bại, hãy kiểm tra log và trạng thái sức khỏe, xác nhận các giá trị trong `.env`, đồng thời kiểm tra xung đột cổng.


## 6. Bộ image được cấu hình

| Thành phần | Image | Ghi chú |
|---|---|---|
| MinIO (4 node) | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | Bản fork cộng đồng; `minio/minio` đã ngừng phát hành trên Docker Hub |
| Tạo bucket | `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` | |
| Cổng MinIO | `nginx:1.27.5-alpine` | |
| Iceberg catalog DB | `postgres:16-alpine` | JDBC Catalog; tài khoản JDBC không phải admin; PostgreSQL lưu đăng ký bảng, Iceberg files nằm trên MinIO |
| Spark | `tabulario/spark-iceberg:3.5.5_1.8.1` | Tag `3.5.1_1.5.2` của lab mẫu không còn |
| Spark Standalone | `tabulario/spark-iceberg:3.5.5_1.8.1` | Một master, hai workers và một Thrift Server thuộc stack mặc định; Thrift dùng Standalone, Bronze qua launcher vẫn dùng `local[2]` |
| Trino | `trinodb/trino:484` | HTTPS + password authentication; file-based access control |
| Airflow | build `tools/airflow/Dockerfile` từ `apache/airflow:3.4.0-python3.11` | CeleryExecutor; PostgreSQL metadata DB riêng và Redis broker |
| Redis | `redis:7.2-bookworm` | Broker nội bộ cho Celery, TLS enabled, không publish port |
| Vault (tùy chọn) | `hashicorp/vault:1.18.5` | Local bootstrap lab; in-memory storage, AppRole và audit |
| Oracle (tùy chọn) | `gvenzl/oracle-free:23.26.3-slim-faststart` | Bản Free, miễn phí |
| dbt | build từ `tools/dbt/Dockerfile` (`dbt-core==1.12.7`, `dbt-spark[PyHive]==1.10.3`) | Kết nối Spark Thrift Server; quy trình build ở Full load |
| Prometheus / Pushgateway / Grafana | `prom/prometheus:v2.53.0` / `prom/pushgateway:v1.11.5` / `grafana/grafana:11.1.0` | |
| cAdvisor (tùy chọn) | `ghcr.io/google/cadvisor:v0.60.6` | |

Phiên bản runtime đã được pin:

| Thành phần | Python | Spark/PySpark | pandas | pyarrow | Provider |
|---|---|---|---|---|---|
| Spark | 3.11 | 3.5.5 | 2.2.3 | 18.0.0 | — |
| Airflow | 3.11 | 3.5.5 | 2.2.3 | 18.0.0 | Spark provider 5.3.4 |
| dbt | 3.11 | SQL qua Thrift | — | — | dbt-core 1.12.7; dbt-spark 1.10.3 |

### Phiên bản runtime Python/Spark

| Thành phần | Python | Spark/PySpark | Ghi chú |
|---|---|---|---|
| Spark Master/Worker/Thrift | 3.11.13 | Spark/PySpark 3.5.5 | Runtime thực thi PySpark |
| Airflow worker/API/scheduler | 3.11.18 | PySpark 3.5.5 | Spark provider pinned tại 5.3.4 |
| dbt | 3.11.18 | Spark SQL qua Thrift | Không chạy PySpark executor trực tiếp |

Spark, Airflow và dbt đều sử dụng Python 3.11. PySpark phải bằng 3.5.5 ở Spark
và Airflow. Provider
`6.3.4` đã bị thay bằng `5.3.4` vì provider mới yêu cầu pyspark-client 4.x.

## 7. Vị trí log theo dịch vụ

| Công cụ | Nơi lưu log | Nội dung |
|---|---|---|
| Airflow | named volume `airflow_logs` (`/opt/airflow/logs`) | Log task/scheduler/DAG processor — xem trên Airflow UI (task → Logs) |
| Spark | Event log: named volume `spark_events` (`/opt/spark-events`); daemon log riêng theo service, xem [bảng log DE](de/control.md) | History Server đọc event log khi được bật; Thrift, History, master và hai workers có volume daemon log riêng |
| Trino | `tools/trino/logs/` (mount `/data/trino/var`) | `log/http-request.log`, `run/launcher.pid`; server log ra stdout |
| dbt | `tools/dbt/logs/` | `dbt.log` (dbt tự ghi) |
| Grafana | `tools/grafana/logs/` | `grafana.log` |
| MinIO (cổng nginx) | `tools/minio/logs/` | `error.log` của nginx; 4 node MinIO log ra stdout |
| PostgreSQL, Oracle, Prometheus, Pushgateway | `tools/<tool>/logs/` để trống | Log ra stdout: `docker compose logs <service>` |

Spark và Airflow ghi nhiều file/file lớn nên dùng named volume (nhanh hơn bind mount trên Windows/WSL2, không lỗi quyền). Cần lấy file làm minh chứng: `docker compose cp spark-thrift-1:/opt/spark-events ./docs/evidence/spark-events` hoặc `docker compose cp airflow-worker:/opt/airflow/logs ./docs/evidence/airflow-logs`. `docker compose down -v` xóa cả các volume log này.

Docker Desktop (Windows/macOS) tự tạo thư mục log khi `up`. Trên Linux, container chạy bằng user không phải root (Trino, Grafana) có thể cần cấp quyền ghi cho thư mục log tương ứng.

Log pipeline DE cụ thể và cách đọc sổ chạy: [control/log](de/control.md). Bộ image trên ghi cấu hình repo; trạng thái nghiệm thu DE ở [labs](de/labs/README.md), không suy ra mọi service đã được kiểm chứng.
