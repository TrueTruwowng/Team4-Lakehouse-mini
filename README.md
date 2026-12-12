# Olist Data Lakehouse — Nhóm 4 (Fresher Data Engineer 2026)

Nền tảng **Data Lakehouse on-premise** đóng gói hoàn chỉnh bằng Docker Compose, xử lý dữ liệu thương mại điện tử Olist từ nguồn **Oracle OLTP** qua kiến trúc Medallion **Bronze → Silver → Gold** trên **Apache Iceberg Format v2** (Parquet nén ZSTD), điều phối tập trung bằng **Apache Airflow 3.4**, biến đổi và kiểm định chất lượng dữ liệu bằng **PySpark + dbt-spark** (Write–Audit–Publish 3 pha, Quarantine + Auto-Replay), phục vụ truy vấn phân tích qua **Trino 484** và giám sát/cảnh báo toàn trình bằng **Prometheus + Pushgateway + Grafana + Discord**.

- **Quy mô kiểm chứng:** `309.782` đơn hàng (`1,60 triệu` dòng ở Bronze & Silver, `1,81 triệu` dòng ở Gold trên **42 bảng Iceberg**, `31` model dbt, `305` bài kiểm thử dữ liệu).
- **Tính thống nhất & truy vết:** một mã định danh `UUID5` duy nhất xuyên suốt `bronze_batch_id` = `silver/gold run_id` = `quarantine` = `iceberg.ops.*` = cảnh báo Discord.
- **Độ tin cậy đã nghiệm thu:** **423/423 chỉ số KPI** khớp `100%` giữa Gold (Trino) và Oracle; **11/11 bảng** giữ nguyên tuyệt đối `main_snapshot` khi chạy lại; cách ly lỗi mức dòng, chặn công bố khi vượt ngưỡng, phục hồi không cần Full và tự động **Auto-Replay** dòng con `ORPHAN_FK`.

---

## 1. Kiến trúc hệ thống

![Kiến trúc hệ thống Olist Lakehouse](docs/architecture/lakehouse-architecture.png)

*(File nguồn chỉnh sửa trên draw.io: [docs/architecture/architecture-lakehouse.drawio.xml](docs/architecture/architecture-lakehouse.drawio.xml))*

| Lớp | Thành phần chính | Vai trò |
|---|---|---|
| **Nguồn dữ liệu** | Oracle Free `23.26.3` (`OLIST/FREEPDB1`) | Giả lập hệ thống OLTP doanh nghiệp (8 bảng, `undo_retention = 7 ngày` phục vụ đọc delta/backfill qua Flashback SCN) |
| **Lưu trữ & Catalog** | MinIO 4 node (bucket `lakehouse`) + PostgreSQL 16 (3 DB: `iceberg`, `lakehouse_control`, `airflow`) | Lưu trữ file Parquet/metadata Iceberg (MinIO), đăng ký bảng JDBC Catalog & sổ watermark/trạng thái chạy (PostgreSQL) |
| **Xử lý & Biến đổi** | Apache Spark `3.5.5` (Master + 2 Workers + Thrift Server) + `dbt-core 1.12.7` | PySpark ingest Oracle → Bronze (`MERGE UPSERT-only`); `dbt-spark` chạy WAP 3 pha (`write → audit → publish`) cho Silver & Gold |
| **Điều phối** | Apache Airflow `3.4.0` (CeleryExecutor + Redis 7.2) | Điều phối 3 DAG chuẩn hóa (`olist_lakehouse_pipeline`, `olist_recovery`, `olist_cleanup`) |
| **Phục vụ & BI** | Trino `484` (HTTPS + Password + RBAC) | Truy vấn SQL tốc độ cao cho Grafana BI, DBeaver và đối soát KPI (`trino_analyst` chỉ đọc) |
| **Giám sát & Cảnh báo** | Prometheus + Pushgateway + cAdvisor + Grafana `11.1.0` + Discord Webhook | `4` dashboard, `12` Prometheus targets, `15` quy tắc cảnh báo đẩy Discord kèm `run_id`, `error_code` và bản `RESOLVED` |

---

## 2. Data Lineage & Schema Mapping

![Data Lineage & Schema Mapping](docs/architecture/data-lineage-lakehouse.png)

*(File nguồn chỉnh sửa trên draw.io: [docs/architecture/data-lineage-lakehouse.drawio.xml](docs/architecture/data-lineage-lakehouse.drawio.xml))*

| Namespace Iceberg | Số bảng | Cơ chế ghi & kiểm soát chất lượng |
|---|---:|---|
| `iceberg.bronze_olist` | **8** | Ghi thẳng `MERGE INTO` (`UPSERT-only`, bỏ qua `DELETE` ở nguồn có ghi log). Quét lỗi schema đủ 8 bảng trong 1 lượt (`BRONZE_SCHEMA_ERROR`) và đối soát delta (`bronze_audit`). |
| `iceberg.silver` | **8** | **WAP 3 pha** trên nhánh `wap_silver_<uuid>`. Đọc tích lũy theo `_source_scn`, tự tách dòng lỗi mức dòng sang Quarantine. Cổng `silver_audit_gate` kiểm tra ngưỡng dừng (`dim` 0,5% sàn 20 dòng; `fact` 2% sàn 100 dòng; trần cứng 10%) trước khi `fast_forward` lên `main`. |
| `iceberg.silver_quarantine` | **1** | Bảng `rejected_records` ghi thẳng `main` (ngoài WAP). Dòng `ORPHAN_FK` nhận trạng thái `PENDING` và tự **Auto-Replay** ở lượt `daily` sau (tối đa 3 lượt / 72h); lỗi giá trị nhận `DEAD` và tự chuyển `RESOLVED` khi sửa nguồn (hoặc đóng bằng `REJECTED`). |
| `iceberg.gold` | **22** | **WAP 3 pha** theo 3 hạng `dims (7)` → `facts (4)` → `marts (11)` trên nhánh `wap_gold_<uuid>`, ghim cố định snapshot đầu vào từ Silver (`VERSION AS OF`). Phục vụ 10 câu hỏi nghiệp vụ (`Q01`–`Q10`, 35 chỉ số `M01`–`M35`). |
| `iceberg.ops` | **3** | Sổ vận hành `pipeline_runs`, `run_status`, `run_failures` phục vụ đối soát lịch sử chạy & hiển thị Grafana State Timeline. |

---

## 3. Hướng dẫn chạy lần đầu (First-Time Setup)

> **Yêu cầu môi trường:** Docker Desktop (Compose v2) được cấp tối thiểu **12 GiB RAM / 12 CPU** (khuyến nghị **16 GiB RAM / 16 CPU** khi bật đồng thời Oracle + Airflow + cAdvisor), Python `3.11+` và Git Bash / PowerShell. Toàn bộ lệnh bên dưới chạy tại thư mục gốc repository (nơi có `docker-compose.yml`).

### Bước 1 — Tạo `.env` và sinh các khóa bí mật

```bash
cp .env.example .env
```

Mở `.env`, thay toàn bộ mật khẩu mẫu (MinIO, PostgreSQL, Iceberg Catalog, Trino, Grafana, Oracle, Airflow, Redis — nên dùng chuỗi URL-safe cho mật khẩu DB/Redis) và sinh 3 khóa ngẫu nhiên bắt buộc:

```bash
# 1) Sinh AIRFLOW_FERNET_KEY (giữ cố định sau khi Airflow đã khởi chạy)
docker run --rm apache/airflow:3.4.0-python3.11 \
  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 2) Sinh AIRFLOW_API_JWT_SECRET
docker run --rm apache/airflow:3.4.0-python3.11 \
  python -c "import secrets; print(secrets.token_urlsafe(48))"

# 3) Sinh TRINO_INTERNAL_SHARED_SECRET
python -c "import secrets; print(secrets.token_hex(64))"
```

Kiểm tra tính hợp lệ của `.env`, tạo file Docker Secrets trong `.runtime/secrets/` (không commit) và kiểm tra cấu hình Compose:

```bash
python tools/platform/validate-env.py
python tools/platform/generate-secrets.py
python tools/platform/check-tls-certificates.py
docker compose config --quiet
```

### Bước 2 — Khởi động toàn bộ hạ tầng

```bash
# Bật đầy đủ: Stack lõi (MinIO, Postgres, Spark, Trino, Prometheus, Grafana) + Airflow + Oracle + cAdvisor
docker compose --profile airflow --profile oracle --profile resources up -d --build --wait --remove-orphans
```

> - Lần đầu khởi động Oracle Free và build image Airflow/dbt mất khoảng 3–5 phút.
> - Profile `tools` (`dbt`) là container chạy theo yêu cầu (không chạy nền); profile `vault` là tùy chọn (`docker compose --profile vault up -d --wait vault vault-init`).
> - Để dừng stack mà **giữ nguyên toàn bộ dữ liệu**, luôn dùng `down` (**tuyệt đối không dùng `down -v`**):
>   ```bash
>   docker compose --profile airflow --profile oracle --profile resources down
>   ```

### Bước 3 — Nạp dữ liệu Olist gốc vào Oracle & khởi tạo Control DB

Đặt 8 file CSV Olist gốc vào `tools/oracle/data/` (hoặc trỏ đường dẫn bất kỳ bằng `--data-dir`), cài driver Python cho host loader và nạp vào schema `OLIST/FREEPDB1`:

```bash
pip install -r tools/oracle/requirements.txt

# Kiểm tra hợp lệ 8 file CSV trước khi nạp
python tools/oracle/load_olist.py check --data-dir tools/oracle/data

# Nạp toàn bộ 8 bảng theo transaction, đối soát số dòng/PK/FK rồi commit
python tools/oracle/load_olist.py load --data-dir tools/oracle/data

# Khởi tạo bảng điều khiển Bronze (lakehouse_control trên PostgreSQL)
python -B tools/spark/run_ingest.py bootstrap
```

### Bước 4 — Chạy Baseline Full Load lần đầu

1. Mở **Airflow UI** tại `https://localhost:8081` (đăng nhập bằng `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` trong `.env`).
2. Bật (Unpause) DAG **`00 · Olist Lakehouse Pipeline` (`olist_lakehouse_pipeline`)**.
3. Nhấn **Trigger DAG** → chọn tab **Single Run** và điền tham số:
   - `mode`: `full`
   - `confirm`: `FULL_RESYNC`
4. Theo dõi toàn bộ 44 task hoàn tất (Bronze Full + khởi tạo watermark → Silver Full WAP → Gold WAP).
5. Kiểm tra nhanh trên **Grafana** (`https://localhost:3000`) và **Trino** (`https://localhost:8080`, xem chi tiết câu truy vấn KPI tại [tools/dbt/analyses/gold/README.md](tools/dbt/analyses/gold/README.md)).

> Muốn chạy từng bước thủ công qua DE CLI thay vì Airflow, xem [docs/de/runbooks/full-load.md](docs/de/runbooks/full-load.md).

---

## 4. Các bước vận hành hằng ngày

### 4.1 Ba DAG điều phối trên Airflow

![Đồ thị DAG olist_lakehouse_pipeline](docs/architecture/olist_lakehouse_pipeline-graph.png)

| DAG ID | Lịch chạy (giờ VN) | Chức năng & tham số chính |
|---|---|---|
| **`olist_lakehouse_pipeline`** | `02:00` hằng ngày *(SLA Gold trước 08:00)* | • **Single Run `mode=daily`** (mặc định): đọc delta Flashback SCN từ Oracle → Bronze → Silver tích lũy (kèm Quarantine + Auto-Replay) → Gold WAP.<br>• **Single Run `mode=full`** (`confirm=FULL_RESYNC`): nạp lại toàn phần 3 tầng.<br>• **Tab Backfill (`From → To`)**: chạy bù theo khoảng ngày trong giới hạn `undo_retention` Oracle (~7 ngày). |
| **`olist_recovery`** | Thủ công (`retries=0`) | Chẩn đoán và gỡ tắc sự cố an toàn (1 hành động/lần): `diagnose` *(luôn chạy trước)*, `bronze_recover_writer`, `bronze_retry_batch`, `bronze_abandon_batch`, `silver_abandon`, `gold_abandon`, `silver_resume_publish`, `gold_resume_publish`, `recover_state`, `quarantine_reject`. Chi tiết tại [docs/runbook.md](docs/runbook.md). |
| **`olist_cleanup`** | `03:00` hằng ngày | Xóa nhánh `wap_*` đã đóng > 7 ngày, dọn sổ lỗi cũ và expire snapshot Iceberg (`dry_run=true` mặc định; muốn xóa thật cần `dry_run=false` + `confirm=EXPIRE_SNAPSHOTS`). |

### 4.2 Cổng dịch vụ & Giao diện truy cập

| Dịch vụ | Địa chỉ truy cập (Loopback) | Ghi chú xác thực |
|---|---|---|
| **Airflow UI** | `https://localhost:8081` | Tài khoản quản trị trong `.env` (`AIRFLOW_ADMIN_*`) |
| **Grafana** | `https://localhost:3000` | `GRAFANA_ADMIN_*` — 4 dashboard (Overview, Pipeline, Platform, Business Q01–Q10) |
| **Trino UI / JDBC** | `https://localhost:8080` | HTTPS + Password (`trino_admin`, `trino_analyst` chỉ đọc, `trino_pipeline`) |
| **MinIO Console / S3 API** | `https://localhost:9001` / `https://localhost:9000` | Bucket `lakehouse`; pipeline dùng tài khoản riêng `lakehouse_reader`/`lakehouse_writer` |
| **Prometheus / Pushgateway** | `https://localhost:9090` / `https://localhost:9091` | Thu thập 12 targets & metric từng lượt chạy từ Airflow |
| **Spark Thrift UI / History** | `https://127.0.0.1:4040` / `https://127.0.0.1:18080` | Thrift JDBC nội bộ Docker tại `spark-thrift-1:10000` |
| **cAdvisor** *(profile `resources`)* | `https://localhost:8088` | Giám sát CPU/RAM/Disk các container |
| **PostgreSQL / Oracle** | `127.0.0.1:5432` / `127.0.0.1:1521` | PostgreSQL (`iceberg`, `lakehouse_control`, `airflow`); Oracle Service Name `FREEPDB1` |

> Tất cả kết nối HTTPS local dùng chứng chỉ tự ký tự sinh cho môi trường lab (trình duyệt sẽ hiển thị cảnh báo chứng chỉ tự ký).

---

## 5. Các bước chạy bộ Kịch bản kiểm thử (`tests/scenario/`)

Bộ kiểm thử thực địa gồm **3 kịch bản lớn** (lưu đầy đủ dữ liệu thử CSV tại `data/`, tách riêng thư mục log lúc lỗi `01_loi/` và lúc sửa nguồn/phục hồi `02_chay_sua_lai/`, kèm mục `Dòng log kiểm chứng chính` trong mọi `RUN.md`). Xem tổng quan tại [tests/scenario/README.md](tests/scenario/README.md).

Các script hỗ trợ chung (chạy từ gốc repo trên Git Bash):
- `tests/scenario/af.py`: trigger/clear DAG Airflow, chờ hoàn thành và xuất `RUN.md` + log chi tiết từng task.
- `tests/scenario/sql.sh`: thực thi file SQL trên Oracle (`ora`) hoặc Trino (`trino`) kèm mốc thời gian VN.

### 5.1 Kịch bản 1 — Chạy hằng ngày (`dailyrun`: `+200.000` đơn đạt chuẩn)

Mục tiêu: chứng minh pipeline nhận đủ dữ liệu thêm mới (`+10k` GĐ 0, `+190k` mới & `10k` cập nhật GĐ chính), `Oracle = Bronze = Silver = Gold` trên cả 8 bảng và **423/423 KPI** khớp `100%`. Chi tiết: [tests/scenario/dailyrun/README.md](tests/scenario/dailyrun/README.md).

```bash
# 1) Chụp số dòng & KPI baseline trước khi nạp
bash tests/scenario/dailyrun/run.sh counts truoc
bash tests/scenario/dailyrun/run.sh gold before

# 2) Nạp Giai đoạn 0 (+10.000 đơn đang xử lý) và chạy daily
bash tests/scenario/sql.sh ora tests/scenario/dailyrun/sql/40_load_seed.sql \
  tests/scenario/dailyrun/logs/03_chay_daily_chinh/01_load_seed_oracle.log
python tests/scenario/af.py trigger tests/scenario/dailyrun \
  03_chay_daily_chinh/02_daily_after_seed olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/dailyrun/run.sh counts sau-giai-doan-0
bash tests/scenario/dailyrun/run.sh gold after0

# 3) Nạp Giai đoạn chính (+190.000 đơn mới, 10.000 đơn cập nhật) và chạy daily
bash tests/scenario/sql.sh ora tests/scenario/dailyrun/sql/41_load_main.sql \
  tests/scenario/dailyrun/logs/03_chay_daily_chinh/03_load_main_oracle.log
python tests/scenario/af.py trigger tests/scenario/dailyrun \
  03_chay_daily_chinh/04_daily_after_main olist_lakehouse_pipeline '{"mode":"daily"}'

# 4) Đối soát số dòng 8 bảng & báo cáo 423/423 KPI Oracle vs Gold
bash tests/scenario/dailyrun/run.sh counts sau-giai-doan-chinh
bash tests/scenario/dailyrun/run.sh gold after1
bash tests/scenario/dailyrun/run.sh report
```

### 5.2 Kịch bản 2 — Chạy lại không nhân đôi (`idempotent`)

Mục tiêu: chứng minh (a) Clear & chạy lại cùng một DAG run đã commit (cùng UUID) trả về `ALREADY_DONE` và (b) chạy một lượt `daily` mới lúc nguồn không đổi trả về `NO_CHANGES`; **11/11 bảng** giữ nguyên `main_snapshot`, `0` khóa trùng. Chi tiết: [tests/scenario/idempotent/README.md](tests/scenario/idempotent/README.md).

```bash
# 1) Chụp snapshot main & số dòng 11 bảng trước khi chạy
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql \
  tests/scenario/idempotent/logs/01_truoc_khi_chay/01_snapshots_truoc.log

# 2) Clear toàn bộ một DAG run đã thành công (thay <airflow_run_id> thực tế) và chụp lại
python tests/scenario/af.py clear tests/scenario/idempotent \
  02_chay_lai_cung_run/02_clear_cung_run olist_lakehouse_pipeline <airflow_run_id>
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql \
  tests/scenario/idempotent/logs/02_chay_lai_cung_run/03_snapshots_sau_clear.log

# 3) Chạy lượt daily mới khi Oracle không thay đổi và chụp lại
python tests/scenario/af.py trigger tests/scenario/idempotent \
  03_chay_daily_khong_doi/04_daily_nguon_khong_doi olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql \
  tests/scenario/idempotent/logs/03_chay_daily_khong_doi/05_snapshots_sau_daily.log

# 4) Đối chiếu diff (kỳ vọng rỗng: 0 khác biệt)
diff <(grep "|" tests/scenario/idempotent/logs/01_truoc_khi_chay/01_snapshots_truoc.log | sort) \
     <(grep "|" tests/scenario/idempotent/logs/03_chay_daily_khong_doi/05_snapshots_sau_daily.log | sort)
```

### 5.3 Kịch bản 3 — Dữ liệu lỗi, Cách ly, Phục hồi & Auto-Replay (`bad_data`: `B1`–`B5`)

Mục tiêu: kiểm chứng trọn vẹn 5 nhóm tình huống lỗi thực tế (`B1`–`B5`, dữ liệu thử mang tiền tố `S3B-` kèm CSV đầu vào tại `tests/scenario/bad_data/data/`). Chi tiết từng lệnh SQL & log kiểm chứng: [tests/scenario/bad_data/README.md](tests/scenario/bad_data/README.md).

| Nhánh | Tình huống kiểm thử | Quy trình thực thi | Kết quả nghiệm thu |
|---|---|---|---|
| **B1** | Lỗi định dạng ngày năm `1500` ở Bronze | Chèn `10_b1_bad_ts1500.sql` → `daily` (fail `BRONZE_SCHEMA_ERROR`) → `olist_recovery` `diagnose` → sửa nguồn `11_b1_fix_ts.sql` → `bronze_abandon_batch` → `daily` | **PASS** — lên đủ Bronze/Silver/Gold không cần Full |
| **B2** | 10 dòng lỗi dưới ngưỡng trên 6 bảng + `quarantine_reject` | Chèn `20_b2_quarantine_under.sql` → `daily` (PASS, 10 dòng vào quarantine) → sửa 3 dòng `21_b2_fix_values.sql` → `daily` (`RESOLVED`) → `quarantine_reject` 1 dòng (`REJECTED`) | **PASS** — dòng sạch lên Silver/Gold, 10/10 dòng lỗi đúng trạng thái |
| **B3** | 1.500 đơn lỗi vượt ngưỡng, sửa bằng `UPDATE` | Chèn `30_b3_threshold_1500.sql` → `daily` (fail `SILVER_THRESHOLD`, chặn publish) → sửa `31_b3_fix_1500.sql` → `silver_abandon` → `daily` | **PASS** — 1.500 đơn + 3 dòng con lên đủ & tự `RESOLVED` không cần Full |
| **B4** | 1.200 đơn lỗi vượt ngưỡng + 1 đơn sạch, sửa bằng `DELETE` | Chèn `50_b4_threshold_del_1200.sql` → `daily` (fail `SILVER_THRESHOLD`) → xóa nguồn `51_b4_delete_1200.sql` → `silver_abandon` → `daily` | **PASS** — Bronze bỏ qua 1.200 `DELETE`, Silver giữ `DEAD` (`new_rejected=0`), 1 đơn sạch lên Gold |
| **B5** | 2 quy tắc DQ mở rộng (`delivered` thiếu ngày giao, duyệt < mua) + **Auto-Replay `PENDING`** | Chèn `60_b5_auto_replay_seed.sql` (2 đơn cha lỗi + 2 dòng con `ORPHAN_FK`) → `daily` (cách ly đủ 4 dòng) → chỉ sửa 1 đơn cha `61_b5_fix_parent_only.sql` *(không chạm `order_items`)* → `daily` | **PASS** — đơn cha và dòng con tự động **Auto-Replay** lên Silver/Gold (`RESOLVED`); dòng con còn lại tăng `retry_count=1` |

### 5.4 Kiểm thử tự động (Unit Tests & Giám sát)

```bash
# Chạy 63 unit tests cho Silver/Gold WAP, Quarantine, Auto-Replay và Airflow plugins/DAG
python -m pytest tests/de/test_wap_quarantine.py tests/airflow/ -v

# Kiểm tra 4 dashboard Grafana, 15 alert rules và 12 Prometheus targets
python tools/grafana/check_dashboards.py
```

---

## 6. Cấu trúc thư mục & Nơi lưu log

```text
lakehouse-nhom4/
├─ docker-compose.yml            # Toàn bộ stack; profile: airflow, oracle, resources, tools, vault
├─ .env.example                  # Mẫu biến môi trường → copy thành .env (không commit)
├─ .runtime/                     # Docker secrets & chứng chỉ TLS runtime (không commit)
├─ operator/
│  └─ reset_lakehouse.sh         # Reset dữ liệu đầu ra có kiểm tra phạm vi (giữ nguyên Oracle)
├─ tools/
│  ├─ airflow/                   # Dockerfile, dags/ (3 DAG), plugins/, config/, init/
│  ├─ dbt/                       # Project dbt: 31 models, 305 tests, macros/, analyses/, quality_policy.json
│  ├─ spark/                     # conf/spark-defaults.conf, jobs/ (PySpark ingest Oracle → Bronze)
│  ├─ oracle/                    # DDL OLIST, load_olist.py, init/, startup/ (undo_retention)
│  ├─ trino/                     # HTTPS, password/RBAC config, catalog Iceberg, queries/
│  ├─ minio/                     # nginx TLS proxy (cổng chung 4 node), init.sh
│  ├─ postgres/                  # Init 3 DB, RBAC reconciliation, TLS init
│  ├─ prometheus/                # prometheus.yml, web TLS config
│  ├─ grafana/                   # 4 dashboards JSON, 15 alerting rules, Discord contact points, check_dashboards.py
│  ├─ platform/                  # validate-env.py, generate-secrets.py, check-tls-certificates.py, healthcheck.sh
│  ├─ backup/                    # Script backup/restore PostgreSQL, Oracle, MinIO
│  └─ vault/                     # Vault tùy chọn (AppRole & dynamic PostgreSQL credential)
├─ tests/
│  ├─ airflow/                   # Unit tests cho DAG, callbacks, error classifier, recovery
│  ├─ de/                        # Unit tests cho WAP, Quarantine, Auto-Replay, dbt parse
│  ├─ oracle/                    # Unit tests cho loader CSV → Oracle
│  └─ scenario/                  # Bộ 3 kịch bản kiểm thử (dailyrun, idempotent, bad_data) kèm CSV & logs
├─ docs/
│  ├─ architecture/              # Sơ đồ Kiến trúc & Data Lineage (.drawio.xml + .png)
│  ├─ runbook.md                 # Runbook vận hành chuẩn SRE (16 kịch bản & 14 quy trình xử lý)
│  ├─ docker-guide.md            # Hướng dẫn Docker Compose, TLS, Secrets, Vault
│  ├─ prometheus.md / grafana.md # Hướng dẫn cấu hình & vận hành hệ thống giám sát
│  └─ de/                        # Hợp đồng dữ liệu, kiến trúc DE, runbook CLI & kiểm chứng labs
└─ .github/workflows/            # CI kiểm tra cấu hình
```

### Nơi lưu log từng công cụ

| Công cụ | Vị trí lưu log | Ghi chú |
|---|---|---|
| **Airflow** | Named volume `airflow_logs` (`/opt/airflow/logs`) | Xem trực tiếp trên Airflow UI (task → Logs) hoặc trích xuất bằng `tests/scenario/export_logs.py` |
| **Spark** | Named volume `spark_events` (`/opt/spark-events`) & daemon volumes | Đọc trên Spark History Server (`https://127.0.0.1:18080`) |
| **dbt** | `tools/dbt/logs/` | `runs/state.json`, `runs/history/*.json`, log `silver/`/`gold/` và `dbt.log` |
| **Trino** | `tools/trino/logs/` | `log/http-request.log`; server log ra stdout (`docker compose logs trino`) |
| **Grafana / MinIO proxy** | `tools/grafana/logs/`, `tools/minio/logs/` | `grafana.log`, nginx `error.log`; 4 node MinIO log ra stdout |
| **PostgreSQL, Oracle, Prometheus, Pushgateway** | Stdout container | Xem bằng `docker compose logs -f <service>` |

---

## 7. Ma trận Image Docker & Runtime

| Thành phần | Image / Phiên bản | Ghi chú |
|---|---|---|
| MinIO (4 node) / `mc` / Nginx proxy | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` / `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` / `nginx:1.27.5-alpine` | Cụm 4 node Erasure Coding + cổng HTTPS chung |
| PostgreSQL | `postgres:16-alpine` | Phục vụ 3 DB độc lập: `iceberg`, `lakehouse_control`, `airflow` |
| Apache Spark | `tabulario/spark-iceberg:3.5.5_1.8.1` | 1 Master, 2 Workers, 1 Thrift Server, 1 History Server (Python 3.11, PySpark 3.5.5, pandas 2.2.3, pyarrow 18.0.0) |
| dbt-spark | Build từ `tools/dbt/Dockerfile` (`dbt-core==1.12.7`, `dbt-spark[PyHive]==1.10.3`) | Kết nối `spark-thrift-1:10000` |
| Apache Airflow & Redis | Build từ `apache/airflow:3.4.0-python3.11` (Spark provider `5.3.4`) & `redis:7.2-bookworm` | CeleryExecutor, đồng bộ phiên bản Python/PySpark/pandas/pyarrow với Spark |
| Trino | `trinodb/trino:484` | HTTPS + Password Auth + File-based RBAC |
| Oracle Free *(tùy chọn)* | `gvenzl/oracle-free:23.26.3-slim-faststart` | Nguồn OLTP giả lập (`FREEPDB1`) |
| Prometheus / Pushgateway / Grafana / cAdvisor | `v2.53.0` / `v1.11.5` / `11.1.0` / `v0.60.6` | Toàn bộ endpoint scrape qua HTTPS |
| HashiCorp Vault *(tùy chọn)* | `hashicorp/vault:1.18.5` | Lab AppRole & dynamic PostgreSQL credential |

---

## 8. Mục lục tài liệu nhanh

| Nhu cầu | Tài liệu |
|---|---|
| Xử lý sự cố, tra mã lỗi & phục hồi chuẩn SRE | **[docs/runbook.md](docs/runbook.md)** |
| Dựng hạ tầng Docker Compose, TLS, Secrets & Vault | **[docs/docker-guide.md](docs/docker-guide.md)** |
| Giám sát Prometheus, Pushgateway, Grafana & Discord Alerting | [docs/prometheus.md](docs/prometheus.md), [docs/grafana.md](docs/grafana.md), [docs/grafana-config-guide.md](docs/grafana-config-guide.md) |
| Kiểm thử kịch bản & đối soát KPI (KB1, KB2, KB3) | **[tests/scenario/README.md](tests/scenario/README.md)** |
| Chạy thủ công DE CLI (Full, Incremental, Recovery) | [docs/de/runbooks/full-load.md](docs/de/runbooks/full-load.md), [incremental.md](docs/de/runbooks/incremental.md), [recovery.md](docs/de/runbooks/recovery.md) |
| Thiết kế DE, hợp đồng WAP/Quarantine & bảng cơ chế | [docs/de/README.md](docs/de/README.md), [silver-wap-quarantine.md](docs/de/contracts/silver-wap-quarantine.md), [mechanisms.md](docs/de/mechanisms.md) |
| Nạp dữ liệu nguồn Oracle & SQL KPI Trino Q01–Q10 | [tools/oracle/README.md](tools/oracle/README.md), [tools/dbt/analyses/gold/README.md](tools/dbt/analyses/gold/README.md) |
| Reset dữ liệu đầu ra có kiểm soát (giữ Oracle) | [operator/README.md](operator/README.md) |
