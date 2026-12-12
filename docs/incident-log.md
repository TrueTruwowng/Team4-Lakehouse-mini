# Nhật ký sự cố

Ghi mọi sự cố thật ngay khi gặp (nguồn cho slide 14 và vấn đáp). Không ghi sự cố giả định.

## [YYYY-MM-DD HH:MM] <tên ngắn>
- **Hiện tượng:**
- **Phát hiện bằng:** (cảnh báo Grafana / dashboard / dbt test / log)
- **batch_id:**
- **Nguyên nhân gốc:**
- **Khắc phục:**
- **Phòng ngừa:**
- **Owner xử lý:**
- **Minh chứng:** `docs/evidence/...`

---

## [2026-11-20] PostgreSQL catalog không publish được cổng 5432
- **Hiện tượng:** `docker compose up` dừng giữa chừng, container `postgres` không khởi động:
  `Error response from daemon: ports are not available: exposing port TCP 127.0.0.1:5432 -> 127.0.0.1:0: listen tcp4 127.0.0.1:5432: bind: An attempt was made to access a socket in a way forbidden by its access permissions.`
- **Phát hiện bằng:** output `docker compose up`.
- **batch_id:** không áp dụng (lần khởi động stack đầu tiên trên máy Trường).
- **Nguyên nhân gốc:** máy Windows đã cài sẵn PostgreSQL 18 chạy dạng service (`postgresql-x64-18`, StartType Automatic) đang lắng nghe `0.0.0.0:5432`. Kiểm tra bằng `Get-NetTCPConnection -LocalPort 5432 -State Listen` → tiến trình `postgres` của Windows, không phải container.
- **Khắc phục:** dừng service bằng PowerShell quyền Admin: `Stop-Service postgresql-x64-18; Set-Service postgresql-x64-18 -StartupType Manual`, rồi `up` lại. (Cách thay thế không cần dừng service: đặt `POSTGRES_PORT=5433` trong `.env` — compose publish `127.0.0.1:${POSTGRES_PORT:-5432}:5432`; các container vẫn dùng `postgres:5432` nội bộ.)
- **Phòng ngừa:** trước lần `up` đầu tiên trên máy mới, kiểm tra các cổng host của stack (9000, 9001, 5432, 4040, 18080, 10000, 8080, 8081, 1521, 9090, 9091, 3000, 8088) còn trống; thêm mục "port bị chiếm" vào `docs/runbook.md`.
- **Owner xử lý:** Chu Anh Trường (DO) — môi trường máy cá nhân.
- **Minh chứng:** chưa chụp; thông báo lỗi trích ở trên.

## [2026-11-20] Cụm MinIO không lên do mật khẩu root quá ngắn
- **Hiện tượng:** `minio4` ở trạng thái `Restarting (1)`, các node còn lại khởi động lại theo vòng; `minio`, `minio-init`, Spark, Trino phía sau không lên được.
- **Phát hiện bằng:** `docker compose ps -a` → `docker compose logs minio4`:
  `FATAL Unable to validate credentials inherited from the shell environment: Invalid credentials` — `HINT: MINIO_ROOT_USER length should be at least 3, and MINIO_ROOT_PASSWORD length at least 8 characters`.
- **batch_id:** không áp dụng.
- **Nguyên nhân gốc:** `.env` cục bộ đặt `MINIO_ROOT_PASSWORD` dài 4 ký tự (MinIO yêu cầu ≥ 8). `MINIO_READONLY_SECRET_KEY`, `MINIO_READWRITE_SECRET_KEY` cũng dài 4 ký tự — sẽ lỗi tiếp ở bước `minio-init` tạo user.
- **Khắc phục:** đặt lại các secret MinIO ≥ 8 ký tự (khuyến nghị ≥ 12, chỉ chữ + số) trong `.env`, `up` lại → 4 node + `minio` `healthy`, `minio-init` Exited (0).
- **Phòng ngừa:** ghi độ dài tối thiểu ngay cạnh từng biến trong `.env.example`; cân nhắc bước kiểm tra độ dài secret trước khi `up` (script/CI). `.env.example` thuộc DP — báo Quang.
- **Owner xử lý:** Chu Anh Trường (sửa `.env` cục bộ); Nguyễn Minh Quang (DP) — ghi chú trong `.env.example`.
- **Minh chứng:** chưa chụp; log trích ở trên.

## [2026-11-20] trino-tls-init lỗi do mật khẩu keystore quá ngắn
- **Hiện tượng:** `trino-tls-init` Exited (1) → Trino không có keystore TLS để khởi động.
- **Phát hiện bằng:** `docker compose ps -a` → `docker compose logs trino-tls-init`:
  `keytool error: java.lang.Exception: Key password must be at least 6 characters`.
- **batch_id:** không áp dụng.
- **Nguyên nhân gốc:** `TRINO_TLS_KEYSTORE_PASSWORD` trong `.env` dài 4 ký tự; `keytool` yêu cầu ≥ 6.
- **Khắc phục:** đặt lại mật khẩu ≥ 6 ký tự (khuyến nghị ≥ 12), `up` lại → `trino-tls-init` Exited (0).
- **Phòng ngừa:** như sự cố MinIO ở trên (ghi độ dài tối thiểu trong `.env.example`, kiểm tra trước khi `up`).
- **Owner xử lý:** Chu Anh Trường (sửa `.env` cục bộ); Nguyễn Minh Quang (DP) — ghi chú trong `.env.example`.
- **Minh chứng:** chưa chụp; log trích ở trên.

## [2026-11-20] Trino khởi động lại liên tục: permission denied khi ghi pid
- **Hiện tượng:** `trino` ở trạng thái `Restarting (1)`; `docker compose up --wait` báo `container lakehouse-trino-1 is unhealthy`. Các service khác đã `healthy`.
- **Phát hiện bằng:** `docker compose logs trino`:
  `ERROR: pid file is not writeable: path /data/trino/var/run/launcher.pid is invalid: mkdir /data/trino/var/run: permission denied`.
- **batch_id:** không áp dụng.
- **Nguyên nhân gốc:** khi cấu trúc lại repo (`tools/<tool>/logs/`), compose mount `./tools/trino/logs:/data/trino/var/log`. Để tạo điểm mount lồng này Docker tự tạo thư mục cha `/data/trino/var` thuộc `root`; Trino chạy bằng user `trino` nên không tạo được `var/run` để ghi pid.
- **Khắc phục:** đổi mount thành `./tools/trino/logs:/data/trino/var` (mount cả `var/`, không còn thư mục cha do Docker tạo), `docker compose up -d --wait trino` → `Up (healthy)`; log ghi ra `tools/trino/logs/log/http-request.log`.
- **Phòng ngừa:** không bind mount vào thư mục con của data-dir khi container chạy bằng user không phải root — mount đúng thư mục mà tiến trình sở hữu; sau mỗi lần đổi mount, chạy `up` và kiểm tra `docker compose ps` trước khi đẩy lên nhánh chung.
- **Owner xử lý:** Chu Anh Trường (DO) — thay đổi cấu trúc thư mục log.
- **Minh chứng:** chưa chụp; log trích ở trên.

## [2026-11-30] Incremental báo ORA-30052: watermark cũ quá hạn undo (UNDO_RETENTION của PDB chỉ 900 s)
- **Hiện tượng:** incremental không đọc được khoảng thay đổi từ watermark. Lần 28/11 09:12 UTC batch `4fe67a72-eee6-4345-8e69-63040bb30f6b` (`scn_from=8558550`, `source_scn=11588852`) ở trạng thái `FAILED` với lỗi `ORA-30052` tại `delta.py:52` (`delta_count`). Lần 30/11 truy vấn Flashback chỉ đọc `VERSIONS BETWEEN SCN 11592668 AND MAXVALUE` trên cả 7 bảng nghiệp vụ đều báo `ORA-30052: invalid lower limit snapshot expression` (SCN hiện tại 12670004). Dù Oracle không có dữ liệu mới, job vẫn không thể chứng minh "không có thay đổi" nên không skip.
- **Phát hiện bằng:** cột `error` của `ingestion_batches`/`ingestion_run_tables` trong `lakehouse_control`; truy vấn Flashback chỉ đọc bằng sqlplus; `v$system_parameter`.
- **batch_id:** `4fe67a72-eee6-4345-8e69-63040bb30f6b` (FAILED, 28/11); watermark lúc kiểm tra: `11592668`.
- **Nguyên nhân gốc:** `UNDO_RETENTION` của PDB `FREEPDB1` (nơi chứa schema OLIST) là **900 s** (`v$system_parameter`: `con_id=3`, `value=900`, `isdefault=FALSE`) dù `10_undo_retention.sql` đã đặt 604800 s, vì script chỉ chạy `ALTER SYSTEM` ở CDB root (`con_id=0`); giá trị ở root không áp xuống PDB đã có giá trị riêng. Chính log của script cũng in `FREEPDB1 undo: UNDOTBS1 retention=NOGUARANTEE undo_retention=900`. Thêm nữa, thư mục `tools/oracle/startup` chỉ được mount vào container khi container được tạo lại (lần tạo lại 30/11 01:30 UTC). Dữ kiện hỗ trợ giả thuyết (không đo trực tiếp giá trị lúc đó): mốc `scn_from` của lần lỗi 28/11 đã cũ khoảng 50 giờ (incremental trước chạy 26/11 06:40), còn lần thành công 28/11 09:54 chỉ cách baseline vừa tạo khoảng 9 phút (< 900 s).
- **Khắc phục:** (1) đặt `ALTER SYSTEM SET UNDO_RETENTION = 604800 SCOPE = BOTH` **trong `FREEPDB1`** bằng tài khoản `SYSTEM` (xác nhận `v$parameter` = 604800 ở root và PDB); (2) chạy DAG `olist_bronze_backfill` (`full_resync`, `set_as_baseline=true`) tạo baseline mới `f7f26021-3513-4dd1-a4d9-f590a4d36249` (SCN 12683507); (3) chạy incremental lại thành công: batch `fefa2f8c-eaea-44d2-9c87-d08b10cf6654`, `12683507 → 12685257`, 8/8 bảng `EMPTY`. Watermark cũ không dời tay vì sẽ bỏ qua im lặng thay đổi trong khoảng thiếu.
- **Phòng ngừa:** `10_undo_retention.sql` đặt `UNDO_RETENTION` cả trong `FREEPDB1`; sau mỗi lần tạo lại container Oracle kiểm tra tham số ở **cả root và PDB**; chạy incremental định kỳ với khoảng cách < retention (7 ngày); rule Grafana `batch-stale` (tuổi lần thành công cuối > chu kỳ của DAG + 1800 s) và `batch-needs-action` (nhóm `history`) báo sớm.
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán, đặt tham số, chạy backfill. Nguyễn Minh Quang (DP): script/compose Oracle.
- **Minh chứng:** chưa chụp ảnh; số liệu nằm trong `ingestion_batches`, `ingestion_watermarks` và log Oracle (`FREEPDB1 undo: ... undo_retention=900`).

## [2026-11-30] Reset lakehouse dừng giữa chừng: tài khoản MinIO lakehouse_writer bị Access Denied sau khi tạo lại stack
- **Hiện tượng:** `operator/reset_lakehouse.sh --yes` dừng ở bước 2/5 với `RESET DỪNG: Trino: ICEBERG_FILESYSTEM_ERROR`. Lúc dừng: Spark/dbt/Airflow đã bị dừng (bước 1), mới xóa 1/16 bảng (`bronze_olist.customers`), còn 15 bảng, 224 object và database `lakehouse_control`. Trino liệt kê được bảng nhưng đọc lỗi `Error accessing metadata file`. (Mã thoát `0` hiện ra ở lần chạy nền là của lệnh `tail` ở cuối pipe, không phải của script.)
- **Phát hiện bằng:** log Trino: `S3 HEAD request failed ... Status Code: 403` trên một file `snap-*.avro`; thử bằng `mc` trong container tạm: root và `lakehouse_reader` đọc/liệt kê được cùng file, riêng `lakehouse_writer` báo `Access Denied`; `mc admin user info` cho thấy user `enabled` và đã gắn policy `lakehouse-readwrite`; nội dung policy trong MinIO giống hệt `tools/minio/policies/lakehouse-readwrite.json`.
- **batch_id:** không áp dụng (lỗi hạ tầng; dữ liệu Bronze trước đó vẫn đọc được, `orders` 298.485 dòng ở ba Full snapshot cũ).
- **Nguyên nhân gốc:** chưa xác định chắc. Dữ kiện: ngay trước đó stack được tạo lại bằng compose mới (`docker compose --profile airflow --profile oracle up -d --remove-orphans`, `minio-init` chạy lại: "read-write user already exists", gắn lại policy), và sau đó tài khoản writer bị từ chối dù policy đúng. Đặt lại secret của user theo `.env` và gắn lại policy thì hết lỗi, nên **nghi ngờ** secret lưu trong MinIO lệch với `.env` hoặc trạng thái IAM của user không đồng bộ sau khi tạo lại cụm. `minio-init` bỏ qua user đã tồn tại nên không bao giờ cập nhật secret.
- **Khắc phục:** (1) `mc admin user add <writer> <secret từ .env>` rồi `mc admin policy attach lakehouse-readwrite --user <writer>` bằng root; (2) kiểm tra bằng chính tài khoản writer (`mc ls`, `mc cat`) và bằng Trino (`SELECT count(*)`); (3) chạy lại `reset_lakehouse.sh --yes` (script tự lập kế hoạch lại 15 bảng còn lại): "RESET HOÀN TẤT: catalog 0 bảng/view, lakehouse 0 object/upload, control đã xóa"; (4) bật lại stack, `run_ingest.py bootstrap`, rồi DAG `olist_bronze_backfill` nạp Full v5.
- **Phòng ngừa:** sau mỗi lần tạo lại stack, kiểm tra `mc ls` bằng tài khoản writer trước khi chạy job ghi hoặc reset; đề xuất để `minio-init` luôn đặt lại secret theo `.env` (không bỏ qua user đã có); chạy `reset_lakehouse.sh --dry-run` trước và đọc kỹ mã thoát của chính script (không để `| tail` che mất).
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán, khôi phục, chạy lại reset. Nguyễn Minh Quang (DP): `minio-init`/IAM MinIO.
- **Minh chứng:** chưa chụp ảnh; log Trino, kết quả `mc` và log reset ngày 30/11 (`/tmp` cục bộ).

## [2026-12-01 09:08] Gold lỗi khi chạy từ Airflow: `Read-only file system` khi ghi log launcher
- **Hiện tượng:** DAG tổng `olist_lakehouse_pipeline`: Bronze và Silver thành công, task Gold fail. Run Gold `ca152097-4fa4-4f61-bb96-f64fbde87161` (Silver run `02dc82aa-a2f6-40fc-8d85-7637a0b5edd0`, SCN `14806204`) ở trạng thái `FAILED`, `checks.recovery_required=true`, lỗi `OSError: [Errno 30] Read-only file system: '.../tools/dbt/logs/gold/ca152097-....log'`. Run chết 26 ms sau khi bắt đầu, trước khi worker Gold khởi động. Airflow lần thử lại chọn `retry --run-id` rồi dừng không retry tiếp vì run bị đánh dấu cần xác minh writer.
- **Phát hiện bằng:** DAG tổng `failed` ở task Gold; `run_gold.py status` (cột `error`); log task `gold_full` của Airflow.
- **batch_id:** Bronze/Silver cùng đợt: Silver run `02dc82aa-a2f6-40fc-8d85-7637a0b5edd0`; Gold run lỗi `ca152097-4fa4-4f61-bb96-f64fbde87161`.
- **Nguyên nhân gốc:** do chính thay đổi hạ tầng cùng ngày: để launcher Silver/Gold chạy được trong worker Airflow, repo được mount vào worker ở chế độ chỉ đọc (`:ro`). `run_gold.py` ghi log mỗi run vào `tools/dbt/logs/gold/<run_id>.log` (trong repo) nên bị từ chối ghi. Silver không ghi vào repo nên chạy được. Lỗi không phải do dữ liệu hay Spark; chưa có bảng Gold nào bị ghi.
- **Khắc phục:** (1) thêm mount ghi được riêng cho `tools/dbt/logs` vào `airflow-worker` (phần còn lại của repo vẫn chỉ đọc, đã kiểm: `touch` thư mục logs/gold thành công, `touch` ngoài thư mục đó báo Read-only); (2) tạo lại container `airflow-worker`; (3) xác minh không có container writer Gold nào đang chạy (`docker ps` không có `lakehouse-gold-run-*`), rồi `run_gold.py retry --run-id ca152097-... --confirm-writer-stopped`: run mới `8a4a9dc7-767b-43bd-b728-00b730146a97` `SUCCEEDED`, 8 bảng Gold, từ Silver run `02dc82aa-...`.
- **Phòng ngừa:** khi mount repo vào container chạy launcher, liệt kê mọi đường dẫn launcher ghi vào repo (ở đây `tools/dbt/logs/gold`) và mở ghi đúng các thư mục đó; kiểm bằng một lần chạy thật cả Silver lẫn Gold trước khi coi hạ tầng là xong (lần kiểm Gold đầu tiên chỉ thấy `ALREADY_BUILT` nên không chạm đường ghi log). DAG không tự retry run có `recovery_required` (cố ý), người vận hành phải xác minh writer.
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán, sửa mount, khôi phục run. Nguyễn Minh Quang (DP): file `docker-compose.yml` (phần worker Airflow) được sửa theo yêu cầu của Trường.
- **Minh chứng:** chưa chụp ảnh; `run_gold.py status` (run `ca152097` FAILED, `8a4a9dc7` SUCCEEDED), log task Airflow `olist_gold_full_pipeline`.

## [2026-12-01 09:59] Trino bị OOM-kill khi Grafana chạy truy vấn trên Gold; Grafana báo `lookup trino: no such host`
- **Hiện tượng:** panel dashboard Business Questions báo `trino: query failed ... dial tcp: lookup trino on 127.0.0.11:53: no such host`. Container `lakehouse-trino-1` ở trạng thái `Exited (137)`, `OOMKilled=true`, `RestartCount=0` (chính sách `restart: "no"` nên không tự bật lại). Lúc chết log Trino vẫn đang quét `gold.fact_orders`, `fact_order_items`, `dim_products`.
- **Phát hiện bằng:** ảnh lỗi trên Grafana; `docker ps -a`; `docker inspect` (OOMKilled, ExitCode 137).
- **batch_id:** không áp dụng.
- **Nguyên nhân gốc:** repo chưa có `tools/trino/etc/jvm.config`, nên Trino dùng mặc định của image `trinodb/trino:484`: heap = 80% RAM container (`-XX:MaxRAMPercentage=80`); container giới hạn `mem_limit: 2g` nên chỉ còn ~0,4 GiB cho bộ nhớ ngoài heap (code cache 256 MB, buffer đọc Parquet, luồng) và cgroup giết container khi chạy nhiều truy vấn. Tải gây ra là bài kiểm tra các truy vấn dashboard dồn lên Gold (thêm datasource Trino cho Grafana cùng ngày).
- **Khắc phục:** thêm `tools/trino/etc/jvm.config` (giữ các cờ của image, hạ heap xuống 60% rồi 50%) và mount vào service `trino` trong `docker-compose.yml`; bật lại Trino. Sau khi sửa, 37 truy vấn của dashboard chạy xong mà Trino không bị giết (một số lần chạy vẫn lỗi vì sự cố MinIO bên dưới, không phải OOM). `docker stats` vẫn cho thấy Trino dùng ~2,03 GiB/2 GiB (không tách được phần cache); chưa kết luận 50% là đủ.
- **Phòng ngừa:** đặt `jvm.config` cho mọi dịch vụ JVM có giới hạn RAM; cân nhắc `restart: unless-stopped` cho Trino và tăng `mem_limit` nếu dashboard mở nhiều panel cùng lúc; Grafana nạp panel đồng thời nên cần kiểm tải thật khi thêm datasource.
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán. Nguyễn Minh Quang (DP): file `tools/trino/etc/` và compose bị sửa thay Quang, cần Quang xác nhận.
- **Minh chứng:** chưa chụp ảnh; `docker inspect lakehouse-trino-1` (OOMKilled=true, 137), log Trino.

## [2026-12-01 13:30] Docker Desktop tắt đột ngột; sau khi bật lại MinIO node `minio3` từ chối tài khoản `READWRITE` (Access Denied ngắt quãng)
- **Hiện tượng:** engine Docker biến mất giữa lúc chạy kiểm tra (`failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`); `wsl -l -v` cho thấy `docker-desktop` và `Ubuntu` đều `Stopped`; mọi container thoát mã 255. Bật lại Docker Desktop và `docker compose --profile airflow --profile oracle --profile resources up -d` thì stack lên, nhưng truy vấn Trino lỗi ngắt quãng: `EXTERNAL: Error opening Iceberg split s3://lakehouse/warehouse/gold/fact_order_reviews/...: Failed to open S3 file`, `Error accessing metadata file for table gold.dim_customers`; log Trino có `S3Exception ... AccessDeniedException`.
- **Phát hiện bằng:** log Grafana (plugin trino-datasource) và log Trino; thử trực tiếp bằng `mc ls` từ container `minio-init` đến từng node: tài khoản `READWRITE` (tài khoản Trino dùng) **bị từ chối 6/6 lần trên đúng `minio3`**, bình thường trên `minio`, `minio1`, `minio2`, `minio4`; tài khoản `READONLY` bình thường trên cả 5 địa chỉ.
- **batch_id:** không áp dụng (không có batch nào chạy lúc đó).
- **Nguyên nhân gốc:** chưa xác định chắc. Dữ kiện: cụm MinIO 4 node vừa bị tắt đột ngột cùng engine Docker; `mc admin info` báo 4/4 node và ổ đĩa OK; object bị báo lỗi đọc được nguyên vẹn qua `mc cat` (4.459 byte); chỉ riêng việc cấp quyền của `READWRITE` sai ở một node. Giống sự cố 2026-11-30 (Access Denied sau khi tạo lại stack), nên **nghi ngờ** thông tin IAM trên `minio3` lệch sau lần tắt không sạch. Nginx chia tải qua cả 4 node nên khoảng 1/4 yêu cầu của Trino, Spark và Airflow có thể bị từ chối ngẫu nhiên. Chưa rõ vì sao Docker Desktop tắt.
- **Khắc phục:** (Trường đồng ý) `docker restart lakehouse-minio3-1` (chỉ node này). Kiểm lại bằng `mc ls` từ container `minio-init` tới 5 địa chỉ (`minio`, `minio1`-`minio4`) với cả `READWRITE` và `READONLY`, mỗi cặp 6 lần: **30/30 lần đọc được, 0 lần từ chối**. Chạy lại 41 truy vấn của dashboard Business Questions qua Grafana: 41/41 chạy được, Trino không bị giết. Không phải đặt lại mật khẩu hay gắn lại policy. Nguyên nhân Docker Desktop tắt vẫn chưa rõ.
- **Phòng ngừa:** sau mỗi lần Docker khởi động lại hoặc tạo lại stack, kiểm `mc ls` bằng tài khoản `READWRITE` trên từng node trước khi chạy job ghi; đề xuất `minio-init` luôn đặt lại secret theo `.env`; đặt `restart: unless-stopped` cho các dịch vụ lõi.
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán. Nguyễn Minh Quang (DP): IAM/cụm MinIO.
- **Minh chứng:** chưa chụp ảnh; kết quả `mc ls` từng node (13:40 UTC 01/12), `docker logs` Trino và Grafana.

## [2026-12-03 13:33] Sau khi Docker khởi động lại, Trino lỗi `ICEBERG_INVALID_METADATA` ngắt quãng và run `olist_cleanup` theo lịch fail
- **Hiện tượng:** toàn bộ container lên lại lúc 06:31 UTC (13:31 giờ VN). DBeaver (`trino_admin`) chạy `SELECT * FROM iceberg.bronze_olist.customers LIMIT 200` lúc 06:33 UTC và `... order_payments LIMIT 200` lúc 06:38 UTC đều lỗi `EXTERNAL ERROR - ICEBERG_INVALID_METADATA`: `Error accessing metadata file for table bronze_olist.<bảng>`. Cùng khoảng đó run theo lịch `olist_cleanup` (khung 03:00 UTC, Airflow chạy bù lúc 06:32) fail ở task `drop_expired_tags_and_failure_log` cả hai lần thử (beeline lỗi khi ghi `iceberg.ops.run_failures`); `expire_old_snapshots` upstream_failed.
- **Phát hiện bằng:** ảnh và ngăn xếp lỗi từ Web UI Trino của người dùng; `airflow tasks states-for-dag-run`; log Airflow của task.
- **batch_id:** không áp dụng (không có batch pipeline nào chạy lúc đó; `olist_cleanup` chỉ xóa tag, sổ lỗi và đếm snapshot, mặc định dry-run).
- **Kiểm lại lúc 06:41 UTC:** cùng hai truy vấn `SELECT * ... LIMIT 200` chạy được qua datasource Trino của Grafana (`trino_analyst`); `count(*)` của `order_payments` = 113346 ở cả Trino và Spark. `mc ls` bằng `READWRITE` và `READONLY` tới 5 địa chỉ (`minio`, `minio1` đến `minio4`), mỗi cặp 6 lần: **60/60 lần đọc được, 0 lần từ chối**. Trạng thái dịch vụ: tất cả healthy. Log MinIO cho thấy các node mở xong và có quorum lúc 06:31:30, `minio-init` tạo lại policy và gắn lại cho hai tài khoản thành công lúc 06:31:42, trước cả hai truy vấn lỗi.
- **Nguyên nhân gốc:** **đã xác nhận ở tầng S3, chưa biết vì sao MinIO từ chối.** Ngăn xếp lỗi (người dùng lấy từ Web UI Trino) cho thấy chuỗi nguyên nhân: `ICEBERG_INVALID_METADATA` ← `Failed to open S3 file: s3://lakehouse/warehouse/bronze_olist/order_payments/metadata/snap-3904236927785846040-1-2f988a2f-7174-4368-bf78-b7ff759f9e27.avro` ← `S3Exception: AccessDeniedException: Access Denied (Status Code: 403)`, `SDK Attempt Count: 1` (403 không được thử lại). Tức file có thật; MinIO trả 403 cho tài khoản Trino (`MINIO_READWRITE_ACCESS_KEY` trong `iceberg.properties`, endpoint `http://minio:9000` = nginx chia tải 4 node). Giống hệt sự cố 2026-12-01 13:30. **Nghi ngờ** IAM giữa các node MinIO chưa đồng bộ trong vài phút đầu sau khi cụm bật lại và `minio-init` tạo lại policy; không chứng minh được. Kiểm lại lúc 06:4x UTC: `mc stat` đúng file đó, 20 lần mỗi địa chỉ (`minio`, `minio1` đến `minio4`) với cả `READWRITE` và `READONLY`: **200/200 thành công, 0 lần 403**.
- **Khắc phục:** không can thiệp; tự hết sau vài phút. Chưa chạy lại `olist_cleanup` (run lỗi giữ nguyên trong lịch sử).
- **Phòng ngừa:** sau mỗi lần Docker khởi động lại, chờ vài phút rồi chạy phép thử `mc ls` từng node như mục 2026-12-01 trước khi chạy job; nếu lỗi lặp lại, xem ngăn xếp trong Web UI Trino (`https://localhost:8080/ui/`, mở query lỗi): thấy `AccessDeniedException` thì làm như mục 2026-12-01 (tìm node từ chối bằng `mc ls` rồi `docker restart` đúng node đó, cần Trường đồng ý). Đề xuất cho DP: đặt `restart: unless-stopped` và cho `minio-init` chờ cụm ổn định hơn.
- **Owner xử lý:** Chu Anh Trường (DO): chẩn đoán. Nguyễn Minh Quang (DP): IAM/cụm MinIO.
- **Minh chứng:** ảnh Web UI Trino hai query lỗi (do người dùng chụp); kết quả `mc ls` từng node 06:4x UTC 03/12; log `minio-init` và Airflow.

## [2026-12-03 13:50] Lịch pipeline full không tạo run theo lịch nào: scheduler lặp "run already exists; skipping dagrun creation"
- **Hiện tượng:** `olist_lakehouse_pipeline` có lịch 20:00 giờ VN nhưng không có run theo lịch nào sau 02/12; ô Schedule Interval trên dashboard vẫn "Manual". Log scheduler lặp mỗi giây `run already exists; skipping dagrun creation ... logical_date=2026-12-01 13:00`; `airflow dags details` báo `next_dagrun_logical_date = 2026-12-01 13:00`, data interval 12-01 đến 12-02 trong khi mã run `scheduled__2026-12-01T13:00` đã tồn tại.
- **Phát hiện bằng:** câu hỏi của người dùng về ô Schedule Interval; `airflow dags details`; `docker compose logs airflow-scheduler`.
- **batch_id:** không áp dụng.
- **Nguyên nhân gốc:** do thay đổi của DO ngày 02/12: thêm `interval=timedelta(days=1)` vào `CronTriggerTimetable` để Schedule Interval hiện "1 ngày". Với `interval`, logical date của khung 12-02 13:00 bị tính lùi thành 12-01 13:00, trùng mã run `scheduled__2026-12-01T13:00` đã có (mã run theo lịch sinh từ logical date), nên scheduler từ chối tạo run. Hệ quả: lịch 20:00 ngày 02/12 không chạy.
- **Khắc phục:** gỡ `interval` khỏi lịch. Sau khi DAG được parse lại, scheduler tự tạo run bù `scheduled__2026-12-02T13:00:00` (đang chạy) và `next_dagrun` chuyển sang 03/12 13:00 UTC (20:00 giờ VN). Chu kỳ lịch cho dashboard nay lấy từ biểu thức cron trong callback cấp run, không phụ thuộc data interval.
- **Phòng ngừa:** không dùng `interval` cho `CronTriggerTimetable` khi đã có run theo lịch cũ; sau mỗi thay đổi lịch kiểm `airflow dags details` (next_dagrun) và log scheduler; nên có cảnh báo "pipeline full quá hạn" (hiện rule Batch overdue chưa bắt run tổng).
- **Owner xử lý:** Chu Anh Trường (DO).
- **Minh chứng:** log scheduler 03/12 06:51 UTC; `airflow dags details` trước và sau khi gỡ.
