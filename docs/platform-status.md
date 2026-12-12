# Trạng thái nền tảng, giới hạn và bước tiếp theo

**Mốc ghi nhận Platform:** 27/11/2026; **phần DE đối chiếu:** 29/11/2026.
**Tích hợp tài liệu:** 30/11/2026.
**Phạm vi:** Lakehouse mini chạy bằng Docker Compose; đây là ghi chú phối hợp cho nhóm, không phải xác nhận production readiness.

Tài liệu giữ phạm vi/giới hạn Platform; kết quả pipeline hiện hành nằm ở [bảng kiểm chứng DE](de/labs/README.md). Khởi tạo dữ liệu theo [Full load](de/runbooks/full-load.md).

## Trạng thái hiện tại

| Hạng mục | Trạng thái | Giới hạn / bằng chứng còn thiếu |
|---|---|---|
| Docker Compose | Có cấu hình các dịch vụ nền tảng; kiểm tra cú pháp Compose thành công khi dùng `.env.example` | Trino và Prometheus đã được kiểm tra healthy; chưa xác minh health của toàn stack. `.env.example` có giá trị mẫu, không dùng trực tiếp như secret thật. |
| MinIO và quyền truy cập | Có bucket khởi tạo, policy `lakehouse-readonly`/`lakehouse-readwrite`; HTTPS proxy và workload dùng user đọc/ghi thay vì root | Bốn node cùng một host không bảo vệ khi host hỏng. Chưa có mã hóa object bằng KMS. Secret rotation vẫn cần reconcile. |
| Trino | Có password-file auth, HTTPS local tự ký và rule admin/analyst/pipeline; user Prometheus chỉ có quyền đọc system information | Trino login và deny CREATE SCHEMA đã được kiểm tra. Không có SSO/IdP; chứng chỉ không được CA tin cậy. |
| Iceberg catalog và PostgreSQL | Có JDBC catalog, role `iceberg_app` không superuser và PostgreSQL TLS | Legacy `iceberg` vẫn tồn tại siêu quyền và chưa thể xóa khi chưa rebuild volume. PostgreSQL chưa có HA/PITR. |
| Vault và Docker Secrets | Có AppRole, KV static secrets, audit log và PostgreSQL dynamic credential role; host UI/API dùng HTTPS qua local TLS proxy | Vault vẫn dùng dev storage và fixed bootstrap root token. Chưa có persistence/native listener TLS, unseal/KMS hoặc production workload auth. |
| Spark/Airflow | Compose cấu hình một Standalone master, hai workers và một Thrift Server; Airflow retry mặc định 2 lần, cách nhau 300 giây | Master và Thrift vẫn là điểm lỗi đơn, tất cả container cùng host. Đã có job PySpark qua CLI; chưa có DAG nghiệp vụ tích hợp. Hai workers không đồng nghĩa HA cho master, Thrift hoặc host. |
| dbt/Data Zones | Core Olist Bronze/Silver/Gold đã triển khai: PySpark ingest, dbt-spark Silver/Gold | Runtime đã căn chỉnh Python 3.11 giữa Spark/Airflow/dbt; Spark/Airflow dùng PySpark 3.5.5, pandas 2.2.3 và pyarrow 18.0.0. DAG/giám sát nghiệp vụ vẫn được bàn giao riêng. |
| Chất lượng dữ liệu và kiểm thử | Có fixture dữ liệu lỗi; Prometheus scrape Trino qua HTTPS với tài khoản riêng | Chưa có bộ integration/orchestrator tests hoàn chỉnh; dashboard/alert và metrics pipeline chưa được nghiệm thu end-to-end. Password thô của account nằm trong named volume local không mã hóa. |
| Vận hành/tài liệu | Có README cho từng thành phần và hướng dẫn Docker | [Runbook](runbook.md) còn TODO; chưa có bằng chứng kiểm thử backup/restore, phục hồi lỗi, tải hoặc đủ bộ tài liệu báo cáo/bảo vệ. |
| Production readiness | Ngoài phạm vi triển khai hiện tại | Không có multi-host failure domains, HA storage/catalog, SSO, secret manager, KMS, backup/DR hoặc quy trình release production. Không dùng dữ liệu nhạy cảm trên lab. |
| Quyền host/container | Có bind loopback cho PostgreSQL, Airflow UI và Trino | Một số cổng UI/API khác publish ra mọi host interface; cAdvisor tùy chọn chạy `privileged` và mount thông tin host. Chỉ bật trên máy tin cậy, giới hạn firewall/bind address trước khi dùng mạng chia sẻ. |
| CPU/RAM resource limits | Có `mem_limit` và `cpus` cho Spark, Trino, PostgreSQL, MinIO, Redis, Airflow, monitoring và Vault | Docker host hiện được đo 12 CPU/11.7 GiB RAM. Spark Master/History/Vault memory đã tăng; MinIO nodes/PostgreSQL/Redis limit đã hạ; Airflow process health có timeout 30 giây. Vẫn cần benchmark ingestion tải thật để chọn limit cuối. |

### Đã kiểm tra tĩnh

- `docker compose --env-file .env.example config --quiet` thành công.
- Chưa kiểm chứng phục hồi bằng cách dừng master, worker hoặc Thrift container.
- Các file JSON policy/rule đọc được; kiểm tra tĩnh xác nhận policy MinIO chỉ nhắm bucket `lakehouse`, analyst Trino chỉ có `SELECT`, và rule catalog mặc định từ chối user không khai báo.
- Runtime: Trino và Prometheus healthy; Prometheus target `trino` báo `UP` sau khi cấp quyền đọc system information cho user `prometheus`.
- Kiểm chứng role MinIO/failover chưa được xác nhận trong mốc Platform này; pipeline DE đã có kết quả riêng trong bảng kiểm chứng. Kiểm tra cấu hình không thay thế các kiểm thử runtime đó.

## Phạm vi bảo mật lab đã hoàn thành và các giới hạn còn lại

Mốc này ghi nhận trạng thái bảo mật hoàn thành trong phạm vi Docker Desktop/local:

### Đã hoàn thành

- RBAC/service-account separation cho PostgreSQL, Trino, MinIO và Airflow.
- `iceberg_app` không còn là superuser/createdb/createrole/replication.
- PostgreSQL, Redis, MinIO, Trino, Airflow, Grafana, Prometheus và Pushgateway đã có cấu hình TLS phù hợp local-lab.
- Chứng chỉ local được sinh từ CA dùng chung và inventory được kiểm tra.
- Docker Secret runtime files được sinh riêng khỏi `.env`.
- Vault lab có AppRole riêng theo service, static KV secret, audit log và dynamic PostgreSQL credential role.
- Dynamic PostgreSQL credential đã kiểm thử issue, login vào database `iceberg`, renew command và revoke.
- Các host-facing port nhạy cảm đã bind ra `127.0.0.1` thay vì mọi interface.
- Reset operator đọc secret runtime thay cho một số mật khẩu hardcode/Compose environment.
- RBAC, Vault và certificate audit scripts được thêm vào repo.

### Chưa làm trong phạm vi lab

- Không thể triển khai persisted/TLS Vault server ở môi trường Docker Desktop hiện tại; cấu hình server-mode đã thử và bị Docker listener/config conflict.
- Vault hiện dùng dev mode/in-memory storage, fixed bootstrap root token và HTTP nội bộ; host UI/API dùng HTTPS qua TLS proxy.
- Không có KMS/HSM hoặc cloud identity để thực hiện production unseal/secret key administration.
- Spark/Trino/Airflow chưa tự động login Vault, renew dynamic lease và refresh credential trước expiry.
- Secret runtime ban đầu vẫn cần reconcile/recreate cho một số service; chưa có rotation daemon end-to-end.
- Chưa có certificate renew/reload automation; hiện có inventory nhưng chưa có expiry monitor.
- Chưa có SSO/OIDC/IdP cho Trino và Airflow.
- Legacy PostgreSQL role `iceberg` chưa được remove; role vẫn superuser-cấp trong volume hiện tại.
- Không có production load balancer, DNS name, public PKI certificate, HA hoặc PITR.

### Quyết định có chủ đích

Không merge legacy role rebuild và SSO vào local scope hiện tại:

- Legacy role rebuild có thể xóa hoặc thay đổi volume PostgreSQL và cần backup/restore đã nghiệm thu.
- SSO cần IdP bên ngoài, DNS/realm và quản trị identity/group không có trong lab.

Local scope được xem là đạt khi:

- Audit RBAC/TLS/Vault pass.
- Dynamic credential issue/login/revoke pass.
- Container/host ports đều bind an toàn.
- Vault dev/AppRole limitations được ghi rõ.
- Không public certificate hoặc production KMS được giả định là đã có.

## Việc cần làm tiếp theo

Phần này bao gồm các công việc vận hành chung và Data Engineer/DataOps;
không thay đổi phạm vi hoặc kết quả bảo mật đã ghi ở mục phía trên.

### P0 — Platform Engineer: vận hành và xác minh baseline bảo mật

- Duy trì audit RBAC/TLS/Vault và lưu kết quả kiểm thử.
- Kiểm tra secret runtime sau mỗi thay đổi `.env`.
- Kiểm tra certificate inventory và quay lại CA khi certificate gần hết hạn.
- Xử lý Vault dev-state sau restart bằng `vault-init`.
- Theo dõi MinIO, Redis, PostgreSQL, Trino, Spark và Airflow nếu container unhealthy.
- Ghi bằng chứng đã khử secret trong `docs/evidence/` nếu dùng.
### P1 — Cả nhóm: bàn giao giao diện tích hợp

- Dùng [contracts DE](de/README.md) để thống nhất schema/khóa, mốc công bố và trách nhiệm ghi theo tầng.
- CLI/cơ chế hiện có ở [bảng DE](de/mechanisms.md); các role dùng [runbook](de/runbooks/full-load.md) khi tích hợp.
- Phân công DAG, metrics, dashboard và các ca nghiệm thu còn lại; không coi core CLI đã chạy là bằng chứng phần điều phối/giám sát đã hoàn thành.

### P1 — Data Engineer: bàn giao core hiện có

- CSV khởi tạo Oracle, sau đó PySpark đọc Oracle; không ingest lại cùng CSV vào Bronze.
- Bàn giao Full/incremental Bronze, Silver hybrid và Gold Full, cùng contract, control, test và runbook. Kết quả từng ca ở [labs DE](de/labs/README.md).
- Đối chiếu launcher và runbook với tên service/topology mới, kiểm tra tích hợp trước khi bàn giao bản đã merge.

### P1 — DataOps Engineer: chất lượng và vận hành dữ liệu

- Viết kiểm tra null/duplicate/completeness/validity và đối soát giữa nguồn, Bronze, Silver, Gold.
- Hoàn thiện metrics/dashboard/alerts, retry và xử lý lỗi; lưu kết quả kiểm thử và bổ sung hướng dẫn cho [runbook](runbook.md).

### P2 — Platform Engineer và cả nhóm: vận hành và phục hồi

- Hoàn thiện runbook cho port conflict, container unhealthy, volume/disk/RAM, lỗi Trino–catalog–S3 và sự cố MinIO.
- Thiết kế backup nhất quán cho PostgreSQL catalog và dữ liệu/metadata Iceberg; restore vào môi trường cô lập và xác minh truy vấn trước khi ghi là hoàn thành.
- Diễn tập mất một MinIO node nếu an toàn với lab; ghi rõ đây **không** chứng minh HA khi mất host.
- Lập danh sách giới hạn production: multi-host storage, PostgreSQL HA/PITR, TLS end-to-end, IdP/RBAC, secret manager/KMS, audit, monitoring tập trung, sizing/load test và DR. Đây là backlog kiến trúc, không mặc định phải triển khai toàn bộ để hoàn tất lab.

## Tiêu chí nghiệm thu theo yêu cầu bài

Checklist chung dưới đây cần cả nhóm cập nhật theo bằng chứng từng vai trò; không thay trạng thái DE hiện hành trong [labs](de/labs/README.md).

Đánh dấu hoàn thành chỉ khi có kết quả kiểm thử/evidence, không chỉ vì đã có file cấu hình:

- [ ] Hạ tầng/container cần thiết khởi chạy khỏe.
- [ ] MinIO có bucket `lakehouse` và kiểm tra quyền.
- [ ] Có zone Bronze/Silver/Gold.
- [ ] Bảng được quản lý bằng Iceberg.
- [ ] Spark pipeline chạy thành công.
- [ ] Trino truy vấn được dữ liệu Iceberg.
- [ ] Có kiểm thử chất lượng dữ liệu.
- [ ] Chạy lại không nhân đôi dữ liệu.
- [ ] Có log và hướng dẫn xử lý lỗi.
- [ ] Có tài liệu kiến trúc, vận hành và công cụ mở rộng.

Tổng hợp trạng thái và evidence trước khi làm báo cáo/bảo vệ; tài liệu/bảo vệ là phần điểm lớn trong yêu cầu bài.

## Cảnh báo dữ liệu

`docker compose down -v` xóa named volumes, gồm dữ liệu MinIO, PostgreSQL, Grafana và trạng thái khác. Không chạy lệnh này để “thử khôi phục” hoặc làm backup.
