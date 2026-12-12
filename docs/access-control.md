# Kiểm soát truy cập local

Tài liệu này mô tả baseline RBAC/service-account của lab, không thay SSO.

## Trino

- `trino_admin`: emergency/administration
- `trino_analyst`: chỉ đọc Iceberg
- `trino_pipeline`: đọc/ghi Iceberg
- `prometheus`: chỉ system information
- Identity không khai báo mặc định bị deny

Chạy kiểm tra:

```bash
python3 tools/platform/check-rbac.py --component trino
```

`trino_analyst` bắt buộc không tạo được schema mới.

## MinIO

- `lakehouse_reader`: list/get trong bucket `lakehouse`
- `lakehouse_writer`: get/put/delete trong bucket `lakehouse`
- Root chỉ dùng init/maintenance

`tools/minio/init.sh` luôn reconcile cả user đã tồn tại:

```bash
docker compose run --rm --no-deps minio-init
```

Chạy kiểm tra:

```bash
python3 tools/platform/check-rbac.py --component minio
```

## PostgreSQL

- `postgres_admin`: bootstrap/restore duy nhất
- `iceberg_app`: catalog Iceberg runtime
- `airflow_svc`: database `airflow`
- `olist_ingest`: control database
- `lakehouse_control_reader`: đọc control
- `iceberg`: legacy role; login đã bị vô hiệu hóa, nhưng chưa được xóa
  cho đến khi PostgreSQL được backup và rebuild.

Script `002-iceberg-app-role.sql` tạo hoặc cập nhật `iceberg_app`
và loại bỏ quyền superuser/createdb/createrole/replication.
Script `reconcile-rbac.sh` chạy lại reconciliation trên volume PostgreSQL đã tồn tại,
bao gồm password, catalog table ownership và quyền schema.

Việc xóa legacy role `iceberg` deliberately tạm hoãn. Không chạy
`DROP ROLE iceberg` cho đến khi hoàn tất backup/rebuild PostgreSQL.

Chạy kiểm tra:

```bash
python3 tools/platform/check-rbac.py --component postgres
```

## Airflow

- Chỉ `airflow_admin` là break-glass local.
- Các tài khoản vận hành phải được tạo theo role Viewer/Operator/Admin.
- `init-airflow.sh` reconcile mật khẩu local admin theo `.env` khi init/recreate.
- `airflow_svc` chỉ truy cập database `airflow`.

Chạy kiểm tra:

```bash
python3 tools/platform/check-rbac.py --component airflow
```

## Kiểm tra tổng

```bash
python3 tools/platform/check-rbac.py
```

Bất kỳ kết quả `FAIL` nào phải được xử lý trước khi coi RBAC đã được test.

## TLS PostgreSQL hiện tại

- PostgreSQL phục vụ TLS bằng local CA tự sinh trong volume `postgres_tls_data`.
- Spark và Trino verify server certificate bằng `sslmode=verify-full`.
- Trino public endpoint đã dùng HTTPS và internal communication HTTPS.
- Legacy `iceberg` chưa được xóa.

SSO/IdP và KMS/external secret store là các phase tiếp theo.

## Secret management hiện tại

Trình tự local secret management là:

1. `.env.example` mô tả tên secret cần có.
2. `.env` giữ giá trị local và không được commit.
3. `python tools/platform/generate-secrets.py` tạo file secret trong `.runtime/secrets/`.
4. Compose mount các file đó qua Docker Secrets:
   - PostgreSQL admin/catalog password
   - MinIO root/reader/writer passwords
   - Trino user passwords
   - Airflow admin/Fernet/JWT secrets

Docker Secrets trong Compose local vẫn được lưu trên Docker host; đây không phải
HSM/KMS. Nó chỉ giảm secret exposure trong process environment và tái sử dụng
giá trị theo file mount.

Xoay secret:

```bash
# Cập nhật giá trị trong .env
python tools/platform/generate-secrets.py
docker compose up -d --force-recreate
```

Sau đó chạy reconciliation và audit:

```bash
python tools/platform/check-rbac.py
```

## Vault lab secret source

Vault được chạy optional qua profile `vault`:

```bash
python tools/platform/generate-secrets.py
docker compose --profile vault up -d vault vault-init
python tools/platform/check-rbac.py --component vault
```

Vault hiện lưu static secrets theo các KV path:

- `lakehouse/postgres`
- `lakehouse/minio`
- `lakehouse/trino`
- `lakehouse/airflow`
- `lakehouse/grafana`

`vault-init` đọc `.runtime/secrets/`, nhập dữ liệu vào KV v2, sau đó đọc lại
Vault để đồng bộ Docker Secret file runtime. Policy `lakehouse-app` giới hạn read
cho các service identity theo từng application path.

Chế độ local hiện tại là **bootstrap lab mode**:

- Vault chạy dev mode và lưu dữ liệu trong memory;
- fixed bootstrap root token chỉ được dùng bởi `vault-init`;
- workload dùng AppRole credentials sau bootstrap;
- secret reads và configuration changes được ghi vào audit log;
- AppRole credentials và runtime secret files lưu dưới `.runtime/vault/` và `.runtime/secrets/`;
- restart có thể mất Vault state; `vault-init` bootstrap lại cấu hình.

Docker Secrets ở đầu cuối container vẫn là delivery mechanism. Vault là source
of truth và lifecycle manager. Khi migrate sang production, thay `-dev` bằng
persisted storage, unseal bằng KMS/HSM, TLS, AppRole/Kubernetes auth và secret
rotation; không dùng root token cho workload.

## Dynamic PostgreSQL credentials

Vault exposes short-lived credentials through:

```text
database/creds/iceberg_app_dynamic
```

Issue, verify and revoke a credential with:

```bash
python tools/vault/rotate-dynamic-postgres.py
```

Renew an existing lease with:

```bash
python tools/vault/rotate-dynamic-postgres.py --renew --lease-id <lease-id>
```

## Giới hạn phạm vi local đã cố ý dừng lại

- Legacy PostgreSQL role `iceberg` không được remove khỏi volume hiện tại.
- Vault persisted storage/Vault TLS chưa thể hoàn tất trong Docker Desktop;
  server-mode thử nghiệm gặp listener/configuration conflict.
- Không có KMS/HSM, SSO/IdP hoặc production certificate authority.
- Spark/Trino/Airflow chưa tự động renew dynamic Vault lease.
- Không có secret-rotation daemon end-to-end.
- Không có certificate expiry/reload automation.

Các mục này không bị coi là lỗi cấu hình; chúng nằm ngoài phạm vi lab local
hiện tại hoặc cần infrastructure riêng cho production.
