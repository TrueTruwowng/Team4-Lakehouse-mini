# tools/trino/ — Truy vấn SQL và phân quyền

| Đường dẫn | Nội dung | Trạng thái |
|---|---|---|
| `etc/config.properties` | Cấu hình coordinator (mount `/etc/trino/config.properties`) | Cấu hình |
| `etc/catalog/iceberg.properties` | Catalog `iceberg` → JDBC Catalog trên PostgreSQL và warehouse MinIO; credential lấy từ bootstrap `.env` rồi runtime secret/Vault ở các init stage | Cấu hình; kết quả đọc bảng DE ở [labs](../../docs/de/labs/README.md) |
| `etc/password-authenticator.properties` | Xác thực username/password từ file bcrypt được tạo bởi Compose | Cấu hình |
| `etc/access-control.properties`, `etc/access-control/rules.json` | Phân quyền theo username cho catalog/schema/table | Cấu hình |
| `queries/` | Thư mục truy vấn bổ sung của Trino | SQL Gold hiện đặt tại [dbt analyses/gold](../dbt/analyses/gold/README.md) |
| `logs/` | Mount `/data/trino/var`: `log/http-request.log`, `run/launcher.pid` (server log ra stdout: `docker compose logs trino`) | Tự sinh, không commit |

Spark và Trino cùng tên catalog `iceberg`: namespace hiện hành là `bronze_olist`, `silver`, `silver_quarantine`, `gold`. Silver gồm 8 bảng trực tiếp (không còn `*_base` hay `is_deleted`), và bảng quarantine chung `iceberg.silver_quarantine.rejected_records`. [Full load/xem kết quả](../../docs/de/runbooks/full-load.md#6-xem-kết-quả).

```bash
docker compose exec trino trino --server https://localhost:8443 --user trino_analyst --password --insecure
docker compose exec trino trino --server https://localhost:8443 --user trino_pipeline --password --insecure -f /opt/queries/<file>.sql
```

Các username được cấu hình sẵn: `trino_admin` (quản trị), `trino_analyst` (chỉ đọc), `trino_pipeline` (đọc/ghi) và `prometheus` (chỉ đọc system information để scrape metrics). Mật khẩu bootstrap nằm trong `.env`; init service có thể nhận chúng qua Docker Secret/Vault runtime. User `prometheus` không được cấp quyền catalog; `--insecure` chỉ bỏ qua kiểm tra CA cho chứng chỉ tự ký của môi trường local.

Trino chỉ publish HTTPS trên loopback host port `TRINO_PORT` (mặc định `8080`) và từ chối user không có rule. MinIO credentials dùng riêng service account `MINIO_READWRITE_*`, không dùng root credential.

Gợi ý truy vết: `SELECT * FROM iceberg.silver."orders$snapshots"` xem lịch sử ghi của bảng.
