# minio/ — Object storage (cụm 4 node + nginx)

- 4 node `minio1`–`minio4`, mỗi node một volume; erasure coding trên 4 ổ. Mất 1 node vẫn đọc ghi được, mất 2 node chỉ còn đọc
  (mức dự phòng cụ thể cần đối chiếu theo phiên bản).
- `nginx.conf`: cổng vào chung tên `minio` (API `:9000`, Console `:9001`), tự chuyển sang node khác khi một node chết.
- `minio-init` tạo bucket `lakehouse` khi dựng stack.
- Đây là **mô phỏng trên một máy**, không phải HA thật.

Cấu hình cổng vào nginx: `conf/nginx.conf`. Log: `logs/error.log` của nginx; 4 node MinIO log ra stdout (`docker compose logs minio1`).

Image: `pgsty/minio` và `pgsty/mc` — bản fork cộng đồng, vì image chính thức `minio/minio`, `minio/mc` (Docker Hub và quay.io)
đã ngừng phát hành. Cần ghi rõ lựa chọn này trong báo cáo (slide technology stack).

Console HTTPS: https://localhost:9001 · API HTTPS: https://localhost:9000 · Diễn tập mất node: `docker compose stop minio2` → kiểm tra → `docker compose start minio2`.

MinIO Settings
Buckets → Manage → Versioning—toggle Versioning to Enabled

## Quyền truy cập

`minio-init` tạo bucket `lakehouse`, hai policy giới hạn phạm vi bucket và gán policy cho user:

| User/access key | Policy | Phạm vi |
|---|---|---|
| `MINIO_READONLY_ACCESS_KEY` | `lakehouse-readonly` | Liệt kê object và đọc object trong `lakehouse`. |
| `MINIO_READWRITE_ACCESS_KEY` | `lakehouse-readwrite` | Đọc, ghi, xóa object và multipart upload trong `lakehouse`. |
| `MINIO_ROOT_USER` | Quyền root | Chỉ dùng để quản trị và chạy bước khởi tạo. |

Spark, Airflow và Trino dùng access key đọc/ghi; chúng không cần quyền root. Access key bootstrap nằm trong `.env`; init service nhận secret runtime qua Docker Secret và reconcile user/policy đã tồn tại. Chạy lại `docker compose run --rm --no-deps minio-init` sau khi tạo lại secret để đồng bộ account.