# Sao lưu và phục hồi database

Tài liệu này mô tả quy trình backup/restore PostgreSQL, Oracle và MinIO
cho project Docker Compose local.

## Phạm vi backup

| Thành phần | Cách backup | Cách restore |
|---|---|---|
| PostgreSQL `iceberg` | `pg_dump --format=custom` | `pg_restore --clean --if-exists` |
| PostgreSQL `lakehouse_control` | `pg_dump --format=custom` | `pg_restore --clean --if-exists` |
| PostgreSQL `airflow` | `pg_dump --format=custom` | `pg_restore --clean --if-exists` |
| Oracle schema `OLIST` | Oracle Data Pump `expdp` | Oracle Data Pump `impdp` |
| MinIO bucket `lakehouse` | Mirror bằng `mc mirror` | `mc mirror --overwrite --remove` |

Backup nằm tại:

- `backups/postgres/`
- `backups/oracle/`
- `backups/minio/`
- `backups/recovery/`

Thư mục backup đã được thêm vào `.gitignore`.

## Tạo backup coordinated

Trước khi chạy, dừng mọi pipeline Bronze/Silver/Gold đang ghi:

```bash
docker compose ps
docker compose exec trino trino --server https://localhost:8443 \
  --execute "SELECT 1"
```

Sau đó chạy:

```bash
python3 tools/backup/database_dr.py backup \
  --confirm COORDINATED_BACKUP
```

Script sẽ:

1. Từ chối nếu phát hiện worker dbt/Spark đang chạy.
2. Ghi SCN Oracle.
3. Ghi snapshot watermark Bronze/Silver.
4. Ghi Gold run mới nhất.
5. Tạo PostgreSQL, Oracle và MinIO backup cùng một timestamp.
6. Tạo `backups/recovery/<timestamp>/manifest.json`.

## Kiểm tra recovery manifest

```bash
python3 tools/backup/database_dr.py status
Get-Content backups/recovery/<timestamp>/manifest.json -Raw |
  ConvertFrom-Json
```

Manifest phải có:

- `recovery_id`
- `oracle_scn`
- Bronze control state
- Silver control state
- Gold run/snapshot state
- PostgreSQL manifest
- Oracle manifest
- MinIO mirror manifest
- `status: complete`

## Quy trình restore PostgreSQL

1. Dừng job/pipeline ghi database.
2. Chọn recovery set cần phục hồi.
3. Chọn PostgreSQL archive cụ thể.
4. Khởi tạo database test nếu cần.
5. Khôi phục `lakehouse_control`.
6. Khôi phục `iceberg`.
7. Khôi phục `airflow` nếu Airflow đã active.

```bash
python3 tools/backup/database_dr.py restore-postgres \
  --database lakehouse_control \
  --confirm RESTORE_POSTGRES
```

Chọn archive cụ thể:

```bash
python3 tools/backup/database_dr.py restore-postgres \
  --database iceberg \
  --archive backups/postgres/YYYYMMDDTHHMMSSZ/iceberg.dump \
  --confirm RESTORE_POSTGRES
```

Không sửa watermark hoặc trạng thái batch bằng SQL để bỏ qua lỗi.

## Quy trình restore Oracle

Không restore trực tiếp lên PDB production khi chưa có PDB/test database.

```bash
python3 tools/backup/database_dr.py restore-oracle \
  --confirm RESTORE_ORACLE_OLIST
```

Hoặc chọn dump cụ thể:

```bash
python3 tools/backup/database_dr.py restore-oracle \
  --dump backups/oracle/YYYYMMDDTHHMMSSZ/FILE.dmp \
  --confirm RESTORE_ORACLE_OLIST
```

Sau restore, kiểm tra:

```sql
ALTER SESSION SET CONTAINER=FREEPDB1;

SELECT COUNT(*) FROM OLIST.INGEST_SOURCE_INSTANCE;

SELECT 'customers', COUNT(*) FROM OLIST.customers
UNION ALL SELECT 'sellers', COUNT(*) FROM OLIST.sellers
UNION ALL SELECT 'products', COUNT(*) FROM OLIST.products
UNION ALL SELECT 'orders', COUNT(*) FROM OLIST.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM OLIST.order_items
UNION ALL SELECT 'order_payments', COUNT(*) FROM OLIST.order_payments
UNION ALL SELECT 'order_reviews', COUNT(*) FROM OLIST.order_reviews;
```

## Quy trình restore MinIO

Chỉ restore sau khi đã dừng Spark/dbt và xác nhận mirror recovery point:

```bash
python3 tools/backup/database_dr.py restore-minio \
  --confirm RESTORE_MINIO_LAKEHOUSE
```

Chỉ định mirror cụ thể:

```bash
python3 tools/backup/database_dr.py restore-minio \
  --mirror backups/minio/YYYYMMDDTHHMMSSZ/lakehouse \
  --confirm RESTORE_MINIO_LAKEHOUSE
```

Restore sẽ xóa object trong bucket `lakehouse` nếu object đó không có trong mirror.

## Quy trình DR tổng thể

1. Dừng Airflow và toàn bộ Bronze/Silver/Gold writer.
2. Chọn một recovery set cùng timestamp.
3. Restore PostgreSQL `lakehouse_control`.
4. Restore PostgreSQL `iceberg`.
5. Restore Oracle `OLIST`.
6. Restore MinIO `lakehouse`.
7. Kiểm tra catalog PostgreSQL trỏ đúng snapshot và object.
8. Kiểm tra bảng Bronze:

```sql
SELECT source_profile, baseline_batch_id::text,
       last_batch_id::text, current_scn::text
FROM public.ingestion_watermarks;
```

9. Kiểm tra Silver:

```sql
SELECT source_profile, baseline_batch_id::text,
       last_batch_id::text, current_scn::text,
       last_run_id::text, rule_version
FROM public.silver_watermarks;
```

10. Kiểm tra Gold:

```sql
SELECT gold_run_id::text, silver_run_id::text,
       source_scn::text, status, checks
FROM public.gold_runs
ORDER BY started_at DESC;
```

11. Khởi động Spark và Trino.
12. Query số dòng Gold bằng Trino.
13. Chỉ cho pipeline chạy incremental sau khi snapshot và watermark đã khớp.

## Kết quả phục hồi

DR được xem là thành công khi:

- PostgreSQL restore được đọc và control table tồn tại.
- Oracle marker và tám bảng source được kiểm tra.
- MinIO mirror có đủ object/count snapshot.
- Bronze snapshot được công bố.
- Silver checkpoint đọc đúng snapshot và trạng thái `SUCCEEDED`.
- Gold run có trạng thái `SUCCEEDED`.
- Trino trả số dòng Gold đúng.
- Không còn writer `RUNNING` chưa xử lý.
- RPO và RTO được ghi lại.
