# Sao lưu và phục hồi database

Script [`database_dr.py`](database_dr.py) hỗ trợ PostgreSQL, Oracle và MinIO
trong môi trường Docker Compose local.

## Các loại backup

- PostgreSQL: archive dạng custom do `pg_dump --format=custom` tạo.
- Oracle: export schema `OLIST` bằng Oracle Data Pump.
- MinIO: mirror toàn bộ bucket `lakehouse` ra thư mục host.
- Recovery set: gom PostgreSQL, Oracle, MinIO và control state thành một bộ
  có cùng timestamp.

## Chạy backup

Backup từng thành phần:

```bash
python3 tools/backup/database_dr.py backup-postgres
python3 tools/backup/database_dr.py backup-oracle
python3 tools/backup/database_dr.py backup-minio
```

Backup coordinated đầy đủ:

```bash
python3 tools/backup/database_dr.py backup \
  --confirm COORDINATED_BACKUP
```

Lệnh coordinated:

1. Từ chối chạy khi phát hiện worker Bronze, dbt/Silver hoặc Gold đang chạy.
2. Ghi nhận SCN Oracle.
3. Ghi nhận trạng thái Bronze, Silver và Gold trong PostgreSQL control.
4. Dùng một timestamp cho PostgreSQL, Oracle, MinIO và recovery manifest.
5. Tạo manifest tại `backups/recovery/<timestamp>/manifest.json`.

Không dùng lệnh này thay cho WAL/PITR PostgreSQL, RMAN Oracle hoặc replication
MinIO production.

## Kiểm tra backup

```bash
python3 tools/backup/database_dr.py status
python3 tools/backup/database_dr.py prune --kind all
```

Mỗi thư mục backup nên có `manifest.json`. Tệp PostgreSQL và Oracle có SHA-256
trong manifest.

## Restore PostgreSQL

Dừng pipeline ghi trước khi restore.

```bash
python3 tools/backup/database_dr.py restore-postgres \
  --database lakehouse_control \
  --confirm RESTORE_POSTGRES
```

Chọn archive cụ thể nếu không muốn dùng backup mới nhất:

```bash
python3 tools/backup/database_dr.py restore-postgres \
  --database iceberg \
  --archive backups/postgres/YYYYMMDDTHHMMSSZ/iceberg.dump \
  --confirm RESTORE_POSTGRES
```

Khuyến nghị restore lần đầu vào database test, không restore trực tiếp vào
database đang sử dụng.

## Restore Oracle

```bash
python3 tools/backup/database_dr.py restore-oracle \
  --confirm RESTORE_ORACLE_OLIST
```

Hoặc chỉ định dump:

```bash
python3 tools/backup/database_dr.py restore-oracle \
  --dump backups/oracle/YYYYMMDDTHHMMSSZ/FILE.dmp \
  --confirm RESTORE_ORACLE_OLIST
```

`TABLE_EXISTS_ACTION=TRUNCATE` thay dữ liệu hiện hữu trong schema `OLIST`.
Không chạy restore Oracle lên PDB production khi chưa có PDB/test database riêng.

## Restore MinIO

```bash
python3 tools/backup/database_dr.py restore-minio \
  --confirm RESTORE_MINIO_LAKEHOUSE
```

Lệnh restore dùng `mc mirror --overwrite --remove`; các object không có trong
mirror sẽ bị xóa khỏi bucket. Nên test lần đầu bằng một bucket test.

## Quy trình phục hồi

1. Dừng Bronze/Silver/Gold và Airflow task.
2. Chọn một recovery set cùng timestamp.
3. Restore PostgreSQL `lakehouse_control` và `iceberg`.
4. Restore Oracle `OLIST`.
5. Restore MinIO bucket `lakehouse`.
6. Khởi động PostgreSQL, Oracle, MinIO, Spark và Trino.
7. Kiểm tra Bronze accepted snapshot.
8. Kiểm tra Silver checkpoint.
9. Kiểm tra Gold run `SUCCEEDED`.
10. Query Gold bằng Trino và ghi RPO/RTO.

Chi tiết đầy đủ ở
[database-backup-dr.md](../../docs/database-backup-dr.md).
