# Spark — PySpark ingestion và runtime SQL

Runtime Spark 3.5.5 / Iceberg 1.8.1, image
`tabulario/spark-iceberg:3.5.5_1.8.1`.

Launcher host dùng Python stdlib; ứng dụng ingest chạy bằng PySpark
trong container.

**Khởi tạo:** [Full load](../../docs/de/runbooks/full-load.md).
**Cập nhật:** [Incremental](../../docs/de/runbooks/incremental.md).
**Có lỗi:** [Recovery](../../docs/de/runbooks/recovery.md).

## Các dịch vụ

| Service | Vai trò |
| --- | --- |
| `spark-thrift-1` | Spark Thrift cho dbt; endpoint nội bộ `spark-thrift-1:10000`, UI HTTPS qua proxy cổng 4040 |
| `spark-master-1` | Standalone master, endpoint nội bộ `spark://spark-master-1:7077` |
| `spark-worker-1`, `spark-worker-2` | Hai worker đăng ký với master |
| `spark-history` | Đọc event logs, UI HTTPS qua proxy mặc định `127.0.0.1:18080` |

dbt kết nối Thrift; Thrift dùng Standalone cluster theo cấu hình.
Airflow có thể submit tới master.
Cổng host và giới hạn tài nguyên xem [Compose](../../docker-compose.yml).

## Code

| Đường vào | Trách nhiệm |
| --- | --- |
| [run_ingest.py](run_ingest.py) | Bootstrap, gọi spark-submit, truyền cấu hình và lọc log |
| [jobs/ingest_olist.py](jobs/ingest_olist.py) | Entrypoint Full/incremental/status/recovery |
| [jobs/bronze_ingest](jobs/bronze_ingest/README.md) | Source, schema, delta, sink, control và kiểm chứng |
| [conf/spark-defaults.conf](conf/spark-defaults.conf) | Spark, JDBC Catalog, MinIO và event logging |

## Hai cách chạy Bronze

| Cách | Điều kiện |
| --- | --- |
| Có `--one-off` | Tạo container tạm từ service `spark-thrift-1`, chạy spark-submit thay entrypoint Thrift; không tự bật dependencies |
| Không có `--one-off` | Service `spark-thrift-1` đang chạy; launcher gọi spark-submit qua docker compose exec |

Cả hai cách hiện được launcher đặt `--master local[2]`.
Bronze qua launcher này không sử dụng hai Standalone worker.

Oracle/PostgreSQL/MinIO phải sẵn sàng.
One-off không cần daemon Thrift/History đang chạy và mặc định tắt UI/event logging.

Container tạm kết thúc không xóa dữ liệu MinIO, catalog, control hoặc volume.
Log Bronze nằm tại `tools/spark/logs/ingest/`, được Git ignore.

## Giới hạn và phục hồi

- Một master và một Thrift Server vẫn là điểm lỗi đơn.
  Hai worker không tạo HA cho master/Thrift hoặc cả máy.
- Spark có retry task/stage khi driver còn hoạt động;
  cơ chế này không thay retry/recovery của batch.
- Thrift lỗi có thể làm mất session/query; kiểm tra writer/control trước retry.
- `mem_limit` là giới hạn tài nguyên, không phải mức bộ nhớ được bảo đảm.
- History chỉ hiển thị ứng dụng có ghi event log và còn file log tương ứng.

Khởi tạo JDBC Catalog/namespace theo
[PostgreSQL init](../postgres/init/001-iceberg-catalog.sql).
Dữ liệu và metadata Iceberg nằm trên MinIO, khác sổ lakehouse_control.

## Tài liệu liên quan

- [Contract Bronze](../../docs/de/contracts/bronze.md).
- [Sequence Oracle → Bronze](../../docs/de/architecture/oracle-bronze.md).
- [Cơ chế và hàm thực hiện](../../docs/de/mechanisms.md).
- [Kiểm chứng và labs](../../docs/de/labs/README.md).

Các lệnh verify dùng fixture riêng.
`tests/ingestion` là bộ local cá nhân; đồng đội không cần bộ này để vận hành.