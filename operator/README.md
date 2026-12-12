# Operator — reset để nạp Full lại

Chạy trên Ubuntu/WSL, từ checkout dự án. Cần Docker Compose, Python 3 và
PostgreSQL/MinIO/Trino đang healthy. Image `minio-init` phải có sẵn.

## Phạm vi

`reset_lakehouse.sh` xóa **mọi bảng/view Iceberg** đăng ký trong catalog
`iceberg` của database `iceberg`, mọi object/version/upload dở trong bucket
`lakehouse`, toàn bộ database `lakehouse_control` (gồm batch/run/watermark Bronze)
và thư mục JSON state `tools/dbt/logs/runs/` (state, backup và history Silver/Gold).
Script từ chối nếu thấy catalog trỏ ra ngoài `s3://lakehouse/warehouse/`
hoặc container thuộc checkout khác.

Script giữ Oracle nguồn, CSV, `.env`, cấu hình, bucket/policy, database catalog
và volume. Log/cache, dữ liệu giám sát và database Airflow không thuộc reset.

## Chạy

~~~bash
# Xem trước phạm vi.
bash operator/reset_lakehouse.sh --dry-run

# Reset; nhập đúng RESET lakehouse khi được hỏi.
bash operator/reset_lakehouse.sh
~~~

`--dry-run` không dừng writer hoặc xóa dữ liệu. Nó dùng container `mc` tạm
(`--rm --no-deps`) để kiểm tra MinIO; không tự bật các service phụ thuộc.
`--yes` bỏ lời nhắc xác nhận, chỉ dùng khi đã chủ động chấp nhận phạm vi xóa.

Sau xác nhận, script dừng container Spark/dbt/Airflow trong cùng checkout,
kiểm tra khóa ingest/query Trino, xóa bảng qua engine, rồi dọn object còn sót
và xóa control. Connection DBeaver tới control sẽ bị ngắt. Các writer đã dừng
không tự được bật lại; không chạy job khác trong lúc reset.

Nếu một bước lỗi hoặc bị ngắt, reset có thể đã làm một phần và không có rollback.
Kiểm tra writer/query cũ đã dừng, xem lại `--dry-run` rồi chạy lại.
Không bỏ qua lỗi để chạy Full.

## Nạp lại

Chỉ sau khi script báo **RESET HOÀN TẤT**, bắt đầu [Full load liền mạch](../docs/de/runbooks/full-load.md): bootstrap/source marker, Full Bronze và baseline, Full Silver/checkpoint, rồi Full Gold.

Script không tự chạy pipeline. Oracle/CSV vẫn được giữ; kiểm tra nguồn hiện có thay vì gọi loader nạp chồng. Dùng ID mới từ chính lần khởi tạo lại; không nối checkpoint/ID cũ vào chuỗi mới.
