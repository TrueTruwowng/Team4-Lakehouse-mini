# data — dữ liệu thử và landing

Thư mục được mount chỉ đọc vào Spark tại `/opt/lakehouse/data`.

| Đường dẫn | Vai trò |
| --- | --- |
| `sample/orders_sample.csv`, `sample/orders_sample_day2.csv` | Fixture của lab mẫu, không phải Olist và không là hợp đồng nguồn hiện hành |
| `landing/` | Chỗ đặt file local khi cần; dữ liệu thật được Git ignore |

Core Olist dùng 8 CSV tại `tools/oracle/data/` để khởi tạo Oracle.
Spark ingest Oracle, không nạp CSV sample/landing thêm lần nữa.
Batch là UUID do job tạo, không lấy tên file làm batch_id.

Airflow có thể retry task theo cấu hình, nhưng không tự bảo đảm
chạy lại không nhân đôi dữ liệu. Logic này do job ingest và control
đảm nhiệm. Xem [Airflow](../tools/airflow/README.md).

Hướng dẫn: [Full load](../docs/de/runbooks/full-load.md).
Quy tắc: [contract nguồn](../docs/de/contracts/source.md).

Không đưa CSV thật hoặc dữ liệu nhạy cảm vào Git.