# tools/grafana/ — Dashboard và cảnh báo

Grafana là giao diện duy nhất cho người vận hành: dashboard, Explore (gõ PromQL), cảnh báo.
Mọi thứ nạp tự động từ file khi container khởi động, không cần thao tác tay.

| Đường dẫn | Nội dung | Trạng thái |
|---|---|---|
| `provisioning/datasources/prometheus.yml` | Datasource Prometheus (uid `prometheus`) | Xong |
| `provisioning/datasources/trino.yml` | Datasource **Trino** (uid `trino`, plugin `trino-datasource` 1.4.1 cài bằng `GF_INSTALL_PLUGINS` trong compose): user chỉ đọc `trino_analyst`, mật khẩu qua biến `TRINO_ANALYST_PASSWORD`, `tlsSkipVerify` vì chứng chỉ tự ký. Nạp lại không cần restart: `POST /api/admin/provisioning/datasources/reload` | Xong; `Data source is working`; thành phần phụ cần mentor xác nhận |
| `provisioning/dashboards/dashboards.yml` | Nạp file JSON trong `dashboards/`; mỗi thư mục con (`Analytics/`, `Pipeline/`) thành một folder Grafana | Xong |
| `provisioning/alerting/lakehouse-rules.yml` | Quy tắc cảnh báo Grafana Alerting (đọc khi khởi động: sửa xong `docker compose restart grafana`) | 11 quy tắc (tiếng Anh, mỗi rule có `summary` và `description` chỉ rõ lỗi ở đâu): `platform` 6 (service down, memory gần giới hạn, OOM, RAM/CPU Docker cao, Spark task lỗi), `pipeline` 1 (job lỗi), `batch_pipeline` 3 (cần xử lý tay, hạ tầng, trễ lịch), `data_quality` 1 (check dữ liệu lỗi). Lỗi `INVALID_PARAMS` (lần chạy bị từ chối vì tham số) không tính là job lỗi. Ngưỡng ghi "proposed" (CPU > 90% 10 phút) là mặc định đề xuất, nhóm cần chốt. Rule cũ phụ thuộc exporter `platform_health` và hai rule lag Silver/Gold đã bị xóa qua `deleteRules` |
| `logs/` | `grafana.log` (bind mount `/var/log/grafana`, không commit) | Tự sinh |
| `dashboards/Pipeline/olist-overview.json` | Dashboard **Olist Overview** (Tầng 1): sức khỏe tổng quát từng pipeline và tầng, click ô để mở Olist Pipeline đã lọc theo job. Hai dashboard còn lại link về đây | Xong |
| `dashboards/Pipeline/olist-pipeline.json` | Dashboard **Olist Pipeline** (tiếng Anh), một dashboard cho cả pipeline. Biến `pipeline`/`job` tự nhận mọi DAG đẩy `lakehouse_job_*`; thêm `dag_type` (chạy thường / backfill, lọc theo tên job) và `status` (thành công / lỗi). Hàng: Overview, Bronze: ingest, **Silver: transform**, **Gold: build** (SCN, độ trễ giữa các tầng, cờ kiểm tra, số dòng 8 bảng Gold), Platform. Không giám sát Oracle. Độ trễ SCN chỉ hiển thị, chưa có ngưỡng cảnh báo | Mọi truy vấn PromQL đã chạy thử trên Prometheus thật; chưa soát bố cục bằng trình duyệt |
| `dashboards/Pipeline/olist-platform.json` | Dashboard **Olist Platform** (hạ tầng): CPU và RAM (% giới hạn) của Spark, Airflow, Trino, Network, Throughput (MinIO, Trino, Spark), Object Store và hàng thu gọn **Data Lake Files** đọc thẳng từ Trino (`$files`, `$snapshots`) bằng datasource Trino, không qua Airflow hay Prometheus. Hai dashboard có link qua lại | Xong |
| `dashboards/olist-business-questions.json` | **Business Questions (Q01-Q10)** (BI, tách khỏi dashboard vận hành): SQL trực tiếp trên Gold qua datasource Trino; bộ chọn thời gian lọc theo ngày đặt hàng; đọc toàn bộ Gold, không tách dữ liệu gốc/sinh thêm | 41/41 truy vấn đã chạy được qua API Grafana, số khớp Spark; chưa soát bố cục bằng trình duyệt |
| `lakehouse_job_schedule_interval_seconds` | Gauge do `push_metrics` đẩy (độ dài data interval của DAG); rule `batch-stale` dùng nó để tự biết chu kỳ. DAG chạy tay không có chu kỳ nên không bị đánh giá | Mới sửa code; chỉ xuất hiện sau lần chạy **theo lịch** tiếp theo |

Truy cập: https://localhost:3000 (tài khoản trong `.env`; dashboard/alert dùng datasource Prometheus HTTPS).
