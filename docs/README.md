# Tài liệu dự án

Chọn tài liệu theo việc cần làm; chạy lệnh từ gốc checkout có `docker-compose.yml`.

| Nhu cầu | Bắt đầu tại |
| --- | --- |
| Khởi tạo toàn luồng DE lần đầu | [Full load: nguồn → Bronze → Silver → Gold](de/runbooks/full-load.md) |
| Hiểu kiến trúc và tìm code DE | [Mục lục DE](de/README.md) |
| Dựng/quản lý dịch vụ, cổng và tài khoản | [Hướng dẫn Docker](docker-guide.md) |
| Theo dõi công việc Platform | [Trạng thái nền tảng](platform-status.md) |
| Chạy pipeline qua Airflow, backfill và dashboard | [Runbook mục 5-6](runbook.md) |
| Hiểu và cấu hình giám sát từ con số 0 | [Prometheus + Pushgateway](prometheus.md), [Grafana (dashboard, cảnh báo)](grafana.md) |
| Học đọc/sửa file cấu hình Grafana + Prometheus (JSON dashboard, YAML) | [Hướng dẫn cấu hình](grafana-config-guide.md) |
| Xử lý sự cố dịch vụ | [Runbook chung](runbook.md), [nhật ký sự cố](incident-log.md) |
| Chuẩn bị nội dung báo cáo DE | [Thuyết minh DE](de/report.md) |

## Trách nhiệm tài liệu

- **Platform:** môi trường, storage/catalog, runtime, quyền kết nối và dịch vụ giám sát.
- **DE:** nguồn, hợp đồng dữ liệu, pipeline Bronze/Silver/Gold và giao diện điều khiển job.
- **DataOps:** kiểm chứng, giám sát, điều tra sự cố và tổng hợp vận hành; dùng runbook/cổng chất lượng do DE bàn giao.

Tài liệu DE hiện hành nằm trong `docs/de/`. Trạng thái kiểm chứng DE được quản lý tại [bảng kiểm chứng](de/labs/README.md); trạng thái cấu hình hạ tầng không tự chứng minh pipeline hoặc cảnh báo đã chạy.
