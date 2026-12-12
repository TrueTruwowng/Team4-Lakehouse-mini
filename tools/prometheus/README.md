# tools/prometheus/ — Giám sát (Prometheus + Grafana)

Công cụ mở rộng của nhóm 4. Dùng cho **vận hành** (hạ tầng, pipeline, chất lượng dữ liệu), không phải dashboard BI. Ngoại lệ có chủ đích (nhóm trưởng chốt 01/12/2026): dashboard `olist-business` (Business Questions, Q01-Q10 và KPI M01-M35) cho `docs/nghiepvu.xlsx` đọc Gold trực tiếp qua Trino, không dùng Prometheus.

| Đường dẫn | Vai trò |
|---|---|
| `tools/prometheus/prometheus.yml` | Chỉ scrape và lưu số liệu (MinIO cụm và từng node, Spark Thrift Server, Pushgateway, Grafana, Trino). Không đặt quy tắc cảnh báo ở đây |
| `tools/prometheus/logs/` | Trống: Prometheus/Pushgateway log ra stdout (`docker compose logs prometheus`) |
| `tools/grafana/` | Giao diện duy nhất: datasource, dashboard và **cảnh báo Grafana Alerting**, tất cả nạp tự động từ file |

Pushgateway (nhận số liệu của job batch) chạy cùng stack, không cần file cấu hình riêng. Số liệu được **lưu ra volume `pushgateway_data`** (`--persistence.file=/pushgateway/metrics.db`, ghi mỗi 1 phút và khi tắt êm), nên restart, tạo lại container hay `operator/reset_lakehouse.sh` không làm mất lần chạy gần nhất của từng DAG. Chỉ `docker compose down -v` hoặc xóa volume mới làm mất.
Danh mục metric, panel và cảnh báo đầy đủ nằm trong tài liệu nội bộ `metrics.md` (mục 7.2–7.9), được quản lý ngoài repository; hỏi nhóm để được cấp quyền. Các rule đang được provision nằm trong `tools/grafana/provisioning/alerting/`.

Trino được scrape qua HTTPS nội bộ (`trino:8443`) bằng user `prometheus`, chỉ có quyền đọc system information và không có quyền catalog. Chứng chỉ tự ký được bỏ qua xác minh chỉ trong môi trường lab.

| Dịch vụ | URL |
|---|---|
| Grafana | https://localhost:3000 |
| Prometheus | https://localhost:9090 (chỉ khi cần điều tra sâu) |
| Pushgateway | https://localhost:9091 |

## Giảm tải CPU/RAM khi chạy Docker

- Kiểm tra container nào đang dùng tài nguyên trước khi chỉnh cấu hình: `docker stats`.
- Chỉ bật profile khi cần. Tránh `airflow` (thêm nhiều tiến trình), `oracle` và `resources` (cAdvisor); cAdvisor cần quyền cao và chỉ hữu ích khi cần theo dõi tài nguyên từng container.
- Khi tạm thời không cần giám sát, dừng các dịch vụ liên quan mà không xóa dữ liệu: `docker compose stop prometheus grafana pushgateway`.
- Nếu vẫn cần metrics nhưng muốn giảm tải scrape, tăng `global.scrape_interval` trong `prometheus.yml` từ `15s` lên `30s` hoặc `60s`. Metrics sẽ cập nhật thưa hơn.
- `mem_limit` trong Compose chỉ đặt mức trần bộ nhớ, không làm container tự dùng ít RAM hơn. Tránh hạ giới hạn quá thấp vì container có thể bị OOM-kill; trên Docker Desktop, giới hạn tổng CPU/RAM trong **Settings → Resources** nếu cần bảo vệ máy host.
