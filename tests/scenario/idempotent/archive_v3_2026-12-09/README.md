# Kịch bản 2 — Chạy lại không nhân đôi dữ liệu (`idempotent`)

> Kịch bản chạy trên dữ liệu đã nạp ở [Kịch bản 1](../dailyrun/README.md) (308.277 đơn). **Không nạp thêm gì vào Oracle**; chỉ chạy lại pipeline và kiểm tra số dòng, KPI không đổi.

## Mục tiêu
Chứng minh "Incremental" của đề: **chạy lại pipeline khi nguồn không đổi thì không nhân đôi dữ liệu** và KPI giữ nguyên (Bronze nạp theo khóa + `batch_id`, Silver/Gold ghi theo snapshot).

## Cách chạy
1. Xác nhận Oracle không đổi so với lần nạp trước (số dòng 7 bảng bằng nhau).
2. Trigger DAG `olist_lakehouse_pipeline` (Bronze → Silver → Gold) và ghi thời gian từng task.
3. Đo lại số dòng Oracle / Bronze / Silver / Gold (`../dailyrun/run.sh counts <nhãn>`) và KPI Gold (`run.sh gold <nhãn>`), so với dự kiến và với lần chạy trước.

## Kết quả — lần chạy có chủ đích (09/12/2026)

Run `manual__2026-12-09T12:16:13+00:00`, trigger 19:16:09 giờ VN, `success` 19:44 (≈ 28 phút). Số liệu từ Airflow: `out/run2_tasks.txt`, `out/progress2.txt`.

| Task | Bắt đầu → kết thúc (UTC) | Thời lượng |
|---|---|---:|
| `bronze.ingest_incremental_bronze` | 12:16:15 → 12:19:57 | 3 phút 42 giây |
| `bronze.reconcile_bronze_vs_source` | 12:19:58 → 12:20:58 | 1 phút 00 giây |
| `silver.run_incremental` | 12:21:01 → 12:34:21 | 13 phút 20 giây |
| `gold.build_gold` | 12:34:30 → 12:44:08 | 9 phút 38 giây |

Mọi task `success`; `rollback_if_failed` và `mark_run_failed` đều `skipped`.

| Kiểm tra | Kết quả |
|---|---|
| Số dòng Oracle = Bronze = Silver = Gold (`out/counts_after_rerun.txt`) | 7/7 bảng PASS, giữ nguyên (orders 308.277, order_items 406.537, order_payments 329.361, order_reviews 213.452, customers 308.277, products 33.259, sellers 3.151) |
| KPI Gold so với dự kiến từ Oracle (`out/gold_after_rerun.csv`) | 423/423 khớp, 0 lệch |
| KPI Gold so với lần chạy kịch bản 1 | 0 lệch |

**Kết luận: chạy lại không làm tăng số dòng và không đổi KPI.**

## Bằng chứng bổ sung: lần chạy lại theo lịch
Lần chạy theo lịch 15:40 giờ VN cùng ngày (run `scheduled__2026-12-09T08:40:00+00:00`, `success`, ≈ 37 phút) cũng chạy khi nguồn không đổi và cho cùng kết quả (xem [mục 1d](../dailyrun/README.md) của kịch bản 1). Như vậy có **hai** lần chạy lại độc lập đều không nhân đôi.

## Sự cố trong lúc chạy (ghi lại trung thực)
Lần thử đầu của kịch bản này (trigger 16:44) **bị hỏng giữa chừng, không phải do pipeline**: Docker khởi động lại lúc ~17:50 trong khi Silver đang ghi. Hệ quả và cách xử lý:

| Hiện tượng | Nguyên nhân gốc | Khắc phục |
|---|---|---|
| `silver.run_incremental` fail `SILVER_NEEDS_OPERATOR`; `silver.rollback_if_failed` fail | Writer Silver chết giữa chừng, run `129c3ed7` kẹt `RUNNING`; launcher chủ ý từ chối chạy tiếp khi chưa có người xác nhận | Kiểm tra không còn writer, chạy `run_silver.py retry --run-id 129c3ed7-… --confirm-writer-stopped` (`SUCCEEDED`, 13 phút 51 giây; log `out/silver_recovery.txt`) |
| Trino báo `Error accessing metadata file` | Docker restart làm 6 container không có `restart:` nằm im (`minio` nginx, `prometheus`, `pushgateway`, `pushgateway-tls-proxy`, `grafana`, `cadvisor`) nên Trino/Spark không với được S3 | `docker compose start` cho các container đó, sau đó `up -d` để áp cấu hình mới |
| Pushgateway `Name or service not known` | Cùng nguyên nhân: Pushgateway tắt | Đã bật lại |

Dữ liệu Bronze, Silver, Gold đã công bố **không bị ảnh hưởng** (308.277 đơn mỗi tầng sau sự cố).
Phòng ngừa: thêm `restart: unless-stopped` cho các service giám sát và proxy S3 (thuộc compose chung, cần báo Quang / quyết định của nhóm).
