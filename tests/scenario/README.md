# Minh chứng Kịch bản Kiểm thử (`tests/scenario/`)

Mỗi kịch bản được tách rõ thư mục **log lúc xảy ra lỗi (`01_loi/`)** và **log lúc sửa nguồn & chạy phục hồi (`02_chay_sua_lai/`)** để dễ tra cứu và đối soát.

## 1. Cấu trúc tổng thể

| Kịch bản | Thư mục | Kết quả | Tổ chức log (`logs/`) |
|---|---|:--:|---|
| **KB1 — Chạy hằng ngày (`200.000` đơn đạt chuẩn)** | [`dailyrun/`](dailyrun/README.md) | **PASS** (8/8 bảng, 423/423 KPI) | • `data/`: CSV thống kê số dòng + toàn bộ `50` seller / `300` product mới + mẫu `200` dòng/bảng<br>• `logs/01_loi_trung_nhanh_gold/`: sự cố trùng nhánh WAP lúc chạy baseline<br>• `logs/02_chay_sua_lai_baseline/`: hủy Gold lỗi và dựng lại thành công<br>• `logs/03_chay_daily_chinh/`: chạy tăng trưởng sạch GĐ 0 (+10k) & GĐ chính (+190k mới, 10k sửa) |
| **KB2 — Chạy lại không nhân đôi (`idempotent`)** | [`idempotent/`](idempotent/README.md) | **PASS** (11/11 bảng giữ nguyên snapshot) | • `logs/01_truoc_khi_chay/`: chụp snapshot `main` & số dòng ban đầu<br>• `logs/02_chay_lai_cung_run/`: clear toàn bộ DAG run cũ (cùng UUID) + chụp lại<br>• `logs/03_chay_daily_khong_doi/`: chạy lượt `daily` mới lúc nguồn không đổi + chụp lại |
| **KB3 — Dữ liệu lỗi, phục hồi & Auto-Replay** | [`bad_data/`](bad_data/README.md) | **PASS** (5/5 nhánh B1–B5) | • `data/`: đầy đủ 100% file CSV đầu vào lỗi & bản đã sửa cho cả B1–B5 + bảng tổng hợp quarantine<br>• Mỗi nhánh trong `logs/` đều chia 2 thư mục **`01_loi/`** và **`02_chay_sua_lai/`**:<br>  `B1_bronze_schema_error/`, `B2_quarantine_duoi_nguong/`, `B3_vuot_nguong_sua_update/`, `B4_vuot_nguong_sua_delete/`, `B5_auto_replay_dq_moi/` |

## 2. Tiện ích dùng chung & minh chứng trong từng `RUN.md`

- Mỗi thư mục run đều có file `RUN.md` kèm mục **`## Dòng log kiểm chứng chính`** (trích nguyên văn từ `tasks/*.log`: UUID, `bronze_ingest`/`bronze_audit`, `silver_audit`/`silver_commit`, `gold_audit`/`gold_commit`, hoặc kết quả `olist_recovery`).
- `af.py`: trigger/clear/wait DAG trên Airflow, tự xuất `RUN.md` kèm dòng log kiểm chứng + log đầy đủ từng task; lệnh `python tests/scenario/af.py enrich tests/scenario` cập nhật lại mục log kiểm chứng cho toàn bộ `RUN.md`.
- `sql.sh`: chạy file SQL Oracle / Trino và lưu log có mốc giờ VN.
- `export_logs.py`: trích xuất log chi tiết từng task từ Airflow.
- `grafana_check_20261210_1313.txt`: kết quả kiểm tra 4 dashboard và 15 cảnh báo Grafana.
