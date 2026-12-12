# Kịch bản 1 — Chạy hằng ngày (`dailyrun`)

> **DỮ LIỆU THỬ** (sinh trong schema `OLIST_TEST`, nạp vào `OLIST`; bản xuất CSV thống kê & dữ liệu mẫu lưu tại `data/`), không phải dữ liệu thật.
> Mục tiêu: pipeline Bronze → Silver → Gold nhận đúng dữ liệu mới và dữ liệu cập nhật; số dòng Oracle = Bronze = Silver = Gold;
> KPI tính từ Gold = KPI tính trực tiếp từ Oracle. Ghi mốc thời gian hoàn thành của từng lần chạy để đối chiếu.
> Chạy lại ngày 10/12/2026 trên pipeline thống nhất (Bronze, Silver WAP + quarantine, Gold WAP). Bản chạy trên
> pipeline cũ (09/12/2026) lưu ở `archive_v3_2026-12-09/`.

## 1. Kết quả

| Bước | Hoàn thành (giờ VN) | Thời lượng | Oracle `orders` | Số dòng 8 bảng (Oracle = Bronze = Silver = Gold) | KPI Gold = Oracle |
|---|---|---:|---:|:--:|:--:|
| Baseline (`mode=full`) — lỗi ở Gold, xem mục 3 | 11:10:56 | 31m32s | 108.277 | — | — |
| Baseline hoàn tất (daily dựng Gold) | **11:25:22** | 12m41s | 108.277 | **PASS** | **423/423** |
| Giai đoạn 0: +10.000 đơn đang xử lý | **11:47:42** | 19m21s | 118.277 | **PASS** | **423/423** |
| Giai đoạn chính: +190.000 đơn mới, 10.000 đơn cập nhật | **12:18:26** | 21m37s | 308.277 | **PASS** | **423/423** |

Quarantine = 0 dòng ở mọi bước (dữ liệu thử sạch). Số dòng sau giai đoạn chính: orders 308.277, order_items 406.537,
order_payments 329.361, order_reviews 213.452, customers 308.277, products 33.259, sellers 3.151.

Thời gian từng tầng của giai đoạn chính (log `logs/03_chay_daily_chinh/04_daily_after_main/RUN.md`):

| Task | Bắt đầu → kết thúc (giờ VN) | Thời lượng |
|---|---|---:|
| `bronze_ingest` | 11:56:57 → 12:04:23 | 7m25s |
| `bronze_audit` | 12:04:24 → 12:04:37 | 13s |
| Silver (`silver_begin` → `silver_commit`) | 12:04:39 → 12:12:34 | ~8 phút |
| Gold (`gold_begin` → `gold_commit`) | 12:12:35 → 12:18:25 | ~6 phút |

Log `silver_commit` của giai đoạn chính ghi đúng số đã nạp: orders +190.000 thêm mới, 10.000 cập nhật; tổng 971.561 dòng
đầu vào, 0 dòng cách ly.

### 1.1 Đối soát số dòng 8 bảng sau giai đoạn chính (`out/counts_sau-giai-doan-chinh.md`)

| Bảng (Oracle / Bronze / Silver → Gold) | Oracle | Bronze | Silver | Quarantine | Gold | Kết quả |
|---|---:|---:|---:|---:|---:|:--:|
| `product_category_name_translation` → `dim_category` | 71 | 71 | 71 | 0 | 74 *(+3 mã chưa dịch/mặc định)* | **PASS** |
| `customers` → `dim_customer` | 308.277 | 308.277 | 308.277 | 0 | 308.277 | **PASS** |
| `sellers` → `dim_seller` | 3.151 | 3.151 | 3.151 | 0 | 3.151 | **PASS** |
| `products` → `dim_product` | 33.259 | 33.259 | 33.259 | 0 | 33.259 | **PASS** |
| `orders` → `fct_orders` | 308.277 | 308.277 | 308.277 | 0 | 308.277 | **PASS** |
| `order_items` → `fct_order_items` | 406.537 | 406.537 | 406.537 | 0 | 406.537 | **PASS** |
| `order_payments` → `fct_order_payments` | 329.361 | 329.361 | 329.361 | 0 | 329.361 | **PASS** |
| `order_reviews` → `fct_order_reviews` | 213.452 | 213.452 | 213.452 | 0 | 213.452 | **PASS** |

*(Gold `dim_date`: 3.772 ngày. Chi tiết trước và sau giai đoạn 0 xem `out/counts_truoc.md`, `out/counts_sau-giai-doan-0.md`.)*

### 1.2 Đối soát KPI Oracle vs Gold (`out/STATS.md`)

| Pha | Số KPI so sánh | Khớp | Lệch | Thiếu ở Gold | Kết quả |
|---|---:|---:|---:|---:|:--:|
| Trước (Baseline 108.277 đơn) | 423 | 423 | 0 | 0 | **PASS** |
| Giai đoạn 0 (118.277 đơn) | 423 | 423 | 0 | 0 | **PASS** |
| Giai đoạn chính (308.277 đơn) | 423 | 423 | 0 | 0 | **PASS** |

Một số chỉ số chính sau giai đoạn chính (Oracle dự kiến vs Gold thực tế):

| KPI | Chiều | Trước (Oracle/Gold) | Giai đoạn 0 (Oracle = Gold) | Giai đoạn chính (Oracle = Gold) | Khớp |
|---|---|---:|---:|---:|:--:|
| `M01` (đơn đã giao) | ALL | 101.993 | 101.993 | 239.085 | **OK** |
| `M02` (tổng giá trị hàng đã giao, BRL) | ALL | 14.371.110,52 | 14.371.110,52 | 42.807.402,80 | **OK** |
| `M20` (khách đã mua) | ALL | 94.475 | 94.475 | 195.280 | **OK** |
| `M21` (khách mua nhiều lần) | ALL | 6.087 | 6.087 | 34.792 | **OK** |
| `M25` (đơn xét đúng hạn) | ALL | 101.985 | 101.985 | 239.077 | **OK** |
| `M27` (tỷ lệ giao đúng hạn) | ALL | 0,93468 | 0,93468 | 0,93641 | **OK** |

### 1.3 Dòng log kiểm chứng chính (Lỗi baseline → Sửa → Chạy daily chính)

- **Lỗi trùng nhánh WAP lúc dựng baseline (`logs/01_loi_trung_nhanh_gold/00_full_baseline/RUN.md`):**
```text
[gold_dims_write] -> AirflowException: [ERROR_CODE=GOLD_INFRA] [CATEGORY=infrastructure] Invalid WAP branch
[gold_dims_write] Run failure log: ghi FAILED (gold/GOLD_INFRA, run_id=c80191e3-3a8e-5761-af2d-53cb7182da34)
```
- **Phục hồi baseline sau khi vá tên nhánh `wap_silver_*` / `wap_gold_*` (`logs/02_chay_sua_lai_baseline/00b_recovery_gold_abandon/RUN.md` → `00c_daily_build_gold/RUN.md`):**
```text
[gold_abandon] run_dbt.py gold abandon --run-id c80191e3-3a8e-5761-af2d-53cb7182da34 --confirm-writer-stopped  -> status='OK'
[00c_daily_build_gold/gold_commit] Gold commit [OK] ... TỔNG 1.809.081 dòng (22 bảng Gold dựng đủ; KPI 423/423 PASS)
```
- **Chạy tăng trưởng giai đoạn chính +190.000 đơn mới & 10.000 đơn cập nhật (`logs/03_chay_daily_chinh/04_daily_after_main/RUN.md`):**
```text
[bronze_audit] Bronze delta audit OK: batch=6cbbab21-363a-54b2-87b0-4d4be361bd01 mode=INCREMENTAL delta_rows=971561
[silver_commit] Silver commit [OK] run_id=6cbbab21-363a-54b2-87b0-4d4be361bd01
  orders         Trước=118.277  Sau=308.277  Chênh lệch=+190.000  Thêm mới=190.000  Cập nhật=10.000  Đầu vào=200.000  Chấp nhận=200.000  Cách ly=0
  TỔNG (8 bảng)  Trước=640.824  Sau=1.602.385  Chênh lệch=+961.561  Thêm mới=961.561  Cập nhật=10.000  Đầu vào=971.561  Chấp nhận=971.561  Cách ly=0
[gold_commit] Gold commit [OK] run_id=6cbbab21-363a-54b2-87b0-4d4be361bd01
  Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10 11:57:55 (Asia/Ho_Chi_Minh) (SCN 22356966)
```

## 2. Cách làm (chạy lại được)

Chạy tại gốc repo, Git Bash. Script dùng chung: `tests/scenario/af.py` (trigger DAG, chờ, ghi `RUN.md` + log từng task),
`tests/scenario/sql.sh` (chạy file SQL Oracle/Trino, ghi log có mốc giờ).

| # | Việc | Lệnh | Bằng chứng |
|---|---|---|---|
| 0 | Gỡ dữ liệu thử cũ khỏi Oracle (về 108.277 đơn gốc) | `sql/98_revert_oracle.sql` | `logs/01_loi_trung_nhanh_gold/00_revert_oracle_*.log` |
| 1 | Chuẩn bị DB điều khiển Bronze | `python -B tools/spark/run_ingest.py bootstrap` | `logs/01_loi_trung_nhanh_gold/01_bootstrap_control_*.log` |
| 2 | Baseline (lỗi trùng nhánh Gold → phục hồi) | `af.py trigger ... 00_full_baseline ...` → `00b_recovery_gold_abandon` → `00c_daily_build_gold` | `logs/01_loi_trung_nhanh_gold/00_full_baseline/`, `logs/02_chay_sua_lai_baseline/` |
| 3 | Số dòng + KPI trước khi nạp | `bash tests/scenario/dailyrun/run.sh counts truoc`; `run.sh gold before`; `run.sh report` | `out/counts_truoc.md`, `out/STATS.md` |
| 4 | Nạp giai đoạn 0 | `bash tests/scenario/sql.sh ora tests/scenario/dailyrun/sql/40_load_seed.sql ...` | `logs/03_chay_daily_chinh/01_load_seed_oracle.log` |
| 5 | Daily sau giai đoạn 0 | `python tests/scenario/af.py trigger tests/scenario/dailyrun 02_daily_after_seed olist_lakehouse_pipeline '{"mode":"daily"}'` | `logs/03_chay_daily_chinh/02_daily_after_seed/` |
| 6 | Đối soát giai đoạn 0 | `run.sh counts sau-giai-doan-0`; `run.sh gold after0`; `run.sh report` | `out/counts_sau-giai-doan-0.md` |
| 7 | Nạp giai đoạn chính | `sql.sh ora .../41_load_main.sql ...` | `logs/03_chay_daily_chinh/03_load_main_oracle.log` |
| 8 | Daily sau giai đoạn chính | `af.py trigger ... 04_daily_after_main ... '{"mode":"daily"}'` | `logs/03_chay_daily_chinh/04_daily_after_main/` |
| 9 | Đối soát giai đoạn chính | `run.sh counts sau-giai-doan-chinh`; `run.sh gold after1`; `run.sh report` | `out/counts_sau-giai-doan-chinh.md`, `out/STATS.md` |

KPI dự kiến (`out/oracle_exp0.csv`, `out/oracle_exp1.csv`) tính thẳng từ Oracle bằng `sql/30_kpi_oracle.sql`; KPI thực tế
tính từ Gold bằng `sql/31_kpi_gold.sql` (theo tên bảng Gold hiện tại). So khớp: `report.py` → `out/STATS.md`.

## 3. Sự cố gặp trong lúc chạy và cách xử lý (theo runbook)

| # | Hiện tượng | Nguyên nhân gốc | Khắc phục | Phòng ngừa | Trạng thái |
|---|---|---|---|---|:--:|
| 1 | `product_category_name_translation_silver_write` lỗi `PARSE_SYNTAX_ERROR ... near 'cast'` | Bảng không có quy tắc dòng nào nên macro sinh `CASE` chỉ có `ELSE` | Thêm nhánh `when false` vào `silver_row_reason` (`tools/dbt/macros/silver_quality.sql`); retry cùng run → OK | Đề xuất cho DE: phân loại lỗi SQL/code fail ngay thay vì `INFRA` | **Đã fix** *(phòng ngừa: đề xuất DE)* |
| 2 | `gold_dims_write` lỗi `Cannot override ref, already set snapshot id` | Silver và Gold dùng chung UUID nên trùng tên nhánh WAP; Gold đọc Silver bằng `VERSION AS OF` bị Iceberg từ chối | Đặt tên nhánh theo tầng `wap_silver_<uuid>` / `wap_gold_<uuid>`; `olist_recovery` `action=gold_abandon` (runbook 5.2 kịch bản 14); daily mới dựng Gold | Đã thêm unit test `WapBranchNameTest` | **Đã fix** |
| 3 | Docker khởi động lại 2 lần trong ngày (~10:00, ~12:45) | Ngoài pipeline (máy chủ / Docker Desktop restart) | Bật lại các container giám sát/proxy bị dừng (`Exited 255`) | Đề xuất thêm `restart: unless-stopped` cho nhóm giám sát (phần Platform) | **Chưa fix** *(đề xuất Platform)* |
