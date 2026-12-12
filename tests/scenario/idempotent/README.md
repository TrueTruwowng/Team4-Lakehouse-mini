# Kịch bản 2 — Chạy lại không nhân đôi (`idempotent`)

> Chạy ngày 10/12/2026 ngay sau kịch bản 1 (Oracle 308.277 đơn). Bản chạy trên pipeline cũ (09/12/2026) lưu ở `archive_v3_2026-12-09/`.
> Mục tiêu: (a) chạy lại **đúng một DAG run** đã xong (cùng UUID) không ghi thêm gì; (b) một DAG run **mới** khi nguồn không
> đổi cũng không ghi gì và không dựng lại Gold. Bằng chứng: snapshot `main` + số dòng của các bảng không đổi, không trùng khóa.

## 1. Kết quả

| Bước | Hoàn thành (giờ VN) | Thời lượng | Kết quả |
|---|---|---:|---|
| 1. Chụp snapshot `main` + số dòng trước | 12:58:59 | — | `logs/01_truoc_khi_chay/01_snapshots_truoc.log` (11 bảng; trùng khóa = 0) |
| 2. Clear toàn bộ run `manual__04_daily_after_main__20261210T045643` (UUID `6cbbab21-363a-54b2-87b0-4d4be361bd01`) | **13:08:49** | 9m32s | **success**; Bronze `already_completed`; Silver/Gold mọi bước `ALREADY_DONE` (`logs/02_chay_lai_cung_run/02_clear_cung_run/RUN.md`) |
| 3. Chụp lại | — | — | `logs/02_chay_lai_cung_run/03_snapshots_sau_clear.log`: **giống hệt** bước 1 |
| 4. Daily mới, Oracle không đổi | **13:22:04** | 9m09s | **success**; Silver `NO_CHANGES` (commit chỉ dời mốc batch), Gold `NO_CHANGES` (`logs/03_chay_daily_khong_doi/04_daily_nguon_khong_doi/RUN.md`) |
| 5. Chụp lại | — | — | `logs/03_chay_daily_khong_doi/05_snapshots_sau_daily.log`: **giống hệt** bước 1 (kể cả `bronze.orders`) |

Snapshot `main` không đổi sau cả hai lần chạy, ví dụ `silver.orders` = `8204526559583274276`, `gold.fct_orders` =
`5156647358545510367`, `bronze.orders` = `8682026970509134028`; số dòng 308.277; trùng `order_id` = 0 ở Bronze/Silver/Gold.

### 1.1 Đối soát snapshot `main` và số dòng 11 bảng (`01` vs `03` vs `05`)

| Bảng | Snapshot `main` (Trước = Sau clear = Sau daily) | Số dòng (Trước / Sau clear / Sau daily) | Khớp |
|---|---:|---:|:--:|
| `bronze.orders` | `8682026970509134028` | 308.277 / 308.277 / 308.277 | **PASS** |
| `silver.customers` | `6501377649171026497` | 308.277 / 308.277 / 308.277 | **PASS** |
| `silver.orders` | `8204526559583274276` | 308.277 / 308.277 / 308.277 | **PASS** |
| `silver.order_items` | `2133271359940075868` | 406.537 / 406.537 / 406.537 | **PASS** |
| `silver.order_payments` | `2427630072349597920` | 329.361 / 329.361 / 329.361 | **PASS** |
| `silver.order_reviews` | `636165743770322773` | 213.452 / 213.452 / 213.452 | **PASS** |
| `silver_quarantine.rejected_records` | `7186905383342939585` | 0 / 0 / 0 | **PASS** |
| `gold.dim_customer` | `7812936258333484213` | 308.277 / 308.277 / 308.277 | **PASS** |
| `gold.fct_orders` | `5156647358545510367` | 308.277 / 308.277 / 308.277 | **PASS** |
| `gold.fct_order_items` | `4823809718474962491` | 406.537 / 406.537 / 406.537 | **PASS** |
| `gold.mart_orders_monthly` | `3926103119836132924` | 26 / 26 / 26 | **PASS** |

### 1.2 Đối soát trùng khóa chính

| Kiểm tra | Trước | Sau clear cùng run | Sau daily nguồn không đổi | Kết quả |
|---|---:|---:|---:|:--:|
| `bronze.orders` trùng `order_id` | 0 | 0 | 0 | **PASS** |
| `silver.orders` trùng `order_id` | 0 | 0 | 0 | **PASS** |
| `gold.fct_orders` trùng `order_id` | 0 | 0 | 0 | **PASS** |

### 1.3 Dòng log kiểm chứng chính

- **Trước khi chạy (`logs/01_truoc_khi_chay/01_snapshots_truoc.log`):**
```text
bronze.orders   | 8682026970509134028 | 308277
silver.orders   | 8204526559583274276 | 308277
gold.fct_orders | 5156647358545510367 | 308277
trùng order_id  | bronze=0 | silver=0 | gold=0
```
- **Clear toàn bộ DAG run cùng UUID (`logs/02_chay_lai_cung_run/02_clear_cung_run/RUN.md`):**
```text
[bronze_ingest] {"event": "already_completed", "batch_id": "6cbbab21-363a-54b2-87b0-4d4be361bd01"}
[silver_begin]  Silver begin [ALREADY_DONE] ... (8/8 bảng Silver trả ALREADY_DONE)
[gold_begin]    Gold begin [ALREADY_DONE] ... (dims/facts/marts trả ALREADY_DONE)
```
- **Run daily mới khi nguồn không đổi (`logs/03_chay_daily_khong_doi/04_daily_nguon_khong_doi/RUN.md`):**
```text
[bronze_audit]  Bronze delta audit OK: batch=d9904c0b-2982-59ce-b6e9-320884e3c36d mode=INCREMENTAL delta_rows=0
[silver_commit] Silver commit [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d
[gold_commit]   Gold commit [NO_CHANGES] run_id=d9904c0b-2982-59ce-b6e9-320884e3c36d
```
- **Đối chiếu sau chạy (`03_snapshots_sau_clear.log` và `05_snapshots_sau_daily.log`):** `diff` 11/11 `main_snapshot` và số dòng ra rỗng (`0` khác biệt).

Vì sao không nhân đôi:
- Mỗi DAG run có một UUID (uuid5 của dag_id + run_id Airflow) dùng chung cho Bronze `batch_id` và Silver/Gold `run_id`.
  Clear cùng run → cùng UUID → Bronze thấy batch đã `SUCCEEDED`, Silver/Gold thấy run đã commit → `ALREADY_DONE`.
- Bronze/Silver ghi bằng MERGE theo khóa; quarantine xóa rồi ghi lại theo `(run_id, bảng)`; Gold dựng lại toàn bảng trên nhánh WAP.
- Run mới khi nguồn không đổi: Silver thấy delta = 0 ở cả 8 bảng → `NO_CHANGES`; Gold so snapshot Silver đã ghim với lần
  dựng trước → giống nhau → `NO_CHANGES`.

## 2. Cách làm

```bash
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql tests/scenario/idempotent/logs/01_truoc_khi_chay/01_snapshots_truoc.log
python tests/scenario/af.py clear tests/scenario/idempotent 02_chay_lai_cung_run/02_clear_cung_run olist_lakehouse_pipeline <run_id cần chạy lại>
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql tests/scenario/idempotent/logs/02_chay_lai_cung_run/03_snapshots_sau_clear.log
python tests/scenario/af.py trigger tests/scenario/idempotent 03_chay_daily_khong_doi/04_daily_nguon_khong_doi olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/idempotent/sql/10_main_snapshots_trino.sql tests/scenario/idempotent/logs/03_chay_daily_khong_doi/05_snapshots_sau_daily.log
diff <(grep "|" tests/scenario/idempotent/logs/01_truoc_khi_chay/01_snapshots_truoc.log | sort) <(grep "|" tests/scenario/idempotent/logs/03_chay_daily_khong_doi/05_snapshots_sau_daily.log | sort)
```

Trên giao diện Airflow, bước 2 tương đương: DAG `olist_lakehouse_pipeline` → chọn DAG run → **Clear** toàn bộ task.

## 3. Sự cố & ghi nhận trong lúc chạy

| # | Hiện tượng | Nguyên nhân gốc | Khắc phục / hướng xử lý | Trạng thái |
|---|---|---|---|:-:|
| 1 | Clear toàn bộ DAG run đã commit mất ~9,5 phút | 44 task đều khởi động runner để tự xác nhận `ALREADY_DONE` | Hành vi an toàn; có thể tối ưu bằng bước skip nhanh (tương tự `NO_CHANGES`) | **Chưa tối ưu** *(để phiên bản sau)* |
| 2 | Run daily nguồn không đổi mất ~7 phút ở Bronze | Bronze cần quét Oracle Flashback để xác nhận delta = 0; Silver/Gold chỉ tốn ~2 phút nhờ nhánh bỏ qua nhanh `NO_CHANGES` | Đã tối ưu nhánh bỏ qua nhanh ở Silver/Gold (`begin_unchanged`) | **Đã fix** *(Silver/Gold)* |
