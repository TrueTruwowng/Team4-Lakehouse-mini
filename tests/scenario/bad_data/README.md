# Kịch bản 3 — Dữ liệu lỗi & Phục hồi (`bad_data`)

> **DỮ LIỆU THỬ** (khóa mang tiền tố `S3B-` chèn vào Oracle `OLIST`; toàn bộ bản xuất CSV đầu vào lỗi & bản đã sửa cho B1–B5 lưu tại `data/`), không phải dữ liệu thật.
> Chạy ngày 10–11/12/2026 trên pipeline thống nhất (Bronze + schema audit đa dòng/đa bảng, Silver WAP 3 pha + quarantine thẳng `main` + đọc tích lũy `_source_scn` + Auto-Replay `PENDING`, Gold WAP 3 pha, DAG `olist_recovery`). Bản chạy trên pipeline cũ (09/12/2026) lưu ở `archive_v3_2026-12-09/`.
>
> **Cấu trúc thư mục log (`logs/`):** mỗi nhánh `B1`–`B5` đều tách thành 2 thư mục con **`01_loi/`** (SQL chèn lỗi + run lỗi/cách ly + truy vấn Trino sau lỗi) và **`02_chay_sua_lai/`** (SQL sửa/xóa nguồn + run `olist_recovery` + run `daily` phục hồi + truy vấn Trino đối soát cuối):
> `B1_bronze_schema_error/`, `B2_quarantine_duoi_nguong/`, `B3_vuot_nguong_sua_update/`, `B4_vuot_nguong_sua_delete/`, `B5_auto_replay_dq_moi/`.

## 1. Kết quả tổng hợp (B1 + B2 + B3 + B4 + B5)

| Bước | Nhãn / DAG | Hoàn thành (VN) | Thời lượng | Trạng thái | Mục tiêu & kết quả kiểm chứng |
|---|---|---|---:|:--:|---|
| **B1.1** | `B1_20_daily_bronze_loi` (`olist_lakehouse_pipeline`) | 13:27:16 | 3m51s | **FAILED** *(đúng kỳ vọng)* | Chèn đơn `S3B-O1-ts1500` ngày năm `1500` → `bronze_ingest` fail `BRONZE_SCHEMA_ERROR`, ghi đủ dòng lỗi vào log; Silver/Gold không chạy |
| **B1.2** | `B1_30_recovery_diagnose` (`olist_recovery`) | 13:29:28 | 0m05s | **SUCCESS** | `diagnose` phát hiện batch `fd885b1c-...` lỗi schema → gợi ý `bronze_abandon_batch` |
| **B1.3** | `B1_40_recovery_bronze_abandon` (`olist_recovery`) | 13:31:09 | 1m24s | **SUCCESS** | Sau khi sửa ngày ở Oracle (`B1_35`), `bronze_abandon_batch` trả bảng ghi dở về `S0` và đánh dấu `ABANDONED` |
| **B1.4** | `B1_50_daily_sau_abandon` (`olist_lakehouse_pipeline`) | **13:50:47** | 19m19s | **SUCCESS** | Chạy `mode=daily` **không cần Full** → `S3B-O1-ts1500` & `S3B-K1-ok` lên đủ Bronze/Silver/Gold |
| **B2.1** | `B2_20_daily_duoi_nguong` (`olist_lakehouse_pipeline`) | **14:32:50** | 26m55s | **SUCCESS** | Chèn 10 dòng lỗi dưới ngưỡng trên 6 bảng → **10/10 dòng vào quarantine** (3 `PENDING` `ORPHAN_FK`, 7 `DEAD`), run vẫn **SUCCESS**, dòng sạch `S3B-O4-ok` lên Silver/Gold; Grafana đổi toàn khoảng `Running → Success` |
| **B2.2** | `B2_30_daily_sau_sua_gia_tri` (`olist_lakehouse_pipeline`) | **14:58:32** | 21m37s | **SUCCESS** | Sửa 3 dòng ở Oracle (`S3B-K2`, `S3B-O4` payment, `S3B-O2` order) → 3 dòng tự chuyển **`RESOLVED`** (`ae9c7715`), 3 dòng con `ORPHAN_FK` vẫn `PENDING` |
| **B2.3** | `B2_40_recovery_quarantine_reject` (`olist_recovery`) | **15:07:27** | 0m48s | **SUCCESS** | Chạy `action=quarantine_reject` cho `{"order_id":"S3B-O3-future"}` → chuyển **`REJECTED`**, ẩn khỏi panel "Run lỗi và dòng lỗi" |
| **B3.1** | `B3_20_daily_vuot_nguong` (`olist_lakehouse_pipeline`) | **15:24:45** | 14m33s | **FAILED** *(đúng kỳ vọng)* | Chạm 3 dòng con `S3B-O2` + chèn 1.500 đơn `S3B-T*` status `lost_in_space` → 8/8 `silver_write` xanh, `orders_silver_audit` fail **`SILVER_THRESHOLD`** (1.500 > 1.000), **7 bảng còn lại vẫn chạy hết audit**, `silver_audit_gate` chặn toàn bộ publish (`main` Silver/Gold nguyên vẹn); Grafana chuyển cả khoảng sang **đỏ `Failed`** + bắn cảnh báo Discord đủ `run_id` |
| **B3.2** | `B3_30_recovery_diagnose` (`olist_recovery`) | 15:27:48 | 0m05s | **SUCCESS** | `diagnose` phát hiện run Silver `21b7d636-...` lỗi trước publish → gợi ý `silver_abandon` |
| **B3.3** | `B3_40_recovery_silver_abandon` (`olist_recovery`) | 15:31:03 | 1m10s | **SUCCESS** | Sau khi sửa 1.500 đơn ở Oracle (`B3_35`), `silver_abandon` đánh dấu `abandon_dead=true` và mở chặn; thanh đỏ trên Grafana giữ nguyên độ dài gốc |
| **B3.4** | `B3_50_daily_sau_abandon` (`olist_lakehouse_pipeline`) | **15:58:09** | 25m29s | **SUCCESS** | Chạy `mode=daily` **không cần Full** → đọc tích lũy `_source_scn`: toàn bộ 1.500 đơn `S3B-T*` và 3 dòng con `ORPHAN_FK` của `S3B-O2` lên đủ Silver/Gold và tự chuyển **`RESOLVED`** (`0139af72`) |
| **B4.1** | `B4_20_daily_vuot_nguong_del` (`olist_lakehouse_pipeline`) | **22:05:04** | 10m41s | **FAILED** *(đúng kỳ vọng)* | Chèn 1.200 đơn `S3B-D00001..S3B-D01200` status `bad_to_delete` + 1 đơn sạch `S3B-D-ok-keep` → 8/8 `silver_write` xanh, `orders_silver_audit` fail **`SILVER_THRESHOLD`** (1.200 > 1.000), 7 bảng còn lại vẫn hoàn tất audit, `silver_audit_gate` chặn publish (`fba5cfc4`) |
| **B4.2** | `B4_40_recovery_silver_abandon` (`olist_recovery`) | **22:08:05** | 1m36s | **SUCCESS** | Xóa thẳng 1.200 đơn lỗi trên Oracle (`DELETE`, `B4_30`) rồi chạy `silver_abandon` → đánh dấu 1.200 dòng `DEAD` (`abandon_dead=true`) và mở chặn |
| **B4.3** | `B4_50_daily_sau_delete` (`olist_lakehouse_pipeline`) | **22:26:59** | 18m09s | **SUCCESS** | Kiểm chứng D6 + mục 3.3: Bronze bỏ qua đúng **`deleted_keys_ignored: orders=1200`** (không fail `DATA_QUALITY_FAILED`); Silver không tính lại 1.200 dòng `DEAD` (`new_rejected=0 <= 1000`); chỉ **1 đơn sạch `S3B-D-ok-keep`** lên Silver/Gold (`silver.orders(S3B-D)=1`, `gold.fct_orders(S3B-D)=1`, `bronze.orders(S3B-D)=1201`) |
| **B5.1** | `B5_20_daily_replay_seed` (`olist_lakehouse_pipeline`) | **23:42:32** (10/12) | 17m52s | **SUCCESS** | Chèn 2 đơn vi phạm 2 quy tắc DQ mới (`S3B-RPL-1` `delivered` thiếu ngày giao → `REQUIRED_NULL`, `S3B-RPL-2` ngày duyệt < ngày mua → `INVALID_DATE`, đều `DEAD`) + 2 dòng con `order_items` (`ORPHAN_FK`, `PENDING`, `retry_count=0`). Ngưỡng cách ly mới (`fact` sàn `100` / `2%`); `0` dòng lọt Silver/Gold; Gold chạy `warn_orders_payment_item_mismatch` (`WARN 13562`) không chặn |
| **B5.2** | `B5_40_daily_auto_replay` (`olist_lakehouse_pipeline`) | **08:36:34** (11/12) | 26m50s | **SUCCESS** | Chỉ sửa ngày giao cho `S3B-RPL-1` ở Oracle (**không chạm `order_items`**, giữ `S3B-RPL-2` lỗi): `S3B-RPL-1` (đơn cha) và `(S3B-RPL-1, 1)` (dòng con) **đều tự động Auto-Replay lên Silver & Gold và chuyển `RESOLVED`** (`1c6e1b4c`); `(S3B-RPL-2, 1)` ở lại `PENDING` với **`retry_count=1`**, giữ nguyên `first_failed_at`, bản `retry_count=0` cũ tự dọn gọn, `new_rejected_count=0` |

### 1.1 Đối soát số dòng khóa thử `S3B-*` qua các mốc (`40_check_trino.sql`)

| Tầng / Bảng | Sau B2.1 (`B2_25`) | Sau B2.2 sửa 3 dòng (`B2_35`) | Sau B3.1 vượt ngưỡng (`B3_25`) | Sau B3.4 phục hồi (`B3_60`) | Kết quả |
|---|---:|---:|---:|---:|:--:|
| `bronze.customers` | 3 | 3 | 3 | 3 | **PASS** |
| `silver.customers` / `gold.dim_customer` | 1 / 1 | 2 / 2 | 2 / 2 *(chặn publish)* | **2 / 2** | **PASS** |
| `silver.sellers` / `gold.dim_seller` | 0 / 0 | 0 / 0 | 0 / 0 | **0 / 0** *(S3B-S1 lỗi)* | **PASS** |
| `bronze.orders` | 4 | 4 | 1.504 | 1.504 | **PASS** |
| `silver.orders` / `gold.fct_orders` | 2 / 2 | 3 / 3 | 3 / 3 *(chặn publish)* | **1.503 / 1.503** *(trừ O3 REJECTED)* | **PASS** |
| `silver.order_items` | 1 | 1 | 1 | **2** *(+O2 chạm con)* | **PASS** |
| `silver.order_payments` / `gold.fct_order_payments` | 0 / 0 | 1 / 1 | 1 / 1 | **2 / 2** *(+O2 chạm con)* | **PASS** |
| `silver.order_reviews` | 0 | 0 | 0 | **1** *(+R2 chạm con)* | **PASS** |

### 1.2 Đối soát trạng thái cuối trong `iceberg.silver_quarantine.rejected_records` (`B3_60_trino_cuoi.log`)

| Nhóm dòng thử | Số dòng | Mã lỗi (`reason_code`) | Trạng thái cuối | `resolved_by_run` / `rejected_by` | Kết quả |
|---|---:|---|---|---|:--:|
| `customers` `S3B-K2-cityblank` | 1 | `REQUIRED_NULL` | **`RESOLVED`** | `ae9c7715` (B2.2) | **PASS** |
| `order_payments` `S3B-O4-ok` | 1 | `INVALID_PAYMENT_TYPE` | **`RESOLVED`** | `ae9c7715` (B2.2) | **PASS** |
| `orders` `S3B-O2-badstatus` | 1 | `INVALID_ORDER_STATUS` | **`RESOLVED`** | `ae9c7715` (B2.2) | **PASS** |
| `order_items` / `order_payments` / `order_reviews` của `S3B-O2` | 3 | `ORPHAN_FK` | **`RESOLVED`** | `0139af72` (B3.4) | **PASS** |
| `orders` `S3B-O3-future` | 1 | `INVALID_DATE` | **`REJECTED`** | `olist_recovery:manual__B2_40...` | **PASS** |
| `customers` `S3B-K3-stateS1`, `sellers` `S3B-S1-stateX9`, `order_reviews` `S3B-R4-future` | 3 | `INVALID_FORMAT` / `INVALID_DATE` | `DEAD` *(cố ý giữ làm dòng chưa sửa)* | — | **PASS** |
| 1.500 đơn `orders` `S3B-T00001..S3B-T01500` (B3) | 1.500 | `INVALID_ORDER_STATUS` | **`RESOLVED`** (`abandon_dead=true`) | `0139af72` (B3.4) | **PASS** |
| 1.200 đơn `orders` `S3B-D00001..S3B-D01200` (B4 — đã `DELETE` ở Oracle) | 1.200 | `INVALID_ORDER_STATUS` | **`DEAD`** (`abandon_dead=true`) | `fba5cfc4` / `6efca59e` (B4.3, `new_rejected=0`) | **PASS** |
| `orders` `S3B-RPL-1` (`delivered` thiếu ngày giao — B5) | 1 | `REQUIRED_NULL` (`order_delivered_customer_date_when_delivered`) | **`RESOLVED`** | `1c6e1b4c` (B5.2) | **PASS** |
| `order_items` `(S3B-RPL-1, 1)` (B5 — không chạm con, tự **Auto-Replay**) | 1 | `ORPHAN_FK` | **`RESOLVED`** | `1c6e1b4c` (B5.2, lên đủ Silver/Gold) | **PASS** |
| `orders` `S3B-RPL-2` (duyệt < mua — B5, cố ý chưa sửa) | 1 | `INVALID_DATE` (`order_timestamp_sequence`) | `DEAD` | — | **PASS** |
| `order_items` `(S3B-RPL-2, 1)` (B5 — cố ý chưa sửa cha) | 1 | `ORPHAN_FK` | `PENDING` (`retry_count=1`, `new_rejected=0`) | — | **PASS** |

### 1.3 Trích xuất dòng log kiểm chứng từng nhánh (`01_loi/` → `02_chay_sua_lai/`)

- **B1 — Lỗi định dạng ngày năm `1500` ở Bronze (`logs/B1_bronze_schema_error/`):**
  - `01_loi/B1_20_daily_bronze_loi/RUN.md`:
```text
{"event": "schema_error_row", "table": "orders", "record_pk": {"order_id": "S3B-O1-ts1500"}, "schema_errors": ["TIMESTAMP_OUT_OF_SCHEMA_RANGE:order_purchase_timestamp", "TIMESTAMP_OUT_OF_SCHEMA_RANGE:order_estimated_delivery_date"], "row": {"order_purchase_timestamp": "1500-01-10 00:00:00", ...}}
-> AirflowFailException: [ERROR_CODE=BRONZE_SCHEMA_ERROR] [CATEGORY=schema] Phát hiện 1 dòng lỗi schema/định dạng khi ingest bảng orders (đã ghi 1 dòng vào log).
```
  - `02_chay_sua_lai/B1_40_recovery_bronze_abandon/RUN.md` → `B1_50_daily_sau_abandon/RUN.md`:
```text
[bronze_abandon_batch] {"event": "batch_abandoned", "batch_id": "fd885b1c-eb5c-5cae-8775-e20abf62277f", "status": "ABANDONED", ...}
[B1_50/silver_commit]  Silver commit [OK] run_id=fbb421e7-5e69-5e01-9e1e-6295843c1941  | customers +1, orders +1 (S3B-K1-ok, S3B-O1-ts1500 lên đủ Silver/Gold)
```

- **B2 — 10 dòng lỗi dưới ngưỡng trên 6 bảng + sửa 3 dòng + reject 1 dòng (`logs/B2_quarantine_duoi_nguong/`):**
  - `01_loi/B2_25_trino_sau_b2.log`:
```text
c429f25b | customers      | {"customer_id":"S3B-K2-cityblank"}                     | REQUIRED_NULL        | customer_city             | DEAD
c429f25b | orders         | {"order_id":"S3B-O2-badstatus"}                        | INVALID_ORDER_STATUS | order_status              | DEAD
c429f25b | order_items    | {"order_id":"S3B-O2-badstatus","order_item_id":1}      | ORPHAN_FK            | order_id->orders.order_id | PENDING
c429f25b | orders         | {"order_id":"S3B-O3-future"}                           | INVALID_DATE         | order_purchase_timestamp  | DEAD
(10 rows quarantined — run B2_20 vẫn SUCCESS; dòng sạch S3B-O4-ok lên Silver/Gold)
```
  - `02_chay_sua_lai/B2_30_daily_sau_sua_gia_tri/RUN.md` & `B2_40_recovery_quarantine_reject/RUN.md`:
```text
[B2_30/silver_commit]     Silver commit [OK] run_id=ae9c7715-...  (3 dòng đã sửa tự chuyển RESOLVED trong rejected_records)
[B2_40/quarantine_reject] Đã đánh REJECTED 1 dòng quarantine của run c429f25b-122a-5fdd-9481-06cee4871427: orders=1
```

- **B3 — 1.500 đơn vượt ngưỡng → sửa bằng `UPDATE` → `silver_abandon` → `daily` không Full (`logs/B3_vuot_nguong_sua_update/`):**
  - `01_loi/B3_20_daily_vuot_nguong/RUN.md`:
```text
[orders_silver_audit] 2 of 2 FAIL 1 assert_silver_quarantine_contract [FAIL 1 in 5.68s]
[orders_silver_audit] AUDIT_FAILURE {"contract": "assert_silver_quarantine_contract", "checks": [["orders_conservation_or_threshold", 1]]}
[orders_silver_audit] -> AirflowFailException: [ERROR_CODE=SILVER_THRESHOLD] ... (7 bảng còn lại chạy đủ audit; silver_audit_gate chặn publish)
```
  - `02_chay_sua_lai/B3_50_daily_sau_abandon/RUN.md` & `B3_60_trino_cuoi.log`:
```text
[B3_50/silver_commit] Silver commit [OK] run_id=0139af72-... | orders +1.500, order_items +1, order_payments +1, order_reviews +1 (cách ly=0)
[B3_60/trino]         21b7d636 | B3_S3B-T | orders | INVALID_ORDER_STATUS | RESOLVED | abandon_dead=true | n=1500
```

- **B4 — 1.200 đơn vượt ngưỡng + 1 đơn sạch → sửa bằng `DELETE` ở Oracle → D6 (`logs/B4_vuot_nguong_sua_delete/`):**
  - `01_loi/B4_20_daily_vuot_nguong_del/RUN.md`: `orders_silver_audit` fail `SILVER_THRESHOLD` (`1.200 > 1.000`, `fba5cfc4`), `silver_audit_gate` chặn publish.
  - `02_chay_sua_lai/B4_50_daily_sau_delete/RUN.md` & `B4_60_trino_cuoi.log`:
```text
[bronze_ingest]       table_checked table=orders source_count=0 captured_count=0 upsert_count=None deleted_keys_ignored=1200
[orders_silver_audit] Audit silver orders [OK]: đầu vào=1201, chấp nhận=1, cách ly=1200 (mới=0), ngưỡng dừng=1000, số dòng ứng viên=309781
[silver_commit]       orders Trước=309.780 Sau=309.781 Chênh lệch=+1 (chỉ S3B-D-ok-keep lên Silver/Gold; 1.200 dòng xóa giữ DEAD)
```

- **B5 — 2 quy tắc DQ mới + Auto-Replay `PENDING` `ORPHAN_FK` (`logs/B5_auto_replay_dq_moi/`):**
  - `01_loi/B5_25_trino_after_seed.log`:
```text
1_quarantine_b5 | orders      | {"order_id":"S3B-RPL-1"}                   | REQUIRED_NULL | order_delivered_customer_date_when_delivered | DEAD    | retry_count=0
1_quarantine_b5 | orders      | {"order_id":"S3B-RPL-2"}                   | INVALID_DATE  | order_timestamp_sequence                     | DEAD    | retry_count=0
1_quarantine_b5 | order_items | {"order_id":"S3B-RPL-1","order_item_id":1} | ORPHAN_FK     | order_id->orders.order_id                    | PENDING | retry_count=0
1_quarantine_b5 | order_items | {"order_id":"S3B-RPL-2","order_item_id":1} | ORPHAN_FK     | order_id->orders.order_id                    | PENDING | retry_count=0
(3_silver_rows: 0 rows | 4_gold_rows: 0 rows)
```
  - `02_chay_sua_lai/B5_40_daily_auto_replay/RUN.md` & `B5_50_trino_after_replay.log` *(chỉ UPDATE đơn cha `S3B-RPL-1`, KHÔNG chạm `order_items`)*:
```text
[order_items_silver_audit] Audit silver order_items [OK]: đầu vào=2, chấp nhận=1, cách ly=1 (mới=0), ngưỡng dừng=100, số dòng ứng viên=406540
[gold_facts_audit]         55 of 55 WARN 13562 warn_orders_payment_item_mismatch [WARN 13562 in 1.89s]
[silver_commit]            orders +1 (309.781 -> 309.782), order_items +1 (406.539 -> 406.540)
[gold_commit]              fct_orders +1, fct_order_items +1, mart_customer_value +1
[B5_50/trino]              1_quarantine_b5 | order_items | {"order_id":"S3B-RPL-1","order_item_id":1} | RESOLVED | retry_count=0
[B5_50/trino]              1_quarantine_b5 | order_items | {"order_id":"S3B-RPL-2","order_item_id":1} | PENDING  | retry_count=1
[B5_50/trino]              3_silver_rows: orders + order_items (S3B-RPL-1) | 4_gold_rows: fct_orders + fct_order_items (S3B-RPL-1)
```

## 2. Cách chạy lại

```bash
# B1 — Lỗi schema Bronze (ngày năm 1500) -> bronze_abandon_batch -> daily
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/10_bronze_bad_timestamp.sql tests/scenario/bad_data/logs/B1_bronze_schema_error/01_loi/B1_10_oracle_chen_ngay_1500.log
python tests/scenario/af.py trigger tests/scenario/bad_data B1_bronze_schema_error/01_loi/B1_20_daily_bronze_loi olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/11_bronze_fix_timestamp.sql tests/scenario/bad_data/logs/B1_bronze_schema_error/02_chay_sua_lai/B1_35_oracle_sua_ngay.log
python tests/scenario/af.py trigger tests/scenario/bad_data B1_bronze_schema_error/02_chay_sua_lai/B1_40_recovery_bronze_abandon olist_recovery '{"action":"bronze_abandon_batch","target_id":"<uuid>","confirm_writer_stopped":true,"reason":"..."}'
python tests/scenario/af.py trigger tests/scenario/bad_data B1_bronze_schema_error/02_chay_sua_lai/B1_50_daily_sau_abandon olist_lakehouse_pipeline '{"mode":"daily"}'

# B2 — 10 dòng lỗi dưới ngưỡng -> quarantine -> sửa nguồn -> quarantine_reject
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/20_silver_bad_rows.sql tests/scenario/bad_data/logs/B2_quarantine_duoi_nguong/01_loi/B2_10_oracle_chen_10_dong_loi.log
python tests/scenario/af.py trigger tests/scenario/bad_data B2_quarantine_duoi_nguong/01_loi/B2_20_daily_duoi_nguong olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/21_silver_fix_values.sql tests/scenario/bad_data/logs/B2_quarantine_duoi_nguong/02_chay_sua_lai/B2_28_oracle_sua_gia_tri.log
python tests/scenario/af.py trigger tests/scenario/bad_data B2_quarantine_duoi_nguong/02_chay_sua_lai/B2_30_daily_sau_sua_gia_tri olist_lakehouse_pipeline '{"mode":"daily"}'
python tests/scenario/af.py trigger tests/scenario/bad_data B2_quarantine_duoi_nguong/02_chay_sua_lai/B2_40_recovery_quarantine_reject olist_recovery '{"action":"quarantine_reject","target_id":"<uuid>","table_names":["orders"],"record_pks":["{\"order_id\":\"S3B-O3-future\"}"],"reason_code":"INVALID_DATE","reason":"..."}'

# B3 — Chạm con ORPHAN_FK + 1.500 đơn vượt ngưỡng -> silver_abandon -> daily không cần Full
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/22_silver_touch_children.sql tests/scenario/bad_data/logs/B2_quarantine_duoi_nguong/02_chay_sua_lai/B2_45_oracle_cham_con.log
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/30_silver_over_threshold.sql tests/scenario/bad_data/logs/B3_vuot_nguong_sua_update/01_loi/B3_10_oracle_chen_1500_vuot_nguong.log
python tests/scenario/af.py trigger tests/scenario/bad_data B3_vuot_nguong_sua_update/01_loi/B3_20_daily_vuot_nguong olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/31_silver_fix_threshold.sql tests/scenario/bad_data/logs/B3_vuot_nguong_sua_update/02_chay_sua_lai/B3_35_oracle_sua_1500_don.log
python tests/scenario/af.py trigger tests/scenario/bad_data B3_vuot_nguong_sua_update/02_chay_sua_lai/B3_40_recovery_silver_abandon olist_recovery '{"action":"silver_abandon","target_id":"<uuid>","confirm_writer_stopped":true,"reason":"..."}'
python tests/scenario/af.py trigger tests/scenario/bad_data B3_vuot_nguong_sua_update/02_chay_sua_lai/B3_50_daily_sau_abandon olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/bad_data/sql/40_check_trino.sql tests/scenario/bad_data/logs/B3_vuot_nguong_sua_update/02_chay_sua_lai/B3_60_trino_cuoi.log

# B4 — 1.200 đơn vượt ngưỡng + 1 đơn sạch -> DELETE ở Oracle -> silver_abandon -> daily (D6 deleted_keys_ignored=1200)
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/35_b4_insert_over_threshold.sql tests/scenario/bad_data/logs/B4_vuot_nguong_sua_delete/01_loi/B4_10_oracle_chen_1200_de_xoa.log
python tests/scenario/af.py trigger tests/scenario/bad_data B4_vuot_nguong_sua_delete/01_loi/B4_20_daily_vuot_nguong_del olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/36_b4_delete_oracle.sql tests/scenario/bad_data/logs/B4_vuot_nguong_sua_delete/02_chay_sua_lai/B4_30_oracle_xoa_1200_don.log
python tests/scenario/af.py trigger tests/scenario/bad_data B4_vuot_nguong_sua_delete/02_chay_sua_lai/B4_40_recovery_silver_abandon olist_recovery '{"action":"silver_abandon","target_id":"<uuid>","confirm_writer_stopped":true,"reason":"..."}'
python tests/scenario/af.py trigger tests/scenario/bad_data B4_vuot_nguong_sua_delete/02_chay_sua_lai/B4_50_daily_sau_delete olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/bad_data/sql/40_check_trino.sql tests/scenario/bad_data/logs/B4_vuot_nguong_sua_delete/02_chay_sua_lai/B4_60_trino_cuoi.log

# B5 — 2 quy tắc DQ mới (delivered thiếu ngày giao, đảo thứ tự thời gian) + Auto-Replay PENDING ORPHAN_FK
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/37_b5_insert_replay_test.sql tests/scenario/bad_data/logs/B5_auto_replay_dq_moi/01_loi/B5_10_insert_replay_test.log
python tests/scenario/af.py trigger tests/scenario/bad_data B5_auto_replay_dq_moi/01_loi/B5_20_daily_replay_seed olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/bad_data/sql/39_b5_check_trino.sql tests/scenario/bad_data/logs/B5_auto_replay_dq_moi/01_loi/B5_25_trino_after_seed.log
bash tests/scenario/sql.sh ora tests/scenario/bad_data/sql/38_b5_fix_one_parent.sql tests/scenario/bad_data/logs/B5_auto_replay_dq_moi/02_chay_sua_lai/B5_30_fix_one_parent.log
python tests/scenario/af.py trigger tests/scenario/bad_data B5_auto_replay_dq_moi/02_chay_sua_lai/B5_40_daily_auto_replay olist_lakehouse_pipeline '{"mode":"daily"}'
bash tests/scenario/sql.sh trino tests/scenario/bad_data/sql/39_b5_check_trino.sql tests/scenario/bad_data/logs/B5_auto_replay_dq_moi/02_chay_sua_lai/B5_50_trino_after_replay.log
```

## 3. Sự cố & cải tiến phát hiện trong lúc chạy

| # | Hiện tượng | Nguyên nhân gốc | Khắc phục | Trạng thái |
|---|---|---|---|:-:|
| 1 | Panel `Full Pipeline Run History` & 3 panel theo tầng trên Grafana tách riêng khoảng `Running` và `Success` (hoặc tô khối 1 giờ cố định) | Đọc Prometheus theo mốc scrape thay vì khoảng chạy thật `[started_at, finished_at]` | Chuyển cả 4 panel Run History sang `state-timeline` đọc `iceberg.ops.pipeline_runs` / `iceberg.ops.run_status` (bổ sung cột `started_at`/`finished_at`); vá lỗi `bronze.on_failure` chưa chốt `pipeline_runs`, giữ nguyên `finished_at` khi `ABANDONED` | **Đã fix** |
| 2 | Run `FAILED` trong bảng `Lịch sử run` bị mất `Mã lỗi` (`-`) | `on_dag_failure` chạy sau callback task với `exception=None` ghi đè `error_code=''` | Sửa `upsert_pipeline_run_statement` giữ nguyên `t.error_code` khi `s.status='FAILED' AND s.error_code=''` + backfill từ `iceberg.ops.run_failures`; đã xác nhận `B3_20` giữ chuẩn `SILVER_THRESHOLD` | **Đã fix** |
| 3 | Cảnh báo Discord thiếu `run_id`, `airflow_run_id` và giờ đầy đủ ở bản `RESOLVED` | Metric `lakehouse_job_last_error_info` / `lakehouse_silver_*` chưa gắn nhãn `run_id` và template `lakehouse.resolved` chỉ in 1 dòng | Gắn nhãn `run_id`/`airflow_run_id`, làm giàu template `FIRING` & `RESOLVED` (đầy đủ `YYYY-MM-DD HH:MM:SS GMT+7`, `run_id`, `task_id`, `table`, hướng dẫn) trong `contact-points.yml` & `lakehouse-rules.yml` | **Đã fix** |
| 4 | Log task `silver write` trên Airflow quá ngắn (chỉ hiện `Completed successfully`), chưa thấy model dbt nào chạy và số dòng sạch vs quarantine | `de_worker.py` lọc bỏ dòng tiến độ dbt và chưa trả `write_stats` | Mở log tiến độ dbt (`START/OK/PASS/FAIL`) + thêm `[STEP]` + đếm `before/after/net`, `quarantine_rows`, `quarantine_by_reason` + 10 dòng mẫu và đường dẫn file log/state (đã kiểm chứng trên `B2_30` & `B3_50`) | **Đã fix** |
| 5 | Bronze gặp `BRONZE_SCHEMA_ERROR` dừng ngay ở bảng lỗi đầu tiên, chưa quét nốt các bảng còn lại | Vòng lặp 8 bảng trong `incremental.py` và `ingest_olist.py` ném lỗi ngay khi 1 bảng lỗi schema | Chuyển sang chế độ quét nốt schema cả 8 bảng (không ghi thêm) và gom toàn bộ dòng lỗi vào 1 `BronzeSchemaError` chung (`schema_errors_batch_summary`) | **Đã fix** |
| 6 | Bảng `Lịch sử run` trên Grafana chưa hiện lượt chạy `olist_recovery` & `olist_cleanup`, còn dư bảng `Failure History` trùng lặp | `pipeline_runs` chỉ ghi `olist_lakehouse_pipeline` và còn panel Prometheus cũ (id 8) | Xóa panel `Failure History`, thêm cột `DAG` + ghi `pipeline_runs` cho cả `olist_recovery` và `olist_cleanup` | **Đã fix** |
| 7 | Một container chạm cảnh báo `Container OOM kill` / `Container near memory limit` lúc chạy cao tải (14:11 / 15:25) | `mem_limit` trong lab thấp khi chạy đồng thời Spark + Trino + Airflow | Pipeline vẫn hoàn tất bình thường; đề xuất Platform rà lại `mem_limit` trong `docker-compose.yml` | **Chưa fix** *(đề xuất Platform)* |
