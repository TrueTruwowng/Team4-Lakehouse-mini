# Kịch bản 1 — Chạy hằng ngày với 200.000 dòng order (`dailyrun`)

> **DỮ LIỆU THỬ**, không phải dữ liệu thật và không phải dataset cuối của đề.
> Mục tiêu: kiểm chứng pipeline Bronze → Silver → Gold ở quy mô lớn, **chạy lại không nhân đôi (idempotent)** và
> **KPI thực tế (đọc từ Gold) = KPI dự kiến (tính từ Oracle nguồn)**.

## 1. Trạng thái hiện tại

| Hạng mục | Trạng thái |
|---|---|
| Dựng dữ liệu thử trong schema `OLIST_TEST` (không động vào `OLIST`) | ✅ đã làm |
| Kiểm tra dữ liệu thử không có dòng lỗi (`20_validate.sql`, 30 quy tắc) | ✅ 0 vi phạm |
| Tính KPI **trước** và KPI **dự kiến** từ Oracle (`out/oracle_*.csv`) | ✅ đã làm |
| Nạp giai đoạn 0 vào `OLIST` (`load-seed`) | ✅ đã nạp 14:57 (giờ VN, 09/12/2026); Oracle = số dự kiến P0 |
| Nạp giai đoạn chính (`load-main`) | ✅ đã nạp 15:00–15:08 (giờ VN, 09/12/2026); Oracle = số dự kiến P1 (orders 308.277) |
| Chạy pipeline **một lần** và so sánh thực tế với dự kiến | ✅ `success` (15:15–15:48 giờ VN); Bronze = Silver = Gold = Oracle, KPI 423/423 khớp (mục 1a) |
| Bằng chứng (ảnh chụp, bảng đếm dòng) | 🟡 Đã có 4 ảnh trong `proof/` (trước khi nạp, pipeline chạy, sau pipeline) và bảng đếm dòng trong `out/`; còn thiếu ảnh sau khi nạp và ảnh chạy lại idempotent (mục 6) |

## 1a. Kết quả chạy thật (09/12/2026)

DAG `olist_lakehouse_pipeline`, run `manual__2026-12-09T08:15:18+00:00`, trigger 15:15:14 giờ VN, kết thúc `success` 15:48 (≈ 33 phút: 08:15:20 → 08:48:18 UTC). Số liệu lấy từ Airflow (`out/pipeline_run_tasks.txt`, `out/pipeline_run_progress.txt`).

| Tầng / task | Bắt đầu → kết thúc (UTC) | Thời lượng |
|---|---|---:|
| `bronze.ingest_incremental_bronze` | 08:15:21 → 08:22:07 | 6 phút 46 giây |
| `bronze.reconcile_bronze_vs_source` | 08:22:08 → 08:23:10 | 1 phút 02 giây |
| `silver.run_incremental` (dbt run + test) | 08:23:14 → 08:37:55 | 14 phút 41 giây |
| `gold.build_gold` | 08:38:05 → 08:48:12 | 10 phút 08 giây |

Mọi task `success`; `rollback_if_failed` và `mark_run_failed` đều `skipped` (không có lỗi). Không phải nâng timeout (Bronze 6 phút 46 giây so với giới hạn 30 phút).

**Số dòng sau pipeline** (`out/counts_sau-pipeline.md`): Oracle = Bronze (NOT is_deleted) = Silver = Gold ở cả 7 bảng.

| Bảng | Trước | Sau | Oracle = Bronze = Silver = Gold |
|---|---:|---:|:--:|
| orders | 108.277 | 308.277 | PASS |
| customers | 108.277 | 308.277 | PASS |
| order_items | 126.391 | 406.537 | PASS |
| order_payments | 113.346 | 329.361 | PASS |
| order_reviews | 103.273 | 213.452 | PASS |
| products | 32.959 | 33.259 | PASS |
| sellers | 3.101 | 3.151 | PASS |

**KPI**: 423/423 chỉ số (mọi chiều: tháng, trạng thái, danh mục, nhóm trễ) thực tế từ Gold = dự kiến từ Oracle (`out/STATS.md`). Ví dụ M01 tháng 12/2026: 661 → **15.610** (dự kiến 15.610); M02 tổng doanh thu: 14.371.110,52 → 42.807.402,80 (khớp).
Ghi chú so sánh: Gold lưu tỷ lệ (M22, M27, M33) làm tròn 5 chữ số thập phân nên so với dung sai 1e-5; nhãn danh mục `NA` ở Oracle là `Chưa xác định` ở Gold.

## 1d. Chạy lại không nhân đôi (idempotent)

Lịch 15:40 giờ VN của `olist_lakehouse_pipeline` tự chạy ngay sau lần chạy ở mục 1a (run `scheduled__2026-12-09T08:40:00+00:00`, 08:48:20 → 09:25:31 UTC, ≈ 37 phút), khi không có dữ liệu mới ở Oracle. Mọi task `success` (`out/rerun_tasks.txt`).

| Kiểm tra | Kết quả |
|---|---|
| Số dòng Oracle = Bronze = Silver = Gold (`out/counts_sau-chay-lai.md`) | 7/7 bảng PASS, đúng bằng số sau lần chạy đầu (orders 308.277, order_items 406.537, …) |
| KPI Gold sau lần chạy lại (`out/gold_after2.csv`) so với dự kiến | 423/423 khớp, 0 lệch |
| KPI Gold lần 2 so với lần 1 | 0 lệch (chênh duy nhất là nhiễu số thực 1e-10 ở `M02_month 2017-11`: 996968.6900000117 so với …118) |

Kết luận: chạy lại không làm tăng số dòng và không đổi KPI.

## 1b. Kiểm soát chất lượng dữ liệu (Data Quality) — số đo thật sau pipeline

Truy vấn: [`sql/50_dq_trino.sql`](sql/50_dq_trino.sql) (Trino), kết quả thô: [`out/dq_report.txt`](out/dq_report.txt), đối chiếu nguồn: [`out/dq_oracle_nguon.txt`](out/dq_oracle_nguon.txt). Đo lúc 16:04 giờ VN 09/12/2026 trên 308.277 đơn.
Ngưỡng dùng là **0 vi phạm** (cùng quy ước của `sql/20_validate.sql` và dbt test của repo); ngưỡng chính thức chưa được mentor xác nhận.

| Tiêu chí | Phương pháp / câu lệnh kiểm tra | Ngưỡng kỳ vọng | Kết quả đo được | Trạng thái |
|---|---|---|---|---|
| **Completeness** (đầy đủ) | Đếm NULL ở cột khóa / bắt buộc của `silver.orders`, `order_items`, `order_payments`, `customers`, `gold.fact_orders`; đếm dòng Oracle so với Bronze/Silver/Gold (`run.sh counts`) | 0 NULL ở cột khóa; số dòng Oracle = Bronze = Silver = Gold | **0 NULL** ở cả 5 bảng (308.277 / 406.537 / 329.361 / 308.277 / 308.277 dòng); số dòng khớp 100% ở 7/7 bảng | **PASS** |
| Completeness (ngoại lệ nghiệp vụ) | `silver.orders`: đơn `delivered` nhưng chưa có `order_delivered_customer_date` | Không tính là lỗi (xem ghi chú) | **8 / 239.085** đơn (0,003%), đều thuộc dữ liệu nguồn gốc, 0 ở 200.000 dòng dữ liệu thử | **Ngoại lệ đã biết** |
| **Uniqueness** (duy nhất) | `count(*) - count(DISTINCT khóa)` trên `orders.order_id`, `fact_orders.order_id`, `(order_id, order_item_id)`, `(order_id, payment_sequential)`, `customers.customer_id`, khóa `dim_products`/`dim_sellers` | 0 trùng | **0 trùng** ở 6/6 kiểm tra | **PASS** |
| **Validity** (hợp lệ) | `order_status` thuộc 8 giá trị; `price`, `freight_value`, `payment_value` ≥ 0; `review_score` 1–5; khóa ngoại `fact_order_items`→`fact_orders`/`dim_products`/`dim_sellers`, `fact_order_payments`→`fact_orders`, `fact_orders`→`dim_customers` | 100% hợp lệ | **0 vi phạm** ở 11/11 kiểm tra | **PASS** |
| Validity (ngoại lệ nghiệp vụ: thứ tự mốc) | `silver.orders`: mua ≤ duyệt ≤ bàn giao ≤ giao khách | Duyệt/giao khách không trước ngày mua (lỗi cứng, dbt test có); hai cặp còn lại là ngoại lệ | Duyệt trước mua: **0**; giao khách trước mua: **0**. Ngoại lệ: bàn giao trước duyệt **1.359**, giao khách trước bàn giao **22** (tổng 1.381 / 308.277, đều thuộc dữ liệu nguồn gốc, 0 ở dữ liệu thử) | **PASS** phần lỗi cứng; 1.381 là **ngoại lệ đã biết** |
| **Consistency** (nhất quán) | Đối soát Silver với Gold: `SUM(price)`, `SUM(freight_value)`, `SUM(payment_value)`, số đơn theo từng trạng thái; Oracle với Gold: số dòng, tổng tiền, 423 chỉ số KPI | Khớp 100% | Tổng tiền Silver = Gold (price 56.887.204,70; freight 8.511.186,09; payment 65.495.512,20, đúng bằng Oracle); 8/8 trạng thái khớp; **KPI 423/423 khớp** | **PASS** |
| **Timeliness** (kịp thời) | Đo thời gian từ lúc Oracle commit xong (15:08:41) đến khi Gold publish (`gold.verify_published` xong 15:48:17); thời lượng DAG | Chưa có SLA được chốt | 39 phút 37 giây từ lúc commit đến Gold sẵn sàng; DAG chạy 32 phút 58 giây (Bronze 6'46", Silver 14'41", Gold 10'08") cho ~980.000 dòng delta | **Chưa đánh giá** (chưa có SLA) |

**Về hai ngoại lệ nghiệp vụ** (quyết định của nhóm trưởng, 09/12/2026): không coi là lỗi dữ liệu. Lý do: hệ thống ghi nhận sự kiện lệch pha — đơn vị vận chuyển báo đã giao nhưng người nhận chưa xác nhận nên ngày giao khách chưa xuất hiện; tương tự, các mốc bàn giao/duyệt/giao có thể được ghi nhận không đúng thứ tự thời gian thực. Cả 1.381 + 8 đơn đều thuộc dữ liệu nguồn gốc (2016–2018), 200.000 dòng dữ liệu thử có 0. Pipeline chuyển nguyên sang Silver/Gold, không tạo thêm và không loại bỏ.
Cách Gold đang xử lý: đơn `delivered` thiếu ngày giao có cờ `has_missing_delivery_dates` (8) và bị loại khỏi chỉ số giao hàng; `handoff_hours`/`transit_days` để NULL thay vì ra số âm. dbt hiện chỉ test cứng hai cặp mốc "duyệt ≥ mua" và "giao khách ≥ mua"; hai cặp còn lại không có test, đúng với việc coi chúng là ngoại lệ. Mentor chưa xác nhận cách phân loại này.
**Về Timeliness:** quy tắc cảnh báo `Batch overdue` hiện có chỉ báo khi lần thành công gần nhất cũ hơn chu kỳ lịch + 30 phút. Với lịch hằng ngày, 39 phút thỏa quy tắc đó, nhưng đây không phải SLA độ tươi dữ liệu chính thức.

## 1c. Đo thử các quy tắc DQ đề xuất (chưa có trong dbt)

Truy vấn chỉ đọc: [`sql/51_dq_candidate_rules.sql`](sql/51_dq_candidate_rules.sql); kết quả: [`out/dq_candidate_rules.txt`](out/dq_candidate_rules.txt), đối chiếu Oracle: [`out/dq_candidate_oracle_check.txt`](out/dq_candidate_oracle_check.txt). Đo 16:26 giờ VN 09/12/2026. "Gốc" = đơn Olist 2016–2018; "2026" = đơn năm 2026.
Số trong cột "Dữ liệu 200.000 dòng của kịch bản" lấy từ Oracle: **0 vi phạm ở mọi quy tắc đo được**.

| # | Quy tắc | Mẫu số | Vi phạm (gốc) | Vi phạm (2026) | Nhận định |
|---|---|---:|---:|---:|---|
| 05 | Customer đủ zip, city, state | 308.277 | 0 | 0 | Sạch, có thể thành test cứng |
| 09 | Ngày mua không ở tương lai, không trước 2016 | 308.277 | 0 | 0 | Sạch |
| 12 | `order_id`/`customer_id` đúng 32 ký tự hex | 308.277 | 0 | 0 | Sạch |
| 13 | Zip 5 chữ số, state 2 ký tự | 308.277 | 0 | 0 | Sạch |
| 15 | Đơn `created` không có mốc duyệt/bàn giao/giao | 4.336 | 0 | 0 | Sạch |
| 01 | Đơn không hủy/unavailable có ≥ 1 item | 292.096 | 8 | 0 | Ngoại lệ nhỏ ở dữ liệu gốc |
| 02 | Mỗi đơn có ≥ 1 payment | 308.277 | 1 | 0 | Ngoại lệ nhỏ |
| 03 | Đơn shipped/delivered có mốc bàn giao | 258.714 | 2 | 0 | Ngoại lệ nhỏ |
| 04 | Đơn delivered có mốc duyệt | 239.085 | 14 | 0 | Ngoại lệ nhỏ |
| 06 | Product có danh mục | 33.259 | 610 | 0 | Ngoại lệ (Gold đã gắn nhãn `Chưa xác định`) |
| 07 | Danh mục có trong bảng dịch | 32.649 | 13 | 0 | Ngoại lệ nhỏ |
| 10 | `payment_installments` ≥ 1 | 329.361 | 2 | 0 | Ngoại lệ nhỏ |
| 11 | `payment_value` > 0 | 329.361 | 9 | 0 | Ngoại lệ nhỏ |
| 08 | Ngày không có đơn trong từng giai đoạn liên tục | — | 140 ngày (04/09/2016–17/10/2018) | 0 ngày (01/11–08/12/2026) | Khoảng trống của dataset gốc |
| 14 | Tổng payment ≈ tổng (price + freight) của đơn | 307.501 | 12.147 | **1.415** | Lệch phổ biến (voucher, trả góp); xem ghi chú |

**Ghi chú:**
- **Quy tắc 14 ở nhóm "2026" (1.415 đơn, 16%)** không thuộc kịch bản này: Oracle cho thấy 200.000 dòng của kịch bản có 0 lệch, còn 1.415 đơn nằm trong 8.836 đơn do bộ sinh dữ liệu hằng ngày (`olist_synthetic_daily_source`) tạo ở các ngày trước. Cần báo owner bộ sinh nếu muốn dữ liệu thử nhất quán, hoặc coi là giống đặc điểm dữ liệu gốc (12,3% lệch).
- **Quy tắc 08** trong lần đo đầu cho 580 và 2.496 ngày vì tính cả khoảng trống 2018–2026 giữa hai giai đoạn dữ liệu; đã đo lại riêng từng giai đoạn trong Oracle.
- Mọi vi phạm ở nhóm "gốc" là đặc điểm có sẵn của dữ liệu nguồn (xem mục 1b); chưa quyết định test nào là `error` hay `warn`.

## 2. Dữ liệu thử gồm những gì

> **Quyết định 09/12/2026:** hai lần nạp (giai đoạn 0 và chính) vào Oracle liền nhau, rồi chạy pipeline **một lần** (một trạng thái). Bronze chỉ thấy trạng thái cuối của 10.000 đơn cập nhật (các đơn này chưa từng vào Bronze ở dạng ban đầu); lịch sử thay đổi vẫn nằm trong Oracle. Các mục "pipeline #1 / giai đoạn 0" bên dưới là thiết kế ban đầu.

**"Dòng đổi" nghĩa là cập nhật trạng thái** (ví dụ `shipped → delivered`, kèm các mốc thời gian đi theo), **không** phải đổi giá hay giá trị khác.
Tổng cộng **200.000 dòng `orders`** = **190.000 đơn mới** + **10.000 đơn cập nhật trạng thái**.

Oracle hiện chỉ có 3.980 đơn đang xử lý (đa số đơn cũ 2016–2018), không đủ để có 10.000 dòng cập nhật trong một lần nạp. Vì vậy chia **hai giai đoạn**:

| Giai đoạn | Nạp vào `OLIST` | Chạy pipeline | Mục đích |
|---|---|---|---|
| **0 — dựng sẵn** | 10.000 đơn **đang xử lý** (created 957, approved 1.520, invoiced 1.971, processing 2.045, shipped 3.507) + 10.000 khách + 13.960 item + 10.819 payment + **50 seller + 300 product mới**; mua từ 01–08/12/2026 | 1 lần (pipeline #1) | Có sẵn 10.000 đơn để cập nhật ở giai đoạn sau |
| **chính** | **190.000 đơn mới** + **10.000 cập nhật trạng thái** của đúng các đơn ở giai đoạn 0 | 1 lần (pipeline #2) | Thử nạp lớn + cập nhật cùng lúc |

Các bảng liên quan ở giai đoạn chính: 190.000 customers (mỗi đơn một `customer_id` như mô hình Olist; 41.676 khách dùng lại `customer_unique_id` có sẵn, 170.686 unique id khác nhau),
266.186 items, 205.196 payments, 110.179 reviews.
50 seller và 300 product mới được nạp ở **giai đoạn 0** (không phải giai đoạn chính) vì item của đơn giai đoạn 0 có thể trỏ tới chúng; nạp muộn sẽ vi phạm khóa ngoại (lần nạp đầu đã lỗi `ORA-02291` vì lý do này, log: `out/load_seed_lan1_loi_FK.txt`, đã rollback, không có dữ liệu nào vào Oracle).
**Không** tạo mới danh mục (`product_category_name_translation`) và địa lý: zip/city/state, danh mục chép từ bộ có sẵn.

Cập nhật trạng thái (10.000 đơn): delivered 4.315, shipped 2.502, processing 1.318, invoiced 709, canceled 603, approved 553.
Chỉ đổi trạng thái và các mốc duyệt/bàn giao/giao; không đổi giá, khách hay mặt hàng.

**Quy tắc sinh** (xác định bằng MD5/`ORA_HASH`, chạy lại ra đúng kết quả cũ):
- Đơn mới mua từ 01/11 đến 08/12/2026; mọi mốc thời gian ≤ **2026-12-09 06:00** (mốc cắt).
- Trạng thái đơn mới: delivered 70%, shipped 8%, invoiced 5%, processing 4%, approved 4%, created 2%, canceled 5%, unavailable 2%.
- 85% đơn giao trong 1–9 ngày, 15% giao trễ (8–16 ngày). 1–3 item/đơn (70/20/10%).
- Payment bằng tổng (price + freight); 8% đơn trả 2 lần (voucher + thẻ). Review ≈ 80% đơn đã giao, ≈ 30% đơn hủy/unavailable.

**Không có dòng lỗi:** `sql/20_validate.sql` kiểm 30 quy tắc (trạng thái hợp lệ, thứ tự mốc thời gian, khóa ngoại, khóa trùng, tổng payment = tổng item…) — hiện **0 vi phạm**.

## 3. Thống kê KPI: trước | dự kiến | thực tế

Bảng đầy đủ nằm ở [`out/STATS.md`](out/STATS.md) (sinh bằng `run.sh report`). Ba cột chính:
- **Trước**: KPI hiện tại (Oracle và Gold).
- **Dự kiến**: tính từ bảng **nguồn Oracle** sau khi áp dữ liệu thử (P0 = sau giai đoạn 0, P1 = sau giai đoạn chính).
- **Thực tế**: tính từ bảng **Gold** sau khi pipeline chạy xong. Cột "Khớp?" so thực tế với dự kiến cùng pha.

Một vài số "trước" và "dự kiến" (từ `out/STATS.md`; kết quả thực tế và đối chiếu khớp: xem mục 1a):

| KPI | Trước | Dự kiến sau P1 |
|---|---:|---:|
| Số dòng `orders` | 108.277 | 308.277 |
| M01 — số đơn giao thành công, tháng 12/2026 | 661 | 15.610 |
| M01 — tháng 11/2026 | 3.747 | 125.890 |
| M02 — doanh thu tháng 12/2026 | 145.011,53 | 3.326.442,06 |

## 4. Quy trình chạy (chạy tại gốc repo)

Các lệnh **đã chạy** (không ghi vào `OLIST`):

```bash
bash tests/scenario/dailyrun/run.sh stage       # dựng dữ liệu thử trong OLIST_TEST
bash tests/scenario/dailyrun/run.sh validate    # kiểm tra 0 vi phạm
bash tests/scenario/dailyrun/run.sh expected    # KPI hiện tại + dự kiến P0 + dự kiến P1 -> out/oracle_*.csv
```

Các bước **chạy thật** (chỉ làm khi được đồng ý):

| # | Bước | Lệnh / thao tác | Kiểm tra |
|---|---|---|---|
| 0 | Chụp trước | `run.sh counts truoc` (hoặc tự chạy `sql/00_row_counts_oracle.sql` trên Oracle và `sql/00_row_counts_trino.sql` trên Trino); `run.sh gold before` | Oracle = Bronze (NOT is_deleted) = Silver = Gold theo từng bảng; Gold "trước" = Oracle "trước" |
| 1 | Nạp giai đoạn 0 | `run.sh load-seed` | Đếm dòng Oracle: `orders` +10.000, `sellers` +50, `products` +300 |
| 2 | Pipeline #1 | trigger DAG `olist_lakehouse_pipeline` | 3 tầng `success`; `run.sh gold after0`; so với dự kiến P0 |
| 3 | Nạp giai đoạn chính | `run.sh load-main` | `orders` +190.000 mới, 10.000 dòng đổi trạng thái |
| 4 | Pipeline #2 | trigger DAG `olist_lakehouse_pipeline` (ghi thời gian từng tầng) | 3 tầng `success`; `run.sh gold after1` |
| 5 | Báo cáo | `run.sh report` → `out/STATS.md` | KPI thực tế = dự kiến (không có dòng "LECH") |
| 6 | Idempotent | trigger pipeline #3 khi không nạp thêm dữ liệu | Số dòng và KPI không đổi |

Mọi lệnh `run.sh`: `stage`, `validate`, `expected`, `gold <nhãn>` (`before` / `after0` / `after1`), `report`, `counts <nhãn>`, `load-seed`, `load-main`.

## 5. Tiêu chí đạt

1. Pipeline #1 và #2: mọi task `success`, không có `rollback_if_failed` chạy thật, test dbt và đối soát R1–R5 đạt.
2. Số dòng: Oracle = Bronze (NOT is_deleted) = Silver = Gold cho 7 bảng (customers, sellers, products, orders, items, payments, reviews).
3. KPI thực tế (Gold) = dự kiến (Oracle) ở **mọi chiều** (tháng, bảng, danh mục, nhóm trễ) — xem "Sổ khớp toàn bộ KPI" trong `out/STATS.md`.
4. Chạy lại không nhân đôi (bước 6).
5. Ghi lại thời gian từng tầng và tài nguyên để biết giới hạn của lab.

## 6. Bằng chứng

Ảnh chụp nằm trong thư mục [`proof/`](proof/). Tên ảnh theo mẫu `<điểm chụp><số>-<công cụ>-<nội dung>.png`: chữ cái là điểm chụp (A–E, theo bảng dưới), công cụ là `oracle` / `trino` / `airflow`.
Bảng so sánh số dòng sinh bằng `run.sh counts <nhãn>` nằm trong `out/` (`out/counts_<nhãn>.md`).
Theo quyết định 09/12/2026 (nạp hai giai đoạn rồi chạy pipeline một lần), các điểm chụp là A–E.

| Điểm chụp | Chụp gì | Ảnh | Bảng so sánh | Trạng thái |
|---|---|---|---|---|
| A. Trước khi nạp | **A1** Oracle (schema `OLIST`), `COUNT(*)` từng bảng: customers 108.277, orders 108.277, order_items 126.391, order_payments 113.346, order_reviews 103.273, products 32.959, sellers 3.101, product_category_name_translation 71. **A2** Trino, số dòng Bronze và Gold bằng đúng số của Oracle (Gold `dim_date` 3.742 ngày) | [`A1-oracle-so-dong-truoc-khi-nap.png`](proof/A1-oracle-so-dong-truoc-khi-nap.png), [`A2-trino-so-dong-truoc-khi-nap.png`](proof/A2-trino-so-dong-truoc-khi-nap.png) | `out/counts_truoc.md` (7/7 bảng PASS) | ✅ đã chụp |
| B. Sau khi nạp (giai đoạn 0 và chính) | Oracle: `orders` 308.277, `sellers` 3.151, `products` 33.259; Trino chưa đổi | `B1-oracle-so-dong-sau-khi-nap.png` (chưa có) | `out/counts_sau-nap0.md`, `out/counts_sau-nap-chinh.md` | ⏳ chưa chụp ảnh |
| C. Pipeline chạy | Airflow, DAG `olist_lakehouse_pipeline`, run `manual__2026-12-09T08:15:18`: DAG run thành công, task `gold.build_gold` **Success**, 15:38:05 → 15:48:12 giờ VN (10 phút 8 giây), log `GOLD OK: SUCCEEDED` | [`C1-airflow-pipeline-chay-thanh-cong-gold-build.png`](proof/C1-airflow-pipeline-chay-thanh-cong-gold-build.png) | `out/pipeline_run_tasks.txt`, `out/pipeline_run_progress.txt` | ✅ đã chụp |
| D. Sau pipeline | Trino, số dòng Bronze và Gold bằng Oracle sau khi nạp: orders 308.277, order_items 406.537, order_payments 329.361, order_reviews 213.452, products 33.259, sellers 3.151, `dim_date` 3.748. Ảnh hiển thị 15/24 dòng kết quả, chưa thấy các dòng Silver | [`D1-trino-so-dong-sau-pipeline.png`](proof/D1-trino-so-dong-sau-pipeline.png) | `out/counts_sau-pipeline.md`, `out/STATS.md` (KPI 423/423 khớp) | ✅ đã chụp |
| E. Chạy lại (idempotent) | Số dòng không đổi sau một lần chạy pipeline nữa khi không nạp thêm dữ liệu | `E1-trino-so-dong-sau-chay-lai.png` (chưa có) | `run.sh counts sau-chay-lai` → `out/counts_sau-chay-lai.md` | ⏳ chưa chạy |

Lưu ý khi chụp trên Trino: **Silver là view dialect Spark nên Trino không đọc được** — truy vấn các bảng cơ sở `*_base` (xem `sql/00_row_counts_trino.sql`).
Truy vấn Oracle chạy trong Oracle (schema `OLIST`), truy vấn Trino phải ghi rõ catalog (`iceberg.<schema>.<bảng>`).
Mỗi ảnh nên chụp cả **câu truy vấn lẫn kết quả**. Ảnh A1, A2, D1 hiện chỉ thấy kết quả và một phần câu truy vấn.

## 7. Rủi ro / lưu ý

- **Quy mô:** khoảng 980.000 dòng delta (190k đơn + 190k khách + 266k item + 205k payment + 110k review + cập nhật). Spark của lab chỉ 1 lõi, executor 512 MB; chưa có số đo ở quy mô này.
- **Timeout task Airflow:** Bronze 30 phút, Silver 90 phút, Gold 90 phút. Nếu Bronze vượt 30 phút thì task bị dừng và retry từ đầu; lúc đó cần nâng `execution_timeout` riêng cho lần thử (hỏi trước khi sửa).
- **Oracle Free** (2 GB RAM): Flashback `VERSIONS BETWEEN` trên ~1 triệu dòng có thể chậm.
- **Lịch 15:40 giờ VN** của `olist_lakehouse_pipeline` có thể chen vào: chạy ngoài giờ đó.
- Lỗi hàng loạt sẽ báo Discord (critical). Thất bại là thông tin, không tự sửa ngoài phạm vi.
- **Dọn dẹp:** `sql/98_revert_oracle.sql` (DELETE sẽ thành tombstone) hoặc Full backfill; xóa `OLIST_TEST` bằng `DROP USER olist_test CASCADE`.

## 8. Các file

| File | Việc |
|---|---|
| `sql/00_row_counts_oracle.sql`, `sql/00_row_counts_trino.sql` | Đếm dòng Oracle / Trino (Bronze, Silver, Gold) |
| `sql/10_stage_base.sql` … `sql/13_views.sql` | Dựng dữ liệu thử và view trạng thái dự kiến (`a0`, `a1`) |
| `sql/20_validate.sql` | Kiểm tra không có dòng lỗi |
| `sql/30_kpi_oracle.sql`, `sql/31_kpi_gold.sql`, `sql/32_dump_oracle_kpi.sql` | Tính KPI từ Oracle và từ Gold |
| `sql/40_load_seed.sql`, `sql/41_load_main.sql` | **Nạp vào `OLIST`** (chỉ chạy khi được đồng ý) |
| `sql/98_revert_oracle.sql` | Dọn dẹp |
| `run.sh` | Lệnh tiện ích; `report.py` sinh `out/STATS.md`; `compare_counts.py` sinh bảng so sánh số dòng |
| `out/` | Kết quả (CSV KPI, `STATS.md`, bảng đếm dòng) — **được commit** để làm bằng chứng |
| `proof/` | Ảnh chụp màn hình bằng chứng (Oracle, Trino, Airflow); tên ảnh và ý nghĩa: xem mục 6 |
