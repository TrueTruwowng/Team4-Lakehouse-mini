# Kịch bản 3 — Dữ liệu cố ý sai đi qua pipeline (`bad_data`)

> **DỮ LIỆU THỬ CỐ Ý SAI**, gắn nhãn `S3-` ở khóa. Phần A chạy trong schema riêng `dq_scenario3` (không đụng dữ liệu thật). **Phần B chèn vào Oracle nguồn `OLIST` và chạy pipeline thật** (Oracle → Bronze → Silver → Gold).

## Mục tiêu
Chứng minh dữ liệu sai **bị phát hiện và chặn** trước khi vào Silver/Gold, pipeline rollback an toàn, và kiểm tra 3 quy tắc DQ mới thêm ngày 09/12/2026 vào `tools/dbt/tests/silver/assert_silver_full_contract.sql`.

## Phần A — kiểm chứng quy tắc trên bảng sandbox (`dq_scenario3`)
Chạy 16:41 giờ VN (`out/ket_qua.txt`). Dựng bảng 20 dòng sạch lấy từ Silver cộng dòng sai, rồi chạy đúng các câu điều kiện của hợp đồng:

| Quy tắc | Dòng sai | Kỳ vọng | Đo được |
|---|---|---:|---:|
| `customers.location_null_or_blank` (mới) | zip NULL; city NULL; state rỗng | 3 | 3 |
| `customers.state_format` (mới) | state `S1`; state rỗng | 2 | 2 |
| `orders.purchase_out_of_range` (mới) | ngày mua 2099; 1999 | 2 | 2 |
| `customers.zip_format` (cũ) | zip 4 chữ số | 1 | 1 |
| `orders.invalid_required` (cũ) | ngày `2026-02-30` (chuyển kiểu → NULL) | 1 | 1 |

Chỉ phần A kiểm được NULL và `30/02`, vì **Oracle chặn** NULL (cột `NOT NULL`), zip sai định dạng (CHECK `^[0-9]{5}$`) và state khác 2 ký tự (CHECK `LENGTH = 2`).

## Phần B — dữ liệu sai qua pipeline thật

### Vòng 1 (19:46–19:59 giờ VN): khách và đơn sai
Chèn vào Oracle (`sql/30_oracle_insert_bad.sql`, SCN 21238095 → 21238099): 2 customer (city blank `' '`, state `S1`) và 2 order (ngày mua 2099, 1999). Trigger `olist_lakehouse_pipeline` run `manual__2026-12-09T12:46:53+00:00`.

| Task | Thời gian (UTC) | Kết quả |
|---|---|---|
| `bronze.ingest_incremental_bronze` | 12:46:54 → 12:51:12 (4 phút 18 giây) | success — Bronze **nạp nguyên** dòng sai (Bronze giữ dữ liệu gốc) |
| `bronze.reconcile_bronze_vs_source` | 12:51:13 → 12:52:13 | success |
| `silver.run_incremental` | bắt đầu 12:52:18, lỗi 12:55:06 | **failed** |
| `silver.rollback_if_failed` | 12:59:12 → 12:59:41 | success (Silver lùi về bản đã công bố) |
| `gold.*` | — | `upstream_failed` (Gold không chạy, không bị ảnh hưởng) |
| `silver.mark_run_failed` | — | failed theo thiết kế (đánh dấu run là `failed`) |

**Bằng chứng dữ liệu sai bị chặn** (`logs/vong1_preflight/silver.run_incremental.attempt=1.log`):
```
12:54:34 INFO  Silver input: customers, stored=308279, live=308279, deleted=0
12:55:04 INFO    Silver Full: đầu vào vi phạm khóa/quy tắc bắt buộc/quan hệ: customers
         -> [ERROR_CODE=SILVER_LAUNCHER_FAILED] [CATEGORY=transform] dbt run không đạt.
```
Silver chặn ở **bước kiểm tra đầu vào (preflight)**, trước khi dbt chạy model: preflight đã kiểm customer (zip NULL hoặc sai định dạng, city NULL hoặc blank, state phải thuộc danh sách hợp lệ). Vì vậy 2 quy tắc customer mới trong test hợp đồng là lớp phòng thủ thứ hai, trùng với cổng đầu vào. Số liệu stored=308.279 (308.277 + 2 dòng sai) cho thấy dòng sai đã vào Bronze.

### Vòng 2 (20:01–20:08): chỉ còn đơn ngày sai, khách hợp lệ
Để dòng sai qua được preflight và thử quy tắc `purchase_out_of_range`, xóa các dòng `S3-` cũ và chèn 1 customer hợp lệ cùng 2 order ngày 2099/1999 (`sql/31_oracle_orders_only.sql`, Oracle: customers 308.278, orders 308.279). Run `manual__2026-12-09T13:01:37+00:00`.

**Kết quả: Silver không chạy được batch mới.** `silver.run_incremental` chọn `retry` run `35026726` của vòng 1 và dừng:
```
Silver action: retry 35026726-77d0-453e-8552-b766d7f05905
ERROR: Kết quả writer cũ chưa rõ. Xác minh worker/Spark SQL đã dừng rồi retry với --confirm-writer-stopped ...
```
(`logs/vong2_bi_chan_boi_run_loi_cu/`). Nên **quy tắc `purchase_out_of_range` chưa được chạy trên pipeline thật**.

### Phát hiện vận hành quan trọng
- Run Silver vòng 1 (`35026726`) ở trạng thái `FAILED`, `recovery_required = true`, `source_scn` lớn hơn checkpoint. Logic `pick_silver_action` luôn chọn `retry` run này cho tới khi nó thành công.
- `retry` **dùng lại đầu vào đã đóng băng** (batch Bronze đã chứa dòng sai), nên dù đã xóa dòng sai ở Oracle, lần retry vẫn sẽ gặp lại chính dữ liệu sai đó. Launcher không có lệnh bỏ qua/hủy một run lỗi.
- Hệ quả: **một batch Bronze bị nhiễm dữ liệu sai làm tắc nghẽn Silver** cho tới khi có người can thiệp thủ công. Đây là điểm cần đưa vào runbook và báo owner launcher (DE).

### Vòng 3 (20:35–20:45): thử gỡ tắc bằng retry rồi xóa dòng sai
1. **`run_silver.py retry --run-id 35026726-… --confirm-writer-stopped`** (20:35:18 → 20:37:47, exit 2, `logs/silver_retry_run_loi.log`): lại fail ở preflight, vẫn `Silver input: customers, stored=308279` vì batch đã đóng băng chứa dòng sai. Lệnh này sinh thêm run `49df7a1d…` cũng `FAILED`.
2. **Xóa dòng `S3-` khỏi Oracle** (20:37:58, `out/delete-oracle.txt`): 2 order + 1 customer, Oracle về customers = orders = 308.277.
3. **Chạy lại pipeline** (run `manual__2026-12-09T13:38:04+00:00`, 20:38 → 20:45, `failed`): Silver lại chọn `retry 49df7a1d…` và dừng vì `recovery_required` (`logs/vong3_sau_xoa_S3/`). Bronze nạp được các tombstone, Gold không chạy.

**Kết luận: pipeline tự nó không tự phục hồi sau khi một batch Bronze bị nhiễm dữ liệu sai.** Xóa dòng sai ở nguồn và chạy lại là chưa đủ, vì Silver bị khóa vào run lỗi dùng đầu vào đã đóng băng.

### Trạng thái cuối (đo 20:46 giờ VN, `out/counts_sau_xoa_S3.txt`)
- **Dữ liệu công bố không bị nhiễm:** Oracle = Bronze (không tính tombstone) = Silver = Gold = 308.277 đơn ở cả 7 bảng (PASS).
- **Silver vẫn bị khóa:** run `35026726` và `49df7a1d` ở `FAILED`, `recovery_required`. Mọi lần chạy pipeline (kể cả lịch 15:40) sẽ fail ở `silver.run_incremental` cho tới khi owner launcher (DE) bỏ/giải quyết các run này trong bảng control.
- **Chưa thử được `purchase_out_of_range` trên pipeline thật** vì Silver bị khóa trước khi tới test hợp đồng (quy tắc đã chạy thật PASS 0 vi phạm trên dữ liệu sạch lúc khôi phục 19:15, và được kiểm trên sandbox ở phần A).

### Cải tiến thông báo lỗi preflight (mức 2, 20:51)
Macro `validate_silver_full_inputs` (`tools/dbt/macros/read_bronze_batch.sql`, **phần của DE — cần Thiện xem lại**) nay chạy thêm truy vấn chẩn đoán ở đường lỗi. Thông báo trước và sau, khi retry cùng batch nhiễm (`logs/silver_retry_sau_sua_macro.log`):
```
trước: Silver Full: đầu vào vi phạm khóa/quy tắc bắt buộc/quan hệ: customers
sau:   Silver Full: đầu vào vi phạm ...: customers (2 dòng không hợp lệ theo truy vấn chính)
       -> city_blank=1 (khóa mẫu: S3-K3-cityblank); state_invalid=1 (khóa mẫu: S3-K4-stateS1)
```
Lưu ý: thông báo chi tiết này nằm trong log dbt/Airflow. Muốn thấy trên Grafana cần thêm bước đưa dòng lỗi cuối của dbt vào `silver_runs.error`/sổ lỗi (launcher của DE hoặc plugin ghi sổ lỗi của DO).

### Thử gỡ tắc bằng `init-full --replace-checkpoint` (20:57) — bị từ chối
`run_silver.py init-full --batch-id ba88c484-… --replace-checkpoint` (`logs/silver_init_full_replace_checkpoint.log`) kiểm tra 8 bảng đều khớp số dòng, rồi dừng ở:
```
ERROR: Payload/metadata base không khớp snapshot Bronze: orders   (exit 2)
```
Nguyên nhân: bảng `*_base` của Silver phải khớp snapshot Bronze **kể cả tombstone** (Bronze `orders` stored=308279, deleted=2), trong khi Silver chưa từng nhận 2 tombstone đó vì chưa xử lý được batch nhiễm. Lệnh thất bại **trước khi ghi**; checkpoint vẫn ở `8d463705` / SCN 21235877. Các lần retry thêm 2 run `FAILED` nữa (tổng 4: `35026726`, `49df7a1d`, `a0ea686e`, `e7855cdb`).

### Đường phục hồi theo runbook (`docs/de/runbooks/recovery.md` mục 5)
Không có đường tắt cho một batch Bronze nhiễm. Phải **đổi baseline**: chạy Full Bronze mới → Full rebuild Silver (dbt) → `init-full --replace-checkpoint` → Gold Full. Đây là quy trình nặng của DE (ước tính hơn 1 giờ ở quy mô 308.277 đơn), chưa chạy.

## Lệnh (tại gốc repo)
```bash
bash tests/scenario/bad_data/run.sh setup | run | cleanup      # phần A (sandbox)
bash tests/scenario/bad_data/run.sh insert-oracle              # phần B vòng 1
bash tests/scenario/bad_data/run.sh orders-only-oracle         # phần B vòng 2
bash tests/scenario/bad_data/run.sh delete-oracle              # xóa mọi dòng S3- khỏi Oracle (chỉ khi được đồng ý)
```
Log xuất bằng `tests/scenario/export_logs.py`; bằng chứng nằm ở `logs/` và `out/`.
