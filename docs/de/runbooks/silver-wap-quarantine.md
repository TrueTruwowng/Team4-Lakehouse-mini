# Silver v5 & Gold v3 — WAP + Quarantine + Auto-Replay

Chạy tại gốc repo. Host dùng Python stdlib và Docker; `dbt` gửi SQL qua Spark Thrift. Hợp đồng chi tiết: [silver-wap-quarantine.md](../contracts/silver-wap-quarantine.md). Vận hành chuẩn qua Airflow DAG `olist_lakehouse_pipeline` và `olist_recovery` (xem [docs/runbook.md](../../runbook.md)).

## 1. Chuẩn bị một lần

Cần PostgreSQL (`lakehouse_control` + Iceberg JDBC catalog), MinIO, Spark master/workers và Spark Thrift sẵn sàng; batch Bronze v6 đã `SUCCEEDED` đủ 8 bảng.

```bash
docker compose --profile tools build dbt
# Chỉ thực hiện khi không có writer/Spark job đang chạy:
docker compose up -d --no-deps --force-recreate spark-thrift-1
```

- Image `lakehouse-dbt:local` giữ `spark.sql.ansi.enabled=true` để bắt lỗi cast nghiêm ngặt; `spark-thrift-1` chạy với `singleSession=false` để session `wap` và `dev` không đè nhánh của nhau.
- Nhánh WAP mang tiền tố theo tầng: `wap_silver_<uuid_không_dấu_gạch>` cho 8 bảng Silver và `wap_gold_<uuid_không_dấu_gạch>` cho 22 bảng Gold.
- Bảng quarantine `iceberg.silver_quarantine.rejected_records` đặt `write.wap.enabled=false` (ghi thẳng `main` bằng delete+append theo `(run_id, table_name)`), nên Grafana/Trino đọc ngay được dòng lỗi kể cả khi run fail trước publish.

## 2. Luồng Full (CLI từng bước)

CLI hiện tại dùng các bước idempotent `begin` → `write` → `audit` → `publish` → `commit` (đã bỏ `silver full` / `gold full` nguyên khối):

```bash
BRONZE_BATCH_ID='THAY_BANG_UUID_BATCH_BRONZE_DA_SUCCEEDED'
RUN_ID="$BRONZE_BATCH_ID"

python3 -B tools/dbt/run_dbt.py silver begin \
  --run-id "$RUN_ID" --mode full --batch-id "$BRONZE_BATCH_ID" --replace-checkpoint

TABLES="product_category_name_translation customers sellers products orders order_items order_payments order_reviews"
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver write   --run-id "$RUN_ID" --table "$T"; done
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver audit   --run-id "$RUN_ID" --table "$T"; done
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver publish --run-id "$RUN_ID" --table "$T"; done
python3 -B tools/dbt/run_dbt.py silver commit --run-id "$RUN_ID"
python3 -B tools/dbt/run_dbt.py silver status
```

Sau khi Silver commit thành công, chạy Gold WAP theo 3 hạng:

```bash
python3 -B tools/dbt/run_dbt.py gold begin --run-id "$RUN_ID"
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold write   --run-id "$RUN_ID" --tier "$TIER"; done
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold audit   --run-id "$RUN_ID" --tier "$TIER"; done
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold publish --run-id "$RUN_ID" --tier "$TIER"; done
python3 -B tools/dbt/run_dbt.py gold commit --run-id "$RUN_ID"
```

## 3. Luồng Incremental (đọc tích lũy `_source_scn` + Auto-Replay)

Tạo batch Bronze incremental trước theo [incremental.md](incremental.md), rồi chạy Silver với `--mode incremental`:

```bash
python3 -B tools/dbt/run_dbt.py silver begin --run-id "$RUN_ID" --mode incremental
# Nếu begin không trả NO_CHANGES -> chạy vòng lặp write -> audit -> publish -> commit như mục 2
```

- **Cả 8 bảng** đều hỗ trợ incremental theo `b._source_scn > scn_floor` (bỏ cổng bắt buộc Full cho 3 bảng dim).
- **Mọi lỗi mức dòng đều vào quarantine** theo thứ tự ưu tiên: `REQUIRED_NULL` (gồm cả đơn `delivered` thiếu ngày giao) → `INVALID_FORMAT` → `INVALID_RANGE` → `INVALID_DATE` (gồm cả đảo thứ tự thời gian đơn hàng `order_timestamp_sequence`) → `INVALID_ORDER_STATUS` → `INVALID_PAYMENT_TYPE` → `ORPHAN_FK`. Chỉ lỗi cấu trúc (PK NULL/trùng, lỗi schema/cast, lệch đối soát) mới dừng run ngay.
- **Chính sách ngưỡng (`tools/dbt/quality_policy.json` — `olist-policy-v3`):**
  - Hạng `dim`: tối đa `0,5%` (50 bps), sàn `20` dòng.
  - Hạng `fact`: tối đa `2%` (200 bps), sàn `100` dòng.
  - Trần cứng `max_ratio_cap_bps = 1000` (10%) áp dụng bất kể sàn khi `input_count >= 100`.
  - Các dòng đang Auto-Replay (`PENDING` cũ), đã `REJECTED` hoặc đã `DEAD` (`accepted_on_abandon = true`) không bị đếm lại vào `new_rejected_count`.
- **Auto-Replay (`PENDING` `ORPHAN_FK`):** trong lượt `incremental`, Silver đọc kèm các dòng `PENDING` từ snapshot Bronze cố định (`quarantine_snapshot_id` đóng băng ở `silver begin`), tối đa `3` lượt thử hoặc `72 giờ`. Khi cha đã có trên nhánh Silver, dòng con tự lên Silver và chuyển `RESOLVED`; quá hạn tự chuyển `DEAD`.

## 4. Xem dữ liệu và bằng chứng

Truy vấn trực tiếp trên Trino (quarantine nằm thẳng trên `main`, xem được ngay cả khi run lỗi):

```sql
SELECT * FROM iceberg.silver.orders LIMIT 20;

SELECT run_id, table_name, reason_code, status, count(*) AS rejected_count
FROM iceberg.silver_quarantine.rejected_records
GROUP BY 1, 2, 3, 4
ORDER BY 1 DESC, 2;

SELECT * FROM iceberg.silver_quarantine.rejected_records
WHERE run_id = 'THAY_BANG_UUID_SILVER_RUN';
```

`tools/dbt/logs/runs/state.json` giữ `checkpoint` và `active_run`; `history/*.json` lưu toàn bộ bằng chứng từng bước (`wap.tables`, `wap.tiers`, `checks`, `error`).

## 5. Phục hồi khi lỗi (thay thế `silver retry` cũ)

- **Lỗi hạ tầng hoặc gián đoạn giữa pha `PUBLISH`:** kiểm tra không còn container `lakehouse-silver-<run_id>` đang chạy, rồi gọi lại đúng bước lỗi (hoặc vòng `publish` + `commit`) với **cùng `--run-id`**. Bảng đã publish tự trả `ALREADY_DONE`, không nhân đôi dữ liệu.
- **Lỗi dữ liệu / vượt ngưỡng trước khi publish:** sửa (hoặc xóa) dữ liệu ở Oracle, chạy `abandon` rồi mở run `incremental` mới (**không cần chạy Full**):

```bash
python3 -B tools/dbt/run_dbt.py silver abandon --run-id "$SILVER_RUN_ID" --confirm-writer-stopped

# Trigger lượt incremental mới (UUID mới): tự đọc tích lũy từ checkpoint cũ, nhận bản sửa ở Oracle
NEW_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
python3 -B tools/spark/run_ingest.py incremental --batch-id "$NEW_RUN_ID" --one-off
python3 -B tools/dbt/run_dbt.py silver begin --run-id "$NEW_RUN_ID" --mode incremental
```

> `abandon` kiểm tra `active_run == run_id` và `phase in ('WRITE', 'AUDITED')` **trước** khi cập nhật `rejected_records`, nên run đã vào pha `PUBLISH` không bao giờ bị làm đổi trạng thái quarantine.

## 6. Phục hồi JSON và dọn nhánh WAP

```bash
python3 -B tools/dbt/run_dbt.py recover-state --confirm-writer-stopped
```

Dọn nhánh `wap_silver_*` / `wap_gold_*` của các run đã kết thúc quá 7 ngày và expire snapshot cũ được tự động hóa qua DAG `olist_cleanup` (giữ nguyên nhánh của run đang mở và snapshot của checkpoint).

## 7. Kiểm thử tự động

```bash
python3 -m pytest tests/de/ tests/airflow/ -v
docker compose --profile tools run --rm --entrypoint dbt dbt --no-use-colors parse --target dev --project-dir /usr/app --profiles-dir /usr/app
```
