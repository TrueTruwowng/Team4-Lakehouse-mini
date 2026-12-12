# Incremental — Bronze v6, Silver v5 (tích lũy `_source_scn` + Auto-Replay) và Gold v3 (WAP)

Điều kiện: đã hoàn thành [Full load](full-load.md), có watermark Bronze và checkpoint Silver v5. Khi chạy vận hành chuẩn dùng DAG `olist_lakehouse_pipeline` (`mode=daily`); dưới đây là quy trình tương đương bằng CLI từng bước.

## 1. Thêm hoặc sửa dữ liệu trên Oracle

Dùng DBeaver/SQL*Plus với schema `OLIST` và `COMMIT`. Các khóa bị `DELETE` ở Oracle được Bronze bỏ qua theo thiết kế (chỉ ghi đếm `deleted_keys_ignored` vào log, không làm fail batch). Không sửa trực tiếp các bảng Bronze/Silver/Gold.

## 2. Bronze incremental

```bash
RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
python3 -B tools/spark/run_ingest.py incremental --batch-id "$RUN_ID" --one-off
```

Bronze đọc khóa thay đổi trong `(scn_from, source_scn]` (hoặc từ `--lookback-scn` khi replay/backfill), giữ các khóa còn sống tại SCN cuối, kiểm tra schema cả 8 bảng, rồi `MERGE` vào 8 bảng Bronze.

| Counter | Ý nghĩa |
| --- | --- |
| `source_count` | Số khóa còn sống có thay đổi trong cửa sổ SCN. |
| `captured_count` | Số dòng thực tế đọc được; phải bằng `source_count`. |
| `deleted_keys_ignored` | Số khóa bị `DELETE` ở nguồn (bỏ qua có chủ đích, chỉ ghi log truy vết). |
| `target_count` | Tổng số dòng bảng Bronze sau `MERGE`. |

Batch không có thay đổi mới trả `source_count = captured_count = 0`, giữ nguyên snapshot bảng Bronze và tiến watermark.

## 3. Silver incremental (cả 8 bảng, đọc tích lũy theo `_source_scn`)

CLI Silver v5 đã bỏ `silver next` / `silver incremental` cũ; thay bằng `begin` → `write` → `audit` → `publish` → `commit` theo từng bảng:

```bash
# 3.1 Nối chuỗi batch Bronze từ checkpoint cũ tới batch SUCCEEDED mới nhất, đóng băng scn_floor + quarantine_snapshot_id
python3 -B tools/dbt/run_dbt.py silver begin --run-id "$RUN_ID" --mode incremental

# 3.2 Nếu begin không trả NO_CHANGES, chạy lần lượt write -> audit -> publish (theo thứ tự cha -> con) -> commit
TABLES="product_category_name_translation customers sellers products orders order_items order_payments order_reviews"
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver write   --run-id "$RUN_ID" --table "$T"; done
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver audit   --run-id "$RUN_ID" --table "$T"; done
for T in $TABLES; do python3 -B tools/dbt/run_dbt.py silver publish --run-id "$RUN_ID" --table "$T"; done
python3 -B tools/dbt/run_dbt.py silver commit --run-id "$RUN_ID"
python3 -B tools/dbt/run_dbt.py silver status
```

- **Cả 8 bảng** đều hỗ trợ incremental (không còn bắt buộc Full khi `products`/`sellers`/`product_category_name_translation` có thay đổi). Bảng có delta = 0 và không có dòng `PENDING` cần replay trả `NO_CHANGES` và đi qua rất nhanh.
- **Auto-Replay (`PENDING` `ORPHAN_FK`):** các bảng có khóa ngoại (`orders`, `order_items`, `order_payments`, `order_reviews`) tự đọc kèm dòng `PENDING` từ snapshot Bronze cố định (`max_retries = 3`, `ttl_hours = 72`). Nếu bản ghi cha đã có trên nhánh Silver, dòng con tự lên Silver và tự chuyển `RESOLVED` khi publish mà không cần chạm dòng con hay Backfill.
- **Ngưỡng cách ly (`tools/dbt/quality_policy.json` — `olist-policy-v3`):** `dim` tối đa `0,5%` (sàn `20`), `fact` tối đa `2%` (sàn `100`), trần cứng `10%` khi `input >= 100`. Nếu bất kỳ bảng nào vượt ngưỡng thì `audit` fail `THRESHOLD` và chặn toàn bộ pha `publish`.

## 4. Gold WAP (3 hạng `dims` → `facts` → `marts`)

CLI Gold v3 đã bỏ `gold full`; chạy theo 3 hạng WAP (nếu snapshot Silver không đổi, `gold begin` trả `NO_CHANGES`):

```bash
python3 -B tools/dbt/run_dbt.py gold begin --run-id "$RUN_ID"
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold write   --run-id "$RUN_ID" --tier "$TIER"; done
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold audit   --run-id "$RUN_ID" --tier "$TIER"; done
for TIER in dims facts marts; do python3 -B tools/dbt/run_dbt.py gold publish --run-id "$RUN_ID" --tier "$TIER"; done
python3 -B tools/dbt/run_dbt.py gold commit --run-id "$RUN_ID"
```

## 5. Kiểm tra

- Mọi bước đều trả JSON có `run_id`, `step`, `status`, `error.kind` và `checks` (gồm số dòng đầu vào, chấp nhận, cách ly mới, ngưỡng và phân bổ mã lỗi — kể cả khi `audit` thất bại).
- `UPDATE` lỗi ở nguồn vẫn giữ nguyên bản sạch cũ trên Silver; bản lỗi được ghi thẳng vào `iceberg.silver_quarantine.rejected_records` trên `main`.
- Bài test cảnh báo Gold `warn_orders_payment_item_mismatch` (`severity=warn`) ghi số đơn lệch tổng thanh toán vào `checks.warnings.dbt_warn_tests` mà không chặn publish.
