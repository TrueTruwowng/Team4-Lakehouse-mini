# Full load — DE CLI v6 / v5 / v3 (và Airflow `mode=full`)

Chạy từ gốc repo. Job Oracle → Bronze là PySpark; Silver/Gold dùng `dbt-spark` qua Spark Thrift. Khi chạy vận hành chuẩn, ưu tiên trigger DAG `olist_lakehouse_pipeline` (`mode=full`, `confirm=FULL_RESYNC`) để dùng chung 1 UUID xuyên suốt 3 tầng; tài liệu dưới đây hướng dẫn chạy trực tiếp bằng DE CLI từng bước.

## 1. Chuẩn bị

- `.env` đã có cấu hình hợp lệ; không commit file này. Oracle `OLIST` đã nạp đủ 8 bảng.
- Đã build image `lakehouse-dbt:local` và khởi động `spark-thrift-1` (`singleSession=false`). Kiểm cấu hình bằng `docker compose --profile oracle --profile tools config --quiet`.
- Cần MinIO, PostgreSQL, Oracle, Spark master/workers và Spark Thrift. Trino dùng khi kiểm truy vấn.
- Không dùng `docker compose down -v` để chuyển phiên bản pipeline (mất toàn bộ dữ liệu volume).

Nếu cần reset toàn bộ dữ liệu lakehouse (giữ Oracle), xem [recovery.md](recovery.md).

## 2. Bootstrap và Full Bronze

```bash
RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
python3 -B tools/spark/run_ingest.py bootstrap
python3 -B tools/spark/run_ingest.py new --batch-id "$RUN_ID" --one-off
python3 -B tools/spark/run_ingest.py status --batch-id "$RUN_ID"
```

Chỉ tiếp tục khi batch `SUCCEEDED`, contract `olist-v6-upsert-only` và đủ 8 `accepted_ingestion_outputs` (`source_count = captured_count = target_count`).

## 3. Khởi tạo watermark incremental Bronze

```bash
python3 -B tools/spark/run_ingest.py init-incremental --baseline-id "$RUN_ID"
```

Nếu thay baseline đang có, thêm `--replace-baseline` có chủ đích. `bootstrap` chỉ chuẩn bị DB control, không tạo baseline.

## 4. Full Silver (từng bước theo WAP)

CLI Silver v5 đã bỏ lệnh nguyên khối `silver full` cũ, thay bằng chuỗi bước idempotent (`begin` → `write` → `audit` → `publish` → `commit`). Có thể dùng chung `$RUN_ID` ở trên:

```bash
# 4.1 Đóng băng 8 snapshot Bronze, tạo nhánh wap_silver_<uuid> (thêm --replace-checkpoint nếu đã có checkpoint cũ)
python3 -B tools/dbt/run_dbt.py silver begin \
  --run-id "$RUN_ID" --mode full --batch-id "$RUN_ID" --replace-checkpoint

# 4.2 Ghi ứng viên theo thứ tự cha -> con (dòng lỗi tự vào quarantine trên main)
for T in product_category_name_translation customers sellers products orders order_items order_payments order_reviews; do
  python3 -B tools/dbt/run_dbt.py silver write --run-id "$RUN_ID" --table "$T"
done

# 4.3 Audit cả 8 bảng (YAML tests + 2 contract tests + đối soát + ngưỡng policy v3)
for T in product_category_name_translation customers sellers products orders order_items order_payments order_reviews; do
  python3 -B tools/dbt/run_dbt.py silver audit --run-id "$RUN_ID" --table "$T"
done

# 4.4 Publish tuần tự sau khi CẢ 8 BẢNG đã audit đạt (fast_forward main + auto-RESOLVED quarantine)
for T in product_category_name_translation customers sellers products orders order_items order_payments order_reviews; do
  python3 -B tools/dbt/run_dbt.py silver publish --run-id "$RUN_ID" --table "$T"
done

# 4.5 Chốt checkpoint Silver
python3 -B tools/dbt/run_dbt.py silver commit --run-id "$RUN_ID"
python3 -B tools/dbt/run_dbt.py silver status
```

## 5. Full Gold (WAP theo 3 hạng `dims` → `facts` → `marts`)

CLI Gold v3 bỏ lệnh nguyên khối `gold full` cũ, dùng chuỗi bước WAP theo hạng:

```bash
python3 -B tools/dbt/run_dbt.py gold begin --run-id "$RUN_ID"

for TIER in dims facts marts; do
  python3 -B tools/dbt/run_dbt.py gold write --run-id "$RUN_ID" --tier "$TIER"
done

for TIER in dims facts marts; do
  python3 -B tools/dbt/run_dbt.py gold audit --run-id "$RUN_ID" --tier "$TIER"
done

for TIER in dims facts marts; do
  python3 -B tools/dbt/run_dbt.py gold publish --run-id "$RUN_ID" --tier "$TIER"
done

python3 -B tools/dbt/run_dbt.py gold commit --run-id "$RUN_ID"
python3 -B tools/dbt/run_dbt.py gold status
```

## 6. Xem kết quả

- Bảng đích: `iceberg.bronze_olist.*`, `iceberg.silver.*`, `iceberg.silver_quarantine.rejected_records`, `iceberg.gold.dim_*`, `fct_*`, `mart_*`.
- State & log cục bộ: `tools/dbt/logs/runs/state.json`, `history/*.json`, `tools/dbt/logs/silver/`, `tools/dbt/logs/gold/`.
- Truy vấn kiểm tra qua Trino:

```sql
SELECT * FROM iceberg.gold.mart_orders_monthly ORDER BY order_purchase_month;
SELECT * FROM iceberg.gold.fct_orders LIMIT 20;
```

Xem [incremental.md](incremental.md) cho các lượt chạy hằng ngày, [silver-wap-quarantine.md](silver-wap-quarantine.md) cho chi tiết WAP/quarantine, và [recovery.md](recovery.md) khi xử lý sự cố.
