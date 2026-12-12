# Recovery DE CLI

Vận hành chuẩn dùng DAG `olist_recovery` (xem chi tiết tại [docs/runbook.md](../../runbook.md) mục 5 và 7). Tài liệu này mô tả các lệnh CLI tương ứng khi xử lý trực tiếp trên host.

Cả Silver v5 và Gold v3 đều dùng WAP: lỗi trước pha `publish` giữ nguyên `main`; lỗi giữa pha `publish` có thể đã `fast_forward` một phần bảng và cần chạy tiếp bước `publish` còn lại.

## 1. Bronze

```bash
python3 -B tools/spark/run_ingest.py status --batch-id "$BRONZE_BATCH_ID"

# Nếu run Bronze bị ngắt giữa chừng (RECOVERY_REQUIRED): xác minh không còn Spark job cũ rồi phục hồi writer
python3 -B tools/spark/run_ingest.py recover --run-id "$BRONZE_RUN_ID" --confirm-writer-stopped

# Lỗi hạ tầng tạm thời -> retry đúng batch cũ
python3 -B tools/spark/run_ingest.py retry --batch-id "$BRONZE_BATCH_ID" --one-off

# Lỗi dữ liệu / schema -> sửa ở Oracle rồi abandon batch lỗi (tự rollback các bảng ghi dở về snapshot cũ)
python3 -B tools/spark/run_ingest.py abandon-batch --batch-id "$BRONZE_BATCH_ID" --confirm-writer-stopped
```

Hết cửa sổ undo Oracle (`UNDO_EXPIRED`): không đổi SCN của batch cũ; chạy lại luồng Full theo [full-load.md](full-load.md).

## 2. Silver / Gold — chạy tiếp đúng run đang mở (thay thế `silver retry` / `gold retry` cũ)

CLI v5/v3 **không còn lệnh `silver retry` / `gold retry` nguyên khối**. Mọi bước (`begin`, `write`, `audit`, `publish`, `commit`) đều idempotent theo `--run-id`, nên để chạy tiếp đúng run bị gián đoạn hạ tầng chỉ cần kiểm tra writer cũ đã dừng (`docker ps` không còn `lakehouse-silver-*` / `lakehouse-gold-*`) rồi chạy lại từ bước lỗi với **cùng `--run-id`**:

```bash
# Xem run đang mở và tiến độ từng bảng/hạng
python3 -B tools/dbt/run_dbt.py silver status
python3 -B tools/dbt/run_dbt.py gold status

# Ví dụ tiếp tục publish các bảng Silver còn lại rồi commit (bảng đã publish tự trả ALREADY_DONE)
for T in product_category_name_translation customers sellers products orders order_items order_payments order_reviews; do
  python3 -B tools/dbt/run_dbt.py silver publish --run-id "$SILVER_RUN_ID" --table "$T"
done
python3 -B tools/dbt/run_dbt.py silver commit --run-id "$SILVER_RUN_ID"

# Tương tự cho Gold đang dở pha publish
for TIER in dims facts marts; do
  python3 -B tools/dbt/run_dbt.py gold publish --run-id "$GOLD_RUN_ID" --tier "$TIER"
done
python3 -B tools/dbt/run_dbt.py gold commit --run-id "$GOLD_RUN_ID"
```

## 3. Silver / Gold — đóng run lỗi dữ liệu trước publish (`abandon`)

Khi run thất bại do lỗi dữ liệu (`THRESHOLD` / `STRUCTURAL`) trước khi bước vào pha `PUBLISH`, sửa (hoặc xóa) dữ liệu ở Oracle rồi đóng run lỗi:

```bash
python3 -B tools/dbt/run_dbt.py silver abandon --run-id "$SILVER_RUN_ID" --confirm-writer-stopped
# hoặc với Gold:
python3 -B tools/dbt/run_dbt.py gold abandon --run-id "$GOLD_RUN_ID" --confirm-writer-stopped
```

- Lệnh kiểm tra điều kiện tiên quyết (`active_run == run_id` và `phase in ('WRITE', 'AUDITED')`) **trước** khi cập nhật quarantine (tuyệt đối không sửa quarantine nếu run đã vào pha `PUBLISH`).
- Với Silver, các dòng lỗi của run bị abandon được đánh dấu `status='DEAD', accepted_on_abandon=true` để không bị đếm lại vào ngưỡng.
- **Không cần chạy Full sau abandon:** lượt chạy `incremental` mới sẽ tự đọc tích lũy từ `scn_floor` của checkpoint cũ, nhận luôn bản sửa ở Oracle.

## 4. State JSON hỏng hoặc lệch

```bash
python3 -B tools/dbt/run_dbt.py recover-state --confirm-writer-stopped
```

Chỉ chạy sau khi đã xác minh mọi writer cũ đã dừng. Lệnh đối chiếu `state.json.bak`/`history/*.json` với snapshot Iceberg thật, không tự nhận `main` hiện tại làm checkpoint.

Nếu mất toàn bộ `state.json`, backup và `history/*.json`, operator chủ động khởi tạo lại state và chạy lại luồng Full (lưu trữ nguyên thư mục JSON cũ sang `runs.archived-<uuid>`, không xóa Oracle/Bronze):

```bash
RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
python3 -B tools/dbt/run_dbt.py silver begin \
  --run-id "$RUN_ID" \
  --mode full \
  --batch-id "$BRONZE_BATCH_ID" \
  --replace-checkpoint \
  --reinitialize-state \
  --confirm-writer-stopped
# Sau đó chạy tiếp silver write -> audit -> publish -> commit và gold begin -> write -> audit -> publish -> commit như full-load.md
```

## 5. Reset toàn bộ đầu ra lakehouse

Reset là thao tác xóa toàn bộ bảng Iceberg (Bronze, Silver, Gold, Quarantine, Ops), object trong bucket `lakehouse`, DB `lakehouse_control` và thư mục `tools/dbt/logs/runs/`. Giữ nguyên Oracle `OLIST`, CSV, `.env` và DB Airflow.

```bash
bash operator/reset_lakehouse.sh --dry-run
# Đọc kỹ danh sách đích rồi mới chạy thật khi có xác nhận:
bash operator/reset_lakehouse.sh
```

Sau reset, chạy lại quy trình [full-load.md](full-load.md) (hoặc `bootstrap` rồi trigger DAG `olist_lakehouse_pipeline` với `mode=full`, `confirm=FULL_RESYNC`).
