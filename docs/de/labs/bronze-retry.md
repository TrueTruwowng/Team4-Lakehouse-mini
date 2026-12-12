> Tài liệu/kết quả lịch sử trước refactor (Bronze v5 / Silver v2 / Gold v1). Không dùng lệnh hoặc kịch bản DELETE trong file này cho luồng mới. Xem [runbook DE](../README.md) và test DE mới.

# Lab kiểm chứng retry Oracle → Bronze

Các bảng/ảnh ghi kết quả ca đã thực hành. Khi chạy lại, dùng ID/SCN/snapshot/số đếm của máy mình; không nhập ID ghi trong bảng bằng chứng. SQL có chữ DAN_... phải được thay trước khi chạy. Snapshot S0 ở bước 8 phải lấy từ accepted outputs trước lỗi, đúng bảng dịch.

Ngày kiểm chứng: **28/11/2026**. Hợp đồng: **olist-v5-soft-delete**.

Mục tiêu: gây lỗi sau khi Iceberg đã ghi bảng đầu tiên, rồi retry cùng batch để kiểm tra không nhân đôi dữ liệu, giữ nguyên khoảng SCN và chỉ cập nhật watermark khi đủ 8 đầu ra được công bố.

Đây là các bước và kết quả người vận hành đã thực hiện trong phiên hướng dẫn. Các UUID, SCN và snapshot bên dưới thuộc lần chạy này. Khi lặp lại lab, chọn khóa thử chưa tồn tại, lấy các ID mới từ log/control và lấy snapshot S0 từ đầu ra đã công bố trước lần gây lỗi; số dòng được so với trạng thái ban đầu trên máy đó.

## Chuẩn bị

- Đã chạy Full v5 thành công và khởi tạo watermark incremental.
- Oracle, PostgreSQL, MinIO và Trino sẵn sàng; môi trường chạy ingest theo [runbook incremental](../runbooks/incremental.md).
- Terminal ở thư mục gốc dự án, đã kích hoạt venv.
- DBeaver có kết nối riêng tới Oracle OLIST, PostgreSQL database `lakehouse_control` và Trino.
- Thực hiện tuần tự, không chạy job ingest khác hoặc thay đổi nguồn ngoài bản ghi thử trong lúc làm lab.

Bảng thử: `OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION` → `iceberg.bronze_olist.product_category_name_translation`.

| Mốc | Giá trị thực tế |
| --- | --- |
| Khóa thử | `de_retry_lab_01` |
| Payload | `retry_v1` |
| Batch đã công bố trước lab | `3d3bba4a-2163-4245-a71d-cdd4fed59bcb` |
| S0 — watermark trước lab | `6139497` |
| Snapshot bảng thử đã công bố tại S0 | `8563497920736993135` |
| Batch gây lỗi rồi retry | `d9e7d358-eaee-4ab6-915e-4fd49cbf143b` |
| S1 — SCN cố định của batch thử | `6192441` |
| Run R1 — gây lỗi | `3ec33668-7a55-43a0-8955-4bb93d4de52b` |
| Run R2 — retry | `7bc550c2-580e-4252-9501-8160a998c38c` |

## 1. Ghi nhận Oracle trước khi thử

**DBeaver → Oracle:**

```sql
SELECT
    count(*) AS source_rows,
    count(CASE
        WHEN product_category_name = 'de_retry_lab_01' THEN 1
    END) AS retry_key_rows
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION;
```

Đã quan sát: **71 dòng nguồn**, khóa thử chưa tồn tại (**0 dòng**).

![Ảnh 01 — Oracle trước lab](images/retry/01-oracle-before.png)

## 2. Ghi nhận watermark ban đầu

**DBeaver → PostgreSQL → lakehouse_control:**

```sql
SELECT source_profile, current_scn, last_batch_id
FROM ingestion_watermarks
WHERE source_profile = 'olist';
```

Đã quan sát: watermark **6139497**, batch cuối là `3d3bba4a-2163-4245-a71d-cdd4fed59bcb`.

![Ảnh 02 — Watermark trước lab](images/retry/02-watermark-before.png)

## 3. Ghi nhận Bronze ban đầu

**DBeaver → Trino:**

```sql
SELECT
    count(*) AS stored_count,
    count_if(NOT is_deleted) AS live_count,
    count_if(is_deleted) AS deleted_count,
    count_if(product_category_name = 'de_retry_lab_01')
        AS retry_key_rows
FROM iceberg.bronze_olist.product_category_name_translation;
```

Đã quan sát: **72 lưu trữ / 71 hoạt động / 1 xóa mềm**, khóa thử có **0 dòng**. Dòng xóa mềm có sẵn từ ca kiểm chứng trước, nên số dòng lưu trữ Bronze lớn hơn số dòng Oracle.

![Ảnh 03 — Bronze trước lab](images/retry/03-bronze-before.png)

## 4. Thêm một dòng nguồn và commit

**DBeaver → Oracle, phiên writer:**

```sql
INSERT INTO OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION (
    product_category_name,
    product_category_name_english
)
VALUES ('de_retry_lab_01', 'retry_v1');

COMMIT;
```

Kiểm tra bằng phiên Oracle độc lập để xác nhận dữ liệu đã commit:

```sql
SELECT product_category_name, product_category_name_english
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_retry_lab_01';

SELECT count(*) AS source_rows
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION;
```

Đã quan sát: khóa thử có payload **retry_v1**, nguồn tăng lên **72 dòng**.

![Ảnh 04 — Bản ghi Oracle đã commit](images/retry/04-oracle-insert.png)

## 5. Gây lỗi sau khi xử lý bảng đầu tiên

**Terminal Ubuntu:**

```bash
python3 tools/spark/run_ingest.py incremental \
  --test-fail-after-table 1 \
  --one-off
```

Lệnh chủ động tạo lỗi sau bảng đầu tiên để kiểm tra retry. Đã quan sát:

- Batch `d9e7d358-eaee-4ab6-915e-4fd49cbf143b`, run R1.
- Khoảng dữ liệu **(6139497, 6192441]**.
- Bảng dịch danh mục đã đọc 1 dòng delta và ghi trạng thái **73 / 72 / 1**.
- Job kết thúc với **TEST_FAILURE**; `phase_unknown=false`.

![Ảnh 05 — Log lỗi có chủ đích sau bảng đầu tiên](images/retry/05-intentional-failure.png)

## 6. Kiểm tra control sau lỗi

**DBeaver → PostgreSQL → lakehouse_control:**

```sql
SELECT
    b.status AS batch_status,
    r.status AS run_status,
    r.recovery_required,
    b.scn_from,
    b.source_scn,
    (SELECT count(*)
     FROM ingestion_batch_tables a
     WHERE a.batch_id = b.batch_id) AS published_tables,
    (SELECT count(*)
     FROM accepted_ingestion_outputs a
     WHERE a.batch_id = b.batch_id) AS accepted_tables
FROM ingestion_batches b
JOIN ingestion_runs r ON r.batch_id = b.batch_id
WHERE b.batch_id = 'DAN_BATCH_ID_VAO_DAY'
  AND r.run_id = 'DAN_RUN_ID_LOI_VAO_DAY';
```

Đã quan sát: **FAILED / FAILED**, `recovery_required=false`, số đầu ra công bố và được chấp nhận đều **0**. Với lỗi đã xác định này, bước tiếp theo là retry.

![Ảnh 06a — Batch lỗi chưa được công bố](images/retry/06a-failed-batch.png)

Xem từng bảng của lần chạy lỗi:

```sql
SELECT
    table_name,
    status,
    source_count,
    captured_count,
    stored_count,
    live_count,
    deleted_count,
    snapshot_id::text AS snapshot_id
FROM ingestion_run_tables
WHERE run_id = 'DAN_RUN_ID_LOI_VAO_DAY'
ORDER BY table_name;
```

Đã quan sát: bảng dịch có số đếm **73 / 72 / 1** và snapshot `7339112413304871713`; 7 bảng còn lại `PENDING`. Trạng thái cuối của bảng đầu tiên là `FAILED` do trình xử lý lỗi cập nhật lại; snapshot và số đếm vẫn ghi nhận phần đã xử lý.

![Ảnh 06b — Một bảng đã có snapshot, bảy bảng chưa xử lý](images/retry/06b-partial-table-write.png)

## 7. Xác nhận watermark không tiến khi lỗi

**DBeaver → PostgreSQL → lakehouse_control:** chạy lại SQL ở bước 2.

Đã quan sát: watermark vẫn **6139497**, batch cuối vẫn là batch trước lab.

![Ảnh 07 — Watermark giữ nguyên sau lỗi](images/retry/07-watermark-after-failure.png)

## 8. Phân biệt latest và snapshot đã công bố

**DBeaver → Trino:**

```sql
SELECT
    'LATEST' AS read_scope,
    count(*) AS retry_key_rows,
    count_if(NOT is_deleted) AS live_key_rows,
    max(product_category_name_english) AS value_found
FROM iceberg.bronze_olist.product_category_name_translation
WHERE product_category_name = 'de_retry_lab_01'

UNION ALL

SELECT
    'PUBLISHED_S0' AS read_scope,
    count(*) AS retry_key_rows,
    count_if(NOT is_deleted) AS live_key_rows,
    max(product_category_name_english) AS value_found
FROM iceberg.bronze_olist.product_category_name_translation
FOR VERSION AS OF DAN_SNAPSHOT_ID_S0_CUA_BANG_DICH
WHERE product_category_name = 'de_retry_lab_01'

ORDER BY read_scope;
```

| Phạm vi | Số dòng khóa thử | Dòng hoạt động | Payload |
| --- | ---: | ---: | --- |
| LATEST | 1 | 1 | retry_v1 |
| PUBLISHED_S0 | 0 | 0 | NULL |

Đã quan sát đúng bảng trên. Iceberg đã ghi một bảng trong lần lỗi, nhưng bộ đầu ra được công bố trước đó vẫn đọc trạng thái S0. Tầng sau cần dùng snapshot đã công bố để tránh đọc batch còn dở.

![Ảnh 08 — Latest có phần ghi chưa công bố](images/retry/08-latest-versus-published.png)

## 9. Retry chính batch lỗi

**Terminal Ubuntu:**

```bash
read -r -p "batch_id lỗi vừa ghi nhận trên máy mình: " RETRY_BATCH_ID
python3 tools/spark/run_ingest.py retry \
  --batch-id "$RETRY_BATCH_ID" \
  --one-off
```

Đã quan sát trong ảnh: batch giữ nguyên khoảng **(6139497, 6192441]**, có run R2 mới; bảng dịch vẫn **73 / 72 / 1**. Người vận hành xác nhận đã thấy `batch_succeeded`. Ảnh 09 chỉ chụp log bảng dịch; thành công toàn batch được kiểm chứng trực tiếp bằng SQL ở bước 11–12.

Retry có thể tạo snapshot mới; không yêu cầu snapshot đầu ra giống lần R1.

![Ảnh 09 — Log bảng dịch trong lần retry](images/retry/09-retry-table-log.png)

## 10. Xác nhận không nhân đôi dữ liệu

**DBeaver → Trino:**

```sql
SELECT
    count(*) AS stored_count,
    count_if(NOT is_deleted) AS live_count,
    count_if(is_deleted) AS deleted_count,
    count_if(product_category_name = 'de_retry_lab_01')
        AS retry_key_rows,
    count(*) - count(DISTINCT product_category_name)
        AS duplicate_key_rows
FROM iceberg.bronze_olist.product_category_name_translation;
```

| stored_count | live_count | deleted_count | retry_key_rows | duplicate_key_rows |
| ---: | ---: | ---: | ---: | ---: |
| 73 | 72 | 1 | 1 | 0 |

Đã quan sát đúng kết quả: **73 = 72 + 1**; khóa thử chỉ có một dòng, không có khóa trùng trong bảng.

![Ảnh 10 — Retry không nhân đôi bảng dịch](images/retry/10-no-duplicate.png)

## 11. Kiểm tra lịch sử hai lần chạy

**DBeaver → PostgreSQL → lakehouse_control:**

```sql
SELECT
    r.run_id,
    r.status AS run_status,
    b.status AS batch_status,
    b.scn_from,
    b.source_scn
FROM ingestion_runs r
JOIN ingestion_batches b ON b.batch_id = r.batch_id
WHERE b.batch_id = 'DAN_BATCH_ID_VAO_DAY'
ORDER BY r.started_at;
```

| Run | run_status | batch_status | scn_from | source_scn |
| --- | --- | --- | ---: | ---: |
| R1 | FAILED | SUCCEEDED | 6139497 | 6192441 |
| R2 | SUCCEEDED | SUCCEEDED | 6139497 | 6192441 |

Đã quan sát hai `run_id` khác nhau. Batch hiện tại thành công, còn lịch sử run lỗi được giữ nguyên.

![Ảnh 11 — Một batch, hai lần chạy, cùng khoảng SCN](images/retry/11-run-history.png)

## 12. Kiểm tra công bố 8 đầu ra và tiến watermark

**DBeaver → PostgreSQL → lakehouse_control:**

```sql
SELECT
    (
        SELECT count(*)
        FROM ingestion_batch_tables a
        WHERE a.batch_id = w.last_batch_id
    ) AS published_tables,
    (
        SELECT count(*)
        FROM accepted_ingestion_outputs a
        WHERE a.batch_id = w.last_batch_id
    ) AS accepted_tables,
    w.current_scn,
    w.last_batch_id
FROM ingestion_watermarks w
WHERE w.source_profile = 'olist';
```

Đã quan sát:

| published_tables | accepted_tables | current_scn | last_batch_id |
| ---: | ---: | ---: | --- |
| 8 | 8 | 6192441 | d9e7d358-eaee-4ab6-915e-4fd49cbf143b |

![Ảnh 12 — Công bố đủ bảng và cập nhật watermark](images/retry/12-published-watermark.png)

## Kết luận theo bằng chứng

| Cơ chế | Kết quả đã quan sát |
| --- | --- |
| Retry cùng đầu vào | Giữ batch và khoảng SCN; tạo run mới |
| Giữ lịch sử lỗi | R1 FAILED, R2 SUCCEEDED |
| Không công bố batch dở | Sau lỗi có snapshot bảng đầu tiên nhưng 0 đầu ra công bố; watermark giữ S0 |
| Đọc trạng thái đã công bố | Snapshot S0 không chứa khóa thử dù latest đã có |
| Không nhân đôi | Bảng dịch giữ 73 dòng, khóa thử đúng 1 dòng, số khóa trùng 0 |
| Đối soát số đếm | 73 lưu trữ = 72 hoạt động + 1 xóa mềm |
| Hoàn tất batch | Công bố đủ 8 đầu ra; watermark tiến lên S1 |

Case retry cơ bản này **đạt**. Phép kiểm tra số dòng và khóa trùng bằng SQL được thực hiện trực tiếp trên bảng dịch danh mục; 8 đầu ra toàn batch đã được công bố. Kết quả không mở rộng thành kết luận đã kiểm chứng mọi dạng sự cố.

Việc công bố nhất quán nằm ở giao dịch PostgreSQL quản lý 8 tham chiếu và watermark; Iceberg vẫn commit riêng từng bảng. Ca này không chạy reset, xóa nguồn hoặc dọn dữ liệu thử sau khi hoàn tất.
