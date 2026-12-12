> Tài liệu/kết quả lịch sử trước refactor (Bronze v5 / Silver v2 / Gold v1). Không dùng lệnh hoặc kịch bản DELETE trong file này cho luồng mới. Xem [runbook DE](../README.md) và test DE mới.

# Lab kiểm chứng thêm, sửa, xóa và trùng khóa Oracle → Bronze

Hợp đồng: **olist-v5-soft-delete**. Đây là hướng dẫn thực hành; kết quả dưới đây là **kỳ vọng**, ảnh và kết quả thực tế sẽ bổ sung sau.

Mục tiêu: kiểm tra một khóa được thêm mới, cập nhật tại chỗ và xóa mềm ở Bronze; xác nhận Oracle chặn INSERT trùng khóa và Bronze không có khóa trùng.

## 1. Chuẩn bị và thứ tự thực hiện

- Đã chạy Full v5 thành công, khởi tạo watermark và có đủ dịch vụ theo [runbook incremental](../runbooks/incremental.md).
- Terminal ở thư mục gốc dự án, đã kích hoạt venv.
- DBeaver có kết nối Oracle OLIST, PostgreSQL database `lakehouse_control` và Trino.
- Thực hiện từng khối SQL; DML Oracle phải COMMIT rồi mới chạy ingest. Không chạy toàn bộ bài thành một script.
- Làm tuần tự, không chạy job ingest khác hoặc thay đổi các dòng nguồn khác trong lúc kiểm chứng.

| Nội dung | Giá trị dùng trong lab |
| --- | --- |
| Oracle | `OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION` |
| Bronze | `iceberg.bronze_olist.product_category_name_translation` |
| Khóa thử mới | `de_crud_lab_01` |
| Payload khi thêm | `crud_v1` |
| Payload sau sửa | `crud_v2` |

**Thứ tự: chuẩn bị → thêm → sửa → thử trùng khóa → xóa.** Kiểm tra trùng khóa trước xóa để khóa vẫn tồn tại ở Oracle.

## 2. Ghi nhận trạng thái trước lab

**DBeaver → Oracle:**

```sql
SELECT
    count(*) AS source_rows,
    count(CASE
        WHEN product_category_name = 'de_crud_lab_01' THEN 1
    END) AS lab_key_rows
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION;
```

**DBeaver → Trino:**

```sql
SELECT
    count(*) AS stored_count,
    count_if(NOT is_deleted) AS live_count,
    count_if(is_deleted) AS deleted_count,
    count_if(product_category_name = 'de_crud_lab_01')
        AS lab_key_rows,
    count(*) - count(DISTINCT product_category_name)
        AS duplicate_key_rows
FROM iceberg.bronze_olist.product_category_name_translation;
```

Chỉ bắt đầu khi khóa thử có **0 dòng ở cả Oracle và Bronze**, kể cả tombstone. Nếu đã tồn tại, chọn khóa khác chưa dùng và thay thống nhất trong toàn bộ bài; không xóa dữ liệu cũ để làm lại lab.

Ghi lại số dòng Oracle là **N0**; số dòng Bronze lưu trữ / hoạt động / xóa mềm là **T0 / L0 / D0**. Đây là số đo trên máy đang chạy, không lấy số đếm từ bài retry làm mặc định.

**DBeaver → PostgreSQL → lakehouse_control:**

```sql
SELECT source_profile, current_scn, last_batch_id
FROM ingestion_watermarks
WHERE source_profile = 'olist';
```

Ghi lại watermark và batch cuối trước lab.

> **Ảnh C01 — Chờ bổ sung:** kết quả Oracle, số đếm Bronze và watermark ban đầu.

## 3. Bộ SQL kiểm tra sau mỗi lần ingest

Sau khi thêm, sửa hoặc xóa và chạy job, dùng lại các câu SQL trong mục này.

**A. DBeaver → Trino — xem khóa thử:**

```sql
SELECT
    product_category_name,
    product_category_name_english,
    is_deleted,
    _batch_id,
    _source_scn
FROM iceberg.bronze_olist.product_category_name_translation
WHERE product_category_name = 'de_crud_lab_01';
```

Chạy lại câu SQL số đếm Bronze ở mục 2. Luôn cần:

- `stored_count = live_count + deleted_count`.
- `duplicate_key_rows = 0`.
- Khóa thử có đúng **1 dòng lưu trữ** sau khi đã thêm, kể cả sau xóa mềm.

**B. DBeaver → PostgreSQL → lakehouse_control — kiểm tra công bố batch:**

```sql
SELECT
    b.batch_id,
    b.status AS batch_status,
    b.source_scn,
    w.current_scn,
    (
        SELECT count(*)
        FROM accepted_ingestion_outputs a
        WHERE a.batch_id = b.batch_id
    ) AS accepted_tables
FROM ingestion_watermarks w
JOIN ingestion_batches b ON b.batch_id = w.last_batch_id
WHERE w.source_profile = 'olist';
```

Kỳ vọng: batch có trạng thái **SUCCEEDED**, **8** đầu ra được chấp nhận và `current_scn = source_scn`. Đối chiếu `batch_id` với log của lần vừa chạy.

Với khóa thử vừa thay đổi, `_batch_id` và `_source_scn` trên Bronze phải khớp batch và SCN đó. Nếu job lỗi, dừng tại bước hiện tại và xử lý batch lỗi theo [lab retry](bronze-retry.md).

Trong lab này không có writer khác và chỉ truy vấn latest sau khi job thành công. Khi cần đọc đúng một batch, lấy `snapshot_id` từ `accepted_ingestion_outputs` rồi truy vấn snapshot theo runbook.

## 4. Thêm bản ghi mới

**Bước 1 — DBeaver → Oracle:**

```sql
INSERT INTO OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION (
    product_category_name,
    product_category_name_english
)
VALUES ('de_crud_lab_01', 'crud_v1');

COMMIT;

SELECT product_category_name, product_category_name_english
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_crud_lab_01';
```

Kỳ vọng: INSERT tác động **1 dòng**, truy vấn trả về `crud_v1`. Có thể dùng phiên Oracle độc lập để xác nhận COMMIT.

**Bước 2 — Terminal Ubuntu:**

```bash
python3 tools/spark/run_ingest.py incremental --one-off
```

Chờ `batch_succeeded`; ghi lại `batch_id` của lần thêm.

**Bước 3 — Chạy bộ kiểm tra ở mục 3.**

| Nội dung | Kỳ vọng |
| --- | --- |
| Oracle | Có 1 dòng khóa thử; tổng nguồn N0 + 1 |
| Bronze | Có 1 dòng khóa thử, payload crud_v1, is_deleted = false |
| Số đếm Bronze | T0 + 1 / L0 + 1 / D0 |
| Control | Đúng batch vừa chạy, SUCCEEDED, đủ 8 đầu ra |

**Giá trị kiểm chứng:** thêm một khóa mới vào Bronze, có metadata truy về batch và không tạo dòng trùng.

> **Ảnh C02 — Chờ bổ sung:** dòng Oracle sau COMMIT, log thành công và kết quả Bronze/control sau thêm.

## 5. Sửa bản ghi đã có

**Bước 1 — DBeaver → Oracle:**

```sql
UPDATE OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
SET product_category_name_english = 'crud_v2'
WHERE product_category_name = 'de_crud_lab_01';

COMMIT;

SELECT product_category_name, product_category_name_english
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_crud_lab_01';
```

Kỳ vọng: UPDATE tác động **1 dòng**, payload thành `crud_v2`.

**Bước 2 — Terminal Ubuntu:** chạy lại:

```bash
python3 tools/spark/run_ingest.py incremental --one-off
```

Chờ `batch_succeeded`; ghi lại `batch_id` của lần sửa.

**Bước 3 — Chạy bộ kiểm tra ở mục 3.**

| Nội dung | Kỳ vọng |
| --- | --- |
| Oracle | Vẫn 1 dòng khóa thử, payload crud_v2 |
| Bronze | Vẫn 1 dòng khóa thử, payload crud_v2, is_deleted = false |
| Số đếm Bronze | Giữ T0 + 1 / L0 + 1 / D0 |
| Metadata dòng thử | Đổi sang batch và SCN của lần sửa |

**Giá trị kiểm chứng:** cập nhật theo khóa thay vì append thêm một dòng mang cùng khóa.

> **Ảnh C03 — Chờ bổ sung:** dòng nguồn đã sửa, log thành công và kết quả Bronze/control sau sửa.

## 6. Thử INSERT trùng khóa

Bước này thực hiện sau sửa, khi khóa thử vẫn tồn tại. Mục tiêu là kiểm tra ràng buộc PK của **Oracle**.

**Bước 1 — DBeaver → Oracle:** chạy riêng lệnh:

```sql
INSERT INTO OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION (
    product_category_name,
    product_category_name_english
)
VALUES ('de_crud_lab_01', 'must_not_replace');
```

Kỳ vọng: Oracle trả lỗi **ORA-00001** do vi phạm ràng buộc duy nhất. Chụp thông báo lỗi.

**Bước 2 — Sau khi thấy lỗi, chạy riêng:**

```sql
ROLLBACK;

SELECT product_category_name, product_category_name_english
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_crud_lab_01';
```

Các bước trước đã COMMIT; ROLLBACK ở đây kết thúc phiên thử lỗi. Kỳ vọng: nguồn vẫn chỉ có **1 dòng**, giá trị giữ `crud_v2`.

**Bước 3 — DBeaver → Trino:** chạy truy vấn khóa thử ở mục 3 và truy vấn số đếm ở mục 2.

Kỳ vọng: Bronze giữ `crud_v2`, `is_deleted=false`, khóa thử có 1 dòng và toàn bảng có `duplicate_key_rows=0`. Số đếm giữ nguyên so với sau sửa.

Không cần chạy ingest cho câu INSERT bị từ chối vì không có thay đổi mới được COMMIT.

**Phân biệt kết quả:**

- `ORA-00001` chứng minh **Oracle chặn khóa trùng tại nguồn**.
- Kiểm tra sau cập nhật và [lab retry](bronze-retry.md) chứng minh các tình huống tương ứng không nhân đôi dòng Bronze.
- Iceberg không tự áp đặt PK nghiệp vụ; job ingest có bước kiểm tra khóa. Ca Oracle này không phải phép thử đưa dữ liệu trùng vào Spark để kiểm tra nhánh từ chối của job.

> **Ảnh C04 — Chờ bổ sung:** lỗi ORA-00001 và giá trị nguồn/Bronze vẫn giữ crud_v2 sau thử lỗi.

## 7. Xóa bản ghi nguồn, kiểm tra tombstone Bronze

**Bước 1 — DBeaver → Oracle:**

```sql
DELETE FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_crud_lab_01';

COMMIT;

SELECT count(*) AS lab_key_rows
FROM OLIST.PRODUCT_CATEGORY_NAME_TRANSLATION
WHERE product_category_name = 'de_crud_lab_01';
```

Kỳ vọng: DELETE tác động **1 dòng**, truy vấn sau COMMIT trả **0**.

**Bước 2 — Terminal Ubuntu:**

```bash
python3 tools/spark/run_ingest.py incremental --one-off
```

Chờ `batch_succeeded`; ghi lại `batch_id` của lần xóa.

**Bước 3 — Chạy bộ kiểm tra ở mục 3.**

| Nội dung | Kỳ vọng |
| --- | --- |
| Oracle | Không còn khóa thử; tổng nguồn trở về N0 |
| Bronze | Vẫn có 1 dòng khóa thử |
| Payload Bronze | Giữ crud_v2 |
| Cờ Bronze | is_deleted = true |
| Số đếm Bronze | T0 + 1 / L0 / D0 + 1 |
| Metadata dòng thử | Batch và SCN của lần xóa |
| Control | Đúng batch vừa chạy, SUCCEEDED, đủ 8 đầu ra |

Có thể xem tập dữ liệu đang hoạt động bằng Trino:

```sql
SELECT count(*) AS live_lab_key_rows
FROM iceberg.bronze_olist.product_category_name_translation
WHERE product_category_name = 'de_crud_lab_01'
  AND NOT is_deleted;
```

Kỳ vọng: **0**. Dòng vẫn lưu trong Bronze để thể hiện xóa mềm, nhưng đã bị loại khỏi tập live.

**Giá trị kiểm chứng:** xóa nguồn tạo tombstone, giữ payload cũ và cập nhật metadata để tầng sau nhận biết.

> **Ảnh C05 — Chờ bổ sung:** Oracle không còn khóa thử, log thành công, tombstone Bronze và số đếm sau xóa.

## 8. Bảng ghi nhận kết quả

| Ca | Tiêu chí đạt | Kết quả thực tế | Ảnh |
| --- | --- | --- | --- |
| Thêm | Một dòng mới, crud_v1, is_deleted=false | Chờ bổ sung | C02 |
| Sửa | Cùng khóa, một dòng, crud_v2, không tăng số dòng | Chờ bổ sung | C03 |
| Trùng khóa nguồn | ORA-00001; không ghi đè crud_v2 | Chờ bổ sung | C04 |
| Xóa | Oracle hết dòng; Bronze giữ crud_v2 và is_deleted=true | Chờ bổ sung | C05 |
| Đối soát | stored = live + deleted; không có khóa trùng | Chờ bổ sung | C02–C05 |
| Công bố batch | Mỗi lần ingest thành công có 8 đầu ra, watermark đúng SCN | Chờ bổ sung | C02, C03, C05 |

Khi bổ sung ảnh, đặt file trong `images/crud/` cạnh bài lab và thay các dòng “Chờ bổ sung” bằng kết quả quan sát được. Mỗi mốc có thể gồm nhiều ảnh để thấy rõ Oracle, terminal và Bronze/control.

Kết thúc lab sẽ còn một tombstone của khóa thử trong Bronze. Bài này không yêu cầu reset hoặc purge dữ liệu.
