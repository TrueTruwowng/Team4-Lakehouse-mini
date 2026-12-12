# Hợp đồng nguồn — Olist trong Oracle

CSV chỉ dùng để khởi tạo Oracle. Sau đó, nguồn ingestion nghiệp vụ là **OLIST tại FREEPDB1**; không ingest thêm các CSV đó vào Bronze.

Cách khởi tạo: [Full load, bước 1–3](../runbooks/full-load.md). Code nguồn: [DDL Oracle](../../../tools/oracle/olist_source.sql), [loader](../../../tools/oracle/load_olist.py).

## Tập bảng và mapping

Tám bảng nghiệp vụ dùng tên như bảng dưới; tên vật lý Oracle viết hoa. Cột **in đậm** bắt buộc có giá trị cho bản ghi nguồn/UPSERT. Kiểu dưới đây là mapping khi Spark đọc Oracle; kiểu và giới hạn Oracle chi tiết lấy từ DDL.

| Bảng nguồn / Bronze | Khóa chính logic (PK) | Cột nghiệp vụ, nhóm theo kiểu Spark SQL |
| --- | --- | --- |
| `product_category_name_translation` | `product_category_name` | `STRING`: **`product_category_name`**, `product_category_name_english` |
| `customers` | `customer_id` | `STRING`: **`customer_id`**, **`customer_unique_id`**, **`customer_zip_code_prefix`**, **`customer_city`**, **`customer_state`** |
| `sellers` | `seller_id` | `STRING`: **`seller_id`**, **`seller_zip_code_prefix`**, **`seller_city`**, **`seller_state`** |
| `products` | `product_id` | `STRING`: **`product_id`**, `product_category_name`<br>`BIGINT`: `product_name_lenght`, `product_description_lenght`, `product_photos_qty`, `product_weight_g`, `product_length_cm`, `product_height_cm`, `product_width_cm` |
| `orders` | `order_id` | `STRING`: **`order_id`**, **`customer_id`**, **`order_status`**<br>`TIMESTAMP_NTZ`: **`order_purchase_timestamp`**, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`, **`order_estimated_delivery_date`** |
| `order_items` | `order_id`, `order_item_id` | `STRING`: **`order_id`**, **`product_id`**, **`seller_id`**<br>`BIGINT`: **`order_item_id`**<br>`TIMESTAMP_NTZ`: **`shipping_limit_date`**<br>`DECIMAL(12,2)`: **`price`**, **`freight_value`** |
| `order_payments` | `order_id`, `payment_sequential` | `STRING`: **`order_id`**, **`payment_type`**<br>`BIGINT`: **`payment_sequential`**, **`payment_installments`**<br>`DECIMAL(12,2)`: **`payment_value`** |
| `order_reviews` | `review_id`, `order_id` | `STRING`: **`review_id`**, **`order_id`**, `review_comment_title`, `review_comment_message`<br>`BIGINT`: **`review_score`**<br>`TIMESTAMP_NTZ`: **`review_creation_date`**, `review_answer_timestamp` |

Oracle `VARCHAR2` ánh xạ chuỗi; `NUMBER(10)` ánh xạ `BIGINT` theo hợp đồng hiện có; `NUMBER(12,2)` ánh xạ `DECIMAL(12,2)`; timestamp nghiệp vụ đọc thành `TIMESTAMP_NTZ`.

## Khóa, quan hệ và giá trị

- `customer_id` là khóa customers; `customer_unique_id` nhận diện người mua và được phép lặp.
- Một sản phẩm có thể lặp trong đơn; PK items là `(order_id, order_item_id)`.
- PK payments là `(order_id, payment_sequential)`; installments là thuộc tính số kỳ.
- PK reviews là `(review_id, order_id)`; không dedup theo review_id đơn lẻ.
- FK bắt buộc: orders → customers; items → orders/products/sellers; payments/reviews → orders.
- Products → bảng dịch là quan hệ mềm; thiếu bản dịch không làm mất sản phẩm.
- ID và ZIP giữ chuỗi, gồm số 0 đầu. Tiền giữ Decimal/DECIMAL; thời gian nghiệp vụ giữ giờ nguồn, không tự đổi múi giờ.
- Giữ tên `product_name_lenght` / `product_description_lenght` xuyên suốt nguồn, Bronze và Silver (đúng CĐTN).

## Khởi tạo CSV → Oracle

Loader kiểm file/header, kiểu/giới hạn, PK/FK và checksum CSV trước nạp. Ô chỉ chứa khoảng trắng được chuyển NULL. Bảng đích phải rỗng; loader từ chối nạp chồng và không tự truncate.

DML tám bảng cùng transaction: chỉ commit sau đối soát số dòng, khóa, NULL, min/max và quan hệ; lỗi rollback các insert của lần nạp. Đây là đối soát tổng hợp, không phải so từng ô CSV–Oracle. Oracle DDL tự commit, không thuộc rollback DML của loader.

Số dòng của bộ CSV gốc đã được kiểm tra; dùng để đối chiếu cùng bộ file, không hardcode thành số dòng mọi batch:

| Bảng | Số dòng |
| --- | ---: |
| product_category_name_translation | 71 |
| customers | 99.441 |
| sellers | 3.095 |
| products | 32.951 |
| orders | 99.441 |
| order_items | 112.650 |
| order_payments | 103.886 |
| order_reviews | 99.224 |
| **Tổng** | **550.759** |

Sau khi thêm/sửa/xóa phục vụ lab, trạng thái Oracle có thể khác bảng trên. Giao dịch phải COMMIT trước khi được nhìn thấy ở SCN thích hợp.

## Nhận diện và lịch sử nguồn

Marker `OLIST.INGEST_SOURCE_INSTANCE` được bootstrap Bronze tạo riêng, ngoài tám bảng nghiệp vụ. Pipeline kiểm marker + PDB/schema/profile trước khi nối chuỗi.

Đọc Full tại một SCN; incremental dùng Flashback Versions và trạng thái cuối tại cận trên. Oracle phải còn lịch sử undo. Mục tiêu cấu hình `UNDO_RETENTION=7200` không bảo đảm đọc lại hai giờ dưới mọi tải; thiếu lịch sử phải dừng và xử lý baseline có chủ đích.

Reset/restore/clone Oracle cần quản lý marker và chuỗi xử lý cùng Platform. Không tự đổi marker để vượt kiểm tra nguồn.
