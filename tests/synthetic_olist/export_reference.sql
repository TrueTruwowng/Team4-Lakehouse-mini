-- Xuất dữ liệu tham chiếu (chỉ ĐỌC) từ schema OLIST để generate_olist_days.py dùng lại:
-- người mua có sẵn, địa chỉ seller có sẵn, cặp sản phẩm–seller kèm giá, sản phẩm mẫu theo danh mục, danh mục.
-- Mọi zip/city/state của dữ liệu thử đều chép từ đây → không tạo mã địa lý mới.
-- Mỗi khối in ra một dòng đánh dấu "#TABLE <tên>" rồi CSV (có header); thứ tự ORDER BY cố định để kết quả tái lập được.
SET MARKUP CSV ON QUOTE ON
SET FEEDBACK OFF HEADING ON PAGESIZE 0 TRIMSPOOL ON TERMOUT ON VERIFY OFF ECHO OFF
SET PAGESIZE 50000
ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,';

PROMPT #TABLE persons
SELECT customer_unique_id, customer_zip_code_prefix AS zip, customer_city AS city, customer_state AS state
  FROM (SELECT c.*, ROW_NUMBER() OVER (PARTITION BY customer_unique_id ORDER BY customer_id) rn
          FROM olist.customers c)
 WHERE rn = 1
 ORDER BY customer_unique_id;

PROMPT #TABLE seller_addresses
SELECT seller_zip_code_prefix AS zip, seller_city AS city, seller_state AS state
  FROM olist.sellers
 ORDER BY seller_id;

PROMPT #TABLE pairs
SELECT i.product_id, i.seller_id, p.product_category_name AS category,
       TO_CHAR(ROUND(MEDIAN(i.price), 2), 'FM9999999990.00')         AS price,
       TO_CHAR(ROUND(MEDIAN(i.freight_value), 2), 'FM9999999990.00') AS freight
  FROM olist.order_items i
  JOIN olist.products p ON p.product_id = i.product_id
 WHERE p.product_category_name IN (SELECT product_category_name FROM olist.product_category_name_translation)
 GROUP BY i.product_id, i.seller_id, p.product_category_name
 ORDER BY i.product_id, i.seller_id;

PROMPT #TABLE product_templates
SELECT product_category_name AS category, product_name_lenght, product_description_lenght, product_photos_qty,
       product_weight_g, product_length_cm, product_height_cm, product_width_cm
  FROM olist.products
 WHERE product_category_name IN (SELECT product_category_name FROM olist.product_category_name_translation)
   AND product_name_lenght IS NOT NULL AND product_description_lenght IS NOT NULL AND product_photos_qty IS NOT NULL
   AND product_weight_g IS NOT NULL AND product_length_cm IS NOT NULL
   AND product_height_cm IS NOT NULL AND product_width_cm IS NOT NULL
 ORDER BY product_id;

PROMPT #TABLE guard
SELECT COUNT(*) AS synthetic_orders_already_loaded
  FROM olist.orders
 WHERE order_purchase_timestamp >= TIMESTAMP '2026-11-25 00:00:00';

EXIT
