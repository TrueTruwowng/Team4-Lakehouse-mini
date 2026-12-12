-- *** NAP VAO ORACLE NGUON (OLIST). CHI CHAY KHI DUOC DONG Y. ***
-- Giai doan 0 (dung san): them 10.000 don DANG XU LY (created/approved/invoiced/processing/shipped) cung khach, item, thanh toan va 50 seller + 300 product moi (item cua don seed co the tro toi seller/product moi, nen phai nap truoc item).
-- Sau buoc nay chay pipeline mot lan de cac don nay vao Bronze/Silver/Gold; giai doan chinh se cap nhat TRANG THAI cua chinh cac don nay.
SET ECHO OFF FEEDBACK ON VERIFY OFF SERVEROUTPUT ON
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders o WHERE EXISTS (SELECT 1 FROM olist_test.seed_orders s WHERE s.order_id = o.order_id);
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20001, 'Giai doan 0 da duoc nap (' || n || ' don seed da co trong OLIST). Khong nap lai.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;

INSERT INTO olist.sellers (seller_id, seller_zip_code_prefix, seller_city, seller_state)
  SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state FROM olist_test.new_sellers;
INSERT INTO olist.products (product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm)
  SELECT product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm FROM olist_test.new_products;
INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state)
  SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state FROM olist_test.seed_customers;
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.seed_orders;
INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value FROM olist_test.seed_items;
INSERT INTO olist.order_payments (order_id, payment_sequential, payment_type, payment_installments, payment_value)
  SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value FROM olist_test.seed_payments;
COMMIT;

COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'Giai doan 0 da nap. SCN truoc=&scn_before sau=&scn_after' AS info FROM dual;
@00_row_counts_oracle.sql
EXIT
