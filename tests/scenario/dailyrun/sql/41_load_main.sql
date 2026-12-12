-- *** NAP VAO ORACLE NGUON (OLIST). CHI CHAY KHI DUOC DONG Y. ***
-- Giai doan chinh, MOT transaction: 190.000 don MOI (+ khach, item, thanh toan, review; 50 seller/300 product moi da nap o giai doan 0)
-- va CAP NHAT TRANG THAI 10.000 don seed (don dang xu ly -> buoc ke tiep). Tong 200.000 dong o bang orders.
SET ECHO OFF FEEDBACK ON VERIFY OFF SERVEROUTPUT ON
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE n NUMBER; m NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders o WHERE EXISTS (SELECT 1 FROM olist_test.new_orders s WHERE s.order_id = o.order_id);
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20002, 'Giai doan chinh da duoc nap (' || n || ' don moi da co trong OLIST). Khong nap lai.'); END IF;
  -- Bat buoc da nap giai doan 0 (don seed phai ton tai truoc de cap nhat), va chua bi doi trang thai.
  SELECT COUNT(*) INTO m FROM olist.orders o JOIN olist_test.seed_orders s ON s.order_id = o.order_id AND s.order_status = o.order_status;
  IF m <> 10000 THEN RAISE_APPLICATION_ERROR(-20003, 'Can giai doan 0 truoc: chi thay ' || m || '/10000 don seed o trang thai ban dau.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;

INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state)
  SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state FROM olist_test.new_customers;
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.new_orders;
INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value FROM olist_test.new_items;
INSERT INTO olist.order_payments (order_id, payment_sequential, payment_type, payment_installments, payment_value)
  SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value FROM olist_test.new_payments;
INSERT INTO olist.order_reviews (review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp)
  SELECT review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp FROM olist_test.new_reviews;

-- Cap nhat trang thai (chi cac cot trang thai va moc thoi gian di kem)
MERGE INTO olist.orders o USING olist_test.upd_orders u ON (o.order_id = u.order_id)
WHEN MATCHED THEN UPDATE SET o.order_status = u.order_status, o.order_approved_at = u.order_approved_at,
                             o.order_delivered_carrier_date = u.order_delivered_carrier_date,
                             o.order_delivered_customer_date = u.order_delivered_customer_date;
COMMIT;

COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'Giai doan chinh da nap. SCN truoc=&scn_before sau=&scn_after' AS info FROM dual;
@00_row_counts_oracle.sql
EXIT
