-- KỊCH BẢN 3 / bước B2 — DỮ LIỆU THỬ CỐ Ý SAI (S3B-), DƯỚI NGƯỠNG. Các lỗi này Oracle không chặn được nên lọt vào Bronze;
-- Silver phải cách ly từng dòng, run vẫn SUCCESS, Gold không có các khóa này.
-- Kỳ vọng quarantine (10 dòng):
--   customers      S3B-K2-cityblank  REQUIRED_NULL        (city chỉ có khoảng trắng)
--   customers      S3B-K3-stateS1    INVALID_FORMAT       (state 'S1')
--   sellers        S3B-S1-stateX9    INVALID_FORMAT       (state 'X9')
--   orders         S3B-O2-badstatus  INVALID_ORDER_STATUS (status 'lost_in_space')
--   orders         S3B-O3-future     INVALID_DATE         (ngày mua 2099)
--   order_items    S3B-O2-badstatus  ORPHAN_FK            (đơn cha bị cách ly -> dây chuyền)
--   order_payments S3B-O2-badstatus  ORPHAN_FK
--   order_payments S3B-O4-ok         INVALID_PAYMENT_TYPE ('bitcoin')
--   order_reviews  S3B-R2            ORPHAN_FK
--   order_reviews  S3B-R4-future     INVALID_DATE         (ngày tạo review 2099)
-- Đơn S3B-O4-ok và item của nó hợp lệ -> lên Silver/Gold bình thường.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders WHERE order_id IN ('S3B-O2-badstatus', 'S3B-O3-future', 'S3B-O4-ok');
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20032, 'Bước B2 đã chèn (' || n || '). Không chèn lại.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
COLUMN p_id NEW_VALUE p_id NOPRINT
COLUMN s_id NEW_VALUE s_id NOPRINT
SELECT product_id p_id, seller_id s_id FROM olist.order_items WHERE ROWNUM = 1;

INSERT INTO olist.customers VALUES ('S3B-K2-cityblank', 'S3B-U2', '01001', ' ', 'SP');
INSERT INTO olist.customers VALUES ('S3B-K3-stateS1', 'S3B-U3', '01001', 'sao paulo', 'S1');
INSERT INTO olist.sellers (seller_id, seller_zip_code_prefix, seller_city, seller_state) VALUES ('S3B-S1-stateX9', '01001', 'sao paulo', 'X9');

INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-O2-badstatus', 'S3B-K1-ok', 'lost_in_space', CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP), NULL, NULL, NULL, CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP));
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-O3-future', 'S3B-K1-ok', 'created', TIMESTAMP '2099-01-01 00:00:00', NULL, NULL, NULL, TIMESTAMP '2099-02-01 00:00:00');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-O4-ok', 'S3B-K1-ok', 'created', CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP), NULL, NULL, NULL, CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP));

INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  VALUES ('S3B-O2-badstatus', 1, '&p_id', '&s_id', CAST(TRUNC(SYSDATE) + 3 AS TIMESTAMP), 100, 10);
INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  VALUES ('S3B-O4-ok', 1, '&p_id', '&s_id', CAST(TRUNC(SYSDATE) + 3 AS TIMESTAMP), 50, 5);
INSERT INTO olist.order_payments (order_id, payment_sequential, payment_type, payment_installments, payment_value)
  VALUES ('S3B-O2-badstatus', 1, 'credit_card', 1, 110);
INSERT INTO olist.order_payments (order_id, payment_sequential, payment_type, payment_installments, payment_value)
  VALUES ('S3B-O4-ok', 1, 'bitcoin', 1, 55);
INSERT INTO olist.order_reviews (review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp)
  VALUES ('S3B-R2', 'S3B-O2-badstatus', 5, NULL, NULL, CAST(TRUNC(SYSDATE) AS TIMESTAMP), NULL);
INSERT INTO olist.order_reviews (review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp)
  VALUES ('S3B-R4-future', 'S3B-O4-ok', 4, NULL, NULL, TIMESTAMP '2099-01-01 00:00:00', NULL);
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B2: chèn 2 customers + 1 seller + 3 orders + 2 items + 2 payments + 2 reviews. SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
