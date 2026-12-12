-- Kich ban 3 vong 2: bo 2 customer sai (da bi cong preflight cua Silver chan o vong 1), chi giu 2 don ngay mua vo ly voi khach HOP LE.
-- Muc dich: cho qua duoc preflight de test hop dong Silver chay va quy tac moi purchase_out_of_range phai bat 2 don (2099, 1999).
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
DELETE FROM olist.orders    WHERE order_id    LIKE 'S3-%';
DELETE FROM olist.customers WHERE customer_id LIKE 'S3-%';
INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state) VALUES ('S3-K6-valid', 'S3-U6', '01001', 'sao paulo', 'SP');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3-O1-future', 'S3-K6-valid', 'created', TIMESTAMP '2099-01-01 00:00:00', NULL, NULL, NULL, TIMESTAMP '2099-02-01 00:00:00');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3-O2-old', 'S3-K6-valid', 'created', TIMESTAMP '1999-12-31 00:00:00', NULL, NULL, NULL, TIMESTAMP '2000-01-31 00:00:00');
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'Vong 2: con 1 customer hop le + 2 don ngay sai. SCN truoc=&scn_before sau=&scn_after' AS info FROM dual;
SELECT 'customers' t, COUNT(*) n FROM olist.customers UNION ALL SELECT 'orders', COUNT(*) FROM olist.orders;
EXIT
