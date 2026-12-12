-- KICH BAN 3 - phan B (DI QUA PIPELINE THAT): chen dong CO Y SAI vao Oracle nguon OLIST, de Bronze -> Silver bat loi. DU LIEU THU.
-- Oracle chan NULL (NOT NULL; '' cung la NULL), zip sai dinh dang (CHECK ^[0-9]{5}$) va state khac 2 ky tu (CHECK LENGTH=2),
-- nen chi 3 loai loi di qua duoc: city blank ' ' (khong NULL), state 'S1' (2 ky tu nhung khong phai chu cai), ngay mua 2099/1999.
-- Ky vong khi Silver chay test hop dong: blank_required=1, location_null_or_blank=1, state_format=1, purchase_out_of_range=2.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.customers WHERE customer_id LIKE 'S3-%';
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20031, 'Dong S3- da co trong OLIST (' || n || '). Khong chen lai.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state) VALUES ('S3-K3-cityblank', 'S3-U3', '01001', ' ',         'SP');
INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state) VALUES ('S3-K4-stateS1',   'S3-U4', '01001', 'sao paulo', 'S1');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3-O1-future', 'S3-K3-cityblank', 'created', TIMESTAMP '2099-01-01 00:00:00', NULL, NULL, NULL, TIMESTAMP '2099-02-01 00:00:00');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3-O2-old',    'S3-K4-stateS1',   'created', TIMESTAMP '1999-12-31 00:00:00', NULL, NULL, NULL, TIMESTAMP '2000-01-31 00:00:00');
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'Da chen 2 customers + 2 orders sai. SCN truoc=&scn_before sau=&scn_after' AS info FROM dual;
SELECT 'customers' t, COUNT(*) n FROM olist.customers UNION ALL SELECT 'orders', COUNT(*) FROM olist.orders;
EXIT
