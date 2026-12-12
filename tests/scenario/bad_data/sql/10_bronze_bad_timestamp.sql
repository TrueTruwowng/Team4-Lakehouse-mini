-- KỊCH BẢN 3 / bước B1 — DỮ LIỆU THỬ CỐ Ý SAI (khóa có tiền tố S3B-). Chèn vào Oracle nguồn OLIST.
-- Lỗi tầng BRONZE: ngày mua năm 1500 (trước lịch Gregory 1582-10-15). Oracle nhận được giá trị này,
-- nhưng Bronze (schema_audit) coi là ngoài miền timestamp của hợp đồng -> BRONZE_SCHEMA_ERROR, batch fail, không ghi Bronze.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders WHERE order_id LIKE 'S3B-%';
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20031, 'Dòng S3B- đã có trong OLIST (' || n || '). Không chèn lại.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
-- Khách hợp lệ dùng chung cho các đơn thử ở các bước sau.
INSERT INTO olist.customers (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state)
  VALUES ('S3B-K1-ok', 'S3B-U1', '01001', 'sao paulo', 'SP');
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-O1-ts1500', 'S3B-K1-ok', 'created', TIMESTAMP '1500-01-01 00:00:00', NULL, NULL, NULL, TIMESTAMP '1500-02-01 00:00:00');
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B1: chèn 1 customer hợp lệ + 1 order ngày 1500. SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
