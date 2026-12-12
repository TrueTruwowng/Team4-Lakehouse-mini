-- KỊCH BẢN 3 / bước B4 — DỮ LIỆU THỬ CỐ Ý SAI (S3B-D...), VƯỢT NGƯỠNG rồi sửa bằng DELETE ở Oracle (D6 + mục 3.3).
-- Chèn 1.200 đơn status 'bad_to_delete' (> sàn 1.000) + 1 đơn sạch 'S3B-D-ok-keep' để đối chứng.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders WHERE order_id LIKE 'S3B-D%';
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20034, 'Bước B4 đã chèn (' || n || '). Không chèn lại.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  SELECT 'S3B-D' || LPAD(LEVEL, 5, '0'), 'S3B-K1-ok', 'bad_to_delete', CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP),
         NULL, NULL, NULL, CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP)
    FROM dual CONNECT BY LEVEL <= 1200;
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-D-ok-keep', 'S3B-K1-ok', 'created', CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP),
          NULL, NULL, NULL, CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP));
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B4: chèn 1200 đơn sai + 1 đơn sạch S3B-D-ok-keep. SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
