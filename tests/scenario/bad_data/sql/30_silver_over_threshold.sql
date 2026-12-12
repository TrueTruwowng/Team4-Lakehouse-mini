-- KỊCH BẢN 3 / bước B3 — DỮ LIỆU THỬ CỐ Ý SAI (S3B-T...), VƯỢT NGƯỠNG: 1.500 đơn status 'lost_in_space' trong một batch.
-- Ngưỡng bảng fact orders: dừng khi rejected > 1000 VÀ rejected > 3% đầu vào (quality_policy.json).
-- Kỳ vọng: audit orders fail (THRESHOLD), KHÔNG bảng nào publish, main Silver/Gold giữ nguyên, run FAILED.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders WHERE order_id LIKE 'S3B-T%';
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20033, 'Bước B3 đã chèn (' || n || '). Không chèn lại.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  SELECT 'S3B-T' || LPAD(LEVEL, 5, '0'), 'S3B-K1-ok', 'lost_in_space', CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP),
         NULL, NULL, NULL, CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP)
    FROM dual CONNECT BY LEVEL <= 1500;
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B3: chèn 1500 đơn status sai. SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
