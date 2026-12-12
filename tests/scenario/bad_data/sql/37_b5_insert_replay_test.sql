-- KỊCH BẢN 3 / bước B5 — KIỂM CHỨNG AUTO-REPLAY (PENDING ORPHAN_FK) + 2 QUY TẮC DQ MỚI TRÊN ORDERS (Cách A).
-- Chèn 2 đơn mới vi phạm 2 quy tắc nghiệp vụ mới + 2 dòng con order_items hợp lệ:
--   1) S3B-RPL-1: order_status='delivered' nhưng order_delivered_customer_date IS NULL
--        -> orders: REQUIRED_NULL (order_delivered_customer_date_when_delivered, DEAD)
--        -> order_items (S3B-RPL-1, 1): ORPHAN_FK (PENDING, retry_count=0)
--   2) S3B-RPL-2: order_approved_at < order_purchase_timestamp (duyệt trước khi mua)
--        -> orders: INVALID_DATE (order_timestamp_sequence, DEAD)
--        -> order_items (S3B-RPL-2, 1): ORPHAN_FK (PENDING, retry_count=0)
-- Tổng: 2 orders lỗi (<= sàn 100) + 2 order_items lỗi (<= sàn 100) -> dưới ngưỡng policy v3 -> Run 1 vẫn SUCCESS.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM olist.orders WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2');
  IF n > 0 THEN RAISE_APPLICATION_ERROR(-20035, 'Bước B5 đã chèn (' || n || '). Không chèn lại.'); END IF;
END;
/
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
COLUMN p_id NEW_VALUE p_id NOPRINT
COLUMN s_id NEW_VALUE s_id NOPRINT
SELECT product_id p_id, seller_id s_id FROM olist.order_items WHERE ROWNUM = 1;

INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-RPL-1', 'S3B-K1-ok', 'delivered',
          CAST(TRUNC(SYSDATE) - 3 AS TIMESTAMP),
          CAST(TRUNC(SYSDATE) - 3 + (1/24) AS TIMESTAMP),
          CAST(TRUNC(SYSDATE) - 2 AS TIMESTAMP),
          NULL,
          CAST(TRUNC(SYSDATE) + 7 AS TIMESTAMP));

INSERT INTO olist.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
                          order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date)
  VALUES ('S3B-RPL-2', 'S3B-K1-ok', 'approved',
          CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP),
          CAST(TRUNC(SYSDATE) - 2 AS TIMESTAMP),
          NULL,
          NULL,
          CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP));

INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  VALUES ('S3B-RPL-1', 1, '&p_id', '&s_id', CAST(TRUNC(SYSDATE) + 3 AS TIMESTAMP), 120, 15);
INSERT INTO olist.order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  VALUES ('S3B-RPL-2', 1, '&p_id', '&s_id', CAST(TRUNC(SYSDATE) + 3 AS TIMESTAMP), 80, 12);

COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B5: chèn 2 orders lỗi mới (S3B-RPL-1, S3B-RPL-2) + 2 order_items con. SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
