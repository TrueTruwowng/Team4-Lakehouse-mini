-- KỊCH BẢN 3 / bước B1 — sửa nguồn theo runbook mục 5.2 kịch bản 15: UPDATE ngày về giá trị hợp lệ ở Oracle.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
UPDATE olist.orders
   SET order_purchase_timestamp = CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP),
       order_estimated_delivery_date = CAST(TRUNC(SYSDATE) + 10 AS TIMESTAMP)
 WHERE order_id = 'S3B-O1-ts1500';
COMMIT;
SELECT order_id, order_status, order_purchase_timestamp, order_estimated_delivery_date FROM olist.orders WHERE order_id = 'S3B-O1-ts1500';
EXIT
