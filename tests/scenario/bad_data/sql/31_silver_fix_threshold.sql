-- KỊCH BẢN 3 / bước B3 — runbook mục 5.2 kịch bản 2, bước 2: sửa dữ liệu ở Oracle (UPDATE) trước khi abandon run lỗi.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
UPDATE olist.orders SET order_status = 'created' WHERE order_id LIKE 'S3B-T%';
COMMIT;
SELECT 'B3-fix: ' || COUNT(*) || ' đơn S3B-T đã sửa status' AS info FROM olist.orders WHERE order_id LIKE 'S3B-T%' AND order_status = 'created';
EXIT
