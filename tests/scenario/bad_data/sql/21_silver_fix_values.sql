-- KỊCH BẢN 3 / bước B2 — xử lý theo runbook mục 5.2:
--   kịch bản 7  (sửa đúng ở nguồn -> tự RESOLVED): city của S3B-K2, payment_type của S3B-O4-ok.
--   kịch bản 13 (ORPHAN_FK dây chuyền): sửa status của đơn S3B-O2 -> đơn RESOLVED, nhưng item/payment/review con VẪN PENDING
--                (con không được đọc lại) -> bước 22 "chạm" các dòng con.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
UPDATE olist.customers SET customer_city = 'sao paulo' WHERE customer_id = 'S3B-K2-cityblank';
UPDATE olist.order_payments SET payment_type = 'credit_card' WHERE order_id = 'S3B-O4-ok' AND payment_sequential = 1;
UPDATE olist.orders SET order_status = 'created' WHERE order_id = 'S3B-O2-badstatus';
COMMIT;
SELECT 'B2-fix1: sửa city K2, payment O4, status O2' AS info FROM dual;
EXIT
