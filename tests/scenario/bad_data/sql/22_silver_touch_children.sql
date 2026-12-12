-- KỊCH BẢN 3 / bước B2 — runbook mục 5.2 kịch bản 12 (b): UPDATE "chạm" các dòng con ORPHAN_FK của đơn S3B-O2
-- (gán lại một cột bằng chính giá trị cũ) để Bronze đọc lại chúng; đơn cha đã hợp lệ nên Silver chấp nhận -> RESOLVED.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
UPDATE olist.order_items    SET price = price               WHERE order_id = 'S3B-O2-badstatus';
UPDATE olist.order_payments SET payment_value = payment_value WHERE order_id = 'S3B-O2-badstatus';
UPDATE olist.order_reviews  SET review_score = review_score  WHERE order_id = 'S3B-O2-badstatus';
COMMIT;
SELECT 'B2-fix2: chạm item/payment/review của S3B-O2' AS info FROM dual;
EXIT
