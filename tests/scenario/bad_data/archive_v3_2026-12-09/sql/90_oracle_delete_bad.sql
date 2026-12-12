-- Don kich ban 3 phan B: xoa dung cac dong S3- trong OLIST (Bronze se ghi tombstone, Silver bo chung). CHI CHAY KHI DUOC DONG Y.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DELETE FROM olist.orders WHERE order_id LIKE 'S3-%';
DELETE FROM olist.customers WHERE customer_id LIKE 'S3-%';
COMMIT;
SELECT 'customers' t, COUNT(*) n FROM olist.customers UNION ALL SELECT 'orders', COUNT(*) FROM olist.orders;
EXIT
