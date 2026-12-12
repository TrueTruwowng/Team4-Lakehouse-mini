-- *** XOA DU LIEU THU KHOI ORACLE NGUON (OLIST). Chi chay khi can don dep sau khi thu. ***
-- Xoa theo danh sach ID trong OLIST_TEST (con truoc, cha sau). Luu y: DELETE o nguon se thanh tombstone o Bronze (is_deleted=true) va
-- bien mat khoi Silver/Gold sau lan chay pipeline ke tiep. Cach sach hon: chay lai Full backfill (olist_lakehouse_backfill).
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DELETE FROM olist.order_reviews  WHERE order_id IN (SELECT order_id FROM olist_test.new_orders);
DELETE FROM olist.order_payments WHERE order_id IN (SELECT order_id FROM olist_test.new_orders UNION ALL SELECT order_id FROM olist_test.seed_orders);
DELETE FROM olist.order_items    WHERE order_id IN (SELECT order_id FROM olist_test.new_orders UNION ALL SELECT order_id FROM olist_test.seed_orders);
DELETE FROM olist.orders         WHERE order_id IN (SELECT order_id FROM olist_test.new_orders UNION ALL SELECT order_id FROM olist_test.seed_orders);
DELETE FROM olist.customers      WHERE customer_id IN (SELECT customer_id FROM olist_test.new_customers UNION ALL SELECT customer_id FROM olist_test.seed_customers);
DELETE FROM olist.products       WHERE product_id IN (SELECT product_id FROM olist_test.new_products);
DELETE FROM olist.sellers        WHERE seller_id IN (SELECT seller_id FROM olist_test.new_sellers);
COMMIT;
@00_row_counts_oracle.sql
EXIT
