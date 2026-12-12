-- Dem dong cua 8 bang nguon trong Oracle (chay truoc va sau khi nap du lieu thu). Chay bang user OLIST hoac sysdba.
SELECT 'product_category_name_translation' AS tbl, COUNT(*) AS n FROM olist.product_category_name_translation
UNION ALL SELECT 'customers',      COUNT(*) FROM olist.customers
UNION ALL SELECT 'sellers',        COUNT(*) FROM olist.sellers
UNION ALL SELECT 'products',       COUNT(*) FROM olist.products
UNION ALL SELECT 'orders',         COUNT(*) FROM olist.orders
UNION ALL SELECT 'order_items',    COUNT(*) FROM olist.order_items
UNION ALL SELECT 'order_payments', COUNT(*) FROM olist.order_payments
UNION ALL SELECT 'order_reviews',  COUNT(*) FROM olist.order_reviews
ORDER BY 1;
