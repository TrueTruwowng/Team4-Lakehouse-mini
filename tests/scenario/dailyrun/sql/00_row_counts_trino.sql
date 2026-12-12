-- Đếm dòng Bronze / Silver / Gold trên Trino (pipeline v4, 10/12/2026). Đối chiếu với 00_row_counts_oracle.sql.
-- Bronze v6 chỉ upsert (không tombstone); Silver đọc thẳng bảng; Gold: dim_* / fct_*.
SELECT 'bronze' AS layer, 'product_category_name_translation' AS tbl, count(*) AS n FROM iceberg.bronze_olist.product_category_name_translation
UNION ALL SELECT 'bronze','customers',      count(*) FROM iceberg.bronze_olist.customers
UNION ALL SELECT 'bronze','sellers',        count(*) FROM iceberg.bronze_olist.sellers
UNION ALL SELECT 'bronze','products',       count(*) FROM iceberg.bronze_olist.products
UNION ALL SELECT 'bronze','orders',         count(*) FROM iceberg.bronze_olist.orders
UNION ALL SELECT 'bronze','order_items',    count(*) FROM iceberg.bronze_olist.order_items
UNION ALL SELECT 'bronze','order_payments', count(*) FROM iceberg.bronze_olist.order_payments
UNION ALL SELECT 'bronze','order_reviews',  count(*) FROM iceberg.bronze_olist.order_reviews
UNION ALL SELECT 'silver','product_category_name_translation', count(*) FROM iceberg.silver.product_category_name_translation
UNION ALL SELECT 'silver','customers',      count(*) FROM iceberg.silver.customers
UNION ALL SELECT 'silver','sellers',        count(*) FROM iceberg.silver.sellers
UNION ALL SELECT 'silver','products',       count(*) FROM iceberg.silver.products
UNION ALL SELECT 'silver','orders',         count(*) FROM iceberg.silver.orders
UNION ALL SELECT 'silver','order_items',    count(*) FROM iceberg.silver.order_items
UNION ALL SELECT 'silver','order_payments', count(*) FROM iceberg.silver.order_payments
UNION ALL SELECT 'silver','order_reviews',  count(*) FROM iceberg.silver.order_reviews
UNION ALL SELECT 'quarantine', table_name, count(*) FROM iceberg.silver_quarantine.rejected_records WHERE status IN ('PENDING', 'DEAD') GROUP BY table_name
UNION ALL SELECT 'gold','dim_category',       count(*) FROM iceberg.gold.dim_category
UNION ALL SELECT 'gold','dim_customer',       count(*) FROM iceberg.gold.dim_customer
UNION ALL SELECT 'gold','dim_seller',         count(*) FROM iceberg.gold.dim_seller
UNION ALL SELECT 'gold','dim_product',        count(*) FROM iceberg.gold.dim_product
UNION ALL SELECT 'gold','fct_orders',         count(*) FROM iceberg.gold.fct_orders
UNION ALL SELECT 'gold','fct_order_items',    count(*) FROM iceberg.gold.fct_order_items
UNION ALL SELECT 'gold','fct_order_payments', count(*) FROM iceberg.gold.fct_order_payments
UNION ALL SELECT 'gold','fct_order_reviews',  count(*) FROM iceberg.gold.fct_order_reviews
UNION ALL SELECT 'gold','dim_date',           count(*) FROM iceberg.gold.dim_date
ORDER BY 1, 2;
