-- KỊCH BẢN 2 — snapshot đang là `main` của các bảng Silver/Gold chính + số dòng (Trino, chỉ đọc).
-- Chạy trước và sau khi chạy lại: snapshot_id và số dòng không đổi = chạy lại không ghi gì mới, không nhân đôi.
SELECT 'silver.orders' AS tbl, (SELECT snapshot_id FROM iceberg.silver."orders$refs" WHERE name = 'main') AS main_snapshot, (SELECT count(*) FROM iceberg.silver.orders) AS n
UNION ALL SELECT 'silver.customers', (SELECT snapshot_id FROM iceberg.silver."customers$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.silver.customers)
UNION ALL SELECT 'silver.order_items', (SELECT snapshot_id FROM iceberg.silver."order_items$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.silver.order_items)
UNION ALL SELECT 'silver.order_payments', (SELECT snapshot_id FROM iceberg.silver."order_payments$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.silver.order_payments)
UNION ALL SELECT 'silver.order_reviews', (SELECT snapshot_id FROM iceberg.silver."order_reviews$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.silver.order_reviews)
UNION ALL SELECT 'silver_quarantine.rejected_records', (SELECT snapshot_id FROM iceberg.silver_quarantine."rejected_records$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.silver_quarantine.rejected_records)
UNION ALL SELECT 'gold.fct_orders', (SELECT snapshot_id FROM iceberg.gold."fct_orders$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.gold.fct_orders)
UNION ALL SELECT 'gold.fct_order_items', (SELECT snapshot_id FROM iceberg.gold."fct_order_items$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.gold.fct_order_items)
UNION ALL SELECT 'gold.dim_customer', (SELECT snapshot_id FROM iceberg.gold."dim_customer$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.gold.dim_customer)
UNION ALL SELECT 'gold.mart_orders_monthly', (SELECT snapshot_id FROM iceberg.gold."mart_orders_monthly$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.gold.mart_orders_monthly)
UNION ALL SELECT 'bronze.orders', (SELECT snapshot_id FROM iceberg.bronze_olist."orders$refs" WHERE name = 'main'), (SELECT count(*) FROM iceberg.bronze_olist.orders);

-- Số dòng trùng khóa (phải luôn = 0).
SELECT 'silver.orders trùng order_id' AS kiem_tra, count(*) - count(DISTINCT order_id) AS so_trung FROM iceberg.silver.orders
UNION ALL SELECT 'gold.fct_orders trùng order_id', count(*) - count(DISTINCT order_id) FROM iceberg.gold.fct_orders
UNION ALL SELECT 'bronze.orders trùng order_id', count(*) - count(DISTINCT order_id) FROM iceberg.bronze_olist.orders;
