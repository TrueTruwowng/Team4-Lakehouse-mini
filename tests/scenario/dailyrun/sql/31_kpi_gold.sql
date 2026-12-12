-- Tinh KPI tu bang GOLD v4 (Spark SQL, chay qua Spark Thrift/beeline), cung dinh dang (kpi, dim, val) voi 30_kpi_oracle.sql.
-- Dinh nghia lay nguyen tu dashboard Business Questions (M01, M02, M05-M11, M20-M22, M25, M27, M28, M32-M35).
-- Gold v4 (10/12/2026): fct_orders/dim_customer/dim_product...; nhom tre lay tu delivery_delay_bucket
-- (on_time->0, late_1_3d->1-3, late_4_7d->4-7, late_8_14d/late_over_14d->8+), danh muc khong co ten -> 'NA' nhu Oracle.
-- Chay:  beeline -u jdbc:hive2://spark-thrift-1:10000 -n dbt --silent=true --outputformat=csv2 -f 31_kpi_gold.sql
WITH o AS (
  SELECT fo.order_id, fo.order_status, fo.has_delivery_dates AS elig, fo.is_delivered_on_time AS is_on_time,
         CASE fo.delivery_delay_bucket WHEN 'on_time' THEN '0' WHEN 'late_1_3d' THEN '1-3' WHEN 'late_4_7d' THEN '4-7'
              WHEN 'late_8_14d' THEN '8+' WHEN 'late_over_14d' THEN '8+' END AS band,
         date_format(fo.order_purchase_timestamp, 'yyyy-MM') AS ym, coalesce(dc.customer_state, 'NA') AS state, dc.customer_unique_id
  FROM iceberg.gold.fct_orders fo LEFT JOIN iceberg.gold.dim_customer dc ON fo.customer_id = dc.customer_id),
i AS (
  SELECT fi.order_id, CAST(fi.item_value AS double) AS price, o.order_status, o.ym, o.state,
         CASE WHEN dp.product_category_name_english IS NULL OR dp.product_category_name_english = 'Unknown' THEN 'NA'
              ELSE trim(dp.product_category_name_english) END AS category
  FROM iceberg.gold.fct_order_items fi JOIN o ON fi.order_id = o.order_id LEFT JOIN iceberg.gold.dim_product dp ON fi.product_id = dp.product_id),
c AS (SELECT customer_unique_id, count(DISTINCT order_id) AS m18 FROM o WHERE order_status = 'delivered' AND customer_unique_id IS NOT NULL GROUP BY 1),
r AS (SELECT o.band, fr.review_score AS score FROM iceberg.gold.fct_order_reviews fr JOIN o ON fr.order_id = o.order_id WHERE o.elig AND fr.review_score BETWEEN 1 AND 5)
SELECT 'kpi' AS kpi, 'dim' AS dim, 'val' AS val WHERE 1 = 0
UNION ALL SELECT 'ROWS', 'orders', CAST(count(*) AS string) FROM iceberg.gold.fct_orders
UNION ALL SELECT 'ROWS', 'customers', CAST(count(*) AS string) FROM iceberg.gold.dim_customer
UNION ALL SELECT 'ROWS', 'order_items', CAST(count(*) AS string) FROM iceberg.gold.fct_order_items
UNION ALL SELECT 'ROWS', 'order_payments', CAST(count(*) AS string) FROM iceberg.gold.fct_order_payments
UNION ALL SELECT 'ROWS', 'order_reviews', CAST(count(*) AS string) FROM iceberg.gold.fct_order_reviews
UNION ALL SELECT 'ROWS', 'products', CAST(count(*) AS string) FROM iceberg.gold.dim_product
UNION ALL SELECT 'ROWS', 'sellers', CAST(count(*) AS string) FROM iceberg.gold.dim_seller
UNION ALL SELECT 'M01', 'ALL', CAST(count(DISTINCT order_id) AS string) FROM o WHERE order_status = 'delivered'
UNION ALL SELECT 'M01_month', ym, CAST(count(DISTINCT order_id) AS string) FROM o WHERE order_status = 'delivered' GROUP BY ym
UNION ALL SELECT 'M02', 'ALL', CAST(sum(price) AS string) FROM i WHERE order_status = 'delivered'
UNION ALL SELECT 'M02_month', ym, CAST(sum(price) AS string) FROM i WHERE order_status = 'delivered' GROUP BY ym
UNION ALL SELECT 'M07_month', ym, CAST(count(DISTINCT order_id) AS string) FROM o GROUP BY ym
UNION ALL SELECT 'M08_status', order_status, CAST(count(DISTINCT order_id) AS string) FROM o GROUP BY order_status
UNION ALL SELECT 'M20', 'ALL', CAST(count(*) AS string) FROM c
UNION ALL SELECT 'M21', 'ALL', CAST(count_if(m18 >= 2) AS string) FROM c
UNION ALL SELECT 'M22', 'ALL', CAST(count_if(m18 >= 2) / count(*) AS string) FROM c
UNION ALL SELECT 'M25', 'ALL', CAST(count(*) AS string) FROM o WHERE elig
UNION ALL SELECT 'M27', 'ALL', CAST(avg(CASE WHEN is_on_time THEN 1.0 ELSE 0.0 END) AS string) FROM o WHERE elig
UNION ALL SELECT 'M27_month', ym, CAST(avg(CASE WHEN is_on_time THEN 1.0 ELSE 0.0 END) AS string) FROM o WHERE elig GROUP BY ym
UNION ALL SELECT 'M28_band', band, CAST(count(*) AS string) FROM o WHERE elig GROUP BY band
UNION ALL SELECT 'M32_band', band, CAST(count(*) AS string) FROM r GROUP BY band
UNION ALL SELECT 'M33_band', band, CAST(avg(score) AS string) FROM r GROUP BY band
UNION ALL SELECT 'M34_band', band, CAST(count_if(score <= 2) AS string) FROM r GROUP BY band
UNION ALL SELECT 'M35_band', band, CAST(avg(CASE WHEN score <= 2 THEN 1.0 ELSE 0.0 END) AS string) FROM r GROUP BY band
UNION ALL SELECT 'M05_state', state, CAST(count(DISTINCT order_id) AS string) FROM o WHERE order_status = 'delivered' GROUP BY state
UNION ALL SELECT 'M06_state', state, CAST(sum(price) AS string) FROM i WHERE order_status = 'delivered' GROUP BY state
UNION ALL SELECT 'M10_category', category, CAST(count(DISTINCT order_id) AS string) FROM i WHERE order_status = 'delivered' GROUP BY category
UNION ALL SELECT 'M11_category', category, CAST(count(*) AS string) FROM i WHERE order_status = 'delivered' GROUP BY category
UNION ALL SELECT 'M02_category', category, CAST(sum(price) AS string) FROM i WHERE order_status = 'delivered' GROUP BY category;
