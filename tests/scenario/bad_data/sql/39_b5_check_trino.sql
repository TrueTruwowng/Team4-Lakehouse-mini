SELECT '1_quarantine_b5' AS section, table_name, record_pk, reason_code, reason_detail, status, retry_count,
       cast(first_failed_at AS varchar) AS first_failed_at,
       cast(resolved_at AS varchar) AS resolved_at,
       resolved_run_id
FROM iceberg.silver_quarantine.rejected_records
WHERE record_pk LIKE '%S3B-RPL-%'
ORDER BY table_name, record_pk, retry_count;

SELECT '2_bronze_counts' AS section,
       (SELECT count(*) FROM iceberg.bronze_olist.orders WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')) AS orders_bronze,
       (SELECT count(*) FROM iceberg.bronze_olist.order_items WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')) AS items_bronze;

SELECT '3_silver_rows' AS section, 'orders' AS tbl, order_id, order_status, cast(order_delivered_customer_date AS varchar) AS extra
FROM iceberg.silver.orders WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')
UNION ALL
SELECT '3_silver_rows', 'order_items', order_id, cast(order_item_id AS varchar), cast(price AS varchar)
FROM iceberg.silver.order_items WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')
ORDER BY 2, 3;

SELECT '4_gold_rows' AS section, 'fct_orders' AS tbl, order_id, cast(is_delivered AS varchar) AS extra
FROM iceberg.gold.fct_orders WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')
UNION ALL
SELECT '4_gold_rows', 'fct_order_items', order_id, cast(order_item_id AS varchar)
FROM iceberg.gold.fct_order_items WHERE order_id IN ('S3B-RPL-1', 'S3B-RPL-2')
ORDER BY 2, 3;
