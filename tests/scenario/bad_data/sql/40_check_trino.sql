-- KỊCH BẢN 3 — kiểm tra (chỉ đọc, Trino): dòng thử S3B- đang ở đâu: Bronze / Silver / quarantine / Gold.
SELECT 'bronze.orders' AS layer, count(*) AS n FROM iceberg.bronze_olist.orders WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'bronze.customers', count(*) FROM iceberg.bronze_olist.customers WHERE customer_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.orders', count(*) FROM iceberg.silver.orders WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.customers', count(*) FROM iceberg.silver.customers WHERE customer_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.sellers', count(*) FROM iceberg.silver.sellers WHERE seller_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.order_items', count(*) FROM iceberg.silver.order_items WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.order_payments', count(*) FROM iceberg.silver.order_payments WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'silver.order_reviews', count(*) FROM iceberg.silver.order_reviews WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'gold.fct_orders', count(*) FROM iceberg.gold.fct_orders WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'gold.fct_order_payments', count(*) FROM iceberg.gold.fct_order_payments WHERE order_id LIKE 'S3B-%'
UNION ALL SELECT 'gold.dim_customer', count(*) FROM iceberg.gold.dim_customer WHERE customer_id LIKE 'S3B-%'
UNION ALL SELECT 'gold.dim_seller', count(*) FROM iceberg.gold.dim_seller WHERE seller_id LIKE 'S3B-%';

-- Chi tiết quarantine của dòng thử (mỗi dòng: run, bảng, khóa, mã lỗi, trạng thái).
SELECT substr(run_id, 1, 8) AS run, table_name, record_pk, reason_code, reason_detail, status,
       substr(coalesce(resolved_run_id, ''), 1, 8) AS resolved_by_run,
       accepted_on_abandon AS abandon_dead, rejected_by
FROM iceberg.silver_quarantine.rejected_records
WHERE record_pk LIKE '%S3B-%' AND record_pk NOT LIKE '%S3B-T%' AND record_pk NOT LIKE '%S3B-D0%'
ORDER BY quarantined_at, table_name, record_pk;

-- Tổng hợp quarantine của 1.500 đơn B3 (S3B-T%) và 1.200 đơn B4 (S3B-D0%).
SELECT substr(run_id, 1, 8) AS run,
       CASE WHEN record_pk LIKE '%S3B-T%' THEN 'B3_S3B-T' ELSE 'B4_S3B-D' END AS grp,
       table_name, reason_code, status, accepted_on_abandon AS abandon_dead, count(*) AS n
FROM iceberg.silver_quarantine.rejected_records
WHERE record_pk LIKE '%S3B-T%' OR record_pk LIKE '%S3B-D0%'
GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 2, 1, 3, 4;

-- Đối soát riêng B4 (S3B-D*): Bronze giữ nguyên 1.201, Silver & Gold chỉ có 1 (S3B-D-ok-keep).
SELECT 'bronze.orders(S3B-D)' AS check_item, count(*) AS n FROM iceberg.bronze_olist.orders WHERE order_id LIKE 'S3B-D%'
UNION ALL SELECT 'silver.orders(S3B-D)', count(*) FROM iceberg.silver.orders WHERE order_id LIKE 'S3B-D%'
UNION ALL SELECT 'gold.fct_orders(S3B-D)', count(*) FROM iceberg.gold.fct_orders WHERE order_id LIKE 'S3B-D%';

-- Trạng thái run gần nhất theo tầng (iceberg.ops.run_status).
SELECT substr(run_id, 1, 8) AS run, layer, status, mode, error_kind, substr(error_message, 1, 160) AS error_message, updated_at
FROM iceberg.ops.run_status ORDER BY updated_at DESC LIMIT 12;
