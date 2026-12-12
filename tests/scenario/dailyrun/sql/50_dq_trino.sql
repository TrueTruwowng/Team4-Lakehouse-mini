-- Kiem tra chat luong du lieu (Data Quality) tren Silver/Gold sau khi chay pipeline. Chay trong Trino (catalog iceberg).
-- Moi dong: tieu chi | kiem tra | tong so dong (hoac gia tri) | so vi pham | PASS/FAIL (ky vong: 0 vi pham).
-- Silver dung bang *_base WHERE NOT is_deleted vi Trino khong doc duoc view dialect 'spark'.
WITH
so AS (SELECT * FROM iceberg.silver.orders_base WHERE NOT is_deleted),
si AS (SELECT * FROM iceberg.silver.order_items_base WHERE NOT is_deleted),
sp AS (SELECT * FROM iceberg.silver.order_payments_base WHERE NOT is_deleted),
sr AS (SELECT * FROM iceberg.silver.order_reviews_base WHERE NOT is_deleted),
chk AS (
  -- ===== Completeness: cot khoa / bat buoc khong NULL =====
  SELECT 'Completeness' tc, 'silver.orders: order_id, customer_id, order_status, order_purchase_timestamp khong NULL' kt, count(*) tong,
         count_if(order_id IS NULL OR customer_id IS NULL OR order_status IS NULL OR order_purchase_timestamp IS NULL) vp FROM so
  UNION ALL SELECT 'Completeness', 'silver.order_items: order_id, order_item_id, product_id, seller_id, price, freight_value khong NULL', count(*),
         count_if(order_id IS NULL OR order_item_id IS NULL OR product_id IS NULL OR seller_id IS NULL OR price IS NULL OR freight_value IS NULL) FROM si
  UNION ALL SELECT 'Completeness', 'silver.order_payments: order_id, payment_sequential, payment_type, payment_value khong NULL', count(*),
         count_if(order_id IS NULL OR payment_sequential IS NULL OR payment_type IS NULL OR payment_value IS NULL) FROM sp
  UNION ALL SELECT 'Completeness', 'silver.customers: customer_id, customer_unique_id khong NULL', count(*),
         count_if(customer_id IS NULL OR customer_unique_id IS NULL) FROM iceberg.silver.customers
  UNION ALL SELECT 'Completeness', 'gold.fact_orders: order_id, customer_id, order_date_sk khong NULL', count(*),
         count_if(order_id IS NULL OR customer_id IS NULL OR order_date_sk IS NULL) FROM iceberg.gold.fact_orders
  UNION ALL SELECT 'Completeness', 'silver.orders: don delivered phai co ngay giao khach', count_if(order_status = 'delivered'),
         count_if(order_status = 'delivered' AND order_delivered_customer_date IS NULL) FROM so
  -- ===== Uniqueness: khong trung khoa =====
  UNION ALL SELECT 'Uniqueness', 'silver.orders: order_id khong trung', count(*), count(*) - count(DISTINCT order_id) FROM so
  UNION ALL SELECT 'Uniqueness', 'gold.fact_orders: order_id khong trung', count(*), count(*) - count(DISTINCT order_id) FROM iceberg.gold.fact_orders
  UNION ALL SELECT 'Uniqueness', 'silver.order_items: (order_id, order_item_id) khong trung', count(*),
         count(*) - count(DISTINCT CAST(order_id AS varchar) || '|' || CAST(order_item_id AS varchar)) FROM si
  UNION ALL SELECT 'Uniqueness', 'silver.order_payments: (order_id, payment_sequential) khong trung', count(*),
         count(*) - count(DISTINCT CAST(order_id AS varchar) || '|' || CAST(payment_sequential AS varchar)) FROM sp
  UNION ALL SELECT 'Uniqueness', 'silver.customers: customer_id khong trung', count(*), count(*) - count(DISTINCT customer_id) FROM iceberg.silver.customers
  UNION ALL SELECT 'Uniqueness', 'gold.dim_products va dim_sellers: khoa khong trung', (SELECT count(*) FROM iceberg.gold.dim_products) + (SELECT count(*) FROM iceberg.gold.dim_sellers),
         (SELECT count(*) - count(DISTINCT product_id) FROM iceberg.gold.dim_products) + (SELECT count(*) - count(DISTINCT seller_id) FROM iceberg.gold.dim_sellers)
  -- ===== Validity: gia tri hop le + khoa ngoai =====
  UNION ALL SELECT 'Validity', 'silver.orders: order_status thuoc 8 gia tri hop le', count(*),
         count_if(order_status NOT IN ('created','approved','invoiced','processing','shipped','delivered','canceled','unavailable')) FROM so
  UNION ALL SELECT 'Validity', 'silver.order_items: price >= 0 va freight_value >= 0', count(*), count_if(price < 0 OR freight_value < 0) FROM si
  UNION ALL SELECT 'Validity', 'silver.order_payments: payment_value >= 0', count(*), count_if(payment_value < 0) FROM sp
  UNION ALL SELECT 'Validity', 'silver.order_reviews: review_score trong 1..5', count(*), count_if(review_score < 1 OR review_score > 5) FROM sr
  UNION ALL SELECT 'Validity', 'silver.orders: thu tu moc thoi gian (mua <= duyet <= ban giao <= giao khach)', count(*),
         count_if(order_approved_at < order_purchase_timestamp OR order_delivered_carrier_date < order_approved_at
                  OR order_delivered_customer_date < order_delivered_carrier_date) FROM so
  UNION ALL SELECT 'Validity', 'gold.fact_order_items: order_id ton tai trong fact_orders', count(*),
         count_if(NOT EXISTS (SELECT 1 FROM iceberg.gold.fact_orders o WHERE o.order_id = i.order_id)) FROM iceberg.gold.fact_order_items i
  UNION ALL SELECT 'Validity', 'gold.fact_order_items: product_id ton tai trong dim_products', count(*),
         count_if(NOT EXISTS (SELECT 1 FROM iceberg.gold.dim_products p WHERE p.product_id = i.product_id)) FROM iceberg.gold.fact_order_items i
  UNION ALL SELECT 'Validity', 'gold.fact_order_items: seller_id ton tai trong dim_sellers', count(*),
         count_if(NOT EXISTS (SELECT 1 FROM iceberg.gold.dim_sellers s WHERE s.seller_id = i.seller_id)) FROM iceberg.gold.fact_order_items i
  UNION ALL SELECT 'Validity', 'gold.fact_order_payments: order_id ton tai trong fact_orders', count(*),
         count_if(NOT EXISTS (SELECT 1 FROM iceberg.gold.fact_orders o WHERE o.order_id = p.order_id)) FROM iceberg.gold.fact_order_payments p
  UNION ALL SELECT 'Validity', 'gold.fact_orders: customer_id ton tai trong dim_customers', count(*),
         count_if(NOT EXISTS (SELECT 1 FROM iceberg.gold.dim_customers c WHERE c.customer_id = o.customer_id)) FROM iceberg.gold.fact_orders o
  -- ===== Consistency: Silver = Gold (tong tien, so dong theo trang thai). tong = gia tri Silver, vp = lech tuyet doi voi Gold (dung sai 0,005) =====
  UNION ALL SELECT 'Consistency', 'SUM(price) silver.order_items = SUM(price) gold.fact_order_items', CAST(round((SELECT sum(price) FROM si), 2) AS bigint),
         CASE WHEN abs((SELECT sum(price) FROM si) - (SELECT sum(price) FROM iceberg.gold.fact_order_items)) <= 0.005 THEN 0 ELSE 1 END
  UNION ALL SELECT 'Consistency', 'SUM(freight_value) silver.order_items = gold.fact_order_items', CAST(round((SELECT sum(freight_value) FROM si), 2) AS bigint),
         CASE WHEN abs((SELECT sum(freight_value) FROM si) - (SELECT sum(freight_value) FROM iceberg.gold.fact_order_items)) <= 0.005 THEN 0 ELSE 1 END
  UNION ALL SELECT 'Consistency', 'SUM(payment_value) silver.order_payments = gold.fact_order_payments', CAST(round((SELECT sum(payment_value) FROM sp), 2) AS bigint),
         CASE WHEN abs((SELECT sum(payment_value) FROM sp) - (SELECT sum(payment_value) FROM iceberg.gold.fact_order_payments)) <= 0.005 THEN 0 ELSE 1 END
  UNION ALL SELECT 'Consistency', 'So don theo trang thai: Silver = Gold (so trang thai bi lech)', (SELECT count(DISTINCT order_status) FROM so),
         (SELECT count(*) FROM (SELECT order_status, count(*) n FROM so GROUP BY 1) s
            FULL JOIN (SELECT order_status, count(*) n FROM iceberg.gold.fact_orders GROUP BY 1) g ON s.order_status = g.order_status
          WHERE s.n IS DISTINCT FROM g.n)
)
SELECT tc AS tieu_chi, kt AS kiem_tra, tong, vp AS vi_pham, CASE WHEN vp = 0 THEN 'PASS' ELSE 'FAIL' END AS trang_thai
FROM chk ORDER BY CASE tc WHEN 'Completeness' THEN 1 WHEN 'Uniqueness' THEN 2 WHEN 'Validity' THEN 3 ELSE 4 END, kt;
