-- Do thu cac quy tac DQ DE XUAT (chua co trong dbt): chi doc, khong sua du lieu. Chay trong Trino.
-- Moi dong: tieu chi | quy tac | tong (mau so) | vi pham o du lieu goc 2016-2018 | vi pham o du lieu 2026 (sinh) .
-- Silver dung *_base WHERE NOT is_deleted (Trino khong doc view dialect 'spark').
WITH
so AS (SELECT *, CASE WHEN year(order_purchase_timestamp) < 2020 THEN 'goc' ELSE 'n2026' END g FROM iceberg.silver.orders_base WHERE NOT is_deleted),
si AS (SELECT * FROM iceberg.silver.order_items_base WHERE NOT is_deleted),
sp AS (SELECT * FROM iceberg.silver.order_payments_base WHERE NOT is_deleted),
oi AS (SELECT order_id, count(*) n_items, sum(price + freight_value) tot FROM si GROUP BY order_id),
op AS (SELECT order_id, count(*) n_pay, sum(payment_value) tot FROM sp GROUP BY order_id),
spg AS (SELECT p.*, o.g FROM sp p JOIN so o ON o.order_id = p.order_id),
oj AS (SELECT s.*, oi.n_items, oi.tot item_tot, op.n_pay, op.tot pay_tot FROM so s LEFT JOIN oi ON oi.order_id = s.order_id LEFT JOIN op ON op.order_id = s.order_id),
days AS (
  SELECT d AS ngay, CASE WHEN year(d) < 2020 THEN 'goc' ELSE 'n2026' END g
  FROM (SELECT sequence(min(CAST(order_purchase_timestamp AS date)), max(CAST(order_purchase_timestamp AS date)), INTERVAL '1' DAY) a FROM so)
  CROSS JOIN UNNEST(a) AS t(d)
),
dayorders AS (SELECT CAST(order_purchase_timestamp AS date) ngay, count(*) n FROM so GROUP BY 1),
chk AS (
  -- ===== Completeness =====
  SELECT 'Completeness' tc, '01 don khong huy/unavailable phai co >= 1 item' r, count_if(order_status NOT IN ('canceled','unavailable')) tong,
         count_if(g = 'goc' AND order_status NOT IN ('canceled','unavailable') AND n_items IS NULL) vg,
         count_if(g = 'n2026' AND order_status NOT IN ('canceled','unavailable') AND n_items IS NULL) v26 FROM oj
  UNION ALL SELECT 'Completeness', '02 moi don phai co >= 1 payment', count(*), count_if(g = 'goc' AND n_pay IS NULL), count_if(g = 'n2026' AND n_pay IS NULL) FROM oj
  UNION ALL SELECT 'Completeness', '03 don shipped/delivered phai co moc ban giao', count_if(order_status IN ('shipped','delivered')),
         count_if(g = 'goc' AND order_status IN ('shipped','delivered') AND order_delivered_carrier_date IS NULL),
         count_if(g = 'n2026' AND order_status IN ('shipped','delivered') AND order_delivered_carrier_date IS NULL) FROM so
  UNION ALL SELECT 'Completeness', '04 don delivered phai co moc duyet', count_if(order_status = 'delivered'),
         count_if(g = 'goc' AND order_status = 'delivered' AND order_approved_at IS NULL),
         count_if(g = 'n2026' AND order_status = 'delivered' AND order_approved_at IS NULL) FROM so
  UNION ALL SELECT 'Completeness', '05 customer co du zip, city, state', count(*),
         count_if(customer_zip_code_prefix IS NULL OR trim(CAST(customer_zip_code_prefix AS varchar)) = '' OR customer_city IS NULL OR trim(customer_city) = '' OR customer_state IS NULL OR trim(customer_state) = ''), 0 FROM iceberg.silver.customers
  UNION ALL SELECT 'Completeness', '06 product co danh muc (khong NULL/rong)', count(*),
         count_if(product_category_name IS NULL OR trim(product_category_name) = ''), 0 FROM iceberg.silver.products
  UNION ALL SELECT 'Completeness', '07 product co danh muc nhung khong co trong bang dich', count_if(product_category_name IS NOT NULL),
         count_if(product_category_name IS NOT NULL AND NOT EXISTS (SELECT 1 FROM iceberg.silver.product_category_name_translation t WHERE t.product_category_name = p.product_category_name)), 0 FROM iceberg.silver.products p
  UNION ALL SELECT 'Completeness', '08 ngay khong co don nao (trong khoang min..max ngay mua)', count(*),
         count_if(d.g = 'goc' AND coalesce(o.n, 0) = 0), count_if(d.g = 'n2026' AND coalesce(o.n, 0) = 0) FROM days d LEFT JOIN dayorders o ON o.ngay = d.ngay
  -- ===== Validity =====
  UNION ALL SELECT 'Validity', '09 ngay mua khong o tuong lai va khong truoc 2016', count(*),
         count_if(g = 'goc' AND (order_purchase_timestamp > current_timestamp OR order_purchase_timestamp < TIMESTAMP '2016-01-01 00:00:00 UTC')),
         count_if(g = 'n2026' AND (order_purchase_timestamp > current_timestamp OR order_purchase_timestamp < TIMESTAMP '2016-01-01 00:00:00 UTC')) FROM so
  UNION ALL SELECT 'Validity', '10 payment_installments >= 1', count(*), count_if(g = 'goc' AND payment_installments < 1), count_if(g = 'n2026' AND payment_installments < 1) FROM spg
  UNION ALL SELECT 'Validity', '11 payment_value > 0', count(*), count_if(g = 'goc' AND payment_value <= 0), count_if(g = 'n2026' AND payment_value <= 0) FROM spg
  UNION ALL SELECT 'Validity', '12 order_id / customer_id dung dinh dang 32 ky tu hex', count(*),
         count_if(g = 'goc' AND NOT (regexp_like(order_id, '^[0-9a-f]{32}$') AND regexp_like(customer_id, '^[0-9a-f]{32}$'))),
         count_if(g = 'n2026' AND NOT (regexp_like(order_id, '^[0-9a-f]{32}$') AND regexp_like(customer_id, '^[0-9a-f]{32}$'))) FROM so
  UNION ALL SELECT 'Validity', '13 zip 5 chu so, state 2 ky tu (customers)', count(*),
         count_if(NOT regexp_like(CAST(customer_zip_code_prefix AS varchar), '^[0-9]{5}$') OR length(customer_state) <> 2), 0 FROM iceberg.silver.customers
  UNION ALL SELECT 'Validity', '14 tong payment ~ tong (price + freight) cua don (lech > 0,01)', count_if(n_items IS NOT NULL AND n_pay IS NOT NULL),
         count_if(g = 'goc' AND n_items IS NOT NULL AND n_pay IS NOT NULL AND abs(pay_tot - item_tot) > 0.01),
         count_if(g = 'n2026' AND n_items IS NOT NULL AND n_pay IS NOT NULL AND abs(pay_tot - item_tot) > 0.01) FROM oj
  UNION ALL SELECT 'Validity', '15 don created khong duoc co moc duyet/ban giao/giao', count_if(order_status = 'created'),
         count_if(g = 'goc' AND order_status = 'created' AND (order_approved_at IS NOT NULL OR order_delivered_carrier_date IS NOT NULL OR order_delivered_customer_date IS NOT NULL)),
         count_if(g = 'n2026' AND order_status = 'created' AND (order_approved_at IS NOT NULL OR order_delivered_carrier_date IS NOT NULL OR order_delivered_customer_date IS NOT NULL)) FROM so
)
SELECT tc AS tieu_chi, r AS quy_tac, tong, vg AS vi_pham_du_lieu_goc, v26 AS vi_pham_du_lieu_2026 FROM chk ORDER BY r;
