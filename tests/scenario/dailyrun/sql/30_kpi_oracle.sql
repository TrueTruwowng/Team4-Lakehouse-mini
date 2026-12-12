-- DU LIEU THU. Tinh KPI (dinh nghia nhu dashboard Business Questions, doc tu bang NGUON) vao OLIST_TEST.KPI_ORACLE theo nhan.
-- Goi:  @30_kpi_oracle.sql <label> <orders> <customers> <items> <payments> <reviews> <products> <sellers>
--   vd truoc khi nap:  @30_kpi_oracle before olist.orders olist.customers olist.order_items olist.order_payments olist.order_reviews olist.products olist.sellers
--   du kien giai doan 1: @30_kpi_oracle exp1 olist_test.a1_orders olist_test.a1_customers olist_test.a1_items olist_test.a1_payments olist_test.a1_reviews olist_test.a1_products olist_test.a1_sellers
SET ECHO OFF FEEDBACK OFF VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DEFINE label = &1
DEFINE orders = &2
DEFINE customers = &3
DEFINE items = &4
DEFINE payments = &5
DEFINE reviews = &6
DEFINE products = &7
DEFINE sellers = &8

CREATE TABLE IF NOT EXISTS olist_test.kpi_oracle (label VARCHAR2(20), kpi VARCHAR2(30), dim VARCHAR2(120), val NUMBER);
DELETE FROM olist_test.kpi_oracle WHERE label = '&&label';

-- Don hang: eligible/tre theo logic fact_orders cua Gold.
CREATE OR REPLACE VIEW olist_test.k_o_&&label AS
SELECT o.order_id, o.order_status, TO_CHAR(o.order_purchase_timestamp, 'YYYY-MM') ym,
       COALESCE(c.customer_state, 'NA') state, c.customer_unique_id,
       CASE WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL AND o.order_estimated_delivery_date IS NOT NULL
                 AND o.order_delivered_customer_date >= o.order_purchase_timestamp
                 AND TRUNC(o.order_estimated_delivery_date) >= TRUNC(o.order_purchase_timestamp) THEN 1 ELSE 0 END elig,
       GREATEST(0, TRUNC(o.order_delivered_customer_date) - TRUNC(o.order_estimated_delivery_date)) delay
FROM &&orders o LEFT JOIN &&customers c ON c.customer_id = o.customer_id;
CREATE OR REPLACE VIEW olist_test.k_i_&&label AS
SELECT i.order_id, i.price, o.order_status, o.ym, o.state, COALESCE(TRIM(t.product_category_name_english), p.product_category_name, 'NA') category
FROM &&items i JOIN olist_test.k_o_&&label o ON o.order_id = i.order_id
LEFT JOIN &&products p ON p.product_id = i.product_id
LEFT JOIN olist.product_category_name_translation t ON t.product_category_name = p.product_category_name;

INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'orders', COUNT(*) FROM &&orders;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'customers', COUNT(*) FROM &&customers;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'order_items', COUNT(*) FROM &&items;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'order_payments', COUNT(*) FROM &&payments;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'order_reviews', COUNT(*) FROM &&reviews;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'products', COUNT(*) FROM &&products;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'ROWS', 'sellers', COUNT(*) FROM &&sellers;

INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M01', 'ALL', COUNT(DISTINCT order_id) FROM olist_test.k_o_&&label WHERE order_status = 'delivered';
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M01_month', ym, COUNT(DISTINCT order_id) FROM olist_test.k_o_&&label WHERE order_status = 'delivered' GROUP BY ym;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M02', 'ALL', SUM(price) FROM olist_test.k_i_&&label WHERE order_status = 'delivered';
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M02_month', ym, SUM(price) FROM olist_test.k_i_&&label WHERE order_status = 'delivered' GROUP BY ym;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M07_month', ym, COUNT(DISTINCT order_id) FROM olist_test.k_o_&&label GROUP BY ym;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M08_status', order_status, COUNT(DISTINCT order_id) FROM olist_test.k_o_&&label GROUP BY order_status;

-- Khach hang (theo customer_unique_id, chi don da giao)
INSERT INTO olist_test.kpi_oracle
WITH c AS (SELECT customer_unique_id, COUNT(DISTINCT order_id) m18 FROM olist_test.k_o_&&label
           WHERE order_status = 'delivered' AND customer_unique_id IS NOT NULL GROUP BY customer_unique_id)
SELECT '&&label', 'M20', 'ALL', COUNT(*) FROM c;
INSERT INTO olist_test.kpi_oracle
WITH c AS (SELECT customer_unique_id, COUNT(DISTINCT order_id) m18 FROM olist_test.k_o_&&label
           WHERE order_status = 'delivered' AND customer_unique_id IS NOT NULL GROUP BY customer_unique_id)
SELECT '&&label', 'M21', 'ALL', COUNT(CASE WHEN m18 >= 2 THEN 1 END) FROM c;
INSERT INTO olist_test.kpi_oracle
WITH c AS (SELECT customer_unique_id, COUNT(DISTINCT order_id) m18 FROM olist_test.k_o_&&label
           WHERE order_status = 'delivered' AND customer_unique_id IS NOT NULL GROUP BY customer_unique_id)
SELECT '&&label', 'M22', 'ALL', COUNT(CASE WHEN m18 >= 2 THEN 1 END) / COUNT(*) FROM c;

-- Giao dung han
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M25', 'ALL', COUNT(*) FROM olist_test.k_o_&&label WHERE elig = 1;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M27', 'ALL', AVG(CASE WHEN delay = 0 THEN 1 ELSE 0 END) FROM olist_test.k_o_&&label WHERE elig = 1;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M27_month', ym, AVG(CASE WHEN delay = 0 THEN 1 ELSE 0 END) FROM olist_test.k_o_&&label WHERE elig = 1 GROUP BY ym;
INSERT INTO olist_test.kpi_oracle
SELECT '&&label', 'M28_band', CASE WHEN delay = 0 THEN '0' WHEN delay <= 3 THEN '1-3' WHEN delay <= 7 THEN '4-7' ELSE '8+' END, COUNT(*)
FROM olist_test.k_o_&&label WHERE elig = 1 GROUP BY CASE WHEN delay = 0 THEN '0' WHEN delay <= 3 THEN '1-3' WHEN delay <= 7 THEN '4-7' ELSE '8+' END;

-- Review theo muc tre (chi don eligible, diem 1-5)
INSERT INTO olist_test.kpi_oracle
SELECT '&&label', k, band, v FROM (
  SELECT band, COUNT(*) m32, AVG(score) m33, SUM(CASE WHEN score <= 2 THEN 1 ELSE 0 END) m34, AVG(CASE WHEN score <= 2 THEN 1 ELSE 0 END) m35
  FROM (SELECT CASE WHEN o.delay = 0 THEN '0' WHEN o.delay <= 3 THEN '1-3' WHEN o.delay <= 7 THEN '4-7' ELSE '8+' END band, r.review_score score
        FROM &&reviews r JOIN olist_test.k_o_&&label o ON o.order_id = r.order_id WHERE o.elig = 1 AND r.review_score BETWEEN 1 AND 5)
  GROUP BY band)
UNPIVOT (v FOR k IN (m32 AS 'M32_band', m33 AS 'M33_band', m34 AS 'M34_band', m35 AS 'M35_band'));

-- Theo bang va danh muc (don da giao)
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M05_state', state, COUNT(DISTINCT order_id) FROM olist_test.k_o_&&label WHERE order_status = 'delivered' GROUP BY state;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M06_state', state, SUM(price) FROM olist_test.k_i_&&label WHERE order_status = 'delivered' GROUP BY state;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M10_category', category, COUNT(DISTINCT order_id) FROM olist_test.k_i_&&label WHERE order_status = 'delivered' GROUP BY category;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M11_category', category, COUNT(*) FROM olist_test.k_i_&&label WHERE order_status = 'delivered' GROUP BY category;
INSERT INTO olist_test.kpi_oracle SELECT '&&label', 'M02_category', category, SUM(price) FROM olist_test.k_i_&&label WHERE order_status = 'delivered' GROUP BY category;
COMMIT;
SET FEEDBACK ON
SELECT '&&label: ' || COUNT(*) || ' dong KPI' AS kpi_ready FROM olist_test.kpi_oracle WHERE label = '&&label';
EXIT
