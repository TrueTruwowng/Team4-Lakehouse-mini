-- DU LIEU THU. View trang thai DU KIEN cua nguon: a0_* = OLIST + don seed + 50 seller/300 product moi (sau giai doan 0), a1_* = a0 + cap nhat trang thai + don moi (sau giai doan chinh).
-- Dung de tinh KPI "du kien" ma khong can nap that vao OLIST.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;

-- View trong OLIST_TEST doc bang OLIST nen schema thu can quyen SELECT (chi doc, chi tren cac bang nguon can dung).
BEGIN
  FOR t IN (SELECT column_value tn FROM TABLE(sys.odcivarchar2list('PRODUCT_CATEGORY_NAME_TRANSLATION','CUSTOMERS','SELLERS','PRODUCTS','ORDERS','ORDER_ITEMS','ORDER_PAYMENTS','ORDER_REVIEWS'))) LOOP
    EXECUTE IMMEDIATE 'GRANT SELECT ON olist.' || t.tn || ' TO olist_test';
  END LOOP;
END;
/

CREATE OR REPLACE VIEW olist_test.a0_orders AS
SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist.orders
UNION ALL SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.seed_orders;
CREATE OR REPLACE VIEW olist_test.a0_customers AS
SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state FROM olist.customers
UNION ALL SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state FROM olist_test.seed_customers;
CREATE OR REPLACE VIEW olist_test.a0_items AS
SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value FROM olist.order_items
UNION ALL SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value FROM olist_test.seed_items;
CREATE OR REPLACE VIEW olist_test.a0_payments AS
SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value FROM olist.order_payments
UNION ALL SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value FROM olist_test.seed_payments;
CREATE OR REPLACE VIEW olist_test.a0_reviews AS
SELECT review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp FROM olist.order_reviews;
CREATE OR REPLACE VIEW olist_test.a0_products AS
SELECT product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm FROM olist.products
UNION ALL SELECT product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm FROM olist_test.new_products;
CREATE OR REPLACE VIEW olist_test.a0_sellers AS
SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state FROM olist.sellers
UNION ALL SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state FROM olist_test.new_sellers;

CREATE OR REPLACE VIEW olist_test.a1_orders AS
SELECT o.* FROM olist_test.a0_orders o WHERE NOT EXISTS (SELECT 1 FROM olist_test.upd_orders u WHERE u.order_id = o.order_id)
UNION ALL SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.upd_orders
UNION ALL SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.new_orders;
CREATE OR REPLACE VIEW olist_test.a1_customers AS
SELECT * FROM olist_test.a0_customers
UNION ALL SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state FROM olist_test.new_customers;
CREATE OR REPLACE VIEW olist_test.a1_items AS
SELECT * FROM olist_test.a0_items
UNION ALL SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value FROM olist_test.new_items;
CREATE OR REPLACE VIEW olist_test.a1_payments AS
SELECT * FROM olist_test.a0_payments
UNION ALL SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value FROM olist_test.new_payments;
CREATE OR REPLACE VIEW olist_test.a1_reviews AS
SELECT * FROM olist_test.a0_reviews
UNION ALL SELECT review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp FROM olist_test.new_reviews;
-- seller/product moi da nap o giai doan 0 nen a1 = a0 voi hai bang nay
CREATE OR REPLACE VIEW olist_test.a1_products AS SELECT * FROM olist_test.a0_products;
CREATE OR REPLACE VIEW olist_test.a1_sellers AS SELECT * FROM olist_test.a0_sellers;
EXIT
