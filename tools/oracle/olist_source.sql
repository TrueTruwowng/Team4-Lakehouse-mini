-- Chạy bằng user OLIST bên trong FREEPDB1. APP_USER của image tạo user/schema này.
-- Oracle DDL tự commit: ROLLBACK không hoàn tác các CREATE TABLE đã thành công.
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET DEFINE OFF
ALTER SESSION SET CURRENT_SCHEMA = olist;

CREATE TABLE olist.product_category_name_translation (
    product_category_name         VARCHAR2(100 CHAR) PRIMARY KEY,
    product_category_name_english VARCHAR2(100 CHAR)
);

CREATE TABLE olist.customers (
    customer_id              VARCHAR2(32 CHAR) PRIMARY KEY,
    customer_unique_id       VARCHAR2(32 CHAR) NOT NULL,
    customer_zip_code_prefix VARCHAR2(5 CHAR)  NOT NULL
        CHECK (REGEXP_LIKE(customer_zip_code_prefix, '^[0-9]{5}$')),
    customer_city            VARCHAR2(255 CHAR) NOT NULL,
    customer_state           VARCHAR2(2 CHAR)   NOT NULL
        CHECK (LENGTH(customer_state) = 2)
);

CREATE INDEX customers_unique_id_idx ON olist.customers (customer_unique_id);

CREATE TABLE olist.sellers (
    seller_id              VARCHAR2(32 CHAR) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR2(5 CHAR) NOT NULL
        CHECK (REGEXP_LIKE(seller_zip_code_prefix, '^[0-9]{5}$')),
    seller_city            VARCHAR2(255 CHAR) NOT NULL,
    seller_state           VARCHAR2(2 CHAR)  NOT NULL
        CHECK (LENGTH(seller_state) = 2)
);

CREATE TABLE olist.products (
    product_id                 VARCHAR2(32 CHAR) PRIMARY KEY,
    product_category_name      VARCHAR2(100 CHAR),
    product_name_lenght        NUMBER(10) CHECK (product_name_lenght >= 0),
    product_description_lenght NUMBER(10) CHECK (product_description_lenght >= 0),
    product_photos_qty         NUMBER(10) CHECK (product_photos_qty >= 0),
    product_weight_g           NUMBER(10) CHECK (product_weight_g >= 0),
    product_length_cm          NUMBER(10) CHECK (product_length_cm >= 0),
    product_height_cm          NUMBER(10) CHECK (product_height_cm >= 0),
    product_width_cm           NUMBER(10) CHECK (product_width_cm >= 0)
);

CREATE INDEX products_category_name_idx ON olist.products (product_category_name);

CREATE TABLE olist.orders (
    order_id                      VARCHAR2(32 CHAR) PRIMARY KEY,
    customer_id                   VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.customers (customer_id),
    order_status                  VARCHAR2(20 CHAR) NOT NULL,
    order_purchase_timestamp      TIMESTAMP NOT NULL,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL
);

CREATE INDEX orders_customer_id_idx ON olist.orders (customer_id);
CREATE INDEX orders_purchase_timestamp_idx ON olist.orders (order_purchase_timestamp);

CREATE TABLE olist.order_items (
    order_id            VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.orders (order_id),
    order_item_id       NUMBER(10) NOT NULL CHECK (order_item_id >= 1),
    product_id          VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.products (product_id),
    seller_id           VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.sellers (seller_id),
    shipping_limit_date TIMESTAMP NOT NULL,
    price               NUMBER(12, 2) NOT NULL CHECK (price >= 0),
    freight_value       NUMBER(12, 2) NOT NULL CHECK (freight_value >= 0),
    CONSTRAINT order_items_pkey PRIMARY KEY (order_id, order_item_id)
);

CREATE INDEX order_items_product_id_idx ON olist.order_items (product_id);
CREATE INDEX order_items_seller_id_idx ON olist.order_items (seller_id);

CREATE TABLE olist.order_payments (
    order_id             VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.orders (order_id),
    payment_sequential   NUMBER(10) NOT NULL CHECK (payment_sequential >= 1),
    payment_type         VARCHAR2(30 CHAR) NOT NULL,
    payment_installments NUMBER(10) NOT NULL CHECK (payment_installments >= 0),
    payment_value        NUMBER(12, 2) NOT NULL CHECK (payment_value >= 0),
    CONSTRAINT order_payments_pkey PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE olist.order_reviews (
    review_id               VARCHAR2(32 CHAR) NOT NULL,
    order_id                VARCHAR2(32 CHAR) NOT NULL
        REFERENCES olist.orders (order_id),
    review_score            NUMBER(10) NOT NULL CHECK (review_score BETWEEN 1 AND 5),
    review_comment_title    VARCHAR2(1000 CHAR),
    review_comment_message  VARCHAR2(4000 CHAR),
    review_creation_date    TIMESTAMP NOT NULL,
    review_answer_timestamp TIMESTAMP,
    CONSTRAINT order_reviews_pkey PRIMARY KEY (review_id, order_id)
);
CREATE INDEX order_reviews_order_id_idx ON olist.order_reviews (order_id);

COMMENT ON COLUMN olist.products.product_name_lenght IS
    'CSV header spelling preserved; rename to product_name_length in Silver.';
COMMENT ON COLUMN olist.products.product_description_lenght IS
    'CSV header spelling preserved; rename to product_description_length in Silver.';
COMMENT ON COLUMN olist.customers.customer_unique_id IS
    'Repeated across orders for the same customer; deliberately not UNIQUE.';
COMMENT ON TABLE olist.order_reviews IS
    'review_id repeats in the source; (review_id, order_id) is unique in the profiled CSV.';

COMMIT;
