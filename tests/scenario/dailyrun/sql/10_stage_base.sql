-- DU LIEU THU (scale 200k). Chi ghi vao schema OLIST_TEST; KHONG sua bang OLIST.
-- 10: tao schema thu, bang danh so nguon (dia chi, khach co san, cap san pham-seller), seller/product moi, bang ty le trang thai.
SET ECHO OFF FEEDBACK ON TIMING ON SERVEROUTPUT ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM dba_users WHERE username = 'OLIST_TEST';
  IF n = 0 THEN
    EXECUTE IMMEDIATE 'CREATE USER olist_test NO AUTHENTICATION DEFAULT TABLESPACE users QUOTA UNLIMITED ON users';
  END IF;
  -- chay lai duoc: bo bang/view thu cu cua chinh schema thu
  FOR v IN (SELECT view_name FROM dba_views WHERE owner = 'OLIST_TEST') LOOP
    EXECUTE IMMEDIATE 'DROP VIEW olist_test.' || v.view_name;
  END LOOP;
  FOR t IN (SELECT table_name FROM dba_tables WHERE owner = 'OLIST_TEST') LOOP
    EXECUTE IMMEDIATE 'DROP TABLE olist_test.' || t.table_name || ' PURGE';
  END LOOP;
END;
/

-- Ty le trang thai theo profile (roll 0..99.99). INFLIGHT = don dang xu ly (de sau do cap nhat trang thai); MIXED = don moi day du.
CREATE TABLE olist_test.status_profile (tag VARCHAR2(10), lo NUMBER, hi NUMBER, status VARCHAR2(20));
INSERT INTO olist_test.status_profile VALUES ('INFLIGHT',  0, 10, 'created');
INSERT INTO olist_test.status_profile VALUES ('INFLIGHT', 10, 25, 'approved');
INSERT INTO olist_test.status_profile VALUES ('INFLIGHT', 25, 45, 'invoiced');
INSERT INTO olist_test.status_profile VALUES ('INFLIGHT', 45, 65, 'processing');
INSERT INTO olist_test.status_profile VALUES ('INFLIGHT', 65, 100.01, 'shipped');
INSERT INTO olist_test.status_profile VALUES ('MIXED',  0, 70, 'delivered');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 70, 78, 'shipped');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 78, 83, 'invoiced');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 83, 87, 'processing');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 87, 91, 'approved');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 91, 93, 'created');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 93, 98, 'canceled');
INSERT INTO olist_test.status_profile VALUES ('MIXED', 98, 100.01, 'unavailable');
COMMIT;

-- Chuyen trang thai khi cap nhat (roll 0..99.99): moi don trong profile INFLIGHT deu doi trang thai.
CREATE TABLE olist_test.status_transition (cur VARCHAR2(20), lo NUMBER, hi NUMBER, tgt VARCHAR2(20));
INSERT INTO olist_test.status_transition VALUES ('created',    0,  55, 'approved');
INSERT INTO olist_test.status_transition VALUES ('created',   55,  75, 'invoiced');
INSERT INTO olist_test.status_transition VALUES ('created',   75,  90, 'processing');
INSERT INTO olist_test.status_transition VALUES ('created',   90, 100.01, 'canceled');
INSERT INTO olist_test.status_transition VALUES ('approved',   0,  35, 'invoiced');
INSERT INTO olist_test.status_transition VALUES ('approved',  35,  65, 'processing');
INSERT INTO olist_test.status_transition VALUES ('approved',  65,  92, 'shipped');
INSERT INTO olist_test.status_transition VALUES ('approved',  92, 100.01, 'canceled');
INSERT INTO olist_test.status_transition VALUES ('invoiced',   0,  40, 'processing');
INSERT INTO olist_test.status_transition VALUES ('invoiced',  40,  90, 'shipped');
INSERT INTO olist_test.status_transition VALUES ('invoiced',  90, 100.01, 'canceled');
INSERT INTO olist_test.status_transition VALUES ('processing', 0,  50, 'shipped');
INSERT INTO olist_test.status_transition VALUES ('processing',50,  95, 'delivered');
INSERT INTO olist_test.status_transition VALUES ('processing',95, 100.01, 'canceled');
INSERT INTO olist_test.status_transition VALUES ('shipped',    0,  97, 'delivered');
INSERT INTO olist_test.status_transition VALUES ('shipped',   97, 100.01, 'canceled');
COMMIT;

-- Nguon tham chieu (chi doc OLIST): moi khach 1 dong, dia chi duy nhat, cap san pham-seller (gia trung vi), seller, danh muc.
CREATE TABLE olist_test.src_unique AS
SELECT ROW_NUMBER() OVER (ORDER BY customer_unique_id) rn, customer_unique_id, zip, city, state
FROM (SELECT customer_unique_id, customer_zip_code_prefix zip, customer_city city, customer_state state,
             ROW_NUMBER() OVER (PARTITION BY customer_unique_id ORDER BY customer_id) k
      FROM olist.customers) WHERE k = 1;
CREATE TABLE olist_test.src_addr AS
SELECT ROW_NUMBER() OVER (ORDER BY zip, city, state) rn, zip, city, state
FROM (SELECT DISTINCT customer_zip_code_prefix zip, customer_city city, customer_state state FROM olist.customers);
CREATE TABLE olist_test.src_sellers AS
SELECT ROW_NUMBER() OVER (ORDER BY seller_id) rn, seller_id FROM olist.sellers;
CREATE TABLE olist_test.src_cat AS
SELECT ROW_NUMBER() OVER (ORDER BY product_category_name) rn, product_category_name FROM olist.product_category_name_translation;
CREATE TABLE olist_test.src_pairs AS
SELECT ROW_NUMBER() OVER (ORDER BY product_id, seller_id) rn, product_id, seller_id,
       ROUND(MEDIAN(price), 2) price, ROUND(MEDIAN(freight_value), 2) freight_value
FROM olist.order_items GROUP BY product_id, seller_id;

COLUMN a_cnt NEW_VALUE a_cnt NOPRINT
COLUMN s_cnt NEW_VALUE s_cnt NOPRINT
COLUMN c_cnt NEW_VALUE c_cnt NOPRINT
COLUMN pb_cnt NEW_VALUE pb_cnt NOPRINT
SELECT COUNT(*) - 1 a_cnt FROM olist_test.src_addr;
SELECT COUNT(*) - 1 s_cnt FROM olist_test.src_sellers;
SELECT COUNT(*) - 1 c_cnt FROM olist_test.src_cat;
SELECT COUNT(*) pb_cnt FROM olist_test.src_pairs;

-- 50 seller moi, 300 product moi (danh muc va dia chi lay tu bo co san; KHONG tao danh muc/geo moi).
CREATE TABLE olist_test.new_sellers AS
SELECT LOWER(RAWTOHEX(STANDARD_HASH('T200K-SEL-' || n, 'MD5'))) seller_id,
       a.zip seller_zip_code_prefix, a.city seller_city, a.state seller_state
FROM (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= 50) g
JOIN olist_test.src_addr a ON a.rn = ORA_HASH(g.n, &a_cnt, 201) + 1;

CREATE TABLE olist_test.new_products AS
SELECT LOWER(RAWTOHEX(STANDARD_HASH('T200K-PRD-' || n, 'MD5'))) product_id,
       c.product_category_name,
       20 + ORA_HASH(n, 40, 211) product_name_lenght, 100 + ORA_HASH(n, 2000, 212) product_description_lenght,
       1 + ORA_HASH(n, 7, 213) product_photos_qty, 100 + ORA_HASH(n, 9900, 214) product_weight_g,
       10 + ORA_HASH(n, 90, 215) product_length_cm, 5 + ORA_HASH(n, 45, 216) product_height_cm, 10 + ORA_HASH(n, 60, 217) product_width_cm
FROM (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= 300) g
JOIN olist_test.src_cat c ON c.rn = ORA_HASH(g.n, &c_cnt, 210) + 1;

-- Moi product moi duoc ban boi 2 seller (1 seller moi + 1 seller co san): 600 cap moi, gia 10..500, phi ship 5..50.
CREATE TABLE olist_test.new_pairs AS
SELECT &pb_cnt + ROW_NUMBER() OVER (ORDER BY product_id, seller_id) rn, product_id, seller_id, price, freight_value
FROM (
  SELECT p.product_id, s.seller_id,
         ROUND(10 + ORA_HASH(p.product_id || '1', 49000, 204) / 100, 2) price,
         ROUND(5 + ORA_HASH(p.product_id || '1', 4500, 205) / 100, 2) freight_value
  FROM (SELECT product_id, ROW_NUMBER() OVER (ORDER BY product_id) j FROM olist_test.new_products) p
  JOIN (SELECT seller_id, ROW_NUMBER() OVER (ORDER BY seller_id) j FROM olist_test.new_sellers) s ON s.j = MOD(p.j - 1, 50) + 1
  UNION ALL
  SELECT p.product_id, s.seller_id,
         ROUND(10 + ORA_HASH(p.product_id || '2', 49000, 204) / 100, 2),
         ROUND(5 + ORA_HASH(p.product_id || '2', 4500, 205) / 100, 2)
  FROM olist_test.new_products p
  JOIN olist_test.src_sellers s ON s.rn = ORA_HASH(p.product_id, &s_cnt, 206) + 1);

CREATE TABLE olist_test.pairs_all AS
SELECT rn, product_id, seller_id, price, freight_value FROM olist_test.src_pairs
UNION ALL SELECT rn, product_id, seller_id, price, freight_value FROM olist_test.new_pairs;
CREATE UNIQUE INDEX olist_test.pairs_all_pk ON olist_test.pairs_all (rn);
CREATE UNIQUE INDEX olist_test.src_unique_pk ON olist_test.src_unique (rn);
CREATE UNIQUE INDEX olist_test.src_addr_pk ON olist_test.src_addr (rn);

SELECT 'src_unique=' || (SELECT COUNT(*) FROM olist_test.src_unique) || ' src_addr=' || (SELECT COUNT(*) FROM olist_test.src_addr)
    || ' pairs_all=' || (SELECT COUNT(*) FROM olist_test.pairs_all) || ' new_sellers=' || (SELECT COUNT(*) FROM olist_test.new_sellers)
    || ' new_products=' || (SELECT COUNT(*) FROM olist_test.new_products) || ' new_pairs=' || (SELECT COUNT(*) FROM olist_test.new_pairs) AS base_ready
FROM dual;
EXIT
