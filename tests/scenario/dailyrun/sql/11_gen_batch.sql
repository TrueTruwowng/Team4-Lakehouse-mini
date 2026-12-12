-- DU LIEU THU. Sinh mot lo don hang (orders, customers, items, payments, [reviews]) vao schema OLIST_TEST. KHONG sua OLIST.
-- Goi:  @11_gen_batch.sql <tag> <idp> <profile> <count> <win_start> <appr_max>
--   tag      seed|new                 hau to bang (seed_orders, new_orders, ...)
--   idp      S0|N1                    tien to sinh ID (ID = MD5 xac dinh, khong random)
--   profile  INFLIGHT|MIXED           ty le trang thai (xem status_profile)
--   count    so don
--   win_start  ngay bat dau cua cua so ngay mua, dang YYYY-MM-DD
--   appr_max   giay toi da tu mua den duyet (don chua giao)
SET ECHO OFF FEEDBACK ON TIMING ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DEFINE tag      = &1
DEFINE idp      = &2
DEFINE profile  = &3
DEFINE cnt      = &4
DEFINE win_start = &5
DEFINE appr_max = &6
-- Moc cat du lieu: moi su kien (mua, duyet, giao...) <= moc nay. Cung la "bay gio" cua ban du lieu thu.
DEFINE cutoff   = "2026-12-09 06:00:00"
COLUMN a_cnt NEW_VALUE a_cnt NOPRINT
COLUMN u_cnt NEW_VALUE u_cnt NOPRINT
COLUMN p_cnt NEW_VALUE p_cnt NOPRINT
SELECT COUNT(*) - 1 a_cnt FROM olist_test.src_addr;
SELECT COUNT(*) - 1 u_cnt FROM olist_test.src_unique;
SELECT COUNT(*) - 1 p_cnt FROM olist_test.pairs_all;

CREATE TABLE olist_test.&&tag._orders AS
WITH g AS (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= &&cnt),
r AS (
  SELECT n, ORA_HASH(n, 9999, 101) / 100 st_roll, ORA_HASH(n, 99, 102) late_roll,
         ORA_HASH(n, 100000, 103) / 100000 f1, ORA_HASH(n, 100000, 104) / 100000 f2, ORA_HASH(n, 100000, 105) / 100000 f3
  FROM g),
s AS (
  SELECT r.*, p.status,
         CASE WHEN r.late_roll < 15 THEN FLOOR(86400 * (8 + 8 * r.f1)) ELSE FLOOR(86400 * (1 + 8 * r.f1)) END lag_sec
  FROM r JOIN olist_test.status_profile p ON p.tag = '&&profile' AND r.st_roll >= p.lo AND r.st_roll < p.hi),
t AS (
  SELECT s.*, CASE status WHEN 'delivered' THEN lag_sec WHEN 'shipped' THEN 345600 ELSE 90000 END need_sec FROM s),
u AS (
  SELECT t.*,
         -- ngay mua trai deu tu win_start toi (cutoff - thoi gian can cho trang thai) de moi moc sau khong vuot cutoff
         FLOOR(((TO_DATE('&&cutoff', 'YYYY-MM-DD HH24:MI:SS') - TO_DATE('&&win_start', 'YYYY-MM-DD')) * 86400 - need_sec) * f2) off_sec
  FROM t),
v AS (
  SELECT u.*, TO_DATE('&&win_start', 'YYYY-MM-DD') + off_sec / 86400 purchase_d FROM u)
SELECT LOWER(RAWTOHEX(STANDARD_HASH('T200K-&&idp-ORD-' || n, 'MD5'))) order_id,
       LOWER(RAWTOHEX(STANDARD_HASH('T200K-&&idp-CUS-' || n, 'MD5'))) customer_id,
       status order_status,
       CAST(purchase_d AS TIMESTAMP) order_purchase_timestamp,
       CAST(CASE WHEN status = 'created' THEN NULL
                 WHEN status = 'canceled' AND f3 < 0.5 THEN NULL
                 WHEN status = 'delivered' THEN purchase_d + (600 + FLOOR(lag_sec * 0.03 * f1)) / 86400
                 ELSE purchase_d + (600 + FLOOR(&&appr_max * f1)) / 86400 END AS TIMESTAMP) order_approved_at,
       CAST(CASE WHEN status = 'delivered' THEN purchase_d + FLOOR(lag_sec * (0.25 + 0.2 * f3)) / 86400
                 WHEN status = 'shipped' THEN purchase_d + (600 + FLOOR(&&appr_max * f1) + 3600 + FLOOR(172800 * f3)) / 86400
                 END AS TIMESTAMP) order_delivered_carrier_date,
       CAST(CASE WHEN status = 'delivered' THEN purchase_d + lag_sec / 86400 END AS TIMESTAMP) order_delivered_customer_date,
       CAST(TRUNC(purchase_d) + 7 + ORA_HASH(n, 14, 108) AS TIMESTAMP) order_estimated_delivery_date,
       n, lag_sec
FROM v;
ALTER TABLE olist_test.&&tag._orders ADD CONSTRAINT &&tag._orders_pk PRIMARY KEY (order_id);

CREATE TABLE olist_test.&&tag._customers AS
WITH c AS (
  SELECT n, ORA_HASH(n, 99, 109) roll, ORA_HASH(n, 30000, 111) + 1 rpt_idx, ORA_HASH(n, &u_cnt, 112) + 1 ex_idx,
         ORA_HASH(n, &a_cnt, 110) + 1 addr_idx
  FROM olist_test.&&tag._orders)
SELECT LOWER(RAWTOHEX(STANDARD_HASH('T200K-&&idp-CUS-' || c.n, 'MD5'))) customer_id,
       CASE WHEN roll < 62 THEN LOWER(RAWTOHEX(STANDARD_HASH('T200K-&&idp-UNQ-' || c.n, 'MD5')))
            WHEN roll < 78 THEN LOWER(RAWTOHEX(STANDARD_HASH('T200K-RPT-' || rpt_idx, 'MD5')))
            ELSE u.customer_unique_id END customer_unique_id,
       COALESCE(a.zip, u.zip) customer_zip_code_prefix, COALESCE(a.city, u.city) customer_city, COALESCE(a.state, u.state) customer_state
FROM c
LEFT JOIN olist_test.src_addr a ON a.rn = CASE WHEN roll < 62 THEN addr_idx WHEN roll < 78 THEN ORA_HASH(rpt_idx, &a_cnt, 110) + 1 END
LEFT JOIN olist_test.src_unique u ON u.rn = ex_idx AND roll >= 78;
ALTER TABLE olist_test.&&tag._customers ADD CONSTRAINT &&tag._customers_pk PRIMARY KEY (customer_id);

CREATE TABLE olist_test.&&tag._items AS
SELECT o.order_id, k.k order_item_id, p.product_id, p.seller_id,
       o.order_purchase_timestamp + INTERVAL '3' DAY shipping_limit_date, p.price, p.freight_value
FROM olist_test.&&tag._orders o
JOIN (SELECT LEVEL k FROM dual CONNECT BY LEVEL <= 3) k
  ON k.k <= 1 + CASE WHEN ORA_HASH(o.n, 99, 113) >= 70 THEN 1 ELSE 0 END + CASE WHEN ORA_HASH(o.n, 99, 113) >= 90 THEN 1 ELSE 0 END
JOIN olist_test.pairs_all p ON p.rn = ORA_HASH(o.n * 10 + k.k, &p_cnt, 114) + 1;
ALTER TABLE olist_test.&&tag._items ADD CONSTRAINT &&tag._items_pk PRIMARY KEY (order_id, order_item_id);

CREATE TABLE olist_test.&&tag._payments AS
WITH tot AS (SELECT order_id, SUM(price + freight_value) total FROM olist_test.&&tag._items GROUP BY order_id),
x AS (
  SELECT o.order_id, tot.total, ORA_HASH(o.n, 99, 116) two_roll, ORA_HASH(o.n, 99, 115) ty_roll, 1 + ORA_HASH(o.n, 9, 117) inst
  FROM olist_test.&&tag._orders o JOIN tot ON tot.order_id = o.order_id)
SELECT order_id, 1 payment_sequential,
       CASE WHEN two_roll < 8 THEN 'voucher' WHEN ty_roll < 70 THEN 'credit_card' WHEN ty_roll < 90 THEN 'boleto'
            WHEN ty_roll < 95 THEN 'voucher' ELSE 'debit_card' END payment_type,
       CASE WHEN two_roll < 8 THEN 1 WHEN ty_roll < 70 THEN inst ELSE 1 END payment_installments,
       CASE WHEN two_roll < 8 THEN ROUND(total * 0.3, 2) ELSE total END payment_value
FROM x
UNION ALL
SELECT order_id, 2, 'credit_card', inst, total - ROUND(total * 0.3, 2) FROM x WHERE two_roll < 8;
ALTER TABLE olist_test.&&tag._payments ADD CONSTRAINT &&tag._payments_pk PRIMARY KEY (order_id, payment_sequential);

-- Review chi cho lo MIXED (don delivered ~80%, canceled/unavailable ~30%).
DEFINE has_reviews = "&&profile"
CREATE TABLE olist_test.&&tag._reviews AS
SELECT LOWER(RAWTOHEX(STANDARD_HASH('T200K-&&idp-REV-' || n, 'MD5'))) review_id, order_id,
       CASE WHEN sc < 55 THEN 5 WHEN sc < 75 THEN 4 WHEN sc < 85 THEN 3 WHEN sc < 90 THEN 2 ELSE 1 END review_score,
       CASE WHEN tx < 10 THEN 'recomendo' END review_comment_title,
       CASE WHEN tx < 10 THEN 'produto bom e entrega rapida' END review_comment_message,
       created review_creation_date,
       CASE WHEN an < 90 THEN LEAST(CAST(TO_DATE('&&cutoff', 'YYYY-MM-DD HH24:MI:SS') AS TIMESTAMP), created + NUMTODSINTERVAL(3600 + ORA_HASH(n, 172800, 122), 'SECOND')) END review_answer_timestamp
FROM (
  SELECT o.order_id, o.n, ORA_HASH(o.n, 99, 118) rv, ORA_HASH(o.n, 99, 119) sc, ORA_HASH(o.n, 99, 120) tx, ORA_HASH(o.n, 99, 121) an,
         LEAST(CAST(TO_DATE('&&cutoff', 'YYYY-MM-DD HH24:MI:SS') AS TIMESTAMP),
               CASE WHEN o.order_status = 'delivered' THEN o.order_delivered_customer_date + NUMTODSINTERVAL(3600 + ORA_HASH(o.n, 259200, 123), 'SECOND')
                    ELSE o.order_purchase_timestamp + NUMTODSINTERVAL(172800 + ORA_HASH(o.n, 86400, 124), 'SECOND') END) created,
         o.order_status
  FROM olist_test.&&tag._orders o)
WHERE '&&has_reviews' = 'MIXED' AND ((order_status = 'delivered' AND rv < 80) OR (order_status IN ('canceled', 'unavailable') AND rv < 30));
ALTER TABLE olist_test.&&tag._reviews ADD CONSTRAINT &&tag._reviews_pk PRIMARY KEY (review_id, order_id);

SELECT '&&tag: orders=' || (SELECT COUNT(*) FROM olist_test.&&tag._orders) || ' customers=' || (SELECT COUNT(*) FROM olist_test.&&tag._customers)
    || ' items=' || (SELECT COUNT(*) FROM olist_test.&&tag._items) || ' payments=' || (SELECT COUNT(*) FROM olist_test.&&tag._payments)
    || ' reviews=' || (SELECT COUNT(*) FROM olist_test.&&tag._reviews) AS batch_ready FROM dual;
EXIT
