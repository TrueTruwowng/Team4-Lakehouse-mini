-- DU LIEU THU. Tao bang UPD_ORDERS = anh dong day du CUA CAC DON SEED sau khi cap nhat TRANG THAI (don dang xu ly -> buoc ke tiep).
-- Chi doi trang thai va cac moc thoi gian di kem (duyet / ban giao van chuyen / giao khach). Khong doi gia, khach hang hay mon hang.
SET ECHO OFF FEEDBACK ON TIMING ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
DEFINE cutoff = "2026-12-09 06:00:00"

BEGIN EXECUTE IMMEDIATE 'DROP TABLE olist_test.upd_orders PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;
/
CREATE TABLE olist_test.upd_orders AS
WITH s AS (
  SELECT o.*, ORA_HASH(o.n, 9999, 301) / 100 t_roll,
         ORA_HASH(o.n, 100000, 302) / 100000 g1, ORA_HASH(o.n, 100000, 303) / 100000 g2, ORA_HASH(o.n, 100000, 304) / 100000 g3,
         (TO_DATE('&&cutoff', 'YYYY-MM-DD HH24:MI:SS') - CAST(o.order_purchase_timestamp AS DATE)) * 86400 a_sec
  FROM olist_test.seed_orders o),
m AS (
  SELECT s.*, tr.tgt FROM s JOIN olist_test.status_transition tr ON tr.cur = s.order_status AND s.t_roll >= tr.lo AND s.t_roll < tr.hi),
d AS (
  SELECT m.*,
         -- duyet: giu moc cu; don 'created' len trang thai khac (khong phai canceled) thi moi co moc duyet
         COALESCE(m.order_approved_at,
                  CASE WHEN m.tgt <> 'canceled' THEN CAST(CAST(m.order_purchase_timestamp AS DATE) + (600 + FLOOR(14400 * m.g1)) / 86400 AS TIMESTAMP) END) appr
  FROM m),
e AS (
  SELECT d.*,
         COALESCE(d.order_delivered_carrier_date,
                  CASE WHEN d.tgt IN ('shipped', 'delivered') THEN CAST(CAST(d.appr AS DATE) + (3600 + FLOOR(0.2 * d.a_sec * d.g2)) / 86400 AS TIMESTAMP) END) carr
  FROM d)
SELECT order_id, customer_id, tgt order_status, order_purchase_timestamp, appr order_approved_at, carr order_delivered_carrier_date,
       CASE WHEN tgt = 'delivered' THEN CAST(CAST(carr AS DATE) + (3600 + FLOOR(0.3 * a_sec * g3)) / 86400 AS TIMESTAMP) END order_delivered_customer_date,
       order_estimated_delivery_date, n, order_status AS prev_status
FROM e;
ALTER TABLE olist_test.upd_orders ADD CONSTRAINT upd_orders_pk PRIMARY KEY (order_id);

SELECT prev_status || ' -> ' || order_status AS transition, COUNT(*) AS n
FROM olist_test.upd_orders GROUP BY prev_status, order_status ORDER BY 1;
SELECT 'upd_orders=' || COUNT(*) AS upd_total FROM olist_test.upd_orders;
EXIT
