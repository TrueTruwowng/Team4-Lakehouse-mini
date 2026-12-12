-- DU LIEU THU. Kiem tra du lieu thu KHONG co dong loi truoc khi nap. Moi dong ket qua: rule | vi pham (ky vong 0).
-- Quy tac lay tu cac rule DQ cua Silver (assert_silver_full_contract) va rang buoc cua bang OLIST.
SET ECHO OFF FEEDBACK OFF PAGESIZE 200 LINESIZE 200 VERIFY OFF TIMING OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
COLUMN rule FORMAT A78
COLUMN violations FORMAT 999,999,999

-- Bang gop tam (co chi muc) de moi kiem tra chay nhanh bang join/EXISTS thay vi NOT IN tren UNION ALL.
BEGIN FOR t IN (SELECT table_name FROM dba_tables WHERE owner = 'OLIST_TEST' AND table_name IN ('VAL_O','VAL_C','VAL_I','VAL_P')) LOOP
  EXECUTE IMMEDIATE 'DROP TABLE olist_test.' || t.table_name || ' PURGE'; END LOOP; END;
/
CREATE TABLE olist_test.val_o AS
SELECT 'seed' src, order_id, customer_id, order_status, order_purchase_timestamp p, order_approved_at a, order_delivered_carrier_date c, order_delivered_customer_date d, order_estimated_delivery_date e FROM olist_test.seed_orders
UNION ALL SELECT 'new', order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.new_orders
UNION ALL SELECT 'upd', order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date FROM olist_test.upd_orders;
CREATE INDEX olist_test.val_o_ix ON olist_test.val_o (order_id);
CREATE TABLE olist_test.val_c AS SELECT * FROM olist_test.seed_customers UNION ALL SELECT * FROM olist_test.new_customers;
CREATE INDEX olist_test.val_c_ix ON olist_test.val_c (customer_id);
CREATE TABLE olist_test.val_i AS SELECT * FROM olist_test.seed_items UNION ALL SELECT * FROM olist_test.new_items;
CREATE INDEX olist_test.val_i_ix ON olist_test.val_i (order_id);
CREATE TABLE olist_test.val_p AS SELECT * FROM olist_test.seed_payments UNION ALL SELECT * FROM olist_test.new_payments;
CREATE INDEX olist_test.val_p_ix ON olist_test.val_p (order_id);
EXEC DBMS_STATS.GATHER_SCHEMA_STATS('OLIST_TEST');

SELECT 'orders: status khong thuoc 8 gia tri hop le' rule, COUNT(*) violations FROM olist_test.val_o
  WHERE order_status NOT IN ('delivered','shipped','canceled','unavailable','invoiced','processing','created','approved')
UNION ALL SELECT 'orders: thieu truong bat buoc', COUNT(*) FROM olist_test.val_o WHERE order_id IS NULL OR customer_id IS NULL OR p IS NULL OR e IS NULL
UNION ALL SELECT 'orders: duyet truoc ngay mua', COUNT(*) FROM olist_test.val_o WHERE a IS NOT NULL AND a < p
UNION ALL SELECT 'orders: ban giao truoc duyet hoac truoc ngay mua', COUNT(*) FROM olist_test.val_o WHERE c IS NOT NULL AND (c < p OR (a IS NOT NULL AND c < a))
UNION ALL SELECT 'orders: giao khach truoc ban giao hoac truoc ngay mua', COUNT(*) FROM olist_test.val_o WHERE d IS NOT NULL AND (d < p OR (c IS NOT NULL AND d < c))
UNION ALL SELECT 'orders: delivered nhung thieu moc duyet/ban giao/giao', COUNT(*) FROM olist_test.val_o WHERE order_status = 'delivered' AND (a IS NULL OR c IS NULL OR d IS NULL)
UNION ALL SELECT 'orders: shipped nhung thieu moc hoac da co ngay giao', COUNT(*) FROM olist_test.val_o WHERE order_status = 'shipped' AND (a IS NULL OR c IS NULL OR d IS NOT NULL)
UNION ALL SELECT 'orders: chua giao ma co ngay giao khach', COUNT(*) FROM olist_test.val_o WHERE order_status <> 'delivered' AND d IS NOT NULL
UNION ALL SELECT 'orders: moc thoi gian vuot cutoff 2026-12-09 06:00', COUNT(*) FROM olist_test.val_o
  WHERE p > TIMESTAMP '2026-12-09 06:00:00' OR a > TIMESTAMP '2026-12-09 06:00:00' OR c > TIMESTAMP '2026-12-09 06:00:00' OR d > TIMESTAMP '2026-12-09 06:00:00'
UNION ALL SELECT 'orders: order_id trung giua seed/new', COUNT(*) FROM (SELECT order_id FROM olist_test.val_o WHERE src <> 'upd' GROUP BY order_id HAVING COUNT(*) > 1)
UNION ALL SELECT 'orders: order_id da co trong OLIST', COUNT(*) FROM olist_test.val_o v WHERE v.src <> 'upd' AND EXISTS (SELECT 1 FROM olist.orders o WHERE o.order_id = v.order_id)
UNION ALL SELECT 'customers: customer_id trung giua seed/new', COUNT(*) FROM (SELECT customer_id FROM olist_test.val_c GROUP BY customer_id HAVING COUNT(*) > 1)
UNION ALL SELECT 'customers: customer_id da co trong OLIST', COUNT(*) FROM olist_test.val_c v WHERE EXISTS (SELECT 1 FROM olist.customers c WHERE c.customer_id = v.customer_id)
UNION ALL SELECT 'customers: zip sai dinh dang / state khong 2 ky tu / city hoac unique_id rong', COUNT(*) FROM olist_test.val_c
  WHERE NOT REGEXP_LIKE(customer_zip_code_prefix, '^[0-9]{5}$') OR LENGTH(customer_state) <> 2 OR customer_city IS NULL OR customer_unique_id IS NULL
UNION ALL SELECT 'orders moi khong co customer tuong ung', COUNT(*) FROM olist_test.val_o o WHERE o.src <> 'upd' AND NOT EXISTS (SELECT 1 FROM olist_test.val_c c WHERE c.customer_id = o.customer_id)
UNION ALL SELECT 'upd: don khong ton tai trong seed', COUNT(*) FROM olist_test.upd_orders u WHERE NOT EXISTS (SELECT 1 FROM olist_test.seed_orders s WHERE s.order_id = u.order_id)
UNION ALL SELECT 'upd: doi customer_id / ngay mua / ngay du kien (chi duoc doi trang thai)', COUNT(*) FROM olist_test.upd_orders u JOIN olist_test.seed_orders s ON s.order_id = u.order_id
  WHERE u.customer_id <> s.customer_id OR u.order_purchase_timestamp <> s.order_purchase_timestamp OR u.order_estimated_delivery_date <> s.order_estimated_delivery_date
UNION ALL SELECT 'upd: khong doi trang thai', COUNT(*) FROM olist_test.upd_orders WHERE order_status = prev_status
UNION ALL SELECT 'items: gia/phi am hoac item_id < 1', COUNT(*) FROM olist_test.val_i WHERE price < 0 OR freight_value < 0 OR order_item_id < 1
UNION ALL SELECT 'items: product khong ton tai', COUNT(*) FROM olist_test.val_i i
  WHERE NOT EXISTS (SELECT 1 FROM olist.products p WHERE p.product_id = i.product_id) AND NOT EXISTS (SELECT 1 FROM olist_test.new_products p WHERE p.product_id = i.product_id)
UNION ALL SELECT 'items: seller khong ton tai', COUNT(*) FROM olist_test.val_i i
  WHERE NOT EXISTS (SELECT 1 FROM olist.sellers s WHERE s.seller_id = i.seller_id) AND NOT EXISTS (SELECT 1 FROM olist_test.new_sellers s WHERE s.seller_id = i.seller_id)
UNION ALL SELECT 'items: order_id khong thuoc seed/new', COUNT(*) FROM olist_test.val_i i WHERE NOT EXISTS (SELECT 1 FROM olist_test.val_o o WHERE o.order_id = i.order_id AND o.src <> 'upd')
UNION ALL SELECT 'orders moi khong co item', COUNT(*) FROM olist_test.val_o o WHERE o.src <> 'upd' AND NOT EXISTS (SELECT 1 FROM olist_test.val_i i WHERE i.order_id = o.order_id)
UNION ALL SELECT 'payments: type ngoai 5 gia tri / gia tri am / installments am', COUNT(*) FROM olist_test.val_p
  WHERE payment_type NOT IN ('credit_card','boleto','voucher','debit_card','not_defined') OR payment_value < 0 OR payment_installments < 0
UNION ALL SELECT 'payments: tong khac tong (price + freight) cua don', COUNT(*) FROM (
    SELECT order_id, SUM(price + freight_value) t FROM olist_test.val_i GROUP BY order_id) a
  JOIN (SELECT order_id, SUM(payment_value) pv FROM olist_test.val_p GROUP BY order_id) b ON a.order_id = b.order_id WHERE a.t <> b.pv
UNION ALL SELECT 'reviews: diem ngoai 1-5 hoac don khong thuoc new', COUNT(*) FROM olist_test.new_reviews r
  WHERE r.review_score NOT BETWEEN 1 AND 5 OR NOT EXISTS (SELECT 1 FROM olist_test.new_orders o WHERE o.order_id = r.order_id)
UNION ALL SELECT 'reviews: review_id trung voi OLIST', COUNT(*) FROM olist_test.new_reviews r WHERE EXISTS (SELECT 1 FROM olist.order_reviews x WHERE x.review_id = r.review_id)
UNION ALL SELECT 'reviews: tra loi truoc khi tao', COUNT(*) FROM olist_test.new_reviews WHERE review_answer_timestamp < review_creation_date
UNION ALL SELECT 'sellers moi: dia chi khong hop le', COUNT(*) FROM olist_test.new_sellers WHERE NOT REGEXP_LIKE(seller_zip_code_prefix, '^[0-9]{5}$') OR LENGTH(seller_state) <> 2
UNION ALL SELECT 'products moi: danh muc khong thuoc bang dich', COUNT(*) FROM olist_test.new_products p
  WHERE NOT EXISTS (SELECT 1 FROM olist.product_category_name_translation t WHERE t.product_category_name = p.product_category_name);
EXIT
