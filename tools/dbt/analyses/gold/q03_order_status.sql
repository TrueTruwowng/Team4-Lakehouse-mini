-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_order_status order by order_purchase_month, status_order_count desc;
