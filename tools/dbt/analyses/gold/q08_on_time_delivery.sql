-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_delivery_performance order by order_purchase_month, customer_state;
