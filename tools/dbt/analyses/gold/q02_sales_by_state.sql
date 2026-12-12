-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_orders_by_state order by order_purchase_month, delivered_item_value desc;
