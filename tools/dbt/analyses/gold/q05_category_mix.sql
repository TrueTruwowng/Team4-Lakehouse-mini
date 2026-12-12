-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_category_share_monthly order by order_purchase_month, category_value_share desc;
