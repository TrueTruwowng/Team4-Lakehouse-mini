-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_product_sales order by rank_by_item_value;
