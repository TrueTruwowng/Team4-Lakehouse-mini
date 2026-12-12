-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_seller_sales order by seller_value_rank;
