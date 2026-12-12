-- Trino / DBeaver: business rules and M01–M40 follow CĐTN marts.
select * from iceberg.gold.mart_delivery_review order by bucket_sort_order;
