with grouped as (
    select
        coalesce(p.category_key, '__UNKNOWN__') as category_key,
        p.product_category_name,
        coalesce(p.product_category_name_english, 'Unknown') as product_category_name_english,
        count(distinct i.product_id) as distinct_product_count,
        count(distinct i.order_id) as delivered_order_count,
        count(*) as delivered_item_count,
        cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value,
        cast(sum(i.freight_value) as decimal(18,2)) as delivered_freight_value
    from {{ gold_candidate('fct_order_items') }} as i
    join {{ gold_candidate('fct_orders') }} as o on o.order_id = i.order_id
    left join {{ gold_candidate('dim_product') }} as p on p.product_id = i.product_id
    where o.is_delivered
    group by
        coalesce(p.category_key, '__UNKNOWN__'),
        p.product_category_name,
        coalesce(p.product_category_name_english, 'Unknown')
)
select
    category_key,
    product_category_name,
    product_category_name_english,
    distinct_product_count,
    delivered_order_count,
    delivered_item_count,
    delivered_item_value,
    delivered_freight_value,
    row_number() over (order by delivered_order_count desc, category_key asc) as rank_by_orders,
    row_number() over (order by delivered_item_count desc, category_key asc) as rank_by_items,
    row_number() over (order by delivered_item_value desc, category_key asc) as rank_by_item_value
from grouped
