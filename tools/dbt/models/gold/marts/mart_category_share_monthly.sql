with grouped as (
    select
        o.order_purchase_month,
        o.order_purchase_quarter,
        coalesce(p.category_key, '__UNKNOWN__') as category_key,
        coalesce(p.product_category_name_english, 'Unknown') as product_category_name_english,
        count(distinct i.order_id) as delivered_order_count,
        count(*) as delivered_item_count,
        cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value
    from {{ gold_candidate('fct_order_items') }} as i
    join {{ gold_candidate('fct_orders') }} as o on o.order_id = i.order_id
    left join {{ gold_candidate('dim_product') }} as p on p.product_id = i.product_id
    where o.is_delivered
    group by
        o.order_purchase_month,
        o.order_purchase_quarter,
        coalesce(p.category_key, '__UNKNOWN__'),
        coalesce(p.product_category_name_english, 'Unknown')
)
select
    order_purchase_month,
    order_purchase_quarter,
    category_key,
    product_category_name_english,
    delivered_order_count,
    delivered_item_count,
    delivered_item_value,
    cast(cast(delivered_item_count as decimal(18,6))
         / cast(nullif(sum(delivered_item_count) over (partition by order_purchase_month), 0) as decimal(18,6)) as decimal(9,6)) as category_item_share,
    cast(delivered_item_value
         / nullif(sum(delivered_item_value) over (partition by order_purchase_month), cast(0 as decimal(18,2))) as decimal(9,6)) as category_value_share
from grouped
