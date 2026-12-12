with grouped as (
    select
        order_purchase_month,
        order_purchase_quarter,
        customer_state,
        count(*) as delivered_order_count,
        cast(sum(order_item_count) as bigint) as delivered_item_count,
        cast(sum(item_value) as decimal(18,2)) as delivered_item_value,
        cast(sum(freight_value) as decimal(18,2)) as delivered_freight_value,
        cast(sum(order_value) as decimal(18,2)) as delivered_order_value
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by order_purchase_month, order_purchase_quarter, customer_state
)
select
    order_purchase_month,
    order_purchase_quarter,
    customer_state,
    delivered_order_count,
    delivered_item_count,
    delivered_item_value,
    delivered_freight_value,
    delivered_order_value,
    cast(delivered_item_value / nullif(cast(delivered_order_count as decimal(18,2)), cast(0 as decimal(18,2))) as decimal(18,2)) as average_order_item_value,
    cast(delivered_freight_value / nullif(delivered_item_value, cast(0 as decimal(18,2))) as decimal(9,6)) as freight_to_item_ratio,
    cast(cast(delivered_order_count as decimal(18,6))
         / cast(nullif(sum(delivered_order_count) over (partition by order_purchase_month), 0) as decimal(18,6)) as decimal(9,6)) as state_order_share,
    cast(delivered_item_value
         / nullif(sum(delivered_item_value) over (partition by order_purchase_month), cast(0 as decimal(18,2))) as decimal(9,6)) as state_item_value_share
from grouped
