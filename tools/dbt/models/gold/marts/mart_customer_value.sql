with per_customer as (
    select
        customer_unique_id,
        max_by(customer_state, struct(order_purchase_timestamp, order_id)) as customer_state,
        count(*) as delivered_order_count,
        cast(sum(item_value) as decimal(18,2)) as delivered_item_value,
        cast(sum(freight_value) as decimal(18,2)) as delivered_freight_value,
        case when count(*) >= 2 then true else false end as is_repeat_customer,
        case when count(*) >= 2 then 'repeat' else 'one_time' end as customer_segment,
        min(order_purchase_timestamp) as first_order_timestamp,
        max(order_purchase_timestamp) as last_order_timestamp
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by customer_unique_id
)
select
    customer_unique_id,
    customer_state,
    delivered_order_count,
    delivered_item_value,
    delivered_freight_value,
    cast(delivered_item_value / nullif(cast(delivered_order_count as decimal(18,2)), cast(0 as decimal(18,2))) as decimal(18,2)) as average_order_item_value,
    is_repeat_customer,
    customer_segment,
    first_order_timestamp,
    last_order_timestamp,
    cast(count(*) over (partition by customer_segment) as bigint) as segment_customer_count,
    cast(
        cast(sum(case when is_repeat_customer then 1 else 0 end) over () as decimal(18,6))
        / cast(nullif(count(*) over (), 0) as decimal(18,6))
        as decimal(9,6)
    ) as repeat_customer_rate,
    cast(
        sum(delivered_item_value) over (partition by customer_segment)
        / cast(nullif(count(*) over (partition by customer_segment), 0) as decimal(18,2))
        as decimal(18,2)
    ) as segment_avg_customer_value,
    cast(
        sum(delivered_item_value) over (partition by customer_segment)
        / nullif(sum(delivered_item_value) over (), cast(0 as decimal(18,2)))
        as decimal(9,6)
    ) as segment_value_share,
    cast(
        cast(sum(delivered_order_count) over (partition by customer_segment) as decimal(18,4))
        / cast(nullif(count(*) over (partition by customer_segment), 0) as decimal(18,4))
        as decimal(12,4)
    ) as segment_avg_orders_per_customer
from per_customer
