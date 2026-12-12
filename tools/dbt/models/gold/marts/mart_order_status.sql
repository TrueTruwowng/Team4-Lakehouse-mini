with grouped as (
    select
        order_purchase_month,
        order_purchase_quarter,
        order_status,
        count(*) as status_order_count,
        cast(sum(item_value) as decimal(18,2)) as status_item_value,
        cast(sum(order_value) as decimal(18,2)) as status_order_value
    from {{ gold_candidate('fct_orders') }}
    group by order_purchase_month, order_purchase_quarter, order_status
)
select
    order_purchase_month,
    order_purchase_quarter,
    order_status,
    cast(sum(status_order_count) over (partition by order_purchase_month) as bigint) as month_total_orders,
    status_order_count,
    cast(cast(status_order_count as decimal(18,6))
         / cast(nullif(sum(status_order_count) over (partition by order_purchase_month), 0) as decimal(18,6)) as decimal(9,6)) as status_order_share,
    status_item_value,
    status_order_value
from grouped
