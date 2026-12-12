with monthly as (
    select
        order_purchase_month,
        order_purchase_quarter,
        case when order_purchase_month between date '2017-01-01' and date '2018-08-01'
             then true else false end as is_complete_month,
        count(*) as delivered_order_count,
        cast(sum(order_item_count) as bigint) as delivered_item_count,
        cast(sum(item_value) as decimal(18,2)) as delivered_item_value,
        cast(sum(freight_value) as decimal(18,2)) as delivered_freight_value,
        cast(sum(order_value) as decimal(18,2)) as delivered_order_value
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by order_purchase_month, order_purchase_quarter
)
select
    curr.order_purchase_month,
    curr.order_purchase_quarter,
    curr.is_complete_month,
    curr.delivered_order_count,
    curr.delivered_item_count,
    curr.delivered_item_value,
    curr.delivered_freight_value,
    curr.delivered_order_value,
    cast(curr.delivered_item_value / nullif(cast(curr.delivered_order_count as decimal(18,2)), cast(0 as decimal(18,2))) as decimal(18,2)) as average_order_item_value,
    cast(curr.delivered_freight_value / nullif(curr.delivered_item_value, cast(0 as decimal(18,2))) as decimal(9,6)) as freight_to_item_ratio,
    case when curr.is_complete_month and prev.is_complete_month and prev.delivered_order_count > 0
         then cast((cast(curr.delivered_order_count - prev.delivered_order_count as decimal(18,6)))
                   / cast(prev.delivered_order_count as decimal(18,6)) as decimal(12,6))
         else null end as order_growth_mom,
    case when curr.is_complete_month and prev.is_complete_month and prev.delivered_item_value > cast(0 as decimal(18,2))
         then cast((curr.delivered_item_value - prev.delivered_item_value)
                   / prev.delivered_item_value as decimal(12,6))
         else null end as item_value_growth_mom
from monthly as curr
left join monthly as prev
  on prev.order_purchase_month = add_months(curr.order_purchase_month, -1)
