select
    order_purchase_month,
    order_purchase_quarter,
    customer_state,
    count(*) as delivered_order_count,
    cast(sum(case when has_delivery_dates then 1 else 0 end) as bigint) as evaluable_order_count,
    cast(sum(case when is_delivered_on_time then 1 else 0 end) as bigint) as on_time_order_count,
    cast(sum(case when has_delivery_dates and not is_delivered_on_time then 1 else 0 end) as bigint) as late_order_count,
    cast(
        cast(sum(case when is_delivered_on_time then 1 else 0 end) as decimal(18,6))
        / cast(nullif(sum(case when has_delivery_dates then 1 else 0 end), 0) as decimal(18,6))
        as decimal(9,6)
    ) as on_time_rate,
    cast(avg(case when has_delivery_dates then cast(delivery_delay_days as decimal(12,2)) end) as decimal(12,2)) as average_delay_days,
    cast(percentile(case when has_delivery_dates then cast(delivery_delay_days as double) end, 0.5) as decimal(12,2)) as median_delay_days
from {{ gold_candidate('fct_orders') }}
where is_delivered
group by order_purchase_month, order_purchase_quarter, customer_state
