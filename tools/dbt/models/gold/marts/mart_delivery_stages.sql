with base as (
    select
        case when delivery_delay_days = 0 then 'on_time' else 'late' end as delivery_timeliness,
        purchase_to_approved_hours,
        approved_to_carrier_hours,
        carrier_to_customer_exact_days,
        purchase_to_customer_exact_days
    from {{ gold_candidate('fct_orders') }}
    where has_delivery_dates
)
select
    delivery_timeliness,
    count(*) as evaluable_order_count,
    cast(count(purchase_to_approved_hours) as bigint) as approved_stage_valid_count,
    cast(percentile(cast(purchase_to_approved_hours as double), 0.5) as decimal(12,2)) as median_purchase_to_approved_hours,
    cast(count(approved_to_carrier_hours) as bigint) as carrier_stage_valid_count,
    cast(percentile(cast(approved_to_carrier_hours as double), 0.5) as decimal(12,2)) as median_approved_to_carrier_hours,
    cast(count(carrier_to_customer_exact_days) as bigint) as delivery_stage_valid_count,
    cast(percentile(cast(carrier_to_customer_exact_days as double), 0.5) as decimal(12,2)) as median_carrier_to_customer_days,
    cast(count(purchase_to_customer_exact_days) as bigint) as total_delivery_valid_count,
    cast(percentile(cast(purchase_to_customer_exact_days as double), 0.5) as decimal(12,2)) as median_purchase_to_customer_days
from base
group by delivery_timeliness
