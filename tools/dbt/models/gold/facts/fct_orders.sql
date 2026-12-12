{{ config(
    partition_by=['months(order_purchase_timestamp)'],
    tblproperties={
        'format-version': '2',
        'write.format.default': 'parquet',
        'write.parquet.compression-codec': 'zstd',
        'write.target-file-size-bytes': '134217728',
        'write.distribution-mode': 'hash',
        'write.wap.enabled': 'true',
    }
) }}

with item_agg as (
    select
        order_id,
        count(*) as order_item_count,
        cast(sum(item_value) as decimal(18,2)) as item_value,
        cast(sum(freight_value) as decimal(18,2)) as freight_value
    from {{ gold_candidate('fct_order_items') }}
    group by order_id
), payment_agg as (
    select
        order_id,
        count(*) as payment_count,
        cast(sum(payment_value) as decimal(18,2)) as payment_value
    from {{ gold_candidate('fct_order_payments') }}
    group by order_id
), review_agg as (
    select
        order_id,
        count(*) as review_count,
        cast(avg(cast(review_score as decimal(4,2))) as decimal(4,2)) as average_review_score
    from {{ gold_candidate('fct_order_reviews') }}
    group by order_id
), base as (
    select
        o.order_id,
        o.customer_id,
        coalesce(c.customer_unique_id, o.customer_id) as customer_unique_id,
        coalesce(c.customer_state, 'UNKNOWN') as customer_state,
        coalesce(s.status_key, '__UNKNOWN__') as status_key,
        o.order_status,
        o.order_purchase_timestamp,
        o.order_approved_at,
        o.order_delivered_carrier_date,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        cast(date_format(cast(o.order_purchase_timestamp as date), 'yyyyMMdd') as int) as order_purchase_date_key,
        cast(date_format(cast(o.order_estimated_delivery_date as date), 'yyyyMMdd') as int) as estimated_delivery_date_key,
        cast(date_trunc('month', o.order_purchase_timestamp) as date) as order_purchase_month,
        cast(date_trunc('quarter', o.order_purchase_timestamp) as date) as order_purchase_quarter,
        i.order_item_count,
        i.item_value,
        i.freight_value,
        p.payment_count,
        p.payment_value,
        r.review_count,
        r.average_review_score
    from ({{ read_silver_for_gold('orders') }}) as o
    left join {{ gold_candidate('dim_customer') }} as c on c.customer_id = o.customer_id
    left join {{ gold_candidate('dim_order_status') }} as s on s.status_key = o.order_status
    left join item_agg as i on i.order_id = o.order_id
    left join payment_agg as p on p.order_id = o.order_id
    left join review_agg as r on r.order_id = o.order_id
), enriched as (
    select
        *,
        case when order_status = 'delivered' then true else false end as is_delivered,
        case when order_status = 'canceled' then true else false end as is_cancelled,
        case when order_status = 'unavailable' then true else false end as is_unavailable,
        case when order_status = 'delivered'
                  and order_delivered_customer_date is not null
                  and order_estimated_delivery_date is not null
             then true else false end as has_delivery_dates,
        case when order_status = 'delivered'
                  and order_delivered_customer_date is not null
                  and order_estimated_delivery_date is not null
             then greatest(0, datediff(cast(order_delivered_customer_date as date), cast(order_estimated_delivery_date as date)))
             else null end as delivery_delay_days
    from base
)
select
    order_id,
    customer_id,
    customer_unique_id,
    customer_state,
    status_key,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    order_purchase_date_key,
    estimated_delivery_date_key,
    order_purchase_month,
    order_purchase_quarter,
    coalesce(order_item_count, cast(0 as bigint)) as order_item_count,
    coalesce(item_value, cast(0 as decimal(18,2))) as item_value,
    coalesce(freight_value, cast(0 as decimal(18,2))) as freight_value,
    cast(coalesce(item_value, cast(0 as decimal(18,2))) + coalesce(freight_value, cast(0 as decimal(18,2))) as decimal(18,2)) as order_value,
    coalesce(payment_count, cast(0 as bigint)) as payment_count,
    coalesce(payment_value, cast(0 as decimal(18,2))) as payment_value,
    coalesce(review_count, cast(0 as bigint)) as review_count,
    average_review_score,
    is_delivered,
    is_cancelled,
    is_unavailable,
    has_delivery_dates,
    case when has_delivery_dates and delivery_delay_days = 0 then true else false end as is_delivered_on_time,
    delivery_delay_days,
    case
        when not has_delivery_dates then 'not_delivered_or_unknown'
        when delivery_delay_days = 0 then 'on_time'
        when delivery_delay_days between 1 and 3 then 'late_1_3d'
        when delivery_delay_days between 4 and 7 then 'late_4_7d'
        when delivery_delay_days between 8 and 14 then 'late_8_14d'
        else 'late_over_14d'
    end as delivery_delay_bucket,
    case when order_approved_at is not null
              and timestampdiff(SECOND, order_purchase_timestamp, order_approved_at) >= 0
         then cast(timestampdiff(SECOND, order_purchase_timestamp, order_approved_at) / 3600.0 as decimal(12,2))
         else null end as purchase_to_approved_hours,
    case when order_approved_at is not null
              and order_delivered_carrier_date is not null
              and timestampdiff(SECOND, order_approved_at, order_delivered_carrier_date) >= 0
         then cast(timestampdiff(SECOND, order_approved_at, order_delivered_carrier_date) / 3600.0 as decimal(12,2))
         else null end as approved_to_carrier_hours,
    case when order_delivered_carrier_date is not null
              and order_delivered_customer_date is not null
              and timestampdiff(SECOND, order_delivered_carrier_date, order_delivered_customer_date) >= 0
         then cast(timestampdiff(SECOND, order_delivered_carrier_date, order_delivered_customer_date) / 86400.0 as decimal(12,2))
         else null end as carrier_to_customer_exact_days,
    case when order_delivered_customer_date is not null
              and timestampdiff(SECOND, order_purchase_timestamp, order_delivered_customer_date) >= 0
         then cast(timestampdiff(SECOND, order_purchase_timestamp, order_delivered_customer_date) / 86400.0 as decimal(12,2))
         else null end as purchase_to_customer_exact_days,
    case when order_delivered_carrier_date is not null
              and datediff(cast(order_delivered_carrier_date as date), cast(order_purchase_timestamp as date)) >= 0
         then datediff(cast(order_delivered_carrier_date as date), cast(order_purchase_timestamp as date)) else null end as purchase_to_carrier_days,
    case when order_delivered_customer_date is not null
              and datediff(cast(order_delivered_customer_date as date), cast(order_purchase_timestamp as date)) >= 0
         then datediff(cast(order_delivered_customer_date as date), cast(order_purchase_timestamp as date)) else null end as purchase_to_customer_days,
    case when order_delivered_customer_date is not null
              and order_delivered_carrier_date is not null
              and datediff(cast(order_delivered_customer_date as date), cast(order_delivered_carrier_date as date)) >= 0
         then datediff(cast(order_delivered_customer_date as date), cast(order_delivered_carrier_date as date)) else null end as carrier_to_customer_days,
    case when order_estimated_delivery_date is not null
              and datediff(cast(order_estimated_delivery_date as date), cast(order_purchase_timestamp as date)) >= 0
         then datediff(cast(order_estimated_delivery_date as date), cast(order_purchase_timestamp as date)) else null end as estimated_delivery_days
from enriched
