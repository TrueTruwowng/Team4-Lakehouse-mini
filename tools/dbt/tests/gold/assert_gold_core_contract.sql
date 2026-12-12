{{ config(tags=['gold_core'], severity='error') }}

with expected as (
  select
    o.order_id,
    coalesce(i.item_count, cast(0 as bigint)) as order_item_count,
    coalesce(i.item_value, cast(0 as decimal(18, 2))) as item_value,
    coalesce(i.freight_value, cast(0 as decimal(18, 2))) as freight_value,
    coalesce(p.payment_count, cast(0 as bigint)) as payment_count,
    coalesce(p.payment_value, cast(0 as decimal(18, 2))) as payment_value,
    coalesce(r.review_count, cast(0 as bigint)) as review_count,
    r.average_review_score
  from ({{ read_silver_for_gold('orders') }}) o
  left join (
    select
      order_id,
      count(*) as item_count,
      cast(sum(price) as decimal(18, 2)) as item_value,
      cast(sum(freight_value) as decimal(18, 2)) as freight_value
    from ({{ read_silver_for_gold('order_items') }}) x
    group by order_id
  ) i
    on i.order_id = o.order_id
  left join (
    select
      order_id,
      count(*) as payment_count,
      cast(sum(payment_value) as decimal(18, 2)) as payment_value
    from ({{ read_silver_for_gold('order_payments') }}) x
    group by order_id
  ) p
    on p.order_id = o.order_id
  left join (
    select
      order_id,
      count(*) as review_count,
      cast(avg(cast(review_score as decimal(4, 2))) as decimal(4, 2)) as average_review_score
    from ({{ read_silver_for_gold('order_reviews') }}) x
    group by order_id
  ) r
    on r.order_id = o.order_id
),

actual as (
  select
    order_id,
    order_item_count,
    item_value,
    freight_value,
    payment_count,
    payment_value,
    review_count,
    average_review_score
  from {{ gold_candidate('fct_orders') }}
),

differences as (
  (
    select * from expected
    except all
    select * from actual
  )
  union all
  (
    select * from actual
    except all
    select * from expected
  )
)

select
  'order_aggregate_payload' as rule,
  order_id as business_key
from differences

union all

select
  'order_value_formula',
  order_id
from {{ gold_candidate('fct_orders') }}
where order_value <> item_value + freight_value
