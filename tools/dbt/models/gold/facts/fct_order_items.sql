select
    concat(i.order_id, ':', cast(i.order_item_id as string)) as order_item_key,
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    cast(date_format(cast(o.order_purchase_timestamp as date), 'yyyyMMdd') as int) as order_purchase_date_key,
    cast(i.price as decimal(18,2)) as item_value,
    cast(i.freight_value as decimal(18,2)) as freight_value
from ({{ read_silver_for_gold('order_items') }}) as i
left join ({{ read_silver_for_gold('orders') }}) as o
  on o.order_id = i.order_id
