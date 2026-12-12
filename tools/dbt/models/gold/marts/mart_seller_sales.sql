with grouped as (
    select
        i.seller_id,
        coalesce(s.seller_city, 'UNKNOWN') as seller_city,
        coalesce(s.seller_state, 'UNKNOWN') as seller_state,
        count(*) as delivered_item_count,
        count(distinct i.order_id) as delivered_order_count,
        count(distinct o.customer_unique_id) as delivered_unique_customer_count,
        cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value,
        cast(sum(i.freight_value) as decimal(18,2)) as delivered_freight_value
    from {{ gold_candidate('fct_order_items') }} as i
    join {{ gold_candidate('fct_orders') }} as o on o.order_id = i.order_id
    left join {{ gold_candidate('dim_seller') }} as s on s.seller_id = i.seller_id
    where o.is_delivered
    group by
        i.seller_id,
        coalesce(s.seller_city, 'UNKNOWN'),
        coalesce(s.seller_state, 'UNKNOWN')
), ranked as (
    select
        *,
        row_number() over (order by delivered_item_value desc, seller_id asc) as seller_value_rank,
        cast(count(*) over () as bigint) as active_seller_count,
        cast(sum(delivered_item_value) over () as decimal(18,2)) as total_delivered_item_value
    from grouped
), flagged as (
    select
        *,
        case when seller_value_rank <= cast(ceil(0.10 * active_seller_count) as int)
             then true else false end as is_top_10pct_seller
    from ranked
)
select
    seller_id,
    seller_city,
    seller_state,
    delivered_item_count,
    delivered_order_count,
    delivered_unique_customer_count,
    delivered_item_value,
    delivered_freight_value,
    cast(delivered_item_value / nullif(total_delivered_item_value, cast(0 as decimal(18,2))) as decimal(9,6)) as seller_value_share,
    seller_value_rank,
    active_seller_count,
    is_top_10pct_seller,
    cast(
        sum(case when is_top_10pct_seller then delivered_item_value else cast(0 as decimal(18,2)) end) over ()
        / nullif(total_delivered_item_value, cast(0 as decimal(18,2)))
        as decimal(9,6)
    ) as top_10pct_value_share
from flagged
