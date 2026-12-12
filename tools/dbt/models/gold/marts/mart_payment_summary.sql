with grouped as (
    select
        o.order_purchase_month,
        o.order_purchase_quarter,
        p.payment_type_key,
        coalesce(t.payment_type, 'Unknown') as payment_type,
        count(*) as payment_count,
        count(distinct p.order_id) as order_count,
        cast(sum(p.payment_value) as decimal(18,2)) as payment_value,
        cast(sum(case when p.payment_installments > 1 then 1 else 0 end) as bigint) as installment_payment_count,
        cast(sum(case when o.is_delivered then p.payment_value else cast(0 as decimal(18,2)) end) as decimal(18,2)) as delivered_payment_value
    from {{ gold_candidate('fct_order_payments') }} as p
    join {{ gold_candidate('fct_orders') }} as o on o.order_id = p.order_id
    left join {{ gold_candidate('dim_payment_type') }} as t on t.payment_type_key = p.payment_type_key
    group by
        o.order_purchase_month,
        o.order_purchase_quarter,
        p.payment_type_key,
        coalesce(t.payment_type, 'Unknown')
)
select
    order_purchase_month,
    order_purchase_quarter,
    payment_type_key,
    payment_type,
    payment_count,
    order_count,
    payment_value,
    cast(
        payment_value
        / nullif(sum(payment_value) over (partition by order_purchase_month), cast(0 as decimal(18,2)))
        as decimal(9,6)
    ) as payment_value_share,
    installment_payment_count,
    cast(
        cast(installment_payment_count as decimal(18,6))
        / cast(nullif(payment_count, 0) as decimal(18,6))
        as decimal(9,6)
    ) as installment_payment_rate,
    delivered_payment_value
from grouped
