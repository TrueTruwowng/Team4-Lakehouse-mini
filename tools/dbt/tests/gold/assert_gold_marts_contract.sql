{{ config(tags=['gold_marts']) }}
-- Star-schema and M01–M40 Gold consistency checks. A non-empty result fails the test.
with order_dupes as (
    select 'fct_orders_duplicate' as rule, order_id as business_key
    from {{ gold_candidate('fct_orders') }} group by order_id having count(*) > 1
), item_dupes as (
    select 'fct_order_items_duplicate' as rule, order_item_key as business_key
    from {{ gold_candidate('fct_order_items') }} group by order_item_key having count(*) > 1
), payment_dupes as (
    select 'fct_order_payments_duplicate' as rule, payment_key as business_key
    from {{ gold_candidate('fct_order_payments') }} group by payment_key having count(*) > 1
), review_dupes as (
    select 'fct_order_reviews_duplicate' as rule, review_key as business_key
    from {{ gold_candidate('fct_order_reviews') }} group by review_key having count(*) > 1
), order_value_bad as (
    select 'fct_orders_value_formula' as rule, order_id as business_key
    from {{ gold_candidate('fct_orders') }}
    where order_value <> item_value + freight_value
       or item_value < 0 or freight_value < 0 or order_item_count < 0
       or (is_delivered_on_time and not has_delivery_dates)
       or (has_delivery_dates and (delivery_delay_days is null or delivery_delay_days < 0))
       or (not has_delivery_dates and delivery_delay_days is not null)
), monthly_expected as (
    select order_purchase_month, count(*) as delivered_order_count,
           cast(sum(item_value) as decimal(18,2)) as delivered_item_value,
           cast(sum(freight_value) as decimal(18,2)) as delivered_freight_value,
           cast(sum(order_value) as decimal(18,2)) as delivered_order_value
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by order_purchase_month
), monthly_bad as (
    select 'mart_orders_monthly' as rule,
           cast(coalesce(m.order_purchase_month, e.order_purchase_month) as string) as business_key
    from {{ gold_candidate('mart_orders_monthly') }} m
    full outer join monthly_expected e
      on e.order_purchase_month = m.order_purchase_month
    where m.order_purchase_month is null or e.order_purchase_month is null
       or m.delivered_order_count <> e.delivered_order_count
       or m.delivered_item_value <> e.delivered_item_value
       or m.delivered_freight_value <> e.delivered_freight_value
       or m.delivered_order_value <> e.delivered_order_value
), state_dupes as (
    select 'mart_orders_by_state_duplicate' as rule,
           concat(cast(order_purchase_month as string), ':', customer_state) as business_key
    from {{ gold_candidate('mart_orders_by_state') }}
    group by order_purchase_month, customer_state
    having count(*) > 1
), state_expected as (
    select order_purchase_month, customer_state, count(*) as delivered_order_count,
           cast(sum(item_value) as decimal(18,2)) as delivered_item_value
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by order_purchase_month, customer_state
), state_bad as (
    select 'mart_orders_by_state' as rule,
           concat(cast(coalesce(m.order_purchase_month, e.order_purchase_month) as string), ':',
                  coalesce(m.customer_state, e.customer_state)) as business_key
    from {{ gold_candidate('mart_orders_by_state') }} m
    full outer join state_expected e
      on e.order_purchase_month = m.order_purchase_month
     and e.customer_state = m.customer_state
    where m.order_purchase_month is null or e.order_purchase_month is null
       or m.delivered_order_count <> e.delivered_order_count
       or m.delivered_item_value <> e.delivered_item_value
), state_share_bad as (
    select 'mart_orders_by_state_share' as rule,
           cast(order_purchase_month as string) as business_key
    from {{ gold_candidate('mart_orders_by_state') }}
    group by order_purchase_month
    having abs(sum(state_order_share) - cast(1 as decimal(9,6))) > cast(0.000020 as decimal(9,6))
        or (sum(delivered_item_value) > cast(0 as decimal(18,2))
            and abs(sum(state_item_value_share) - cast(1 as decimal(9,6))) > cast(0.000020 as decimal(9,6)))
), status_dupes as (
    select 'mart_order_status_duplicate' as rule,
           concat(cast(order_purchase_month as string), ':', order_status) as business_key
    from {{ gold_candidate('mart_order_status') }}
    group by order_purchase_month, order_status
    having count(*) > 1
), status_expected as (
    select order_purchase_month, order_status, count(*) as status_order_count,
           cast(sum(order_value) as decimal(18,2)) as status_order_value
    from {{ gold_candidate('fct_orders') }}
    group by order_purchase_month, order_status
), status_bad as (
    select 'mart_order_status' as rule,
           concat(cast(coalesce(m.order_purchase_month, e.order_purchase_month) as string), ':',
                  coalesce(m.order_status, e.order_status)) as business_key
    from {{ gold_candidate('mart_order_status') }} m
    full outer join status_expected e
      on e.order_purchase_month = m.order_purchase_month
     and e.order_status = m.order_status
    where m.order_purchase_month is null or e.order_purchase_month is null
       or m.status_order_count <> e.status_order_count
       or m.status_order_value <> e.status_order_value
), status_share_bad as (
    select 'mart_order_status_share' as rule,
           cast(order_purchase_month as string) as business_key
    from {{ gold_candidate('mart_order_status') }}
    group by order_purchase_month
    having abs(sum(status_order_share) - cast(1 as decimal(9,6))) > cast(0.000020 as decimal(9,6))
), product_expected as (
    select coalesce(p.category_key, '__UNKNOWN__') as category_key,
           count(distinct i.order_id) as delivered_order_count,
           count(*) as delivered_item_count,
           cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value
    from {{ gold_candidate('fct_order_items') }} i
    join {{ gold_candidate('fct_orders') }} o on o.order_id = i.order_id
    left join {{ gold_candidate('dim_product') }} p on p.product_id = i.product_id
    where o.is_delivered
    group by coalesce(p.category_key, '__UNKNOWN__')
), product_bad as (
    select 'mart_product_sales' as rule,
           coalesce(m.category_key, e.category_key) as business_key
    from {{ gold_candidate('mart_product_sales') }} m
    full outer join product_expected e
      on e.category_key = m.category_key
    where m.category_key is null or e.category_key is null
       or m.delivered_order_count <> e.delivered_order_count
       or m.delivered_item_count <> e.delivered_item_count
       or m.delivered_item_value <> e.delivered_item_value
), category_share_dupes as (
    select 'mart_category_share_duplicate' as rule,
           concat(cast(order_purchase_month as string), ':', category_key) as business_key
    from {{ gold_candidate('mart_category_share_monthly') }}
    group by order_purchase_month, category_key
    having count(*) > 1
), category_share_bad as (
    select 'mart_category_share_monthly' as rule,
           cast(order_purchase_month as string) as business_key
    from {{ gold_candidate('mart_category_share_monthly') }}
    group by order_purchase_month
    having abs(sum(category_item_share) - cast(1 as decimal(9,6))) > cast(0.000050 as decimal(9,6))
        or (sum(delivered_item_value) > cast(0 as decimal(18,2))
            and abs(sum(category_value_share) - cast(1 as decimal(9,6))) > cast(0.000050 as decimal(9,6)))
), category_share_value_bad as (
    select 'mart_category_share_value' as rule,
           cast(coalesce(m.order_purchase_month, e.order_purchase_month) as string) as business_key
    from (select order_purchase_month,
                 cast(sum(delivered_item_count) as bigint) as delivered_item_count,
                 cast(sum(delivered_item_value) as decimal(18,2)) as delivered_item_value
          from {{ gold_candidate('mart_category_share_monthly') }}
          group by order_purchase_month) m
    full outer join (select o.order_purchase_month,
                            count(*) as delivered_item_count,
                            cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value
                     from {{ gold_candidate('fct_order_items') }} i
                     join {{ gold_candidate('fct_orders') }} o on o.order_id = i.order_id
                     where o.is_delivered
                     group by o.order_purchase_month) e
      on e.order_purchase_month = m.order_purchase_month
    where m.order_purchase_month is null or e.order_purchase_month is null
       or m.delivered_item_count <> e.delivered_item_count
       or m.delivered_item_value <> e.delivered_item_value
), seller_expected as (
    select i.seller_id,
           count(*) as delivered_item_count,
           count(distinct i.order_id) as delivered_order_count,
           count(distinct o.customer_unique_id) as delivered_unique_customer_count,
           cast(sum(i.item_value) as decimal(18,2)) as delivered_item_value
    from {{ gold_candidate('fct_order_items') }} i
    join {{ gold_candidate('fct_orders') }} o on o.order_id = i.order_id
    where o.is_delivered
    group by i.seller_id
), seller_bad as (
    select 'mart_seller_sales' as rule,
           coalesce(m.seller_id, e.seller_id) as business_key
    from {{ gold_candidate('mart_seller_sales') }} m
    full outer join seller_expected e
      on e.seller_id = m.seller_id
    where m.seller_id is null or e.seller_id is null
       or m.delivered_item_count <> e.delivered_item_count
       or m.delivered_order_count <> e.delivered_order_count
       or m.delivered_unique_customer_count <> e.delivered_unique_customer_count
       or m.delivered_item_value <> e.delivered_item_value
), seller_share_bad as (
    select 'mart_seller_sales_share' as rule, 'all' as business_key
    from (select coalesce(sum(seller_value_share), cast(0 as decimal(9,6))) as total_share,
                 coalesce(sum(case when is_top_10pct_seller then 1 else 0 end), 0) as top_n,
                  coalesce(sum(delivered_item_value), cast(0 as decimal(18,2))) as total_value,
                 cast(ceil(0.10 * count(*)) as bigint) as expected_top_n
          from {{ gold_candidate('mart_seller_sales') }})
    where (total_value > cast(0 as decimal(18,2))
           and abs(total_share - cast(1 as decimal(9,6))) > cast(0.005000 as decimal(9,6)))
       or top_n <> expected_top_n
), customer_expected as (
    select customer_unique_id,
           count(*) as delivered_order_count,
           cast(sum(item_value) as decimal(18,2)) as delivered_item_value
    from {{ gold_candidate('fct_orders') }}
    where is_delivered
    group by customer_unique_id
), customer_bad as (
    select 'mart_customer_value' as rule,
           coalesce(m.customer_unique_id, e.customer_unique_id) as business_key
    from {{ gold_candidate('mart_customer_value') }} m
    full outer join customer_expected e
      on e.customer_unique_id = m.customer_unique_id
    where m.customer_unique_id is null or e.customer_unique_id is null
       or m.delivered_order_count <> e.delivered_order_count
       or m.delivered_item_value <> e.delivered_item_value
       or m.is_repeat_customer <> (e.delivered_order_count >= 2)
       or m.customer_segment <> (case when e.delivered_order_count >= 2 then 'repeat' else 'one_time' end)
), delivery_perf_dupes as (
    select 'mart_delivery_performance_duplicate' as rule,
           concat(cast(order_purchase_month as string), ':', customer_state) as business_key
    from {{ gold_candidate('mart_delivery_performance') }}
    group by order_purchase_month, customer_state
    having count(*) > 1
), delivery_perf_bad as (
    select 'mart_delivery_performance' as rule,
           concat(cast(coalesce(m.order_purchase_month, e.order_purchase_month) as string), ':',
                  coalesce(m.customer_state, e.customer_state)) as business_key
    from {{ gold_candidate('mart_delivery_performance') }} m
    full outer join (select order_purchase_month, customer_state,
                            count(*) as delivered_order_count,
                            sum(case when has_delivery_dates then 1 else 0 end) as evaluable_order_count,
                            sum(case when is_delivered_on_time then 1 else 0 end) as on_time_order_count
                     from {{ gold_candidate('fct_orders') }}
                     where is_delivered
                     group by order_purchase_month, customer_state) e
      on e.order_purchase_month = m.order_purchase_month
     and e.customer_state = m.customer_state
    where m.order_purchase_month is null or e.order_purchase_month is null
       or m.delivered_order_count <> e.delivered_order_count
       or m.evaluable_order_count <> e.evaluable_order_count
       or m.on_time_order_count <> e.on_time_order_count
       or m.on_time_order_count + m.late_order_count <> m.evaluable_order_count
       or m.evaluable_order_count > m.delivered_order_count
), delivery_stages_bad as (
    select 'mart_delivery_stages' as rule, 'all' as business_key
    from (select coalesce(sum(evaluable_order_count), 0) as mart_orders,
                 sum(case when approved_stage_valid_count > evaluable_order_count
                            or carrier_stage_valid_count > evaluable_order_count
                            or delivery_stage_valid_count > evaluable_order_count
                            or total_delivery_valid_count > evaluable_order_count
                          then 1 else 0 end) as bad_counts
          from {{ gold_candidate('mart_delivery_stages') }}) m
    cross join (select count(*) as fact_orders from {{ gold_candidate('fct_orders') }} where has_delivery_dates) e
    where m.mart_orders <> e.fact_orders or m.bad_counts > 0
), delivery_review_bad as (
    select 'mart_delivery_review' as rule, 'all' as business_key
    from (select coalesce(sum(valid_review_count), 0) as mart_reviews,
                 sum(case when low_score_review_count > valid_review_count then 1 else 0 end) as bad_low
          from {{ gold_candidate('mart_delivery_review') }}) m
    cross join (select count(*) as fact_reviews
                from {{ gold_candidate('fct_order_reviews') }} r
                join {{ gold_candidate('fct_orders') }} o on o.order_id = r.order_id
                where o.has_delivery_dates and r.review_score between 1 and 5) e
    where m.mart_reviews <> e.fact_reviews or m.bad_low > 0
), payment_summary_dupes as (
    select 'mart_payment_summary_duplicate' as rule,
           concat(cast(order_purchase_month as string), ':', payment_type_key) as business_key
    from {{ gold_candidate('mart_payment_summary') }}
    group by order_purchase_month, payment_type_key
    having count(*) > 1
), payment_bad as (
    select 'mart_payment_summary' as rule, 'all' as business_key
    from (select coalesce(sum(payment_count), 0) as mart_count,
                 coalesce(sum(payment_value), cast(0 as decimal(18,2))) as mart_value,
                 sum(case when installment_payment_count > payment_count then 1 else 0 end) as bad_inst
          from {{ gold_candidate('mart_payment_summary') }}) m
    cross join (select count(*) as fact_count,
                       coalesce(sum(payment_value), cast(0 as decimal(18,2))) as fact_value
                from {{ gold_candidate('fct_order_payments') }}) e
    where m.mart_count <> e.fact_count or m.mart_value <> e.fact_value or m.bad_inst > 0
), payment_share_bad as (
    select 'mart_payment_summary_share' as rule,
           cast(order_purchase_month as string) as business_key
    from {{ gold_candidate('mart_payment_summary') }}
    group by order_purchase_month
    having sum(payment_value) > cast(0 as decimal(18,2))
       and abs(sum(payment_value_share) - cast(1 as decimal(9,6))) > cast(0.000020 as decimal(9,6))
)
select rule, business_key from order_dupes
union all select rule, business_key from item_dupes
union all select rule, business_key from payment_dupes
union all select rule, business_key from review_dupes
union all select rule, business_key from order_value_bad
union all select rule, business_key from monthly_bad
union all select rule, business_key from state_dupes
union all select rule, business_key from state_bad
union all select rule, business_key from state_share_bad
union all select rule, business_key from status_dupes
union all select rule, business_key from status_bad
union all select rule, business_key from status_share_bad
union all select rule, business_key from product_bad
union all select rule, business_key from category_share_dupes
union all select rule, business_key from category_share_bad
union all select rule, business_key from category_share_value_bad
union all select rule, business_key from seller_bad
union all select rule, business_key from seller_share_bad
union all select rule, business_key from customer_bad
union all select rule, business_key from delivery_perf_dupes
union all select rule, business_key from delivery_perf_bad
union all select rule, business_key from delivery_stages_bad
union all select rule, business_key from delivery_review_bad
union all select rule, business_key from payment_summary_dupes
union all select rule, business_key from payment_bad
union all select rule, business_key from payment_share_bad
