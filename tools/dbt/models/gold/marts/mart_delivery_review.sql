with valid_reviews as (
    select
        o.delivery_delay_bucket,
        case o.delivery_delay_bucket
            when 'on_time' then 1
            when 'late_1_3d' then 2
            when 'late_4_7d' then 3
            when 'late_8_14d' then 4
            when 'late_over_14d' then 5
        end as bucket_sort_order,
        r.order_id,
        r.review_score,
        r.answer_days
    from {{ gold_candidate('fct_order_reviews') }} as r
    join {{ gold_candidate('fct_orders') }} as o on o.order_id = r.order_id
    where o.has_delivery_dates
      and r.review_score between 1 and 5
)
select
    delivery_delay_bucket,
    bucket_sort_order,
    count(distinct order_id) as reviewed_order_count,
    count(*) as valid_review_count,
    cast(avg(cast(review_score as decimal(4,2))) as decimal(4,2)) as average_review_score,
    cast(sum(case when review_score in (1, 2) then 1 else 0 end) as bigint) as low_score_review_count,
    cast(
        cast(sum(case when review_score in (1, 2) then 1 else 0 end) as decimal(18,6))
        / cast(nullif(count(*), 0) as decimal(18,6))
        as decimal(9,6)
    ) as low_score_review_rate,
    cast(avg(answer_days) as decimal(12,2)) as average_review_answer_days
from valid_reviews
group by delivery_delay_bucket, bucket_sort_order
