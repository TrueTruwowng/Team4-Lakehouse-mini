with all_dates as (
    select cast(order_purchase_timestamp as date) as d
    from ({{ read_silver_for_gold('orders') }})
    where order_purchase_timestamp is not null
    union all
    select cast(order_estimated_delivery_date as date) as d
    from ({{ read_silver_for_gold('orders') }})
    where order_estimated_delivery_date is not null
    union all
    select cast(review_creation_date as date) as d
    from ({{ read_silver_for_gold('order_reviews') }})
    where review_creation_date is not null
    union all
    select cast(review_answer_timestamp as date) as d
    from ({{ read_silver_for_gold('order_reviews') }})
    where review_answer_timestamp is not null
), bounds as (
    select
        min(d) as min_date,
        max(d) as max_date
    from all_dates
), calendar as (
    select explode(sequence(min_date, max_date, interval 1 day)) as calendar_date
    from bounds
    where min_date is not null and max_date is not null
)
select
    0 as date_key,
    cast(null as date) as calendar_date,
    0 as calendar_year,
    0 as calendar_quarter,
    0 as calendar_month,
    'Unknown' as month_name,
    0 as week_of_year,
    0 as day_of_month,
    0 as day_of_week
union all
select
    cast(date_format(calendar_date, 'yyyyMMdd') as int) as date_key,
    calendar_date,
    year(calendar_date) as calendar_year,
    quarter(calendar_date) as calendar_quarter,
    month(calendar_date) as calendar_month,
    date_format(calendar_date, 'MMMM') as month_name,
    weekofyear(calendar_date) as week_of_year,
    day(calendar_date) as day_of_month,
    dayofweek(calendar_date) as day_of_week
from calendar
