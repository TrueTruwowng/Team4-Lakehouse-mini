with translated as (
    select
        product_category_name as category_key,
        product_category_name,
        coalesce(product_category_name_english, product_category_name) as product_category_name_english
    from ({{ read_silver_for_gold('product_category_name_translation') }})
), untranslated as (
    select distinct
        p.product_category_name as category_key,
        p.product_category_name,
        p.product_category_name as product_category_name_english
    from ({{ read_silver_for_gold('products') }}) as p
    left anti join translated as t
      on t.category_key = p.product_category_name
    where p.product_category_name is not null
)
select
    '__UNKNOWN__' as category_key,
    cast(null as string) as product_category_name,
    'Unknown' as product_category_name_english
union all
select
    category_key,
    product_category_name,
    product_category_name_english
from translated
union all
select
    category_key,
    product_category_name,
    product_category_name_english
from untranslated
