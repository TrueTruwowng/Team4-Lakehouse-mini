select
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state
from ({{ read_silver_for_gold('sellers') }})
