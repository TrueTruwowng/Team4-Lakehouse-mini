-- Chay CHINH XAC cac cau dieu kien trong tools/dbt/tests/silver/assert_silver_full_contract.sql tren bang scenario 3.
-- 'cu' = quy tac da co truoc 09/12; 'moi' = quy tac them ngay 09/12/2026. Ky vong tinh theo cac dong S3- da chen.
with silver_customers as (select * from dq_scenario3.silver_customers),
     silver_orders as (select * from dq_scenario3.silver_orders),
actual as (
    select 'customers' t, 'blank_required (cu)' rule, count(*) v from silver_customers
    where trim(customer_id) = '' or trim(customer_unique_id) = '' or trim(customer_city) = ''
    union all select 'customers', 'zip_format (cu)', count(*) from silver_customers
    where not (customer_zip_code_prefix rlike '^[0-9]{5}$')
    union all select 'customers', 'location_null_or_blank (moi)', count(*) from silver_customers
    where customer_zip_code_prefix is null or trim(cast(customer_zip_code_prefix as string)) = ''
       or customer_city is null or trim(customer_city) = ''
       or customer_state is null or trim(customer_state) = ''
    union all select 'customers', 'state_format (moi)', count(*) from silver_customers
    where not coalesce(customer_state rlike '^[A-Z]{2}$', false)
    union all select 'orders', 'invalid_required (cu)', count(*) from silver_orders
    where order_id is null or trim(order_id) = ''
       or customer_id is null or trim(customer_id) = ''
       or order_status is null or trim(order_status) = ''
       or order_purchase_timestamp is null or order_estimated_delivery_date is null
    union all select 'orders', 'purchase_out_of_range (moi)', count(*) from silver_orders
    where order_purchase_timestamp < timestamp '2016-01-01 00:00:00'
       or order_purchase_timestamp > current_timestamp() + interval 1 day
),
expected as (
    select 'blank_required (cu)' rule, 0 e, 'khong co dong nao city rong ma khong NULL' ghi_chu
    union all select 'zip_format (cu)', 1, 'chi bat zip 4 chu so; zip NULL lot qua (ly do them quy tac moi)'
    union all select 'location_null_or_blank (moi)', 3, 'zip NULL + city NULL + state rong'
    union all select 'state_format (moi)', 2, 'state S1 + state rong'
    union all select 'invalid_required (cu)', 1, 'ngay 30/02 chuyen kieu thanh NULL'
    union all select 'purchase_out_of_range (moi)', 2, 'nam 2099 + nam 1999 (ngay NULL khong tinh)'
)
select a.t as bang, a.rule as quy_tac, e.e as ky_vong, a.v as do_duoc, if(a.v = e.e, 'PASS', 'FAIL') as ket_qua, e.ghi_chu
from actual a join expected e on e.rule = a.rule order by a.t, a.rule;
