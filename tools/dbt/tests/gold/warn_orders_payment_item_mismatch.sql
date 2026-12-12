{{ config(tags=['gold_core', 'dq_advisory'], severity='warn') }}

-- Quy tắc DQ nghiệp vụ (cảnh báo không chặn): đối soát tổng tiền thanh toán khớp tổng tiền hàng + phí vận chuyển
-- (dung sai 0,01 BRL) trên các đơn có đủ cả dòng hàng và dòng thanh toán.
-- Đặt severity='warn' vì tập dữ liệu Olist gốc có một số đơn chênh lệch do làm tròn / voucher / trả góp.
select
  order_id,
  order_status,
  order_value,
  payment_value,
  cast(payment_value - order_value as decimal(18, 2)) as payment_diff
from {{ ref('fct_orders') }}
where order_item_count > 0
  and payment_count > 0
  and abs(payment_value - order_value) > cast(0.01 as decimal(18, 2))
