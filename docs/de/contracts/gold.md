# Gold — olist-gold-v2

Gold dùng snapshot của checkpoint Silver v4 hiện hành và chạy Full cả 22 bảng.

| Nhóm | Bảng / quy tắc |
| --- | --- |
| Dimensions (7) | dim_category, dim_customer, dim_date, dim_order_status, dim_payment_type, dim_product, dim_seller. |
| Facts (4) | fct_order_items, fct_order_payments, fct_order_reviews, fct_orders. Fact con tổng hợp theo order trước join vào fct_orders, tránh nhân tiền. |
| Marts (11) | orders_monthly, orders_by_state, order_status, product_sales, category_share_monthly, seller_sales, customer_value, delivery_performance, delivery_stages, delivery_review, payment_summary (đều có prefix mart_). |
| Pha 1 | Build dim/fact, YAML và assert_gold_core_contract; chưa build marts khi core lỗi. |
| Pha 2 | Build marts, YAML và assert_gold_marts_contract; chỉ công bố khi toàn bộ đạt. |
| Partition | Chỉ fct_orders theo months(order_purchase_timestamp), như CĐTN. |
| Truy vết | JSON cấp lượt chứa Silver run/SCN/snapshot; Gold không lặp lineage trên từng dòng. |
| Quy tắc | Công thức CĐTN M01–M40, Unknown ở category/status/payment và date=0; không tự thêm Unknown customer/product/seller. |
| Tháng đủ | Giữ 2017-01–2018-08; dữ liệu demo ngoài khoảng không được coi là tháng đầy đủ để tính MoM. |

Không có incremental Gold trong đợt này. Gold chưa áp dụng WAP/quarantine; đồng bộ Airflow/dashboard để sau.


---

## Cập nhật Gold v3 — WAP theo hạng (09/12/2026)

- Rule version `olist-gold-v3`, bật WAP (`write.wap.enabled=true`) cho toàn bộ 22 bảng Gold.
- Model Gold dùng `materialized='incremental'`, `incremental_strategy='append'` kết hợp `pre_hook="delete from {{ this }}"` (không dùng `CREATE OR REPLACE` hay `insert_overwrite` động) và đọc upstream trên nhánh ứng viên qua `gold_candidate()`.
- Thực thi theo 3 hạng (`dims`, `facts`, `marts`) qua CLI `gold begin` → `gold write/audit --tier ...` → `gold publish --tier ...` (chỉ publish sau khi cả 3 hạng đạt audit) → `gold commit`, hỗ trợ `gold abandon`.
