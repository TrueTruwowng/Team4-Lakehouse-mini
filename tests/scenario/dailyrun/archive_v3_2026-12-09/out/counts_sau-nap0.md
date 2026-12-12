| Bang | Oracle | Bronze (live) | Silver | Gold | Ket qua |
|---|---:|---:|---:|---:|:--:|
| product_category_name_translation | 71 | 71 | 71 | - | PASS |
| customers -> dim_customers | 118,277 | 108,277 | 108,277 | 108,277 | FAIL |
| sellers -> dim_sellers | 3,151 | 3,101 | 3,101 | 3,101 | FAIL |
| products -> dim_products | 33,259 | 32,959 | 32,959 | 32,959 | FAIL |
| orders -> fact_orders | 118,277 | 108,277 | 108,277 | 108,277 | FAIL |
| order_items -> fact_order_items | 140,351 | 126,391 | 126,391 | 126,391 | FAIL |
| order_payments -> fact_order_payments | 124,165 | 113,346 | 113,346 | 113,346 | FAIL |
| order_reviews -> fact_order_reviews | 103,273 | 103,273 | 103,273 | 103,273 | PASS |

Gold dim_date: 3742 ngay (khong co bang tuong ung o Oracle).

**Tong ket: FAIL - co bang khong khop**
