# 00c_daily_build_gold

- DAG: `olist_lakehouse_pipeline`
- run_id: `manual__00c_daily_build_gold__20261210T041235`
- Trạng thái: **success**
- Bắt đầu (giờ VN): 2026-12-10 11:12:40
- **Hoàn thành (giờ VN): 2026-12-10 11:25:22**
- Thời lượng: 12m41s
- Tham số: `{"mode":"daily"}`

| Task | Trạng thái | Bắt đầu (VN) | Kết thúc (VN) | Thời lượng |
|---|---|---|---|---:|
| `guard` | success | 2026-12-10 11:12:41 | 2026-12-10 11:12:42 | 0m01s |
| `bronze_ingest` | success | 2026-12-10 11:12:42 | 2026-12-10 11:17:35 | 4m53s |
| `bronze_audit` | success | 2026-12-10 11:17:36 | 2026-12-10 11:17:47 | 0m10s |
| `silver_begin` | success | 2026-12-10 11:17:48 | 2026-12-10 11:18:13 | 0m25s |
| `customers_silver_write` | success | 2026-12-10 11:18:14 | 2026-12-10 11:18:14 | 0m00s |
| `orders_silver_write` | success | 2026-12-10 11:18:15 | 2026-12-10 11:18:16 | 0m00s |
| `product_category_name_translation_silver_write` | success | 2026-12-10 11:18:16 | 2026-12-10 11:18:17 | 0m00s |
| `products_silver_write` | success | 2026-12-10 11:18:18 | 2026-12-10 11:18:19 | 0m00s |
| `sellers_silver_write` | success | 2026-12-10 11:18:20 | 2026-12-10 11:18:20 | 0m00s |
| `order_payments_silver_write` | success | 2026-12-10 11:18:21 | 2026-12-10 11:18:22 | 0m00s |
| `order_items_silver_write` | success | 2026-12-10 11:18:22 | 2026-12-10 11:18:22 | 0m00s |
| `order_reviews_silver_write` | success | 2026-12-10 11:18:23 | 2026-12-10 11:18:23 | 0m00s |
| `silver_write_done` | success | 2026-12-10 11:18:24 | 2026-12-10 11:18:24 | 0m00s |
| `product_category_name_translation_silver_audit` | success | 2026-12-10 11:18:26 | 2026-12-10 11:18:26 | 0m00s |
| `customers_silver_audit` | success | 2026-12-10 11:18:27 | 2026-12-10 11:18:27 | 0m00s |
| `sellers_silver_audit` | success | 2026-12-10 11:18:28 | 2026-12-10 11:18:28 | 0m00s |
| `products_silver_audit` | success | 2026-12-10 11:18:29 | 2026-12-10 11:18:30 | 0m00s |
| `orders_silver_audit` | success | 2026-12-10 11:18:31 | 2026-12-10 11:18:31 | 0m00s |
| `order_items_silver_audit` | success | 2026-12-10 11:18:32 | 2026-12-10 11:18:32 | 0m00s |
| `order_payments_silver_audit` | success | 2026-12-10 11:18:33 | 2026-12-10 11:18:34 | 0m00s |
| `order_reviews_silver_audit` | success | 2026-12-10 11:18:36 | 2026-12-10 11:18:37 | 0m00s |
| `silver_audit_gate` | success | 2026-12-10 11:18:37 | 2026-12-10 11:18:38 | 0m00s |
| `product_category_name_translation_silver_publish` | success | 2026-12-10 11:18:39 | 2026-12-10 11:18:39 | 0m00s |
| `customers_silver_publish` | success | 2026-12-10 11:18:40 | 2026-12-10 11:18:40 | 0m00s |
| `sellers_silver_publish` | success | 2026-12-10 11:18:41 | 2026-12-10 11:18:42 | 0m00s |
| `products_silver_publish` | success | 2026-12-10 11:18:42 | 2026-12-10 11:18:43 | 0m00s |
| `orders_silver_publish` | success | 2026-12-10 11:18:43 | 2026-12-10 11:18:43 | 0m00s |
| `order_items_silver_publish` | success | 2026-12-10 11:18:44 | 2026-12-10 11:18:44 | 0m00s |
| `order_payments_silver_publish` | success | 2026-12-10 11:18:45 | 2026-12-10 11:18:45 | 0m00s |
| `order_reviews_silver_publish` | success | 2026-12-10 11:18:46 | 2026-12-10 11:18:46 | 0m00s |
| `silver_commit` | success | 2026-12-10 11:18:47 | 2026-12-10 11:18:59 | 0m12s |
| `gold_begin` | success | 2026-12-10 11:19:00 | 2026-12-10 11:19:30 | 0m29s |
| `gold_dims_write` | success | 2026-12-10 11:19:30 | 2026-12-10 11:19:59 | 0m28s |
| `gold_facts_write` | success | 2026-12-10 11:20:00 | 2026-12-10 11:20:46 | 0m46s |
| `gold_marts_write` | success | 2026-12-10 11:20:47 | 2026-12-10 11:22:04 | 1m17s |
| `gold_write_done` | success | 2026-12-10 11:22:05 | 2026-12-10 11:22:06 | 0m00s |
| `gold_facts_audit` | success | 2026-12-10 11:22:07 | 2026-12-10 11:22:59 | 0m52s |
| `gold_marts_audit` | success | 2026-12-10 11:23:00 | 2026-12-10 11:24:11 | 1m11s |
| `gold_dims_audit` | success | 2026-12-10 11:24:12 | 2026-12-10 11:24:41 | 0m29s |
| `gold_audit_gate` | success | 2026-12-10 11:24:42 | 2026-12-10 11:24:42 | 0m00s |
| `gold_dims_publish` | success | 2026-12-10 11:24:43 | 2026-12-10 11:24:47 | 0m04s |
| `gold_facts_publish` | success | 2026-12-10 11:24:49 | 2026-12-10 11:24:57 | 0m08s |
| `gold_marts_publish` | success | 2026-12-10 11:24:58 | 2026-12-10 11:25:03 | 0m04s |
| `gold_commit` | success | 2026-12-10 11:25:04 | 2026-12-10 11:25:22 | 0m18s |

## Dòng log kiểm chứng chính

### `bronze_ingest`
```text
{"at": "2026-12-10T04:17:06.685883+00:00", "job": "olist_oracle_bronze", "event": "batch_succeeded", "batch_id": "2634d9f1-eb15-5940-90b3-456ecedd1a16", "run_id": "d480bd90-964f-4d3e-ad29-f08b1737cf12", "mode": "INCREMENTAL", "baseline_batch_id": "c80191e3-3a8e-5761-af2d-53cb7182da34", "scn_from": 22321482, "source_scn": 22326914, "source_profile": "olist", "contract_version": "olist-v6-upsert-only", "tables": 8, "delta_rows": 0, "state_rows": 595695, "seconds": 218.913}
```

### `bronze_audit`
```text
Bronze delta audit OK: batch=2634d9f1-eb15-5940-90b3-456ecedd1a16 mode=INCREMENTAL delta_rows=0
Freshness bronze: dữ liệu phản ánh Oracle tới 2026-12-10T04:13:18+00:00 (SCN 22326914), trễ 4 phút so với hiện tại.
```

### `silver_begin`
```text
Silver begin [NO_CHANGES]: batch=2634d9f1-eb15-5940-90b3-456ecedd1a16 scn_floor=22321482 source_scn=22326914, số dòng thay đổi theo bảng (delta)={'product_category_name_translation': 0, 'customers': 0, 'sellers': 0, 'products': 0, 'orders': 0, 'order_items': 0, 'order_payments': 0, 'order_reviews': 
```

### `silver_audit`
```text
Các bảng Silver không có dòng đổi (8 bảng): NO_CHANGES (bỏ qua nhanh).
```

### `silver_commit`
```text
Silver commit [NO_CHANGES] run_id=2634d9f1-eb15-5940-90b3-456ecedd1a16
Freshness silver: dữ liệu phản ánh Oracle tới 2026-12-10T04:13:18+00:00 (SCN 22326914), trễ 6 phút so với hiện tại.
Bảng                                 Trước      Sau  Chênh lệch
---------------------------------  -------  -------  ----------
customers                          108.277  108.277           0
order_items                        126.391  126.391           0
order_payments                     113.346  113.346           0
order_reviews                      103.273  103.273           0
orders                             108.277  108.277           0
product_category_name_translation       71       71           0
products                            32.959   32.959           0
sellers                              3.101    3.101           0
TỔNG                               595.695  595.695           0
```

### `gold_begin`
```text
Gold begin [OK]: silver_run_id=c80191e3-3a8e-5761-af2d-53cb7182da34 source_scn=22326914
```

### `gold_audit`
```text
[gold_dims_audit] Audit gold dims [OK]: số dòng ứng viên {'dim_category': 74, 'dim_customer': 108277, 'dim_date': 3772, 'dim_order_status': 9, 'dim_payment_type': 6, 'dim_product': 32959, 'dim_seller': 3101}
[gold_facts_audit] Audit gold facts [OK]: số dòng ứng viên {'fct_order_items': 126391, 'fct_order_payments': 113346, 'fct_order_reviews': 103273, 'fct_orders': 108277}
[gold_marts_audit] Audit gold marts [OK]: số dòng ứng viên {'mart_orders_monthly': 26, 'mart_orders_by_state': 610, 'mart_order_status': 109, 'mart_product_sales': 74, 'mart_category_share_monthly': 1399, 'mart_seller_sales': 3000, 'mart_customer_value': 94475, 'mart_delivery_performance': 610, 'mart_delivery_stages': 2, 'mart_delivery_review': 5, 'mart_payment_summary': 98}
```

### `gold_commit`
```text
Gold commit [OK] run_id=2634d9f1-eb15-5940-90b3-456ecedd1a16
Freshness gold: dữ liệu phản ánh Oracle tới 2026-12-10T04:13:18+00:00 (SCN 22326914), trễ 12 phút so với hiện tại.
Bảng                         Trước      Sau  Chênh lệch
---------------------------  -----  -------  ----------
dim_category                     -       74           -
dim_customer                     -  108.277           -
dim_date                         -    3.772           -
dim_order_status                 -        9           -
dim_payment_type                 -        6           -
dim_product                      -   32.959           -
dim_seller                       -    3.101           -
fct_order_items                  -  126.391           -
fct_order_payments               -  113.346           -
fct_order_reviews                -  103.273           -
fct_orders                       -  108.277           -
mart_category_share_monthly      -    1.399           -
mart_customer_value              -   94.475           -
mart_delivery_performance        -      610           -
mart_delivery_review             -        5           -
mart_delivery_stages             -        2           -
mart_order_status                -      109           -
mart_orders_by_state             -      610           -
mart_orders_monthly              -       26           -
mart_payment_summary             -       98           -
```
