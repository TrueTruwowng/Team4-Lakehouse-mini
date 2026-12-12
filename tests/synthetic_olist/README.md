# tests/synthetic_olist/ — Dữ liệu thử Olist theo ngày (nạp vào Oracle)

> **DỮ LIỆU THỬ**, không phải dữ liệu thật. Dùng cho các kịch bản kiểm thử nạp tăng dần (incremental), idempotent, đối soát và DQ.
> Nhận diện: mọi đơn có `order_purchase_timestamp` **từ 2026-11-25** (dữ liệu Olist gốc kết thúc ở 2018-10). ID các dòng mới nằm trong `work/manifest_*.csv`.

Owner: DO (Chu Anh Trường). Ghi vào Oracle nguồn `FREEPDB1`/schema `OLIST` (hệ thống do DP quản lý), chỉ INSERT, không sửa dữ liệu gốc.

## Đã nạp (25/11/2026)

Khoảng 2026-11-25 → 2026-12-01 (7 ngày), seed `20261125`. Một transaction, 19/19 kiểm tra PASS, COMMIT.

| Ngày | Orders | Người mua | Items | Reviews | Delivered | Chưa giao (NULL) |
|---|---:|---:|---:|---:|---:|---:|
| 2026-11-25 | 11 | 9 | 16 | 5 | 5 | 6 |
| 2026-11-26 | 12 | 10 | 19 | 7 | 8 | 4 |
| 2026-11-27 | 9 | 8 | 11 | 5 | 4 | 5 |
| 2026-11-28 | 9 | 8 | 11 | 5 | 6 | 3 |
| 2026-11-29 | 12 | 10 | 18 | 3 | 3 | 9 |
| 2026-11-30 | 11 | 9 | 17 | 6 | 6 | 5 |
| 2026-12-01 | 12 | 10 | 21 | 2 | 2 | 10 |

Tổng dòng thêm: customers 76 · sellers 2 · products 3 · orders 76 · order_items 113 · order_payments 79 · order_reviews 33.
8 lượt "một người mua nhiều đơn trong một ngày"; 42 người mua là khách đã có trong dữ liệu gốc.

## Quy tắc sinh

| Chủ đề | Quy tắc |
|---|---|
| Ngày | Mỗi ngày D là ảnh chụp cuối ngày D, **chỉ INSERT**. Mọi timestamp sự kiện ≤ D 23:59:59: purchase, approved, carrier, delivered, `shipping_limit_date`, review creation/answer |
| Ngày giao dự kiến | `order_estimated_delivery_date` = ngày mua + 7…30 ngày, 00:00:00 (được phép ở tương lai, như Olist gốc) |
| Thứ tự | purchase ≤ approved ≤ carrier ≤ delivered ≤ review_creation ≤ review_answer |
| Trạng thái → NULL | Giống Olist gốc: `delivered` có đủ 3 mốc; `shipped` có carrier, chưa giao; `approved/invoiced/processing/unavailable` chỉ có approved; `created` chưa có gì; `canceled` không có ngày giao. **Chưa giao → `order_delivered_customer_date` NULL** |
| Khách hàng | Mô hình Olist: mỗi đơn một `customer_id` mới; khách quen dùng lại `customer_unique_id` + địa chỉ của họ (gốc hoặc khách thử ngày trước); mỗi ngày ≥ 1 người mua 2–3 đơn; người mua mới 1–2/ngày |
| Seller / product mới | Tần suất thấp (2 seller, 3 product / 7 ngày), luôn được bán trong ngày tạo |
| Mã địa lý, danh mục | **Không tạo mới**: zip/city/state chép nguyên bộ từ customers có sẵn; danh mục lấy từ bảng dịch danh mục. Seller mới chỉ dùng bộ địa chỉ cũng có ở customers vì bảng sellers gốc có 17 zip mang 2 bang (vd `88301 itajai` ghi cả SC lẫn SP) |
| Items | 1–3 item/đơn (có thể lặp cùng sản phẩm), `order_item_id` liên tục từ 1; giá/phí ship = trung vị của cặp sản phẩm–seller trong dữ liệu gốc |
| Payments | Tổng `payment_value` = tổng `price + freight_value` của đơn, chính xác tới cent; credit_card 1–10 kỳ, boleto/voucher/debit 1 kỳ; ~10% đơn thẻ trả một phần bằng voucher (2 dòng) |
| Reviews | ~80% đơn delivered, ~50% đơn canceled/unavailable; tạo sau mua (và sau giao); nội dung tự viết, đa số để trống như gốc |

Lệch có chủ đích so với Olist gốc (ghi rõ để không bị coi là lỗi dữ liệu):
- `review_creation_date` có giờ cụ thể. Olist gốc để 00:00 của ngày sau khi giao, nhưng ngày sau sẽ vượt quá ngày được sinh.
- Đơn `delivered` giao **trong cùng ngày mua** (theo quy tắc "không vượt quá ngày sinh"), Olist gốc trung bình ~12 ngày.
- `shipping_limit_date` nằm trong ngày (gốc ~6,6 ngày sau mua), vì quy tắc chỉ cho phép ngày giao dự kiến ở tương lai.

## Chạy lại

Chạy tại gốc repo (PowerShell hoặc Git Bash; Git Bash cần `MSYS_NO_PATHCONV=1`). Mật khẩu `OLIST` lấy từ biến môi trường **trong** container, không đi qua máy host.

```bash
# 1. Xuất dữ liệu tham chiếu (chỉ đọc) → work/reference.csv
docker compose exec -T oracle bash -c '{ echo "CONNECT $APP_USER/\"$APP_USER_PASSWORD\"@//localhost:1521/FREEPDB1"; cat; } | sqlplus -s /nolog' \
  < tests/synthetic_olist/export_reference.sql > tests/synthetic_olist/work/reference.csv

# 2. Sinh SQL + manifest + cleanup (Python 3.11+, chỉ thư viện chuẩn). Đổi --start/--days/--seed nếu cần
python tests/synthetic_olist/generate_olist_days.py

# 3. Nạp: một transaction; kiểm tra FAIL hoặc khoảng ngày đã có đơn → ROLLBACK, không ghi gì
docker compose exec -T oracle bash -c '{ echo "CONNECT $APP_USER/\"$APP_USER_PASSWORD\"@//localhost:1521/FREEPDB1"; cat; } | sqlplus -s /nolog' \
  < tests/synthetic_olist/work/olist_synthetic_20261125_7d_seed20261125.sql
```

Cùng seed và cùng dữ liệu tham chiếu thì ra đúng cùng bộ dữ liệu (đã kiểm tra md5 hai lần chạy).

Xóa dữ liệu thử (⚠️ không hoàn tác sau COMMIT, chỉ xóa đúng ID trong manifest, không đụng dữ liệu gốc): chạy `work/cleanup_<tag>.sql` theo cùng cách ở bước 3.

| File | Nội dung |
|---|---|
| `export_reference.sql` | Xuất dữ liệu tham chiếu (người mua, địa chỉ seller, cặp sản phẩm–seller + giá, sản phẩm mẫu theo danh mục, chốt chặn nạp chồng) |
| `generate_olist_days.py` | Sinh dữ liệu, tự kiểm tra, ghi SQL / manifest / cleanup (chạy tại gốc repo) |
| `work/` | Kết quả sinh ra — **không commit** (`.gitignore`), tái tạo bằng 2 bước trên |
