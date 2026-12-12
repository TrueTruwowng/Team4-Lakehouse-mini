> Tài liệu/kết quả lịch sử trước refactor (Bronze v5 / Silver v2 / Gold v1). Không dùng lệnh hoặc kịch bản DELETE trong file này cho luồng mới. Xem [runbook DE](../README.md) và test DE mới.

# Trạng thái kiểm chứng DE và các bài lab

Đây là nơi ghi trạng thái kiểm chứng hiện hành. **Có code**, **kiểm tra offline** và **đã quan sát runtime** là các mức khác nhau. Ngày tổng hợp: 29/11/2026.

## Ma trận kiểm chứng

| Phần/ca | Code hiện có | Kết quả được ghi nhận | Bằng chứng/phạm vi |
| --- | --- | --- | --- |
| CSV → Oracle | Loader, schema, đối soát/transaction | Nạp 8 bảng bộ gốc thành công; từ chối nạp chồng đã được thực hành | Người vận hành báo kết quả ngày 17/20-11; bộ gốc 550.759 dòng |
| Loader rollback lỗi giữa lần nạp | Có xử lý rollback và unit test | Chưa diễn tập lỗi giữa lần nạp trên Oracle thật | Unit/mock không chứng minh rollback thực tế |
| Bronze Full v5 | Có | Người vận hành xác nhận thành công | Full, metadata is_deleted, mốc SCN và kiểm tra pipeline trong chat |
| Bronze thêm/sửa/xóa mềm | Có | Người vận hành đã kiểm chứng | Payload khi xóa được giữ, live/tombstone được phân biệt; [lab CRUD](bronze-crud.md) có hướng dẫn, ảnh CRUD chờ bổ sung |
| INSERT trùng khóa tại Oracle | PK nguồn có chặn | Chưa có bảng kết quả/ảnh riêng được điền trong lab CRUD | Không đồng nhất ORA-00001 ở nguồn với phép thử Spark từ chối dữ liệu trùng |
| Kích hoạt lại cùng PK | Nhánh UPSERT đặt false có trong code | Chưa chạy runtime trong lượt lab này | Người vận hành chủ động để sau |
| Retry Bronze và số đếm | Có | Đạt ca cơ bản | [Lab retry](bronze-retry.md): cùng batch/khoảng SCN, run mới, 8 accepted outputs; SQL bảng dịch không trùng |
| Silver Full v2 / init-full | Có | Người vận hành xác nhận thành công | Full build, kiểm tra và đăng ký checkpoint; không gộp hai thao tác thành một |
| Silver incremental v2 | Có | Người vận hành xác nhận SUCCEEDED | Run 89ed3976-daef-4f9a-a285-6f156b2b1dec, SCN 6326415; được Gold dùng làm nguồn |
| Retry Silver / phục hồi writer ngắt | Có và đã kiểm tra mô phỏng khi xây dựng | Chưa kiểm chứng runtime sau refactor v2 | Để bước kiểm chứng mở rộng |
| Gold bootstrap và Full | Có | SUCCEEDED, 8 model và 2 test tổng hợp đạt | Run f7c63d1d-0712-4c9b-a289-74d9b1d97664, nguồn Silver như trên |
| Trino đọc Gold | Có | Đọc đủ 8 bảng, số dòng khớp kết quả Gold | Người vận hành gửi bảng kết quả SQL |
| SQL Q01 | Có | Đã chạy trên Trino, phần kết quả tháng đã được người vận hành cung cấp | Quan sát các kỳ biên, kỳ 0 đơn và mẫu số 0; chưa xác nhận mọi nhóm/kỳ bằng đối soát độc lập |
| SQL Q09 | Có | Đã chạy sau sửa LATERAL sang UNION ALL, trả đủ 6 dòng | Hai nhóm đúng hạn/trễ × ba chặng; số mẫu riêng từng chặng |
| SQL Q02–Q08, Q10 | Có | Chưa được người vận hành chạy runtime trong lượt này | Q10 được chủ động tạm gác |
| Retry Gold | Có và đã kiểm tra mô phỏng khi xây dựng | Chưa diễn tập runtime | Không gọi Full thành công là bằng chứng ca retry đạt |
| Undo đủ 120 phút, restore/restart, tải lớn | Có một số guard/cấu hình liên quan | Chưa chứng minh toàn bộ các khả năng này | Mục tiêu cấu hình/thử ngắn không phải HA hoặc cam kết lịch sử dài |

Các verify tích hợp/schema evolution đời trước không tự chứng minh mọi ca trên layout v5 hiện tại. Chỉ mở rộng trạng thái “đạt” khi có kết quả đúng phiên bản/môi trường.

## Số dòng Gold đã quan sát

Mốc Silver SCN 6326415, Gold run nêu trên:

| Bảng | Dòng |
| --- | ---: |
| dim_customers | 99.441 |
| dim_sellers | 3.095 |
| dim_products | 32.951 |
| dim_date | 774 |
| fact_orders | 99.441 |
| fact_order_items | 112.650 |
| fact_order_payments | 103.886 |
| fact_order_reviews | 99.225 |

Đây là kết quả của máy thực hành, không là giá trị mặc định cho mọi lần chạy. Review có thể gồm dữ liệu lab; nghiệm thu số liệu nghiệp vụ chính thức cần chọn mốc Silver sau khi việc dọn lab được đồng bộ qua pipeline. Không hardcode bỏ review_id trong SQL KPI để làm đẹp số liệu.

## Cách dùng bài lab và bằng chứng

- [CRUD/trùng khóa](bronze-crud.md): hướng dẫn thực hành, điền kết quả quan sát được; ảnh CRUD có thể bổ sung sau.
- [Retry Bronze](bronze-retry.md): đã có ảnh và số liệu của ca thực hành. UUID/SCN/số đếm trong bảng ảnh là bằng chứng, không phải input cho máy khác.
- Ảnh nằm cạnh lab trong `images/`; chỉ ghi link tới ảnh thực có. Không tạo báo cáo JSON/Markdown evidence tự động hoặc đưa log thô/dataset vào Git.
- Giữ ID, SCN, phiên bản, câu kiểm tra và phạm vi kết luận khi bổ sung bằng chứng. Che credentials trước khi chia sẻ.
- Bộ `tests/ingestion` là local cá nhân; đồng đội dùng CLI/control/Trino và code dbt tests trong repo để vận hành.

Cách chạy bình thường ở [Full load](../runbooks/full-load.md), [incremental](../runbooks/incremental.md). Kiểm chứng mở rộng không phải bước bắt buộc của runbook Full khởi tạo.
