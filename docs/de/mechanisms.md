# Cơ chế DE và giá trị

| Cơ chế | Giá trị |
| --- | --- |
| SCN/Flashback | Full và delta đọc trạng thái Oracle tại mốc nhất quán, phụ thuộc cửa sổ UNDO hiện có. |
| Bronze UPSERT theo PK | Thêm/sửa đúng khóa; retry không append nhân bản. |
| Snapshot cố định | Silver/Gold tái sử dụng đúng đầu vào của lượt, không đọc main mới ngoài ý muốn. |
| Chuỗi batch | Silver không bỏ qua thay đổi khi Bronze chạy nhanh hơn. |
| Khóa chung | Chặn hai CLI Silver/Gold ghi cùng lúc; mất khóa thì cần phục hồi writer. |
| JSON history → state | Giữ inputs, checks, mốc thành công và xử lý gián đoạn; không có bảng control Silver/Gold. |
| Active run | Lượt lỗi chặn lượt mới, retry giữ cùng bộ đầu vào. |
| Test theo tầng | So payload, PK/FK, range và KPI; cảnh báo thời gian được đếm riêng. |
| Gold Full hai pha | Cập nhật cả ảnh hưởng cha/con bằng rebuild, dim/fact đạt trước marts. |
| Metadata | Bronze/Silver giữ truy vết dòng; Gold giữ truy vết lượt trong JSON. |

[Runbook](README.md). Silver v4 có WAP/quarantine; DataOps sẽ đồng bộ ở đợt sau.

## WAP + Quarantine Silver v4

WAP cô lập ứng viên trước audit; publish là chuyển ref từng bảng, không nguyên tử cả 9 bảng. Quarantine phân loại dòng lỗi status/payment/FK; chỉ công bố khi từng bảng không vượt 5% và toàn trạng thái đạt ràng buộc. JSON AUDITED cho phép retry publish mà không ghi lại dữ liệu. Chi tiết và giới hạn: [hợp đồng](contracts/silver-wap-quarantine.md).
