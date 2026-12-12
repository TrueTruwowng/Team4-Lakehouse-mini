# Kiểm tra dữ liệu dbt theo batch

| File | Nội dung |
| --- | --- |
| models/silver/_silver_models.yml | NOT NULL, unique khóa đơn và FK trên toàn trạng thái Silver ứng viên. |
| models/quarantine/_quarantine_models.yml | Các cột bắt buộc của ledger quarantine. |
| silver/assert_silver_full_contract.sql | Payload/lineage kỳ vọng theo Full hoặc UPSERT phần sạch; bản cũ của UPDATE lỗi; PK ghép, required/range/format (gồm `delivered` thiếu ngày giao và thứ tự mốc thời gian đơn hàng). |
| silver/assert_silver_quarantine_contract.sql | Payload/lineage lỗi, uniqueness ledger, hard checks trên đầu vào, bảo toàn dòng, Auto-Replay `PENDING` và ngưỡng từng bảng (`quality_policy.json` — `olist-policy-v3`). |
| gold/assert_gold_core_contract.sql | Đối soát grain và dữ liệu của dim/fact với Silver đã công bố. |
| gold/assert_gold_marts_contract.sql | Đối soát mart từ dim/fact. |
| gold/warn_orders_payment_item_mismatch.sql | Cảnh báo DQ nghiệp vụ (`severity=warn`): đơn có cả item và payment nhưng lệch tổng tiền > 0,01 BRL. |

YAML Silver/quarantine chạy trên target wap. Hai contract Silver chạy trên target dev và đọc nhánh ứng viên bằng VERSION AS OF tên nhánh; phiên này cũng đọc snapshot Silver trước batch bằng ID. Gold chạy dev, core trước rồi marts; pha marts dùng eager để giữ đủ test FK mart→dim.

Model đầu ra đã ghi xong không có nghĩa đã đạt. Runner kiểm artifact run_results, test bắt buộc và bộ snapshot trước khi công bố. Lỗi test chặn publish/checkpoint. Chi tiết test ID ở history; checkpoint chỉ giữ summary. Unit/smoke ở [tests/de](../../../tests/de/README.md) không tự chạy mỗi batch.
