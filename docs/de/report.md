> Tài liệu/kết quả lịch sử trước refactor (Bronze v5 / Silver v2 / Gold v1). Không dùng lệnh hoặc kịch bản DELETE trong file này cho luồng mới. Xem [runbook DE](README.md) và test DE mới.

# Thuyết minh phần Data Engineer

Tài liệu nền để ghép vào báo cáo DOCX và phần trình bày của nhóm. Mô tả thiết kế hiện hành; kết quả được dẫn tới [bảng kiểm chứng](labs/README.md), không suy ra từ sự hiện diện của code.

## 1. Bài toán và phạm vi

Nhóm dùng tám bảng Olist để giả lập dữ liệu thương mại điện tử trong Oracle. CSV là đầu vào khởi tạo backend; pipeline nghiệp vụ lấy Oracle làm nguồn ưu tiên. Cách tổ chức này đáp ứng việc thực hành nguồn database và tránh tính trùng cùng dữ liệu CSV ở lakehouse.

DE phụ trách schema/loader nguồn, PySpark ingestion, model Silver/Gold, quy tắc dữ liệu và tính đúng khi chạy lại. Platform cung cấp runtime/quyền/storage/catalog; DataOps dùng các cổng kiểm tra, sổ chạy và runbook để kiểm chứng, theo dõi và điều tra.

Chi tiết: [hợp đồng nguồn](contracts/source.md), [điểm bàn giao](README.md).

## 2. Kiến trúc và cách tổ chức dữ liệu

Bảng Iceberg dùng JDBC Catalog trên database PostgreSQL iceberg; data/metadata files nằm trên MinIO. Database lakehouse_control giữ trạng thái pipeline, độc lập với catalog. Spark là engine đọc/ghi; dbt-spark gửi SQL qua Spark Thrift; Trino đọc cùng các bảng qua catalog chung.

Trình bày theo từng chặng, dùng các hình riêng:
- [Oracle → Bronze Full/incremental](architecture/oracle-bronze.md).
- [Bronze → Silver Full/incremental](architecture/bronze-silver.md).
- [Silver → Gold Full](architecture/silver-gold.md).

Một bảng có snapshot riêng. Tám bảng commit riêng; publication control công bố một bộ tham chiếu đã nghiệm thu, không tạo transaction Iceberg xuyên tầng.

## 3. Thiết kế ingestion

Full đọc tám bảng tại cùng SCN, ghi baseline Bronze trạng thái. Incremental dùng Flashback Versions xác định khóa đổi trong khoảng SCN, rồi lấy trạng thái cuối tại cận trên. Không cần lưu mọi sự kiện thay đổi trung gian của CDC cho phạm vi hiện tại.

PySpark MERGE vào một namespace Bronze. DELETE giữ payload và đặt is_deleted=true; UPSERT cập nhật/chèn và đặt false. Snapshot đầu vào, schema và SCN được cố định để retry không lấy phần ghi dở làm chuẩn mới. Cần đủ lịch sử undo; mất lịch sử phải xử lý bằng baseline mới có chủ đích.

Giá trị kỹ thuật và hàm thực hiện: [B01–B15](mechanisms.md). Quy tắc chi tiết: [Bronze](contracts/bronze.md).

## 4. Chuẩn hóa Silver

Silver chuẩn hóa chuỗi thuộc tính, giữ khóa nguồn, tiền DECIMAL, ZIP dạng chuỗi và NULL nghiệp vụ hợp lệ. Các bất thường được phân loại thành lỗi bắt buộc hoặc cảnh báo theo từng cột, không tự xóa dòng để đạt chất lượng.

Bốn bảng nhỏ rebuild Full. Bốn base nhóm đơn hàng MERGE thay đổi và giữ tombstone; bốn view nghiệp vụ lọc tombstone. Trino hiện đọc base với bộ lọc is_deleted=false. Checkpoint chỉ tiến khi đầu ra đã đối soát và đủ snapshot.

Nguồn quy tắc: [contract Silver](contracts/silver.md). Bố trí model: [README Silver](../../tools/dbt/models/silver/README.md).

## 5. Mô hình Gold và KPI

Gold Full build bốn dimension và bốn fact. Fact giữ grain riêng của orders/items/payments/reviews để tránh phép join nhân dòng và cộng trùng. Dimension dùng khóa tự nhiên, Type 1; không thêm hash surrogate key hoặc Unknown Member. Lịch liên tục theo ngày đặt; timestamp ngoài ngày đặt giữ NULL hợp lệ.

M01–M35 phục vụ Q01–Q10: bán hàng, cơ cấu trạng thái/danh mục, seller, mua lặp, giao hàng và review. Giá trị hàng tính từ price của các đơn delivered; freight và payment không được thay thế thước đo đó. Tăng trưởng/tỷ lệ có quy tắc kỳ biên và mẫu số 0; trung vị và distinct count được tính từ đúng tập gốc.

Nguồn định nghĩa: [contract Gold](contracts/gold.md). Câu SQL: [danh mục Q01–Q10](../../tools/dbt/analyses/gold/README.md).

## 6. Chất lượng, vận hành và kết quả

Các cổng kiểm tra gồm schema, số dòng, PK/FK, required, metadata và payload hai chiều. Bronze/Silver theo dõi stored = live + deleted. Silver/Gold có hai test tổng hợp mặc định mỗi tầng. Guard kiểm soát đầu vào, publication, checkpoint và retry; các trường hợp chưa rõ writer cần xác minh trước khi tiếp quản.

Bằng chứng hiện có gồm Full/incremental Bronze và Silver, lab retry Bronze, Full Gold, Trino đọc tám bảng và SQL Q01/Q09. Phạm vi, số đếm, ID và các ca chưa chạy được quản lý tại [ma trận kiểm chứng](labs/README.md). Không gọi đó là đã kiểm chứng toàn bộ lỗi/retry/KPI.

## 7. Bàn giao và giới hạn

Thành viên khác khởi tạo theo một file [Full load](runbooks/full-load.md); sau baseline chạy [incremental](runbooks/incremental.md), có lỗi theo [recovery](runbooks/recovery.md). [Control](control.md) giải thích thời điểm và ý nghĩa ghi nhận; [bảng cơ chế](mechanisms.md) nối thiết kế với code.

Các giới hạn hiện hành: phụ thuộc undo/snapshot còn được giữ; kiểm tra có thể quét toàn trạng thái; chưa có retention/cleanup tự động hoặc chứng minh HA/DR; DAG/metrics/dashboard nghiệm thu là phần phối hợp tiếp theo. Chạy CLI thành công không tự chứng minh các khả năng đó.

## Bản đồ lấy nội dung cho báo cáo chung

| Phần báo cáo | Nguồn nội dung chuẩn | Minh chứng nên dùng |
| --- | --- | --- |
| Kiến trúc/data zones | Architecture và contracts | Năm sequence; schema/namespace đúng code |
| Chuẩn bị nguồn | Contract source, loader/DDL | Kết quả load/commit và đếm độc lập |
| Pipeline Spark/Iceberg | Contract Bronze, mechanisms | Batch/SCN, accepted outputs, snapshot và lab retry |
| Làm sạch dữ liệu | Contract/model Silver | Checkpoint, hai test, quy tắc NULL/PK |
| Khai thác dữ liệu | Contract/model/query Gold | Run Gold, Trino và kết quả KPI thực có |
| Vận hành/troubleshooting | Control/runbooks/labs | Lần lỗi–retry, mốc không tiến khi lỗi và phạm vi chưa thử |

Khi xuất DOCX/slide, ghi môi trường, phiên bản và thời điểm của bằng chứng; dùng trạng thái kiểm chứng hiện hành, không sao chép một số liệu lab thành cam kết cho mọi môi trường.
