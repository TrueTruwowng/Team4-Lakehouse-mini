# Hợp đồng Silver — WAP + Quarantine

Tài liệu ghi nhận quyết định giữa người dùng và trợ lý cho worktree `_lakehouse-dataops`. Chỉ nội dung **ĐÃ CHỐT** là yêu cầu triển khai; các phần **CHƯA CHỐT** không được tự suy diễn thành quyết định.

Trạng thái ngày **09/12/2026**: đã chốt đầy đủ phần 1–5 và triển khai code Silver v4 WAP/Quarantine. Kết quả kiểm chứng cô lập được ghi ở phần 7; chưa chạy nghiệm thu với Oracle/MinIO/JDBC Catalog thật của dự án.

## Theo dõi chốt hợp đồng

| Phần | Nội dung | Trạng thái |
| --- | --- | --- |
| 1 | Phạm vi, đầu vào và đầu ra | **ĐÃ CHỐT P1-A đến P1-E** |
| 2 | Quy tắc chất lượng và phân loại lỗi | **ĐÃ CHỐT P2-A đến P2-E** |
| 3 | Hành vi Full/Incremental, INSERT/UPDATE lỗi và quan hệ cha–con | **ĐÃ CHỐT P3-A đến P3-E** |
| 4 | Đối soát, ngưỡng và điều kiện công bố WAP | **ĐÃ CHỐT P4-A đến P4-E** |
| 5 | Vòng đời run, retry, phục hồi và bằng chứng | **ĐÃ CHỐT P5-A đến P5-F** |

## 1. Phạm vi, đầu vào và đầu ra — ĐÃ CHỐT

Người dùng xác nhận: **“oke chốt P1-A đến P1-E”**.

| Mã | Quyết định |
| --- | --- |
| **P1-A** | WAP áp dụng cho **8 bảng Silver và 1 bảng quarantine**. Bronze và Gold không áp dụng WAP trong đợt này. |
| **P1-B** | Không tạo `silver_stg` hoặc namespace staging trung gian. Ghi ứng viên trực tiếp vào nhánh WAP của các bảng đích. |
| **P1-C** | Khi chạy Incremental, chỉ 5 bảng incremental xử lý delta; 3 bảng Full giữ trạng thái đã công bố. Nếu 3 bảng Full có thay đổi trong batch Bronze incremental thì dừng preflight và yêu cầu Full Silver có chủ đích. Full Silver đọc toàn bộ 8 snapshot Bronze. |
| **P1-D** | Dùng một bảng quarantine chung: `iceberg.silver_quarantine.rejected_records`. Các dòng bị loại giữ khóa, mã lỗi, payload và lineage Bronze; chi tiết schema chốt ở các phần sau. |
| **P1-E** | Publish tuần tự từng bảng bằng `fast_forward`. Chỉ cập nhật checkpoint Silver và công bố run thành công khi đủ **9 bảng** hoàn tất. Chấp nhận khoảng trạng thái xen kẽ giữa các bảng trong lúc publish. |

### Nhóm bảng

| Nhóm | Bảng | Khi chạy Full | Khi chạy Incremental |
| --- | --- | --- | --- |
| 5 bảng incremental | `customers`, `orders`, `order_items`, `order_payments`, `order_reviews` | Đọc toàn bộ snapshot Bronze của từng bảng. | Đọc delta của batch Bronze được chọn. |
| 3 bảng Full | `products`, `sellers`, `product_category_name_translation` | Đọc toàn bộ snapshot Bronze của từng bảng. | Giữ trạng thái Silver đã công bố; nếu nguồn có thay đổi thì yêu cầu Full Silver theo P1-C. |

**Điểm thay đổi so với Silver v3 hiện tại:** code đang đọc lại toàn snapshot của 3 bảng Full trong mỗi lần Incremental. Hợp đồng mới thay hành vi đó bằng P1-C. Code v4 đã thực hiện thay đổi này; phần 7 phân biệt kết quả kiểm chứng cô lập và môi trường thật.

### Đầu vào và nhánh ứng viên

- Nhận một batch Bronze `SUCCEEDED`, đủ 8 đầu ra thuộc cùng batch/mốc nguồn, kèm `batch_id`, `source_scn`, `schema_hash` và contract version đã xác định.
- Cố định snapshot của từng bảng vào hồ sơ JSON đầu vào của run; retry không tự lấy snapshot mới.
- Mỗi run dùng một tên nhánh WAP riêng trên các bảng đích: `wap_silver_<UUID bỏ dấu gạch>` (Gold: `wap_gold_<UUID>`) theo P5-A.
- Các bảng WAP bật `write.wap.enabled=true`. Bảo đảm nhánh ứng viên tồn tại trước khi ghi/audit, gồm cả bảng giữ nguyên dữ liệu.
- Nhận diện thay đổi ở 3 bảng Full theo P3-E; hồ sơ JSON theo P5-B. Bootstrap bảng mới là phần kỹ thuật triển khai, phải bảo đảm các điều kiện nhánh và audit đã chốt.

### Đầu ra và công bố

- Phần được chấp nhận tạo trạng thái ứng viên của 8 bảng Silver; phần bị loại ghi vào nhánh của bảng quarantine chung.
- JSON ghi nhận `run_id`, đầu vào, tên nhánh, snapshot ứng viên của 9 bảng, số dòng được chấp nhận/bị loại và giai đoạn xử lý. Chi tiết cấu trúc chốt ở phần 5.
- Audit không đạt: không bắt đầu publish; checkpoint không tiến; giữ nhánh để điều tra/retry. Việc tạo bảng/thuộc tính là thay đổi metadata, không được diễn giải là đã công bố dữ liệu thành công.
- Audit đạt: publish từng bảng. Publish dở có thể khiến một số bảng đã đổi `main`; checkpoint vẫn chưa tiến. Cách retry trường hợp này sẽ chốt ở phần 5.
- Gold chỉ nhận 8 snapshot Silver đã công bố được ghi nhận bởi checkpoint thành công; không đọc nhánh WAP hoặc bảng quarantine. Không chỉ dựa vào `main` mới nhất để bỏ qua tình trạng publish chưa hoàn tất.

## 2. Quy tắc chất lượng và phân loại lỗi — ĐÃ CHỐT

Người dùng xác nhận: **“oke chốt P2-A đến P2-E”**.

| Mã | Trường hợp | Cách xử lý đã chốt |
| --- | --- | --- |
| **P2-A** | Các mốc thời gian đơn hàng đảo ngược (`time_order_anomalies`). | Giữ dòng trong Silver, đếm cảnh báo trong JSON; riêng cảnh báo này không làm run thất bại. |
| **P2-B** | `order_status` ngoài danh sách cho phép sau chuẩn hóa. | Cách ly dòng đơn hàng với mã `INVALID_ORDER_STATUS`. |
| **P2-C** | `payment_type` ngoài danh sách cho phép sau chuẩn hóa. | Cách ly dòng thanh toán với mã `INVALID_PAYMENT_TYPE`. |
| **P2-D** | Dòng thuộc lát cắt đang xử lý không tìm được cha hợp lệ trên nhánh Silver ứng viên. | Cách ly dòng với mã `ORPHAN_FK`. Sau xử lý, nếu toàn bộ trạng thái Silver ứng viên vẫn vi phạm FK thì dừng run, không publish. |
| **P2-E** | Các vi phạm bắt buộc khác: PK thiếu/trùng, NULL bắt buộc, range/format, schema/cast, lỗi đối soát hoặc vượt ngưỡng cách ly. | Dừng run, không bắt đầu publish. Giữ các chốt Oracle/Bronze hiện tại; không nới constraint hoặc bỏ kiểm tra nguồn để phục vụ quarantine Silver. |

### Danh sách giá trị và chuẩn hóa

- `order_status`: `delivered`, `shipped`, `canceled`, `unavailable`, `invoiced`, `processing`, `created`, `approved`.
- `payment_type`: `credit_card`, `boleto`, `voucher`, `debit_card`, `not_defined`.
- Kiểm tra hai danh sách sau `lower(trim(...))`; chỉ khác chữ hoa hoặc khoảng trắng đầu/cuối chưa phải lỗi.
- NULL ở cột được phép nullable vẫn hợp lệ, không tự chuyển thành quarantine. NULL bắt buộc thuộc P2-E.
- Các kiểm tra range/format bắt buộc đã có (ví dụ số tiền/thuộc tính không âm, điểm review, định dạng ZIP/state) tiếp tục được giữ. Chưa chuyển thêm các nhóm này sang quarantine trong phần 2.

### Phạm vi FK của P2-D

- `orders.customer_id` → `customers.customer_id`.
- `order_items.order_id` → `orders.order_id`; `product_id` → `products.product_id`; `seller_id` → `sellers.seller_id`.
- `order_payments.order_id` và `order_reviews.order_id` → `orders.order_id`.
- Tra cứu trên **toàn bộ trạng thái cha hợp lệ của nhánh ứng viên**, gồm cả dữ liệu lịch sử; không chỉ tìm trong delta của batch.
- Phân loại `ORPHAN_FK` cho dòng đầu vào đang xử lý; audit FK trên toàn bộ trạng thái Silver để phát hiện vi phạm còn lại. Không suy ra rằng tất cả dòng con lịch sử tự động bị cách ly khi một bản cập nhật cha lỗi; hành vi giữ bản cũ và phục hồi theo phần 3.

### Ranh giới giữa các phần của hợp đồng

- Dữ liệu Bronze được công bố đã qua kiểm tra của Oracle/Bronze; Silver tiếp tục kiểm tra quy tắc nghiệp vụ và kết quả biến đổi. Code WAP/Quarantine theo hợp đồng này đã có; phạm vi kết quả chạy ở phần 7.
- Cách tính, giá trị ngưỡng quarantine và đối soát theo phần 4; đã chốt tối đa **5% theo từng bảng**.
- Schema quarantine, thứ tự chọn mã lỗi chính và hành vi INSERT/UPDATE lỗi đã chốt ở phần 3.

## 3. Hành vi xử lý dữ liệu — ĐÃ CHỐT

Người dùng xác nhận **“oke chốt”** cho đề xuất P3-A đến P3-E, schema quarantine và khác biệt Full/Incremental khi UPDATE lỗi.

| Mã | Nội dung | Hành vi đã chốt |
| --- | --- | --- |
| **P3-A** | Full Silver. | Đọc đủ 8 snapshot Bronze. Trạng thái Silver ứng viên chỉ chứa phần hợp lệ của snapshot hiện tại; không giữ bản cũ để bù cho dòng bị quarantine. Các lỗi dừng run của P2-E vẫn chặn publish. |
| **P3-B** | Incremental Silver. | UPSERT dòng hợp lệ theo PK. INSERT lỗi: ghi quarantine, chưa thêm vào Silver. UPDATE lỗi: ghi phiên bản lỗi vào quarantine, giữ nguyên bản hợp lệ cũ và lineage cũ trong Silver. |
| **P3-C** | Quan hệ cha–con. | Xử lý cha trước con. Nếu cha chưa tồn tại trong Silver ứng viên thì cách ly dòng con đang xử lý. Nếu bản cha hợp lệ cũ vẫn được giữ thì dòng con có thể đi tiếp khi FK hợp lệ. Không tự động cách ly toàn bộ lịch sử dòng con. |
| **P3-D** | Lịch sử quarantine. | Mỗi dòng lỗi có một mã lỗi chính; ưu tiên lỗi status/payment type trước lỗi FK. Ghi MERGE theo `(run_id, table_name, record_pk)` để retry không nhân đôi. Giữ lịch sử quarantine cả khi chạy Full. |
| **P3-E** | Khi cần Full Silver. | Chạy Full nếu một trong 3 bảng Full có `source_count > 0` trong batch Bronze incremental; hoặc khi cần đưa trở lại các dòng con từng bị cách ly nhưng không xuất hiện trong delta mới sau khi sửa cha. |

### Schema quarantine đã chốt

Bảng `iceberg.silver_quarantine.rejected_records` gồm các cột:

```text
run_id, table_name, record_pk, reason_code, payload_json,
_batch_id, _source_scn, _ingested_at, quarantined_at
```

- `record_pk` chứa đủ thành phần PK của từng bảng; ví dụ `order_reviews` gồm cả `review_id` và `order_id`.
- `payload_json` giữ dòng gốc phục vụ điều tra; `_batch_id`, `_source_scn`, `_ingested_at` giữ lineage Bronze của dòng đó. Không thay lineage của bản hợp lệ cũ bằng lineage của UPDATE bị cách ly.
- Mã lỗi chính thuộc các nhóm đã chốt ở P2-B đến P2-D. Một dòng có cả lỗi status/payment type và FK vẫn chỉ tạo một bản ghi quarantine cho run theo P3-D.
- Full không xóa trắng lịch sử quarantine. Chi tiết thời điểm, định danh run và lưu bằng chứng khi retry thuộc phần 5.

### Phạm vi nhận diện thay đổi và phục hồi

- P3-E kiểm tra `source_count` của `products`, `sellers`, `product_category_name_translation` trong **batch Bronze incremental** được chọn. Đây là số khóa thay đổi thu được ở nguồn; không dùng `target_count` (tổng số dòng trạng thái) để kết luận có thay đổi.
- Dòng được sửa tại Oracle và xuất hiện trong delta mới được xét lại theo quy tắc bình thường. Sửa cha không bảo đảm các dòng con cũ tự xuất hiện trong delta; trường hợp đó phục hồi bằng Full Silver từ snapshot Bronze mới sau khi sửa nguồn.
- Không bổ sung hàng đợi replay tự động trong phạm vi đã chốt này. Thủ tục xử lý run đang lỗi trước khi chuyển sang Full theo P5-C/P5-D.

### Khác biệt Full và Incremental được chấp nhận

UPDATE bị quarantine có thể còn bản hợp lệ cũ trong Silver Incremental; Full sẽ chỉ lấy phần hợp lệ của snapshot hiện tại nên không giữ bản cũ đó. Khi có quarantine, kết quả Full và Incremental có thể khác nhau đúng theo P3-A/P3-B; bộ đối soát ở phần 4 phải phản ánh hành vi này.

## 4. Đối soát và điều kiện công bố — ĐÃ CHỐT

Người dùng xác nhận **“oke chốt”** cho P4-A đến P4-E, gồm ngưỡng tối đa **5% theo từng bảng**.

| Mã | Nội dung | Quy tắc đã chốt |
| --- | --- | --- |
| **P4-A** | Bảo toàn đầu vào. | Theo từng bảng: `input_count = accepted_count + rejected_count`. Mỗi dòng được phân loại đúng một lần; không bỏ sót hoặc xuất hiện ở cả hai nhóm. |
| **P4-B** | Kiểm tra trạng thái Silver. | Full: đối chiếu với toàn bộ phần hợp lệ sau chuẩn hóa. Incremental: đối chiếu trạng thái trước batch UPSERT phần delta hợp lệ; bản cũ của UPDATE lỗi phải được giữ nguyên. Ba bảng Full giữ nguyên trạng thái khi chạy Incremental. |
| **P4-C** | Kiểm tra dữ liệu và quarantine. | Silver đạt kiểm tra PK, NULL bắt buộc, FK, range/format và lineage. Quarantine giữ đúng payload/lineage đầu vào, đúng mã lỗi và không trùng khóa `(run_id, table_name, record_pk)`. Chỉ đếm quarantine thuộc run hiện tại. |
| **P4-D** | Ngưỡng cách ly. | Tối đa **5% trên từng bảng**; bất kỳ bảng nào vượt ngưỡng thì dừng cả run. Đầu vào rỗng phải có `rejected_count = 0` và không vi phạm ngưỡng. |
| **P4-E** | Điều kiện publish. | Đủ 9 nhánh ứng viên, tất cả kiểm tra đạt, snapshot không thay đổi ngoài dự kiến và bằng chứng audit đã lưu bền vững vào JSON. Publish tuần tự; xác minh đủ 9 đầu ra khớp snapshot đã audit rồi mới ghi `SUCCEEDED` và tiến checkpoint. |

### Định nghĩa số đếm và ngưỡng

```text
input_count = accepted_count + rejected_count
rejection_ratio = rejected_count / input_count   (khi input_count > 0)
```

- **Full:** `input_count` là số dòng trong snapshot Bronze của từng bảng thuộc đầu vào đã chốt.
- **Incremental:** `input_count` là số dòng delta đang xử lý của 5 bảng incremental. Ba bảng Full giữ nguyên; không lấy tổng số dòng lịch sử của chúng làm mẫu số để giảm tỷ lệ lỗi.
- `accepted_count` là số dòng đầu vào được chấp nhận, không phải tổng số dòng Silver sau MERGE. UPDATE lỗi có thể còn bản cũ trong Silver nhưng dòng đầu vào lỗi vẫn tính vào `rejected_count`.
- `rejected_count` chỉ tính dòng của **run hiện tại và bảng đang xét**, không tính toàn bộ lịch sử của bảng quarantine. Mỗi dòng tính một lần theo mã lỗi chính của P3-D.
- Khi `input_count > 0`, tỷ lệ **<= 5%** đạt ngưỡng; **> 5%** dừng run. Không dùng tỷ lệ tổng của 8 bảng để thay thế kiểm tra từng bảng.
- Khi `input_count = 0`, bắt buộc `accepted_count = rejected_count = 0`; không thực hiện phép chia cho 0. Vẫn thực hiện các kiểm tra trạng thái ứng viên có liên quan.
- Run có quarantine vẫn có thể `SUCCEEDED` nếu nằm trong ngưỡng và mọi kiểm tra bắt buộc khác đều đạt. Cảnh báo P2-A được ghi riêng; không tính thành quarantine.

| input_count | rejected_count | Tỷ lệ | Kết quả ngưỡng |
| --- | --- | --- | --- |
| 100 | 3 | 3% | Đạt |
| 20 | 1 | 5% | Đạt |
| 10 | 1 | 10% | Dừng run |
| 0 | 0 | Không chia | Đạt |

### Bằng chứng đối soát trước công bố

- Kiểm tra đủ và không chồng lấn các dòng đầu vào được chấp nhận/bị loại; kiểm tra số dòng không thay thế đối soát payload và lineage.
- Đối soát trạng thái Silver theo đúng P3-A/P3-B. Không giữ nguyên giả định Silver luôn bằng toàn bộ Bronze sau chuẩn hóa khi có quarantine.
- Audit FK trên toàn bộ trạng thái Silver ứng viên, gồm cả lịch sử. Phát hiện vi phạm bắt buộc còn lại thì không publish dù tỷ lệ quarantine dưới 5%.
- Kiểm tra đúng snapshot trên nhánh ứng viên, không chỉ kiểm tra `main`. Ghi bền vững bộ snapshot ứng viên của 9 bảng và kết quả audit trước khi bắt đầu publish.
- Sau publish, kiểm tra đủ 9 đầu ra khớp bộ snapshot đã audit. Tiếp tục publish dở và phục hồi JSON theo P5-C/P5-E.

## 5. Vòng đời run, retry và phục hồi — ĐÃ CHỐT

Người dùng xác nhận **“Chốt P5-A đến P5-F”**.

| Mã | Nội dung | Quy tắc đã chốt |
| --- | --- | --- |
| **P5-A** | Định danh và writer. | Mỗi run có UUID riêng; nhánh là `wap_silver_<UUID bỏ dấu gạch>` cho Silver và `wap_gold_<UUID>` cho Gold (Silver và Gold dùng chung run_id của DAG run; tên nhánh mang tên tầng để Gold đọc snapshot Silver không bị Iceberg báo "Cannot override ref"). Giữ khóa writer chung hiện tại. Ghi hồ sơ run trước khi bắt đầu thay đổi bảng. |
| **P5-B** | Bằng chứng JSON. | Dùng `state.json`, bản `.bak` và `history/` hiện có. Lưu đầu vào, phiên bản rule, ngưỡng áp dụng, snapshot trước chạy, 9 snapshot ứng viên, checks và giai đoạn xử lý. Payload lỗi nằm trong bảng quarantine. |
| **P5-C** | Retry. | Giữ run ID, nhánh, đầu vào và quy tắc. Chưa có bằng chứng audit hoàn tất: chạy lại build/audit. Đã lưu bằng chứng audit: chỉ tiếp tục publish và hoàn tất checkpoint. Trước retry phải xác minh writer cũ đã dừng. |
| **P5-D** | Lỗi do dữ liệu đầu vào. | Retry cùng snapshot không nhận bản sửa mới ở Oracle. Khi cần đổi đầu vào: sửa nguồn, tạo batch Bronze mới, chủ động đóng run lỗi trước publish và giữ lịch sử, rồi chạy Full Silver mới. Không đánh dấu run lỗi thành công. |
| **P5-E** | Phục hồi JSON. | Khôi phục từ backup/history và đối chiếu snapshot thực tế; không tự nhận `main` mới nhất làm checkpoint. Mất toàn bộ bằng chứng: dừng, chỉ khởi tạo lại bằng Full có chủ đích sau khi xác minh writer đã dừng. |
| **P5-F** | Giữ và dọn nhánh. | Giữ nhánh của run chưa giải quyết. Chỉ dọn nhánh thành công sau khi checkpoint được lưu bền vững. Đợt đầu hướng dẫn dọn thủ công; chưa tự động expire snapshot/file dữ liệu. |

### Publish dở và hoàn tất checkpoint

| Snapshot `main` hiện tại của từng bảng | Hành động khi retry |
| --- | --- |
| Bằng snapshot trước chạy | Publish bảng đó. |
| Bằng snapshot ứng viên đã audit | Đã hoàn tất; bỏ qua. |
| Khác cả hai | Dừng để điều tra; không tự ghi đè. |

- Nếu đã publish đủ 9 bảng nhưng ghi checkpoint lỗi: xác minh bộ snapshot đã audit rồi hoàn tất JSON; không chạy lại dbt chỉ vì lỗi ghi checkpoint.
- Nhánh ứng viên phải còn khớp bằng chứng audit. Nhánh không khớp thì dừng, không coi dữ liệu mới trên nhánh là đã được audit.
- P5-D chỉ cho phép đóng run theo luồng đơn giản khi **chưa bắt đầu publish**. Run đã publish dở phải giải quyết theo P5-C trước khi mở run mới.
- Khi audit thất bại, dữ liệu quarantine của lần thử nằm trên nhánh WAP, chưa công bố trên `main`. Runbook phải hướng dẫn cách xem nhánh phục vụ điều tra.

### Kịch bản nghiệm thu tối thiểu đã chốt

- Full đầu tiên và Incremental INSERT/UPDATE.
- Dòng lỗi mới; UPDATE lỗi giữ bản hợp lệ cũ cùng lineage.
- FK cha–con; phục hồi dòng con bằng Full khi sửa cha không tạo delta mới cho con.
- Batch rỗng và biên ngưỡng 5% theo từng bảng.
- Lỗi trước publish; publish dở; lỗi ghi checkpoint sau khi đã publish.
- Phục hồi JSON từ bằng chứng và từ chối tự phục hồi khi thiếu bằng chứng.

## Quan hệ với tài liệu hiện tại

- [Contract Silver v4](silver.md) tóm tắt quy tắc đang chạy và dẫn chiếu sang chi tiết WAP/Quarantine tại tài liệu này.
- `refactor.md` là ghi chú lập kế hoạch ban đầu trước khi chốt WAP/Quarantine; khi có khác biệt, ưu tiên hợp đồng đã chốt trong tài liệu này.
- Phần 1–5 đã chốt đầy đủ và đã triển khai code Silver v4. Không tự đổi quyết định đã chốt nếu chưa có quyết định thay thế; bằng chứng kiểm chứng ở phần 7.

## 6. Khoanh vùng file triển khai

Giữ ba file Python vận hành `run_dbt.py`, `state_store.py`, `de_worker.py`. Tái sử dụng materialization chuẩn của dbt-spark. Không tạo bảng staging vật lý; không bổ sung module Python vận hành thứ tư.

### File code/cấu hình đã khoanh vùng

Tất cả đường dẫn tính từ gốc repository.

| File / nhóm file | Phạm vi thay đổi |
| --- | --- |
| `tools/dbt/run_dbt.py` | Điều phối build/audit và publish; đóng băng đầu vào/rule/ngưỡng/nhánh; chặn Incremental khi 3 bảng Full có thay đổi; retry theo giai đoạn; thao tác đóng run lỗi trước publish và yêu cầu Full mới; bàn giao riêng 8 snapshot Silver cho Gold. |
| `tools/dbt/state_store.py` | Lưu tiến độ/audit bền vững trước publish; giữ bằng chứng và checkpoint khi lỗi; đóng run không đánh dấu thành công; phục hồi JSON với xác minh snapshot; giữ khả năng đọc history đã có. |
| `tools/dbt/de_worker.py` | Bootstrap bảng mới, tạo/kiểm tra nhánh, hỗ trợ bảng quarantine khác namespace, gọi đúng target và nhóm model; audit trên nhánh; publish idempotent 9 bảng; kiểm tra snapshot trước/sau; giữ luồng Gold hiện tại. |
| `tools/dbt/profiles.yml` | Thêm target WAP và cấu hình nhánh theo run, overwrite STATIC; target dev phục vụ kiểm tra snapshot cũ, publish và Gold. |
| `tools/dbt/dbt_project.yml` | Cấu hình WAP chỉ cho Silver/quarantine; khóa hành vi full-refresh làm thay thế bảng hiện hữu; thêm nhóm model/test quarantine và chuẩn hóa nhãn phiên bản Silver. |
| `tools/dbt/Dockerfile` | Kiểm soát việc adapter ghi đè ANSI để đáp ứng quy tắc cast; giữ bộ phiên bản đã pin. Mã adapter trong image hiện tại ép `spark.sql.ansi.enabled=false`, nên profiles.yml riêng chưa đủ bảo đảm cast nghiêm ngặt. Kiểm chứng lại cấu hình hiệu lực khi triển khai. |
| `tools/dbt/macros/read_bronze_batch.sql` | Giữ đọc snapshot Bronze v6 đã cố định; cập nhật kiểm tra phiên bản hợp đồng Silver mới. Không sửa luồng Oracle→Bronze. |
| `tools/dbt/macros/silver_models.sql` | Chọn nguồn Full/delta đúng hợp đồng; dùng chung phần chuẩn hóa để Silver và quarantine không lệch logic; thêm helper đọc trạng thái trước batch và nhánh ứng viên cho audit. |
| `tools/dbt/models/silver/customers.sql` | WAP materialization/nguồn đọc mới; giữ chuẩn hóa và PK. |
| `tools/dbt/models/silver/orders.sql` | WAP materialization; chọn UPSERT/overwrite theo mode; lọc lỗi status/FK theo quy tắc chung. |
| `tools/dbt/models/silver/order_items.sql` | WAP materialization; lọc FK theo trạng thái cha ứng viên; giữ PK ghép và chuẩn hóa. |
| `tools/dbt/models/silver/order_payments.sql` | WAP materialization; lọc lỗi payment type/FK; giữ PK ghép. |
| `tools/dbt/models/silver/order_reviews.sql` | WAP materialization; lọc FK; giữ PK `(review_id, order_id)`. |
| `tools/dbt/models/silver/products.sql` | Full dùng incremental materialization với insert_overwrite; không ghi lại trong Incremental theo P1-C. |
| `tools/dbt/models/silver/sellers.sql` | Full dùng incremental materialization với insert_overwrite; không ghi lại trong Incremental theo P1-C. |
| `tools/dbt/models/silver/product_category_name_translation.sql` | Full dùng incremental materialization với insert_overwrite; không ghi lại trong Incremental theo P1-C. |
| `tools/dbt/models/silver/_silver_models.yml` | Giữ test not_null/unique/FK trên toàn ứng viên; cập nhật mô tả/nhãn contract nếu cần. |
| `tools/dbt/tests/silver/assert_silver_full_contract.sql` | Đối soát đúng Full hoặc trạng thái trước batch UPSERT phần sạch; kiểm tra bản cũ/lineage giữ nguyên khi UPDATE lỗi, 3 bảng Full không đổi và các ràng buộc dữ liệu. |
| `tools/spark/conf/spark-defaults.conf` | Khai báo rõ Thrift singleSession=false. Không đổi catalog, warehouse hoặc tài nguyên dịch vụ trong phạm vi này. |

### File mới trong đợt triển khai

| File mới | Vai trò |
| --- | --- |
| `tools/dbt/macros/silver_quality.sql` | Quy tắc phân loại dùng chung, mã lỗi chính, tra cứu FK ứng viên, tạo khóa và payload quarantine; dùng cả cho phần hợp lệ và phần bị loại. |
| `tools/dbt/models/quarantine/rejected_records.sql` | Một bảng quarantine Iceberg, MERGE theo run/table/PK và giữ lịch sử qua Full. |
| `tools/dbt/models/quarantine/_quarantine_models.yml` | Khai báo schema và test cơ bản của quarantine. |
| `tools/dbt/tests/silver/assert_silver_quarantine_contract.sql` | Đối soát đầy đủ/không chồng lấn đầu vào, accepted/rejected, payload/lineage quarantine, khóa không trùng và ngưỡng từng bảng; kiểm tra lỗi bắt buộc trên đầu vào không bị che bởi việc cách ly dòng. |
| `tests/de/test_wap_quarantine.py` | Kiểm thử tập trung vào quyết định WAP/quarantine: ngưỡng, phiên bản ứng viên, retry và điều kiện publish. |
| `docs/de/runbooks/silver-wap-quarantine.md` | Hướng dẫn Full/Incremental, xem nhánh/main, xem dòng lỗi, retry/publish dở, đóng run trước publish, phục hồi JSON và dọn nhánh thủ công. |

### Kiểm thử và tài liệu liên quan

| Nhóm file | Mục đích |
| --- | --- |
| `tests/de/test_launchers.py` | Điều phối mới, giữ 8 đầu vào Gold, gate 3 bảng Full, đóng run lỗi đúng điều kiện và không publish sớm. |
| `tests/de/test_state_store.py` | Bằng chứng audit trước publish, checkpoint không tiến khi lỗi, đóng run, retry và phục hồi JSON. |
| `tests/de/test_macros.py` | Cùng quy tắc cho accepted/rejected; đọc đúng Full/delta; đúng thứ tự cha–con và mã lỗi. |
| `tests/de/spark_smoke.py` | Branch, STATIC overwrite rỗng, snapshot ứng viên và bảo vệ main trên Spark/Iceberg. |
| `tests/de/run_stack_smoke.py` | CLI→dbt→Thrift, các điểm lỗi/retry, audit thực tế và hồi quy 22 model Gold. |
| `tests/de/seed_thrift.py` | Fixture hợp lệ/lỗi, FK, batch rỗng, nhóm Full thay đổi và biên 5%. |
| `tools/dbt/README.md`, `tools/dbt/models/silver/README.md`, `tools/dbt/tests/README.md`, `tests/de/README.md` | Cập nhật cách chạy, contract và phân biệt test theo batch với test phát triển. |
| `docs/de/README.md`, `docs/de/contracts/silver.md`, `docs/de/architecture/bronze-silver.md`, `docs/de/control.md` | Liên kết hợp đồng mới và cập nhật kiến trúc, giao diện/checkpoint, trạng thái triển khai. |
| `docs/de/runbooks/full-load.md`, `docs/de/runbooks/incremental.md`, `docs/de/runbooks/recovery.md`, `docs/de/mechanisms.md` | Đồng bộ quy trình vận hành, xử lý lỗi và giới hạn WAP. |

### Ranh giới và chuyển phiên bản

- Kế hoạch gồm **19 file code/cấu hình/data-test hiện có**, **6 file kiểm thử hiện có**, và **6 file mới** (4 file SQL/YAML cho pipeline, 1 file test Python, 1 runbook). Các tài liệu hiện có ở bảng trên là phần bàn giao đi kèm.
- Dự kiến nâng rule Silver từ `olist-silver-v3` sang một phiên bản mới (`olist-silver-v4`), vì quarantine thay đổi trạng thái dữ liệu được chấp nhận; Bronze v6 và công thức Gold giữ nguyên. Full Silver có chủ đích sẽ lập checkpoint theo rule mới; không tự gắn nhãn mới cho checkpoint cũ.
- Giữ giao diện đầu vào Gold gồm 8 bảng Silver. Snapshot quarantine và tiến độ publish 9 bảng nằm trong hồ sơ WAP riêng, không đưa quarantine thành nguồn Gold.
- Không sửa DDL/loader Oracle, Spark ingest Bronze, SQL control Bronze, model SQL Gold, macro `gold_inputs.sql`, Compose, cấu hình Trino, Airflow hoặc dashboard trong đợt này. Các plugin DataOps cũ cần được đồng bộ ở đợt riêng trước khi sử dụng để điều phối/recovery/cleanup layout mới.
- Không sửa `.env`, không thêm service/dependency, không reset dữ liệu dự án hoặc dọn nhánh thực tế. Khi áp dụng vào stack thật cần restart Thrift để nhận cấu hình server và dùng image dbt đã rebuild.
- Thứ tự triển khai: cấu hình/macro/model → audit dữ liệu → runner/state/publish/recovery → kiểm thử cô lập và tích hợp JDBC/MinIO → runbook. Các bước code đã thực hiện; kiểm chứng tập trung theo yêu cầu tiết kiệm thời gian. Một số test hiện có được tái sử dụng thay vì sửa lại khi đã đủ bao phủ.

## 7. Kết quả kiểm chứng — 09/12/2026

| Kiểm tra đã chạy | Kết quả quan sát |
| --- | --- |
| Python unit | 47 tests đạt; gồm audit lưu bền vững trước publish, publish-only retry, abandon và từ chối phục hồi khi mất toàn bộ bằng chứng. |
| dbt parse | Đạt với dbt-core 1.12.7 / dbt-spark 1.10.3. |
| Spark engine smoke | Đạt: đọc snapshot Bronze trong phiên WAP, ứng viên cô lập với main, STATIC overwrite rỗng, publish lần đầu và lần tiếp theo. |
| Stack smoke | Đạt với PostgreSQL + Spark 3.5.5/Iceberg 1.8.1 Thrift tạm: Full Silver, Gold Full 22 model, Incremental có INSERT/UPDATE lỗi, giữ bản cũ, FK quarantine, biên 5%, publish dở/retry, vượt ngưỡng và abandon. |
| Working tree | git diff --check đạt; không stage/commit/push. |

Thrift OpenSession cần prefix `set:` để áp dụng server_side_parameters. Probe thực tế xác nhận key không prefix bị bỏ qua; profile/worker đã sửa và model kiểm tra đúng WAP branch cùng ANSI trước ghi. Image dbt đã rebuild để bỏ việc adapter ép ANSI=false.

Stack smoke dùng Hadoop catalog/warehouse tạm và dữ liệu tổng hợp, không dùng Oracle/MinIO hay JDBC Catalog thật của dự án. Chưa coi đây là nghiệm thu môi trường thật hoặc bằng chứng dashboard/Airflow đã tương thích. Runbook áp dụng: [Silver WAP + Quarantine](../runbooks/silver-wap-quarantine.md).


---

## 8. Cập nhật Hợp đồng Silver v5 — Pipeline Thống Nhất (09/12/2026)

Các điều chỉnh đã chốt với nhóm trưởng khi hợp nhất lên pipeline thống nhất (`olist-silver-v5`, `olist-gold-v3`, `olist-v6-upsert-only`):

| Mã thay đổi | Nội dung v5 mới |
|---|---|
| **P1-A** | WAP áp dụng cho **8 bảng Silver** và **22 bảng Gold** (chia 3 hạng `dims`/`facts`/`marts`). Bảng quarantine `iceberg.silver_quarantine.rejected_records` đặt `write.wap.enabled=false`, ghi thẳng `main` bằng delete+append theo `(run_id, table_name)` để retry không nhân đôi và Grafana đọc ngay được lỗi của run FAILED/ABANDONED. |
| **P1-C / P3-E** | **Cả 8 bảng Silver** đều hỗ trợ Incremental tích lũy theo `_source_scn > scn_floor` (`chain_to()` nối từ checkpoint tới batch Bronze `SUCCEEDED` mới nhất). Bỏ cổng bắt buộc Full cho 3 bảng dim. |
| **P1-E** | Publish tuần tự 8 bảng Silver (không có task publish cho quarantine). Chỉ bắt đầu publish sau khi cả 8 bảng đã audit đạt (D3). |
| **P2-E** | Mọi lỗi mức dòng đều vào quarantine với thứ tự ưu tiên: `REQUIRED_NULL` (gồm cả `orders` trạng thái `delivered` thiếu `order_delivered_customer_date`) → `INVALID_FORMAT` (zip `^[0-9]{5}$`, state `^[A-Z]{2}$`) → `INVALID_RANGE` → `INVALID_DATE` (so với `as_of` đóng băng: không quá `as_of` + 7 ngày, ngày giao dự kiến và `shipping_limit_date` không quá + 365 ngày; và kiểm thứ tự thời gian đơn hàng `order_timestamp_sequence`: mua ≤ duyệt ≤ bàn giao ≤ giao khách) → `INVALID_ORDER_STATUS` → `INVALID_PAYMENT_TYPE` → `ORPHAN_FK`. Chỉ **lỗi cấu trúc** (PK NULL/trùng, lỗi schema/cast, lệch đối soát) dừng run. Chế độ `INCREMENTAL` kiểm `row_quality_leak` trên tập dòng xử lý trong run hiện tại để nâng cấp quy tắc mới không làm gãy dữ liệu lịch sử chưa chạy lại Full. |
| **P3-D** | Bổ sung cột `reason_detail`, `status` (`PENDING` cho `ORPHAN_FK`, `DEAD` cho lỗi giá trị/định dạng, `RESOLVED`, `REJECTED`), `retry_count`, `first_failed_at`, `resolved_at`, `resolved_run_id`, `accepted_on_abandon`, và `rejected_at`, `rejected_by`, `rejected_reason`. **Auto-Replay (`PENDING` `ORPHAN_FK`)**: cấu hình `replay` (`enabled=true`, `max_retries=3`, `ttl_hours=72`) tại `tools/dbt/quality_policy.json`. Trong mỗi lượt `daily`, Silver đọc kèm các dòng `PENDING` từ snapshot Bronze cố định (`quarantine_snapshot_id` đóng băng ở `silver begin`), ghép kiểm tra lại khóa ngoại với nhánh cha ứng viên; nếu cha đã có thì tự lên Silver và tự chuyển `RESOLVED` (`s._source_scn >= q._source_scn`), nếu vẫn thiếu cha thì tăng `retry_count` (giữ nguyên `first_failed_at`, không đếm lại vào `new_rejected_count`, tự dọn bản `PENDING` cũ khi publish) và chuyển `DEAD` khi chạm `max_retries` hoặc `ttl_hours`. Dòng `DEAD` chỉ tự `RESOLVED` khi `main` có phiên bản sạch mới hơn (`s._source_scn > q._source_scn`). |
| **P4-D** | Ngưỡng cấu hình tập trung tại `tools/dbt/quality_policy.json` (`olist-policy-v3`, hiệu chỉnh cho quy mô 100k–200k đơn/ngày): `dim` 0,5% (50 bps, sàn `20` dòng), `fact` 2% (200 bps, sàn `100` dòng), trần tỷ lệ cứng `max_ratio_cap_bps=1000` (10%) áp dụng khi `input_count >= cap_min_input (100)`. Điều kiện dừng theo từng bảng: `(new_rejected > floor và new_rejected × 10000 > input × tier_bps)` **hoặc** `(input >= cap_min_input và new_rejected × 10000 > input × max_ratio_cap_bps)`. Các phiên bản `(table_name, record_pk, _source_scn)` đang Auto-Replay (`PENDING` cũ), đã `REJECTED` hoặc đã chấp nhận `DEAD` khi abandon không bị tính lại vào `new_rejected`. |
| **P5-A / P5-C / P5-D** | Một UUID chung (`uuid5`) cho Bronze/Silver/Gold/quarantine/run_status. CLI tách theo bước idempotent (`begin` → `write` → `audit` → `publish` → `commit`, `abandon` hỗ trợ cả Silver và Gold). Sau `abandon`, không còn `require_full_after_abandon`; run kế tiếp đọc tích lũy từ `scn_floor` của checkpoint cũ. |
