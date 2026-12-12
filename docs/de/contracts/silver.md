# Silver — olist-silver-v4

| Nội dung | Quy tắc |
| --- | --- |
| Đầu vào | Đúng 8 snapshot của batch Bronze Olist v6 SUCCEEDED. |
| Incremental | customers, orders, order_items, order_payments, order_reviews; MERGE theo PK đơn/ghép. |
| Full | products, sellers, product_category_name_translation; giữ nguyên khi Incremental, có thay đổi thì yêu cầu Full. |
| Layout | 8 bảng trực tiếp iceberg.silver.*; không base/view và không soft delete. |
| Chuẩn hóa | City/status/payment lower(trim), state upper(trim), giữ ZIP chuỗi và *_lenght; số nguyên cast INT. |
| Metadata | Giữ _batch_id, _source_scn, _ingested_at từ Bronze trên cả 8 bảng. |
| Test | YAML bắt buộc/unique/FK; đối soát trạng thái kỳ vọng Full/UPSERT phần sạch, PK ghép, range, ledger quarantine và ngưỡng 5% theo từng bảng. |
| Cảnh báo | time_order_anomalies ghi vào JSON; thời gian đảo ngược không làm cả lượt fail. |
| State | JSON; chỉ tiến checkpoint khi toàn bộ build/test đạt, lỗi chặn lượt mới và Gold. |
| Thứ tự | Batch kế tiếp đúng SCN/parent; không bỏ batch trung gian. Baseline đổi thì Full có chủ đích. |

[Full](../runbooks/full-load.md) · [Incremental](../runbooks/incremental.md) · [Recovery](../runbooks/recovery.md)

Quy tắc WAP, quarantine, ngưỡng 5% và phục hồi theo [hợp đồng đã chốt](silver-wap-quarantine.md). Đối soát không yêu cầu toàn Silver bằng toàn Bronze khi có dòng bị cách ly.


---

## Cập nhật Silver v5 (09/12/2026)

Xem chi tiết mục 8 trong [silver-wap-quarantine.md](silver-wap-quarantine.md): rule version `olist-silver-v5`, đọc tích lũy theo `_source_scn > scn_floor` cho cả 8 bảng, chính sách ngưỡng tập trung tại `tools/dbt/quality_policy.json`, quarantine ghi thẳng `main` với trạng thái `PENDING`/`DEAD`/`RESOLVED`, và CLI theo bước (`silver begin/write/audit/publish/commit/abandon`).
