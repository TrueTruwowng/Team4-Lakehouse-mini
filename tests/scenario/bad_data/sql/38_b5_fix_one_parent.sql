-- KỊCH BẢN 3 / bước B5 — CHỈ SỬA ĐƠN CHA S3B-RPL-1 Ở ORACLE, KHÔNG ĐỤNG TỚI ORDER_ITEMS VÀ KHÔNG SỬA S3B-RPL-2.
-- Kỳ vọng sau khi chạy daily (Run 2):
--   - S3B-RPL-1 (orders) hợp lệ -> lên Silver/Gold -> tự RESOLVED.
--   - S3B-RPL-1 (order_items, 1) KHÔNG thay đổi ở Oracle nhưng được Auto-Replay từ Bronze snapshot -> tìm thấy cha -> lên Silver/Gold -> tự RESOLVED!
--   - S3B-RPL-2 (order_items, 1) vẫn thiếu cha -> tiếp tục PENDING với retry_count = 1, giữ nguyên first_failed_at, new_rejected_count = 0.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;

UPDATE olist.orders
   SET order_delivered_customer_date = CAST(TRUNC(SYSDATE) - 1 AS TIMESTAMP)
 WHERE order_id = 'S3B-RPL-1';

COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B5 fix: đã UPDATE ngày giao cho S3B-RPL-1 (không chạm order_items). SCN trước=&scn_before sau=&scn_after' AS info FROM dual;
EXIT
