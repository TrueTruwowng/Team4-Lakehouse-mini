-- KỊCH BẢN 3 / bước B4 — Xóa 1.200 dòng sai S3B-D00001..S3B-D01200 ở Oracle (thay vì UPDATE).
-- Kỳ vọng: Bronze v6 bỏ qua 1.200 khóa bị DELETE (deleted_keys_ignored=1200, KHÔNG fail DATA_QUALITY_FAILED);
-- sau silver_abandon, 1.200 dòng lỗi thành DEAD (accepted_on_abandon=true) không bị tính lại vào ngưỡng;
-- run daily tiếp theo SUCCESS, chỉ đơn sạch S3B-D-ok-keep lên Silver/Gold.
SET ECHO OFF FEEDBACK ON VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
ALTER SESSION SET CONTAINER = FREEPDB1;
COLUMN scn_before NEW_VALUE scn_before NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_before FROM dual;
DELETE FROM olist.orders WHERE order_id LIKE 'S3B-D0%';
COMMIT;
COLUMN scn_after NEW_VALUE scn_after NOPRINT
SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER scn_after FROM dual;
SELECT 'B4-delete: còn lại ' || COUNT(*) || ' đơn S3B-D* ở Oracle. SCN trước=&scn_before sau=&scn_after' AS info
  FROM olist.orders WHERE order_id LIKE 'S3B-D%';
EXIT
