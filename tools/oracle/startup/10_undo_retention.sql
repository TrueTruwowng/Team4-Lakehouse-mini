-- Chạy MỖI LẦN Oracle khởi động (image gvenzl: /container-entrypoint-startdb.d), bằng SYSDBA tại CDB$ROOT.
-- Idempotent: chạy lại nhiều lần cho cùng kết quả.
--
-- Mục đích: incremental Oracle → Bronze (Flashback VERSIONS BETWEEN SCN / AS OF SCN) đọc lịch sử từ undo.
-- Lịch hằng ngày cần ≥ 24 h lịch sử; đặt 7 ngày (604800 s) để job nghỉ cuối tuần hoặc vài ngày vẫn nối tiếp được.
-- Ước lượng: ~0,5–1 KB undo / thay đổi; lab vài trăm thay đổi/ngày → vài MB; 1 triệu thay đổi/ngày ≈ 5–7 GB cho 7 ngày (trên đĩa).
--
-- NOGUARANTEE (mặc định, ghi rõ): hết chỗ undo thì Oracle được xóa bản cũ sớm để giao dịch nghiệp vụ vẫn chạy;
-- pipeline khi đó gặp ORA-01555 → batch INVALID → DAG cảnh báo → chạy DAG olist_bronze_backfill (full_resync).
-- Ưu tiên hệ nguồn hơn pipeline. AUTOEXTEND giúp hầu như không phải xóa sớm.
WHENEVER SQLERROR CONTINUE
SET SERVEROUTPUT ON FEEDBACK OFF

ALTER SYSTEM SET UNDO_RETENTION = 604800 SCOPE = BOTH;

-- Tự mở rộng các datafile undo của container hiện tại (gọi cho CDB$ROOT rồi FREEPDB1 — local undo).
DECLARE
  PROCEDURE fix_undo IS
  BEGIN
    FOR t IN (SELECT tablespace_name FROM dba_tablespaces WHERE contents = 'UNDO') LOOP
      EXECUTE IMMEDIATE 'ALTER TABLESPACE ' || t.tablespace_name || ' RETENTION NOGUARANTEE';
      FOR f IN (SELECT file_id, autoextensible, maxbytes FROM dba_data_files
                 WHERE tablespace_name = t.tablespace_name) LOOP
        IF f.autoextensible = 'NO' OR f.maxbytes < 4 * 1024 * 1024 * 1024 THEN
          EXECUTE IMMEDIATE 'ALTER DATABASE DATAFILE ' || f.file_id || ' AUTOEXTEND ON NEXT 64M MAXSIZE 4G';
          DBMS_OUTPUT.PUT_LINE('undo datafile ' || f.file_id || ' (' || t.tablespace_name || '): AUTOEXTEND ON, MAXSIZE 4G');
        END IF;
      END LOOP;
    END LOOP;
  END;
BEGIN
  fix_undo;
END;
/

ALTER SESSION SET CONTAINER = FREEPDB1;

-- UNDO_RETENTION có thể đặt riêng ở từng PDB: giá trị ở root KHÔNG áp xuống FREEPDB1 nếu PDB đã có giá trị riêng
-- (từng gặp: PDB vẫn 900 s → ORA-30052 ở watermark cũ). Đặt lại 7 ngày (604800 s) ngay trong PDB chứa schema OLIST.
ALTER SYSTEM SET UNDO_RETENTION = 604800 SCOPE = BOTH;

DECLARE
  PROCEDURE fix_undo IS
  BEGIN
    FOR t IN (SELECT tablespace_name FROM dba_tablespaces WHERE contents = 'UNDO') LOOP
      EXECUTE IMMEDIATE 'ALTER TABLESPACE ' || t.tablespace_name || ' RETENTION NOGUARANTEE';
      FOR f IN (SELECT file_id, autoextensible, maxbytes FROM dba_data_files
                 WHERE tablespace_name = t.tablespace_name) LOOP
        IF f.autoextensible = 'NO' OR f.maxbytes < 4 * 1024 * 1024 * 1024 THEN
          EXECUTE IMMEDIATE 'ALTER DATABASE DATAFILE ' || f.file_id || ' AUTOEXTEND ON NEXT 64M MAXSIZE 4G';
          DBMS_OUTPUT.PUT_LINE('undo datafile ' || f.file_id || ' (' || t.tablespace_name || '): AUTOEXTEND ON, MAXSIZE 4G');
        END IF;
      END LOOP;
    END LOOP;
  END;
BEGIN
  fix_undo;
END;
/

-- In cấu hình hiệu lực để xem trong `docker compose logs oracle`.
SELECT 'FREEPDB1 undo: ' || t.tablespace_name || ' retention=' || t.retention ||
       ' undo_retention=' || (SELECT value FROM v$parameter WHERE name = 'undo_retention') AS undo_config
  FROM dba_tablespaces t WHERE t.contents = 'UNDO';
