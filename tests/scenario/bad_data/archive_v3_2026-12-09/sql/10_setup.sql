-- KICH BAN 3 (DU LIEU THU, co chu y sai): dung schema rieng dq_scenario3, KHONG dung vao bronze/silver/gold that.
-- 20 dong sach (lay tu Silver that) + cac dong sai co danh dau S3-. Chay bang Spark SQL (beeline).
CREATE SCHEMA IF NOT EXISTS dq_scenario3;

CREATE OR REPLACE TABLE dq_scenario3.silver_customers USING iceberg AS
SELECT * FROM (SELECT * FROM silver.customers LIMIT 20)
UNION ALL SELECT 'S3-CUST-NULLZIP',    'S3-U1', CAST(NULL AS STRING), 'sao paulo', 'SP'   -- zip NULL
UNION ALL SELECT 'S3-CUST-NULLCITY',   'S3-U2', '01001', CAST(NULL AS STRING),     'SP'   -- city NULL
UNION ALL SELECT 'S3-CUST-BADSTATE',   'S3-U3', '01001', 'sao paulo',              'S1'   -- state khong phai 2 chu cai
UNION ALL SELECT 'S3-CUST-BLANKSTATE', 'S3-U4', '01001', 'sao paulo',              ''     -- state rong
UNION ALL SELECT 'S3-CUST-BADZIP',     'S3-U5', '1234',  'sao paulo',              'SP';  -- zip 4 chu so (quy tac cu da bat)

CREATE OR REPLACE TABLE dq_scenario3.silver_orders USING iceberg AS
SELECT * FROM (SELECT * FROM silver.orders LIMIT 20)
UNION ALL SELECT 'S3-ORD-FUTURE', 'S3-CUST-BADSTATE', 'created', TIMESTAMP_NTZ '2099-01-01 00:00:00', CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), TIMESTAMP_NTZ '2099-02-01 00:00:00'
UNION ALL SELECT 'S3-ORD-OLD',    'S3-CUST-BADSTATE', 'created', TIMESTAMP_NTZ '1999-12-31 00:00:00', CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), TIMESTAMP_NTZ '2000-01-31 00:00:00'
-- ngay khong ton tai: chuyen kieu cho NULL, quy tac cu invalid_required (purchase NULL) phai bat
UNION ALL SELECT 'S3-ORD-FEB30',  'S3-CUST-BADSTATE', 'created', try_cast('2026-02-30 00:00:00' AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_NTZ), TIMESTAMP_NTZ '2026-03-30 00:00:00';
