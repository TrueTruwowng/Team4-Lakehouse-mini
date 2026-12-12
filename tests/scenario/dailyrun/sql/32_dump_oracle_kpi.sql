-- Xuat KPI da tinh cua mot nhan ra CSV (kpi,dim,val). Goi:  @41_dump_oracle_kpi.sql <label>
SET ECHO OFF FEEDBACK OFF VERIFY OFF HEADING OFF PAGESIZE 0 LINESIZE 400 TRIMSPOOL ON
ALTER SESSION SET CONTAINER = FREEPDB1;
SET MARKUP CSV ON QUOTE OFF
SELECT kpi || ',' || dim || ',' || TO_CHAR(val, 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''') FROM olist_test.kpi_oracle WHERE label = '&1' ORDER BY kpi, dim;
EXIT
