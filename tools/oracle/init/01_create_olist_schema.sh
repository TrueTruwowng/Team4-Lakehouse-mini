#!/bin/bash
# APP_USER đã được image tạo trong FREEPDB1 trước bước này.
# Chỉ tạo 8 bảng Olist; CSV được kiểm tra/nạp riêng bằng load_olist.py.
set -euo pipefail

if [[ "${APP_USER^^}" != "OLIST" ]]; then
  echo "ORACLE_APP_USER phải là olist để khớp với olist_source.sql" >&2
  exit 1
fi

sqlplus -s -L /nolog <<SQL
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET ECHO OFF
SET VERIFY OFF
SET DEFINE OFF
CONNECT "${APP_USER^^}"/"${APP_USER_PASSWORD}"@//localhost:1521/FREEPDB1
@/opt/lakehouse/olist_source.sql
EXIT
SQL

echo "Đã tạo 8 bảng Oracle trong schema OLIST; chưa nạp CSV."
