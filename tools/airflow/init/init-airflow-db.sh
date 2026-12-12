#!/bin/sh
set -eu
test -n "$AIRFLOW_DB_PASSWORD"
exec psql --no-psqlrc --set=ON_ERROR_STOP=1 --file=/scripts/airflow-db.sql
