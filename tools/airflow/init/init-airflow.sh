#!/bin/bash
set -e
: "${_AIRFLOW_WWW_USER_USERNAME:?}"
if [ -s /run/secrets/airflow_admin_password ]; then
  _AIRFLOW_WWW_USER_PASSWORD="$(cat /run/secrets/airflow_admin_password)"
fi
if [ -s /run/secrets/airflow_fernet_key ]; then
  AIRFLOW__CORE__FERNET_KEY="$(cat /run/secrets/airflow_fernet_key)"
fi
if [ -s /run/secrets/airflow_api_jwt_secret ]; then
  AIRFLOW__API_AUTH__JWT_SECRET="$(cat /run/secrets/airflow_api_jwt_secret)"
fi
: "$AIRFLOW__CORE__FERNET_KEY"
: "$AIRFLOW__API_AUTH__JWT_SECRET"
: "$_AIRFLOW_WWW_USER_USERNAME"
 : "$_AIRFLOW_WWW_USER_PASSWORD"
mkdir -p /opt/airflow/logs
chown -R "${AIRFLOW_UID:-50000}:0" /opt/airflow/logs

# Reconcile the existing FAB admin password with the local .env value.
# The bootstrap variables only create the account once; this keeps runtime
# initialization and a recreated account in sync.
airflow users reset-password \
  --username "$_AIRFLOW_WWW_USER_USERNAME" \
  --password "$_AIRFLOW_WWW_USER_PASSWORD"

airflow pools set spark_slot 1 "Single slot for Spark/dbt tasks"

exec airflow version
