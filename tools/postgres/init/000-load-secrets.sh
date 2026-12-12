#!/bin/sh
set -eu

if [ -s /run/secrets/postgres_admin_password ]; then
  PGPASSWORD="$(cat /run/secrets/postgres_admin_password)"
  export PGPASSWORD
fi

if [ -s /run/secrets/iceberg_catalog_password ]; then
  export ICEBERG_CATALOG_PASSWORD
  ICEBERG_CATALOG_PASSWORD="$(cat /run/secrets/iceberg_catalog_password)"
fi
