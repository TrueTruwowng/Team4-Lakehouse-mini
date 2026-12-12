#!/bin/sh
set -eu

: "${POSTGRES_ADMIN_USER:?Set POSTGRES_ADMIN_USER}"
: "${POSTGRES_ADMIN_PASSWORD:?Set POSTGRES_ADMIN_PASSWORD}"
: "${ICEBERG_CATALOG_USER:?Set ICEBERG_CATALOG_USER}"
: "${ICEBERG_CATALOG_PASSWORD:?Set ICEBERG_CATALOG_PASSWORD}"

docker compose exec -T \
  -e PGPASSWORD="$POSTGRES_ADMIN_PASSWORD" \
  postgres psql -X -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_ADMIN_USER" -d postgres <<SQL
\set app_user '$ICEBERG_CATALOG_USER'
\set app_password '$ICEBERG_CATALOG_PASSWORD'

SELECT (EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app_user')) AS app_role_exists \gset
\if :app_role_exists
  ALTER ROLE :"app_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
\else
  CREATE ROLE :"app_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
\endif
GRANT CONNECT ON DATABASE iceberg TO :"app_user";
SQL

docker compose exec -T \
  -e PGPASSWORD="$POSTGRES_ADMIN_PASSWORD" \
  postgres psql -X -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_ADMIN_USER" -d iceberg <<SQL
\set app_user '$ICEBERG_CATALOG_USER'
\set app_password '$ICEBERG_CATALOG_PASSWORD'

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO :"app_user";
GRANT CREATE ON SCHEMA public TO :"app_user";

SELECT (to_regclass('public.iceberg_tables') IS NOT NULL) AS iceberg_tables_exists \gset
\if :iceberg_tables_exists
  ALTER TABLE public.iceberg_tables OWNER TO :"app_user";
  GRANT SELECT, INSERT, UPDATE, DELETE ON public.iceberg_tables TO :"app_user";
\endif

SELECT (to_regclass('public.iceberg_namespace_properties') IS NOT NULL) AS namespace_properties_exists \gset
\if :namespace_properties_exists
  ALTER TABLE public.iceberg_namespace_properties OWNER TO :"app_user";
  GRANT SELECT, INSERT, UPDATE, DELETE ON public.iceberg_namespace_properties TO :"app_user";
\endif

ALTER ROLE :"app_user" SET timezone TO 'UTC';
SQL

echo "PostgreSQL RBAC reconciliation complete."
