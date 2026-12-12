\getenv app_user ICEBERG_CATALOG_USER
\getenv app_password ICEBERG_CATALOG_PASSWORD

SELECT (EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app_user')) AS app_role_exists \gset
\if :app_role_exists
  ALTER ROLE :"app_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
\else
  CREATE ROLE :"app_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
\endif
GRANT CONNECT ON DATABASE iceberg TO :"app_user";
GRANT USAGE, CREATE ON SCHEMA public TO :"app_user";
ALTER TABLE iceberg_tables OWNER TO :"app_user";
ALTER TABLE iceberg_namespace_properties OWNER TO :"app_user";
ALTER ROLE :"app_user" SET timezone TO 'UTC';
