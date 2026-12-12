\getenv airflow_user AIRFLOW_DB_USER
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv iceberg_user ICEBERG_CATALOG_USER

SELECT (current_user <> :'airflow_user' AND :'iceberg_user' <> :'airflow_user') AS airflow_user_is_separate \gset
\if :airflow_user_is_separate
  SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow') AS airflow_database_exists \gset
  \if :airflow_database_exists
    SELECT (SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = 'airflow') = :'airflow_user' AS airflow_database_owner_matches \gset
    \if :airflow_database_owner_matches
      \echo 'Airflow database already exists with the expected owner.'
    \else
      \echo 'The existing airflow database has a different owner; refusing to change ownership.'
      \quit 1
    \endif
  \endif

  SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'airflow_user') AS airflow_role_exists \gset
  \if :airflow_role_exists
    ALTER ROLE :"airflow_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'airflow_password';
  \else
    CREATE ROLE :"airflow_user" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'airflow_password';
  \endif

  SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow') AS airflow_database_exists \gset
  \if :airflow_database_exists
    \echo 'Airflow database ownership preflight passed.'
  \else
    CREATE DATABASE airflow OWNER :"airflow_user";
  \endif

  REVOKE ALL ON DATABASE airflow FROM PUBLIC;
  GRANT CONNECT, TEMPORARY ON DATABASE airflow TO :"airflow_user";
  ALTER DATABASE airflow SET timezone TO 'UTC';
  ALTER ROLE :"airflow_user" SET timezone TO 'UTC';

  \connect airflow
  GRANT USAGE, CREATE ON SCHEMA public TO :"airflow_user";
\else
  \echo 'AIRFLOW_DB_USER must be different from the PostgreSQL admin and Iceberg catalog users.'
  \quit 1
\endif
