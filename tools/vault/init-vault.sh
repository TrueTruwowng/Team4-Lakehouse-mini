#!/bin/sh
set -eu

test -d /runtime-secrets
mkdir -p /runtime-vault
chmod 0700 /runtime-vault

for attempt in $(seq 1 60); do
  if vault status >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

vault secrets enable -path=lakehouse -version=2 kv >/dev/null 2>&1 || true
vault auth enable approle >/dev/null 2>&1 || true
vault audit enable file file_path=/vault/audit/vault-audit.log >/dev/null 2>&1 || true

vault kv put lakehouse/postgres \
  POSTGRES_ADMIN_PASSWORD="$(cat /runtime-secrets/POSTGRES_ADMIN_PASSWORD)" \
  POSTGRES_ADMIN_USER="$(cat /runtime-secrets/POSTGRES_ADMIN_USER)" \
  ICEBERG_CATALOG_PASSWORD="$(cat /runtime-secrets/ICEBERG_CATALOG_PASSWORD)" \
  ICEBERG_CATALOG_USER="$(cat /runtime-secrets/ICEBERG_CATALOG_USER)" >/dev/null

vault kv put lakehouse/minio \
  MINIO_ROOT_PASSWORD="$(cat /runtime-secrets/MINIO_ROOT_PASSWORD)" \
  MINIO_ROOT_USER="$(cat /runtime-secrets/MINIO_ROOT_USER)" \
  MINIO_READONLY_ACCESS_KEY="$(cat /runtime-secrets/MINIO_READONLY_ACCESS_KEY)" \
  MINIO_READONLY_SECRET_KEY="$(cat /runtime-secrets/MINIO_READONLY_SECRET_KEY)" \
  MINIO_READWRITE_ACCESS_KEY="$(cat /runtime-secrets/MINIO_READWRITE_ACCESS_KEY)" \
  MINIO_READWRITE_SECRET_KEY="$(cat /runtime-secrets/MINIO_READWRITE_SECRET_KEY)" >/dev/null

vault kv put lakehouse/trino \
  TRINO_ADMIN_PASSWORD="$(cat /runtime-secrets/TRINO_ADMIN_PASSWORD)" \
  TRINO_ANALYST_PASSWORD="$(cat /runtime-secrets/TRINO_ANALYST_PASSWORD)" \
  TRINO_PIPELINE_PASSWORD="$(cat /runtime-secrets/TRINO_PIPELINE_PASSWORD)" \
  TRINO_PROMETHEUS_PASSWORD="$(cat /runtime-secrets/TRINO_PROMETHEUS_PASSWORD)" >/dev/null

vault kv put lakehouse/airflow \
  AIRFLOW_ADMIN_PASSWORD="$(cat /runtime-secrets/AIRFLOW_ADMIN_PASSWORD)" \
  AIRFLOW_DB_PASSWORD="$(cat /runtime-secrets/AIRFLOW_DB_PASSWORD)" \
  AIRFLOW_REDIS_PASSWORD="$(cat /runtime-secrets/AIRFLOW_REDIS_PASSWORD)" \
  AIRFLOW_FERNET_KEY="$(cat /runtime-secrets/AIRFLOW_FERNET_KEY)" \
  AIRFLOW_API_JWT_SECRET="$(cat /runtime-secrets/AIRFLOW_API_JWT_SECRET)" >/dev/null

vault kv put lakehouse/grafana \
  GRAFANA_ADMIN_USER="$(cat /runtime-secrets/GRAFANA_ADMIN_USER)" \
  GRAFANA_ADMIN_PASSWORD="$(cat /runtime-secrets/GRAFANA_ADMIN_PASSWORD)" >/dev/null

printf '%s\n' 'path "lakehouse/data/postgres" { capabilities = ["read"] }' \
  'path "database/creds/iceberg_app_dynamic" { capabilities = ["read"] }' \
  'path "sys/leases/revoke/database/creds/iceberg_app_dynamic/*" { capabilities = ["update"] }' >/tmp/postgres.hcl
printf '%s\n' 'path "lakehouse/data/minio" { capabilities = ["read"] }' >/tmp/minio.hcl
printf '%s\n' 'path "lakehouse/data/trino" { capabilities = ["read"] }' >/tmp/trino.hcl
printf '%s\n' 'path "lakehouse/data/airflow" { capabilities = ["read"] }' >/tmp/airflow.hcl
printf '%s\n' 'path "lakehouse/data/grafana" { capabilities = ["read"] }' >/tmp/grafana.hcl
cat >/tmp/lakehouse-app.hcl <<'EOF'
path "lakehouse/data/postgres" { capabilities = ["read"] }
path "lakehouse/data/minio" { capabilities = ["read"] }
path "lakehouse/data/trino" { capabilities = ["read"] }
path "lakehouse/data/airflow" { capabilities = ["read"] }
path "lakehouse/data/grafana" { capabilities = ["read"] }
path "database/creds/iceberg_app_dynamic" { capabilities = ["read"] }
path "sys/leases/revoke/database/creds/iceberg_app_dynamic/*" { capabilities = ["update"] }
EOF
vault policy write postgres /tmp/postgres.hcl >/dev/null
vault policy write minio /tmp/minio.hcl >/dev/null
vault policy write trino /tmp/trino.hcl >/dev/null
vault policy write airflow /tmp/airflow.hcl >/dev/null
vault policy write grafana /tmp/grafana.hcl >/dev/null
vault policy write lakehouse-app /tmp/lakehouse-app.hcl >/dev/null

vault secrets enable database >/dev/null 2>&1 || true
vault write database/config/postgresql \
  plugin_name=postgresql-database-plugin \
  allowed_roles="iceberg_app_dynamic" \
  connection_url="postgresql://{{username}}:{{password}}@postgres:5432/iceberg?sslmode=verify-full&sslrootcert=/vault/tls/ca.crt" \
  username="$(cat /runtime-secrets/POSTGRES_ADMIN_USER)" \
  password="$(cat /runtime-secrets/POSTGRES_ADMIN_PASSWORD)" >/dev/null

vault write database/roles/iceberg_app_dynamic \
  db_name=postgresql \
  creation_statements="CREATE ROLE \"{{name}}\" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT; GRANT iceberg_app TO \"{{name}}\";" \
  revocation_statements="REVOKE iceberg_app FROM \"{{name}}\"; DROP ROLE IF EXISTS \"{{name}}\";" \
  default_ttl=1h max_ttl=24h >/dev/null

for service in postgres minio trino airflow grafana lakehouse-app; do
  vault write "auth/approle/role/$service" \
    token_policies="$service" \
    token_ttl=1h token_max_ttl=24h \
    secret_id_ttl=24h secret_id_num_uses=0 >/dev/null
  vault read -field=role_id "auth/approle/role/$service/role-id" >"/runtime-vault/$service.role-id"
  vault write -f -field=secret_id "auth/approle/role/$service/secret-id" >"/runtime-vault/$service.secret-id"
  chmod 0600 "/runtime-vault/$service.role-id" "/runtime-vault/$service.secret-id"
done

role_id="$(cat /runtime-vault/lakehouse-app.role-id)"
secret_id="$(cat /runtime-vault/lakehouse-app.secret-id)"
VAULT_TOKEN="$(vault write -field=token auth/approle/login role_id="$role_id" secret_id="$secret_id")"
export VAULT_TOKEN

sync_secret() {
  path="$1"
  key="$2"
  file="$3"
  vault kv get -field="$key" "lakehouse/$path" >"/runtime-secrets/$file"
  chmod 0600 "/runtime-secrets/$file"
}

sync_secret postgres POSTGRES_ADMIN_PASSWORD POSTGRES_ADMIN_PASSWORD
sync_secret postgres POSTGRES_ADMIN_USER POSTGRES_ADMIN_USER
sync_secret postgres ICEBERG_CATALOG_PASSWORD ICEBERG_CATALOG_PASSWORD
sync_secret postgres ICEBERG_CATALOG_USER ICEBERG_CATALOG_USER
sync_secret minio MINIO_ROOT_PASSWORD MINIO_ROOT_PASSWORD
sync_secret minio MINIO_ROOT_USER MINIO_ROOT_USER
sync_secret minio MINIO_READONLY_ACCESS_KEY MINIO_READONLY_ACCESS_KEY
sync_secret minio MINIO_READONLY_SECRET_KEY MINIO_READONLY_SECRET_KEY
sync_secret minio MINIO_READWRITE_ACCESS_KEY MINIO_READWRITE_ACCESS_KEY
sync_secret minio MINIO_READWRITE_SECRET_KEY MINIO_READWRITE_SECRET_KEY
sync_secret trino TRINO_ADMIN_PASSWORD TRINO_ADMIN_PASSWORD
sync_secret trino TRINO_ANALYST_PASSWORD TRINO_ANALYST_PASSWORD
sync_secret trino TRINO_PIPELINE_PASSWORD TRINO_PIPELINE_PASSWORD
sync_secret trino TRINO_PROMETHEUS_PASSWORD TRINO_PROMETHEUS_PASSWORD
sync_secret airflow AIRFLOW_ADMIN_PASSWORD AIRFLOW_ADMIN_PASSWORD
sync_secret airflow AIRFLOW_DB_PASSWORD AIRFLOW_DB_PASSWORD
sync_secret airflow AIRFLOW_REDIS_PASSWORD AIRFLOW_REDIS_PASSWORD
sync_secret airflow AIRFLOW_FERNET_KEY AIRFLOW_FERNET_KEY
sync_secret airflow AIRFLOW_API_JWT_SECRET AIRFLOW_API_JWT_SECRET
sync_secret grafana GRAFANA_ADMIN_USER GRAFANA_ADMIN_USER
sync_secret grafana GRAFANA_ADMIN_PASSWORD GRAFANA_ADMIN_PASSWORD

if ! vault read database/creds/iceberg_app_dynamic >/tmp/vault-dynamic.txt 2>/dev/null; then
  echo "Vault dynamic PostgreSQL credential check failed" >&2
  exit 1
fi
lease_id="$(awk '/lease_id/ {print $2}' /tmp/vault-dynamic.txt)"
rm -f /tmp/vault-dynamic.txt
[ -z "$lease_id" ] || vault lease revoke "$lease_id" >/dev/null 2>&1 || true

echo "Vault local AppRoles and PostgreSQL dynamic credentials are ready"
