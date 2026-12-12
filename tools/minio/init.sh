#!/bin/sh
set -eu

export MINIO_ROOT_PASSWORD="$(cat /run/secrets/minio_root_password)"
export MINIO_READONLY_SECRET_KEY="$(cat /run/secrets/minio_readonly_secret_key)"
export MINIO_READWRITE_SECRET_KEY="$(cat /run/secrets/minio_readwrite_secret_key)"

test -n "$MINIO_ROOT_PASSWORD"
test -n "$MINIO_READONLY_ACCESS_KEY"
test -n "$MINIO_READONLY_SECRET_KEY"
test -n "$MINIO_READWRITE_ACCESS_KEY"
test -n "$MINIO_READWRITE_SECRET_KEY"

export MC_INSECURE=1
mc alias set local https://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
mc mb --ignore-existing local/lakehouse
mc admin policy create local lakehouse-readonly /policies/lakehouse-readonly.json
mc admin policy create local lakehouse-readwrite /policies/lakehouse-readwrite.json

# Reconcile existing users as well as first-time users. This keeps MinIO credentials
# aligned with the local .env values after container recreation or secret changes.
for account in "$MINIO_READONLY_ACCESS_KEY" "$MINIO_READWRITE_ACCESS_KEY"; do
  mc admin user remove local "$account" >/dev/null 2>&1 || true
done

mc admin user add local "$MINIO_READONLY_ACCESS_KEY" "$MINIO_READONLY_SECRET_KEY"
mc admin user add local "$MINIO_READWRITE_ACCESS_KEY" "$MINIO_READWRITE_SECRET_KEY"

mc admin policy attach local lakehouse-readonly --user "$MINIO_READONLY_ACCESS_KEY"
mc admin policy attach local lakehouse-readwrite --user "$MINIO_READWRITE_ACCESS_KEY"
echo "Bucket and MinIO access policies are ready"
