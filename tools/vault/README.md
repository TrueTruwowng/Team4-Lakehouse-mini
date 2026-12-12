# Local Vault lab

Vault runs only in the optional `vault` profile.

```powershell
python tools/platform/generate-secrets.py
docker compose --profile vault up -d vault vault-init
```

Open:

- API/UI: `https://127.0.0.1:8200`
- Bootstrap: `vault-init` creates AppRoles and a PostgreSQL dynamic role

This is a local dev/bootstrap mode with a TLS-terminating proxy for host access:

- Vault storage is in memory;
- the fixed bootstrap root token is used only by `vault-init`;
- AppRole role/secret IDs are stored under `.runtime/vault/`;
- restart can lose Vault state and require `vault-init` to bootstrap again;
- audit entries are written to the `vault_audit` volume.

## Relationship to Docker Secrets

- Docker Secrets deliver credentials to containers.
- Vault stores and audits credentials before containers receive them.
- `init-vault.sh` imports local secret files into Vault KV.
- It then reads them back into `.runtime/secrets/` for Docker Secret mounts.

In production:

1. Use persisted Vault storage.
2. Unseal with cloud KMS or HSM.
3. Authenticate workloads with AppRole or service identity.
4. Replace static KV secrets with database/PKI/dynamic engines.
5. Use short-lived leases and revoke old credentials.

This lab implementation adds audit logging, AppRole identities, and a PostgreSQL
dynamic-credential role. It is still local and not production-persistent.

Known local limits:

- native persisted server mode and native Vault listener TLS are not implemented here;
- restart may reset dev-mode Vault state;
- there is no KMS/HSM unseal;
- Spark/Trino/Airflow do not automatically renew dynamic leases;
- legacy PostgreSQL role removal is excluded.
