#!/usr/bin/env python3
"""Issue, verify, renew, and revoke a Vault PostgreSQL dynamic credential."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
APPROLE_DIR = ROOT / ".runtime" / "vault"


def compose(*args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "--project-directory",
        str(ROOT),
        "--profile",
        "vault",
        "-f",
        str(ROOT / "docker-compose.yml"),
        *args,
    ]


def vault(args: list[str], token: str | None = None) -> str:
    command = compose(
        "exec",
        "-T",
        "-e",
        "VAULT_ADDR=https://vault-tls-proxy:8443",
        "VAULT_CACERT=/vault/tls/ca.crt",
        *([ "-e", f"VAULT_TOKEN={token}" ] if token else []),
        "vault",
        "vault",
        *args,
    )
    result = subprocess.run(
        command,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "Vault command failed")
    return result.stdout


def approle_login() -> str:
    role_id = (APPROLE_DIR / "lakehouse-app.role-id").read_text(
        encoding="utf-8"
    ).strip()
    secret_id = (APPROLE_DIR / "lakehouse-app.secret-id").read_text(
        encoding="utf-8"
    ).strip()
    return vault(
        [
            "write",
            "-field=token",
            "auth/approle/login",
            f"role_id={role_id}",
            f"secret_id={secret_id}",
        ]
    ).strip()


def issue(token: str) -> dict:
    raw = vault(
        ["read", "-format=json", "database/creds/iceberg_app_dynamic"],
        token,
    )
    credential = json.loads(raw)
    return {
        "lease_id": credential["lease_id"],
        "lease_duration": credential["lease_duration"],
        "username": credential["data"]["username"],
        "password": credential["data"]["password"],
    }


def postgres_verify(username: str, password: str) -> None:
    command = compose(
        "exec",
        "-T",
        "-e",
        f"PGPASSWORD={password}",
        "postgres",
        "psql",
        "-X",
        "-U",
        username,
        "-d",
        "iceberg",
        "-tAc",
        "SELECT current_user,current_database();",
    )
    result = subprocess.run(
        command,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "Dynamic login failed")
    print(result.stdout.strip())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--renew",
        action="store_true",
        help="Renew an existing lease supplied with --lease-id",
    )
    parser.add_argument("--lease-id", default="")
    args = parser.parse_args()

    token = approle_login()
    if args.renew:
        if not args.lease_id:
            raise SystemExit("--lease-id is required with --renew")
        renewed = vault(
            ["lease", "renew", "-format=json", args.lease_id],
            token,
        )
        print(renewed)
        return 0

    credential = issue(token)
    postgres_verify(credential["username"], credential["password"])
    vault(["lease", "revoke", credential["lease_id"]], token)
    print("Dynamic credential verified and revoked.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
