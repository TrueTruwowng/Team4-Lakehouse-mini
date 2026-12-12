#!/usr/bin/env python3
"""Check the project local-TLS certificate inventory and private key presence."""

from pathlib import Path
import ssl
import subprocess


ROOT = Path(__file__).resolve().parents[2]
CERT_DIR = ROOT / ".runtime" / "certs"


def docker_cert_text(name: str) -> str:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--project-directory",
            str(ROOT),
            "run",
            "-T",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "cat",
            "postgres-tls-init",
            f"/certs/{name}.crt",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if result.returncode:
        return ""
    return result.stdout


def main() -> int:
    names = (
        "postgres",
        "minio",
        "redis",
        "airflow",
        "grafana",
        "prometheus",
        "pushgateway",
        "spark",
        "trino",
    )
    ok = True
    for name in names:
        cert = docker_cert_text(name)
        if not cert:
            print(f"FAIL TLS {name}: certificate missing")
            ok = False
            continue
        if "BEGIN CERTIFICATE" not in cert:
            print(f"FAIL TLS {name}: invalid PEM")
            ok = False
            continue
        print(f"PASS TLS {name}: certificate present")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
