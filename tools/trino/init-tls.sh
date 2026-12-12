#!/bin/bash
set -eu

test -n "$TRINO_TLS_KEYSTORE_PASSWORD"

if [ -s /tls/trino.p12 ] &&
   keytool -list -keystore /tls/trino.p12 -storepass "$TRINO_TLS_KEYSTORE_PASSWORD" >/dev/null 2>&1; then
  echo "Trino TLS keystore is already valid"
else
  echo "Regenerating Trino TLS keystore"
  rm -f /tls/trino.p12
  keytool -genkeypair -noprompt \
    -alias trino \
    -keyalg RSA \
    -keysize 2048 \
    -validity 365 \
    -storetype PKCS12 \
    -keystore /tls/trino.p12 \
    -storepass "$TRINO_TLS_KEYSTORE_PASSWORD" \
    -keypass "$TRINO_TLS_KEYSTORE_PASSWORD" \
    -dname "CN=localhost" \
    -ext "SAN=dns:localhost,ip:127.0.0.1"
fi
chmod 644 /tls/trino.p12
