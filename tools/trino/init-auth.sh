#!/bin/sh
set -eu

TRINO_ADMIN_PASSWORD="$(cat /run/secrets/trino_admin_password)"
TRINO_ANALYST_PASSWORD="$(cat /run/secrets/trino_analyst_password)"
TRINO_PIPELINE_PASSWORD="$(cat /run/secrets/trino_pipeline_password)"
TRINO_PROMETHEUS_PASSWORD="$(cat /run/secrets/trino_prometheus_password)"

htpasswd -B -C 10 -b -n trino_admin "$TRINO_ADMIN_PASSWORD" > /auth/password.db
htpasswd -B -C 10 -b -n trino_analyst "$TRINO_ANALYST_PASSWORD" >> /auth/password.db
htpasswd -B -C 10 -b -n trino_pipeline "$TRINO_PIPELINE_PASSWORD" >> /auth/password.db
htpasswd -B -C 10 -b -n prometheus "$TRINO_PROMETHEUS_PASSWORD" >> /auth/password.db
printf '%s\n' "$TRINO_PROMETHEUS_PASSWORD" > /prometheus-auth/password
chmod 0444 /prometheus-auth/password
