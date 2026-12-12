#!/bin/sh
set -eu

case "${1:-}" in
  minio)
    mc ready local
    ;;
  nginx)
    wget --no-check-certificate -q -O /dev/null https://127.0.0.1:9000/minio/health/cluster
    ;;
  postgres)
    pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"
    ;;
  redis)
    REDISCLI_AUTH="$AIRFLOW_REDIS_PASSWORD" redis-cli --tls --insecure -h 127.0.0.1 -p 6379 ping | grep -q PONG
    ;;
  thrift)
    curl -fsS "http://127.0.0.1:${HEALTHCHECK_APP_PORT:-4040}/api/v1/version" >/dev/null
    bash -c 'exec 3<>/dev/tcp/127.0.0.1/10000'
    ;;
  history)
    curl -fsS http://127.0.0.1:18080/api/v1/version >/dev/null
    ;;
  spark-master)
    curl -fsS http://127.0.0.1:8080/json/ | grep -Eq '"status"[[:space:]]*:[[:space:]]*"?(ALIVE|STANDBY)'
    ;;
  spark-worker)
    curl -fsS http://127.0.0.1:8081/ >/dev/null
    ;;
  spark-proxy)
    wget -q -O /dev/null http://127.0.0.1:8404/stats
    ;;
  trino)
    /usr/lib/trino/bin/health-check
    ;;
  oracle)
    healthcheck.sh
    ;;
  prometheus)
    bash -c 'exec 3<>/dev/tcp/127.0.0.1/9090'
    ;;
  pushgateway)
    wget -q -O /dev/null http://localhost:9091/-/healthy
    ;;
  grafana)
    bash -c 'exec 3<>/dev/tcp/127.0.0.1/3000'
    ;;
  cadvisor)
    wget -q -O /dev/null http://localhost:8080/healthz
    ;;
  airflow-api)
    curl --fail http://localhost:8080/api/v2/monitor/health
    ;;
  airflow-scheduler)
    airflow jobs check --job-type SchedulerJob --hostname "$HOSTNAME"
    ;;
  airflow-dag-processor)
    airflow jobs check --job-type DagProcessorJob --hostname "$HOSTNAME"
    ;;
  airflow-triggerer)
    airflow jobs check --job-type TriggererJob --hostname "$HOSTNAME"
    ;;
  airflow-worker)
    celery --app airflow.providers.celery.executors.celery_executor.app inspect ping -d "celery@$HOSTNAME"
    ;;
  *)
    echo "Unknown healthcheck target: ${1:-}" >&2
    exit 2
    ;;
esac
