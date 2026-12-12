#!/usr/bin/env bash
# Kich ban 3: kiem chung quy tac DQ moi bang du lieu sai (schema rieng dq_scenario3, khong dung bronze/silver/gold that).
#   bash tests/scenario/bad_data/run.sh setup     dung bang sach + dong sai
#   bash tests/scenario/bad_data/run.sh run       chay quy tac, so voi ky vong -> out/ket_qua.txt
#   bash tests/scenario/bad_data/run.sh cleanup   xoa dq_scenario3 (chi khi duoc dong y)
#   bash tests/scenario/bad_data/run.sh insert-oracle   (phan B) CHEN DONG SAI VAO OLIST de di qua pipeline that
#   bash tests/scenario/bad_data/run.sh delete-oracle   (phan B) xoa cac dong S3- khoi OLIST
set -euo pipefail
export MSYS_NO_PATHCONV=1
HERE="tests/scenario/bad_data"; OUT="$HERE/out"; mkdir -p "$OUT"
bl() { docker compose exec -T spark-master-1 sh -c "cat > /tmp/$1" < "$HERE/sql/$1"
       docker compose exec -T spark-master-1 /opt/spark/bin/beeline -u jdbc:hive2://spark-thrift-1:10000 -n dbt --silent=true --outputformat="${2:-table}" -f "/tmp/$1" 2>&1 | tr -d '\r' | grep -v '^$'; }
case "${1:-}" in
  setup) bl 10_setup.sql | tail -5; echo "setup xong $(date '+%H:%M:%S')" ;;
  run) { echo "# $(date '+%Y-%m-%d %H:%M:%S %Z') - sql/20_run_rules.sql"; bl 20_run_rules.sql; } | tee "$OUT/ket_qua.txt" ;;
  cleanup) bl 99_cleanup.sql ;;
  insert-oracle|delete-oracle|orders-only-oracle)
    case "$1" in insert-oracle) f=30_oracle_insert_bad.sql;; orders-only-oracle) f=31_oracle_orders_only.sql;; *) f=90_oracle_delete_bad.sql;; esac
    docker compose exec -T oracle bash -c "cat > /tmp/$f" < "$HERE/sql/$f"
    { echo "# $(date '+%Y-%m-%d %H:%M:%S %Z') - $1"; docker compose exec -T oracle sqlplus -S "/ as sysdba" @"/tmp/$f" | tr -d '
' | grep -v '^$'; } | tee "$OUT/$1.txt" ;;
  *) sed -n 2,7p "$0"; exit 2 ;;
esac
