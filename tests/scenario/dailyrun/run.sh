#!/usr/bin/env bash
# Tien ich chay tay (Git Bash / Linux) tai goc repo. Dung container oracle va spark-master-1.
#   bash tests/scenario/dailyrun/run.sh stage            dung du lieu thu trong OLIST_TEST (KHONG dong OLIST)
#   bash tests/scenario/dailyrun/run.sh validate         kiem tra khong co dong loi
#   bash tests/scenario/dailyrun/run.sh expected         tinh KPI hien tai + du kien P0 + du kien P1 (tu Oracle)
#   bash tests/scenario/dailyrun/run.sh gold <nhan>      tinh KPI tu Gold (nhan: before | after0 | after1)
#   bash tests/scenario/dailyrun/run.sh report           ghi out/STATS.md
#   bash tests/scenario/dailyrun/run.sh counts <nhan>    dem dong Oracle + Trino (Bronze/Silver/Gold), so sanh, ghi out/counts_<nhan>.md
#   bash tests/scenario/dailyrun/run.sh load-seed|load-main   NAP VAO OLIST (chi khi duoc dong y)
set -euo pipefail
export MSYS_NO_PATHCONV=1
HERE="tests/scenario/dailyrun"
SQL="$HERE/sql"
OUT="$HERE/out"
mkdir -p "$OUT"

ora() {  # ora <file> [args...]
  local f="$1"; shift
  docker compose exec -T oracle bash -c "cat > /tmp/$f" < "$SQL/$f"
  docker compose exec -T oracle sqlplus -S "/ as sysdba" @"/tmp/$f" "$@"
}
kpi() {  # kpi <label> <orders> <customers> <items> <payments> <reviews> <products> <sellers>
  ora 30_kpi_oracle.sql "$@" | grep -v '^$'
  docker compose exec -T oracle bash -c "cat > /tmp/32_dump_oracle_kpi.sql" < "$SQL/32_dump_oracle_kpi.sql"
  docker compose exec -T oracle sqlplus -S "/ as sysdba" @/tmp/32_dump_oracle_kpi.sql "$1" | tr -d '\r' | grep -v '^$' > "$OUT/oracle_$1.csv"
  echo "-> $OUT/oracle_$1.csv ($(wc -l < "$OUT/oracle_$1.csv") dong)"
}

case "${1:-}" in
  stage)
    ora 10_stage_base.sql
    ora 11_gen_batch.sql seed S0 INFLIGHT 10000 2026-12-01 14400
    ora 11_gen_batch.sql new N1 MIXED 190000 2026-11-01 43200
    ora 12_updates.sql
    ora 13_views.sql ;;
  validate) ora 20_validate.sql ;;
  expected)
    kpi before olist.orders olist.customers olist.order_items olist.order_payments olist.order_reviews olist.products olist.sellers
    kpi exp0 olist_test.a0_orders olist_test.a0_customers olist_test.a0_items olist_test.a0_payments olist_test.a0_reviews olist_test.a0_products olist_test.a0_sellers
    kpi exp1 olist_test.a1_orders olist_test.a1_customers olist_test.a1_items olist_test.a1_payments olist_test.a1_reviews olist_test.a1_products olist_test.a1_sellers ;;
  gold)
    label="${2:?nhan: before|after0|after1}"
    docker compose exec -T spark-master-1 bash -c "cat > /tmp/31_kpi_gold.sql" < "$SQL/31_kpi_gold.sql"
    docker compose exec -T spark-master-1 /opt/spark/bin/beeline -u jdbc:hive2://spark-thrift-1:10000 -n dbt \
      --silent=true --outputformat=csv2 --showHeader=false -f /tmp/31_kpi_gold.sql | tr -d '\r' | grep -v '^$' > "$OUT/gold_$label.csv"
    echo "-> $OUT/gold_$label.csv ($(wc -l < "$OUT/gold_$label.csv") dong)" ;;
  report) python "$HERE/report.py" ;;
  counts)
    label="${2:?nhan: truoc | sau-nap0 | sau-pipeline0 | sau-nap-chinh | sau-pipeline1 ...}"
    pw=$(grep -m1 '^TRINO_ANALYST_PASSWORD=' .env | cut -d= -f2-)
    when="$(date '+%Y-%m-%d %H:%M:%S %Z')"
    # sysdba vao container goc nen phai chuyen sang PDB; file SQL giu nguyen de chay thang trong DBeaver (user OLIST)
    { echo "ALTER SESSION SET CONTAINER = FREEPDB1;"; cat "$SQL/00_row_counts_oracle.sql"; echo "EXIT"; } | docker compose exec -T oracle bash -c "cat > /tmp/cnt_oracle.sql"
    docker compose exec -T oracle sqlplus -S "/ as sysdba" @/tmp/cnt_oracle.sql | tr -d "" > "$OUT/counts_${label}_oracle.txt"
    docker compose exec -T trino sh -c 'cat > /tmp/00_row_counts_trino.sql' < "$SQL/00_row_counts_trino.sql"
    docker compose exec -T -e TRINO_PASSWORD="$pw" trino trino --server https://localhost:8443 --user trino_analyst --password --insecure       --file /tmp/00_row_counts_trino.sql --output-format ALIGNED 2>/dev/null | tr -d '' > "$OUT/counts_${label}_trino.txt"
    echo "$when" > "$OUT/counts_${label}_time.txt"
    echo "== $label | $when"
    python "$HERE/compare_counts.py" "$label" ;;
  load-seed) ora 40_load_seed.sql ;;
  load-main) ora 41_load_main.sql ;;
  *) sed -n 2,10p "$0"; exit 2 ;;
esac
