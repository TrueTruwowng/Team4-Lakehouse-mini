#!/usr/bin/env bash
# Chạy file SQL của kịch bản và lưu output kèm mốc thời gian (giờ VN). Chạy tại gốc repo (Git Bash / Linux).
#   bash tests/scenario/sql.sh ora   <file.sql> <log_out>   # Oracle (sysdba, file tự ALTER SESSION sang FREEPDB1)
#   bash tests/scenario/sql.sh trino <file.sql> <log_out>   # Trino (user trino_analyst, chỉ đọc)
set -euo pipefail
export MSYS_NO_PATHCONV=1
kind="${1:?ora|trino}"; file="${2:?file.sql}"; out="${3:?log_out}"
mkdir -p "$(dirname "$out")"
name="$(basename "$file")"
{
  echo "# $kind $file — bắt đầu $(PYTHONUTF8=1 python tests/scenario/af.py now)"
  case "$kind" in
    ora)
      docker compose exec -T oracle bash -c "cat > /tmp/$name" < "$file"
      docker compose exec -T -e NLS_LANG=AMERICAN_AMERICA.AL32UTF8 oracle sqlplus -S "/ as sysdba" @"/tmp/$name" ;;
    trino)
      pw=$(grep -m1 '^TRINO_ANALYST_PASSWORD=' .env | cut -d= -f2-)
      docker compose exec -T trino sh -c "cat > /tmp/$name" < "$file"
      docker compose exec -T -e TRINO_PASSWORD="$pw" trino trino --server https://localhost:8443 --user trino_analyst \
        --password --insecure --file "/tmp/$name" --output-format ALIGNED 2>/dev/null ;;
    *) echo "kind phải là ora|trino" >&2; exit 2 ;;
  esac
  echo "# kết thúc $(PYTHONUTF8=1 python tests/scenario/af.py now)"
} 2>&1 | tr -d '\r' | tee "$out"
