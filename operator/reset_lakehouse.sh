#!/usr/bin/env bash
# Reset output data for this local lab; Oracle/CSV/configuration are retained.
set +x
set -euo pipefail

reset_root="$(cd -- "$(dirname -- "$0")/.." && pwd -P)"
# Git Bash/MSYS trên Windows: /e/... -> E:/... để Python Windows mở được file trong checkout.
if command -v cygpath >/dev/null 2>&1; then
  reset_root="$(cygpath -m "$reset_root")"
fi
# Chọn Python 3 chạy được thật (python3 trên Windows có thể là stub Microsoft Store).
reset_python=""
for candidate in python3 python; do
  if command -v "$candidate" >/dev/null 2>&1 &&
     "$candidate" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' >/dev/null 2>&1; then
    reset_python="$candidate"
    break
  fi
done
[ -n "$reset_python" ] || { echo "Cần Python >= 3.8 (Ubuntu/WSL hoặc Windows)." >&2; exit 1; }
# Console Windows mặc định cp1252: in tiếng Việt cần UTF-8.
export PYTHONUTF8=1 PYTHONIOENCODING=utf-8
exec "$reset_python" -u -B - "$reset_root" "$@" <<'PY'
"""One-file operator utility. Secrets stay in memory/environment, not argv."""
import argparse
import base64
import importlib.util
import json
import os
from pathlib import Path
import shlex
import shutil
import ssl
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(sys.argv[1]).resolve()
CATALOG = "iceberg"
BUCKET = "lakehouse"
CONTROL = "lakehouse_control"
SOURCE = "lakehouse-reset"
LOCK_IDS = (74042809112026, 74042809112027)
WRITERS = {
    "spark", "spark-master", "spark-worker", "dbt",
    "spark-thrift-1", "spark-master-1",
    "spark-worker-1", "spark-worker-2",
}


class ResetError(Exception):
    pass


def say(message):
    print(message, flush=True)


def identifier(value):
    return '"' + value.replace('"', '""') + '"'


class Operator:
    def __init__(self):
        path = ROOT / "tools/spark/run_ingest.py"
        if not path.is_file() or not (ROOT / "docker-compose.yml").is_file():
            raise ResetError("Script phải nằm trong operator/ của checkout.")
        spec = importlib.util.spec_from_file_location("ingest_launcher", path)
        launcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launcher)
        self.compose = launcher.COMPOSE
        self.redact = launcher.secret_filter()
        config = json.loads(self.run(self.compose + ["config", "--format", "json"],
                                     "Đọc cấu hình Compose"))
        self.services = config["services"]
        self.project = config["name"]
        self.redact = launcher.secret_filter(self.services)
        context = self.run(["docker", "context", "show"], "Đọc Docker context").strip()
        endpoint = self.run(["docker", "context", "inspect", context, "--format",
                             '{{(index .Endpoints "docker").Host}}'], "Kiểm tra Docker endpoint").strip()
        if (not endpoint.startswith(("unix://", "npipe://")) or
                not os.environ.get("DOCKER_HOST", endpoint).startswith(("unix://", "npipe://"))):
            raise ResetError("Script chỉ dùng Docker local; từ chối context/DOCKER_HOST remote.")
        env = self.services["minio-init"]["environment"]
        self.mc_url = "https://{}:{}@minio:9000".format(
            urllib.parse.quote(str(env["MINIO_ROOT_USER"]), safe=""),
            urllib.parse.quote(str(env["MINIO_ROOT_PASSWORD"]), safe=""))
        self.child_env = os.environ.copy()
        self.child_env["MC_HOST_reset"] = self.mc_url
        self.child_env["MC_INSECURE"] = "1"
        self.origin = "https://127.0.0.1:" + str(next(
            p["published"] for p in self.services["trino"]["ports"]
            if int(p["target"]) == 8443))
        trino_password_file = ROOT / ".runtime/secrets/TRINO_ADMIN_PASSWORD"
        if not trino_password_file.is_file():
            raise ResetError("Thiếu Docker Secret runtime TRINO_ADMIN_PASSWORD.")
        password = trino_password_file.read_text(encoding="utf-8").strip()
        self.authorization = "Basic " + base64.b64encode(
            ("trino_admin:" + str(password)).encode()).decode()
        # Local Compose endpoint uses its generated self-signed certificate.
        self.tls = ssl._create_unverified_context()

    def run(self, command, label, text=None, env=None):
        result = subprocess.run(command, cwd=ROOT, input=text, env=env,
                                text=True, capture_output=True, timeout=300)
        if result.returncode:
            # Do not echo commands/config/SQL; these can contain runtime secrets.
            detail = self.redact(result.stderr.strip()) if hasattr(self, "services") else ""
            if hasattr(self, "mc_url"):
                detail = detail.replace(self.mc_url, "[REDACTED]")
            raise ResetError(label + " thất bại. " + detail[-600:])
        return result.stdout

    def psql(self, sql, database="postgres"):
        if database not in ("postgres", CATALOG, CONTROL):
            raise ResetError("Database ngoài phạm vi reset.")
        return self.run(self.compose + [
            "exec", "-T", "postgres", "sh", "-c",
            'exec psql -X -U "$POSTGRES_USER" -d "$1" -At -v ON_ERROR_STOP=1',
            "reset-operator", database], "PostgreSQL", text=sql)

    def mc(self, arguments):
        output = self.run(self.compose + [
            "run", "--rm", "--no-deps", "--pull", "never", "-T",
            # MC_INSECURE phải truyền vào container (chứng chỉ MinIO tự ký); chỉ đặt ở host thì mc vẫn kiểm chứng chỉ.
            "--entrypoint", "mc", "-e", "MC_HOST_reset", "-e", "MC_INSECURE", "minio-init",
            "--json", *arguments], "MinIO client", env=self.child_env)
        rows = []
        for line in output.splitlines():
            row = json.loads(line)
            if row.get("status") == "error":
                raise ResetError("MinIO từ chối thao tác; kiểm tra quyền/object lock.")
            rows.append(row)
        return rows

    def minio_inventory(self):
        target = "reset/" + BUCKET
        objects = self.mc(["ls", "--recursive", "--versions", target])
        uploads = self.mc(["ls", "--recursive", "--incomplete", target])
        # Includes retained versions/delete markers, excluding directory summaries.
        return (
            sum(r.get("type") != "folder" and bool(r.get("key")) for r in objects),
            sum(r.get("type") != "folder" and bool(r.get("key")) for r in uploads))

    def trino(self, sql):
        url, body, rows = self.origin + "/v1/statement", sql.encode(), []
        deadline = time.monotonic() + 300
        for _ in range(1200):
            if time.monotonic() >= deadline:
                break
            parsed = urllib.parse.urlparse(url)
            if parsed.scheme != "https" or parsed.netloc != urllib.parse.urlparse(self.origin).netloc:
                raise ResetError("Trino chuyển hướng ra ngoài endpoint local.")
            request = urllib.request.Request(url, data=body, headers={
                "Authorization": self.authorization, "X-Trino-User": "trino_admin",
                "X-Trino-Source": SOURCE, "Content-Type": "text/plain; charset=utf-8"})
            with urllib.request.urlopen(request, context=self.tls, timeout=30) as response:
                result = json.load(response)
            if result.get("error"):
                raise ResetError("Trino: " + result["error"].get("errorName", "QUERY_FAILED"))
            rows.extend(result.get("data", []))
            url, body = result.get("nextUri"), None
            if not url:
                return rows
        raise ResetError("Trino vượt giới hạn chờ; dừng và kiểm tra query trước khi tiếp tục.")

    def containers(self):
        ids = self.run(["docker", "ps", "--filter",
                        "label=com.docker.compose.project=" + self.project,
                        "--format", "{{.ID}}"], "Liệt kê container").split()
        if not ids:
            raise ResetError("Không có dịch vụ Compose đang chạy.")
        # Lấy cả .State dạng JSON: `{{if .State.Health}}` lỗi "map has no entry for key Health" trên Docker mới
        # khi container không có healthcheck (proxy TLS, dbt-source).
        template = ('{"id":{{json .Id}},"name":{{json .Name}},'
                    '"labels":{{json .Config.Labels}},'
                    '"st":{{json .State}}}')
        rows = [json.loads(line) for line in self.run(
            ["docker", "inspect", "--format", template, *ids], "Kiểm tra container").splitlines()]
        for row in rows:
            state = row.pop("st") or {}
            row["state"] = state.get("Status")
            row["health"] = (state.get("Health") or {}).get("Status")
        for row in rows:
            checkout = row["labels"].get("com.docker.compose.project.working_dir", "")
            if not checkout or Path(checkout).resolve() != ROOT:
                raise ResetError("Project Docker đang thuộc checkout khác; không reset nhầm dữ liệu.")
        return rows

    def catalog(self):
        raw = self.psql("""SELECT coalesce(json_agg(t ORDER BY table_namespace,table_name),
                     '[]'::json) FROM iceberg_tables t;""", CATALOG)
        rows = json.loads(raw)
        for row in rows:
            location = urllib.parse.urlparse(row.get("metadata_location") or "")
            if (row.get("catalog_name") != CATALOG or
                    location.scheme not in ("s3", "s3a") or location.netloc != BUCKET or
                    not location.path.startswith("/warehouse/") or
                    row.get("iceberg_type") not in (None, "TABLE", "VIEW")):
                raise ResetError("Catalog chứa bảng/view ngoài warehouse lakehouse; dừng trước khi xóa.")
        return rows

    def control_exists(self):
        return self.psql(
            "SELECT count(*) FROM pg_database WHERE datname='lakehouse_control';").strip() == "1"

    def quiet(self):
        locks = self.psql(f"""SELECT count(*) FROM pg_locks
            WHERE locktype='advisory' AND granted
              AND (classid::bigint,objid::bigint) IN (
                ({LOCK_IDS[0]}::bigint >> 32,{LOCK_IDS[0]}::bigint & 4294967295::bigint),
                ({LOCK_IDS[1]}::bigint >> 32,{LOCK_IDS[1]}::bigint & 4294967295::bigint))
              AND objsubid=1;""").strip()
        if locks != "0":
            raise ResetError("Còn writer giữ khóa Bronze hoặc Silver/Gold; xác minh writer đã dừng trước khi reset.")
        active = self.trino("""SELECT query_id FROM system.runtime.queries
            WHERE state NOT IN ('FINISHED','FAILED')
              AND coalesce(source,'') <> 'lakehouse-reset'""")
        if active:
            raise ResetError("Còn query Trino đang chạy; dừng truy vấn khác trước khi reset.")

    def plan(self):
        containers = self.containers()
        for service in ("postgres", "minio", "trino"):
            candidates = [r for r in containers
                          if r["labels"].get("com.docker.compose.service") == service]
            if len(candidates) != 1 or candidates[0]["health"] != "healthy":
                raise ResetError("Cần service " + service + " đang healthy; script không tự bật dịch vụ.")
        image = self.services["minio-init"]["image"]
        self.run(["docker", "image", "inspect", image, "--format", "{{.Id}}"],
                 "Kiểm tra image mc (chuẩn bị bằng docker compose pull minio-init nếu thiếu)")
        tables, exists = self.catalog(), self.control_exists()
        objects, uploads = self.minio_inventory()
        say("Checkout: " + str(ROOT))
        say("Compose project: " + self.project)
        say(f"XÓA: {len(tables)} bảng/view Iceberg trong catalog {CATALOG}:")
        for row in tables:
            say("  " + row["table_namespace"] + "." + row["table_name"])
        say(f"XÓA: mọi object/version trong bucket {BUCKET}; hiện có {objects} mục, {uploads} upload dở.")
        say(f"XÓA: database {CONTROL}, gồm batch/run/watermark Bronze; đang tồn tại: {exists}.")
        say("XÓA: tools/dbt/logs/runs/ (state, backup và history).")
        say("DỪNG: Spark, dbt và Airflow đang chạy trong cùng checkout; không tự khởi động lại.")
        say("GIỮ: Oracle nguồn, CSV, .env, cấu hình, bucket/policy, database iceberg và các volume.")
        return tables

    def execute(self, planned):
        say("[1/5] Dừng các container writer của checkout này...")
        for row in self.containers():
            service = row["labels"].get("com.docker.compose.service", "")
            if service in WRITERS or service.startswith("airflow-"):
                self.run(["docker", "stop", "--time", "30", row["id"]], "Dừng writer")
                say("  Đã dừng " + row["name"].lstrip("/"))
        self.quiet()
        if self.catalog() != planned:
            raise ResetError("Catalog đổi sau khi lập kế hoạch; chạy lại --dry-run và xác minh.")
        say("[2/5] Xóa bảng/view qua Trino/Iceberg...")
        for row in sorted(planned, key=lambda r: r.get("iceberg_type") != "VIEW"):
            kind = "VIEW" if row.get("iceberg_type") == "VIEW" else "TABLE"
            target = CATALOG + "." + identifier(row["table_namespace"]) + "." + identifier(row["table_name"])
            self.trino(f"DROP {kind} IF EXISTS {target}")
            say("  Đã xóa " + row["table_namespace"] + "." + row["table_name"])
        if self.catalog():
            raise ResetError("Catalog còn bảng/view; không xóa hàng loạt object MinIO.")
        self.quiet()
        say("[3/5] Dọn upload dở và mọi object/version còn sót trong lakehouse...")
        target = "reset/" + BUCKET
        self.mc(["rm", "--recursive", "--force", "--incomplete", target])
        self.mc(["rm", "--recursive", "--force", "--versions", target])
        if self.minio_inventory() != (0, 0):
            raise ResetError("MinIO chưa sạch; chưa xóa control.")
        say("[4/5] Xóa lakehouse_control và ngắt các connection còn mở tới database này...")
        self.quiet()
        self.psql("DROP DATABASE IF EXISTS lakehouse_control WITH (FORCE);")
        state_path = ROOT / 'tools/dbt/logs/runs'
        resolved_state = state_path.resolve()
        if state_path.is_symlink() or not resolved_state.is_relative_to(ROOT) or resolved_state == ROOT:
            raise ResetError('Đường dẫn JSON state ngoài checkout; không dọn.')
        if state_path.exists():
            shutil.rmtree(state_path)
        say("[5/5] Đối chiếu kết quả...")
        if self.catalog() or self.control_exists() or self.minio_inventory() != (0, 0) or state_path.exists():
            raise ResetError("Reset chưa hoàn tất; không chạy Full trước khi kiểm tra lại.")
        say("RESET HOÀN TẤT: catalog 0 bảng/view, lakehouse 0 object/upload, control đã xóa.")
        say("Chạy thủ công khi sẵn sàng:")
        say("  cd " + shlex.quote(str(ROOT)))
        say("  python3 tools/spark/run_ingest.py bootstrap")
        say("  # Bật lại riêng dịch vụ Spark cần thiết trước khi chạy job.")
        say("  python3 tools/spark/run_ingest.py new --one-off")
        say("  # Sau Full Bronze đạt đối soát, dùng batch_id vừa tạo để init-incremental.")
        say("  # Tiếp tục theo docs/de/runbooks/full-load.md (CLI v6/v3/v2).")


def main(arguments):
    parser = argparse.ArgumentParser(
        description="Reset dữ liệu đầu ra lab; giữ Oracle/CSV/config. Không tự chạy Full.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Chỉ xem phạm vi, không dừng writer/xóa dữ liệu.")
    mode.add_argument("--yes", action="store_true", help="Bỏ lời nhắc xác nhận; xóa theo phạm vi đã hiển thị.")
    args = parser.parse_args(arguments)
    operator = Operator()
    planned = operator.plan()
    if args.dry_run:
        say("DRY-RUN: chưa dừng dịch vụ hoặc xóa dữ liệu.")
        return 0
    if not args.yes:
        prompt = "Nhập RESET lakehouse để xác nhận xóa toàn bộ đầu ra trên: "
        try:
            if os.name == "nt":
                # Windows không có /dev/tty; stdin đang chứa mã script nên đọc thẳng console.
                with open("CONOUT$", "w", encoding="utf-8") as out, open("CONIN$", "r", encoding="utf-8") as inp:
                    out.write(prompt)
                    out.flush()
                    answer = inp.readline().strip()
            else:
                with open("/dev/tty", "r+") as terminal:
                    terminal.write(prompt)
                    terminal.flush()
                    answer = terminal.readline().strip()
        except OSError:
            raise ResetError("Không có terminal xác nhận. Dùng --dry-run hoặc --yes có chủ đích.")
        if answer != "RESET lakehouse":
            say("Đã hủy; không dừng dịch vụ hoặc xóa dữ liệu.")
            return 1
    operator.execute(planned)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[2:]))
    except KeyboardInterrupt:
        say("Đã ngắt. Reset có thể đang dở; kiểm tra writer và chạy lại --dry-run trước khi tiếp tục.")
        raise SystemExit(130)
    except Exception as exc:
        message = str(exc) if isinstance(exc, ResetError) else type(exc).__name__
        say("RESET DỪNG: " + message)
        say("Chưa xác nhận sạch; không tự chạy bootstrap/Full. Reset không có rollback.")
        raise SystemExit(2)
PY
