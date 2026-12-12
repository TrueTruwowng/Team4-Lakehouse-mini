"""Logging chung cho plugin Airflow: dùng `logging` thay cho `print` để log task có đúng mức (INFO/WARNING/ERROR).

Airflow 3 gom log của thư viện `logging` vào log task cùng trường `level`, nên lọc theo mức trên giao diện mới có tác dụng.
`print()` thì luôn thành INFO, kể cả khi nội dung là lỗi.

  log = get_logger("transform")      # tên hiển thị trong log: olist.transform
  log.info("Silver plan: %s", plan)
  log.warning("Pushgateway push failed: %s", exc)
  log.error("VERIFY FAILED: %s", message)

`echo(log, line)` dùng khi chuyển tiếp từng dòng output của tiến trình con (spark-submit, launcher, dbt): các dòng đó đã bị gói
thành một chuỗi nên mức gốc (WARN/ERROR của Spark, `Traceback`...) được đoán lại từ nội dung dòng bằng `level_of`.

Module thuần (không import Airflow/Spark) nên test offline được.
"""
from __future__ import annotations

import logging
import os
import re

# `ERROR=0` / `WARN=0` là dòng tổng kết của dbt (PASS=5 WARN=0 ERROR=0 ...), không phải lỗi: loại bằng (?!=0).
_ERROR = re.compile(r"\b(?:ERROR|FATAL|CRITICAL)\b(?!=0)|Traceback \(most recent call last\)|^\s*Caused by:|"
                    r"Completed with [1-9]\d* errors?|^\s*(?:[\w$]+\.)*[\w$]*(?:Exception|Error):")
_WARN = re.compile(r"\bWARN(?:ING)?\b(?!=0)")


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(f"olist.{name}")


def level_of(line: str) -> int:
    """Đoán mức log của một dòng output (log4j của Spark, dbt, traceback Python/Java)."""
    if _ERROR.search(line):
        return logging.ERROR
    if _WARN.search(line):
        return logging.WARNING
    return logging.INFO


DEFAULT_TIMEZONE = "Asia/Ho_Chi_Minh"


def local_tz():
    """Múi giờ vận hành từ .env LAKEHOUSE_TIMEZONE (compose truyền vào container Airflow). Chỉ dùng cho lịch/hiển thị."""
    from zoneinfo import ZoneInfo

    return ZoneInfo(os.environ.get("LAKEHOUSE_TIMEZONE") or DEFAULT_TIMEZONE)


def local_time_str(moment) -> str:
    """datetime (có tz) hoặc epoch giây -> 'YYYY-MM-DD HH:MM:SS (<múi giờ>)'."""
    from datetime import datetime, timezone

    if isinstance(moment, (int, float)):
        moment = datetime.fromtimestamp(moment, timezone.utc)
    tz = local_tz()
    return f"{moment.astimezone(tz):%Y-%m-%d %H:%M:%S} ({tz.key})"


def utc_offset_str(moment) -> str:
    """Độ lệch UTC của múi giờ vận hành tại thời điểm `moment`, dạng +07:00 (Oracle FROM_TZ/--offset)."""
    off = moment.astimezone(local_tz()).utcoffset()
    minutes = int(off.total_seconds() // 60)
    sign = "+" if minutes >= 0 else "-"
    return f"{sign}{abs(minutes) // 60:02d}:{abs(minutes) % 60:02d}"


def _num(value) -> str:
    if value is None:
        return "-"
    try:
        return f"{int(value):,}".replace(",", ".")
    except (TypeError, ValueError):
        return str(value)


def _signed(value) -> str:
    if value is None:
        return "-"
    return ("+" if int(value) > 0 else "") + _num(value)


def format_row_changes(title: str, changes: list[dict]) -> str:
    """Bảng số dòng theo bảng: trước, sau, chênh lệch, thêm mới/cập nhật, đầu vào/chấp nhận/cách ly.

    `changes` là danh sách dict do `run_dbt.py` trả (khóa: table, before, after, net, inserted, updated,
    input, accepted, rejected); cột nào không có số liệu thì in `-`. Cột không có ở dòng nào thì bỏ hẳn.
    """
    cols = [
        ("table", "Bảng", lambda r: str(r.get("table"))),
        ("before", "Trước", lambda r: _num(r.get("before"))),
        ("after", "Sau", lambda r: _num(r.get("after"))),
        ("net", "Chênh lệch", lambda r: _signed(r.get("net"))),
        ("inserted", "Thêm mới", lambda r: _num(r.get("inserted"))),
        ("updated", "Cập nhật", lambda r: _num(r.get("updated"))),
        ("input", "Đầu vào", lambda r: _num(r.get("input"))),
        ("accepted", "Chấp nhận", lambda r: _num(r.get("accepted"))),
        ("rejected", "Cách ly", lambda r: _num(r.get("rejected"))),
    ]
    rows = changes or []
    used = [c for c in cols if c[0] == "table" or any(c[0] in r for r in rows)]
    cells = [[fmt(r) for _, _, fmt in used] for r in rows]
    if rows:
        total = {"table": "TỔNG"}
        for key in ("before", "after", "net", "inserted", "updated", "input", "accepted", "rejected"):
            vals = [r.get(key) for r in rows if r.get(key) is not None]
            if vals and len(vals) == len(rows):
                total[key] = sum(int(v) for v in vals)
        cells.append([fmt(total) if key in total else "" for key, _, fmt in used])
    headers = [h for _, h, _ in used]
    widths = [max(len(h), *(len(c[i]) for c in cells)) if cells else len(h) for i, h in enumerate(headers)]

    def line(values):
        return "  ".join(v.ljust(w) if i == 0 else v.rjust(w) for i, (v, w) in enumerate(zip(values, widths)))

    out = [title, line(headers), "  ".join("-" * w for w in widths)]
    out += [line(c) for c in cells]
    return "\n".join(out)


# Dòng khởi động của spark-submit (Ivy tải jar, cấu hình JVM): không có giá trị khi đọc log vận hành -> DEBUG (ẩn ở mức INFO).
_NOISE = re.compile(
    r"^\s*(?::: |found \S+#|confs: |\[SUCCESSFUL|downloading |\| |-{10,}|\d+ artifacts copied|"
    r"Ivy Default Cache|The jars for the packages|\S+#\S+ added as a dependency|Picked up JAVA_TOOL_OPTIONS|"
    r"loading settings ::|resolution report|modules\s+\|\s+artifacts|conf\s+\|)"
)


def echo(logger: logging.Logger, line: str) -> None:
    """Ghi một dòng output của tiến trình con với mức đoán từ nội dung; bỏ dòng trống, hạ dòng nhiễu xuống DEBUG."""
    text = line.rstrip("\r\n")
    if not text.strip():
        return
    level = level_of(text)
    if level == logging.INFO and _NOISE.search(text):
        level = logging.DEBUG
    logger.log(level, "%s", text)
