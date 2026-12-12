"""Row-level Bronze schema/type/date-format validation and multi-row diagnostic logging.

When Oracle->Bronze ingestion encounters schema/type/date-format errors (e.g., invalid
date/timestamp format, pre-Gregorian/out-of-range calendar timestamps, numeric overflow,
string exceeding contract length, PK NULL, or duplicate PK), this module scans ALL
offending rows (never stopping at the first row), emits structured JSON log events for
every bad row, and raises BronzeSchemaError to fail the run cleanly.
"""
from datetime import datetime
from decimal import Decimal, InvalidOperation
import json
import re

from .contract import IngestError, checked_scn

MAX_LOGGED_SCHEMA_ERRORS = 5000
_MIN_SAFE_TS = '1582-10-15 00:00:00'
_MAX_SAFE_TS = '9999-12-31 23:59:59'
_TS_RE = re.compile(
    r'^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?$'
)


class BronzeSchemaError(IngestError):
    def __init__(self, table_name, total_errors, logged_errors, sample_pks=None, message=None):
        super().__init__(
            'BRONZE_SCHEMA_ERROR',
            message
            or (
                f'Phát hiện {total_errors} dòng lỗi schema/định dạng khi ingest bảng {table_name} '
                f'(đã ghi {logged_errors} dòng vào log).'
            ),
        )
        self.table_name = table_name
        self.total_errors = total_errors
        self.logged_errors = logged_errors
        self.sample_pks = sample_pks or []


def raise_combined_schema_errors(errors, batch_id, run_id, emit):
    """Raise one combined BronzeSchemaError covering every table that failed schema audit in the batch."""
    if not errors:
        return
    if len(errors) == 1:
        raise errors[0]
    total = sum(e.total_errors for e in errors)
    logged = sum(e.logged_errors for e in errors)
    tables_summary = [
        {
            'table': e.table_name,
            'total_errors': e.total_errors,
            'logged_errors': e.logged_errors,
            'sample_pks': e.sample_pks[:5],
        }
        for e in errors
    ]
    emit(
        'schema_errors_batch_summary',
        batch_id=batch_id,
        run_id=run_id,
        total_tables=len(errors),
        total_error_rows=total,
        logged_error_rows=logged,
        tables=tables_summary,
    )
    parts = ', '.join(f'{e.table_name} ({e.total_errors})' for e in errors)
    raise BronzeSchemaError(
        ','.join(e.table_name for e in errors),
        total,
        logged,
        sample_pks=[pk for e in errors for pk in e.sample_pks[:3]],
        message=(
            f'Phát hiện {total} dòng lỗi schema/định dạng trên {len(errors)} bảng: {parts} '
            f'(đã ghi {logged} dòng vào log).'
        ),
    )


def is_schema_runtime_error(exc):
    """Detect Spark/JDBC type, date/timestamp, or cast errors that fail fast on row #1."""
    text = f'{type(exc).__name__}: {exc}'
    keywords = (
        'DateTimeException',
        'SparkDateTimeException',
        'SparkUpgradeException',
        'DateTimeParseException',
        'NumberFormatException',
        'ArithmeticException',
        'ClassCastException',
        'CAST_INVALID_INPUT',
        'CAST_OVERFLOW',
        'DATETIME_OVERFLOW',
        'INCONSISTENT_BEHAVIOR_CROSS_VERSION',
        'ORA-018',  # Oracle date/time format errors (ORA-01800..01899)
        'ORA-01722',  # Oracle invalid number
        'Cannot parse',
        'Invalid datetime',
    )
    return any(k in text for k in keywords)


def _validate_ts_str(raw):
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return 'EMPTY_TIMESTAMP'
    m = _TS_RE.fullmatch(s)
    if not m:
        return 'INVALID_TIMESTAMP_FORMAT'
    year, month, day, hour, minute, second = (int(m.group(i)) for i in range(1, 7))
    try:
        dt = datetime(year, month, day, hour, minute, second)
    except ValueError:
        return 'INVALID_CALENDAR_DATE'
    if dt < datetime(1582, 10, 15, 0, 0, 0) or dt > datetime(9999, 12, 31, 23, 59, 59):
        return 'TIMESTAMP_OUT_OF_SCHEMA_RANGE'
    return None


def _validate_int_str(raw):
    if raw is None:
        return None
    s = str(raw).strip()
    if not re.fullmatch(r'[+-]?\d+', s):
        return 'INVALID_INTEGER_FORMAT'
    val = int(s)
    if val < -(2**63) or val > 2**63 - 1:
        return 'INTEGER_OVERFLOW'
    return None


def _validate_decimal_str(raw, precision, scale):
    if raw is None:
        return None
    s = str(raw).strip()
    try:
        d = Decimal(s)
    except InvalidOperation:
        return 'INVALID_DECIMAL_FORMAT'
    if not d.is_finite():
        return 'INVALID_DECIMAL_FORMAT'
    tup = d.as_tuple()
    digits = len(tup.digits)
    exp = tup.exponent
    int_digits = digits + exp if exp < 0 else digits + exp
    frac_digits = -exp if exp < 0 else 0
    if frac_digits > scale or int_digits > (precision - scale):
        return 'DECIMAL_OVERFLOW'
    return None


def _oracle_str_select_expr(col):
    name = col.name.upper()
    if col.oracle == 'TIMESTAMP(6)':
        # Use standard ISO-like format; falls back safely even if column drifted to VARCHAR2.
        return f"TO_CHAR(f.{name}, 'YYYY-MM-DD HH24:MI:SS.FF6') AS {name}"
    return f'TO_CHAR(f.{name}) AS {name}'


def _row_pk_dict(row_dict, pk_cols):
    return {k: row_dict.get(k) for k in pk_cols}


def validate_frame_schema(frame, table, batch_id, run_id, emit, max_log=MAX_LOGGED_SCHEMA_ERRORS):
    """Inspect ALL rows in an already-loaded Spark DataFrame for Bronze schema violations.

    Checks (never fails on business errors like 1999/2099 dates or non-PK NULLs):
    - PK NULL
    - Duplicate PK
    - VARCHAR2 length exceeding contract length
    - TIMESTAMP outside Parquet/Iceberg safe proleptic Gregorian bounds (< 1582-10-15 or > 9999-12-31)
    """
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    reason_exprs = []
    for c in table.columns:
        col_ref = F.col(c.name)
        if c.name in table.pk:
            reason_exprs.append(
                F.when(col_ref.isNull(), F.lit(f'PK_NULL:{c.name}'))
            )
        if c.spark == 'string' and c.length > 0:
            reason_exprs.append(
                F.when(
                    col_ref.isNotNull() & (F.length(col_ref) > c.length),
                    F.lit(f'STRING_LENGTH_EXCEEDED:{c.name}'),
                )
            )
        if c.spark == 'timestamp_ntz':
            reason_exprs.append(
                F.when(
                    col_ref.isNotNull()
                    & (
                        (col_ref < F.lit(_MIN_SAFE_TS).cast('timestamp_ntz'))
                        | (col_ref > F.lit(_MAX_SAFE_TS).cast('timestamp_ntz'))
                    ),
                    F.lit(f'TIMESTAMP_OUT_OF_SCHEMA_RANGE:{c.name}'),
                )
            )

    win = Window.partitionBy(*[F.col(k) for k in table.pk])
    checked = frame.withColumn('_pk_cnt', F.count(F.lit(1)).over(win))
    reason_exprs.append(
        F.when(F.col('_pk_cnt') > 1, F.lit('PK_DUPLICATE:' + ','.join(table.pk)))
    )

    reasons_col = F.filter(F.array(*reason_exprs), lambda x: x.isNotNull())
    bad = checked.withColumn('_schema_errors', reasons_col).where(F.size(F.col('_schema_errors')) > 0)
    total_bad = bad.count()
    if total_bad == 0:
        return

    cols_to_collect = [c.name for c in table.columns] + ['_schema_errors']
    sample = bad.select(*cols_to_collect).limit(max_log).collect()
    sample_pks = []
    for idx, row in enumerate(sample, 1):
        row_dict = {c.name: (None if row[c.name] is None else str(row[c.name])) for c in table.columns}
        pk = _row_pk_dict(row_dict, table.pk)
        if len(sample_pks) < 20:
            sample_pks.append(pk)
        errors = list(row['_schema_errors'])
        emit(
            'schema_error_row',
            batch_id=batch_id,
            run_id=run_id,
            table=table.name,
            row_index=idx,
            record_pk=pk,
            schema_errors=errors,
            row=row_dict,
        )
    emit(
        'schema_errors_summary',
        batch_id=batch_id,
        run_id=run_id,
        table=table.name,
        total_error_rows=total_bad,
        logged_rows=len(sample),
        truncated=total_bad > len(sample),
    )
    raise BronzeSchemaError(table.name, total_bad, len(sample), sample_pks)


def scan_oracle_string_schema_errors(
    source,
    table,
    scn,
    batch_id,
    run_id,
    emit,
    lo=None,
    lookback=None,
    max_log=MAX_LOGGED_SCHEMA_ERRORS,
):
    """Fallback scan: read ALL candidate rows from Oracle as strings so we never stop at row #1,
    validate every column value against the Bronze contract, and log EVERY offending row.
    """
    from .delta import _keys_sql

    scn = checked_scn(scn)
    select_list = []
    for c in table.columns:
        name = c.name.upper()
        # Cast directly via TO_CHAR inside Oracle; works whether column is TIMESTAMP, NUMBER, or VARCHAR2.
        if c.oracle == 'TIMESTAMP(6)':
            expr = f"CASE WHEN f.{name} IS NULL THEN NULL ELSE TO_CHAR(f.{name}) END AS {name}"
        else:
            expr = f'TO_CHAR(f.{name}) AS {name}'
        select_list.append(expr)
    cols_sql = ', '.join(select_list)
    if lo is not None:
        keys = _keys_sql(table, lo, scn, lookback)
        join = ' AND '.join('f.' + k.upper() + '=c.' + k.upper() for k in table.pk)
        sql = (
            f'SELECT {cols_sql} FROM ({keys}) c INNER JOIN OLIST.{table.source_table} '
            f'AS OF SCN {scn} f ON {join}'
        )
    else:
        sql = f'SELECT {cols_sql} FROM OLIST.{table.source_table} AS OF SCN {scn} f'

    try:
        rows = source.query(sql)
    except Exception:
        return 0

    bad_rows = []
    seen_pks = {}
    for row in rows:
        norm = {c.name: row.get(c.name) if c.name in row else row.get(c.name.lower()) for c in table.columns}
        errs = []
        for c in table.columns:
            val = norm.get(c.name)
            if c.name in table.pk and (val is None or str(val) == ''):
                errs.append(f'PK_NULL:{c.name}')
            if val is None:
                continue
            if c.spark == 'timestamp_ntz':
                e = _validate_ts_str(val)
                if e:
                    errs.append(f'{e}:{c.name}')
            elif c.spark == 'bigint':
                e = _validate_int_str(val)
                if e:
                    errs.append(f'{e}:{c.name}')
            elif c.spark.startswith('decimal('):
                e = _validate_decimal_str(val, c.precision, c.scale)
                if e:
                    errs.append(f'{e}:{c.name}')
            elif c.spark == 'string' and c.length > 0 and len(str(val)) > c.length:
                errs.append(f'STRING_LENGTH_EXCEEDED:{c.name}')
        pk_tuple = tuple(norm.get(k) for k in table.pk)
        seen_pks[pk_tuple] = seen_pks.get(pk_tuple, 0) + 1
        if errs:
            bad_rows.append((norm, errs))

    # Add duplicate PK rows if any
    dup_pks = {pk for pk, cnt in seen_pks.items() if cnt > 1}
    if dup_pks:
        for row in rows:
            norm = {c.name: row.get(c.name) if c.name in row else row.get(c.name.lower()) for c in table.columns}
            if tuple(norm.get(k) for k in table.pk) in dup_pks:
                bad_rows.append((norm, ['PK_DUPLICATE:' + ','.join(table.pk)]))

    if not bad_rows:
        return 0

    logged = bad_rows[:max_log]
    sample_pks = []
    for idx, (row_dict, errs) in enumerate(logged, 1):
        pk = _row_pk_dict(row_dict, table.pk)
        if len(sample_pks) < 20:
            sample_pks.append(pk)
        emit(
            'schema_error_row',
            batch_id=batch_id,
            run_id=run_id,
            table=table.name,
            row_index=idx,
            record_pk=pk,
            schema_errors=errs,
            row=row_dict,
        )
    emit(
        'schema_errors_summary',
        batch_id=batch_id,
        run_id=run_id,
        table=table.name,
        total_error_rows=len(bad_rows),
        logged_rows=len(logged),
        truncated=len(bad_rows) > len(logged),
    )
    raise BronzeSchemaError(table.name, len(bad_rows), len(logged), sample_pks)
