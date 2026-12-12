"""Oracle changed keys and final-state payloads; no Iceberg delta namespace."""
from .contract import IngestError, checked_scn
from .schema import validate_table
from .sink import DataQualityError


def _interval(lo, hi, lookback=None):
    """Return (lo, hi, read_from). Lookback widens only the key-change scan."""
    lo, hi = checked_scn(lo), checked_scn(hi)
    if lo >= hi:
        raise IngestError(
            'INVALID_SCN_RANGE',
            'Khoảng incremental phải có mốc đầu nhỏ hơn mốc cuối.',
        )
    if lookback is None:
        return lo, hi, lo
    lookback = checked_scn(lookback)
    if lookback >= lo:
        raise IngestError(
            'INVALID_SCN_RANGE',
            'Mốc lùi (lookback) phải nhỏ hơn mốc đầu incremental.',
        )
    return lo, hi, lookback


def _keys_sql(table, lo, hi, lookback=None):
    validate_table(table)
    _, hi, read_from = _interval(lo, hi, lookback)
    keys = ', '.join(name.upper() for name in table.pk)
    return (
        f'SELECT DISTINCT {keys} FROM OLIST.{table.source_table} '
        f'VERSIONS BETWEEN SCN {read_from} AND {hi} '
        f'WHERE VERSIONS_STARTSCN > {read_from} AND VERSIONS_STARTSCN <= {hi}'
    )


def delta_counts_sql(table, lo, hi, lookback=None):
    """Count total changed keys and live (non-deleted) keys at upper SCN in one query."""
    keys = _keys_sql(table, lo, hi, lookback)
    hi = checked_scn(hi)
    join = ' AND '.join('f.' + name.upper() + '=c.' + name.upper() for name in table.pk)
    pk0 = table.pk[0].upper()
    return (
        f'SELECT COUNT(*) AS changed_keys, COUNT(f.{pk0}) AS live_keys '
        f'FROM ({keys}) c LEFT JOIN OLIST.{table.source_table} '
        f'AS OF SCN {hi} f ON {join}'
    )


def delta_sql(table, lo, hi, lookback=None):
    """Collect changed keys, then resolve live rows and values at the upper SCN."""
    keys = _keys_sql(table, lo, hi, lookback)
    hi = checked_scn(hi)
    columns = ', '.join(
        ('c.' if c.name in table.pk else 'f.') + c.name.upper() + ' AS ' + c.name.upper()
        for c in table.columns
    )
    join = ' AND '.join('f.' + name.upper() + '=c.' + name.upper() for name in table.pk)
    return (
        f'SELECT {columns} FROM ({keys}) c INNER JOIN OLIST.{table.source_table} '
        f'AS OF SCN {hi} f ON {join}'
    )


def delta_counts(source, table, lo, hi, lookback=None):
    """Return (source_count=live_keys, deleted_keys_ignored=changed_keys - live_keys)."""
    row = source.query(delta_counts_sql(table, lo, hi, lookback))[0]
    changed = int(row['changed_keys'] or 0)
    live = int(row['live_keys'] or 0)
    return live, max(changed - live, 0)


def delta_count(source, table, lo, hi, lookback=None):
    """Live changed keys count at upper SCN (deleted keys ignored per D6)."""
    live, _ = delta_counts(source, table, lo, hi, lookback)
    return live


def read_delta(source, table, lo, hi, lookback=None):
    from pyspark.sql import functions as F

    custom = ', '.join(c.name + ' ' + c.spark for c in table.columns)
    frame = (
        source.spark.read.format('jdbc')
        .option('url', source.config['url'])
        .option('driver', 'oracle.jdbc.OracleDriver')
        .option('user', source.config['user'])
        .option('password', source.config['password'])
        .option('query', delta_sql(table, lo, hi, lookback))
        .option('fetchsize', '1000')
        .option('queryTimeout', '120')
        .option('oracle.net.CONNECT_TIMEOUT', '10000')
        .option('oracle.jdbc.ReadTimeout', '120000')
        .option('preferTimestampNTZ', 'true')
        .option('customSchema', custom)
        .load()
    )
    return frame.select(*[F.col(c.name.upper()).alias(c.name) for c in table.columns])


def validate_delta(frame, table, source_count, captured_count, deleted_keys_ignored=0):
    from pyspark.sql import functions as F

    pk_invalid = F.lit(False)
    req_invalid = F.lit(False)
    for c in table.columns:
        if c.name in table.pk:
            pk_invalid = pk_invalid | F.col(c.name).isNull()
        elif c.required:
            req_invalid = req_invalid | F.col(c.name).isNull()
    duplicates = frame.groupBy(*table.pk).count().where(F.col('count') > 1).count()
    pk_nulls = frame.where(pk_invalid).limit(1).count()
    required_null_rows = frame.where(req_invalid).count()
    checks = {
        'upsert_count': captured_count,
        'delta_count': captured_count,
        'deleted_keys_ignored': int(deleted_keys_ignored),
        'required_null_warnings': int(required_null_rows),
        'delta_operations_valid': (
            source_count == captured_count
            and duplicates == 0
            and pk_nulls == 0
        ),
    }
    if not checks['delta_operations_valid']:
        raise DataQualityError(table.name, checks)
    return checks
