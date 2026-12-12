"""Current-state Iceberg writes and snapshot-pinned reconciliation."""
from datetime import datetime, timezone
from decimal import Decimal
import re
import uuid

from .contract import CONTRACT_VERSION, METADATA, IngestError


def spark_type(kind):
    from pyspark.sql import types as T

    types = {
        'string': T.StringType(),
        'bigint': T.LongType(),
        'boolean': T.BooleanType(),
        'timestamp_ntz': T.TimestampNTZType(),
        'timestamp': T.TimestampType(),
    }
    if kind in types:
        return types[kind]
    decimal = re.fullmatch(r'decimal\(([0-9]+),([0-9]+)\)', kind)
    if decimal:
        return T.DecimalType(int(decimal[1]), int(decimal[2]))
    raise IngestError('CONTRACT_DRIFT', 'Kiểu Spark ngoài mapping hỗ trợ.')


def schema_for(table):
    from pyspark.sql import types as T

    return T.StructType(
        [T.StructField(c.name, spark_type(c.spark), True) for c in table.columns]
        + [T.StructField(name, spark_type(kind), False) for name, kind in METADATA]
    )


def iceberg_table(spark, target):
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession,
        target,
    )
    table.refresh()
    return table


def current_snapshot(spark, target):
    snapshot = iceberg_table(spark, target).currentSnapshot()
    return int(snapshot.snapshotId()) if snapshot else None


def ensure_table(spark, table, allowed_table=None, migrate=False):
    """v6 requires a fresh v6 target; nullable column evolution remains supported."""
    from .contract import BY_NAME
    from .schema import validate_table

    validate_table(table)
    allowed_table = allowed_table or table
    validate_table(allowed_table)
    if allowed_table.target != table.target:
        raise IngestError('TARGET_SCHEMA_DRIFT', 'Hợp đồng đích khác profile batch.')
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS iceberg.{table.namespace}')
    cols = ', '.join('`' + c.name + '` ' + c.spark for c in table.columns)
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {table.target} ({cols},
        _batch_id STRING NOT NULL,_source_scn DECIMAL(20,0) NOT NULL,
        _ingested_at TIMESTAMP NOT NULL) USING iceberg
        TBLPROPERTIES ('format-version'='2','write.format.default'='parquet',
                      'write.distribution-mode'='hash','ingest.contract_version'='{CONTRACT_VERSION}')"""
    )
    physical = iceberg_table(spark, table.target)
    if (
        physical.properties().get('ingest.contract_version') != CONTRACT_VERSION
        or not physical.spec().isUnpartitioned()
    ):
        raise IngestError(
            'LAYOUT_MIGRATION_REQUIRED',
            'Bronze v6 cần baseline mới sau reset có chủ đích; không tự sửa layout cũ.',
        )
    actual = {c.name: c for c in spark.table(table.target).schema}
    permitted = {c.name: c for c in schema_for(allowed_table)}
    for name, column in actual.items():
        wanted = permitted.get(name)
        if wanted is None or column.dataType != wanted.dataType or column.nullable != wanted.nullable:
            raise IngestError(
                'TARGET_SCHEMA_DRIFT',
                f'Schema Bronze lệch hợp đồng: {table.name}.{name}.',
            )
    if any(name not in actual for name, _ in METADATA):
        raise IngestError('TARGET_SCHEMA_DRIFT', 'Đích thiếu metadata bắt buộc.')
    missing = [c for c in table.columns if c.name not in actual]
    core = {c.name for c in BY_NAME[table.name].columns}
    if any(c.required or c.name in core for c in missing):
        raise IngestError('TARGET_SCHEMA_DRIFT', f'Thiếu cột cốt lõi: {table.name}.')
    if missing:
        ddl = ', '.join('`' + c.name + '` ' + c.spark for c in missing)
        spark.sql(f'ALTER TABLE {table.target} ADD COLUMNS ({ddl})')
        spark.catalog.refreshTable(table.target)
    return [c.name for c in missing]


def align_to_target(spark, table, frame):
    from pyspark.sql import functions as F

    columns = []
    for c in spark.table(table.target).schema:
        if c.name in frame.columns:
            columns.append(F.col(c.name))
        elif c.nullable:
            columns.append(F.lit(None).cast(c.dataType).alias(c.name))
        else:
            raise IngestError('TARGET_SCHEMA_DRIFT', 'Thiếu cột bắt buộc khi ghi Bronze.')
    return frame.select(*columns)


def overwrite_state(spark, target, frame, batch_id, run_id, scn, source_instance_id, guard):
    """A Full replaces all live rows; older published snapshots remain readable."""
    from pyspark.sql import functions as F

    token = str(uuid.uuid4())
    guard()
    base = current_snapshot(spark, target)
    writer = (
        frame.writeTo(target)
        .option('isolation-level', 'serializable')
        .option('snapshot-property.batch_id', batch_id)
        .option('snapshot-property.run_id', run_id)
        .option('snapshot-property.source_scn', str(scn))
        .option('snapshot-property.source_instance_id', source_instance_id)
        .option('snapshot-property.write_token', token)
    )
    if base is not None:
        writer = writer.option('validate-from-snapshot-id', str(base))
    writer.overwrite(F.lit(True))
    guard()
    snapshots = (
        spark.read.format('iceberg')
        .load(target + '.snapshots')
        .where(F.col('summary').getItem('write_token') == token)
        .select('snapshot_id')
        .collect()
    )
    if len(snapshots) > 1:
        raise IngestError(
            'COMMIT_UNKNOWN',
            'Có nhiều snapshot nhận cùng write token; cần đối chiếu.',
        )
    if snapshots:
        return int(snapshots[0]['snapshot_id'])
    if frame.limit(1).count() != 0:
        raise IngestError('COMMIT_UNKNOWN', 'Không xác định được snapshot của lần ghi Full.')
    return current_snapshot(spark, target)


def merge_sql(table, view):
    """Apply final-state UPSERTs by primary key."""
    from .schema import validate_table

    validate_table(table)
    if not re.fullmatch(r'[a-z_][a-z0-9_]*', view):
        raise IngestError('INVALID_VIEW', 'Tên view nội bộ không hợp lệ.')
    names = [c.name for c in table.columns] + [name for name, _ in METADATA]
    condition = ' AND '.join('t.`' + key + '`=s.`' + key + '`' for key in table.pk)
    update = ', '.join('`' + name + '`=s.`' + name + '`' for name in names)
    columns = ', '.join('`' + name + '`' for name in names)
    values = ', '.join('s.`' + name + '`' for name in names)
    return f"""MERGE INTO {table.target} t USING {view} s ON {condition}
        WHEN MATCHED THEN UPDATE SET {update}
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"""


def merge_state(spark, table, frame, guard):
    view = '_ingest_delta_' + uuid.uuid4().hex
    guard()
    frame.createOrReplaceTempView(view)
    try:
        spark.sql(merge_sql(table, view))
        guard()
        # One admitted writer. Persist this actual snapshot before publication;
        # ambiguous commits require explicit recovery, never numeric MAX(id).
        return current_snapshot(spark, table.target)
    finally:
        spark.catalog.dropTempView(view)


def read_result(spark, table, batch_id, snapshot_id, result_kind=None):
    """batch_id identifies the ledger entry, not a row filter in current-state."""
    if snapshot_id is None:
        if result_kind != 'EMPTY':
            raise IngestError('MISSING_SNAPSHOT', 'Đầu ra DATA phải có snapshot ID thật.')
        return spark.createDataFrame([], schema_for(table))
    return (
        spark.read.format('iceberg')
        .option('snapshot-id', str(snapshot_id))
        .load(table.target)
        .select(*[c.name for c in table.columns], *[n for n, _ in METADATA])
    )


def _batch_timestamp(at=None):
    """Preserve Postgres time precision on Python 3.10 as well as newer Python."""
    if isinstance(at, str):
        value = at.replace('Z', '+00:00')
        # Postgres JSON omits trailing zeros; Python 3.10 requires 3 or 6 digits.
        value = re.sub(
            r'\.(\d{1,6})(?=(?:[+-]\d{2}:?\d{2})?$)',
            lambda match: '.' + match.group(1).ljust(6, '0'),
            value,
        )
        return datetime.fromisoformat(value)
    return at or datetime.now(timezone.utc)


def with_metadata(frame, batch_id, scn, at=None):
    from pyspark.sql import functions as F

    at = _batch_timestamp(at)
    return (
        frame.withColumn('_batch_id', F.lit(batch_id))
        .withColumn('_source_scn', F.lit(Decimal(scn)).cast('decimal(20,0)'))
        .withColumn('_ingested_at', F.lit(at))
    )


def expected_state(before, delta, table, batch_id, scn, at):
    """Unchanged S0 keys plus the final-state UPSERT payloads at S1."""
    names = [c.name for c in table.columns] + [name for name, _ in METADATA]
    unchanged = before.join(delta.select(*table.pk), list(table.pk), 'left_anti').select(*names)
    return unchanged.unionByName(with_metadata(delta, batch_id, scn, at).select(*names))


class DataQualityError(IngestError):
    def __init__(self, table, checks):
        super().__init__('DATA_QUALITY_FAILED', f'Kiểm tra bắt buộc không đạt: {table}.')
        self.checks = checks


def state_counts(frame):
    return {'target_count': frame.count()}


def validate_state(expected, target, table, source_count, captured_count, changes=None):
    from pyspark.sql import functions as F

    names = [c.name for c in table.columns] + [name for name, _ in METADATA]
    a, b = expected.select(*names), target.select(*names)
    missing, extra = a.exceptAll(b).count(), b.exceptAll(a).count()
    expected_count, actual_count = a.count(), b.count()
    nulls = (
        target.agg(*[F.sum(F.when(F.col(c.name).isNull(), 1).otherwise(0)).alias(c.name) for c in table.columns])
        .first()
        .asDict()
    )
    nulls = {k: int(v or 0) for k, v in nulls.items()}
    live = target
    live_nulls = (
        live.agg(*[F.sum(F.when(F.col(c.name).isNull(), 1).otherwise(0)).alias(c.name) for c in table.columns])
        .first()
        .asDict()
    )
    live_nulls = {k: int(v or 0) for k, v in live_nulls.items()}
    required_ok = all(live_nulls[c.name] == 0 for c in table.columns if c.required)
    missing_keys = F.lit(False)
    for key in table.pk:
        missing_keys = missing_keys | F.col(key).isNull()
    duplicates = b.groupBy(*table.pk).count().where(F.col('count') > 1).count()
    bad_metadata = target.where(
        F.col('_batch_id').isNull()
        | F.col('_source_scn').isNull()
        | (F.col('_source_scn') <= 0)
        | F.col('_ingested_at').isNull()
    ).count()
    counts = state_counts(target)
    checks = {
        'source_count': source_count,
        'captured_count': captured_count,
        'target_count': actual_count,
        'expected_state_count': expected_count,
        'missing_payload_rows': missing,
        'extra_payload_rows': extra,
        'nulls': nulls,
        'live_nulls': live_nulls,
        **counts,
        'duplicate_key_groups': duplicates,
        'bad_metadata_rows': bad_metadata,
        'payload_equal': missing == 0 and extra == 0,
        'required_valid': required_ok,
        'pk_valid': duplicates == 0 and b.where(missing_keys).limit(1).count() == 0,
        'metadata_valid': bad_metadata == 0,
        'relations_valid': False,
        **(changes or {}),
    }
    if (source_count != captured_count or expected_count != actual_count) or not all(
        checks[name] for name in ('payload_equal', 'pk_valid', 'metadata_valid')
    ):
        raise DataQualityError(table.name, checks)
    return checks


def validate_relations(outputs):
    from pyspark.sql import functions as F
    from .contract import BY_NAME

    result = {name: {'foreign_key_violations': {}, 'warnings': {}} for name in outputs}
    live = {name: frame for name, (frame, _) in outputs.items()}
    for name, (frame, _) in outputs.items():
        for column, parent, parent_column in BY_NAME[name].fks:
            n = (
                live[name]
                .select(column)
                .where(F.col(column).isNotNull())
                .join(
                    live[parent].select(F.col(parent_column).alias(column)),
                    column,
                    'left_anti',
                )
                .count()
            )
            result[name]['foreign_key_violations'][column + '->' + parent + '.' + parent_column] = n
        result[name]['warnings']['fk_orphans'] = sum(
            result[name]['foreign_key_violations'].values()
        )
    products = live['products']
    translations = live['product_category_name_translation']
    missing = (
        products.where(F.col('product_category_name').isNotNull())
        .join(translations.select('product_category_name'), 'product_category_name', 'left_anti')
        .count()
    )
    result['products']['warnings']['missing_category_translation'] = missing
    orders = live['orders']
    result['orders']['warnings']['delivery_before_purchase'] = orders.where(
        F.col('order_delivered_customer_date') < F.col('order_purchase_timestamp')
    ).count()
    return result
