"""Additive schema policy and immutable, hashed per-batch schemas (no Spark import)."""
from dataclasses import asdict, replace
import hashlib
import json
import re

from .contract import TABLES, BY_NAME, METADATA, Column, Table, IngestError

POLICY = 'nullable-columns-v1'
LEGACY_CONTRACT = 'olist-v1'


def profile_layout(profile):
    if profile == 'olist':
        return '', 'bronze_olist'
    if profile == 'evolution_lab':
        return 'DE_EV_', 'bronze_evolution_lab'
    if re.fullmatch(r'test_[0-9a-f]{10}', str(profile)):
        suffix = profile[5:]
        return 'DE_ET_' + suffix.upper() + '_', 'bronze_evolution_test_' + suffix
    raise IngestError('INVALID_PROFILE', 'Profile nguồn không hợp lệ.')


def profile_tables(profile='olist'):
    prefix, namespace = profile_layout(profile)
    return tuple(replace(t, source_name=prefix + t.name.upper(), namespace=namespace) for t in TABLES)


def column_from_metadata(row):
    name = str(row['column_name'])
    if not re.fullmatch(r'[A-Z][A-Z0-9_]{0,127}', name):
        raise IngestError(
            'SCHEMA_DRIFT',
            'Cột mới cần tên Oracle thông thường, không dùng quoted identifier.',
        )
    lower = name.lower()
    if lower in {x[0] for x in METADATA} or lower.startswith('_'):
        raise IngestError('SCHEMA_DRIFT', 'Tên cột nguồn trùng metadata ingest.')
    if row['nullable'] != 'Y':
        raise IngestError('SCHEMA_DRIFT', f'Cột mới phải cho phép NULL: {lower}.')
    kind = row['data_type']
    length = int(row.get('char_length') or 0)
    precision = int(row.get('data_precision') or 0)
    scale = int(row.get('data_scale') or 0)
    if kind == 'VARCHAR2' and row.get('char_used') == 'C' and 1 <= length <= 4000:
        return Column(lower, kind, 'string', length=length)
    if kind == 'NUMBER' and 1 <= precision <= 18 and scale == 0:
        return Column(lower, kind, 'bigint', precision=precision)
    if kind == 'NUMBER' and 1 <= precision <= 38 and 0 <= scale <= precision:
        return Column(lower, kind, f'decimal({precision},{scale})', precision=precision, scale=scale)
    if kind == 'TIMESTAMP(6)':
        return Column(lower, kind, 'timestamp_ntz')
    raise IngestError('SCHEMA_DRIFT', f'Kiểu cột nullable mới chưa hỗ trợ: {lower}.')


def column_matches(row, column):
    valid = (
        row['column_name'] == column.name.upper()
        and row['data_type'] == column.oracle
        and (row['nullable'] == 'N') == column.required
    )
    if column.oracle == 'VARCHAR2':
        valid = valid and int(row['char_length']) == column.length and row['char_used'] == 'C'
    elif column.oracle == 'NUMBER':
        valid = (
            valid
            and int(row['data_precision'] or 0) == column.precision
            and int(row['data_scale'] or 0) == column.scale
        )
    return valid


def resolve_columns(table, rows, allow_additions):
    if len(rows) < len(table.columns):
        raise IngestError('SCHEMA_DRIFT', f'Thiếu cột nguồn: {table.name}.')
    if not allow_additions and len(rows) != len(table.columns):
        raise IngestError('SCHEMA_DRIFT', f'Số cột nguồn lệch hợp đồng: {table.name}.')
    for row, column in zip(rows, table.columns):
        if not column_matches(row, column):
            raise IngestError('SCHEMA_DRIFT', f'Cột nguồn lệch hợp đồng: {table.name}.{column.name}.')
    added = tuple(column_from_metadata(row) for row in rows[len(table.columns) :])
    names = [c.name for c in table.columns + added]
    if len(names) != len(set(names)):
        raise IngestError('SCHEMA_DRIFT', f'Trùng tên cột nguồn: {table.name}.')
    return replace(table, columns=table.columns + added)


def validate_table(table):
    if not isinstance(table, Table) or table.name not in BY_NAME:
        raise IngestError('UNKNOWN_TABLE', 'Bảng không thuộc hợp đồng Olist.')
    base = BY_NAME[table.name]
    if table.pk != base.pk or table.fks != base.fks or table.columns[: len(base.columns)] != base.columns:
        raise IngestError('CONTRACT_DRIFT', 'Cột/khóa cốt lõi khác hợp đồng Olist.')
    allowed = table.namespace == 'bronze_olist' and table.source_table == table.name.upper()
    allowed = allowed or (
        table.namespace == 'bronze_evolution_lab'
        and table.source_table == 'DE_EV_' + table.name.upper()
    )
    match = re.fullmatch(r'bronze_evolution_test_([0-9a-f]{10})', table.namespace)
    if match:
        allowed = table.source_table == 'DE_ET_' + match[1].upper() + '_' + table.name.upper()
    if not allowed:
        raise IngestError('INVALID_PROFILE', 'Bảng nằm ngoài profile nguồn/đích được phép.')
    names = [c.name for c in table.columns]
    if len(names) != len(set(names)):
        raise IngestError('CONTRACT_DRIFT', 'Trùng cột trong hợp đồng.')
    for c in table.columns[len(base.columns) :]:
        # Reconstruct metadata and reuse the same policy when loading stored JSON.
        parsed = column_from_metadata(
            {
                'column_name': c.name.upper(),
                'nullable': 'N' if c.required else 'Y',
                'data_type': c.oracle,
                'char_length': c.length,
                'char_used': 'C' if c.oracle == 'VARCHAR2' else None,
                'data_precision': c.precision,
                'data_scale': c.scale,
            }
        )
        if parsed != c:
            raise IngestError('CONTRACT_DRIFT', 'Mapping cột bổ sung không hợp lệ.')
    return table


def snapshot_for(tables, profile='olist'):
    bases = profile_tables(profile)
    if tuple(t.name for t in tables) != tuple(t.name for t in bases):
        raise IngestError('CONTRACT_DRIFT', 'Snapshot phải chứa đủ 8 bảng theo thứ tự hợp đồng.')
    for t, base in zip(tables, bases):
        validate_table(t)
        if t.source_table != base.source_table or t.namespace != base.namespace:
            raise IngestError('CONTRACT_DRIFT', 'Snapshot khác profile của batch.')
    return json.loads(
        json.dumps({'policy': POLICY, 'profile': profile, 'tables': [asdict(t) for t in tables]})
    )


def schema_hash(snapshot):
    return hashlib.sha256(
        json.dumps(snapshot, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode(
            'utf-8'
        )
    ).hexdigest()


def tables_from_snapshot(snapshot, expected_hash=None):
    try:
        if snapshot['policy'] != POLICY:
            raise ValueError('policy')
        tables = tuple(
            Table(
                name=t['name'],
                columns=tuple(Column(**c) for c in t['columns']),
                pk=tuple(t['pk']),
                fks=tuple(tuple(x) for x in t['fks']),
                source_name=t.get('source_name', ''),
                namespace=t.get('namespace', 'bronze_olist'),
            )
            for t in snapshot['tables']
        )
        normalized = snapshot_for(tables, snapshot['profile'])
        if normalized != snapshot:
            raise ValueError('noncanonical snapshot')
        if expected_hash and schema_hash(snapshot) != expected_hash:
            raise ValueError('hash')
        return tables
    except (KeyError, ValueError, TypeError) as exc:
        raise IngestError('CONTRACT_DRIFT', 'Schema snapshot/hash không hợp lệ.') from None
