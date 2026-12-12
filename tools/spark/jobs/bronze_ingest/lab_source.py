"""Isolated, tiny Olist-shaped fixtures. No writes occur on import."""
from datetime import datetime
from decimal import Decimal

from .schema import profile_tables
from .contract import IngestError


def literal(value):
    if value is None:
        return 'NULL'
    if isinstance(value, datetime):
        return "TIMESTAMP '" + value.strftime('%Y-%m-%d %H:%M:%S.%f') + "'"
    if isinstance(value, (int, Decimal)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def setup_sql(profile):
    if profile == 'olist':
        raise IngestError('INVALID_PROFILE', 'Không tạo fixture trên bảng nghiệp vụ.')
    tables = profile_tables(profile)
    common = {
        'order_id': '0' * 31 + '1',
        'customer_id': 'c' * 32,
        'customer_unique_id': 'u' * 32,
        'seller_id': 's' * 32,
        'product_id': 'p' * 32,
        'review_id': 'r' * 32,
        'product_category_name': 'lab_category',
        'product_category_name_english': 'Lab category',
        'customer_zip_code_prefix': '00123',
        'seller_zip_code_prefix': '00123',
        'customer_city': 'Lab city',
        'seller_city': 'Lab city',
        'customer_state': 'SP',
        'seller_state': 'SP',
        'order_status': 'created',
        'order_purchase_timestamp': datetime(2018, 1, 1, 10),
        'order_estimated_delivery_date': datetime(2018, 1, 10),
        'shipping_limit_date': datetime(2018, 1, 3),
        'price': Decimal('123.45'),
        'freight_value': Decimal('10.00'),
        'order_item_id': 1,
        'payment_sequential': 1,
        'payment_type': 'credit_card',
        'payment_installments': 1,
        'payment_value': Decimal('133.45'),
        'review_score': 5,
        'review_creation_date': datetime(2018, 1, 11),
    }
    create = []
    seed = []
    for table in tables:
        columns = []
        for c in table.columns:
            if c.oracle == 'VARCHAR2':
                kind = f'VARCHAR2({c.length} CHAR)'
            elif c.oracle == 'NUMBER':
                kind = f'NUMBER({c.precision},{c.scale})'
            else:
                kind = c.oracle
            columns.append(c.name + ' ' + kind + (' NOT NULL' if c.required else ''))
        columns.append('PRIMARY KEY (' + ','.join(table.pk) + ')')
        by_name = {t.name: t for t in tables}
        for child, parent, parent_col in table.fks:
            columns.append(
                f'FOREIGN KEY ({child}) REFERENCES OLIST.{by_name[parent].source_table} ({parent_col})'
            )
        create.append(f'CREATE TABLE OLIST.{table.source_table} (' + ', '.join(columns) + ')')
        values = [literal(common.get(c.name)) for c in table.columns]
        seed.append(
            f'INSERT INTO OLIST.{table.source_table} ('
            + ','.join(c.name for c in table.columns)
            + ') VALUES ('
            + ','.join(values)
            + ')'
        )
    return tables, create, seed
