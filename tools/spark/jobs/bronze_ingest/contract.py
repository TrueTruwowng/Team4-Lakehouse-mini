"""Frozen source contract. No Spark dependency: safe to inspect/test on the host."""
from dataclasses import dataclass
from decimal import Decimal
import re
import uuid
import traceback

CONTRACT_VERSION = 'olist-v6-upsert-only'
ARCHIVE_CONTRACTS = (
    'olist-v1',
    'olist-v2-additive',
    'olist-v3-incremental',
    'olist-v4-current',
    'olist-v5-soft-delete',
)
CATALOG = 'iceberg'
NAMESPACE = 'bronze_olist'
LOCK_ID = 74042809112026
METADATA = (
    ('_batch_id', 'string'),
    ('_source_scn', 'decimal(20,0)'),
    ('_ingested_at', 'timestamp'),
)


class IngestError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Column:
    name: str
    oracle: str
    spark: str
    required: bool = False
    length: int = 0
    precision: int = 0
    scale: int = 0


def string(name, length, required=False):
    return Column(name, 'VARCHAR2', 'string', required, length)


def integer(name, required=False):
    return Column(name, 'NUMBER', 'bigint', required, precision=10)


def money(name):
    return Column(name, 'NUMBER', 'decimal(12,2)', True, precision=12, scale=2)


def timestamp(name, required=False):
    return Column(name, 'TIMESTAMP(6)', 'timestamp_ntz', required)


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple
    pk: tuple
    fks: tuple = ()  # (child column, parent table, parent column)
    source_name: str = ''
    namespace: str = NAMESPACE

    @property
    def source_table(self):
        return self.source_name or self.name.upper()

    @property
    def target(self):
        return f'{CATALOG}.{self.namespace}.{self.name}'


TABLES = (
    Table(
        'product_category_name_translation',
        (
            string('product_category_name', 100, True),
            string('product_category_name_english', 100),
        ),
        ('product_category_name',),
    ),
    Table(
        'customers',
        (
            string('customer_id', 32, True),
            string('customer_unique_id', 32, True),
            string('customer_zip_code_prefix', 5, True),
            string('customer_city', 255, True),
            string('customer_state', 2, True),
        ),
        ('customer_id',),
    ),
    Table(
        'sellers',
        (
            string('seller_id', 32, True),
            string('seller_zip_code_prefix', 5, True),
            string('seller_city', 255, True),
            string('seller_state', 2, True),
        ),
        ('seller_id',),
    ),
    Table(
        'products',
        (
            string('product_id', 32, True),
            string('product_category_name', 100),
            integer('product_name_lenght'),
            integer('product_description_lenght'),
            integer('product_photos_qty'),
            integer('product_weight_g'),
            integer('product_length_cm'),
            integer('product_height_cm'),
            integer('product_width_cm'),
        ),
        ('product_id',),
    ),
    Table(
        'orders',
        (
            string('order_id', 32, True),
            string('customer_id', 32, True),
            string('order_status', 20, True),
            timestamp('order_purchase_timestamp', True),
            timestamp('order_approved_at'),
            timestamp('order_delivered_carrier_date'),
            timestamp('order_delivered_customer_date'),
            timestamp('order_estimated_delivery_date', True),
        ),
        ('order_id',),
        (('customer_id', 'customers', 'customer_id'),),
    ),
    Table(
        'order_items',
        (
            string('order_id', 32, True),
            integer('order_item_id', True),
            string('product_id', 32, True),
            string('seller_id', 32, True),
            timestamp('shipping_limit_date', True),
            money('price'),
            money('freight_value'),
        ),
        ('order_id', 'order_item_id'),
        (
            ('order_id', 'orders', 'order_id'),
            ('product_id', 'products', 'product_id'),
            ('seller_id', 'sellers', 'seller_id'),
        ),
    ),
    Table(
        'order_payments',
        (
            string('order_id', 32, True),
            integer('payment_sequential', True),
            string('payment_type', 30, True),
            integer('payment_installments', True),
            money('payment_value'),
        ),
        ('order_id', 'payment_sequential'),
        (('order_id', 'orders', 'order_id'),),
    ),
    Table(
        'order_reviews',
        (
            string('review_id', 32, True),
            string('order_id', 32, True),
            integer('review_score', True),
            string('review_comment_title', 1000),
            string('review_comment_message', 4000),
            timestamp('review_creation_date', True),
            timestamp('review_answer_timestamp'),
        ),
        ('review_id', 'order_id'),
        (('order_id', 'orders', 'order_id'),),
    ),
)
BY_NAME = {t.name: t for t in TABLES}
EXPECTED_TABLES = tuple(BY_NAME)


def canonical_uuid(value):
    try:
        parsed = uuid.UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        raise IngestError('INVALID_UUID', 'ID phải là UUID hợp lệ.') from None
    return str(parsed)


def checked_scn(value):
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]{1,20}', str(value)):
        raise IngestError('INVALID_SCN', 'SCN phải là số nguyên dương tối đa 20 chữ số.')
    result = int(value)
    if result <= 0:
        raise IngestError('INVALID_SCN', 'SCN phải lớn hơn 0.')
    return result


def source_sql(table, scn):
    # Neither a CLI table name nor free-form SCN is interpolated into SQL.
    from .schema import validate_table

    validate_table(table)
    scn = checked_scn(scn)
    cols = ', '.join(c.name.upper() for c in table.columns)
    return f'SELECT {cols} FROM OLIST.{table.source_table} AS OF SCN {scn}'


def retry_action(status):
    if status == 'SUCCEEDED':
        return 'completed'
    if status in ('PENDING', 'FAILED'):
        return 'run'
    if status in ('INVALID', 'ABANDONED'):
        raise IngestError('BATCH_' + status, f'Batch đã {status}; không retry batch cũ.')
    raise IngestError('RECOVERY_REQUIRED', 'Run cũ phải được xác minh dừng và phục hồi trước.')


def safe_error(exc):
    """Allow only classification through, never raw DB/JDBC exception text."""
    if isinstance(exc, IngestError):
        return {'code': exc.code, 'message': str(exc)}
    codes = re.findall(r'ORA-[0-9]{5}', str(exc))
    code = codes[0] if codes else type(exc).__name__
    result = {'code': code, 'message': 'Thao tác thất bại; kiểm tra pha và log runtime riêng.'}
    trace = traceback.extract_tb(exc.__traceback__)
    result['location'] = [
        f'{x.filename.rsplit("/", 1)[-1]}:{x.lineno}:{x.name}' for x in trace[-8:]
    ]
    java = getattr(exc, 'java_exception', None)
    if java is not None:
        causes = []
        try:
            for _ in range(5):
                causes.append(java.getClass().getName())
                try:
                    state = java.getSQLState()
                    if state:
                        result['sql_state'] = state
                except Exception:
                    pass
                java = java.getCause()
                if java is None:
                    break
            result['java_causes'] = causes
        except Exception:
            pass
    return result


def unavailable_snapshot(exc):
    return bool(
        set(re.findall(r'ORA-[0-9]{5}', str(exc)))
        & {'ORA-01555', 'ORA-08180', 'ORA-08181', 'ORA-01466', 'ORA-08103'}
    )
