"""Create synthetic Bronze inputs only in the isolated Thrift smoke stack."""
from datetime import datetime
import json
import os
from pyhive import hive
import uuid

TABLES = (
    'product_category_name_translation',
    'customers',
    'sellers',
    'products',
    'orders',
    'order_items',
    'order_payments',
    'order_reviews',
)
queries = {
    'product_category_name_translation': (
        "select 'books' product_category_name, 'Books' product_category_name_english"
    ),
    'customers': (
        "select 'c1' customer_id, 'u1' customer_unique_id,"
        "'00123' customer_zip_code_prefix,' City ' customer_city,'sp' customer_state"
    ),
    'sellers': (
        "select 's1' seller_id,'00123' seller_zip_code_prefix,"
        "' City ' seller_city,'sp' seller_state"
    ),
    'products': (
        "select 'p1' product_id,'books' product_category_name,"
        "cast(10 as bigint) product_name_lenght,"
        "cast(20 as bigint) product_description_lenght,"
        "cast(1 as bigint) product_photos_qty,"
        "cast(100 as bigint) product_weight_g,"
        "cast(10 as bigint) product_length_cm,"
        "cast(10 as bigint) product_height_cm,"
        "cast(10 as bigint) product_width_cm"
    ),
    'orders': (
        "select 'o1' order_id,'c1' customer_id,'delivered' order_status,"
        "timestamp_ntz'2018-01-01 12:00:00' order_purchase_timestamp,"
        "timestamp_ntz'2018-01-01 14:00:00' order_approved_at,"
        "timestamp_ntz'2018-01-02 12:00:00' order_delivered_carrier_date,"
        "timestamp_ntz'2018-01-05 12:00:00' order_delivered_customer_date,"
        "timestamp_ntz'2018-01-04 12:00:00' order_estimated_delivery_date"
    ),
    'order_items': (
        "select 'o1' order_id,cast(1 as bigint) order_item_id,"
        "'p1' product_id,'s1' seller_id,"
        "timestamp_ntz'2018-01-02 12:00:00' shipping_limit_date,"
        "cast(100.00 as decimal(12,2)) price,"
        "cast(10.00 as decimal(12,2)) freight_value"
    ),
    'order_payments': (
        "select 'o1' order_id,cast(1 as bigint) payment_sequential,"
        "'credit_card' payment_type,"
        "cast(1 as bigint) payment_installments,"
        "cast(110.00 as decimal(12,2)) payment_value"
    ),
    'order_reviews': (
        "select 'r1' review_id,'o1' order_id,"
        "cast(4 as bigint) review_score,"
        "cast(null as string) review_comment_title,"
        "'good' review_comment_message,"
        "timestamp_ntz'2018-01-06 12:00:00' review_creation_date,"
        "cast(null as timestamp_ntz) review_answer_timestamp"
    ),
}

connection = hive.connect(
    host=os.environ['SPARK_THRIFT_HOST'],
    port=10000,
    username='dbt',
    auth=None,
    database='spark_catalog`.`default',
)
batch = os.environ['FIXTURE_BATCH']
mode = os.environ.get('FIXTURE_MODE', 'FULL')
scn = int(os.environ.get('FIXTURE_SCN', '100' if mode == 'FULL' else '200'))

# Twenty business keys make one rejected row exactly the 5% boundary.
for n in ['orders', 'order_items', 'order_payments', 'order_reviews']:
    sql = queries[n]
    sql = sql.replace("'o1' order_id", "concat('o',cast(k.id as string)) order_id")
    if n == 'order_reviews':
        sql = sql.replace("'r1' review_id", "concat('r',cast(k.id as string)) review_id")
    queries[n] = sql + ' from range(1,21) k'

outputs = {}
try:
    with connection.cursor() as c:
        if mode == 'FULL':
            c.execute('CREATE NAMESPACE IF NOT EXISTS iceberg.bronze_olist')
        for name in TABLES:
            table = 'iceberg.bronze_olist.' + name
            changed = {
                'INCREMENTAL': {'order_items'},
                'NO_DELIVERED': {'orders'},
                'ZERO_VALUE': {'orders', 'order_items', 'order_payments'},
                'QUARANTINE': {'orders', 'order_items', 'order_payments', 'order_reviews'},
                'BAD_THRESHOLD': {'orders'},
                'DIM_CHANGE': {'products'},
                'EMPTY': set(),
            }.get(mode, set(TABLES))
            count = (
                (20 if name in ['orders', 'order_items', 'order_payments', 'order_reviews'] else 1)
                if name in changed
                else 0
            )
            if mode == 'FULL':
                sql = (
                    "CREATE TABLE "
                    + table
                    + " USING iceberg AS select q.*, '"
                    + batch
                    + "' _batch_id,cast(100 as decimal(20,0)) _source_scn,"
                    "current_timestamp() _ingested_at from ("
                    + queries[name]
                    + ") q"
                )
                c.execute(sql)
            elif mode == 'QUARANTINE' and name in changed:
                if name in ['orders', 'order_payments']:
                    col = 'order_status' if name == 'orders' else 'payment_type'
                    clean = 'shipped' if name == 'orders' else 'credit_card'
                    c.execute(
                        "UPDATE "
                        + table
                        + " SET "
                        + col
                        + "=CASE WHEN order_id='o1' THEN 'invalid' ELSE '"
                        + clean
                        + "' END,_batch_id='"
                        + batch
                        + "',_source_scn="
                        + str(scn)
                        + ",_ingested_at=current_timestamp()"
                    )
                    count = 40
                sql = queries[name].replace('range(1,21)', 'range(21,41)')
                if name == 'orders':
                    sql = sql.replace(
                        "'delivered' order_status",
                        "case when k.id=21 then 'invalid' else 'delivered' end order_status",
                    )
                c.execute(
                    "INSERT INTO "
                    + table
                    + " select q.*, '"
                    + batch
                    + "',cast("
                    + str(scn)
                    + " as decimal(20,0)),current_timestamp() from ("
                    + sql
                    + ") q"
                )
            elif mode == 'BAD_THRESHOLD' and name == 'orders':
                count = 1
                c.execute(
                    "UPDATE "
                    + table
                    + " SET order_status='invalid',_batch_id='"
                    + batch
                    + "',_source_scn="
                    + str(scn)
                    + ",_ingested_at=current_timestamp() WHERE order_id='o2'"
                )
            elif mode == 'DIM_CHANGE' and name == 'products':
                c.execute(
                    "UPDATE "
                    + table
                    + " SET product_weight_g=101,_batch_id='"
                    + batch
                    + "',_source_scn="
                    + str(scn)
                    + ",_ingested_at=current_timestamp()"
                )
            elif name in changed:
                value = (
                    "order_status='canceled'"
                    if mode == 'NO_DELIVERED'
                    else "order_status='delivered'"
                    if name == 'orders'
                    else 'price=cast(0 as decimal(12,2)),freight_value=cast(0 as decimal(12,2))'
                    if name == 'order_items' and mode == 'ZERO_VALUE'
                    else 'payment_value=cast(0 as decimal(12,2))'
                    if name == 'order_payments'
                    else 'price=cast(120 as decimal(12,2))'
                )
                c.execute(
                    "UPDATE "
                    + table
                    + " SET "
                    + value
                    + ",_batch_id='"
                    + batch
                    + "',_source_scn="
                    + str(scn)
                    + ",_ingested_at=current_timestamp()"
                )
            c.execute(
                "SELECT cast(snapshot_id as string) FROM " + table + ".refs WHERE name='main'"
            )
            snapshot = c.fetchall()[0][0]
            c.execute('SELECT count(*) FROM ' + table)
            total = int(c.fetchall()[0][0])
            outputs[name] = {
                'target_table': table,
                'snapshot_id': str(snapshot),
                'source_count': count,
                'captured_count': count,
                'target_count': total,
                'result_kind': 'DATA',
            }
    print('FIXTURE_RESULT ' + json.dumps(outputs), flush=True)
finally:
    connection.close()
