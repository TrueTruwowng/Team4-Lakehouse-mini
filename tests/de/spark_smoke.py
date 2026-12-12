"""Engine smoke (Section 6.3):
1. Iceberg WAP isolated candidate & pinned Bronze reads.
2. Quarantine table (write.wap.enabled=false) written during a WAP session lands directly on main.
3. Gold WAP: DELETE + INSERT (append) on branch + reading upstream candidate via VERSION AS OF '<branch>'.
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master('local[2]')
    .appName('unified-wap-engine-smoke')
    .config('spark.sql.catalog.iceberg', 'org.apache.iceberg.spark.SparkCatalog')
    .config('spark.sql.catalog.iceberg.type', 'hadoop')
    .config('spark.sql.catalog.iceberg.io-impl', 'org.apache.iceberg.hadoop.HadoopFileIO')
    .config('spark.sql.defaultCatalog', 'iceberg')
    .config('spark.sql.catalog.iceberg.warehouse', '/tmp/de-wap-smoke-v5')
    .config(
        'spark.sql.extensions',
        'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
    )
    .config('spark.sql.shuffle.partitions', '2')
    .config('spark.sql.ansi.enabled', 'true')
    .getOrCreate()
)
spark.sparkContext.setLogLevel('ERROR')


def q(sql):
    return [tuple(row) for row in spark.sql(sql).collect()]


try:
    q('DROP NAMESPACE IF EXISTS iceberg.wap_smoke CASCADE')
    q('CREATE NAMESPACE iceberg.wap_smoke')

    # 1. Pinned Bronze read + isolated Silver candidate on WAP branch
    q("CREATE TABLE iceberg.wap_smoke.bronze USING iceberg AS SELECT 1 AS id, 'old' AS value")
    sid = str(q("SELECT snapshot_id FROM iceberg.wap_smoke.bronze.refs WHERE name='main'")[0][0])
    q("INSERT INTO iceberg.wap_smoke.bronze VALUES (2,'new')")
    q(
        "CREATE TABLE iceberg.wap_smoke.silver (id int,value string) USING iceberg"
        " TBLPROPERTIES ('write.wap.enabled'='true')"
    )
    q('ALTER TABLE iceberg.wap_smoke.silver CREATE BRANCH wap_test')

    # 2. Quarantine table (write.wap.enabled=false) written inside a WAP session goes straight to main!
    q(
        "CREATE TABLE iceberg.wap_smoke.rejected (run_id string, table_name string, record_pk string) USING iceberg"
        " TBLPROPERTIES ('write.wap.enabled'='false')"
    )
    q('SET spark.wap.branch=wap_test')
    q(
        'MERGE INTO iceberg.wap_smoke.silver t'
        ' USING (SELECT * FROM iceberg.wap_smoke.bronze VERSION AS OF '
        + sid
        + ') s ON t.id=s.id'
        ' WHEN MATCHED THEN UPDATE SET *'
        ' WHEN NOT MATCHED THEN INSERT *'
    )
    q("INSERT INTO iceberg.wap_smoke.rejected VALUES ('run1', 'orders', '{\"order_id\":\"bad1\"}')")
    assert q('SELECT * FROM iceberg.wap_smoke.silver') == [(1, 'old')]
    q('RESET spark.wap.branch')
    assert q('SELECT * FROM iceberg.wap_smoke.silver') == []
    # Quarantine row MUST be visible on main immediately even though silver wasn't published!
    assert q('SELECT run_id, table_name FROM iceberg.wap_smoke.rejected') == [('run1', 'orders')]
    print('PASS 1 & 2: isolated Silver WAP + quarantine straight to main', flush=True)

    q("CALL iceberg.system.fast_forward('wap_smoke.silver','main','wap_test')")
    assert q('SELECT * FROM iceberg.wap_smoke.silver') == [(1, 'old')]

    # 3. Gold WAP: append + DELETE on branch, downstream reads candidate via VERSION AS OF '<branch>'
    q(
        "CREATE TABLE iceberg.wap_smoke.gold_dim (id int, label string) USING iceberg"
        " TBLPROPERTIES ('write.wap.enabled'='true')"
    )
    q(
        "CREATE TABLE iceberg.wap_smoke.gold_mart (id int, label string) USING iceberg"
        " TBLPROPERTIES ('write.wap.enabled'='true')"
    )
    q("INSERT INTO iceberg.wap_smoke.gold_dim VALUES (1, 'v1')")
    q("INSERT INTO iceberg.wap_smoke.gold_mart VALUES (1, 'v1')")
    dim_base = str(q("SELECT snapshot_id FROM iceberg.wap_smoke.gold_dim.refs WHERE name='main'")[0][0])
    mart_base = str(q("SELECT snapshot_id FROM iceberg.wap_smoke.gold_mart.refs WHERE name='main'")[0][0])
    q(f'ALTER TABLE iceberg.wap_smoke.gold_dim CREATE BRANCH wap_gold AS OF VERSION {dim_base}')
    q(f'ALTER TABLE iceberg.wap_smoke.gold_mart CREATE BRANCH wap_gold AS OF VERSION {mart_base}')

    q('SET spark.wap.branch=wap_gold')
    q('DELETE FROM iceberg.wap_smoke.gold_dim')
    q("INSERT INTO iceberg.wap_smoke.gold_dim VALUES (1, 'v2'), (2, 'v2')")
    q('DELETE FROM iceberg.wap_smoke.gold_mart')
    q(
        "INSERT INTO iceberg.wap_smoke.gold_mart "
        "SELECT id, label FROM iceberg.wap_smoke.gold_dim VERSION AS OF 'wap_gold'"
    )
    q('RESET spark.wap.branch')
    # main MUST still have v1!
    assert q('SELECT * FROM iceberg.wap_smoke.gold_dim ORDER BY id') == [(1, 'v1')]
    assert q('SELECT * FROM iceberg.wap_smoke.gold_mart ORDER BY id') == [(1, 'v1')]
    # Branch candidate MUST have v2!
    assert q("SELECT * FROM iceberg.wap_smoke.gold_mart VERSION AS OF 'wap_gold' ORDER BY id") == [
        (1, 'v2'),
        (2, 'v2'),
    ]
    q("CALL iceberg.system.fast_forward('wap_smoke.gold_dim','main','wap_gold')")
    q("CALL iceberg.system.fast_forward('wap_smoke.gold_mart','main','wap_gold')")
    assert q('SELECT * FROM iceberg.wap_smoke.gold_mart ORDER BY id') == [(1, 'v2'), (2, 'v2')]
    print('PASS 3: Gold WAP DELETE+INSERT on branch + gold_candidate() read + fast_forward', flush=True)
finally:
    spark.stop()
