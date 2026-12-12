"""Opt-in integration checks; all fixture ledger writes are rolled back."""
from datetime import datetime
from decimal import Decimal
import uuid
import time

from .contract import CONTRACT_VERSION, EXPECTED_TABLES, LOCK_ID, IngestError
from .jdbc import Jdbc
from .sink import overwrite_state, current_snapshot, with_metadata


def demand(condition, message):
    if not condition:
        raise IngestError('RUNTIME_CHECK_FAILED', message)


def verify_control(spark, control, config):
    control.acquire()
    control.require_clear()
    other = Jdbc(spark, config['url'], config['user'], config['password'], 'postgres')
    passed = []
    batch = str(uuid.uuid4())
    run = str(uuid.uuid4())

    class RollbackFixture(Exception):
        pass

    try:
        locked = other.query('SELECT pg_try_advisory_lock(?) AS acquired', (LOCK_ID,))[0][
            'acquired'
        ]
        demand(not locked, 'Khóa không chặn kết nối thứ hai.')
        passed.append('exclusive_session_lock')

        def rejected(sql, params=()):
            control.execute('SAVEPOINT expected_failure')
            try:
                (
                    control.query(sql, params)
                    if sql.lstrip().upper().startswith('SELECT')
                    else control.execute(sql, params)
                )
            except Exception:
                control.execute('ROLLBACK TO SAVEPOINT expected_failure')
                control.execute('RELEASE SAVEPOINT expected_failure')
                return
            raise IngestError(
                'RUNTIME_CHECK_FAILED',
                'Một ràng buộc bắt buộc không từ chối fixture lỗi.',
            )

        try:
            with control.transaction():
                names = "ARRAY[" + ','.join("'" + n + "'" for n in EXPECTED_TABLES) + "]::text[]"
                from .schema import profile_tables, snapshot_for, schema_hash

                schema = snapshot_for(profile_tables())
                control.execute(
                    f"""INSERT INTO ingestion_batches(batch_id,source_instance_id,source_pdb,
                    source_schema,source_scn,contract_version,expected_tables,status,
                    input_snapshots,schema_snapshot,schema_hash)
                    VALUES (?::uuid,?,'FREEPDB1','OLIST',1,?,{names},'RUNNING',?::jsonb,?::jsonb,?)""",
                    (
                        batch,
                        '0' * 32,
                        CONTRACT_VERSION,
                        {name: None for name in EXPECTED_TABLES},
                        schema,
                        schema_hash(schema),
                    ),
                )
                control.execute(
                    """INSERT INTO ingestion_runs(run_id,batch_id,status,owner,spark_application_id)
                    VALUES (?::uuid,?::uuid,'RUNNING','{}'::jsonb,'rollback-fixture')""",
                    (run, batch),
                )
                checks = {
                    k: True
                    for k in (
                        'payload_equal',
                        'required_valid',
                        'pk_valid',
                        'metadata_valid',
                        'relations_valid',
                    )
                }
                checks['expected_state_count'] = 0
                checks.update(target_count=0)
                insert = """INSERT INTO ingestion_run_tables(run_id,batch_id,table_name,target_table,status,
                    result_kind,source_count,captured_count,target_count,checks)
                    VALUES (?::uuid,?::uuid,?,?,'VALIDATED','EMPTY',0,0,0,?::jsonb)"""
                rejected(
                    insert,
                    (run, batch, EXPECTED_TABLES[0], 'iceberg.bronze_olist.' + EXPECTED_TABLES[0], {}),
                )
                passed.append('missing_validation_flags_rejected')
                rejected(
                    insert,
                    (
                        run,
                        str(uuid.uuid4()),
                        EXPECTED_TABLES[0],
                        'iceberg.bronze_olist.' + EXPECTED_TABLES[0],
                        checks,
                    ),
                )
                passed.append('cross_batch_reference_rejected')
                for name in EXPECTED_TABLES[:-1]:
                    control.execute(
                        insert,
                        (run, batch, name, 'iceberg.bronze_olist.' + name, checks),
                    )
                rejected('SELECT publish_ingestion(?::uuid,?::uuid)', (batch, run))
                demand(
                    control.query(
                        'SELECT COUNT(*) AS n FROM ingestion_batch_tables WHERE batch_id=?::uuid',
                        (batch,),
                    )[0]['n']
                    == 0,
                    'Công bố thiếu bảng để lại đầu ra được chấp nhận.',
                )
                passed.append('incomplete_publication_rolled_back')
                name = EXPECTED_TABLES[-1]
                control.execute(
                    insert,
                    (run, batch, name, 'iceberg.bronze_olist.' + name, checks),
                )
                demand(
                    control.query('SELECT publish_ingestion(?::uuid,?::uuid) AS ok', (batch, run))[0][
                        'ok'
                    ],
                    'Không công bố được đủ 8 đầu ra EMPTY.',
                )
                demand(
                    control.batch(batch)['status'] == 'SUCCEEDED',
                    'Trạng thái batch chưa thành công.',
                )
                demand(
                    control.query(
                        'SELECT COUNT(*) AS n FROM accepted_ingestion_outputs WHERE batch_id=?::uuid',
                        (batch,),
                    )[0]['n']
                    == 8,
                    'Bộ công bố không đủ 8 bảng.',
                )
                demand(
                    other.query(
                        'SELECT COUNT(*) AS n FROM ingestion_batches WHERE batch_id=?::uuid',
                        (batch,),
                    )[0]['n']
                    == 0,
                    'Kết nối khác nhìn thấy transaction chưa commit.',
                )
                passed.append('atomic_complete_publication')
                rejected('UPDATE ingestion_batches SET source_scn=2 WHERE batch_id=?::uuid', (batch,))
                passed.append('frozen_batch_identity')
                rejected(
                    "UPDATE ingestion_run_tables SET checks='{}'::jsonb WHERE run_id=?::uuid",
                    (run,),
                )
                passed.append('published_result_immutable')
                raise RollbackFixture()
        except RollbackFixture:
            pass
        demand(
            control.query(
                'SELECT COUNT(*) AS n FROM ingestion_batches WHERE batch_id=?::uuid',
                (batch,),
            )[0]['n']
            == 0,
            'Fixture ledger không được rollback.',
        )
        backend = control.query('SELECT pg_backend_pid() AS pid')[0]['pid']
        other.query('SELECT pg_terminate_backend(?::int) AS terminated', (backend,))
        lost = False
        try:
            control.guard()
        except IngestError as exc:
            lost = exc.code == 'LOCK_LOST'
        demand(lost and control.lost.is_set(), 'Mất kết nối giữ khóa chưa chặn xử lý.')
        passed.append('lost_lock_session_fails_closed')
        return {'checks': passed, 'fixture_rows_persisted': 0}
    finally:
        other.close()


def probe(spark, source, control):
    from pyspark.sql import functions as F

    identity = source.identity()
    source.validate_contract()
    query = r"""SELECT CAST('00123' AS VARCHAR2(5)) AS ZIP_CODE,
      CAST(12345.67 AS NUMBER(12,2)) AS AMOUNT,
      CAST(3000000000 AS NUMBER(10)) AS LARGE_INTEGER,
      TIMESTAMP '2017-12-31 23:59:59.123456' AS BUSINESS_TIME,
      UNISTR('\0110\1ED3ng') AS NOTE,CAST(NULL AS VARCHAR2(10)) AS OPTIONAL_VALUE FROM dual"""
    cfg = source.config
    data = (
        spark.read.format('jdbc')
        .option('url', cfg['url'])
        .option('driver', 'oracle.jdbc.OracleDriver')
        .option('user', cfg['user'])
        .option('password', cfg['password'])
        .option('query', query)
        .option('preferTimestampNTZ', 'true')
        .option(
            'customSchema',
            'ZIP_CODE string, AMOUNT decimal(12,2), LARGE_INTEGER bigint, '
            'BUSINESS_TIME timestamp_ntz, NOTE string, OPTIONAL_VALUE string',
        )
        .load()
    )
    data = data.select(*[F.col(c).alias(c.lower()) for c in data.columns])
    row = data.first()
    demand(
        row.zip_code == '00123'
        and row.amount == Decimal('12345.67')
        and row.large_integer == 3000000000
        and row.business_time == datetime(2017, 12, 31, 23, 59, 59, 123456)
        and row.note == 'Đồng'
        and row.optional_value is None,
        'Mapping JDBC không bảo toàn fixture Oracle.',
    )
    demand(
        data.schema['business_time'].dataType.simpleString() == 'timestamp_ntz',
        'JDBC không trả timestamp_ntz.',
    )
    spark.sql('CREATE NAMESPACE IF NOT EXISTS iceberg.bronze_ingest_lab')
    suffix = uuid.uuid4().hex
    target = 'iceberg.bronze_ingest_lab.probe_' + suffix
    empty_target = 'iceberg.bronze_ingest_lab.empty_' + suffix
    columns = (
        'zip_code STRING,amount DECIMAL(12,2),large_integer BIGINT,'
        'business_time TIMESTAMP_NTZ,note STRING,optional_value STRING'
    )
    for name in (target, empty_target):
        spark.sql(
            f"""CREATE TABLE {name} ({columns},_batch_id STRING NOT NULL,
            _source_scn DECIMAL(20,0) NOT NULL,_ingested_at TIMESTAMP NOT NULL)
            USING iceberg TBLPROPERTIES ('format-version'='2')"""
        )
    a, b, run = (str(uuid.uuid4()) for _ in range(3))
    scn = source.scn()
    x = with_metadata(data, a, scn)
    y = with_metadata(data, b, scn)
    y.writeTo(target).append()
    old_snapshot = current_snapshot(spark, target)
    for _ in range(2):
        overwrite_state(spark, target, x, a, run, scn, identity['source_instance_id'], control.guard)
        demand(spark.table(target).count() == 1, 'Retry Full nhân đôi trạng thái.')
        demand(
            spark.table(target).where(F.col('_batch_id') == b).count() == 0,
            'Full còn giữ hàng live cũ.',
        )
    written = current_snapshot(spark, target)
    roundtrip = (
        spark.read.format('iceberg')
        .option('snapshot-id', str(written))
        .load(target)
        .where(F.col('_batch_id') == a)
        .select(*data.columns)
    )
    demand(
        data.exceptAll(roundtrip).count() == 0 and roundtrip.exceptAll(data).count() == 0,
        'Round-trip Iceberg làm đổi payload Oracle.',
    )
    empty = with_metadata(data.limit(0), a, scn)
    snapshot = overwrite_state(
        spark,
        target,
        empty,
        a,
        run,
        scn,
        identity['source_instance_id'],
        control.guard,
    )
    demand(spark.table(target).count() == 0, 'Full rỗng không thay hết trạng thái live.')
    archived = spark.read.format('iceberg').option('snapshot-id', str(old_snapshot)).load(target)
    demand(
        archived.where(F.col('_batch_id') == b).count() == 1,
        'Không còn đọc được snapshot trước Full.',
    )
    first_empty = overwrite_state(
        spark,
        empty_target,
        empty,
        a,
        run,
        scn,
        identity['source_instance_id'],
        control.guard,
    )
    demand(spark.table(empty_target).count() == 0, 'Đầu ra rỗng đầu tiên có dữ liệu.')
    from .contract import TABLES

    translation = TABLES[0]
    at_scn = source.read(translation, scn).count()
    demand(at_scn == source.count(translation, scn), 'Spark JDBC tại SCN lệch số dòng Oracle.')
    cast_failed = False
    try:
        spark.sql("SELECT CAST('fixture_invalid_integer' AS BIGINT)").collect()
    except Exception:
        cast_failed = True
    demand(cast_failed, 'Chuyển kiểu lỗi bị biến thành NULL.')
    return {
        'checks': [
            'oracle_jdbc_types',
            'iceberg_roundtrip',
            'full_state_overwrite_idempotent',
            'previous_snapshot_preserved',
            'overwrite_to_empty',
            'first_empty',
            'spark_as_of_scn',
            'strict_cast',
        ],
        'fixture_tables': [target, empty_target],
        'source_scn': scn,
        'source_rows_checked': at_scn,
        'roundtrip_snapshot_id': written,
        'empty_snapshot_id': snapshot,
        'first_empty_snapshot_id': first_empty,
        'note': 'Fixture được giữ để xem bằng chứng; không tự dọn snapshot/bảng.',
    }


def verify_source(spark, source, control):
    """INSERT/UPDATE only on a new, isolated fixture table; keep it as evidence."""
    from .contract import checked_scn, unavailable_snapshot

    identity = source.identity()
    target = 'OLIST.INGEST_TX_LAB_' + uuid.uuid4().hex[:12].upper()
    control.guard()
    source.execute(
        f'CREATE TABLE {target} (id NUMBER(10) PRIMARY KEY,status VARCHAR2(20),amount NUMBER(12,2))'
        ' SEGMENT CREATION IMMEDIATE'
    )
    with source.transaction():
        source.execute(f"INSERT INTO {target} VALUES (1,'OLD',10.50)")
        source.execute(f"INSERT INTO {target} VALUES (2,'OLD',20.00)")
    cfg = source.config
    reader = Jdbc(spark, cfg['url'], cfg['user'], cfg['password'], 'oracle')
    initial = [(1, 'OLD', Decimal('10.50')), (2, 'OLD', Decimal('20.00'))]
    changed = [
        (1, 'UPDATED', Decimal('11.50')),
        (2, 'OLD', Decimal('20.00')),
        (3, 'CREATED', Decimal('30.00')),
    ]

    def rows(client, scn=None):
        at = '' if scn is None else f' AS OF SCN {checked_scn(scn)}'
        data = client.query(f'SELECT id,status,amount FROM {target}{at} ORDER BY id')
        return [(int(r['id']), r['status'], r['amount']) for r in data]

    try:
        # Wait until a new DDL fixture is flashback-readable before freezing its test SCN.
        # This is fixture preparation, never a replacement SCN for an ingestion batch.
        deadline = time.monotonic() + 30
        while True:
            before = source.scn()
            try:
                demand(rows(reader, before) == initial, 'Baseline fixture chưa khớp.')
                break
            except Exception as exc:
                if 'ORA-01466' not in str(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        with source.transaction():
            source.execute(f"UPDATE {target} SET status='UPDATED',amount=amount+1 WHERE id=1")
            source.execute(f"INSERT INTO {target} VALUES (3,'CREATED',30.00)")
            demand(rows(source) == changed, 'Writer không thấy thay đổi trong transaction fixture.')
            demand(rows(reader) == initial, 'Reader thấy dữ liệu chưa commit của writer.')
        after = source.scn()
        demand(rows(reader, before) == initial, 'Flashback trước commit sai giá trị.')
        demand(rows(reader, after) == changed, 'Flashback sau commit sai giá trị.')
        for scn, expected in ((before, initial), (after, changed)):
            query = f'SELECT id,status,amount FROM {target} AS OF SCN {checked_scn(scn)}'
            data = (
                spark.read.format('jdbc')
                .option('url', cfg['url'])
                .option('driver', 'oracle.jdbc.OracleDriver')
                .option('user', cfg['user'])
                .option('password', cfg['password'])
                .option('query', query)
                .option('customSchema', 'ID bigint,STATUS string,AMOUNT decimal(12,2)')
                .load()
            )
            actual = [tuple(r) for r in data.orderBy('ID').collect()]
            demand(actual == expected, 'Spark JDBC không giữ đúng snapshot trước/sau transaction.')
        invalid_classified = False
        try:
            rows(reader, 1)
        except Exception as exc:
            invalid_classified = unavailable_snapshot(exc)
        demand(invalid_classified, 'Lỗi SCN không đọc được chưa được phân loại đúng.')
        control.guard()
        return {
            'checks': [
                'separate_reader_hides_uncommitted',
                'atomic_insert_update_commit',
                'oracle_before_after_scn',
                'spark_before_after_scn',
                'unavailable_scn_classified',
            ],
            'fixture_table': target,
            'before_scn': before,
            'after_scn': after,
            'before_rows': 2,
            'after_rows': 3,
            'source_instance_id': identity['source_instance_id'],
        }
    finally:
        reader.close()


def verify_schema(spark, source, control, ingest_fn):
    """Real Oracle dictionary fixtures and one failed, unpublished ledger batch.

    Logical Olist names are mapped to new empty fixtures only inside this test.
    The normal schema validator and ingestion coordinator run unchanged.
    """
    import hashlib
    import json
    import re
    from types import SimpleNamespace
    from .contract import TABLES, IngestError, safe_error
    from .source import Source

    control.acquire()
    control.require_clear()
    source.validate_contract()
    identity = source.identity()
    prefix = 'INGEST_SD_' + uuid.uuid4().hex[:10].upper()
    names = {table.name: f'{prefix}_{i:02d}' for i, table in enumerate(TABLES, 1)}
    reverse = {physical: logical.upper() for logical, physical in names.items()}

    def source_fingerprint():
        metadata = {}
        for table in TABLES:
            metadata[table.name] = {
                'columns': source.query(
                    """SELECT column_name,data_type,char_length,char_used,
                    data_precision,data_scale,nullable,column_id FROM all_tab_columns
                    WHERE owner='OLIST' AND table_name=? ORDER BY column_id""",
                    (table.name.upper(),),
                ),
                'constraints': source.query(
                    """SELECT constraint_name,constraint_type,status,validated,
                    r_owner,r_constraint_name FROM all_constraints
                    WHERE owner='OLIST' AND table_name=? ORDER BY constraint_name""",
                    (table.name.upper(),),
                ),
            }
        raw = json.dumps(metadata, sort_keys=True, default=str).encode('utf-8')
        return hashlib.sha256(raw).hexdigest()

    def accepted():
        return control.query(
            """SELECT batch_id::text,table_name,run_id::text,snapshot_id
            FROM accepted_ingestion_outputs ORDER BY batch_id,table_name"""
        )

    before_source = source_fingerprint()
    before_accepted = accepted()
    for table in TABLES:
        control.guard()
        columns = []
        for column in table.columns:
            if column.oracle == 'VARCHAR2':
                kind = f'VARCHAR2({column.length} CHAR)'
            elif column.oracle == 'NUMBER':
                kind = f'NUMBER({column.precision},{column.scale})'
            else:
                kind = column.oracle
            columns.append(column.name.upper() + ' ' + kind + (' NOT NULL' if column.required else ''))
        columns.append('PRIMARY KEY (' + ','.join(table.pk) + ')')
        for child, parent, parent_column in table.fks:
            columns.append(
                f'FOREIGN KEY ({child}) REFERENCES OLIST.{names[parent]} ({parent_column})'
            )
        source.execute(f'CREATE TABLE OLIST.{names[table.name]} (' + ', '.join(columns) + ')')

    calls = {'count': 0, 'read': 0}

    class FixtureSource:
        # Only dictionary lookups are redirected; payload reads are forbidden.
        validate_contract = Source.validate_contract
        resolve_schema = Source.resolve_schema

        def identity(self):
            return source.identity()

        def scn(self):
            return source.scn()

        def query(self, sql, params=()):
            if params and str(params[0]).lower() in names:
                params = (names[str(params[0]).lower()], *params[1:])
            rows = source.query(sql, params)
            for row in rows:
                if 'parent_table' in row:
                    row['parent_table'] = reverse.get(row['parent_table'], row['parent_table'])
            return rows

        def count(self, *args):
            calls['count'] += 1
            raise IngestError(
                'SCHEMA_TEST_READ_REACHED',
                'Schema drift phải dừng trước khi đếm dữ liệu.',
            )

        def read(self, *args):
            calls['read'] += 1
            raise IngestError(
                'SCHEMA_TEST_READ_REACHED',
                'Schema drift phải dừng trước khi đọc dữ liệu.',
            )

    fixture = FixtureSource()
    fixture.validate_contract()
    results = [{'case': 'matching_eight_table_contract', 'result': 'PASSED'}]

    def alter(logical, clause):
        physical = names[logical]
        demand(
            bool(re.fullmatch(r'INGEST_SD_[0-9A-F]{10}_[0-9]{2}', physical)),
            'Fixture target ngoài phạm vi lab.',
        )
        control.guard()
        source.execute(f'ALTER TABLE OLIST.{physical} ' + clause)

    # Use the actual coordinator and PostgreSQL register/fail paths once.
    # The preflight must reject before Oracle payload reads or Iceberg writes.
    first = TABLES[0].name
    alter(first, 'ADD (LAB_EXTRA NUMBER(10))')
    ctx = {}
    caught = None
    try:
        try:
            ingest_fn(spark, fixture, control, SimpleNamespace(mode='new', strict_schema=True), ctx)
        except Exception as exc:
            caught = exc
            if ctx.get('run_id'):
                control.fail(
                    ctx['batch_id'],
                    ctx['run_id'],
                    safe_error(exc),
                    recovery=bool(ctx.get('ambiguous')),
                )
        demand(
            isinstance(caught, IngestError) and caught.code == 'SCHEMA_DRIFT',
            'Thêm cột không bị SCHEMA_DRIFT chặn trong coordinator.',
        )
        demand(bool(ctx.get('run_id')), 'Không có run kiểm chứng được đăng ký.')
        batch = control.batch(ctx['batch_id'])
        run = control.query(
            'SELECT status,recovery_required,error FROM ingestion_runs WHERE run_id=?::uuid',
            (ctx['run_id'],),
        )[0]
        tables = control.query(
            """SELECT table_name,status,source_count,target_count,snapshot_id
            FROM ingestion_run_tables WHERE run_id=?::uuid ORDER BY table_name""",
            (ctx['run_id'],),
        )
        published = control.query(
            'SELECT COUNT(*) AS n FROM ingestion_batch_tables WHERE batch_id=?::uuid',
            (ctx['batch_id'],),
        )[0]['n']
        demand(
            batch['status'] == 'FAILED'
            and run['status'] == 'FAILED'
            and not run['recovery_required'],
            'Schema drift không kết thúc batch/run rõ ràng.',
        )
        demand(
            len(tables) == len(TABLES)
            and all(
                t['status'] == 'PENDING'
                and t['source_count'] is None
                and t['target_count'] is None
                and t['snapshot_id'] is None
                for t in tables
            ),
            'Đã xử lý dữ liệu trước cổng kiểm tra schema.',
        )
        demand(
            published == 0 and calls == {'count': 0, 'read': 0},
            'Schema drift để lại dữ liệu đã công bố/đọc payload.',
        )
        results.append(
            {'case': 'added_column_coordinator', 'result': 'REJECTED', 'error': safe_error(caught)}
        )
    finally:
        alter(first, 'DROP COLUMN LAB_EXTRA')
    fixture.validate_contract()

    def rejected(case, logical, change, restore):
        alter(logical, change)
        caught = None
        try:
            try:
                fixture.validate_contract()
            except IngestError as exc:
                caught = exc
            demand(
                caught is not None and caught.code == 'SCHEMA_DRIFT',
                f'Không từ chối schema drift: {case}.',
            )
            results.append({'case': case, 'result': 'REJECTED', 'error': safe_error(caught)})
        finally:
            alter(logical, restore)
        fixture.validate_contract()

    rejected(
        'removed_column',
        first,
        'DROP COLUMN product_category_name_english',
        'ADD (product_category_name_english VARCHAR2(100 CHAR))',
    )
    rejected(
        'changed_column_type',
        first,
        'MODIFY (product_category_name_english NUMBER(10))',
        'MODIFY (product_category_name_english VARCHAR2(100 CHAR))',
    )
    rejected(
        'changed_character_length',
        first,
        'MODIFY (product_category_name_english VARCHAR2(120 CHAR))',
        'MODIFY (product_category_name_english VARCHAR2(100 CHAR))',
    )
    rejected(
        'changed_nullability',
        first,
        'MODIFY (product_category_name_english NOT NULL)',
        'MODIFY (product_category_name_english NULL)',
    )
    rejected(
        'renamed_column',
        first,
        'RENAME COLUMN product_category_name_english TO category_english_lab',
        'RENAME COLUMN category_english_lab TO product_category_name_english',
    )
    rejected(
        'changed_timestamp_precision',
        'orders',
        'MODIFY (order_approved_at TIMESTAMP(3))',
        'MODIFY (order_approved_at TIMESTAMP(6))',
    )
    rejected(
        'disabled_composite_primary_key',
        'order_reviews',
        'DISABLE PRIMARY KEY',
        'ENABLE PRIMARY KEY',
    )
    foreign_keys = source.query(
        """SELECT constraint_name FROM all_constraints
        WHERE owner='OLIST' AND table_name=? AND constraint_type='R'""",
        (names['orders'],),
    )
    demand(len(foreign_keys) == 1, 'Fixture orders cần đúng một FK.')
    fk = foreign_keys[0]['constraint_name']
    demand(bool(re.fullmatch('[A-Z][A-Z0-9_]*', fk)), 'Tên constraint fixture không hợp lệ.')
    rejected(
        'disabled_foreign_key',
        'orders',
        f'DISABLE CONSTRAINT {fk}',
        f'ENABLE CONSTRAINT {fk}',
    )

    source.validate_contract()
    after_source = source_fingerprint()
    after_accepted = accepted()
    demand(before_source == after_source, 'Schema nghiệp vụ thay đổi trong phép thử.')
    demand(before_accepted == after_accepted, 'Bộ đầu ra đã công bố thay đổi trong phép thử.')
    demand(source.identity() == identity, 'Nguồn thay đổi trong phép thử.')
    return {
        'checks': results,
        'batch_id': ctx['batch_id'],
        'run_id': ctx['run_id'],
        'source_scn': int(batch['source_scn']),
        'batch_status': batch['status'],
        'run_status': run['status'],
        'error': run['error'],
        'run_tables': tables,
        'fixture_tables': names,
        'source_schema_fingerprint_before': before_source,
        'source_schema_fingerprint_after': after_source,
        'accepted_outputs_before': len(before_accepted),
        'accepted_outputs_after': len(after_accepted),
        'accepted_references_unchanged': before_accepted == after_accepted,
        'published_test_outputs': int(published),
        'payload_read_calls': calls,
        'note': (
            'Dùng validator/coordinator/sổ thật; chỉ ánh xạ metadata sang fixture trống. '
            'Một batch FAILED có chủ đích được giữ; không ghi Iceberg. Fixture đã phục hồi schema và được giữ.'
        ),
    }
