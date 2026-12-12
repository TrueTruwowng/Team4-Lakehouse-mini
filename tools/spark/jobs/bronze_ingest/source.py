"""Oracle identity/schema validation and AS OF SCN reads."""
import re

from .contract import TABLES, IngestError, checked_scn, source_sql
from .jdbc import Jdbc

MARKER_DDL = """BEGIN
 EXECUTE IMMEDIATE 'CREATE TABLE OLIST.INGEST_SOURCE_INSTANCE (
   singleton_id NUMBER(1) PRIMARY KEY CHECK (singleton_id=1),
   source_instance_id VARCHAR2(32 CHAR) NOT NULL,
   created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL)';
 EXCEPTION WHEN OTHERS THEN IF SQLCODE <> -955 THEN RAISE; END IF;
END;"""


class Source(Jdbc):
    def __init__(self, spark, config):
        super().__init__(spark, config['url'], config['user'], config['password'], 'oracle')
        self.spark = spark
        self.config = config

    def initialize_marker(self):
        self.execute(MARKER_DDL)
        self.execute(
            """INSERT INTO OLIST.INGEST_SOURCE_INSTANCE(singleton_id,source_instance_id)
            SELECT 1,LOWER(RAWTOHEX(SYS_GUID())) FROM dual
            WHERE NOT EXISTS (SELECT 1 FROM OLIST.INGEST_SOURCE_INSTANCE)"""
        )
        return self.identity()

    def identity(self):
        env = self.query(
            """SELECT SYS_CONTEXT('USERENV','CON_NAME') AS pdb,
            SYS_CONTEXT('USERENV','SESSION_USER') AS username FROM dual"""
        )[0]
        if env['pdb'] != 'FREEPDB1' or env['username'] != 'OLIST':
            raise IngestError('WRONG_SOURCE', 'Job phải dùng user OLIST tại FREEPDB1.')
        try:
            rows = self.query(
                'SELECT singleton_id,source_instance_id FROM OLIST.INGEST_SOURCE_INSTANCE'
            )
        except Exception:
            raise IngestError(
                'SOURCE_NOT_INITIALIZED',
                'Chưa đọc được marker nguồn; chạy bootstrap và kiểm tra quyền.',
            ) from None
        if (
            len(rows) != 1
            or int(rows[0]['singleton_id']) != 1
            or not re.fullmatch('[0-9a-f]{32}', rows[0]['source_instance_id'])
        ):
            raise IngestError(
                'SOURCE_MARKER_INVALID',
                'Marker nguồn không hợp lệ; cần quản trị nguồn kiểm tra.',
            )
        return {
            'source_instance_id': rows[0]['source_instance_id'],
            'source_pdb': env['pdb'],
            'source_schema': env['username'],
        }

    def scn(self):
        return checked_scn(
            self.query('SELECT SYS.DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER AS scn FROM dual')[0][
                'scn'
            ]
        )

    def validate_contract(self):
        # Strict v1 checker retained for its original diagnostic lab.
        return self.resolve_schema(TABLES, allow_additions=False)

    def resolve_schema(self, tables, allow_additions=True):
        from .schema import resolve_columns

        result = []
        physical_to_logical = {t.source_table: t.name for t in tables}
        for table in tables:
            rows = self.query(
                """SELECT column_name,data_type,char_length,char_used,
                data_precision,data_scale,nullable FROM all_tab_columns
                WHERE owner='OLIST' AND table_name=? ORDER BY column_id""",
                (table.source_table,),
            )
            resolved = resolve_columns(table, rows, allow_additions)
            pk = self.query(
                """SELECT cc.column_name FROM all_constraints c JOIN all_cons_columns cc
                ON (c.owner=cc.owner AND c.constraint_name=cc.constraint_name)
                WHERE c.owner='OLIST' AND c.table_name=? AND c.constraint_type='P'
                AND c.status='ENABLED' AND c.validated='VALIDATED' ORDER BY cc.position""",
                (table.source_table,),
            )
            if tuple(r['column_name'].lower() for r in pk) != table.pk:
                raise IngestError('SCHEMA_DRIFT', f'Khóa chính nguồn lệch hợp đồng: {table.name}.')
            fks = self.query(
                """SELECT cc.column_name,p.table_name AS parent_table,pc.column_name AS parent_column,
                    p.owner AS parent_owner FROM all_constraints c JOIN all_cons_columns cc
                  ON c.owner=cc.owner AND c.constraint_name=cc.constraint_name
                JOIN all_constraints p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name
                JOIN all_cons_columns pc ON pc.owner=p.owner AND pc.constraint_name=p.constraint_name AND pc.position=cc.position
                WHERE c.owner='OLIST' AND c.table_name=? AND c.constraint_type='R'
                  AND c.status='ENABLED' AND c.validated='VALIDATED'""",
                (table.source_table,),
            )
            actual_fk = {
                (
                    r['column_name'].lower(),
                    physical_to_logical.get(r['parent_table'], r['parent_table'].lower()),
                    r['parent_column'].lower(),
                )
                for r in fks
                if r.get('parent_owner', 'OLIST') == 'OLIST'
            }
            if len(actual_fk) != len(fks) or actual_fk != set(table.fks):
                raise IngestError('SCHEMA_DRIFT', f'Khóa ngoại nguồn lệch hợp đồng: {table.name}.')
            result.append(resolved)
        return tuple(result)

    def count(self, table, scn):
        sql = f'SELECT COUNT(*) AS n FROM OLIST.{table.source_table} AS OF SCN {checked_scn(scn)}'
        return int(self.query(sql)[0]['n'])

    def read(self, table, scn):
        from pyspark.sql import functions as F

        custom = ', '.join(c.name + ' ' + c.spark for c in table.columns)
        frame = (
            self.spark.read.format('jdbc')
            .option('url', self.config['url'])
            .option('driver', 'oracle.jdbc.OracleDriver')
            .option('user', self.config['user'])
            .option('password', self.config['password'])
            .option('query', source_sql(table, scn))
            .option('fetchsize', '1000')
            .option('queryTimeout', '120')
            .option('oracle.net.CONNECT_TIMEOUT', '10000')
            .option('oracle.jdbc.ReadTimeout', '120000')
            .option('preferTimestampNTZ', 'true')
            .option('customSchema', custom)
            .load()
        )
        return frame.select(*[F.col(c.name.upper()).alias(c.name) for c in table.columns])
