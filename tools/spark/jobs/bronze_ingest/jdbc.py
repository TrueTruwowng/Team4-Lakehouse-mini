"""Small prepared-statement JDBC adapter; uses the jars already in Spark."""
from contextlib import contextmanager
from decimal import Decimal
import json
import threading
import uuid


class Jdbc:
    def __init__(self, spark, url, user, password, kind):
        self.jvm = spark._jvm
        props = self.jvm.java.util.Properties()
        props.setProperty('user', user)
        props.setProperty('password', password)
        if kind == 'postgres':
            props.setProperty('connectTimeout', '10')
            props.setProperty('socketTimeout', '20')
            props.setProperty('tcpKeepAlive', 'true')
            props.setProperty('ApplicationName', 'olist_bronze')
            driver = self.jvm.org.postgresql.Driver()
            self.timeout = 15
        else:
            props.setProperty('oracle.net.CONNECT_TIMEOUT', '10000')
            props.setProperty('oracle.jdbc.ReadTimeout', '60000')
            driver = self.jvm.oracle.jdbc.OracleDriver()
            self.timeout = 60
        self.conn = driver.connect(url, props)
        self.conn.setAutoCommit(True)
        self.mutex = threading.RLock()

    def close(self):
        with self.mutex:
            self.conn.close()

    def _bind(self, statement, params):
        for i, value in enumerate(params, 1):
            if value is None:
                statement.setNull(i, self.jvm.java.sql.Types.NULL)
            elif isinstance(value, uuid.UUID):
                statement.setObject(i, self.jvm.java.util.UUID.fromString(str(value)))
            elif isinstance(value, bool):
                statement.setBoolean(i, value)
            elif isinstance(value, int) and -(2**63) <= value < 2**63:
                statement.setLong(i, value)
            elif isinstance(value, (int, Decimal)):
                statement.setBigDecimal(i, self.jvm.java.math.BigDecimal(str(value)))
            elif isinstance(value, (dict, list, tuple)):
                statement.setString(i, json.dumps(value, ensure_ascii=False, default=str))
            else:
                statement.setString(i, str(value))

    def query(self, sql, params=()):
        with self.mutex:
            statement = self.conn.prepareStatement(sql)
            try:
                statement.setQueryTimeout(self.timeout)
                self._bind(statement, params)
                rs = statement.executeQuery()
                try:
                    meta = rs.getMetaData()
                    rows = []
                    while rs.next():
                        row = {}
                        for i in range(1, meta.getColumnCount() + 1):
                            key = meta.getColumnLabel(i).lower()
                            value = rs.getString(i)
                            typ = meta.getColumnTypeName(i).lower()
                            if value is not None:
                                if typ in ('int8', 'int4', 'int2', 'bigint', 'integer', 'smallint'):
                                    value = int(value)
                                elif typ in ('numeric', 'decimal', 'number'):
                                    dec = Decimal(value)
                                    value = int(dec) if dec == dec.to_integral_value() else dec
                                elif typ in ('bool', 'boolean'):
                                    value = value in ('t', 'true', '1')
                                elif typ in ('json', 'jsonb'):
                                    value = json.loads(value)
                            row[key] = value
                        rows.append(row)
                    return rows
                finally:
                    rs.close()
            finally:
                statement.close()

    def execute(self, sql, params=()):
        with self.mutex:
            statement = self.conn.prepareStatement(sql)
            try:
                statement.setQueryTimeout(self.timeout)
                self._bind(statement, params)
                return statement.executeUpdate()
            finally:
                statement.close()

    @contextmanager
    def transaction(self):
        with self.mutex:
            self.conn.setAutoCommit(False)
            try:
                yield
                self.conn.commit()
            except BaseException:
                try:
                    self.conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self.conn.setAutoCommit(True)
