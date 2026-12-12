# dbt-spark gửi SQL qua Spark Thrift Server (spark-thrift-1:10000), ghi bảng Iceberg.
FROM python:3.11-slim

# Git phục vụ dbt debug và package được khai báo từ Git khi cần.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cố định core và adapter để cả nhóm dùng cùng phiên bản dbt.
RUN pip install --no-cache-dir \
    "dbt-core==1.12.7" \
    "dbt-spark[PyHive]==1.10.3" \
    && pip check

# Patch only these pinned versions; fail the build when the upstream layout changes.
# Keep one Thrift session per dbt thread/command; dev and wap commands stay isolated.
RUN python - <<'PY'
import ast
import inspect
from importlib.metadata import version
from pathlib import Path
from dbt.adapters.base.connections import BaseConnectionManager
from dbt.adapters.spark.connections import SparkConnectionManager, PyhiveConnectionWrapper

assert version("dbt-core") == "1.12.7"
assert version("dbt-spark") == "1.10.3"
assert SparkConnectionManager.release is BaseConnectionManager.release
path = Path(inspect.getsourcefile(SparkConnectionManager))
source = path.read_text()

release = """    def release(self) -> None:
        # A connection manager has fixed credentials/session parameters per command.
        # cleanup_all() still closes every retained session at command completion.
        with self.lock:
            connection = self.get_if_exists()
        if (connection is None
                or connection.credentials.method != SparkConnectionMethod.THRIFT
                or connection.state != ConnectionState.OPEN):
            return super().release()
        # Spark Thrift has no SQL transactions; SQLConnectionManager.begin() sets this flag.
        connection.transaction_open = False
        try:
            if connection.handle._cursor is not None:
                connection.handle._cursor.close()
                connection.handle._cursor = None
        except Exception:
            # Do not retain a broken session or mask the original operation error.
            try:
                self.close(connection)
            except Exception:
                logger.debug("Could not close failed Thrift session during release")
            self.clear_thread_connection()
            raise

"""
cursor = """    def cursor(self) -> \"PyhiveConnectionWrapper\":
        # Close the previous operation before replacing its only reference.
        if self._cursor is not None:
            self._cursor.close()
            self._cursor = None
        self._cursor = self.handle.cursor()
        return self
"""
close = """    def close(self) -> None:
        try:
            if self._cursor is not None:
                self._cursor.close()
        except EnvironmentError as exc:
            logger.debug("Exception while closing cursor: {}".format(exc))
        finally:
            self._cursor = None
            self.handle.close()
"""
ansi = '        self.server_side_parameters["spark.sql.ansi.enabled"] = "false"'
open_method = inspect.getsource(SparkConnectionManager.open)
for old, new in [
    (ansi, "        # Respect server_side_parameters ANSI configuration."),
    (inspect.getsource(PyhiveConnectionWrapper.cursor), cursor),
    (inspect.getsource(PyhiveConnectionWrapper.close), close),
    (open_method, release + open_method),
]:
    assert source.count(old) == 1, "Pinned Spark adapter patch no longer matches"
    source = source.replace(old, new, 1)
ast.parse(source)
path.write_text(source)
PY

WORKDIR /usr/app
ENV DBT_PROFILES_DIR=/usr/app
ENTRYPOINT ["dbt"]
CMD ["--version"]
