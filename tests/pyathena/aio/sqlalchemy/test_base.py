import asyncio
import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy
from botocore.stub import Stubber
from sqlalchemy import select, text, types
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.sql.ddl import CreateTable
from sqlalchemy.sql.schema import Column, MetaData, Table
from sqlalchemy.util.concurrency import greenlet_spawn

import pyathena
from pyathena.aio.connection import AioConnection
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.sqlalchemy.base import (
    AthenaAioAdaptedConnection,
    AthenaAioAdaptedCursor,
    AthenaAioDialect,
)
from pyathena.error import DatabaseError
from pyathena.sqlalchemy.types import AthenaArray
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena.util import (
    DIALECT_EXECUTE_STATEMENTS,
    EVENT_TIMEOUT,
    ThrottledOperation,
    answered_requests,
    binary_columns,
    requires_duckdb,
    started_queries,
    throttle_metadata_api,
)


class TestAthenaAioAdaptedCursor:
    @pytest.mark.parametrize(
        "error",
        [ValueError("conversion failed"), asyncio.CancelledError()],
        ids=["error", "cancel"],
    )
    async def test_execute_closes_cursor_off_event_loop_when_fetch_fails(self, error):
        cursor = MagicMock()
        cursor.execute = AsyncMock(return_value=cursor)
        cursor.description = [("col", "varchar", None, None, None, None, None)]
        cursor.fetchall = AsyncMock(side_effect=error)
        closes = []
        cursor.close.side_effect = lambda: closes.append(threading.get_ident())
        adapted = AthenaAioAdaptedCursor(cursor)

        with pytest.raises(type(error)):
            await greenlet_spawn(adapted.execute, "SELECT 1")

        assert len(closes) == 1
        assert closes[0] != threading.get_ident()

    @pytest.mark.parametrize(
        "error",
        [ValueError("conversion failed"), asyncio.CancelledError()],
        ids=["error", "cancel"],
    )
    async def test_execute_keeps_fetch_error_when_close_fails(self, error, caplog):
        cursor = MagicMock()
        cursor.execute = AsyncMock(return_value=cursor)
        cursor.description = [("col", "varchar", None, None, None, None, None)]
        cursor.fetchall = AsyncMock(side_effect=error)
        close_error = ValueError("generator already executing")
        cursor.close.side_effect = close_error
        adapted = AthenaAioAdaptedCursor(cursor)

        with pytest.raises(type(error)) as raised:
            await greenlet_spawn(adapted.execute, "SELECT 1")

        assert raised.value is error
        # The close error is logged with its traceback instead of replacing the fetch error.
        assert [
            record.exc_info[1]
            for record in caplog.records
            if record.levelno == logging.ERROR and record.exc_info
        ] == [close_error]


class TestAthenaAioDialect:
    async def test_failed_ping_raises_the_query_error(self):
        # The async adapter maps the ping's API cursor to its own, so the ping
        # still runs a plain SELECT 1 and raises the query error for the pool.
        conn = AioConnection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            cursor_class=AioPandasCursor,
            cursor_kwargs={"unload": True},
        )
        queries = []
        conn.client.meta.events.register(
            "provide-client-params.athena.StartQueryExecution",
            lambda params, **kwargs: queries.append(params["QueryString"]),
        )
        adapted = AthenaAioAdaptedConnection(MagicMock(), conn)
        try:
            with Stubber(conn.client) as stubber:
                stubber.add_client_error(
                    "start_query_execution", service_error_code="InvalidRequestException"
                )
                with pytest.raises(DatabaseError) as raised:
                    await greenlet_spawn(
                        AthenaAioDialect(dbapi=AthenaAioDialect.import_dbapi()).do_ping, adapted
                    )
        finally:
            conn.close()
        assert raised.value.__cause__.response["Error"]["Code"] == "InvalidRequestException"
        assert queries == ["SELECT 1"]

    async def test_adapted_connection_reads_view_text_off_event_loop(self):
        conn = AioConnection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
        )
        threads = []
        conn._glue.client.meta.events.register(
            "provide-client-params.glue.GetTable", lambda **_: threads.append(threading.get_ident())
        )
        adapted = AthenaAioAdaptedConnection(MagicMock(), conn)
        try:
            with Stubber(conn._glue.client) as stubber:
                stubber.add_response(
                    "get_table",
                    {
                        "Table": {
                            "Name": "events_v",
                            "DatabaseName": "analytics",
                            "TableType": "VIRTUAL_VIEW",
                            "ViewOriginalText": "SELECT 1 AS x",
                        }
                    },
                    {"DatabaseName": "analytics", "Name": "events_v"},
                )
                text_ = await greenlet_spawn(
                    adapted._get_view_text, "AwsDataCatalog", "analytics", "events_v"
                )
        finally:
            conn.close()
        assert text_ == "SELECT 1 AS x"
        assert len(threads) == 1
        assert threads[0] != threading.get_ident()

    async def test_adapted_connection_engine_lookup_cancelled_stops_retries(self):
        """GH-1679: a cancellation stops the retries of the GetWorkGroup request.

        Without the stop, the retries would wait at least EVENT_TIMEOUT seconds
        before the next attempt.
        """
        executor = ThreadPoolExecutor()
        asyncio.get_running_loop().set_default_executor(executor)
        conn = AioConnection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            retry_config=RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT),
        )
        operation = ThrottledOperation(block=True, operation_name="GetWorkGroup")
        conn.client._make_api_call = MagicMock(side_effect=operation)
        adapted = AthenaAioAdaptedConnection(MagicMock(), conn)
        try:
            task = asyncio.create_task(greenlet_spawn(adapted._lookup_engine_profile, "wg"))
            try:
                assert await asyncio.to_thread(operation.started.wait, EVENT_TIMEOUT)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                operation.release.set()
            executor.shutdown(wait=True)
        finally:
            conn.close()
        assert operation.calls == 1

    @pytest.mark.parametrize(
        ("statement", "parameters", "options", "expected"), DIALECT_EXECUTE_STATEMENTS
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    async def test_global_qmark_runs_statements_in_pyformat(
        self, monkeypatch, statement, parameters, options, expected
    ):
        # GH-1485: the async dialects compiled pyformat while their cursors took
        # the qmark path, so a statement with bound values failed botocore's
        # validation of ExecutionParameters and a % literal reached Athena doubled.
        monkeypatch.setattr(pyathena, "paramstyle", "qmark")
        engine = create_async_engine(
            "awsathena+aiorest://access_key:secret_key@athena.us-west-2.amazonaws.com/"
            "default?s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F"
        )
        try:
            async with engine.connect() as conn:
                raw_connection = await conn.get_raw_connection()
                with (
                    answered_requests(
                        raw_connection.dbapi_connection.driver_connection.client
                    ) as requests,
                    pytest.raises(sqlalchemy.exc.OperationalError),
                ):
                    await conn.execute(statement, parameters, execution_options=options)
        finally:
            await engine.dispose()
        assert started_queries(requests) == [(expected, None)]

    @pytest.mark.usefixtures("version_3_work_groups")
    async def test_create_table_takes_staging_dir_from_connection(self, monkeypatch):
        # GH-1499: the async adapter exposes the staging directory that the
        # connection read from the environment when it was created.
        monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-a/")
        engine = create_async_engine(
            "awsathena+aiorest://access_key:secret_key@athena.us-west-2.amazonaws.com/default"
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-b/")
            async with engine.connect():
                pass
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-c/")
            ddl = str(CreateTable(table).compile(dialect=engine.dialect))
        finally:
            await engine.dispose()
        assert "LOCATION 's3://env-b/default/events/'" in ddl

    @pytest.mark.parametrize("driver", ["aiorest", "aiopandas", "aioarrow", "aiopolars", "aios3fs"])
    @pytest.mark.usefixtures("version_3_work_groups")
    async def test_create_table_takes_connect_args_from_first_connection(self, monkeypatch, driver):
        # GH-1542: DDL takes connect_args from the arguments of the engine's first
        # connection, and a statement compiled before it from the URL, on every
        # SQLAlchemy version.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_async_engine(
            f"awsathena+{driver}://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            connect_args={"location": "s3://args-location/", "file_format": "PARQUET"},
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            before = str(CreateTable(table).compile(dialect=engine.dialect))
            async with engine.connect():
                pass
            after = str(CreateTable(table).compile(dialect=engine.dialect))
        finally:
            await engine.dispose()
        assert "LOCATION 's3://url-bucket/shared/events/'" in before
        assert "STORED AS" not in before
        assert "STORED AS PARQUET\nLOCATION 's3://args-location/shared/events/'" in after

    @pytest.mark.usefixtures("version_3_work_groups")
    async def test_default_schema_name_is_cursor_database(self):
        # The async adapter exposes the cursor options that decide the default schema.
        engine = create_async_engine(
            "awsathena+aiorest://access_key:secret_key@athena.us-west-2.amazonaws.com/"
            "shared?s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F",
            connect_args={"cursor_kwargs": {"schema_name": "tenant"}},
        )
        try:
            async with engine.connect() as conn:
                assert conn.dialect.default_schema_name == "tenant"
        finally:
            await engine.dispose()


class TestAsyncSQLAlchemyAthena:
    @pytest.mark.parametrize(
        "async_engine",
        [{"driver": "aiopandas", "unload": True}],
        indirect=True,
    )
    async def test_ping_with_unload(self, async_engine):
        _, conn = async_engine
        assert await conn.run_sync(
            lambda sync_conn: sync_conn.dialect.do_ping(sync_conn.connection.dbapi_connection)
        )

    @pytest.mark.parametrize(
        "async_engine",
        [
            {"driver": "aiorest"},
            {"driver": "aiopandas"},
            {"driver": "aioarrow"},
            {"driver": "aiopolars"},
            {"driver": "aios3fs"},
            {"driver": "aiopandas", "unload": True},
            {"driver": "aioarrow", "unload": True},
        ],
        indirect=["async_engine"],
        ids=["rest", "pandas_csv", "arrow_csv", "polars", "s3fs", "pandas_unload", "arrow_unload"],
    )
    async def test_binary_null_vs_empty(self, async_engine):
        _, conn = async_engine
        columns, expected = binary_columns()
        statement = select(*columns)
        assert (await conn.execute(statement)).one() == expected
        compiled = statement.compile(dialect=conn.dialect, compile_kwargs={"literal_binds": True})
        assert (await conn.exec_driver_sql(str(compiled))).one() == expected

    @pytest.mark.parametrize(
        "async_engine",
        [
            {"driver": "aiorest"},
            {"driver": "aiopandas"},
            {"driver": "aioarrow"},
            {"driver": "aiopolars"},
            {"driver": "aios3fs"},
        ],
        indirect=True,
    )
    async def test_basic_query(self, async_engine):
        engine, conn = async_engine
        rows = (await conn.execute(text("SELECT * FROM one_row"))).fetchall()
        assert len(rows) == 1
        assert rows[0].number_of_rows == 1
        assert len(rows[0]) == 1

    async def test_reflect_table(self, async_engine):
        _, conn = async_engine
        one_row = await conn.run_sync(
            lambda sync_conn: Table("one_row", MetaData(schema=ENV.schema), autoload_with=sync_conn)
        )
        assert len(one_row.c) == 1
        assert one_row.c.number_of_rows is not None
        assert one_row.comment == "table comment"

    async def test_reflect_schemas(self, async_engine):
        _, conn = async_engine

        def _inspect(sync_conn):
            insp = sqlalchemy.inspect(sync_conn)
            return insp.get_schema_names()

        schemas = await conn.run_sync(_inspect)
        assert ENV.schema in schemas
        assert "default" in schemas

    async def test_throttled_reflection_reads_glue(self, async_engine, monkeypatch):
        _, conn = async_engine

        def reflect(sync_conn):
            insp = sqlalchemy.inspect(sync_conn)
            return (
                insp.get_table_comment("one_row", schema=ENV.schema),
                insp.get_table_options("one_row", schema=ENV.schema),
                insp.get_table_names(schema=ENV.schema),
            )

        expected = await conn.run_sync(reflect)
        assert "many_rows" in expected[2]
        # The adapter wraps an AioConnection, whose client serves the metadata API.
        client = (await conn.get_raw_connection()).driver_connection.driver_connection.client
        calls = throttle_metadata_api(
            client, monkeypatch, operations=("get_table_metadata", "list_table_metadata")
        )

        # Glue runs in a worker thread here, as the adapted cursor's calls do.
        assert await conn.run_sync(reflect) == expected
        assert sorted(calls) == ["get_table_metadata", "list_table_metadata"]

    async def test_has_table(self, async_engine):
        _, conn = async_engine

        def _inspect(sync_conn):
            insp = sqlalchemy.inspect(sync_conn)
            return (
                insp.has_table("one_row", schema=ENV.schema),
                insp.has_table("this_table_does_not_exist", schema=ENV.schema),
            )

        exists, not_exists = await conn.run_sync(_inspect)
        assert exists
        assert not not_exists

    @pytest.mark.parametrize(
        ("operation", "expected"),
        [
            pytest.param(
                "INSERT INTO {table} SELECT id+10, group_id+10, value "
                "FROM {table} WHERE group_id=:group_id",
                [(1, 10), (2, 20), (3, 30), (11, 10), (12, 20), (13, 30)],
                id="insert",
            ),
            pytest.param(
                "UPDATE {table} SET value=value+1 WHERE group_id=:group_id",
                [(1, 11), (2, 21), (3, 31)],
                id="update",
            ),
            pytest.param("DELETE FROM {table} WHERE group_id=:group_id", [], id="delete"),
        ],
    )
    async def test_executemany_rowcount(self, async_engine, executemany_table, operation, expected):
        _, conn = async_engine
        statement = text(operation.format(table=executemany_table))
        result = await conn.execute(statement, [{"group_id": 1}, {"group_id": 2}, {"group_id": 99}])
        assert result.rowcount == 3
        assert not result.returns_rows
        with pytest.raises(sqlalchemy.exc.ResourceClosedError):
            result.fetchall()

        result = await conn.execute(statement, [{"group_id": 99}, {"group_id": 100}])
        assert result.rowcount == 0
        rows = (
            await conn.execute(text(f"SELECT id, value FROM {executemany_table} ORDER BY id"))
        ).fetchall()
        assert rows == expected

    async def test_executemany_failure(self, async_engine, executemany_table):
        _, conn = async_engine
        statement = text(
            f"UPDATE {executemany_table} SET value=value+1 "
            "WHERE group_id=CAST(:group_id AS INTEGER)"
        )
        with pytest.raises(sqlalchemy.exc.OperationalError):
            await conn.execute(
                statement, [{"group_id": "1"}, {"group_id": "invalid"}, {"group_id": "2"}]
            )
        rows = (
            await conn.execute(text(f"SELECT id, value FROM {executemany_table} ORDER BY id"))
        ).fetchall()
        assert rows == [(1, 11), (2, 21), (3, 30)]
        result = await conn.execute(statement, {"group_id": "2"})
        assert result.rowcount == 1

    async def test_insertmanyvalues(self, async_engine):
        _, conn = async_engine
        table_name = "insertmanyvalues_async"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("id", types.Integer),
            Column("name", types.String),
            Column("data", types.LargeBinary),
            Column("ts", types.DateTime),
            Column("amount", types.Numeric(10, 3)),
            Column("tags", AthenaArray(types.Integer)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        rows = [
            {
                "id": 1,
                "name": "it's",
                "data": b"\x00\x01",
                "ts": datetime(2026, 1, 2, 3, 4, 5, 123000),
                "amount": Decimal("1.5"),
                "tags": [1, None],
            },
            {
                "id": 2,
                "name": None,
                "data": None,
                "ts": datetime(2026, 1, 2, 3, 4, 5, 123456),
                "amount": Decimal("12.345"),
                "tags": None,
            },
            {"id": 3, "name": "c", "data": b"", "ts": None, "amount": None, "tags": []},
            {"id": 4, "name": "d", "data": b"d", "ts": None, "amount": None, "tags": [4]},
            {"id": 5, "name": "e", "data": b"e", "ts": None, "amount": None, "tags": [5, 5]},
        ]

        statements = []

        def record(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        await conn.run_sync(table.create)
        sqlalchemy.event.listen(conn.sync_connection, "before_cursor_execute", record)
        try:
            result = await conn.execute(
                table.insert(), rows, execution_options={"insertmanyvalues_page_size": 2}
            )
        finally:
            sqlalchemy.event.remove(conn.sync_connection, "before_cursor_execute", record)

        # One event per page; a DB API executemany would fire a single event.
        assert len(statements) == 3
        assert result.rowcount == 5
        actual = (await conn.execute(select(table).order_by(table.c.id))).mappings().all()
        assert [dict(row) for row in actual] == rows

    @requires_duckdb
    @pytest.mark.parametrize("async_engine", [{"work_group": ENV.duckdb_work_group}], indirect=True)
    async def test_duckdb_work_group_selects_engine(self, async_engine):
        # The async adapter looks up the workgroup's engine; CREATE TABLE in the
        # syntax of Athena engine version 3 would fail on Athena DuckDB.
        _, conn = async_engine
        # Integer division with // runs on Athena DuckDB only.
        assert (await conn.execute(text("SELECT 7 // 2"))).scalar() == 3
        table_name = f"test_duckdb_async_{uuid.uuid4().hex[:8]}"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("id", types.Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        await conn.run_sync(table.create)
        try:
            columns = await conn.run_sync(
                lambda sync_conn: sqlalchemy.inspect(sync_conn).get_columns(
                    table_name, schema=ENV.schema
                )
            )
        finally:
            await conn.run_sync(table.drop)
        assert [(c["name"], type(c["type"])) for c in columns] == [("id", types.INTEGER)]
