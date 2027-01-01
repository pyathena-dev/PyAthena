import contextlib
import gc
import importlib.metadata
import runpy
import textwrap
import uuid
import weakref
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
import sqlalchemy
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.stub import Stubber
from sqlalchemy import cast, column, create_engine, func, literal_column, select, text, types
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import NoSuchTableError
from sqlalchemy.sql import expression, type_coerce
from sqlalchemy.sql.ddl import CreateTable
from sqlalchemy.sql.schema import Column, MetaData, Table
from sqlalchemy.sql.selectable import TextualSelect
from sqlalchemy.util import PluginLoader

import pyathena
from pyathena.aio.connection import AioConnection
from pyathena.aio.cursor import AioCursor
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.sqlalchemy.base import (
    AthenaAioAdaptedConnection,
    AthenaAioDialect,
)
from pyathena.connection import Connection
from pyathena.cursor import Cursor
from pyathena.engine import ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3
from pyathena.error import DatabaseError, OperationalError
from pyathena.formatter import DefaultParameterFormatter
from pyathena.pandas.cursor import PandasCursor
from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.rest import AthenaRestDialect
from pyathena.sqlalchemy.types import (
    TINYINT,
    AthenaArray,
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
    Tinyint,
)
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena.util import (
    DIALECT_EXECUTE_STATEMENTS,
    STSResponder,
    answered_requests,
    binary_columns,
    decorated,
    executed_sql,
    placeholder_connection,
    record_client_arguments,
    recording_engine,
    requires_duckdb,
    started_queries,
    throttle_metadata_api,
)

# Amazon S3 Tables tests need a pre-provisioned table-bucket catalog; the session
# creates its own namespace in it.
# Skip them unless AWS_ATHENA_S3_TABLES_CATALOG is set.
requires_s3_tables = pytest.mark.skipif(
    not ENV.s3tables_catalog,
    reason="AWS_ATHENA_S3_TABLES_CATALOG is not configured",
)


def unique_s3tables_table_name(base: str) -> str:
    """Return a unique S3 Tables table name.

    The session's namespace (``ENV.s3tables_namespace``) is its own, but a
    rerun of a failed test would find the table an earlier attempt left there.

    Args:
        base: The name to extend.

    Returns:
        ``base`` with a random suffix.
    """
    return f"{base}_{uuid.uuid4().hex[:8]}"


class TestAthenaDialect:
    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            # The Glue types of the columns of tables created on Athena DuckDB.
            ("list<int>", AthenaArray(types.INTEGER)),
            ("list<list<int>>", AthenaArray(AthenaArray(types.INTEGER))),
            (
                "struct<a b:int,l:list<int>>",
                AthenaStruct(("a b", types.INTEGER), ("l", AthenaArray(types.INTEGER))),
            ),
            ("map<string,list<int>>", AthenaMap(types.String, AthenaArray(types.INTEGER))),
            ("varbyte", types.BINARY()),
            ("uuid", types.String()),
            ("time", types.TIME()),
            ("timestamptz", types.TIMESTAMP(timezone=True)),
            # DuckDB's names, which its information_schema reports for view columns.
            ("HUGEINT", types.DECIMAL()),
            ("UTINYINT", TINYINT()),
            ("UBIGINT", types.BIGINT()),
            ("TIMESTAMP_NS", types.TIMESTAMP()),
            ("INTERVAL", types.String()),
        ],
    )
    def test_get_column_type_duckdb(self, type_, expected):
        actual = AthenaDialect()._get_column_type(type_)
        assert actual._static_cache_key == expected._static_cache_key

    @staticmethod
    def _engine(*connections, query="s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F"):
        """Create an engine whose successive raw connections are ``connections``."""
        raw_connections = iter(connections)
        return create_engine(
            f"awsathena+rest://athena.us-west-2.amazonaws.com/default?{query}",
            creator=lambda: next(raw_connections),
        )

    @staticmethod
    def _connection(*lookups, lookup_work_group="wg", **kwargs):
        """Build a connection whose GetWorkGroup requests get ``lookups`` in turn.

        Each lookup is an engine name, or an error code that the request fails with.
        The requests must name ``lookup_work_group``.
        """
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            work_group="wg",
            retry_config=RetryConfig(attempt=1),
            **kwargs,
        )
        stubber = Stubber(conn.client)
        for lookup in lookups:
            if lookup in (ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3):
                stubber.add_response(
                    "get_work_group",
                    {
                        "WorkGroup": {
                            "Name": "wg",
                            "Configuration": {
                                "EngineVersion": {
                                    "SelectedEngineVersion": lookup,
                                    "EffectiveEngineVersion": lookup,
                                }
                            },
                        }
                    },
                    {"WorkGroup": lookup_work_group},
                )
            else:
                stubber.add_client_error("get_work_group", service_error_code=lookup)
        stubber.activate()
        return conn

    @staticmethod
    def _binary_cast(engine):
        # Athena engine version 3 and Athena DuckDB name the binary type differently.
        return str(cast(column("x"), types.LargeBinary).compile(engine))

    def test_engine_version_in_url_compiles_without_connecting(self):
        engine = self._engine(query="engine_version=DuckDB")
        assert self._binary_cast(engine) == "CAST(x AS BLOB)"
        assert self._binary_cast(self._engine()) == "CAST(x AS VARBINARY)"

    def test_first_connection_selects_engine_per_sqlalchemy_engine(self):
        duckdb = self._engine(self._connection(ATHENA_DUCKDB))
        version_3 = self._engine(self._connection(ATHENA_ENGINE_VERSION_3))
        with duckdb.connect(), version_3.connect():
            pass
        assert self._binary_cast(duckdb) == "CAST(x AS BLOB)"
        assert self._binary_cast(version_3) == "CAST(x AS VARBINARY)"

    def test_connection_engine_replaces_url_engine_version(self):
        # connect_args or a creator can give the connection another engine than the URL.
        engine = self._engine(
            self._connection(ATHENA_ENGINE_VERSION_3),
            query="engine_version=DuckDB",
        )
        with engine.connect():
            pass
        assert self._binary_cast(engine) == "CAST(x AS VARBINARY)"
        # Reading the URL again does not change the engine of the connections.
        engine.dialect.create_connect_args(engine.url)
        assert self._binary_cast(engine) == "CAST(x AS VARBINARY)"

    def test_cursor_without_work_group_resolves_primary(self):
        # The cursor's workgroup replaces the connection's; without one, a query
        # runs on primary.
        engine = self._engine(
            self._connection(
                ATHENA_DUCKDB, lookup_work_group="primary", cursor_kwargs={"work_group": None}
            )
        )
        with engine.connect():
            pass
        assert self._binary_cast(engine) == "CAST(x AS BLOB)"

    def test_transient_lookup_failure_retries_on_next_connection(self):
        engine = self._engine(
            self._connection("ThrottlingException"), self._connection(ATHENA_DUCKDB)
        )
        with (
            pytest.raises(sqlalchemy.exc.OperationalError, match="engine of workgroup 'wg'"),
            engine.connect(),
        ):
            pass
        with engine.connect():
            pass
        assert self._binary_cast(engine) == "CAST(x AS BLOB)"

    def test_denied_lookup_assumes_version_3(self):
        engine = self._engine(self._connection("AccessDeniedException"))
        with engine.connect():
            pass
        assert self._binary_cast(engine) == "CAST(x AS VARBINARY)"

    def test_connection_of_another_engine_raises(self):
        engine = self._engine(
            self._connection(ATHENA_DUCKDB), self._connection(ATHENA_ENGINE_VERSION_3)
        )
        # The second connection opens while the first is checked out.
        with (
            engine.connect(),
            pytest.raises(
                sqlalchemy.exc.OperationalError,
                match="runs queries on 'Athena engine version 3'",
            ),
            engine.connect(),
        ):
            pass

    @staticmethod
    def _glue_table(name, table_type, **fields):
        return {
            "Table": {"Name": name, "DatabaseName": "analytics", "TableType": table_type, **fields}
        }

    def test_duckdb_view_definition_from_glue(self):
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            engine_version=ATHENA_DUCKDB,
        )
        engine = self._engine(conn)
        with Stubber(conn._glue.client) as stubber:
            # Glue lowercases the names of AwsDataCatalog.
            stubber.add_response(
                "get_table",
                self._glue_table("events_v", "VIRTUAL_VIEW", ViewOriginalText="SELECT 1 AS x"),
                {"DatabaseName": "analytics", "Name": "events_v"},
            )
            # Only the table type tells a view; Glue keeps ViewOriginalText for
            # Hive compatibility.
            stubber.add_response(
                "get_table",
                self._glue_table("events", "EXTERNAL_TABLE", ViewOriginalText="SELECT 2 AS y"),
                {"DatabaseName": "analytics", "Name": "events"},
            )
            stubber.add_client_error("get_table", service_error_code="EntityNotFoundException")
            stubber.add_client_error("get_table", service_error_code="AccessDeniedException")
            insp = sqlalchemy.inspect(engine)
            assert insp.get_view_definition("Events_V", schema="analytics") == "SELECT 1 AS x"
            for name in ("events", "missing"):
                with pytest.raises(NoSuchTableError):
                    insp.get_view_definition(name, schema="analytics")
            with pytest.raises(OperationalError):
                insp.get_view_definition("denied", schema="analytics")
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("catalog_name", [None, ""])
    def test_duckdb_view_definition_without_catalog(self, catalog_name):
        # Without a catalog, the view is read from AwsDataCatalog, as tables are.
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            catalog_name=catalog_name,
            engine_version=ATHENA_DUCKDB,
        )
        with Stubber(conn._glue.client) as stubber:
            stubber.add_response(
                "get_table",
                self._glue_table("events_v", "VIRTUAL_VIEW", ViewOriginalText="SELECT 1 AS x"),
                {"DatabaseName": "analytics", "Name": "events_v"},
            )
            insp = sqlalchemy.inspect(self._engine(conn))
            assert insp.get_view_definition("Events_V", schema="analytics") == "SELECT 1 AS x"
            stubber.assert_no_pending_responses()

    def test_duckdb_view_definition_glue_unreachable(self, monkeypatch):
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            engine_version=ATHENA_DUCKDB,
        )

        def unreachable(**kwargs):
            raise EndpointConnectionError(endpoint_url="https://glue.us-west-2.amazonaws.com")

        monkeypatch.setattr(conn._glue.client, "get_table", unreachable)
        with pytest.raises(OperationalError):
            sqlalchemy.inspect(self._engine(conn)).get_view_definition("view", schema="analytics")

    def test_duckdb_view_definition_needs_glue_catalog(self):
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            catalog_name="federated",
            engine_version=ATHENA_DUCKDB,
        )
        # The stubber fails any request.
        with Stubber(conn._glue.client), pytest.raises(NotImplementedError, match="AWS Glue"):
            sqlalchemy.inspect(self._engine(conn)).get_view_definition("view", schema="analytics")

    def test_bare_scheme_uses_rest_driver(self):
        # The bare awsathena entry point resolves to the REST dialect, like
        # awsathena+rest. Requires the package to be reinstalled (uv sync) so the
        # installed entry point metadata matches pyproject.toml.
        url = "awsathena://athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://bucket/path/"
        bare = create_engine(url)
        assert type(bare.dialect) is AthenaRestDialect
        assert bare.driver == "rest"
        assert bare.url.get_driver_name() == "rest"
        assert bare.dialect.dialect_description == "awsathena+rest"

    def test_compliance_suite_registry_matches_entry_points(self, monkeypatch):
        # tests/sqlalchemy registers the dialects for the compliance suite, and a
        # registration overrides the installed entry point in that process.
        loader = PluginLoader("sqlalchemy.dialects")
        monkeypatch.setattr("sqlalchemy.dialects.registry", loader)
        runpy.run_path(str(Path(__file__).parents[2] / "sqlalchemy" / "__init__.py"))
        entry_points = {
            entry_point.name: entry_point.load()
            for entry_point in importlib.metadata.entry_points(group="sqlalchemy.dialects")
            if entry_point.value.startswith("pyathena.")
        }
        assert entry_points
        assert {name: load() for name, load in loader.impls.items()} == entry_points

    @pytest.mark.parametrize("dialect_class", [AthenaRestDialect, AthenaAioDialect])
    @pytest.mark.parametrize(("value", "expected"), [("false", False), ("true", True)])
    def test_conn_str_use_ssl(self, dialect_class, value, expected):
        # The URL value is a string, and botocore treats "false" as true.
        url = make_url(
            "awsathena+rest://athena.us-west-2.amazonaws.com:443/default"
            f"?s3_staging_dir=s3://bucket/path/&use_ssl={value}"
        )
        _, opts = dialect_class().create_connect_args(url)
        assert opts["use_ssl"] is expected

    @pytest.mark.parametrize("dialect_class", [AthenaRestDialect, AthenaAioDialect])
    @pytest.mark.parametrize(
        "option", ["verify", "kill_on_interrupt", "result_reuse_enable", "glue_metadata_fallback"]
    )
    @pytest.mark.parametrize(("value", "expected"), [("false", False), ("true", True)])
    def test_conn_str_boolean_options(self, dialect_class, option, value, expected):
        url = make_url(
            "awsathena+rest://athena.us-west-2.amazonaws.com:443/default"
            f"?s3_staging_dir=s3://bucket/path/&{option}={value}"
        )
        _, opts = dialect_class().create_connect_args(url)
        assert opts[option] is expected

    @pytest.mark.parametrize("dialect_class", [AthenaRestDialect, AthenaAioDialect])
    @pytest.mark.parametrize(
        ("option", "value", "expected"),
        [
            ("duration_seconds", "1800", 1800),
            ("poll_interval", "0.5", 0.5),
            ("result_reuse_minutes", "10", 10),
        ],
        ids=["duration_seconds", "poll_interval", "result_reuse_minutes"],
    )
    def test_conn_str_numeric_options(self, dialect_class, option, value, expected):
        url = make_url(
            "awsathena+rest://athena.us-west-2.amazonaws.com:443/default"
            f"?s3_staging_dir=s3://bucket/path/&{option}={value}"
        )
        _, opts = dialect_class().create_connect_args(url)
        assert opts[option] == expected
        assert type(opts[option]) is type(expected)

    @pytest.mark.parametrize("dialect_class", [AthenaRestDialect, AthenaAioDialect])
    def test_conn_str_verify_certificate_path(self, dialect_class):
        url = make_url(
            "awsathena+rest://athena.us-west-2.amazonaws.com:443/default"
            "?s3_staging_dir=s3://bucket/path/&verify=/path/to/ca.pem"
        )
        _, opts = dialect_class().create_connect_args(url)
        assert opts["verify"] == "/path/to/ca.pem"

    @pytest.mark.parametrize(
        "driver", ["pandas", "arrow", "polars", "aiopandas", "aioarrow", "aiopolars"]
    )
    @pytest.mark.parametrize(("value", "expected"), [("false", False), ("true", True)])
    def test_conn_str_unload(self, driver, value, expected):
        url = make_url(
            f"awsathena+{driver}://athena.us-west-2.amazonaws.com:443/default"
            f"?s3_staging_dir=s3://bucket/path/&unload={value}"
        )
        _, opts = url.get_dialect()().create_connect_args(url)
        assert opts["cursor_kwargs"]["unload"] is expected
        assert "unload" not in opts

    @pytest.mark.parametrize(
        ("connection_class", "cursor_class", "expected"),
        [(Connection, PandasCursor, Cursor), (AioConnection, AioPandasCursor, AioCursor)],
    )
    def test_internal_cursor_leaves_out_default_cursor_options(
        self, connection_class, cursor_class, expected
    ):
        conn = connection_class(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            cursor_class=cursor_class,
            cursor_kwargs={"unload": True, "chunksize": 10, "arraysize": 5000},
        )
        driver_connection = (
            AthenaAioAdaptedConnection(MagicMock(), conn)
            if connection_class is AioConnection
            else conn
        )
        try:
            cursor = AthenaDialect._internal_cursor(
                SimpleNamespace(driver_connection=driver_connection)
            )
            if connection_class is AioConnection:
                cursor = cursor._cursor
            assert type(cursor) is expected
        finally:
            conn.close()

    def test_failed_ping_raises_the_query_error(self):
        # SQLAlchemy's pool decides from the raised error whether to reconnect.
        # The ping runs a plain SELECT 1 even when the connection's cursor
        # wraps queries in UNLOAD, which Athena rejects for an unnamed column.
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            cursor_class=PandasCursor,
            cursor_kwargs={"unload": True},
        )
        queries = []
        conn.client.meta.events.register(
            "provide-client-params.athena.StartQueryExecution",
            lambda params, **kwargs: queries.append(params["QueryString"]),
        )
        try:
            with Stubber(conn.client) as stubber:
                stubber.add_client_error(
                    "start_query_execution", service_error_code="InvalidRequestException"
                )
                with pytest.raises(DatabaseError) as raised:
                    AthenaDialect(dbapi=AthenaDialect.import_dbapi()).do_ping(conn)
        finally:
            conn.close()
        assert raised.value.__cause__.response["Error"]["Code"] == "InvalidRequestException"
        assert queries == ["SELECT 1"]

    @pytest.mark.parametrize(
        ("qmark_before_engine", "engine_kwargs"),
        [(True, {}), (False, {}), (False, {"paramstyle": "qmark"})],
        ids=["before", "after", "create-engine-qmark"],
    )
    @pytest.mark.parametrize(
        ("statement", "parameters", "options", "expected"), DIALECT_EXECUTE_STATEMENTS
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_execute_paths_pass_paramstyle_and_callback(
        self,
        monkeypatch,
        qmark_before_engine,
        engine_kwargs,
        statement,
        parameters,
        options,
        expected,
    ):
        # GH-1485: the dialect always uses pyformat. The module-level qmark applies
        # to DB API cursors only, whether it is set before the engine is created or
        # after it has connected. Each do_execute* method also passes the
        # on_start_query_execution option.
        if qmark_before_engine:
            monkeypatch.setattr(pyathena, "paramstyle", "qmark")
        connection = placeholder_connection()
        engine = create_engine(
            "awsathena+rest://athena.us-east-1.amazonaws.com/default",
            creator=lambda: connection,
            **engine_kwargs,
        )
        query_ids = []
        try:
            with engine.connect() as conn:
                monkeypatch.setattr(pyathena, "paramstyle", "qmark")
                with (
                    answered_requests(connection.client) as requests,
                    pytest.raises(sqlalchemy.exc.OperationalError),
                ):
                    conn.execute(
                        statement,
                        parameters,
                        execution_options={**options, "on_start_query_execution": query_ids.append},
                    )
        finally:
            engine.dispose()
        assert started_queries(requests) == [(expected, None)]
        assert query_ids == ["query-id"]

    def test_columns_from_information_schema(self):
        # Rows arrive unordered, and Athena reports a missing comment as NULL.
        # The API cursor this path pins hands that over as None or as an empty
        # string.
        rows = [
            ("4", "dt", "varchar", None, "partition key"),
            ("1", "id", "integer", "identifier", None),
            ("2", "payload", "row(a integer, b array(varchar))", None, None),
            ("3", "label", "varchar", "", ""),
        ]
        executed = []

        def execute(operation, **kwargs):
            executed.append((operation, kwargs.get("result_reuse_enable")))

        cursor = SimpleNamespace(execute=execute, fetchall=lambda: rows)
        raw_connection = SimpleNamespace(
            driver_connection=SimpleNamespace(
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor)
            )
        )

        columns = AthenaDialect()._columns_from_information_schema(
            raw_connection, "My_Schema", "O'Neil"
        )

        assert [column["name"] for column in columns] == ["id", "payload", "label", "dt"]
        assert isinstance(columns[0]["type"], types.INTEGER)
        assert isinstance(columns[1]["type"], AthenaStruct)
        assert list(columns[1]["type"].fields) == ["a", "b"]
        assert type(columns[2]["type"]) is types.String
        assert type(columns[3]["type"]) is types.String
        assert [column["comment"] for column in columns] == ["identifier", None, None, None]
        assert [column["dialect_options"]["awsathena_partition"] for column in columns] == [
            None,
            None,
            None,
            True,
        ]
        ((operation, result_reuse_enable),) = executed
        assert "WHERE table_schema = 'my_schema' AND table_name = 'o''neil'" in operation
        # Reflection reads the catalog as it is now, never a reused result.
        assert result_reuse_enable is False

    def test_duckdb_columns_from_information_schema(self):
        # DuckDB's information_schema names its comment column column_comment,
        # has no partition information, and spells types in DuckDB syntax.
        rows = [
            ("3", "tags", "VARCHAR[]", None, None),
            ("1", "id", "INTEGER", "identifier", None),
            ("2", "payload", 'STRUCT(a INTEGER, "b c" MAP(VARCHAR, BIGINT[]))', None, None),
            ("4", "label", "VARCHAR", None, None),
            ("5", "created_at", "TIMESTAMP WITH TIME ZONE", None, None),
            ("6", "body", "BLOB", None, None),
            ("7", "amount", "DECIMAL(38,0)", None, None),
        ]
        executed = []

        def execute(operation, **kwargs):
            executed.append(operation)

        cursor = SimpleNamespace(execute=execute, fetchall=lambda: rows)
        raw_connection = SimpleNamespace(
            driver_connection=SimpleNamespace(
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor)
            )
        )
        dialect = create_engine(
            "awsathena+rest://athena.us-west-2.amazonaws.com/default?engine_version=DuckDB"
        ).dialect

        columns = dialect._columns_from_information_schema(raw_connection, "analytics", "events")

        expected = [
            ("id", types.INTEGER()),
            (
                "payload",
                AthenaStruct(
                    ("a", types.INTEGER),
                    ("b c", AthenaMap(types.VARCHAR, AthenaArray(types.BIGINT))),
                ),
            ),
            ("tags", AthenaArray(types.VARCHAR)),
            ("label", types.String()),
            ("created_at", types.TIMESTAMP(timezone=True)),
            ("body", types.BINARY()),
            ("amount", types.DECIMAL(38, 0)),
        ]
        assert [(c["name"], c["type"]._static_cache_key) for c in columns] == [
            (name, type_._static_cache_key) for name, type_ in expected
        ]
        assert [column["comment"] for column in columns] == ["identifier"] + [None] * 6
        assert all(column["dialect_options"]["awsathena_partition"] is None for column in columns)
        ((operation,),) = [executed]
        assert operation.startswith(
            "SELECT ordinal_position, column_name, data_type, column_comment, NULL AS extra_info "
        )

    @pytest.mark.parametrize(
        ("map_type", "struct_type"),
        [
            # Metadata API (Hive) spellings.
            ("map<int,string>", "struct<a:int,`b c`:array<struct<x:int>>>"),
            # information_schema (Trino) spellings.
            ("map(integer, varchar)", 'row(a integer, "b c" array(row(x integer)))'),
        ],
    )
    def test_top_level_map_and_struct_reflect_their_types(self, map_type, struct_type):
        dialect = AthenaDialect()
        map_ = dialect._get_column_type(map_type)
        struct = dialect._get_column_type(struct_type)

        assert isinstance(map_, AthenaMap)
        assert isinstance(map_.key_type, types.INTEGER)
        assert isinstance(map_.value_type, (types.String, types.VARCHAR))
        assert isinstance(struct, AthenaStruct)
        assert list(struct.fields) == ["a", "b c"]
        assert isinstance(struct.fields["a"], types.INTEGER)
        assert isinstance(struct.fields["b c"], AthenaArray)
        assert list(struct.fields["b c"].item_type.fields) == ["x"]

        table = Table(
            "t",
            MetaData(),
            Column("m", map_),
            Column("s", struct),
            awsathena_location="s3://bucket/path/",
        )
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert "\tm MAP<INT, STRING>,\n" in ddl
        assert "\ts STRUCT<a:INT, `b c`:ARRAY<STRUCT<x:INT>>>\n" in ddl

    def test_unrecognized_field_type_reflects_null_type_and_blocks_ddl(self):
        dialect = AthenaDialect()
        with pytest.warns(sqlalchemy.exc.SAWarning, match="Did not recognize type"):
            struct = dialect._get_column_type("struct<a:int,b:timestamp(3) with time zone>")
        assert isinstance(struct.fields["a"], types.INTEGER)
        assert isinstance(struct.fields["b"], types.NullType)
        table = Table(
            "t", MetaData(), Column("payload", struct), awsathena_location="s3://bucket/path/"
        )
        with pytest.raises(
            sqlalchemy.exc.CompileError,
            match=r"column 'payload'.*Can't generate DDL for NullType",
        ):
            CreateTable(table).compile(dialect=dialect)

    @pytest.mark.parametrize(
        "type_", ["map<int>", "struct<a>", "row(a)", "struct<a:map<int>>", "map<int,struct<a>>"]
    )
    def test_unrecognized_top_level_map_or_struct_reflects_null_type(self, type_):
        with pytest.warns(sqlalchemy.exc.SAWarning, match="Did not recognize type"):
            assert isinstance(AthenaDialect()._get_column_type(type_), types.NullType)

    def test_empty_metadata_comment_is_no_comment(self):
        # Glue can carry an empty comment, so the metadata path must agree with
        # the information_schema path rather than reflecting it as a comment.
        metadata = SimpleNamespace(
            columns=[SimpleNamespace(name="id", type="integer", comment="")],
            partition_keys=[SimpleNamespace(name="dt", type="varchar", comment="")],
        )

        columns = AthenaDialect()._columns_from_metadata(metadata)

        assert [column["comment"] for column in columns] == [None, None]

    @pytest.mark.parametrize("configured", [False, True], ids=["connection", "cursor_kwargs"])
    def test_column_lookup_retry_config(self, configured):
        # The lookup cursor drops the retries the fallback answers from the
        # connection's policy, but a retry_config in cursor_kwargs replaces it.
        policy = RetryConfig(
            exceptions=(
                "ThrottlingException",
                "TooManyRequestsException",
                "MetadataException",
                "InternalServerException",
            )
        )
        cursor_policy = RetryConfig(exceptions=("ThrottlingException",), attempt=2)
        retry_configs = []
        metadata = SimpleNamespace(columns=[], partition_keys=[])
        cursor = SimpleNamespace(get_table_metadata=lambda table_name, **kwargs: metadata)

        def open_cursor(**kwargs):
            retry_configs.append(kwargs["retry_config"])
            return contextlib.nullcontext(cursor)

        raw_connection = SimpleNamespace(
            cursor_kwargs={"retry_config": cursor_policy} if configured else {},
            catalog_name="awsdatacatalog",
            schema_name="default",
            retry_config=policy,
            driver_connection=SimpleNamespace(cursor=open_cursor),
        )

        AthenaDialect()._get_columns(SimpleNamespace(connection=raw_connection), "events")

        # The policy reaches the lookup cursor that Connection.cursor() creates.
        (retry_config,) = retry_configs
        if configured:
            assert retry_config is cursor_policy
        else:
            assert retry_config.exceptions == ("InternalServerException",)

    def test_cursor_schema_applies_to_lookup_fallback_and_cache(self):
        # A schema given in cursor_kwargs is the one the cursor queries, so the
        # metadata request, the information_schema fallback and the cache keys
        # must all use it when the connection has no schema of its own.
        error = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
            "GetTableMetadata",
        )
        requests = []
        executed = []

        def get_table_metadata(table_name, **kwargs):
            requests.append(kwargs)
            raise OperationalError(*error.args) from error

        cursor = SimpleNamespace(
            get_table_metadata=get_table_metadata,
            execute=lambda operation, **kwargs: executed.append(operation),
            fetchall=lambda: [("1", "id", "integer", None, None)],
        )
        raw_connection = SimpleNamespace(
            cursor_kwargs={"schema_name": "analytics"},
            catalog_name="awsdatacatalog",
            schema_name=None,
            retry_config=RetryConfig(),
            driver_connection=SimpleNamespace(
                cursor=lambda *args, **kwargs: contextlib.nullcontext(cursor),
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor),
            ),
        )
        connection = SimpleNamespace(connection=raw_connection)
        dialect = AthenaDialect()
        info_cache = {}

        columns = dialect.get_columns(connection, "Events", info_cache=info_cache)

        assert [column["name"] for column in columns] == ["id"]
        assert [request["schema_name"] for request in requests] == ["analytics"]
        (operation,) = executed
        assert "WHERE table_schema = 'analytics' AND table_name = 'events'" in operation
        # The columns are cached under that schema: naming it answers from the
        # cache, and another schema is looked up.
        assert (
            dialect.get_columns(connection, "Events", schema="analytics", info_cache=info_cache)
            == columns
        )
        assert len(executed) == 1
        dialect.get_columns(connection, "Events", schema="other", info_cache=info_cache)
        assert [request["schema_name"] for request in requests] == ["analytics", "other"]

    @pytest.mark.parametrize(
        ("connect_args", "expected"),
        [
            ({}, "shared"),
            ({"cursor_kwargs": {"schema_name": "tenant"}}, "tenant"),
            ({"cursor_kwargs": {"schema_name": None}}, "default"),
        ],
        ids=["url_database", "cursor_kwargs", "cursor_kwargs_none"],
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_default_schema_name_is_cursor_database(self, connect_args, expected):
        # The default schema is the database that unqualified statements run in.
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/"
            "shared?s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F",
            connect_args=connect_args,
        )
        try:
            assert sqlalchemy.inspect(engine).default_schema_name == expected
        finally:
            engine.dispose()

    @pytest.mark.parametrize(
        ("query", "connection_kwargs", "table_kwargs", "expected", "unexpected"),
        [
            (
                "s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
                {"s3_staging_dir": "s3://conn-bucket/"},
                {},
                "LOCATION 's3://conn-bucket/analytics/events/'",
                None,
            ),
            # Only the connection has a staging directory.
            (
                "work_group=primary",
                {"s3_staging_dir": "s3://conn-bucket/"},
                {},
                "LOCATION 's3://conn-bucket/analytics/events/'",
                None,
            ),
            (
                "s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
                {
                    "s3_staging_dir": "s3://conn-bucket/",
                    "cursor_kwargs": {"s3_staging_dir": "s3://cursor-bucket/"},
                },
                {},
                "LOCATION 's3://cursor-bucket/analytics/events/'",
                None,
            ),
            # An S3 Tables catalog on the connection takes managed storage.
            (
                "s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
                {"s3_staging_dir": "s3://conn-bucket/", "catalog_name": "s3tablescatalog/tb"},
                {"awsathena_tblproperties": {"table_type": "ICEBERG"}},
                "CREATE TABLE events",
                "LOCATION",
            ),
            (
                "s3_staging_dir=s3%3A%2F%2Furl-bucket%2F&catalog_name=s3tablescatalog%2Ftb",
                {"s3_staging_dir": "s3://conn-bucket/"},
                {},
                "CREATE EXTERNAL TABLE events",
                None,
            ),
            # cursor_kwargs select the S3 Tables catalog over the connection's.
            (
                "s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
                {
                    "s3_staging_dir": "s3://conn-bucket/",
                    "cursor_kwargs": {"catalog_name": "s3tablescatalog/tb"},
                },
                {"awsathena_tblproperties": {"table_type": "ICEBERG"}},
                "CREATE TABLE events",
                "LOCATION",
            ),
            # The location option comes before the connection's staging directory.
            (
                "location=s3%3A%2F%2Furl-location%2F",
                {"s3_staging_dir": "s3://conn-bucket/"},
                {},
                "LOCATION 's3://url-location/analytics/events/'",
                None,
            ),
        ],
        ids=[
            "connection_staging",
            "connection_staging_only",
            "cursor_kwargs_staging",
            "connection_s3tables",
            "url_s3tables",
            "cursor_kwargs_s3tables",
            "url_location",
        ],
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_follows_first_connection(
        self, monkeypatch, query, connection_kwargs, table_kwargs, expected, unexpected
    ):
        # GH-1499: a creator= connection can differ from the URL options. The
        # DDL takes the base location and the catalog from the connection, as it
        # already takes the default schema.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            f"awsathena+rest://athena.us-west-2.amazonaws.com/default?{query}",
            creator=lambda: placeholder_connection(schema_name="analytics", **connection_kwargs),
        )
        table = Table("events", MetaData(), Column("id", types.Integer), **table_kwargs)
        try:
            with engine.connect():
                pass
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert expected in ddl
        if unexpected is not None:
            assert unexpected not in ddl

    @pytest.mark.parametrize(
        "connection_kwargs",
        [
            {"work_group": "primary", "s3_staging_dir": None},
            {"work_group": "primary", "cursor_kwargs": {"s3_staging_dir": ""}},
        ],
        ids=["connection_none", "cursor_kwargs_empty"],
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_before_and_after_first_connection(self, monkeypatch, connection_kwargs):
        # Before the engine connects, the URL gives the base, and compiling opens
        # no connection. A connection without a staging directory gives none, even
        # though the URL has one.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        connections = []

        def creator():
            connections.append(placeholder_connection(**connection_kwargs))
            return connections[-1]

        engine = create_engine(
            "awsathena+rest://athena.us-west-2.amazonaws.com/default"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            creator=creator,
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            before = str(CreateTable(table).compile(engine))
            assert connections == []
            with engine.connect():
                pass
            assert engine.dialect.default_s3_staging_dir is None
            with pytest.raises(sqlalchemy.exc.CompileError):
                CreateTable(table).compile(engine)
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-bucket/default/events/'" in before

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_takes_staging_dir_from_environment_when_connecting(self, monkeypatch):
        # The connection reads AWS_ATHENA_S3_STAGING_DIR when it is created, not
        # when the engine is created or the statement compiled.
        monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-a/")
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/default"
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-b/")
            with engine.connect():
                pass
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://env-c/")
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://env-b/default/events/'" in ddl

    @pytest.mark.parametrize("missing", ["s3_staging_dir", "catalog_name"])
    def test_first_connection_must_expose_ddl_options(self, missing):
        # A creator= connection exposes the cursor options that DDL reads. One
        # without them leaves the dialect as it was before the engine connected.
        attributes = {"s3_staging_dir": "s3://conn-bucket/", "catalog_name": "awsdatacatalog"}
        del attributes[missing]
        connection = SimpleNamespace(
            cursor=MagicMock,
            close=lambda: None,
            rollback=lambda: None,
            schema_name="tenant",
            cursor_kwargs={},
            **attributes,
        )
        engine = create_engine(
            "awsathena+rest://athena.us-west-2.amazonaws.com/default"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F&catalog_name=url_catalog",
            creator=lambda: connection,
        )
        try:
            with pytest.raises(AttributeError):
                engine.connect()
            assert engine.dialect.default_schema_name is None
            assert engine.dialect.default_s3_staging_dir == "s3://url-bucket/"
            assert engine.dialect.default_catalog_name == "url_catalog"
        finally:
            engine.dispose()

    @pytest.mark.parametrize(
        ("connect_args", "expected"),
        [
            ({"location": "s3://args-location/"}, "LOCATION 's3://args-location/shared/events/'"),
            ({"file_format": "PARQUET"}, "STORED AS PARQUET"),
            ({"row_format": "SERDE 'org.example.Serde'"}, "ROW FORMAT SERDE 'org.example.Serde'"),
            (
                {"file_format": "PARQUET", "compression": "ZSTD"},
                "'parquet.compression' = 'ZSTD'",
            ),
            (
                {"serdeproperties": {"field.delim": ","}},
                "WITH SERDEPROPERTIES (\n\t'field.delim' = ','\n)",
            ),
            (
                {"tblproperties": {"classification": "csv"}},
                "TBLPROPERTIES (\n\t'classification' = 'csv'\n)",
            ),
            ({"partition": "name"}, "PARTITIONED BY (\n\tname STRING\n)"),
            ({"cluster": "id", "bucket_count": 4}, "CLUSTERED BY (\n\tid\n) INTO 4 BUCKETS"),
        ],
        ids=[
            "location",
            "file_format",
            "row_format",
            "compression",
            "serdeproperties",
            "tblproperties",
            "partition",
            "cluster",
        ],
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_takes_connect_args_from_first_connection(
        self, monkeypatch, connect_args, expected
    ):
        # GH-1542: from SQLAlchemy 2.0.48, create_engine() passes connect_args to
        # the connection without adding them to the dict that create_connect_args()
        # returned, so DDL ignored them. DDL takes them from the arguments of the
        # engine's first connection, and a statement compiled before it from the
        # URL, on every SQLAlchemy version.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        url = (
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F"
        )
        engine = create_engine(url, connect_args=connect_args)
        table = Table(
            "events", MetaData(), Column("id", types.Integer), Column("name", types.String)
        )
        try:
            before = str(CreateTable(table).compile(engine))
            with engine.connect():
                pass
            after = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-bucket/shared/events/'" in before
        assert expected not in before
        assert expected in after

    @pytest.mark.parametrize("driver", ["pandas", "arrow", "polars", "s3fs"])
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_takes_connect_args_with_driver(self, monkeypatch, driver):
        # Each driver dialect builds its connection arguments from the URL; DDL
        # takes connect_args from the first connection.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            f"awsathena+{driver}://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            connect_args={"location": "s3://args-location/", "file_format": "PARQUET"},
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            before = str(CreateTable(table).compile(engine))
            with engine.connect():
                pass
            after = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-bucket/shared/events/'" in before
        assert "STORED AS" not in before
        assert "STORED AS PARQUET\nLOCATION 's3://args-location/shared/events/'" in after

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_follows_do_connect_changes(self, monkeypatch):
        # A do_connect event handler that changes the connection arguments
        # changes those that DDL takes from the first connection; the arguments
        # of later connections do not replace them.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F&location=s3%3A%2F%2Furl-location%2F"
        )
        locations = iter(["s3://handler-first/", "s3://handler-second/"])

        @sqlalchemy.event.listens_for(engine, "do_connect")
        def set_location(dialect, connection_record, cargs, cparams):
            cparams["location"] = next(locations)

        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with engine.connect(), engine.connect():
                pass
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://handler-first/shared/events/'" in ddl

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_takes_arguments_of_initializing_connection(self, monkeypatch):
        # A connection that the dialect creates while another initializes it, as a
        # concurrent one can, does not change the arguments that DDL takes.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            connect_args={"location": "s3://args-location/"},
        )
        # Kept open until the checkout ends: the dialect drops the arguments
        # of a connection that has been collected.
        others = []

        @sqlalchemy.event.listens_for(engine.pool, "first_connect")
        def connect_another(dbapi_connection, connection_record):
            _, arguments = engine.dialect.create_connect_args(engine.url)
            others.append(engine.dialect.connect(**arguments, location="s3://other-location/"))

        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with engine.connect():
                pass
            assert len(others) == 1
            ddl = str(CreateTable(table).compile(engine))
        finally:
            for other in others:
                other.close()
            engine.dispose()
        assert "LOCATION 's3://args-location/shared/events/'" in ddl

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_ignores_arguments_of_rejected_connection(self, monkeypatch):
        # A first connection that fails to initialize the dialect leaves no DDL
        # options; a retry with a connection that the dialect did not create
        # keeps the URL's.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F&location=s3%3A%2F%2Furl-location%2F"
        )
        attempts = []

        @sqlalchemy.event.listens_for(engine, "do_connect")
        def connect(dialect, connection_record, cargs, cparams):
            attempts.append(None)
            if len(attempts) == 1:
                cparams["location"] = "s3://rejected-location/"
                return None
            return placeholder_connection(schema_name="shared")

        @sqlalchemy.event.listens_for(engine.pool, "first_connect")
        def reject_first(dbapi_connection, connection_record):
            if len(attempts) == 1:
                raise OperationalError("rejected")

        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with pytest.raises(sqlalchemy.exc.OperationalError):
                engine.connect()
            with engine.connect():
                pass
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-location/shared/events/'" in ddl

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_ignores_schema_of_rejected_connection(self):
        # GH-1572: a connection that fails initialize() after SQLAlchemy has set
        # default_schema_name, as a label_length above the limit does, leaves none.
        engine = create_engine(
            "awsathena+rest://athena.us-west-2.amazonaws.com/shared"
            "?location=s3%3A%2F%2Furl-location%2F",
            creator=lambda: placeholder_connection(schema_name="rejected"),
            label_length=1000,
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with pytest.raises(sqlalchemy.exc.ArgumentError):
                engine.connect()
            assert engine.dialect.default_schema_name is None
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-location/shared/events/'" in ddl

    def test_uninitialized_dialect_keeps_no_closed_connections(self):
        # A pool without an engine never initializes the dialect; the connections
        # that it closes are not kept alive.
        pool = sqlalchemy.create_pool_from_url(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            poolclass=sqlalchemy.pool.NullPool,
        )
        references = []
        for _ in range(5):
            connection = pool.connect()
            references.append(weakref.ref(connection.dbapi_connection))
            connection.close()
        del connection
        gc.collect()
        assert [reference() for reference in references] == [None] * 5

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_connect_args_keeps_first_connection_arguments(self, monkeypatch):
        # Building connection arguments again, as a caller of the public
        # create_connect_args() does, keeps those that DDL took from the first
        # connection.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            "awsathena+rest://access_key:secret_key@athena.us-west-2.amazonaws.com/shared"
            "?s3_staging_dir=s3%3A%2F%2Furl-bucket%2F",
            connect_args={"location": "s3://args-location/"},
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with engine.connect():
                pass
            engine.dialect.create_connect_args(engine.url)
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://args-location/shared/events/'" in ddl

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_create_table_with_creator_ignores_connect_args(self, monkeypatch):
        # SQLAlchemy does not pass connect_args to creator=, and neither does the
        # DDL take them: its options come from the URL.
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        engine = create_engine(
            "awsathena+rest://athena.us-west-2.amazonaws.com/shared"
            "?location=s3%3A%2F%2Furl-location%2F",
            connect_args={"location": "s3://args-location/", "file_format": "PARQUET"},
            creator=lambda: placeholder_connection(schema_name="shared"),
        )
        table = Table("events", MetaData(), Column("id", types.Integer))
        try:
            with engine.connect():
                pass
            ddl = str(CreateTable(table).compile(engine))
        finally:
            engine.dispose()
        assert "LOCATION 's3://url-location/shared/events/'" in ddl
        assert "STORED AS" not in ddl

    @pytest.mark.parametrize(
        ("schema_name", "cursor_kwargs"),
        [("shared", {"schema_name": None}), ("shared", {"schema_name": ""}), (None, {})],
        ids=["cursor_kwargs_none", "cursor_kwargs_empty", "connection_none"],
    )
    @pytest.mark.usefixtures("version_3_work_groups")
    def test_reflection_reads_default_database_without_cursor_schema(
        self, schema_name, cursor_kwargs
    ):
        # A cursor without a schema runs statements in Athena's default database,
        # so reflection reads that database instead of sending no database name.
        conn = Connection(
            region_name="us-west-2",
            s3_staging_dir="s3://bucket/path/",
            aws_access_key_id="access_key",
            aws_secret_access_key="secret_key",
            schema_name=schema_name,
            cursor_kwargs=cursor_kwargs,
        )
        databases = []
        for operation in ("GetTableMetadata", "ListTableMetadata"):
            conn.client.meta.events.register(
                f"provide-client-params.athena.{operation}",
                lambda params, operation=operation, **kwargs: databases.append(
                    (operation, params["DatabaseName"])
                ),
            )
        engine = create_engine("awsathena+rest://", creator=lambda: conn)
        try:
            with Stubber(conn.client) as stubber:
                stubber.add_response(
                    "get_table_metadata",
                    {
                        "TableMetadata": {
                            "Name": "events",
                            "Columns": [{"Name": "id", "Type": "int"}],
                        }
                    },
                )
                stubber.add_response("list_table_metadata", {"TableMetadataList": []})
                insp = sqlalchemy.inspect(engine)
                assert insp.has_table("events")
                # Comments and options look up the table separately, and find the
                # metadata cached under the same database.
                assert insp.get_table_comment("events") == {"text": None}
                assert insp.get_table_names() == []
        finally:
            engine.dispose()
        assert databases == [("GetTableMetadata", "default"), ("ListTableMetadata", "default")]

    def test_get_view_definition_reads_default_database_without_cursor_schema(self):
        executed = []

        def execute(operation, **kwargs):
            executed.append(operation)

        connection = self._view_connection(execute)
        connection.connection.schema_name = "shared"
        connection.connection.cursor_kwargs = {"schema_name": None}
        AthenaDialect().get_view_definition(connection, "v")
        assert executed == ['SHOW CREATE VIEW "default"."v";']

    @pytest.mark.parametrize(
        ("schema", "view_name", "expected"),
        [
            ('s"x', 'a"b', 'SHOW CREATE VIEW "s""x"."a""b";'),
            ("s%x", "100%", 'SHOW CREATE VIEW "s%x"."100%";'),
        ],
    )
    def test_get_view_definition_quotes_names(self, schema, view_name, expected):
        """GH-1506: a double quote in a name stays inside its identifier."""
        executed = []

        def execute(operation, **kwargs):
            executed.append(operation)

        AthenaDialect().get_view_definition(
            self._view_connection(execute), view_name, schema=schema
        )
        assert executed == [expected]

    def test_empty_information_schema_result_is_a_missing_table(self):
        # A throttled lookup that finds no columns means the table is absent, so
        # has_table() can report False instead of propagating the throttling.
        error = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
            "GetTableMetadata",
        )

        def get_table_metadata(table_name, **kwargs):
            raise OperationalError(*error.args) from error

        cursor = SimpleNamespace(
            get_table_metadata=get_table_metadata,
            execute=lambda operation, **kwargs: None,
            fetchall=list,
        )
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            catalog_name="awsdatacatalog",
            schema_name="default",
            retry_config=RetryConfig(),
            driver_connection=SimpleNamespace(
                cursor=lambda *args, **kwargs: contextlib.nullcontext(cursor),
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor),
            ),
        )
        connection = SimpleNamespace(connection=raw_connection)
        info_cache = {}

        with pytest.raises(NoSuchTableError):
            AthenaDialect()._get_columns(connection, "events", info_cache=info_cache)
        # Absence is not cached as reflected columns.
        assert info_cache == {}

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            ([], None),
            ([("1", "id", "integer", None, None)], ["id"]),
        ],
        ids=["absent", "present"],
    )
    def test_unrecognized_metadata_error_asks_information_schema(self, rows, expected):
        # A federated catalog reports a missing table in its connector's own
        # words, with no Glue error envelope to unwrap, so the code stays
        # MetadataException. Guessing "missing" from that is what turned
        # throttling into false absence; ask information_schema instead.
        error = ClientError(
            {
                "Error": {
                    "Code": "MetadataException",
                    "Message": (
                        "Failed to invoke lambda function due to "
                        "com.amazonaws.services.lambda.invoke.LambdaFunctionException: "
                        "Requested resource not found "
                        "(Service: DynamoDb, Status Code: 400, Request ID: example)"
                    ),
                }
            },
            "GetTableMetadata",
        )

        def get_table_metadata(table_name, **kwargs):
            raise OperationalError(*error.args) from error

        cursor = SimpleNamespace(
            get_table_metadata=get_table_metadata,
            execute=lambda operation, **kwargs: None,
            fetchall=lambda: rows,
        )
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            catalog_name="federated_catalog",
            schema_name="default",
            retry_config=RetryConfig(),
            driver_connection=SimpleNamespace(
                cursor=lambda *args, **kwargs: contextlib.nullcontext(cursor),
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor),
            ),
        )
        connection = SimpleNamespace(connection=raw_connection)

        # In the Glue Data Catalog the same error propagates instead: Glue does
        # state a missing table and a permission failure in a recognized
        # envelope, so an unrecognized one there has an unknown cause, and
        # information_schema hides a table the caller cannot see rather than
        # erroring on it.
        raw_connection.catalog_name = "AwsDataCatalog"
        with pytest.raises(OperationalError):
            AthenaDialect()._get_columns(connection, "events")
        raw_connection.catalog_name = "federated_catalog"

        if expected is None:
            with pytest.raises(NoSuchTableError):
                AthenaDialect()._get_columns(connection, "events")
        else:
            columns = AthenaDialect()._get_columns(connection, "events")
            assert [column["name"] for column in columns] == expected

    @staticmethod
    def _failing_lookup_connection(code, message, catalog_name, rows):
        error = ClientError({"Error": {"Code": code, "Message": message}}, "GetTableMetadata")
        executed = []

        def get_table_metadata(table_name, **kwargs):
            raise OperationalError(*error.args) from error

        cursor = SimpleNamespace(
            get_table_metadata=get_table_metadata,
            execute=lambda operation, **kwargs: executed.append(operation),
            fetchall=lambda: rows,
        )
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            catalog_name=catalog_name,
            schema_name="default",
            retry_config=RetryConfig(),
            driver_connection=SimpleNamespace(
                cursor=lambda *args, **kwargs: contextlib.nullcontext(cursor),
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(cursor),
            ),
        )
        return SimpleNamespace(connection=raw_connection), error, executed

    @pytest.mark.parametrize("method", ["get_table_comment", "get_table_options"])
    @pytest.mark.parametrize(
        ("code", "catalog_name", "rows", "expected", "expected_queries"),
        [
            ("MetadataException", "federated_catalog", [], NoSuchTableError, 1),
            (
                "MetadataException",
                "federated_catalog",
                [("1", "id", "integer", None, None)],
                OperationalError,
                1,
            ),
            # information_schema filters by Lake Formation in the Glue Data
            # Catalog, so it is not asked there.
            ("MetadataException", "AwsDataCatalog", [], OperationalError, 0),
            # Without a catalog, the lookup reads AwsDataCatalog (GH-1604).
            ("MetadataException", None, [], OperationalError, 0),
            ("MetadataException", "", [], OperationalError, 0),
            # information_schema has no comment or options, so a throttled
            # lookup of an existing table could only fail after the query.
            ("ThrottlingException", "federated_catalog", [], OperationalError, 0),
        ],
        ids=[
            "federated-absent",
            "federated-present",
            "glue",
            "glue-none",
            "glue-empty",
            "throttled",
        ],
    )
    def test_table_level_reflection_of_failed_lookup(
        self, method, code, catalog_name, rows, expected, expected_queries
    ):
        connection, error, executed = self._failing_lookup_connection(
            code,
            # The Lambda connector's words for a missing table, measured in #798.
            "Failed to invoke lambda function due to "
            "com.amazonaws.services.lambda.invoke.LambdaFunctionException: "
            "Requested resource not found "
            "(Service: DynamoDb, Status Code: 400, Request ID: example)",
            catalog_name,
            rows,
        )
        info_cache = {}

        with pytest.raises(expected) as caught:
            getattr(AthenaDialect(), method)(connection, "events", info_cache=info_cache)

        # NoSuchTableError chains the OperationalError that carries the API error.
        cause = caught.value.__cause__
        if expected is NoSuchTableError:
            cause = cause.__cause__
        assert cause is error
        assert len(executed) == expected_queries
        # A failed call caches nothing, not even the columns it found, so later
        # column reflection still asks the metadata API first.
        assert info_cache == {}

    def test_table_level_reflection_reuses_reflected_columns(self):
        # Table(autoload_with=...) reflects columns first; columns read from
        # information_schema already show the table exists.
        connection, error, executed = self._failing_lookup_connection(
            "MetadataException",
            "Unrecognized connector error",
            "federated_catalog",
            [("1", "id", "integer", None, None)],
        )
        dialect = AthenaDialect()
        info_cache = {}
        columns = dialect.get_columns(connection, "events", info_cache=info_cache)
        assert [column["name"] for column in columns] == ["id"]
        assert len(executed) == 1

        with pytest.raises(OperationalError) as caught:
            dialect.get_table_options(connection, "events", info_cache=info_cache)

        assert caught.value.__cause__ is error
        # The reflected columns answer existence, so information_schema is not asked again.
        assert len(executed) == 1

    def test_get_view_definition_propagates_a_failed_request(self):
        # A request that never ran is not a missing view. BaseCursor raises
        # DatabaseError for a failed StartQueryExecution, and DatabaseError is
        # the parent of OperationalError, so it is not caught and not reported
        # as absence.
        error = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
            "StartQueryExecution",
        )

        def execute(operation, **kwargs):
            raise DatabaseError(*error.args) from error

        with pytest.raises(DatabaseError):
            AthenaDialect().get_view_definition(self._view_connection(execute), "v")

    @staticmethod
    def _view_connection(execute):
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            schema_name="default",
            driver_connection=SimpleNamespace(
                _internal_cursor=lambda cursor_class: contextlib.nullcontext(
                    SimpleNamespace(execute=execute, fetchall=list)
                )
            ),
        )
        return SimpleNamespace(connection=raw_connection)

    def test_get_view_definition_propagates_a_failed_result_page(self):
        # execute() also fetches the first result page. A GetQueryResults call
        # that exhausts its retries there is a failed read of an existing view,
        # and must not be reported as absence.
        error = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
            "GetQueryResults",
        )

        def execute(operation, **kwargs):
            raise OperationalError(*error.args) from error

        with pytest.raises(OperationalError) as caught:
            AthenaDialect().get_view_definition(self._view_connection(execute), "v")
        assert caught.value.__cause__ is error

    @pytest.mark.parametrize(
        ("table_name", "expression"),
        [
            ("Long" + "x" * 130, "long" + "x" * 130),
            # The filter is a regular expression, so the name is escaped.
            ("Long" + "x-" * 70, "long" + "x\\-" * 70),
            # ListTableMetadata accepts at most 256 characters, so a longer
            # escaped name lists the schema without a filter.
            ("Long" + "x-" * 90, None),
        ],
        ids=["filtered", "escaped", "unfiltered"],
    )
    def test_get_table_matches_long_names_case_insensitively(self, table_name, expression):
        # GetTableMetadata rejects names over 128 characters, so the lookup lists
        # with a lowercase filter and matches the catalog's own casing.
        listed = [
            SimpleNamespace(name=None, comment="unnamed"),
            SimpleNamespace(name=f"{table_name.lower()}_suffix", comment="longer name"),
            SimpleNamespace(name=table_name.lower(), comment="long table"),
        ]
        requests = []

        def list_table_metadata(**kwargs):
            requests.append(kwargs)
            return listed

        cursor = SimpleNamespace(list_table_metadata=list_table_metadata)
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            catalog_name="other_catalog",
            schema_name="default",
            driver_connection=SimpleNamespace(cursor=lambda: contextlib.nullcontext(cursor)),
        )
        connection = SimpleNamespace(connection=raw_connection)

        assert AthenaDialect().get_table_comment(connection, table_name) == {"text": "long table"}
        # The filter bounds the listing that Athena returns.
        assert [request["expression"] for request in requests] == [expression]

    @pytest.mark.parametrize(
        ("catalog_name", "requests_", "comments"),
        [
            # Glue lowercases table names, so both spellings are one cached table.
            ("AwsDataCatalog", 1, ["events table", "events table"]),
            # Other catalogs may be case-sensitive, so each spelling is looked up.
            ("other_catalog", 2, ["Events table", "events table"]),
            # Without a catalog, the lookups read AwsDataCatalog (GH-1604).
            (None, 1, ["events table", "events table"]),
            ("", 1, ["events table", "events table"]),
        ],
        ids=["glue", "case_sensitive", "none", "empty"],
    )
    def test_table_metadata_cache_follows_catalog_case_sensitivity(
        self, catalog_name, requests_, comments
    ):
        case_sensitive = catalog_name == "other_catalog"
        requests = []

        def get_table_metadata(table_name, **kwargs):
            requests.append(table_name)
            name = table_name if case_sensitive else table_name.lower()
            return SimpleNamespace(comment=f"{name} table")

        cursor = SimpleNamespace(get_table_metadata=get_table_metadata)
        raw_connection = SimpleNamespace(
            cursor_kwargs={},
            catalog_name=catalog_name,
            schema_name="default",
            driver_connection=SimpleNamespace(cursor=lambda: contextlib.nullcontext(cursor)),
        )
        connection = SimpleNamespace(connection=raw_connection)
        dialect = AthenaDialect()
        info_cache = {}

        assert [
            dialect.get_table_comment(connection, name, info_cache=info_cache)["text"]
            for name in ("Events", "events")
        ] == comments
        assert len(requests) == requests_

    def test_insertmanyvalues_pages(self):
        engine, calls = recording_engine()
        table = Table("t", MetaData(), Column("id", types.Integer), Column("name", types.String))

        with engine.connect() as conn:
            result = conn.execute(
                table.insert(), [{"id": i, "name": f"name {i}"} for i in range(250)]
            )

        # 100 rows per statement by default, and the total row count.
        assert [(method, len(parameters) // 2) for method, _, parameters in calls] == [
            ("execute", 100),
            ("execute", 100),
            ("execute", 50),
        ]
        assert result.rowcount == 250
        _, operation, parameters = calls[-1]
        assert (
            DefaultParameterFormatter()
            .format(operation, parameters)
            .startswith("INSERT INTO t (id, name) VALUES (200, 'name 200'), (201, 'name 201'), ")
        )

    def test_insertmanyvalues_unknown_rowcount(self):
        engine, _ = recording_engine(rowcounts=[100, -1, 50])
        table = Table("t", MetaData(), Column("id", types.Integer))

        with engine.connect() as conn:
            result = conn.execute(table.insert(), [{"id": i} for i in range(250)])

        assert result.rowcount == -1

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            ("insertmanyvalues_page_size=2", [("execute", 2), ("execute", 2), ("execute", 1)]),
            ("use_insertmanyvalues=false", [("executemany", 5)]),
            (
                "use_insertmanyvalues=true&insertmanyvalues_page_size=3",
                [("execute", 3), ("execute", 2)],
            ),
        ],
    )
    def test_insertmanyvalues_url_options(self, query, expected):
        engine, calls = recording_engine(query=f"s3_staging_dir=s3://bucket/path/&{query}")
        table = Table("t", MetaData(), Column("id", types.Integer))

        with engine.connect() as conn:
            result = conn.execute(table.insert(), [{"id": i} for i in range(5)])

        assert [(method, len(parameters)) for method, _, parameters in calls] == expected
        assert result.rowcount == 5
        # The options configure the dialect and never reach pyathena.connect().
        assert engine.dialect._connect_options == {
            "aws_access_key_id": None,
            "aws_secret_access_key": None,
            "region_name": "us-west-2",
            "schema_name": "default",
            "s3_staging_dir": "s3://bucket/path/",
        }

    @pytest.mark.parametrize(
        ("query", "kwargs", "expected"),
        [
            (
                "use_insertmanyvalues=true",
                {"use_insertmanyvalues": False},
                [("executemany", 5)],
            ),
            (
                "insertmanyvalues_page_size=2",
                {"insertmanyvalues_page_size": 3},
                [("execute", 3), ("execute", 2)],
            ),
            # An overridden URL value is not parsed.
            (
                "insertmanyvalues_page_size=invalid&use_insertmanyvalues=invalid",
                {"insertmanyvalues_page_size": 3, "use_insertmanyvalues": True},
                [("execute", 3), ("execute", 2)],
            ),
        ],
    )
    def test_insertmanyvalues_keyword_overrides_url(self, query, kwargs, expected):
        engine, calls = recording_engine(query=query, **kwargs)
        table = Table("t", MetaData(), Column("id", types.Integer))

        with engine.connect() as conn:
            result = conn.execute(table.insert(), [{"id": i} for i in range(5)])

        assert [(method, len(parameters)) for method, _, parameters in calls] == expected
        assert result.rowcount == 5
        assert set(engine.dialect._connect_options).isdisjoint(AthenaDialect._URL_ENGINE_OPTIONS)

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            ({"insertmanyvalues_page_size": "2"}, [("execute", 2), ("execute", 2), ("execute", 1)]),
            ({"use_insertmanyvalues": "false"}, [("executemany", 5)]),
        ],
    )
    def test_insertmanyvalues_engine_from_config(self, config, expected):
        engine, calls = recording_engine(config=config)
        table = Table("t", MetaData(), Column("id", types.Integer))

        with engine.connect() as conn:
            result = conn.execute(table.insert(), [{"id": i} for i in range(5)])

        assert [(method, len(parameters)) for method, _, parameters in calls] == expected
        assert result.rowcount == 5

    def test_insertmanyvalues_formats_rows(self):
        table = Table(
            "t",
            MetaData(),
            Column("id", types.Integer),
            Column("name", types.String),
            Column("data", types.LargeBinary),
            Column("ts", types.DateTime),
            Column("amount", types.Numeric(10, 3)),
            Column("tags", AthenaArray(types.Integer)),
            Column("scores", types.ARRAY(types.Integer)),
        )
        rows = [
            {
                "id": 1,
                "name": "it's 100%",
                "data": b"\x00\x01",
                "ts": datetime(2026, 1, 2, 3, 4, 5, 123000),
                "amount": Decimal("1.5"),
                "tags": [1, None],
                "scores": [1, 2],
            },
            {
                "id": 2,
                "name": None,
                "data": None,
                "ts": datetime(2026, 1, 2, 3, 4, 5, 123456),
                "amount": None,
                "tags": None,
                "scores": None,
            },
        ]

        assert executed_sql(table.insert(), rows) == (
            "INSERT INTO t (id, name, data, ts, amount, tags, scores) VALUES "
            "(1, 'it''s 100%', X'0001', TIMESTAMP '2026-01-02 03:04:05.123', DECIMAL '1.5', "
            "CAST(ARRAY[1, null] AS ARRAY(INTEGER)), CAST(ARRAY[1, 2] AS ARRAY(INTEGER))), "
            "(2, null, null, TIMESTAMP '2026-01-02 03:04:05.123456', null, "
            "CAST(null AS ARRAY(INTEGER)), CAST(null AS ARRAY(INTEGER)))"
        )


class TestSQLAlchemyAthena:
    @pytest.mark.parametrize(
        "engine",
        [{"driver": driver} for driver in ("rest", "pandas", "arrow", "polars", "s3fs")],
        indirect=True,
    )
    def test_native_array_results_across_cursors(self, engine):
        engine, _ = engine
        modes = (
            (False, True) if engine.dialect.driver in ("pandas", "arrow", "polars") else (False,)
        )
        for unload in modes:
            url = engine.url.update_query_dict({"unload": str(unload).lower()})
            array_engine = sqlalchemy.create_engine(url)
            try:
                with array_engine.connect() as conn:
                    result = conn.execute(
                        select(
                            sqlalchemy.literal(
                                [["001", "a,b", "null", ""], [], None],
                                AthenaArray(types.String, dimensions=2),
                            ).label("nested"),
                            sqlalchemy.literal([], AthenaArray(types.Integer)).label("empty"),
                            sqlalchemy.literal(None, AthenaArray(types.Integer)).label("missing"),
                        )
                    ).one()
                    assert tuple(result) == ([["001", "a,b", "null", ""], [], None], [], None)
            finally:
                array_engine.dispose()

    @pytest.mark.parametrize(
        "engine",
        [{"driver": "pandas", "unload": True}],
        indirect=True,
    )
    def test_ping_with_unload(self, engine):
        engine, conn = engine
        assert engine.dialect.do_ping(conn.connection.dbapi_connection) is True
        ping_engine = sqlalchemy.create_engine(engine.url, pool_pre_ping=True)
        try:
            # The second checkout of the pooled connection pings it.
            for _ in range(2):
                with ping_engine.connect() as ping_conn:
                    assert ping_conn.execute(text("SELECT 1 AS one")).scalar() == 1
        finally:
            ping_engine.dispose()

    @pytest.mark.parametrize(
        "engine",
        [
            {"driver": "rest"},
            {"driver": "pandas"},
            {"driver": "arrow"},
            {"driver": "polars"},
            {"driver": "s3fs"},
        ],
        indirect=True,
    )
    def test_basic_query(self, engine):
        engine, conn = engine
        rows = conn.execute(sqlalchemy.text("SELECT * FROM one_row")).fetchall()
        assert len(rows) == 1
        assert rows[0].number_of_rows == 1
        assert len(rows[0]) == 1

    def test_json_type(self, engine):
        engine, conn = engine
        nested = '{"user": {"id": 1, "name": "Alice"}, "scores": [95, 87, 92]}'
        scalars = '{"str": "value", "num": 42, "bool": true, "nil": null}'
        columns = {
            "obj": f"json_parse('{nested}')",
            "arr": "json_parse('[1, 2, 3]')",
            "scalars": f"json_parse('{scalars}')",
            # Athena returns a cast of text as a JSON string scalar.
            "cast_text": "CAST('{\"a\": 1}' AS JSON)",
            "missing": "CAST(NULL AS JSON)",
            # JSON text in a varchar column is decoded.
            "text_obj": "'{\"a\": 1}'",
        }
        result = conn.execute(
            select(
                *(
                    type_coerce(literal_column(expr), types.JSON).label(name)
                    for name, expr in columns.items()
                )
            )
        ).one()
        assert result._asdict() == {
            "obj": {"user": {"id": 1, "name": "Alice"}, "scores": [95, 87, 92]},
            "arr": [1, 2, 3],
            "scalars": {"str": "value", "num": 42, "bool": True, "nil": None},
            "cast_text": '{"a": 1}',
            "missing": None,
            "text_obj": {"a": 1},
        }

    def test_reflect_no_such_table(self, engine):
        engine, conn = engine
        pytest.raises(
            NoSuchTableError,
            lambda: Table("this_does_not_exist", MetaData(), autoload_with=conn),
        )
        pytest.raises(
            NoSuchTableError,
            lambda: Table(
                "this_does_not_exist",
                MetaData(schema="also_does_not_exist"),
                autoload_with=conn,
            ),
        )

    def test_reflect_table(self, engine):
        engine, conn = engine
        one_row = Table("one_row", MetaData(), autoload_with=conn)
        assert len(one_row.c) == 1
        assert one_row.c.number_of_rows is not None
        assert one_row.comment == "table comment"
        dialect_opts = one_row.dialect_options["awsathena"]
        assert "location" in dialect_opts
        assert "compression" in dialect_opts
        assert "row_format" in dialect_opts
        assert "file_format" in dialect_opts
        assert "serdeproperties" in dialect_opts
        assert "tblproperties" in dialect_opts
        assert dialect_opts["location"] == f"{ENV.s3_staging_dir}{ENV.schema}/one_row"
        assert (
            dialect_opts["row_format"]
            == "SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'"
        )
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
        )
        assert dialect_opts["serdeproperties"] == {
            "field.delim": "\t",
            "line.delim": "\n",
            "serialization.format": "\t",
        }
        assert dialect_opts["tblproperties"] is not None

    def test_reflect_table_with_schema(self, engine):
        engine, conn = engine
        one_row = Table("one_row", MetaData(schema=ENV.schema), autoload_with=conn)
        assert len(one_row.c) == 1
        assert one_row.c.number_of_rows is not None
        assert one_row.comment == "table comment"
        dialect_opts = one_row.dialect_options["awsathena"]
        assert "location" in dialect_opts
        assert "compression" in dialect_opts
        assert "row_format" in dialect_opts
        assert "file_format" in dialect_opts
        assert "serdeproperties" in dialect_opts
        assert "tblproperties" in dialect_opts
        assert dialect_opts["location"] == f"{ENV.s3_staging_dir}{ENV.schema}/one_row"
        assert (
            dialect_opts["row_format"]
            == "SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'"
        )
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
        )
        assert dialect_opts["serdeproperties"] == {
            "field.delim": "\t",
            "line.delim": "\n",
            "serialization.format": "\t",
        }
        assert dialect_opts["tblproperties"] is not None

    def test_reflect_table_include_columns(self, engine):
        engine, conn = engine
        one_row_complex = Table("one_row_complex", MetaData(schema=ENV.schema))
        insp = sqlalchemy.inspect(engine)
        insp.reflect_table(
            one_row_complex,
            include_columns=["col_int"],
            exclude_columns=[],
            resolve_fks=True,
        )
        assert len(one_row_complex.c) == 1
        assert one_row_complex.c.col_int is not None
        pytest.raises(AttributeError, lambda: one_row_complex.c.col_tinyint)

    def test_partition_table_columns(self, engine):
        engine, conn = engine
        partition_table = Table("partition_table", MetaData(schema=ENV.schema), autoload_with=conn)
        assert len(partition_table.columns) == 2
        assert "a" in partition_table.columns
        assert "b" in partition_table.columns

    def test_unicode(self, engine):
        engine, conn = engine
        unicode_str = "密林"
        returned_str = conn.execute(
            sqlalchemy.select(expression.bindparam("あまぞん", unicode_str, type_=types.String()))
        ).scalar()
        assert returned_str == unicode_str

    def test_reflect_schemas(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        schemas = insp.get_schema_names()
        assert ENV.schema in schemas
        assert "default" in schemas

    def test_get_table_names(self, engine):
        engine, conn = engine
        meta = MetaData(schema=ENV.schema)
        meta.reflect(bind=engine)
        # With schema specified, table names are schema-qualified
        schema_qualified_one_row = f"{ENV.schema}.one_row"
        schema_qualified_one_row_complex = f"{ENV.schema}.one_row_complex"
        schema_qualified_view_one_row = f"{ENV.schema}.view_one_row"
        assert schema_qualified_one_row in meta.tables
        assert schema_qualified_one_row_complex in meta.tables
        assert schema_qualified_view_one_row not in meta.tables

        insp = sqlalchemy.inspect(engine)
        assert "many_rows" in insp.get_table_names(schema=ENV.schema)

    def test_get_view_names(self, engine):
        engine, conn = engine
        meta = MetaData(schema=ENV.schema)
        meta.reflect(bind=engine, views=True)
        # With schema specified, table names are schema-qualified
        schema_qualified_one_row = f"{ENV.schema}.one_row"
        schema_qualified_one_row_complex = f"{ENV.schema}.one_row_complex"
        schema_qualified_view_one_row = f"{ENV.schema}.view_one_row"
        assert schema_qualified_one_row in meta.tables
        assert schema_qualified_one_row_complex in meta.tables
        assert schema_qualified_view_one_row in meta.tables

        insp = sqlalchemy.inspect(engine)
        actual = insp.get_view_names(schema=ENV.schema)
        assert "one_row" not in actual
        assert "one_row_complex" not in actual
        assert "view_one_row" in actual

    def test_get_table_comment(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        actual = insp.get_table_comment("one_row", schema=ENV.schema)
        assert actual == {"text": "table comment"}

    def test_get_table_options(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        actual = insp.get_table_options("parquet_with_compression", schema=ENV.schema)
        assert (
            actual["awsathena_location"]
            == f"{ENV.s3_staging_dir}{ENV.schema}/parquet_with_compression"
        )
        assert actual["awsathena_compression"] == "SNAPPY"
        assert (
            actual["awsathena_row_format"]
            == "SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'"
        )
        assert (
            actual["awsathena_file_format"]
            == "INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'"
        )
        assert actual["awsathena_serdeproperties"] == {
            "serialization.format": "1",
        }
        assert actual["awsathena_tblproperties"] is not None

    def test_has_table(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        assert insp.has_table("one_row", schema=ENV.schema)
        assert not insp.has_table("this_table_does_not_exist", schema=ENV.schema)

    def test_get_columns(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        actual = insp.get_columns(table_name="one_row", schema=ENV.schema)[0]
        assert actual["name"] == "number_of_rows"
        assert isinstance(actual["type"], types.INTEGER)
        assert actual["nullable"]
        assert actual["default"] is None
        assert not actual["autoincrement"]
        assert actual["comment"] == "some comment"

    def test_throttled_reflection_reads_glue(self, engine, monkeypatch):
        engine, conn = engine
        # Existing tables with a comment, compression and partitions, so the
        # comparison covers each derived option without extra DDL.
        tables = ["one_row", "parquet_with_compression", "partition_table"]

        def reflect():
            # A fresh Inspector each time, so nothing is served from its cache;
            # table-level reflection runs before listings would seed it.
            insp = sqlalchemy.inspect(conn)
            return (
                {
                    t: (
                        insp.get_table_comment(t, schema=ENV.schema),
                        insp.get_table_options(t, schema=ENV.schema),
                    )
                    for t in tables
                },
                insp.get_table_names(schema=ENV.schema),
                insp.get_view_names(schema=ENV.schema),
                # Other runs create and drop schemas concurrently, so only this
                # run's schema is compared.
                ENV.schema in insp.get_schema_names(),
            )

        expected = reflect()
        calls = throttle_metadata_api(conn.connection.driver_connection.client, monkeypatch)

        assert reflect() == expected
        # Each request was refused once and answered by Glue without retrying.
        assert sorted(calls) == sorted(
            ["get_table_metadata"] * len(tables) + ["list_table_metadata", "list_databases"]
        )

    @requires_s3_tables
    @pytest.mark.parametrize("engine", [{"catalog_name": ENV.s3tables_catalog}], indirect=True)
    def test_throttled_s3tables_reflection_reads_glue(self, engine, monkeypatch):
        engine, conn = engine
        schema = ENV.s3tables_namespace
        table_name = unique_s3tables_table_name("test_throttled_s3tables_reflection")
        conn.execute(
            text(
                f"CREATE TABLE {schema}.{table_name} (a INT, b STRING) "
                "PARTITIONED BY (b) TBLPROPERTIES ('table_type'='ICEBERG')"
            )
        )
        try:

            def reflect():
                insp = sqlalchemy.inspect(conn)
                return (
                    insp.get_table_options(table_name, schema=schema),
                    table_name in insp.get_table_names(schema=schema),
                )

            expected = reflect()
            calls = throttle_metadata_api(conn.connection.driver_connection.client, monkeypatch)

            # Glue addresses the table-bucket catalog by its Athena name.
            assert reflect() == expected
            assert expected[1]
            assert sorted(calls) == ["get_table_metadata", "list_table_metadata"]
        finally:
            monkeypatch.undo()
            conn.execute(text(f"DROP TABLE IF EXISTS {schema}.{table_name}"))

    # Reflection reads these rows through the dialect's own API cursor, which
    # every cursor type shares, so PandasCursor with UNLOAD stands for
    # all of them. The Glue fallback is off so that a throttled lookup in
    # AwsDataCatalog reaches information_schema.
    @pytest.mark.parametrize(
        "engine",
        [{"driver": "pandas", "glue_metadata_fallback": "false", "unload": "true"}],
        indirect=True,
    )
    def test_throttled_columns_with_unload_cursor(self, engine, monkeypatch):
        engine, conn = engine
        # A per-case table, not a shared one created with checkfirst: this suite
        # already contends for Athena's account-wide metadata API limit, and
        # checkfirst would spend one GetTableMetadata call per case to save a
        # DDL query that costs no metadata capacity at all.
        table_name = f"test_throttled_columns_{uuid.uuid4().hex[:8]}"
        Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_int", types.Integer, comment="identifier"),
            Column("col_string", types.String),
            Column("dt", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
        ).create(bind=conn)

        raw_connection = conn.connection.driver_connection
        # The engine really is configured with UNLOAD; the assertion below then
        # means the dialect ignored it, not that it never arrived.
        assert raw_connection.cursor_kwargs.get("unload", False) is True
        error = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
            "GetTableMetadata",
        )

        def fail_metadata(**kwargs):
            raise error

        # The retry policy is left alone: the fallback must not wait for it.
        monkeypatch.setattr(raw_connection.client, "get_table_metadata", fail_metadata)
        queries = []

        def record_query(params, **kwargs):
            queries.append(params["QueryString"])

        event = "provide-client-params.athena.StartQueryExecution"
        raw_connection.client.meta.events.register(event, record_query)
        try:
            # Inspect conn, not engine, which would open an unpatched connection.
            insp = sqlalchemy.inspect(conn)
            assert insp.has_table(table_name, schema=ENV.schema)
            columns = insp.get_columns(table_name, schema=ENV.schema)
        finally:
            raw_connection.client.meta.events.unregister(event, record_query)

        # Reflection issued the fallback and nothing else, and it ran as a plain
        # query even where the engine asked for UNLOAD: the dialect parses these
        # rows itself, so it uses an API cursor. The count is not pinned, since a
        # throttled StartQueryExecution is retried through the same client hook.
        assert queries
        for query in queries:
            assert "FROM information_schema.columns" in query
            assert not query.strip().startswith("UNLOAD (")

        # The fallback query has no ORDER BY, so this order comes from the
        # client-side ordinal_position sort, and a column with no comment has to
        # arrive as None for every cursor class.
        assert [column["name"] for column in columns] == ["col_int", "col_string", "dt"]
        assert [column["comment"] for column in columns] == ["identifier", None, None]
        assert [column["dialect_options"]["awsathena_partition"] for column in columns] == [
            None,
            None,
            True,
        ]
        # Athena reports a Hive STRING as unbounded varchar in information_schema,
        # and the fallback maps it back, so the types match the metadata API's.
        assert [type(column["type"]) for column in columns] == [
            types.INTEGER,
            types.String,
            types.String,
        ]

    # The definition is read through the dialect's own API cursor, which every
    # cursor type shares, so PandasCursor with UNLOAD stands for all of them.
    @pytest.mark.parametrize("engine", [{"driver": "pandas", "unload": "true"}], indirect=True)
    def test_get_view_definition_with_unload_cursor(self, engine):
        engine, conn = engine
        # Athena formats this definition with a blank line. Read through PandasCursor
        # or PolarsCursor, the blank line arrived as NaN or None, and joining the
        # lines raised TypeError; through ArrowCursor, the line was dropped.
        view_name = f"test_view_definition_{uuid.uuid4().hex[:8]}"
        conn.execute(
            text(
                f"CREATE OR REPLACE VIEW {ENV.schema}.{view_name} AS "
                "WITH t AS (SELECT 1 AS a, 'x' AS b) "
                "SELECT a, b FROM t UNION ALL SELECT 2, 'y'"
            )
        )
        raw_connection = conn.connection.driver_connection
        try:
            definition = sqlalchemy.inspect(conn).get_view_definition(view_name, schema=ENV.schema)
            # What Athena actually returned, row by row, independent of the
            # dialect. Comparing against this catches a partial loss too.
            with (
                Connection(
                    session=raw_connection.session,
                    s3_staging_dir=raw_connection.s3_staging_dir,
                    work_group=raw_connection.work_group,
                ) as baseline,
                baseline.cursor() as cursor,
            ):
                cursor.execute(f'SHOW CREATE VIEW "{ENV.schema}"."{view_name}";')
                rows = [row[0] for row in cursor.fetchall()]
        finally:
            conn.execute(text(f"DROP VIEW IF EXISTS {ENV.schema}.{view_name}"))

        # Content the baseline cannot vouch for itself, since it is read through
        # the same API cursor path the dialect now uses.
        assert definition.startswith("CREATE VIEW")
        assert "UNION ALL" in definition
        if not any(row is None or not row.strip() for row in rows):
            # The blank line is Athena's formatting, not the dialect's, so its
            # absence means this case can no longer reach the defect.
            pytest.skip(f"Athena formatted this view without a blank line: {rows!r}")
        assert definition == "\n".join(row or "" for row in rows)

    def test_truediv_decimal(self, engine):
        engine, conn = engine
        decimal = types.DECIMAL(10, 2)
        large = sqlalchemy.cast(literal_column("99999999.99"), types.Numeric(10, 2))
        small = sqlalchemy.cast(literal_column("0.15"), types.Numeric(10, 2))
        one = sqlalchemy.cast(literal_column("1"), types.Numeric(10, 2))
        row = conn.execute(
            select(
                literal_column("5.52", decimal) / literal_column("2.4", decimal),
                sqlalchemy.literal(Decimal("5.52")) / sqlalchemy.literal(Decimal("2.4")),
                # SQLAlchemy gives the bind the column's NUMERIC(10, 2).
                literal_column("5.52", types.Numeric(10, 2)) / Decimal("1.2345"),
                # SQLAlchemy types the sum NUMERIC(10, 2); Athena types it decimal(11, 2).
                (large + large) / literal_column("2", types.Integer()),
                # SQLAlchemy types the product NUMERIC(10, 2); Athena types it decimal(20, 4).
                (small * small) / one,
                # Rendered inline when the statement runs, as DECIMAL literals.
                sqlalchemy.literal(Decimal("5.52"), literal_execute=True)
                / sqlalchemy.literal(Decimal("2.4"), literal_execute=True),
                sqlalchemy.literal(Decimal("5"), literal_execute=True)
                / sqlalchemy.literal(Decimal("2"), literal_execute=True),
            )
        ).one()
        # Each quotient has the larger scale of its operands, and a quotient of
        # two operands with scale 0 is rounded to an integer.
        assert [str(value) for value in row] == [
            "2.30",
            "2.30",
            "4.4714",
            "99999999.99",
            "0.0225",
            "2.30",
            "3",
        ]

    def test_truediv_type_decorator(self, engine):
        engine, conn = engine
        row = conn.execute(
            select(
                literal_column("5", decorated(types.Integer()))
                / literal_column("2", types.Integer()),
                literal_column("1", types.Integer())
                / literal_column("3", decorated(types.Float())),
            )
        ).one()
        # Each TypeDecorator divides as its impl type, so both quotients are DOUBLE.
        assert list(row) == [2.5, 1 / 3]

    def test_char_length(self, engine):
        engine, conn = engine
        one_row_complex = Table("one_row_complex", MetaData(schema=ENV.schema), autoload_with=conn)
        result = conn.execute(
            sqlalchemy.select(sqlalchemy.func.char_length(one_row_complex.c.col_string))
        ).scalar()
        assert result == len("a string")

    def test_filter_func(self, engine):
        engine, conn = engine
        one_row_complex = Table("one_row_complex", MetaData(schema=ENV.schema), autoload_with=conn)
        result = conn.execute(
            sqlalchemy.select(
                sqlalchemy.func.filter(
                    one_row_complex.c.col_array, sqlalchemy.literal("x -> x > 1")
                )
            )
        ).scalar()
        # col_array is [1, 2].
        assert result == [2]

    def test_reflect_select(self, engine):
        engine, conn = engine
        one_row_complex = Table("one_row_complex", MetaData(schema=ENV.schema), autoload_with=conn)
        assert len(one_row_complex.c) == 16
        assert isinstance(one_row_complex.c.col_string, Column)
        rows = conn.execute(one_row_complex.select()).fetchall()
        assert len(rows) == 1
        assert list(rows[0]) == [
            True,
            127,
            32767,
            2147483647,
            9223372036854775807,
            0.5,
            0.25,
            "a string",
            "varchar",
            datetime(2017, 1, 1, 0, 0, 0),
            date(2017, 1, 2),
            b"123",
            [1, 2],
            {"1": "2", "3": "4"},  # map type now converted to dict
            {"a": "1", "b": "2"},  # row type now converted to dict
            Decimal("0.1"),
        ]
        assert isinstance(one_row_complex.c.col_boolean.type, types.BOOLEAN)
        assert isinstance(one_row_complex.c.col_tinyint.type, TINYINT)
        assert isinstance(one_row_complex.c.col_smallint.type, types.SMALLINT)
        assert isinstance(one_row_complex.c.col_int.type, types.INTEGER)
        assert isinstance(one_row_complex.c.col_bigint.type, types.BIGINT)
        assert isinstance(one_row_complex.c.col_float.type, types.FLOAT)
        assert isinstance(one_row_complex.c.col_double.type, types.DOUBLE)
        assert isinstance(one_row_complex.c.col_string.type, types.String)
        assert isinstance(one_row_complex.c.col_varchar.type, types.VARCHAR)
        assert one_row_complex.c.col_varchar.type.length == 10
        assert isinstance(one_row_complex.c.col_timestamp.type, types.TIMESTAMP)
        assert isinstance(one_row_complex.c.col_date.type, types.DATE)
        assert isinstance(one_row_complex.c.col_binary.type, types.BINARY)
        assert isinstance(one_row_complex.c.col_array.type, AthenaArray)
        assert isinstance(one_row_complex.c.col_array.type.item_type, types.INTEGER)
        assert isinstance(one_row_complex.c.col_map.type, AthenaMap)
        assert isinstance(one_row_complex.c.col_map.type.key_type, types.INTEGER)
        assert isinstance(one_row_complex.c.col_map.type.value_type, types.INTEGER)
        assert isinstance(one_row_complex.c.col_struct.type, AthenaStruct)
        assert list(one_row_complex.c.col_struct.type.fields) == ["a", "b"]
        assert isinstance(one_row_complex.c.col_struct.type.fields["a"], types.INTEGER)
        ddl = str(CreateTable(one_row_complex).compile(dialect=engine.dialect))
        assert "\tcol_map MAP<INT, INT>,\n" in ddl
        assert "\tcol_struct STRUCT<a:INT, b:INT>,\n" in ddl
        assert isinstance(
            one_row_complex.c.col_decimal.type,
            types.DECIMAL,
        )
        assert one_row_complex.c.col_decimal.type.precision == 10
        assert one_row_complex.c.col_decimal.type.scale == 1

    def test_select_offset_limit(self, engine):
        engine, conn = engine
        many_rows = Table("many_rows", MetaData(schema=ENV.schema), autoload_with=conn)
        rows = conn.execute(many_rows.select().offset(10).limit(5)).fetchall()
        assert rows == [(i,) for i in range(10, 15)]

    def test_reserved_words(self):
        """Presto uses double quotes, not backticks"""
        fake_table = Table("bernoulli", MetaData(), Column("current_catalog", types.String()))
        query = (
            fake_table.select()
            .where(fake_table.c.current_catalog == "a")
            .compile(dialect=AthenaRestDialect())
            .string
        )
        assert '"bernoulli"' in query
        assert '"current_catalog"' in query
        assert "`bernoulli`" not in query
        assert "`current_catalog`" not in query

    @pytest.mark.parametrize(
        "word",
        [
            "alter",
            "json_array",
            "json_exists",
            "json_object",
            "json_query",
            "json_table",
            "json_value",
            "listagg",
            "skip",
            "trim",
        ],
    )
    def test_trino_reserved_words(self, word):
        # Trino reserved words that Athena rejects unquoted (GH-1634).
        table = Table(word, MetaData(), Column(word, types.Integer()))
        query = str(select(table.c[word]).compile(dialect=AthenaRestDialect()))
        assert f'"{word}"."{word}"' in query

    def test_get_column_type(self):
        dialect = AthenaRestDialect()
        assert isinstance(dialect._get_column_type("boolean"), types.BOOLEAN)
        assert isinstance(dialect._get_column_type("tinyint"), TINYINT)
        assert isinstance(dialect._get_column_type("smallint"), types.SMALLINT)
        assert isinstance(dialect._get_column_type("integer"), types.INTEGER)
        assert isinstance(dialect._get_column_type("int"), types.INTEGER)
        assert isinstance(dialect._get_column_type("bigint"), types.BIGINT)
        assert isinstance(dialect._get_column_type("float"), types.FLOAT)
        assert isinstance(dialect._get_column_type("double"), types.DOUBLE)
        assert isinstance(dialect._get_column_type("real"), types.FLOAT)
        assert isinstance(dialect._get_column_type("string"), types.String)
        assert isinstance(dialect._get_column_type("varchar"), types.VARCHAR)
        varchar_with_args = dialect._get_column_type("varchar(10)")
        assert isinstance(varchar_with_args, types.VARCHAR)
        assert varchar_with_args.length == 10
        assert isinstance(dialect._get_column_type("timestamp"), types.TIMESTAMP)
        assert isinstance(dialect._get_column_type("date"), types.DATE)
        assert isinstance(dialect._get_column_type("binary"), types.BINARY)
        assert isinstance(dialect._get_column_type("array<integer>"), AthenaArray)
        assert isinstance(dialect._get_column_type("map<int, int>"), AthenaMap)
        struct = dialect._get_column_type("struct<a: int, b: int>")
        assert isinstance(struct, AthenaStruct)
        assert list(struct.fields) == ["a", "b"]
        row = dialect._get_column_type("row<name: string, age: int>")
        assert isinstance(row, AthenaStruct)
        assert list(row.fields) == ["name", "age"]
        decimal_with_args = dialect._get_column_type("decimal(10,1)")
        assert isinstance(decimal_with_args, types.DECIMAL)
        assert decimal_with_args.precision == 10
        assert decimal_with_args.scale == 1
        assert isinstance(dialect._get_column_type("json"), types.JSON)

    def test_contain_percents_character_query(self, engine):
        engine, conn = engine
        select = sqlalchemy.text(
            """
            SELECT date_parse('20191030', '%Y%m%d')
            """
        )
        table_expression = TextualSelect(select, []).cte()

        query = sqlalchemy.select("*").select_from(table_expression)
        result = conn.execute(query)
        assert result.fetchall() == [(datetime(2019, 10, 30),)]

        query_with_limit = sqlalchemy.select("*").select_from(table_expression).limit(1)
        result_with_limit = conn.execute(query_with_limit)
        assert result_with_limit.fetchall() == [(datetime(2019, 10, 30),)]

    def test_query_with_parameter(self, engine):
        engine, conn = engine
        select = sqlalchemy.text(
            """
            SELECT :word
            """
        )
        table_expression = TextualSelect(select.bindparams(word="cat"), []).cte()

        query = sqlalchemy.select("*").select_from(table_expression)
        result = conn.execute(query)
        assert result.fetchall() == [("cat",)]

        query_with_limit = sqlalchemy.select("*").select_from(table_expression).limit(1)
        result_with_limit = conn.execute(query_with_limit)
        assert result_with_limit.fetchall() == [("cat",)]

    def test_contain_percents_character_query_with_parameter(self, engine):
        engine, conn = engine
        select1 = sqlalchemy.text(
            """
            SELECT date_parse('20191030', '%Y%m%d'), :word
            """
        )
        table_expression1 = TextualSelect(select1.bindparams(word="cat"), []).cte()

        query1 = sqlalchemy.select("*").select_from(table_expression1)
        result1 = conn.execute(query1)
        assert result1.fetchall() == [(datetime(2019, 10, 30), "cat")]

        query_with_limit1 = sqlalchemy.select("*").select_from(table_expression1).limit(1)
        result_with_limit1 = conn.execute(query_with_limit1)
        assert result_with_limit1.fetchall() == [(datetime(2019, 10, 30), "cat")]

        select2 = sqlalchemy.text(
            """
            SELECT col_string, :param FROM one_row_complex
            WHERE col_string LIKE 'a%' OR col_string LIKE :param
            """
        )
        table_expression2 = TextualSelect(select2.bindparams(param="b%"), []).cte()

        query2 = sqlalchemy.select("*").select_from(table_expression2)
        result2 = conn.execute(query2)
        assert result2.fetchall() == [("a string", "b%")]

        query_with_limit2 = sqlalchemy.select("*").select_from(table_expression2).limit(1)
        result_with_limit2 = conn.execute(query_with_limit2)
        assert result_with_limit2.fetchall() == [("a string", "b%")]

    @pytest.mark.parametrize(
        "engine",
        [{"file_format": "parquet", "compression": "snappy"}],
        indirect=["engine"],
    )
    def test_to_sql_parquet(self, engine):
        engine, conn = engine
        table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
        df = pd.DataFrame(
            {
                "col_int": np.int32([1]),
                "col_bigint": np.int64([12345]),
                "col_float": np.float32([1.0]),
                "col_double": np.float64([1.2345]),
                "col_string": ["a"],
                "col_boolean": np.bool_([True]),
                "col_timestamp": [datetime(2020, 1, 1, 0, 0, 0)],
                "col_date": [date(2020, 12, 31)],
            }
        )
        # Explicitly specify column order
        df = df[
            [
                "col_int",
                "col_bigint",
                "col_float",
                "col_double",
                "col_string",
                "col_boolean",
                "col_timestamp",
                "col_date",
            ]
        ]
        df.to_sql(
            table_name,
            engine,
            schema=ENV.schema,
            index=False,
            if_exists="replace",
            method="multi",
        )

        table = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)
        assert conn.execute(table.select()).fetchall() == [
            (
                1,
                12345,
                1.0,
                1.2345,
                "a",
                True,
                datetime(2020, 1, 1, 0, 0, 0),
                date(2020, 12, 31),
            )
        ]

    @pytest.mark.parametrize(
        "engine",
        [
            {
                "row_format": "SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'",
                "serdeproperties": "'ignore.malformed.json'='1'",
            }
        ],
        indirect=["engine"],
    )
    def test_to_sql_json(self, engine):
        engine, conn = engine
        table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
        df = pd.DataFrame(
            {
                "col_int": np.int32([1]),
                "col_bigint": np.int64([12345]),
                "col_float": np.float32([1.0]),
                "col_double": np.float64([1.2345]),
                "col_string": ["a"],
                "col_boolean": np.bool_([True]),
                "col_timestamp": [datetime(2020, 1, 1, 0, 0, 0)],
                "col_date": [date(2020, 12, 31)],
            }
        )
        # Explicitly specify column order
        df = df[
            [
                "col_int",
                "col_bigint",
                "col_float",
                "col_double",
                "col_string",
                "col_boolean",
                "col_timestamp",
                "col_date",
            ]
        ]
        df.to_sql(
            table_name,
            engine,
            schema=ENV.schema,
            index=False,
            if_exists="replace",
            method="multi",
        )

        table = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)
        assert conn.execute(table.select()).fetchall() == [
            (
                1,
                12345,
                1.0,
                1.2345,
                "a",
                True,
                datetime(2020, 1, 1, 0, 0, 0),
                date(2020, 12, 31),
            )
        ]

    @pytest.mark.parametrize(
        "engine",
        [
            {
                "file_format": "parquet",
                "compression": "snappy",
                "bucket_count": 5,
                "partition": "col_int,col_string",
                # INSERT is not supported for bucketed tables
            }
        ],
        indirect=["engine"],
    )
    def test_to_sql_column_options(self, engine):
        engine, conn = engine
        table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
        df = pd.DataFrame(
            {
                "col_bigint": np.int64([12345]),
                "col_float": np.float32([1.0]),
                "col_double": np.float64([1.2345]),
                "col_boolean": np.bool_([True]),
                "col_timestamp": [datetime(2020, 1, 1, 0, 0, 0)],
                "col_date": [date(2020, 12, 31)],
                # partitions
                "col_int": np.int32([1]),
                "col_string": ["a"],
            }
        )
        # Explicitly specify column order
        df = df[
            [
                "col_bigint",
                "col_float",
                "col_double",
                "col_boolean",
                "col_timestamp",
                "col_date",
                # partitions
                "col_int",
                "col_string",
            ]
        ]
        df.to_sql(
            table_name,
            engine,
            schema=ENV.schema,
            index=False,
            if_exists="replace",
            method="multi",
        )

        table = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)
        assert conn.execute(table.select()).fetchall() == [
            (
                12345,
                1.0,
                1.2345,
                True,
                datetime(2020, 1, 1, 0, 0, 0),
                date(2020, 12, 31),
                # partitions
                1,
                "a",
            )
        ]

    @pytest.mark.parametrize(
        "offline_engine",
        [
            {
                "kill_on_interrupt": "false",
                "result_reuse_enable": "true",
                "poll_interval": "0.5",
                "result_reuse_minutes": "10",
            }
        ],
        indirect=True,
        ids=["engine0"],
    )
    def test_url_sets_connection_options(self, offline_engine):
        _, conn = offline_engine
        connection = conn.connection.driver_connection
        assert connection.kill_on_interrupt is False
        assert connection.result_reuse_enable is True
        assert connection.poll_interval == 0.5
        assert connection.result_reuse_minutes == 10

    @pytest.mark.usefixtures("version_3_work_groups")
    def test_url_options_reach_sts_and_clients(self, offline_aws_config, monkeypatch):
        # The URL values are strings: unconverted, verify's "false" would be taken
        # as a CA bundle path, use_ssl would stay the string "true", and "1800"
        # would fail the connection.
        sts = STSResponder()
        created = record_client_arguments(monkeypatch, "verify", "use_ssl")
        url = sqlalchemy.engine.URL.create(
            "awsathena+rest",
            username="access_key",
            password="secret_key",
            host="athena.us-east-1.amazonaws.com",
            port=443,
            database="default",
            query={
                "s3_staging_dir": "s3://bucket/path/",
                "role_arn": "arn:aws:iam::123456789012:role/role",
                "duration_seconds": "1800",
                "verify": "false",
                "use_ssl": "true",
            },
        )
        engine = create_engine(url, connect_args={"botocore_session": sts.botocore_session})
        try:
            with engine.connect():
                pass
        finally:
            engine.dispose()

        assert [(r["Action"], r["DurationSeconds"]) for r in sts.requests] == [
            ("AssumeRole", "1800")
        ]
        expected = {"verify": False, "use_ssl": True}
        assert {"sts", "athena"} <= created.keys()
        assert created == {name: [expected] * len(calls) for name, calls in created.items()}

    def test_datetime_microseconds_through_casts(self, engine):
        engine, conn = engine
        value = datetime(2017, 1, 1, 12, 0, 0, 789012)
        # ARRAY values and casts go through a CAST to TIMESTAMP(6).
        items = expression.literal([value], AthenaArray(types.DateTime))
        text_value = expression.literal("2017-01-01 12:00:00.789012", types.String)
        stmt = select(
            items,
            expression.cast(text_value, types.DateTime),
            expression.cast(text_value, AthenaTimestamp(precision=3)),
        )
        assert tuple(conn.execute(stmt).one()) == (
            [value],
            value,
            datetime(2017, 1, 1, 12, 0, 0, 789000),
        )

    def test_create_table(self, engine):
        engine, conn = engine
        table_name = "test_create_table"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.String(10)),
            schema=ENV.schema,
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}",
        )
        insp = sqlalchemy.inspect(engine)
        table.create(bind=conn)
        assert insp.has_table(table_name, schema=ENV.schema)

    def test_create_table_location(self, offline_engine):
        engine, conn = offline_engine
        table_name = "test_create_table_location"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            awsathena_location=f"s3://path/to/{ENV.schema}/{table_name}",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
        )
        actual = CreateTable(table).compile(bind=conn)
        # If there is no `/` at the end of the `awsathena_location`, it will be appended.
        assert str(actual) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            STORED AS PARQUET
            LOCATION 's3://path/to/{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'parquet.compression' = 'SNAPPY'
            )
            """
        )

    def test_create_table_bucketing(self, engine):
        engine, conn = engine
        table_name = "test_create_table_bucketing"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.VARCHAR(10), awsathena_cluster=True),
            Column("col_2", types.Integer, awsathena_cluster=True),
            Column("col_3", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_bucket_count=5,
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_1 VARCHAR(10),
            \tcol_2 INT
            )
            PARTITIONED BY (
            \tcol_3 STRING
            )
            CLUSTERED BY (
            \tcol_1,
            \tcol_2
            ) INTO 5 BUCKETS
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert (
            dialect_opts["row_format"]
            == "SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'"
        )
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
        )
        # TODO The metadata retrieved from the API does not seem to include bucketing information.

    @pytest.mark.parametrize(
        "engine",
        [
            {
                "file_format": "PARQUET",
                "compression": "SNAPPY",
                "bucket_count": 5,
                "partition": "test_create_table_conn_str.col_3",
                "cluster": "col_1,test_create_table_conn_str.col_2",
            }
        ],
        indirect=["engine"],
    )
    def test_create_table_conn_str(self, engine):
        engine, conn = engine
        table_name = "test_create_table_conn_str"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.VARCHAR(10)),
            Column("col_2", types.Integer),
            Column("col_3", types.String),
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_1 VARCHAR(10),
            \tcol_2 INT
            )
            PARTITIONED BY (
            \tcol_3 STRING
            )
            CLUSTERED BY (
            \tcol_1,
            \tcol_2
            ) INTO 5 BUCKETS
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'parquet.compression' = 'SNAPPY'
            )
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["compression"] == "SNAPPY"
        assert (
            dialect_opts["row_format"]
            == "SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'"
        )
        assert (
            dialect_opts["file_format"]
            == "INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'"
        )
        assert actual.c.col_3.dialect_options["awsathena"]["partition"]

    def test_create_table_csv(self, engine):
        engine, conn = engine
        table_name = "test_create_table_csv"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_row_format="SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'",
            awsathena_serdeproperties={
                "separatorChar": ",",
                "escapeChar": "\\",
            },
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
            WITH SERDEPROPERTIES (
            \t'separatorChar' = ',',
            \t'escapeChar' = '\\\\'
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["row_format"] == "SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'"
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
        )
        assert dialect_opts["serdeproperties"]["separatorChar"] == ","
        assert dialect_opts["serdeproperties"]["escapeChar"] == "\\"
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_grok(self, engine):
        engine, conn = engine
        table_name = "test_create_table_grok"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_row_format="SERDE 'com.amazonaws.glue.serde.GrokSerDe'",
            awsathena_serdeproperties={
                "input.grokCustomPatterns": "POSTFIX_QUEUEID [0-9A-F]{7,12}",
                "input.format": "%{SYSLOGBASE} %{POSTFIX_QUEUEID:queue_id}: "
                "%{GREEDYDATA:syslog_message}",
            },
            awsathena_file_format="INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            ROW FORMAT SERDE 'com.amazonaws.glue.serde.GrokSerDe'
            WITH SERDEPROPERTIES (
            \t'input.grokCustomPatterns' = 'POSTFIX_QUEUEID [0-9A-F]{{7,12}}',
            \t'input.format' = '%%{{SYSLOGBASE}} %%{{POSTFIX_QUEUEID:queue_id}}: \
%%{{GREEDYDATA:syslog_message}}'
            )
            STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' \
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["row_format"] == "SERDE 'com.amazonaws.glue.serde.GrokSerDe'"
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
        )
        assert (
            dialect_opts["serdeproperties"]["input.grokCustomPatterns"]
            == "POSTFIX_QUEUEID [0-9A-F]{7,12}"
        )
        assert (
            dialect_opts["serdeproperties"]["input.format"]
            == "%{SYSLOGBASE} %{POSTFIX_QUEUEID:queue_id}: "
            "%{GREEDYDATA:syslog_message}"
        )
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_property_values(self, engine):
        engine, conn = engine
        table_name = "test_create_table_property_values"
        serde_properties = {
            "field.delim": "\t",
            "custom.quote": "it's",
            "custom.pattern": "^\\d+%$",
        }
        table_properties = {"custom.note": "it's 100% \\ done"}
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col", types.VARCHAR(10)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_row_format="SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'",
            awsathena_serdeproperties=dict(serde_properties),
            awsathena_tblproperties=dict(table_properties),
        )
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        # Reflection also returns properties that Athena adds.
        actual_serde = actual.dialect_options["awsathena"]["serdeproperties"]
        actual_table = actual.dialect_options["awsathena"]["tblproperties"]
        assert {k: actual_serde.get(k) for k in serde_properties} == serde_properties
        assert {k: actual_table.get(k) for k in table_properties} == table_properties

    def test_create_table_json(self, engine):
        engine, conn = engine
        table_name = "test_create_table_json"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_row_format="SERDE 'org.openx.data.jsonserde.JsonSerDe'",
            awsathena_serdeproperties={
                "ignore.malformed.json": "1",
            },
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
            WITH SERDEPROPERTIES (
            \t'ignore.malformed.json' = '1'
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["row_format"] == "SERDE 'org.openx.data.jsonserde.JsonSerDe'"
        assert (
            dialect_opts["file_format"] == "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.IgnoreKeyTextOutputFormat'"
        )
        assert dialect_opts["serdeproperties"]["ignore.malformed.json"] == "1"
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_parquet(self, engine):
        engine, conn = engine
        table_name = "test_create_table_parquet"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            Column("year", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="ZSTD",
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            PARTITIONED BY (
            \tyear STRING
            )
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'parquet.compression' = 'ZSTD'
            )
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["compression"] == "ZSTD"
        assert (
            dialect_opts["row_format"]
            == "SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'"
        )
        assert (
            dialect_opts["file_format"]
            == "INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'"
        )
        assert dialect_opts["serdeproperties"] is not None
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_orc(self, engine):
        engine, conn = engine
        table_name = "test_create_table_orc"
        column_name = "col"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            Column("year", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="ORC",
            awsathena_tblproperties={
                "orc.compress": "ZLIB",
            },
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            PARTITIONED BY (
            \tyear STRING
            )
            STORED AS ORC
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'orc.compress' = 'ZLIB'
            )
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["compression"] == "ZLIB"
        assert dialect_opts["row_format"] == "SERDE 'org.apache.hadoop.hive.ql.io.orc.OrcSerde'"
        assert (
            dialect_opts["file_format"]
            == "INPUTFORMAT 'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'"
        )
        assert dialect_opts["serdeproperties"] is not None
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_avro(self, engine):
        engine, conn = engine
        table_name = "test_create_table_avro"
        column_name = "col"
        avro_schema = textwrap.dedent(
            """
            {
             "type" : "record",
             "name" : "test_create_table_avro",
             "namespace" : "default",
             "fields" : [ {
              "name" : "col",
              "type" : [ "null", "string" ],
              "default" : null
             } ]
            }
            """
        )
        # Hive DDL writes a line feed in a string literal as \n.
        avro_schema_literal = "'" + avro_schema.replace("\n", "\\n") + "'"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10)),
            Column("year", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="AVRO",
            awsathena_row_format="SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'",
            awsathena_serdeproperties={"avro.schema.literal": avro_schema},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10)
            )
            PARTITIONED BY (
            \tyear STRING
            )
            ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
            WITH SERDEPROPERTIES (
            \t'avro.schema.literal' = {avro_schema_literal}
            )
            STORED AS AVRO
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        dialect_opts = actual.dialect_options["awsathena"]
        assert dialect_opts["row_format"] == "SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'"
        assert (
            dialect_opts["file_format"]
            == "INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat' "
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'"
        )
        # GH-1604: the line breaks and the runs of spaces are stored as given.
        assert dialect_opts["serdeproperties"]["avro.schema.literal"] == avro_schema
        assert dialect_opts["tblproperties"] is not None

    def test_create_table_with_comments(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_comments"
        table_comment = textwrap.dedent(
            """
            table comment

            multiline table comment
            """
        )
        column_name = "col"
        column_comment = "column comment"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.VARCHAR(10), comment=column_comment),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            comment=table_comment,
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \t{column_name} VARCHAR(10) COMMENT '{column_comment}'
            )
            COMMENT '\\ntable comment\\n\\nmultiline table comment\\n'
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        assert actual.c[column_name].comment == column_comment
        # Written as \n, the line breaks, including the blank line, are stored as
        # given.
        assert actual.comment == table_comment

    def test_create_table_with_special_character_comments(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_special_character_comments"
        column_name = "col"
        comment = "%%str%% %str% %(parameter)s \"s''t'r\""
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(column_name, types.String(10), comment=comment),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            comment=comment,
        )
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)
        assert actual.comment == comment
        assert actual.c[column_name].comment == comment

    def test_create_table_with_primary_key(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_primary_key"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("pk", types.Integer, primary_key=True),
            awsathena_file_format="PARQUET",
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
        )
        ddl = CreateTable(table).compile(bind=conn)
        # The table will be created, but Athena does not support primary keys.
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tpk INT
            )
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        assert len(actual.primary_key.columns) == 0

    def test_create_table_with_varchar_text_column(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_varchar_text_column"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_varchar", types.VARCHAR()),
            Column("col_varchar_length", types.VARCHAR(10)),
            Column("col_varchar_type", types.VARCHAR),
            Column("col_text", types.Text),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_varchar STRING,
            \tcol_varchar_length VARCHAR(10),
            \tcol_varchar_type STRING,
            \tcol_text STRING
            )
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'parquet.compression' = 'SNAPPY'
            )
            """
        )

        assert isinstance(actual.c.col_varchar.type, types.String)
        assert not isinstance(actual.c.col_varchar.type, types.VARCHAR)
        assert actual.c.col_varchar.type.length is None

        assert isinstance(actual.c.col_varchar_length.type, types.String)
        assert isinstance(actual.c.col_varchar_length.type, types.VARCHAR)
        assert actual.c.col_varchar_length.type.length == 10

        assert isinstance(actual.c.col_varchar_type.type, types.String)
        assert not isinstance(actual.c.col_varchar_type.type, types.VARCHAR)
        assert actual.c.col_varchar_type.type.length is None

        assert isinstance(actual.c.col_text.type, types.String)
        assert not isinstance(actual.c.col_text.type, types.VARCHAR)
        assert actual.c.col_text.type.length is None

    def test_cast_as_varchar(self, engine):
        engine, conn = engine

        # varchar without length
        one_row = Table("one_row", MetaData(schema=ENV.schema), autoload_with=conn)
        actual = conn.execute(
            sqlalchemy.select(expression.cast(one_row.c.number_of_rows, types.VARCHAR))
        ).scalar()
        assert actual == "1"

        # varchar with length
        actual = conn.execute(
            sqlalchemy.select(expression.cast(one_row.c.number_of_rows, types.VARCHAR(10)))
        ).scalar()
        assert actual == "1"

    @pytest.mark.parametrize(
        "engine",
        [
            {"driver": "rest"},
            {"driver": "pandas"},
            {"driver": "arrow"},
            {"driver": "polars"},
            {"driver": "s3fs"},
            {"driver": "pandas", "unload": True},
            {"driver": "arrow", "unload": True},
        ],
        indirect=["engine"],
        ids=["rest", "pandas_csv", "arrow_csv", "polars", "s3fs", "pandas_unload", "arrow_unload"],
    )
    def test_binary_null_vs_empty(self, engine):
        _, conn = engine
        columns, expected = binary_columns()
        statement = select(*columns)
        assert conn.execute(statement).one() == expected
        compiled = statement.compile(dialect=conn.dialect, compile_kwargs={"literal_binds": True})
        assert conn.exec_driver_sql(str(compiled)).one() == expected

    def test_cast_as_binary(self, engine):
        engine, conn = engine
        one_row_complex = Table("one_row_complex", MetaData(schema=ENV.schema), autoload_with=conn)
        actual = conn.execute(
            sqlalchemy.select(
                expression.cast(one_row_complex.c.col_string, types.BINARY),
                expression.cast(one_row_complex.c.col_varchar, types.VARBINARY),
                expression.cast(one_row_complex.c.col_string, types.LargeBinary),
            )
        ).one()
        assert actual[0] == b"a string"
        assert actual[1] == b"varchar"
        assert actual[2] == b"a string"

    def test_cast_as_decorated_types(self, engine):
        _, conn = engine
        casts = [
            ("'a string'", types.String(50)),
            ("'a string'", types.LargeBinary()),
            ("1.5", types.Float()),
            ("MAP(ARRAY['a'], ARRAY[1])", AthenaMap(types.String, types.Integer)),
        ]
        actual = conn.execute(
            sqlalchemy.select(
                *(expression.cast(literal_column(value), type_) for value, type_ in casts),
                *(
                    expression.cast(literal_column(value), decorated(type_))
                    for value, type_ in casts
                ),
            )
        ).one()
        assert actual[: len(casts)] == actual[len(casts) :]
        assert actual[:3] == ("a string", b"a string", 1.5)

    def test_array_element_variant_round_trip(self, engine):
        _, conn = engine
        array = AthenaArray(types.String().with_variant(types.Integer(), "awsathena"))
        actual = conn.execute(
            sqlalchemy.select(
                expression.literal([1, 2], array),
                expression.literal([1, 2], array, literal_execute=True),
            )
        ).one()
        assert actual == ([1, 2], [1, 2])

    def test_create_table_with_partition(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_partition"
        table_comment = "table comment"
        column_comment = "column comment"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.VARCHAR(10), comment=column_comment),
            Column(
                "col_partition_1",
                types.VARCHAR(10),
                awsathena_partition=True,
                comment=column_comment,
            ),
            Column("col_partition_2", types.Integer, awsathena_partition=True),
            Column("col_2", types.Integer),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            comment=table_comment,
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_1 VARCHAR(10) COMMENT '{column_comment}',
            \tcol_2 INT
            )
            COMMENT '{table_comment}'
            PARTITIONED BY (
            \tcol_partition_1 VARCHAR(10) COMMENT '{column_comment}',
            \tcol_partition_2 INT
            )
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'parquet.compression' = 'SNAPPY'
            )
            """
        )
        assert not actual.c.col_1.dialect_options["awsathena"]["partition"]
        assert not actual.c.col_2.dialect_options["awsathena"]["partition"]
        assert actual.c.col_partition_1.dialect_options["awsathena"]["partition"]
        assert actual.c.col_partition_2.dialect_options["awsathena"]["partition"]

    def test_create_iceberg_table_with_partition(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_partition"
        table_comment = "table comment"
        column_comment = "column comment"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String, comment=column_comment),
            Column(
                "col_partition_1", types.String, awsathena_partition=True, comment=column_comment
            ),
            Column("col_partition_2", types.Integer, awsathena_partition=True),
            Column("col_2", types.Integer),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            comment=table_comment,
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING COMMENT '{column_comment}',
            \tcol_partition_1 STRING COMMENT 'column comment',
            \tcol_partition_2 INT,
            \tcol_2 INT
            )
            COMMENT '{table_comment}'
            PARTITIONED BY (
            \tcol_partition_1,
            \tcol_partition_2
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_table_with_date_partition(self, engine):
        engine, conn = engine
        table_name = "test_create_table_with_date_partition"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.VARCHAR(10)),
            Column("col_2", types.Integer),
            Column("dt", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={
                "projection.enabled": "true",
                "projection.dt.type": "date",
                "projection.dt.range": "NOW-1YEARS,NOW",
                "projection.dt.format": "yyyy-MM-dd",
            },
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_1 VARCHAR(10),
            \tcol_2 INT
            )
            PARTITIONED BY (
            \tdt STRING
            )
            STORED AS PARQUET
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'projection.enabled' = 'true',
            \t'projection.dt.type' = 'date',
            \t'projection.dt.range' = 'NOW-1YEARS,NOW',
            \t'projection.dt.format' = 'yyyy-MM-dd',
            \t'parquet.compression' = 'SNAPPY'
            )
            """
        )
        assert actual.c.dt.dialect_options["awsathena"]["partition"]
        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["projection.enabled"] == "true"
        assert tblproperties["projection.dt.type"] == "date"
        assert tblproperties["projection.dt.range"] == "NOW-1YEARS,NOW"
        assert tblproperties["projection.dt.format"] == "yyyy-MM-dd"

    def test_create_iceberg_table_with_date_partition(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_date_partition"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column("dt", types.Date, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tdt DATE
            )
            PARTITIONED BY (
            \tdt
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_year_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_year_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column(
                "dt", types.Date, awsathena_partition=True, awsathena_partition_transform="year"
            ),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tdt DATE
            )
            PARTITIONED BY (
            \tyear(dt)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_month_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_month_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column(
                "dt", types.Date, awsathena_partition=True, awsathena_partition_transform="month"
            ),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tdt DATE
            )
            PARTITIONED BY (
            \tmonth(dt)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_day_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_day_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column("dt", types.Date, awsathena_partition=True, awsathena_partition_transform="day"),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tdt DATE
            )
            PARTITIONED BY (
            \tday(dt)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_hour_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_hour_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column(
                "ts",
                types.TIMESTAMP,
                awsathena_partition=True,
                awsathena_partition_transform="hour",
            ),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tts TIMESTAMP
            )
            PARTITIONED BY (
            \thour(ts)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_bucket_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_bucket_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column(
                "col_partition_bucket_1",
                types.Integer,
                awsathena_partition=True,
                awsathena_partition_transform="bucket",
                awsathena_partition_transform_bucket_count=5,
            ),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tcol_partition_bucket_1 INT
            )
            PARTITIONED BY (
            \tbucket(5, col_partition_bucket_1)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_truncate_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_truncate_partition_transform"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            Column(
                "col_partition_truncate_1",
                types.String,
                awsathena_partition=True,
                awsathena_partition_transform="truncate",
                awsathena_partition_transform_truncate_length=5,
            ),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT,
            \tcol_partition_truncate_1 STRING
            )
            PARTITIONED BY (
            \ttruncate(5, col_partition_truncate_1)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_partition_plus_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_partition_plus_transform"
        table_comment = "table comment"
        column_comment = "column comment"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String, comment=column_comment),
            Column(
                "col_partition_1", types.String, awsathena_partition=True, comment=column_comment
            ),
            Column(
                "col_partition_truncate_2",
                types.String,
                awsathena_partition=True,
                awsathena_partition_transform="truncate",
                awsathena_partition_transform_truncate_length=5,
            ),
            Column("col_2", types.Integer),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            comment=table_comment,
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING COMMENT '{column_comment}',
            \tcol_partition_1 STRING COMMENT 'column comment',
            \tcol_partition_truncate_2 STRING,
            \tcol_2 INT
            )
            COMMENT '{table_comment}'
            PARTITIONED BY (
            \tcol_partition_1,
            \ttruncate(5, col_partition_truncate_2)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    def test_create_iceberg_table_with_multiple_partition_transform(self, engine):
        engine, conn = engine
        table_name = "test_create_iceberg_table_with_multiple_partition_transform"
        table_comment = "table comment"
        column_comment = "column comment"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String, comment=column_comment),
            Column(
                "col_partition_bucket_1",
                types.Integer,
                awsathena_partition=True,
                awsathena_partition_transform="bucket",
                awsathena_partition_transform_bucket_count=5,
            ),
            Column(
                "dt", types.Date, awsathena_partition=True, awsathena_partition_transform="year"
            ),
            Column("col_2", types.Integer),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            comment=table_comment,
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.schema}.{table_name} (
            \tcol_1 STRING COMMENT '{column_comment}',
            \tcol_partition_bucket_1 INT,
            \tdt DATE,
            \tcol_2 INT
            )
            COMMENT '{table_comment}'
            PARTITIONED BY (
            \tbucket(5, col_partition_bucket_1),
            \tyear(dt)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
        assert tblproperties["table_type"] == "ICEBERG"

    @requires_s3_tables
    @pytest.mark.parametrize("engine", [{"catalog_name": ENV.s3tables_catalog}], indirect=True)
    def test_create_s3tables_iceberg_table(self, engine):
        engine, conn = engine
        # S3 Tables select the catalog via the connection ``catalog_name`` and use
        # the namespace as the schema, so the DDL is a two-part ``namespace.table``
        # identifier with no LOCATION (managed storage).
        schema = ENV.s3tables_namespace
        table_name = unique_s3tables_table_name("test_create_s3tables_iceberg_table")
        table = Table(
            table_name,
            MetaData(schema=schema),
            Column("col_1", types.String),
            Column("col_2", types.Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.s3tables_namespace}.{table_name} (
            \tcol_1 STRING,
            \tcol_2 INT
            )
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        try:
            assert not sqlalchemy.inspect(conn).has_table(table_name, schema=schema)
            table.create(bind=conn)
            actual = Table(table_name, MetaData(schema=schema), autoload_with=conn)
            tblproperties = actual.dialect_options["awsathena"]["tblproperties"]
            assert tblproperties["table_type"] == "ICEBERG"
        finally:
            # Idempotent unquoted drop: tolerates a table that was never created
            # while still surfacing systematic DROP failures; the session's
            # namespace cleanup removes anything left behind.
            conn.execute(text(f"DROP TABLE IF EXISTS {schema}.{table_name}"))

    @requires_s3_tables
    @pytest.mark.parametrize("engine", [{"catalog_name": ENV.s3tables_catalog}], indirect=True)
    def test_create_s3tables_iceberg_table_with_partition_transform(self, engine):
        engine, conn = engine
        schema = ENV.s3tables_namespace
        table_name = unique_s3tables_table_name("test_create_s3tables_partition_transform")
        table = Table(
            table_name,
            MetaData(schema=schema),
            Column("col_1", types.String),
            Column("dt", types.Date, awsathena_partition=True, awsathena_partition_transform="day"),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = CreateTable(table).compile(bind=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE TABLE {ENV.s3tables_namespace}.{table_name} (
            \tcol_1 STRING,
            \tdt DATE
            )
            PARTITIONED BY (
            \tday(dt)
            )
            TBLPROPERTIES (
            \t'table_type' = 'ICEBERG'
            )
            """
        )

        try:
            table.create(bind=conn)
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS {schema}.{table_name}"))

    def test_insert_from_select_cte_follows_insert_one(self, engine):
        engine, conn = engine
        metadata = MetaData(schema=ENV.schema)
        table_name = "select_cte_insert_one_1"
        table = Table(
            table_name,
            metadata,
            Column("id", types.Integer),
            Column("name", types.String(30)),
            Column("description", types.String(30)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
        )
        other_table_name = "select_cte_insert_one_2"
        other_table = Table(
            other_table_name,
            metadata,
            Column("id", types.Integer, primary_key=True),
            Column("name", types.String(30)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{other_table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
        )

        cte = sqlalchemy.select(table.c.name).where(table.c.name == "bar").cte()
        sel = sqlalchemy.select(table.c.id, table.c.name).where(table.c.name == cte.c.name)
        ins = other_table.insert().from_select(("id", "name"), sel)

        table.create(bind=conn)
        other_table.create(bind=conn)
        conn.execute(
            table.insert(),
            [
                {"id": 1, "name": "foo", "description": "description foo"},
                {"id": 2, "name": "bar", "description": "description bar"},
            ],
        )
        conn.execute(ins)
        actual = conn.execute(sqlalchemy.select(other_table)).fetchall()

        assert (
            str(ins)
            == textwrap.dedent(
                f"""
                WITH anon_1 AS \n\
                (SELECT {ENV.schema}.{table_name}.name AS name \n\
                FROM {ENV.schema}.{table_name} \n\
                WHERE {ENV.schema}.{table_name}.name = :name_1)
                 INSERT INTO {ENV.schema}.{other_table_name} (id, name) \
SELECT {ENV.schema}.{table_name}.id, {ENV.schema}.{table_name}.name \n\
                FROM {ENV.schema}.{table_name}, anon_1 \n\
                WHERE {ENV.schema}.{table_name}.name = anon_1.name \n\
                """
            ).strip()
        )
        assert actual == [(2, "bar")]

    def test_insertmanyvalues(self, engine):
        engine, conn = engine
        table_name = "insertmanyvalues"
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

        table.create(bind=conn)
        sqlalchemy.event.listen(conn, "before_cursor_execute", record)
        try:
            result = conn.execution_options(insertmanyvalues_page_size=2).execute(
                table.insert(), rows
            )
        finally:
            sqlalchemy.event.remove(conn, "before_cursor_execute", record)

        # Rows with different literal precisions share each multi-row statement.
        assert len(statements) == 3
        assert result.rowcount == 5
        actual = conn.execute(sqlalchemy.select(table).order_by(table.c.id)).mappings().all()
        assert [dict(row) for row in actual] == rows

    def test_get_view_definition(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        actual = insp.get_view_definition(schema=ENV.schema, view_name="v_one_row")
        assert (
            actual
            == textwrap.dedent(
                f"""
                CREATE VIEW {ENV.schema}.v_one_row AS
                SELECT number_of_rows
                FROM
                  {ENV.schema}.one_row
                """
            ).strip()
        )

    def test_get_view_definition_missing_view(self, engine):
        engine, conn = engine
        insp = sqlalchemy.inspect(engine)
        pytest.raises(
            NoSuchTableError,
            lambda: insp.get_view_definition(schema=ENV.schema, view_name="test_view"),
        )

    def test_numeric_type_variants(self, engine):
        engine, conn = engine
        table_name = "test_numeric_type_variants"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_tinyint1", TINYINT),
            Column("col_tinyint2", Tinyint),
            Column("col_smallint", types.SMALLINT),
            Column("col_smallinteger", types.SmallInteger),
            Column("col_int", types.INT),
            Column("col_integer1", types.INTEGER),
            Column("col_integer2", types.Integer),
            Column("col_bigint", types.BIGINT),
            Column("col_biginteger", types.BigInteger),
            Column("col_double1", types.DOUBLE),
            Column("col_double2", types.Double),
            Column("col_double_precision", types.DOUBLE_PRECISION),
            Column("col_float1", types.FLOAT),
            Column("col_float2", types.Float),
            Column("col_decimal", types.DECIMAL(15, 10)),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
        )
        ddl = CreateTable(table).compile(bind=conn)
        table.create(bind=conn)
        actual = Table(table_name, MetaData(schema=ENV.schema), autoload_with=conn)

        assert str(ddl) == textwrap.dedent(
            f"""
            CREATE EXTERNAL TABLE {ENV.schema}.{table_name} (
            \tcol_tinyint1 TINYINT,
            \tcol_tinyint2 TINYINT,
            \tcol_smallint SMALLINT,
            \tcol_smallinteger SMALLINT,
            \tcol_int INT,
            \tcol_integer1 INT,
            \tcol_integer2 INT,
            \tcol_bigint BIGINT,
            \tcol_biginteger BIGINT,
            \tcol_double1 DOUBLE,
            \tcol_double2 DOUBLE,
            \tcol_double_precision DOUBLE,
            \tcol_float1 FLOAT,
            \tcol_float2 FLOAT,
            \tcol_decimal DECIMAL(15, 10)
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
            """
        )
        assert type(actual.c.col_tinyint1.type) in [TINYINT, Tinyint]
        assert type(actual.c.col_tinyint2.type) in [TINYINT, Tinyint]
        assert type(actual.c.col_smallint.type) in [types.SMALLINT, types.SmallInteger]
        assert type(actual.c.col_smallinteger.type) in [types.SMALLINT, types.SmallInteger]
        assert type(actual.c.col_int.type) in [types.INT, types.INTEGER, types.Integer]
        assert type(actual.c.col_integer1.type) in [types.INT, types.INTEGER, types.Integer]
        assert type(actual.c.col_integer2.type) in [types.INT, types.INTEGER, types.Integer]
        assert type(actual.c.col_bigint.type) in [types.BIGINT, types.BigInteger]
        assert type(actual.c.col_biginteger.type) in [types.BIGINT, types.BigInteger]
        expected_double_types = [types.DOUBLE, types.Double, types.DOUBLE_PRECISION]
        assert type(actual.c.col_double1.type) in expected_double_types
        assert type(actual.c.col_double2.type) in expected_double_types
        assert type(actual.c.col_double_precision.type) in expected_double_types
        assert type(actual.c.col_float1.type) in [types.FLOAT, types.Float]
        assert type(actual.c.col_float2.type) in [types.FLOAT, types.Float]
        assert type(actual.c.col_decimal.type) in [types.DECIMAL]

    def test_compile_temporal_query_by_version_with_hint(self):
        table_name = "test_compile_temporal_query_by_version_with_hint"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String(10)),
            Column("col_2", types.Integer),
            Column("dt", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={},
        )

        version = 1
        query = select(func.count(table.c.col_1)).with_hint(table, f"FOR VERSION AS OF {version}")
        compiled = query.compile(
            compile_kwargs={"literal_binds": True}, dialect=AthenaRestDialect()
        )
        assert compiled.string == (
            f"SELECT count({ENV.schema}.{table_name}.col_1) AS count_1 \n"
            f"FROM {ENV.schema}.{table_name} FOR VERSION AS OF {version}"
        )

    def test_compile_temporal_query_with_hint_by_version_alias(self):
        table_name = "test_compile_temporal_query_with_hint_by_version_alias"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String(10)),
            Column("col_2", types.Integer),
            Column("dt", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={},
        )

        version = 1
        table_alias = table.alias()
        query = select(func.count(table_alias.c.col_1)).with_hint(
            table_alias, f"FOR VERSION AS OF {version}"
        )
        compiled = query.compile(
            compile_kwargs={"literal_binds": True}, dialect=AthenaRestDialect()
        )
        assert compiled.string == textwrap.dedent(
            f"SELECT count({table_name}_1.col_1) AS count_1 \n"
            f"FROM {ENV.schema}.{table_name} FOR VERSION AS OF {version} AS {table_name}_1"
        )

    def test_compile_temporal_query_by_timestamp_with_hint(self):
        table_name = "test_compile_temporal_query_by_timestamp_with_hint"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("col_1", types.String(10)),
            Column("col_2", types.Integer),
            Column("dt", types.String, awsathena_partition=True),
            awsathena_location=f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={},
        )

        timestamp = "2024-01-01 01:00:00 UTC"
        query = select(func.count(table.c.col_1)).with_hint(
            table, f"FOR VERSION AS OF '{timestamp}'"
        )
        compiled = query.compile(
            compile_kwargs={"literal_binds": True}, dialect=AthenaRestDialect()
        )
        assert compiled.string == (
            f"SELECT count({ENV.schema}.{table_name}.col_1) AS count_1 \n"
            f"FROM {ENV.schema}.{table_name} FOR VERSION AS OF '{timestamp}'"
        )

    def test_external_parquet_struct_columns_round_trip(self, engine):
        """Create a Parquet table of top-level and MAP-nested STRUCTs and read the fields back."""
        _, conn = engine
        table_name = "test_external_parquet_struct_columns"
        location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column(
                "profile",
                AthenaStruct(
                    ("name", types.String),
                    ("age", types.Integer),
                    (
                        "address",
                        AthenaStruct(("city", types.String), ("zip", types.Integer)),
                    ),
                ),
            ),
            Column(
                "labels",
                AthenaMap(
                    types.String,
                    AthenaStruct(("value", types.String), ("count", types.Integer)),
                ),
            ),
            awsathena_location=location,
            awsathena_file_format="PARQUET",
        )
        ddl = str(CreateTable(table).compile(dialect=conn.dialect))
        assert "profile STRUCT<name:STRING, age:INT, address:STRUCT<city:STRING, zip:INT>>" in ddl
        assert "labels MAP<STRING, STRUCT<value:STRING, count:INT>>" in ddl
        table.create(bind=conn)
        conn.execute(
            text(
                f"INSERT INTO {ENV.schema}.{table_name} VALUES ("
                "CAST(ROW('Ada', 36, ROW('London', 12345)) AS "
                "ROW(name VARCHAR, age INTEGER, address ROW(city VARCHAR, zip INTEGER))), "
                "MAP(ARRAY['home'], ARRAY[CAST(ROW('Lovelace', 2) AS "
                "ROW(value VARCHAR, count INTEGER))]))"
            )
        )
        row = conn.execute(
            text(
                "SELECT profile.name, profile.age, profile.address.city, "
                "profile.address.zip, labels['home'].value, labels['home'].count "
                f"FROM {ENV.schema}.{table_name}"
            )
        ).one()
        assert tuple(row) == ("Ada", 36, "London", 12345, "Lovelace", 2)

    def test_sqlalchemy_execute_with_execution_options_callback(self, engine):
        """Test callback functionality through SQLAlchemy execution_options."""
        engine, conn = engine
        query_ids: list[str] = []

        def callback_function(query_id: str) -> None:
            query_ids.append(query_id)

        # Test SQLAlchemy execution_options with callback
        result = conn.execute(
            text("SELECT 2 as test_column").execution_options(
                on_start_query_execution=callback_function
            )
        )
        rows = result.fetchall()

        # Verify query executed successfully
        assert len(rows) == 1
        assert rows[0].test_column == 2

        # Verify callback was called through execution_options
        assert len(query_ids) == 1
        assert query_ids[0] is not None
        assert isinstance(query_ids[0], str)

    @requires_duckdb
    @pytest.mark.parametrize("engine", [{"work_group": ENV.duckdb_work_group}], indirect=True)
    @pytest.mark.parametrize("table_type", ["HIVE", "ICEBERG"])
    def test_duckdb_table_lifecycle(self, engine, table_type):
        # The engine of the workgroup comes from GetWorkGroup.
        engine, conn = engine
        # Integer division with // runs on Athena DuckDB only.
        assert conn.execute(text("SELECT 7 // 2")).scalar() == 3
        table_name = f"test_duckdb_lifecycle_{table_type.lower()}_{uuid.uuid4().hex[:8]}"
        table = Table(
            table_name,
            MetaData(schema=ENV.schema),
            Column("id", types.Integer, comment="it's 100% the id"),
            Column("select", types.String),
            Column("tags", AthenaArray(types.String)),
            Column("attrs", AthenaStruct(("a b", types.Integer))),
            Column("payload", types.LargeBinary),
            Column("dt", types.String, awsathena_partition=True),
            comment="it's 100% a table",
            awsathena_tblproperties={"table_type": table_type},
        )
        try:
            # CREATE TABLE is followed by the comment statements.
            table.create(bind=conn)
            insp = sqlalchemy.inspect(conn)
            columns = {c["name"]: c for c in insp.get_columns(table_name, schema=ENV.schema)}
            assert insp.get_table_comment(table_name, schema=ENV.schema) == {
                "text": "it's 100% a table"
            }
        finally:
            table.drop(bind=conn, checkfirst=True)
        assert list(columns) == ["id", "select", "tags", "attrs", "payload", "dt"]
        assert columns["id"]["comment"] == "it's 100% the id"
        assert isinstance(columns["tags"]["type"], AthenaArray)
        assert isinstance(columns["tags"]["type"].item_type, types.String)
        assert isinstance(columns["attrs"]["type"], AthenaStruct)
        assert isinstance(columns["attrs"]["type"].fields["a b"], types.INTEGER)
        assert isinstance(columns["payload"]["type"], types.BINARY)
        # Glue reports the partition columns of Hive tables only.
        assert columns["dt"]["dialect_options"]["awsathena_partition"] is (
            True if table_type == "HIVE" else None
        )
        assert not sqlalchemy.inspect(conn).has_table(table_name, schema=ENV.schema)

    @requires_duckdb
    @pytest.mark.parametrize(
        "engine", [{"work_group": ENV.duckdb_work_group, "engine_version": "DuckDB"}], indirect=True
    )
    def test_duckdb_truediv_bound_decimal(self, engine):
        engine, conn = engine
        row = conn.execute(
            select(
                # SQLAlchemy gives the bind the column's NUMERIC(10, 2).
                literal_column("5.52", types.Numeric(10, 2)) / Decimal("1.2345"),
                sqlalchemy.literal(Decimal("5.52")) / sqlalchemy.literal(Decimal("2.4")),
                sqlalchemy.literal(Decimal("5.52"), literal_execute=True)
                / sqlalchemy.literal(Decimal("2.4"), literal_execute=True),
            )
        ).one()
        # As on Athena engine version 3 (test_truediv_decimal), each quotient has
        # the larger scale of its operands' values.
        assert [str(value) for value in row] == ["4.4714", "2.30", "2.30"]

    @requires_duckdb
    @pytest.mark.parametrize(
        "engine", [{"work_group": ENV.duckdb_work_group, "engine_version": "DuckDB"}], indirect=True
    )
    def test_duckdb_view_reflection(self, engine):
        engine, conn = engine
        name = f"test_duckdb_view_{uuid.uuid4().hex[:8]}"
        # Athena DuckDB creates views of Hive tables only.
        table = Table(name, MetaData(schema=ENV.schema), Column("id", types.Integer))
        table.create(bind=conn)
        view = f"{ENV.schema}.{name}_v"
        # DuckDB keeps a view's SQL in its own normalized form, as written here.
        definition = f"SELECT id, (id + 1) AS next_id FROM {ENV.schema}.{name}"
        try:
            conn.execute(text(f"CREATE VIEW {view} AS {definition}"))
            try:
                insp = sqlalchemy.inspect(conn)
                assert f"{name}_v" in insp.get_view_names(schema=ENV.schema)
                assert f"{name}_v" not in insp.get_table_names(schema=ENV.schema)
                assert insp.get_view_definition(f"{name}_v", schema=ENV.schema) == definition
                assert [c["name"] for c in insp.get_columns(f"{name}_v", schema=ENV.schema)] == [
                    "id",
                    "next_id",
                ]
                with pytest.raises(NoSuchTableError):
                    insp.get_view_definition(name, schema=ENV.schema)
            finally:
                conn.execute(text(f"DROP VIEW {view}"))
        finally:
            table.drop(bind=conn)

    @requires_duckdb
    @pytest.mark.parametrize(
        "engine", [{"work_group": ENV.duckdb_work_group, "engine_version": "DuckDB"}], indirect=True
    )
    def test_duckdb_interval(self, engine):
        engine, conn = engine
        delta = -timedelta(days=1, hours=2, microseconds=1)
        row = conn.execute(
            select(
                sqlalchemy.literal(delta, types.Interval()),
                sqlalchemy.literal(delta, types.Interval(), literal_execute=True),
                type_coerce(
                    literal_column("TIMESTAMP '2024-01-01' - TIMESTAMP '2024-01-31 00:00:01'"),
                    types.Interval(),
                ),
            )
        ).one()
        assert list(row) == [delta, delta, -timedelta(days=30, seconds=1)]
