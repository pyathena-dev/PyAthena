import contextlib
import csv
import inspect
import io
import math
import random
import re
import string
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.error import DatabaseError, DataError, OperationalError, ProgrammingError
from pyathena.filesystem.s3 import S3FileSystem
from pyathena.formatter import DefaultParameterFormatter
from pyathena.model import AthenaQueryExecution
from pyathena.pandas.async_cursor import AsyncPandasCursor
from pyathena.pandas.converter import DefaultPandasTypeConverter
from pyathena.pandas.cursor import PandasCursor
from pyathena.pandas.result_set import AthenaPandasResultSet
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena import DUCKDB_HUGEINT_MAX, DUCKDB_UHUGEINT_MAX, temporal
from tests.pyathena.util import (
    AMBIGUOUS_TIME_ZONE_QUERY,
    CONVERTED_VALUES_QUERY,
    CONVERTED_VALUES_ROW,
    RESULT_FILE_VALUES_QUERY,
    RESULT_STREAM_CHUNKS_QUERY,
    RESULT_STREAM_FRAME_COLUMNS,
    RESULT_STREAM_FRAME_POINT,
    RESULT_STREAM_FRAME_QUERY,
    RESULT_STREAM_FRAME_TEXT,
    RESULT_STREAM_FRAME_TS_NS,
    LocalBucketFileSystem,
    answered_requests,
    cached_file_systems,
    connect,
    query_results_response,
    requires_duckdb,
)


def _pandas_converter_without_bigint_dtype():
    converter = DefaultPandasTypeConverter()
    del converter.types["bigint"]
    return converter


# The columns and rows of a binary result file larger than pandas' read buffer.
_BINARY_COLUMNS = [("value", "varbinary"), ("padding", "varchar")]
_BINARY_ROWS = [("00", "x" * 4096)] * 100


@contextlib.contextmanager
def _offline_cursor(tmp_path, columns, rows, **cursor_kwargs):
    """Create a PandasCursor whose queries return a local CSV result file, without AWS.

    The Athena and S3 clients of the connection return the query execution, the
    result metadata, and the size of the file, and PyAthena's filesystem reads the
    local file.

    Args:
        tmp_path: The directory of the result file.
        columns: The names and Athena types of the result columns.
        rows: The rows of the result file, as text.
        **cursor_kwargs: Arguments for the cursor.

    Yields:
        The cursor and the filesystem that reads the result file.
    """
    text = io.StringIO(newline="")
    writer = csv.writer(text, quoting=csv.QUOTE_ALL, lineterminator="\n")
    writer.writerow([name for name, _ in columns])
    writer.writerows(rows)
    data = text.getvalue().encode()
    fs = LocalBucketFileSystem(tmp_path)
    fs.makedirs("bucket", exist_ok=True)
    fs.pipe_file("s3://bucket/result.csv", data)
    connection = MagicMock()
    connection.client.start_query_execution.return_value = {"QueryExecutionId": "query_id"}
    connection.client.get_query_execution.return_value = {
        "QueryExecution": {
            "QueryExecutionId": "query_id",
            "Query": "SELECT 1",
            "StatementType": "DML",
            "Status": {"State": AthenaQueryExecution.STATE_SUCCEEDED},
            "ResultConfiguration": {"OutputLocation": "s3://bucket/result.csv"},
        }
    }
    connection.client.get_query_results.return_value = query_results_response(columns)
    connection.s3_client.head_object.return_value = {"ContentLength": len(data)}
    with (
        patch("pyathena.pandas.result_set.s3_filesystem", lambda *_, **__: fs),
        PandasCursor(
            connection=connection,
            converter=DefaultPandasTypeConverter(),
            formatter=DefaultParameterFormatter(),
            retry_config=RetryConfig(),
            **cursor_kwargs,
        ) as cursor,
    ):
        yield cursor, fs


class _QuoteNoneDialect(csv.excel):
    """A CSV dialect that reads quotes as text."""

    quoting = csv.QUOTE_NONE


def _pandas_value(column: temporal.Column):
    """The value that a DataFrame holds for a temporal column."""
    if column.value is None:
        return None
    if column.athena_type == "timestamp with time zone":
        return pd.Timestamp(column.value).tz_convert("UTC")
    if column.athena_type in ("timestamp", "date"):
        return pd.Timestamp(column.value)
    return column.value


class TestPandasCursor:
    @pytest.mark.parametrize(
        ("engine", "chunksize"), [("auto", None), ("c", 2), ("python", 2), ("pyarrow", None)]
    )
    def test_binary_null_vs_empty(self, pandas_cursor, engine, chunksize):
        query = """SELECT * FROM (VALUES
                    (1, CAST(NULL AS VARBINARY), 'null', CAST(NULL AS VARCHAR)),
                    (2, X'', 'empty', ''),
                    (3, X'00ff275c25',
                     'comma, quote" and' || chr(13) || chr(10) || 'newline', 'NULL')
                ) AS t(id, value, label, text_value) ORDER BY id"""
        pandas_cursor.execute(query, engine=engine, chunksize=chunksize)
        rows = pandas_cursor.fetchall()
        assert [row[:3] for row in rows] == [
            (1, None, "null"),
            (2, b"", "empty"),
            (3, b"\x00\xff'\\%", 'comma, quote" and\r\nnewline'),
        ]

        assert pd.isna(rows[0][3])
        assert pd.isna(rows[1][3])
        assert rows[2][3] == "NULL"

    @pytest.mark.parametrize("engine", ["c", "python"])
    @pytest.mark.parametrize(
        "close_method",
        ["iterator", "generator", "context", "exhaust", "nrows", "get_chunk", "cursor", "execute"],
    )
    def test_binary_csv_stream_close(self, tmp_path, engine, close_method):
        """The binary CSV stream of a chunked read is closed however the reading ends.

        Later reads get no chunks, or raise once the result set is closed, and the
        fetch methods return no rows. No AWS calls; the result file is a local file
        larger than pandas' read buffer.
        """
        with _offline_cursor(
            tmp_path,
            _BINARY_COLUMNS,
            _BINARY_ROWS,
            chunksize=1,
        ) as (cursor, fs):
            cursor.execute("SELECT 1", engine=engine, nrows=2 if close_method == "nrows" else None)
            dataframe_iterator = cursor.as_pandas()
            chunks = cursor.iter_chunks() if close_method == "generator" else dataframe_iterator
            assert next(chunks)["value"].tolist() == [b"\x00"]
            opened = [file for _, file in fs.opened]
            assert opened
            assert not any(file.closed for file in opened)

            if close_method in ("iterator", "generator"):
                chunks.close()
            elif close_method == "context":
                with chunks:
                    assert next(chunks)["value"].tolist() == [b"\x00"]
            elif close_method == "exhaust":
                assert sum(len(chunk) for chunk in chunks) == 99
            elif close_method == "nrows":
                assert sum(len(chunk) for chunk in chunks) == 1
            elif close_method == "get_chunk":
                assert len(chunks.get_chunk(99)) == 99
                with pytest.raises(StopIteration):
                    chunks.get_chunk(1)
            elif close_method == "cursor":
                cursor.close()
            else:
                cursor.execute("SELECT 1")

            assert all(file.closed for file in opened)
            chunks.close()
            # GH-1209: closing the result set makes its chunk iterator raise.
            ended = ProgrammingError if close_method in ("cursor", "execute") else StopIteration
            with pytest.raises(ended):
                next(dataframe_iterator)
            with pytest.raises(ended):
                dataframe_iterator.get_chunk()
            if close_method == "cursor":
                # A closed cursor and its closed result set reject fetches.
                with pytest.raises(ProgrammingError):
                    cursor.fetchone()
            elif close_method != "execute":
                assert cursor.fetchone() is None

    @pytest.mark.parametrize("engine", ["c", "python"])
    @pytest.mark.parametrize("fails", [False, True], ids=["read", "failed-read"])
    def test_binary_csv_stream_close_after_whole_read(self, tmp_path, engine, fails):
        """The binary CSV stream of a whole read is closed once the read ends or fails.

        No AWS calls; the result file is a local file larger than pandas' read buffer.
        """
        with _offline_cursor(tmp_path, _BINARY_COLUMNS, _BINARY_ROWS) as (cursor, fs):
            if fails:
                with pytest.raises(OperationalError):
                    cursor.execute("SELECT 1", engine=engine, dtype={"padding": "int64"})
            else:
                cursor.execute("SELECT 1", engine=engine)
                assert cursor.fetchone() == (b"\x00", "x" * 4096)
            assert fs.opened
            assert all(file.closed for _, file in fs.opened)

    @pytest.mark.parametrize("engine", ["c", "python"])
    @pytest.mark.parametrize("read_method", ["next", "get_chunk"])
    def test_binary_csv_stream_close_on_read_error(self, tmp_path, engine, read_method):
        """A failed chunk read closes the binary CSV stream (GH-1225).

        The read raises the conversion error, and later reads and fetches raise
        ProgrammingError. No AWS calls; the result file is a local file.
        """
        with _offline_cursor(
            tmp_path,
            _BINARY_COLUMNS,
            _BINARY_ROWS,
            chunksize=1,
        ) as (cursor, fs):
            cursor.execute("SELECT 1", engine=engine, dtype={"padding": "int64"})
            chunks = cursor.as_pandas()
            assert fs.opened
            assert not any(file.closed for _, file in fs.opened)
            read_chunk = chunks.__next__ if read_method == "next" else chunks.get_chunk
            with pytest.raises(ValueError):  # noqa: PT011
                read_chunk()
            assert all(file.closed for _, file in fs.opened)
            for later in (lambda: next(chunks), chunks.get_chunk, cursor.fetchone):
                with pytest.raises(ProgrammingError):
                    later()

    def test_binary_converter_override(self, pandas_cursor):
        pandas_cursor.execute(
            "SELECT CAST(NULL AS VARBINARY) AS value, X'' AS empty_value",
            converters={"value": bytes.fromhex, "empty_value": bytes.fromhex},
        )
        assert pandas_cursor.fetchone() == (b"", b"")
        pandas_cursor.execute("SELECT X'00ff' AS value", converters={})
        assert pandas_cursor.fetchone() == ("00 ff",)
        pandas_cursor.execute("SELECT X'00ff' AS value", converters=None)
        assert pandas_cursor.fetchone() == ("00 ff",)

    @pytest.mark.parametrize(
        ("engine", "removed", "second_column", "second_value"),
        [
            ("c", None, "%(padding)s AS padding", "x" * 200),
            ("pyarrow", None, "%(padding)s AS padding", "x" * 200),
            ("c", "varbinary", "true AS value", True),
        ],
        ids=["c", "pyarrow", "duplicate_name"],
    )
    @pytest.mark.usefixtures("aws_test_schema")
    def test_binary_without_converter(self, engine, removed, second_column, second_value):
        """Without a varbinary converter, binary values are the hex text of the result.

        The PyArrow engine reads the result only without converters; a column with the
        name of the binary column keeps its own converter.
        """
        converter = DefaultPandasTypeConverter()
        for type_ in [removed] if removed else list(converter.mappings):
            converter.remove(type_)
        with (
            connect(cursor_class=PandasCursor, converter=converter) as conn,
            conn.cursor() as cursor,
        ):
            cursor.execute(
                f"SELECT X'00ff' AS value, {second_column}",
                {"padding": "x" * 200},
                engine=engine,
            )
            assert cursor.fetchone() == ("00 ff", second_value)

    @pytest.mark.parametrize("engine", ["c", "python"])
    @pytest.mark.parametrize(
        ("read_options", "expected"),
        [
            ({}, [None, b"", b"\x00\xff"]),
            ({"names": ["null_value", "empty_value", "value"]}, [None, b"", b"\x00\xff"]),
            ({"usecols": [1, 2]}, [b"", b"\x00\xff"]),
            ({"names": [0, 1, 2], "usecols": [1, 2]}, [b"", b"\x00\xff"]),
        ],
        ids=["duplicate_names", "renamed", "selected", "integer_names_selected"],
    )
    def test_binary_dataframe_column_names(self, pandas_cursor, engine, read_options, expected):
        pandas_cursor.execute(
            "SELECT CAST(NULL AS VARBINARY) AS value, X'' AS value, X'00ff' AS value",
            engine=engine,
            **read_options,
        )
        assert pandas_cursor.as_pandas().iloc[0].tolist() == expected

    @pytest.mark.parametrize(
        "read_options",
        [{"quoting": 3}, {"quotechar": "'"}, {"dialect": _QuoteNoneDialect}],
        ids=["read_options0", "read_options1", "dialect"],
    )
    def test_binary_custom_quoting(self, pandas_cursor, read_options):
        """Options that change how pandas reads quotes leave binary values as raw text.

        A binary NULL is missing, as pandas reads an empty field.
        """
        pandas_cursor.execute(
            "SELECT X'00ff' AS value, CAST(NULL AS VARBINARY) AS null_value", **read_options
        )
        row = pandas_cursor.as_pandas().iloc[0].tolist()
        assert row[0] == '"00 ff"'
        assert pd.isna(row[1])

    def test_binary_single_null(self, pandas_cursor):
        pandas_cursor.execute("SELECT CAST(NULL AS VARBINARY) AS value")
        assert pandas_cursor.fetchall() == [(None,)]

    @pytest.mark.parametrize(
        "pandas_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["pandas_cursor"],
    )
    def test_result_set_file_system(self, pandas_cursor):
        # GH-978: the filesystems that read the results were kept in the fsspec
        # instance cache with the connection, so the connection was never freed.
        pandas_cursor.execute("SELECT * FROM one_row")
        assert pandas_cursor.fetchall() == [(1,)]
        assert not cached_file_systems(pandas_cursor.connection)

    def test_result_sets_share_s3_client(self, pandas_cursor):
        # GH-1011: each result set and its filesystem built their own S3 client,
        # so every query opened new connections to S3.
        conn = pandas_cursor.connection
        session_client = conn.session.client
        file_systems = []
        with patch.object(conn.session, "client", side_effect=session_client) as client:
            for _ in range(2):
                pandas_cursor.execute("SELECT * FROM one_row")
                assert pandas_cursor.fetchall() == [(1,)]
                file_systems.append(pandas_cursor.result_set._fs)
        assert [c.args for c in client.call_args_list] == [("s3",)]
        assert all(fs.core.client is conn.s3_client for fs in file_systems)

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            ("SELECT * FROM one_row", [(1,)]),
            (
                "SELECT X'01' AS value, CAST(NULL AS VARBINARY) AS null_value, X'' AS empty_value",
                [(b"\x01", None, b"")],
            ),
        ],
        ids=["plain", "binary"],
    )
    def test_csv_storage_options(self, pandas_cursor, query, expected):
        """storage_options given to execute() open the CSV result through fsspec.

        They replace the result set's filesystem, so invalid credentials fail the read.
        """
        pandas_cursor.execute(
            query,
            storage_options={
                "client": pandas_cursor.connection.s3_client,
                "retry_config": pandas_cursor.connection.retry_config,
                "skip_instance_cache": True,
            },
        )
        assert pandas_cursor.fetchall() == expected
        with pytest.raises(OperationalError):
            pandas_cursor.execute(
                query,
                storage_options={
                    "key": "invalid",
                    "secret": "invalid",
                    "skip_instance_cache": True,
                },
            )

    @pytest.mark.parametrize(
        ("pandas_cursor", "ordered"),
        [
            ({"cursor_kwargs": {"unload": False}}, True),
            # The rows of an UNLOAD result can be in any order of its files.
            ({"cursor_kwargs": {"unload": True}}, False),
        ],
        indirect=["pandas_cursor"],
    )
    def test_fetch_across_chunks(self, pandas_cursor, ordered):
        """The fetch methods continue across chunks and count the rows they return."""
        pandas_cursor.execute(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')) AS t(k, s)",
            chunksize=2,
        )
        rows = [pandas_cursor.fetchone()]
        assert pandas_cursor.rownumber == 1
        rows += pandas_cursor.fetchmany(3)
        assert pandas_cursor.rownumber == 4
        rows += pandas_cursor.fetchall()
        assert pandas_cursor.rownumber == 5
        assert (rows if ordered else sorted(rows)) == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
            (4, "d"),
            (5, "e"),
        ]

    @pytest.mark.parametrize(
        ("pandas_cursor", "chunksize"),
        [
            ({}, None),
            ({}, 1_000),
            ({}, 1_000_000),
        ],
        indirect=["pandas_cursor"],
    )
    def test_get_chunk(self, pandas_cursor, chunksize):
        df = pandas_cursor.execute(
            "SELECT * FROM many_rows LIMIT 15",
            chunksize=chunksize,
        ).as_pandas()
        if chunksize:
            assert len(df.get_chunk(10)) == 10
            assert len(df.get_chunk(10)) == 5
            pytest.raises(StopIteration, lambda: df.get_chunk(10))
        else:
            assert len(df) == 15

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine", "chunksize"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto", None),
            ({"cursor_kwargs": {"unload": False}}, "auto", 1_000),
            ({"cursor_kwargs": {"unload": True}}, "auto", None),
        ],
        indirect=["pandas_cursor"],
    )
    def test_arraysize(self, pandas_cursor, parquet_engine, chunksize):
        pandas_cursor.arraysize = 5
        pandas_cursor.execute(
            "SELECT * FROM many_rows LIMIT 20",
            engine=parquet_engine,
            chunksize=chunksize,
        )
        assert len(pandas_cursor.fetchmany()) == 5

    @pytest.mark.parametrize(
        ("pandas_cursor", "unload"),
        [
            pytest.param({"cursor_kwargs": {"unload": False}}, False),
            pytest.param({"cursor_kwargs": {"unload": True}}, True),
        ],
        indirect=["pandas_cursor"],
        ids=["csv", "unload"],
    )
    def test_temporal_types(self, pandas_cursor, unload):
        """Temporal values convert as the contract of #1212 defines.

        Aware values are compared by instant, as the DataFrame holds them in UTC.
        """
        dtypes = {
            "timestamp": "datetime64[us]",
            "date": "datetime64[us]",
            "timestamp with time zone": "datetime64[us, UTC]",
            "time": "object",
            "time with time zone": "object",
        }
        columns = temporal.columns(unload)
        df = pandas_cursor.execute(temporal.query(unload)).as_pandas()
        assert {name: str(dtype) for name, dtype in df.dtypes.items()} == {
            c.name: dtypes[c.athena_type] for c in columns
        }
        assert [None if pd.isna(v) else v for v in df.iloc[0]] == [
            _pandas_value(c) for c in columns
        ]
        # The fetch methods read the same DataFrame, whose aware values are in UTC.
        row = pandas_cursor.fetchone()
        assert row == temporal.fetched_row(unload)
        assert [type(v) for v in row] == [type(v) for v in temporal.fetched_row(unload)]

    @pytest.mark.parametrize(
        "pandas_cursor",
        [{"cursor_kwargs": {"unload": True}}, {"cursor_kwargs": {"unload": True, "chunksize": 1}}],
        indirect=["pandas_cursor"],
        ids=["whole", "chunks"],
    )
    def test_unload_nested_timestamps(self, pandas_cursor):
        """UNLOAD timestamps, alone and inside arrays, rows, and maps, are microseconds."""
        pandas_cursor.execute(temporal.nested_query())
        df = pd.concat(pandas_cursor.iter_chunks()).sort_values("id")
        assert df["ts"].dtype == "datetime64[us]"
        assert [None if pd.isna(v) else v for v in df["ts"]] == temporal.NESTED_VALUES
        # The arrays are numpy arrays, and the rows and maps Python objects.
        assert {v.dtype for v in df["arr"]} == {np.dtype("datetime64[us]")}
        assert [v.tolist() for v in df["arr"]] == [[v] for v in temporal.NESTED_VALUES]
        assert df["st"].tolist() == [{"t": v} for v in temporal.NESTED_VALUES]
        assert df["*"].tolist() == [[("k", v)] for v in temporal.NESTED_VALUES]
        assert [v.tolist() for v in df["deep"]] == [
            [{"m": [("k", v)]}] for v in temporal.NESTED_VALUES
        ]

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=["pandas_cursor"]
    )
    def test_unload_int96_unit_option(self, pandas_cursor):
        """coerce_int96_timestamp_unit given to execute() replaces microseconds."""
        df = pandas_cursor.execute(
            "SELECT TIMESTAMP '2020-01-02 03:04:05.123' AS ts", coerce_int96_timestamp_unit="ms"
        ).as_pandas()
        assert df["ts"].dtype == "datetime64[ms]"
        assert df["ts"].tolist() == [pd.Timestamp(2020, 1, 2, 3, 4, 5, 123000)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "rows_left"),
        [
            ({"cursor_kwargs": {"unload": True}}, 2),
            ({"cursor_kwargs": {"unload": True, "chunksize": 1}}, 1),
        ],
        indirect=["pandas_cursor"],
        ids=["whole", "chunks"],
    )
    def test_unload_int96_unit_none(self, pandas_cursor, rows_left):
        """coerce_int96_timestamp_unit=None, pyarrow's default, keeps microseconds and chunks."""
        value = datetime(1600, 1, 2, 3, 4, 5, 123000)
        pandas_cursor.execute(
            "SELECT ts FROM (VALUES TIMESTAMP '1600-01-02 03:04:05.123', "
            "TIMESTAMP '1600-01-02 03:04:05.123') AS t (ts)",
            coerce_int96_timestamp_unit=None,
        )
        row = pandas_cursor.fetchone()
        assert row == (value,)
        assert type(row[0]) is datetime
        # The chunk left after fetchone(), or the whole result when it is not chunked.
        df = pd.concat(pandas_cursor.iter_chunks())
        assert len(df) == rows_left
        assert df["ts"].dtype == "datetime64[us]"
        assert set(df["ts"]) == {pd.Timestamp(value)}

    @pytest.mark.parametrize(
        ("pandas_cursor", "chunksize"),
        [
            ({}, None),
            ({}, 1_000),
            ({}, 1_000_000),
        ],
        indirect=["pandas_cursor"],
    )
    def test_complex(self, pandas_cursor, chunksize):
        pandas_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,CAST(col_timestamp AS time) AS col_time
              ,col_date
              ,col_binary
              ,col_array
              ,CAST(col_array AS json) AS col_array_json
              ,col_map
              ,CAST(col_map AS json) AS col_map_json
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """,
            chunksize=chunksize,
        )
        assert pandas_cursor.description == [
            ("col_boolean", "boolean", None, None, 0, 0, "UNKNOWN"),
            ("col_tinyint", "tinyint", None, None, 3, 0, "UNKNOWN"),
            ("col_smallint", "smallint", None, None, 5, 0, "UNKNOWN"),
            ("col_int", "integer", None, None, 10, 0, "UNKNOWN"),
            ("col_bigint", "bigint", None, None, 19, 0, "UNKNOWN"),
            ("col_float", "float", None, None, 17, 0, "UNKNOWN"),
            ("col_double", "double", None, None, 17, 0, "UNKNOWN"),
            ("col_string", "varchar", None, None, 2147483647, 0, "UNKNOWN"),
            ("col_varchar", "varchar", None, None, 10, 0, "UNKNOWN"),
            ("col_timestamp", "timestamp", None, None, 3, 0, "UNKNOWN"),
            ("col_time", "time", None, None, 3, 0, "UNKNOWN"),
            ("col_date", "date", None, None, 0, 0, "UNKNOWN"),
            ("col_binary", "varbinary", None, None, 1073741824, 0, "UNKNOWN"),
            ("col_array", "array", None, None, 0, 0, "UNKNOWN"),
            ("col_array_json", "json", None, None, 0, 0, "UNKNOWN"),
            ("col_map", "map", None, None, 0, 0, "UNKNOWN"),
            ("col_map_json", "json", None, None, 0, 0, "UNKNOWN"),
            ("col_struct", "row", None, None, 0, 0, "UNKNOWN"),
            ("col_decimal", "decimal", None, None, 10, 1, "UNKNOWN"),
        ]
        assert pandas_cursor.fetchall() == [
            (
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
                datetime(2017, 1, 1, 0, 0, 0).time(),
                date(2017, 1, 2),
                b"123",
                "[1, 2]",
                [1, 2],
                "{1=2, 3=4}",
                {"1": 2, "3": 4},
                "{a=1, b=2}",
                Decimal("0.1"),
            )
        ]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [({"cursor_kwargs": {"unload": True}}, "auto")],
        indirect=["pandas_cursor"],
    )
    def test_complex_unload_pyarrow(self, pandas_cursor, parquet_engine):
        # NOT_SUPPORTED: Unsupported Hive type: time, json
        pandas_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,col_date
              ,col_binary
              ,col_array
              ,col_map
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """,
            engine=parquet_engine,
        )
        assert pandas_cursor.description == [
            ("col_boolean", "boolean", None, None, 0, 0, "NULLABLE"),
            (
                "col_tinyint",
                "tinyint",
                None,
                None,
                3,
                0,
                "NULLABLE",
            ),
            (
                "col_smallint",
                "smallint",
                None,
                None,
                5,
                0,
                "NULLABLE",
            ),
            ("col_int", "integer", None, None, 10, 0, "NULLABLE"),
            ("col_bigint", "bigint", None, None, 19, 0, "NULLABLE"),
            ("col_float", "float", None, None, 17, 0, "NULLABLE"),
            ("col_double", "double", None, None, 17, 0, "NULLABLE"),
            ("col_string", "varchar", None, None, 2147483647, 0, "NULLABLE"),
            ("col_varchar", "varchar", None, None, 2147483647, 0, "NULLABLE"),
            ("col_timestamp", "timestamp", None, None, 3, 0, "NULLABLE"),
            ("col_date", "date", None, None, 0, 0, "NULLABLE"),
            ("col_binary", "varbinary", None, None, 1073741824, 0, "NULLABLE"),
            ("col_array", "array", None, None, 0, 0, "NULLABLE"),
            ("col_map", "map", None, None, 0, 0, "NULLABLE"),
            ("col_struct", "row", None, None, 0, 0, "NULLABLE"),
            ("col_decimal", "decimal", None, None, 10, 1, "NULLABLE"),
        ]
        rows = [
            (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
                row[7],
                row[8],
                row[9],
                row[10],
                row[11],
                list(row[12]),
                row[13],
                row[14],
                row[15],
            )
            for row in pandas_cursor.fetchall()
        ]
        assert rows == [
            (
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
                # ValueError: The truth value of an array with more than one element is ambiguous.
                # Use a.any() or a.all()
                list(np.array([1, 2], dtype=np.int32)),
                [(1, 2), (3, 4)],
                {"a": 1, "b": 2},
                Decimal("0.1"),
            )
        ]

    def test_fetch_no_data(self, offline_connection):
        with offline_connection.cursor(PandasCursor) as pandas_cursor:
            pytest.raises(ProgrammingError, pandas_cursor.as_pandas)

    # Every UNLOAD cursor prepares its statement with BaseCursor._prepare_unload(),
    # so one cursor stands for all of them.
    @pytest.mark.parametrize(
        ("operation", "parameters", "paramstyle", "query"),
        [
            ("SELECT 1", None, None, "SELECT 1"),
            ("SELECT 1", {}, None, "SELECT 1"),
            ("SELECT %(a)s", {"a": "it's"}, None, "SELECT 'it''s'"),
            ("SELECT %(a)s", {"a": "a\n  b"}, None, "SELECT 'a\n  b'"),
            ("SELECT ?", ["1"], "qmark", "SELECT ?"),
        ],
    )
    def test_unload_keeps_staging_directory_as_written(
        self, offline_connection, operation, parameters, paramstyle, query
    ):
        """GH-1506: a % in the staging directory reaches the UNLOAD destination as written."""
        with (
            offline_connection.cursor(PandasCursor, unload=True) as cursor,
            answered_requests(offline_connection.client) as requests,
            pytest.raises(OperationalError),
        ):
            cursor.execute(
                operation,
                parameters,
                s3_staging_dir="s3://bucket/100% done/",
                paramstyle=paramstyle,
            )
        operation_name, request = requests[0]
        assert operation_name == "StartQueryExecution"
        assert re.fullmatch(
            re.escape(f"UNLOAD (\n\t{query}\n)\nTO 's3://bucket/100% done/unload/")
            + r"\d{8}/[0-9a-f-]{36}/"
            + re.escape("'\nWITH (\n\tformat = 'PARQUET',\n\tcompression = 'SNAPPY'\n)"),
            request["QueryString"],
        )
        assert request.get("ExecutionParameters") == (["1"] if paramstyle else None)

    def test_unload_wraps_a_query_after_a_leading_comment(self, offline_connection):
        """GH-1506: a comment before SELECT, also one the formatter adds, keeps UNLOAD."""

        class TracingFormatter(DefaultParameterFormatter):
            def format(self, operation, parameters=None):
                return "/* trace */ " + super().format(operation, parameters)

        with (
            offline_connection.cursor(
                PandasCursor, unload=True, formatter=TracingFormatter()
            ) as cursor,
            answered_requests(offline_connection.client) as requests,
            pytest.raises(OperationalError),
        ):
            cursor.execute("SELECT %(a)s", {"a": 1})
        assert requests[0][1]["QueryString"].startswith("UNLOAD (\n\t/* trace */ SELECT 1\n)\n")

    def test_unload_rejects_staging_directory_with_single_quote(self, offline_connection):
        """GH-1506: Athena removes a single quote from the UNLOAD destination."""
        with (
            offline_connection.cursor(PandasCursor, unload=True) as cursor,
            pytest.raises(ProgrammingError),
        ):
            # offline_connection fails the test on any request to Athena.
            cursor.execute("SELECT 1", s3_staging_dir="s3://bucket/it's/")

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine", "chunksize"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto", None),
            ({"cursor_kwargs": {"unload": False}}, "auto", 1_000),
            ({"cursor_kwargs": {"unload": True}}, "auto", None),
        ],
        indirect=["pandas_cursor"],
    )
    def test_as_pandas(self, pandas_cursor, parquet_engine, chunksize):
        df = pandas_cursor.execute(
            "SELECT * FROM one_row", engine=parquet_engine, chunksize=chunksize
        ).as_pandas()
        if chunksize:
            df = pd.concat((d for d in df), ignore_index=True)
        assert df.shape[0] == 1
        assert df.shape[1] == 1
        assert [(row["number_of_rows"],) for _, row in df.iterrows()] == [(1,)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine", "chunksize"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto", None),
            ({"cursor_kwargs": {"unload": False}}, "auto", 1_000),
            ({"cursor_kwargs": {"unload": True}}, "auto", None),
        ],
        indirect=["pandas_cursor"],
    )
    def test_many_as_pandas(self, pandas_cursor, parquet_engine, chunksize):
        df = pandas_cursor.execute(
            "SELECT * FROM many_rows", engine=parquet_engine, chunksize=chunksize
        ).as_pandas()
        if chunksize:
            df = pd.concat((d for d in df), ignore_index=True)
        assert df.shape[0] == 10000
        assert df.shape[1] == 1
        assert [(row["a"],) for _, row in df.iterrows()] == [(i,) for i in range(10000)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "chunksize"),
        [
            ({}, None),
            ({}, 1_000),
            ({}, 1_000_000),
        ],
        indirect=["pandas_cursor"],
    )
    def test_complex_as_pandas(self, pandas_cursor, chunksize):
        df = pandas_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,CAST(col_timestamp AS time) AS col_time
              ,col_date
              ,col_binary
              ,col_array
              ,CAST(col_array AS json) AS col_array_json
              ,col_map
              ,CAST(col_map AS json) AS col_map_json
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """,
            chunksize=chunksize,
        ).as_pandas()
        if chunksize:
            df = pd.concat((d for d in df), ignore_index=True)
        assert df.shape[0] == 1
        assert df.shape[1] == 19
        dtypes = (
            df["col_boolean"].dtype.type,
            df["col_tinyint"].dtype.type,
            df["col_smallint"].dtype.type,
            df["col_int"].dtype.type,
            df["col_bigint"].dtype.type,
            df["col_float"].dtype.type,
            df["col_double"].dtype.type,
            df["col_string"].dtype.type,
            df["col_varchar"].dtype.type,
            df["col_timestamp"].dtype.type,
            df["col_time"].dtype.type,
            df["col_date"].dtype.type,
            df["col_binary"].dtype.type,
            df["col_array"].dtype.type,
            df["col_array_json"].dtype.type,
            df["col_map"].dtype.type,
            df["col_map_json"].dtype.type,
            df["col_struct"].dtype.type,
            df["col_decimal"].dtype.type,
        )
        assert dtypes == (
            np.bool_,
            np.int64,
            np.int64,
            np.int64,
            np.int64,
            np.float64,
            np.float64,
            str,
            str,
            np.datetime64,
            np.object_,
            np.datetime64,
            np.object_,
            str,
            np.object_,
            str,
            np.object_,
            str,
            np.object_,
        )
        rows = [
            (
                row["col_boolean"],
                row["col_tinyint"],
                row["col_smallint"],
                row["col_int"],
                row["col_bigint"],
                row["col_float"],
                row["col_double"],
                row["col_string"],
                row["col_varchar"],
                row["col_timestamp"],
                row["col_time"],
                row["col_date"],
                row["col_binary"],
                row["col_array"],
                row["col_array_json"],
                row["col_map"],
                row["col_map_json"],
                row["col_struct"],
                row["col_decimal"],
            )
            for _, row in df.iterrows()
        ]
        assert rows == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                pd.Timestamp(2017, 1, 1, 0, 0, 0),
                datetime(2017, 1, 1, 0, 0, 0).time(),
                pd.Timestamp(2017, 1, 2),
                b"123",
                "[1, 2]",
                [1, 2],
                "{1=2, 3=4}",
                {"1": 2, "3": 4},
                "{a=1, b=2}",
                Decimal("0.1"),
            )
        ]

    @pytest.mark.parametrize(
        ("pandas_cursor", "chunksize", "options", "sizes"),
        [
            ({"cursor_kwargs": {"unload": True}}, 2, {}, [2, 1]),
            (
                {"cursor_kwargs": {"unload": True}},
                1,
                {"dtype_backend": "numpy_nullable"},
                [1, 1, 1],
            ),
            ({"cursor_kwargs": {"unload": True}}, 2, {"columns": ["k", "i"]}, [2, 1]),
        ],
        indirect=["pandas_cursor"],
    )
    def test_unload_chunks(self, pandas_cursor, chunksize, options, sizes):
        """Chunked UNLOAD results match the whole result, including dtypes with NULL."""
        query = """
            SELECT * FROM (
              VALUES
                (1, 1, true, 'a', BIGINT '9007199254740993'),
                (2, NULL, NULL, NULL, BIGINT '2'),
                (3, 3, false, 'c', BIGINT '3')
            ) AS t(k, i, b, s, x)
            """
        whole = pandas_cursor.execute(query, **options).as_pandas()
        chunks = list(pandas_cursor.execute(query, chunksize=chunksize, **options).as_pandas())
        assert [len(chunk) for chunk in chunks] == sizes
        for chunk in chunks:
            pd.testing.assert_series_equal(chunk.dtypes, whole.dtypes)
        combined = pd.concat(chunks)
        assert combined.index.tolist() == list(range(len(combined)))
        pd.testing.assert_frame_equal(
            combined.sort_values("k").reset_index(drop=True),
            whole.sort_values("k").reset_index(drop=True),
            check_exact=True,
        )

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=["pandas_cursor"]
    )
    @pytest.mark.parametrize("columns", [["k", "missing"]])
    def test_unload_chunks_unknown_columns(self, pandas_cursor, columns):
        """Columns that are not in the result raise with chunks as without them."""
        query = "SELECT * FROM (VALUES (1, 'a')) AS t(k, s)"
        with pytest.raises(OperationalError):
            pandas_cursor.execute(query, columns=columns)
        with pytest.raises(OperationalError):
            pandas_cursor.execute(query, chunksize=1, columns=columns)

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=["pandas_cursor"]
    )
    def test_unload_chunks_empty(self, pandas_cursor):
        chunks = pandas_cursor.execute("SELECT * FROM one_row LIMIT 0", chunksize=2).as_pandas()
        df = pd.concat(list(chunks), ignore_index=True)
        assert df.shape == (0, 0)
        assert pandas_cursor.fetchall() == []

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=["pandas_cursor"]
    )
    def test_unload_chunks_complex(self, pandas_cursor):
        """Chunks of complex-typed UNLOAD results convert as the whole result does."""
        # NOT_SUPPORTED: Unsupported Hive type: time, json
        query = """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,col_date
              ,col_binary
              ,col_array
              ,col_map
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """
        whole = pandas_cursor.execute(query).as_pandas()
        chunks = list(pandas_cursor.execute(query, chunksize=1).as_pandas())
        assert len(chunks) == 1
        pd.testing.assert_series_equal(chunks[0].dtypes, whole.dtypes)
        pd.testing.assert_frame_equal(chunks[0], whole)

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [({"cursor_kwargs": {"unload": True}}, "auto")],
        indirect=["pandas_cursor"],
    )
    def test_complex_unload_as_pandas_pyarrow(self, pandas_cursor, parquet_engine):
        # NOT_SUPPORTED: Unsupported Hive type: time, json
        df = pandas_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,col_date
              ,col_binary
              ,col_array
              ,col_map
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """,
            engine=parquet_engine,
        ).as_pandas()
        assert df.shape[0] == 1
        assert df.shape[1] == 16
        dtypes = (
            df["col_boolean"].dtype.type,
            df["col_tinyint"].dtype.type,
            df["col_smallint"].dtype.type,
            df["col_int"].dtype.type,
            df["col_bigint"].dtype.type,
            df["col_float"].dtype.type,
            df["col_double"].dtype.type,
            df["col_string"].dtype.type,
            df["col_varchar"].dtype.type,
            df["col_timestamp"].dtype.type,
            df["col_date"].dtype.type,
            df["col_binary"].dtype.type,
            df["col_array"].dtype.type,
            df["col_map"].dtype.type,
            df["col_struct"].dtype.type,
            df["col_decimal"].dtype.type,
        )
        assert dtypes == (
            np.bool_,
            np.int8,
            np.int16,
            np.int32,
            np.int64,
            np.float32,
            np.float64,
            str,
            str,
            np.datetime64,
            np.datetime64,
            np.object_,
            np.object_,
            np.object_,
            np.object_,
            np.object_,
        )
        rows = [
            (
                row["col_boolean"],
                row["col_tinyint"],
                row["col_smallint"],
                row["col_int"],
                row["col_bigint"],
                row["col_float"],
                row["col_double"],
                row["col_string"],
                row["col_varchar"],
                row["col_timestamp"],
                row["col_date"],
                row["col_binary"],
                list(row["col_array"]),
                row["col_map"],
                row["col_struct"],
                row["col_decimal"],
            )
            for _, row in df.iterrows()
        ]
        assert rows == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                pd.Timestamp(2017, 1, 1, 0, 0, 0),
                pd.Timestamp(2017, 1, 2),
                b"123",
                # ValueError: The truth value of an array with more than one element is ambiguous.
                # Use a.any() or a.all()
                list(np.array([1, 2], dtype=np.int32)),
                [(1, 2), (3, 4)],
                {"a": 1, "b": 2},
                Decimal("0.1"),
            )
        ]

    def test_cancel(self, pandas_cursor):
        # GH-1687: cancel from another thread once the query has started, as a
        # start request can be retried for longer than any fixed delay.
        started = threading.Event()

        def cancel(c):
            started.wait()
            c.cancel()

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(cancel, pandas_cursor)
            try:
                pytest.raises(
                    DatabaseError,
                    lambda: pandas_cursor.execute(
                        """
                        SELECT a.a * rand(), b.a * rand()
                        FROM many_rows a
                        CROSS JOIN many_rows b
                        """,
                        on_start_query_execution=lambda _: started.set(),
                    ),
                )
            finally:
                # Release the thread if the query never started, and report what
                # the cancellation raised even when execute() did not raise.
                started.set()
                future.result()

    def test_closed(self, pandas_cursor):
        """GH-1207: a closed cursor rejects operations."""
        pandas_cursor.execute("SELECT * FROM one_row")
        pandas_cursor.close()

        with pytest.raises(ProgrammingError):
            pandas_cursor.execute("SELECT * FROM one_row")
        with pytest.raises(ProgrammingError):
            pandas_cursor.as_pandas()
        with pytest.raises(ProgrammingError):
            next(pandas_cursor.iter_chunks())

    def test_execute_interrupted_in_start_callback(self, pandas_cursor):
        """GH-1207: an interrupt in on_start_query_execution stops the query."""
        client = pandas_cursor.connection.client
        reported = []

        def on_start_query_execution(query_id):
            reported.append(query_id)
            raise KeyboardInterrupt

        with (
            patch.object(client, "stop_query_execution", wraps=client.stop_query_execution) as stop,
            pytest.raises(KeyboardInterrupt),
        ):
            pandas_cursor.execute(
                "SELECT * FROM one_row", on_start_query_execution=on_start_query_execution
            )

        stop.assert_called_once_with(QueryExecutionId=reported[0])

    def test_no_ops(self, offline_connection):
        conn = offline_connection
        cursor = conn.cursor(PandasCursor)
        cursor.close()
        conn.close()

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine", "chunksize"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto", None),
            ({"cursor_kwargs": {"unload": False}}, "auto", 1_000),
        ],
        indirect=["pandas_cursor"],
    )
    def test_show_columns(self, pandas_cursor, parquet_engine, chunksize):
        pandas_cursor.execute("SHOW COLUMNS IN one_row", engine=parquet_engine, chunksize=chunksize)
        assert pandas_cursor.description == [("field", "string", None, None, 0, 0, "UNKNOWN")]
        assert pandas_cursor.fetchall() == [("number_of_rows      ",)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine", "chunksize"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto", None),
            ({"cursor_kwargs": {"unload": False}}, "auto", 1_000),
        ],
        indirect=["pandas_cursor"],
    )
    def test_empty_result_ddl(self, pandas_cursor, parquet_engine, chunksize):
        table = "test_pandas_cursor_empty_result_" + "".join(
            random.choices(string.ascii_lowercase + string.digits, k=10)
        )
        df = pandas_cursor.execute(
            f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS
            {ENV.schema}.{table} (number_of_rows INT)
            ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
            LINES TERMINATED BY '\n' STORED AS TEXTFILE
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table}/'
            """,
            engine=parquet_engine,
            chunksize=chunksize,
        ).as_pandas()
        if chunksize:
            df = pd.concat((d for d in df), ignore_index=True)
        assert df.shape[0] == 0
        assert df.shape[1] == 0

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [({"cursor_kwargs": {"unload": True}}, "auto")],
        indirect=["pandas_cursor"],
    )
    def test_empty_result_dml_unload(self, pandas_cursor, parquet_engine):
        df = pandas_cursor.execute(
            """
            SELECT * FROM one_row LIMIT 0
            """,
            engine=parquet_engine,
        ).as_pandas()
        assert df.shape[0] == 0
        assert df.shape[1] == 0

    def test_ctas(self, pandas_cursor):
        table_name = f"test_ctas_pandas_{''.join(random.choices(string.ascii_lowercase, k=10))}"
        location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
        pandas_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{table_name}
            WITH (
                format='PARQUET',
                external_location='{location}'
            ) AS SELECT a FROM many_rows LIMIT 1
            """
        )
        assert pandas_cursor.description == [("rows", "bigint", None, None, 19, 0, "UNKNOWN")]
        # CTAS returns affected row count via rowcount, not via fetchone()
        assert pandas_cursor.rowcount == 1
        assert pandas_cursor.fetchone() is None

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_integer_na_values(self, pandas_cursor, parquet_engine):
        df = pandas_cursor.execute(
            """
            SELECT * FROM integer_na_values
            """,
            engine=parquet_engine,
        ).as_pandas()
        if pandas_cursor._unload:
            rows = [
                (
                    True if math.isnan(row["a"]) else row["a"],
                    True if math.isnan(row["b"]) else row["b"],
                )
                for _, row in df.iterrows()
            ]
            # If the UNLOAD option is enabled, it is converted to float for some reason.
            assert rows == [(1.0, 2.0), (1.0, True), (True, True)]
        else:
            rows = [(row["a"], row["b"]) for _, row in df.iterrows()]
            assert rows == [(1, 2), (1, pd.NA), (pd.NA, pd.NA)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_float_na_values(self, pandas_cursor, parquet_engine):
        df = pandas_cursor.execute(
            """
            SELECT * FROM (VALUES (0.33), (NULL)) AS t (col)
            """,
            engine=parquet_engine,
        ).as_pandas()
        rows = [(row["col"],) for _, row in df.iterrows()]
        np.testing.assert_equal(rows, [(0.33,), (np.nan,)])

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_boolean_na_values(self, pandas_cursor, parquet_engine):
        df = pandas_cursor.execute(
            """
            SELECT * FROM boolean_na_values
            """,
            engine=parquet_engine,
        ).as_pandas()
        rows = [(row["a"], row["b"]) for _, row in df.iterrows()]
        assert rows == [(True, False), (False, None), (None, None)]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_executemany(self, pandas_cursor, parquet_engine, empty_table):
        rows = [(1, "foo"), (2, "bar"), (3, "jim o'rourke")]
        pandas_cursor.executemany(
            f"INSERT INTO {empty_table} (a, b) VALUES (%(a)d, %(b)s)",
            [{"a": a, "b": b} for a, b in rows],
        )
        pandas_cursor.execute(f"SELECT * FROM {empty_table}", engine=parquet_engine)
        assert sorted(pandas_cursor.fetchall()) == list(rows)

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [({"cursor_kwargs": {"unload": False}}, "auto")],
        indirect=["pandas_cursor"],
    )
    def test_executemany_fetch(self, pandas_cursor, parquet_engine):
        pandas_cursor.executemany("SELECT %(x)d AS x FROM one_row", [{"x": i} for i in range(1, 2)])
        # Operations that have result sets are not allowed with executemany.
        pytest.raises(ProgrammingError, pandas_cursor.fetchall)
        pytest.raises(ProgrammingError, pandas_cursor.fetchmany)
        pytest.raises(ProgrammingError, pandas_cursor.fetchone)
        pytest.raises(ProgrammingError, pandas_cursor.as_pandas)

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_not_skip_blank_lines(self, pandas_cursor, parquet_engine):
        pandas_cursor.execute(
            """
            SELECT col FROM (VALUES (1), (NULL)) AS t (col)
            """,
            engine=parquet_engine,
        )
        assert len(pandas_cursor.fetchall()) == 2

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_null_vs_empty_string(self, pandas_cursor, parquet_engine):
        # TODO https://github.com/pyathena-dev/PyAthena/issues/118
        query = """
        SELECT * FROM (VALUES ('', 'a'), ('N/A', 'a'), ('NULL', 'a'), (NULL, 'a'))
        AS t (col1, col2)
        """
        pandas_cursor.execute(query, engine=parquet_engine)
        if pandas_cursor._unload:
            # NULL and empty characters are correctly converted when the UNLOAD option is enabled.
            np.testing.assert_equal(
                pandas_cursor.fetchall(),
                [("", "a"), ("N/A", "a"), ("NULL", "a"), (np.nan, "a")],
            )
        else:
            np.testing.assert_equal(
                pandas_cursor.fetchall(),
                [(np.nan, "a"), ("N/A", "a"), ("NULL", "a"), (np.nan, "a")],
            )
        pandas_cursor.execute(query, na_values=None, engine=parquet_engine)
        if pandas_cursor._unload:
            # NULL and empty characters are correctly converted when the UNLOAD option is enabled.
            np.testing.assert_equal(
                pandas_cursor.fetchall(),
                [("", "a"), ("N/A", "a"), ("NULL", "a"), (np.nan, "a")],
            )
        else:
            assert pandas_cursor.fetchall() == [
                ("", "a"),
                ("N/A", "a"),
                ("NULL", "a"),
                ("", "a"),
            ]

    @pytest.mark.parametrize(
        ("pandas_cursor", "parquet_engine"),
        [
            ({"cursor_kwargs": {"unload": False}}, "auto"),
            ({"cursor_kwargs": {"unload": True}}, "auto"),
        ],
        indirect=["pandas_cursor"],
    )
    def test_null_decimal_value(self, pandas_cursor, parquet_engine):
        pandas_cursor.execute("SELECT CAST(null AS DECIMAL) AS col_decimal", engine=parquet_engine)
        assert pandas_cursor.fetchall() == [(None,)]

    def test_iceberg_table(self, pandas_cursor):
        iceberg_table = "test_iceberg_table_pandas_cursor"
        pandas_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{iceberg_table} (
              id INT,
              col1 STRING
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{iceberg_table}/'
            tblproperties('table_type'='ICEBERG')
            """
        )
        pandas_cursor.execute(
            f"""
            INSERT INTO {ENV.schema}.{iceberg_table} (id, col1)
            VALUES (1, 'test1'), (2, 'test2')
            """
        )
        pandas_cursor.execute(
            f"""
            SELECT COUNT(*) FROM {ENV.schema}.{iceberg_table}
            """
        )
        assert pandas_cursor.fetchall() == [(2,)]

        pandas_cursor.execute(
            f"""
            UPDATE {ENV.schema}.{iceberg_table}
            SET col1 = 'test1_update'
            WHERE id = 1
            """
        )
        pandas_cursor.execute(
            f"""
            SELECT col1
            FROM {ENV.schema}.{iceberg_table}
            WHERE id = 1
            """
        )
        assert pandas_cursor.fetchall() == [("test1_update",)]

        pandas_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{iceberg_table}_merge (
              id INT,
              col1 STRING
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{iceberg_table}_merge/'
            tblproperties('table_type'='ICEBERG')
            """
        )
        pandas_cursor.execute(
            f"""
            INSERT INTO {ENV.schema}.{iceberg_table}_merge (id, col1)
            VALUES (1, 'foobar')
            """
        )
        pandas_cursor.execute(
            f"""
            MERGE INTO {ENV.schema}.{iceberg_table} AS t1
            USING {ENV.schema}.{iceberg_table}_merge AS t2
              ON t1.id = t2.id
            WHEN MATCHED
              THEN UPDATE SET col1 = t2.col1
            """
        )
        pandas_cursor.execute(
            f"""
            SELECT col1
            FROM {ENV.schema}.{iceberg_table}
            WHERE id = 1
            """
        )
        assert pandas_cursor.fetchall() == [("foobar",)]

        pandas_cursor.execute(
            f"""
            VACUUM {ENV.schema}.{iceberg_table}
            """
        )

        pandas_cursor.execute(
            f"""
            DELETE FROM {ENV.schema}.{iceberg_table}
            WHERE id = 2
            """
        )
        pandas_cursor.execute(
            f"""
            SELECT COUNT(*) FROM {ENV.schema}.{iceberg_table}
            """
        )
        assert pandas_cursor.fetchall() == [(1,)]

    def test_execute_with_callback(self, pandas_cursor):
        """Test that callback is invoked with query_id when on_start_query_execution is provided."""
        callback_results = []

        def test_callback(query_id: str):
            callback_results.append(query_id)

        pandas_cursor.execute("SELECT 1", on_start_query_execution=test_callback)

        assert len(callback_results) == 1
        assert callback_results[0] == pandas_cursor.query_id
        assert pandas_cursor.query_id is not None

    @pytest.mark.parametrize("pandas_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=True)
    @pytest.mark.parametrize("option", ["filesystem", "storage_options"])
    def test_unload_with_filesystem_options(self, pandas_cursor, option):
        """filesystem or storage_options given to execute() read the UNLOAD result."""
        fs_kwargs = {
            "client": pandas_cursor.connection.s3_client,
            "retry_config": pandas_cursor.connection.retry_config,
            "skip_instance_cache": True,
        }
        kwargs = (
            {"filesystem": S3FileSystem(**fs_kwargs)}
            if option == "filesystem"
            else {"storage_options": fs_kwargs}
        )
        df = pandas_cursor.execute("SELECT * FROM one_row", **kwargs).as_pandas()
        assert df.to_dict("records") == [{"number_of_rows": 1}]

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"auto_optimize_chunksize": True}}], indirect=True
    )
    def test_pandas_cursor_auto_optimize_chunksize_enabled(self, pandas_cursor, monkeypatch):
        """auto_optimize_chunksize chunks a CSV result of Athena by its size."""
        # Make the five-row result exceed the size threshold, one byte per row.
        monkeypatch.setattr(AthenaPandasResultSet, "LARGE_FILE_THRESHOLD_BYTES", 0)
        monkeypatch.setattr(AthenaPandasResultSet, "ESTIMATED_BYTES_PER_ROW", 1)
        monkeypatch.setattr(AthenaPandasResultSet, "AUTO_CHUNK_THRESHOLD_MEDIUM", 0)
        monkeypatch.setattr(AthenaPandasResultSet, "AUTO_CHUNK_SIZE_MEDIUM", 2)
        pandas_cursor.execute("SELECT number FROM (VALUES (1), (2), (3), (4), (5)) AS t(number)")
        chunks = list(pandas_cursor.iter_chunks())
        assert [len(chunk) for chunk in chunks] == [2, 2, 1]
        assert pd.concat(chunks)["number"].tolist() == [1, 2, 3, 4, 5]

    @pytest.mark.parametrize(
        ("cursor_kwargs", "size_options", "read", "expected"),
        [
            ({}, {}, "iter_chunks", [5]),
            (
                {},
                {"AUTO_CHUNK_THRESHOLD_LARGE": 0, "AUTO_CHUNK_SIZE_LARGE": 2},
                "iter_chunks",
                [2, 2, 1],
            ),
            (
                {},
                {"AUTO_CHUNK_THRESHOLD_MEDIUM": 0, "AUTO_CHUNK_SIZE_MEDIUM": 2},
                "as_pandas",
                None,
            ),
            (
                {"chunksize": 3},
                {"AUTO_CHUNK_THRESHOLD_MEDIUM": 0, "AUTO_CHUNK_SIZE_MEDIUM": 2},
                "iter_chunks",
                [3, 2],
            ),
        ],
        ids=["small", "large", "medium-as_pandas", "explicit_chunksize"],
    )
    def test_auto_optimize_chunksize(
        self, tmp_path, monkeypatch, cursor_kwargs, size_options, read, expected
    ):
        """auto_optimize_chunksize chunks a CSV result by its size; a chunksize wins.

        as_pandas() joins the chunks into the whole result. No AWS calls; the result
        file is a local file.
        """
        if size_options:
            # Make the five-row result exceed the size threshold, one byte per row.
            monkeypatch.setattr(AthenaPandasResultSet, "LARGE_FILE_THRESHOLD_BYTES", 0)
            monkeypatch.setattr(AthenaPandasResultSet, "ESTIMATED_BYTES_PER_ROW", 1)
        for name, value in size_options.items():
            monkeypatch.setattr(AthenaPandasResultSet, name, value)
        rows = [(str(number),) for number in range(1, 6)]
        with _offline_cursor(
            tmp_path, [("number", "integer")], rows, auto_optimize_chunksize=True, **cursor_kwargs
        ) as (cursor, _):
            cursor.execute("SELECT 1")
            if read == "as_pandas":
                df = cursor.as_pandas()
                assert df["number"].tolist() == [1, 2, 3, 4, 5]
                assert df.index.tolist() == [0, 1, 2, 3, 4]
            else:
                chunks = list(cursor.iter_chunks())
                assert [len(chunk) for chunk in chunks] == expected
                assert pd.concat(chunks)["number"].tolist() == [1, 2, 3, 4, 5]

    def test_whole_result_chunks_after_close(self, pandas_cursor):
        """GH-1209: an iterator of the whole result raises once its result set is closed."""
        pandas_cursor.execute("SELECT number FROM (VALUES (1), (2), (3)) AS t(number)")
        result_set = pandas_cursor.result_set
        chunks = result_set.iter_chunks()
        result_set.close()
        with pytest.raises(ProgrammingError):
            next(chunks)

    def test_pandas_cursor_whole_result_reused(self, pandas_cursor):
        """Test that as_pandas() and iter_chunks() do not consume the fetched rows."""
        pandas_cursor.execute("SELECT number FROM (VALUES (1), (2), (3)) AS t(number)")
        df = pandas_cursor.as_pandas()
        assert df["number"].tolist() == [1, 2, 3]
        assert pandas_cursor.as_pandas() is df
        df["number"] = 0

        assert pandas_cursor.fetchone() == (1,)
        assert [len(chunk) for chunk in pandas_cursor.iter_chunks()] == [3]
        assert [len(chunk) for chunk in pandas_cursor.iter_chunks()] == [3]
        assert pandas_cursor.as_pandas() is df
        assert pandas_cursor.fetchall() == [(2,), (3,)]

    @pytest.mark.parametrize(
        "pandas_cursor",
        [
            pytest.param({}, id="default"),
            pytest.param(
                {"work_group": ENV.managed_work_group, "s3_staging_dir": ""},
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["pandas_cursor"],
    )
    def test_fetch_all_rows(self, pandas_cursor):
        pandas_cursor.execute(
            "SELECT 1 AS col, CAST('12:34:56' AS TIME) AS col_time, X'0001' AS col_binary, "
            "json_parse('{\"a\": 1}') AS col_json, CAST('[1, 2]' AS JSON) AS col_json_string, "
            "CAST(NULL AS JSON) AS col_json_null "
            "UNION ALL SELECT 2, CAST('12:34:56' AS TIME), X'0001', json_parse('[1, \"x\"]'), "
            "json_parse('\"s\"'), NULL ORDER BY col"
        )
        assert pandas_cursor.fetchall() == [
            (1, datetime(2017, 1, 1, 12, 34, 56).time(), b"\x00\x01", {"a": 1}, "[1, 2]", None),
            (2, datetime(2017, 1, 1, 12, 34, 56).time(), b"\x00\x01", [1, "x"], "s", None),
        ]

        pandas_cursor.execute(CONVERTED_VALUES_QUERY)
        assert pandas_cursor.fetchall() == [CONVERTED_VALUES_ROW]

    def test_ambiguous_time_zone_value(self, pandas_cursor):
        """A local time that its zone repeats raises DataError instead of choosing one.

        A whole read converts the values in execute().
        """
        with pytest.raises(DataError, match="col_timestamp_tz"):
            pandas_cursor.execute(AMBIGUOUS_TIME_ZONE_QUERY)

    @pytest.mark.parametrize(
        "pandas_cursor", [{"cursor_kwargs": {"chunksize": 1}}], indirect=["pandas_cursor"]
    )
    def test_ambiguous_time_zone_value_chunked(self, pandas_cursor):
        """A chunked read raises DataError when it reads the chunk with the value."""
        pandas_cursor.execute(AMBIGUOUS_TIME_ZONE_QUERY)
        with pytest.raises(DataError, match="col_timestamp_tz"):
            pandas_cursor.fetchall()

    @pytest.mark.skipif(not ENV.managed_work_group, reason="AWS_ATHENA_MANAGED_WORKGROUP not set")
    @pytest.mark.usefixtures("aws_test_schema")
    def test_managed_results_match_result_file(self):
        """Managed results have the dtypes and values of the CSV result file.

        The cursor's converter applies to them, including a custom one.
        """
        results = []
        for kwargs in ({}, {"work_group": ENV.managed_work_group, "s3_staging_dir": ""}):
            converter = DefaultPandasTypeConverter()
            converter.set("varchar", lambda value: value.upper() if value else value)
            with (
                contextlib.closing(connect(**kwargs)) as conn,
                conn.cursor(PandasCursor, converter=converter) as cursor,
            ):
                cursor.execute(RESULT_FILE_VALUES_QUERY)
                results.append((cursor.as_pandas(), cursor.fetchone()))
        (df, row), (managed_df, managed_row) = results
        pd.testing.assert_frame_equal(managed_df, df)
        assert managed_row == row
        assert row[1] == 'A,"B"\nC'

    @pytest.mark.parametrize(
        "pandas_cursor",
        [
            pytest.param({}, id="default"),
            pytest.param(
                {"work_group": ENV.managed_work_group, "s3_staging_dir": ""},
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["pandas_cursor"],
    )
    def test_duplicate_column_names(self, pandas_cursor):
        pandas_cursor.execute(
            "SELECT 1 AS x, 'a' AS x, CAST('01:02:03' AS TIME) AS x, 'b' AS y, "
            "json_parse('[1]') AS j, json_parse('[2]') AS j, CAST('12:34:56' AS TIME) AS t, 2 AS t"
        )
        assert pandas_cursor.fetchall() == [
            (
                1,
                "a",
                datetime(2017, 1, 1, 1, 2, 3).time(),
                "b",
                [1],
                [2],
                datetime(2017, 1, 1, 12, 34, 56).time(),
                2,
            )
        ]
        assert pandas_cursor.as_pandas().columns.tolist() == [
            "x",
            "x.1",
            "x.2",
            "y",
            "j",
            "j.1",
            "t",
            "t.1",
        ]

    @pytest.mark.parametrize("engine", ["c", "python"])
    def test_duplicate_column_names_with_newline(self, pandas_cursor, engine):
        """Columns with the same name keep their own types, with a newline in the name."""
        pandas_cursor.execute(
            'SELECT 1 AS "a\nb", CAST(\'01:02:03\' AS TIME) AS "a\nb", '
            "INTERVAL '2' DAY AS \"a\nb\"",
            engine=engine,
        )
        assert pandas_cursor.fetchall() == [
            (1, datetime(2017, 1, 1, 1, 2, 3).time(), "2 00:00:00.000")
        ]
        assert pandas_cursor.as_pandas().columns.tolist() == ["a\nb", "a\nb.1", "a\nb.2"]

    @pytest.mark.parametrize(
        ("query", "execute_kwargs", "expected_rows", "expected_columns"),
        [
            (
                'SELECT CAST(\'01:02:03\' AS TIME) AS "a\\b", 1 AS "a\\b"',
                {"engine": "python", "escapechar": "\\"},
                [(datetime(2017, 1, 1, 1, 2, 3).time(), 1)],
                ["ab", "ab.1"],
            ),
            (
                "SELECT 1 AS x, 2 AS x WHERE false",
                {"engine": "python", "sep": None},
                [],
                ["x", "x.1"],
            ),
        ],
        ids=["escapechar", "detected_delimiter"],
    )
    def test_duplicate_column_names_header_options(
        self, pandas_cursor, query, execute_kwargs, expected_rows, expected_columns
    ):
        """Options that change how pandas reads the header still apply to the column labels."""
        pandas_cursor.execute(query, **execute_kwargs)
        assert pandas_cursor.fetchall() == expected_rows
        assert pandas_cursor.as_pandas().columns.tolist() == expected_columns

    @pytest.mark.parametrize(
        ("execute_kwargs", "expected_row", "expected_columns"),
        [
            ({"names": ["a", "b", "x.1"]}, (1, 2, "c"), ["a", "b", "x.1"]),
            ({"usecols": [1, 2]}, (2, "c"), ["x.1", "y"]),
            ({"usecols": ["x.1", "y"]}, (2, "c"), ["x.1", "y"]),
        ],
    )
    def test_duplicate_column_names_read_options(
        self, pandas_cursor, execute_kwargs, expected_row, expected_columns
    ):
        """The column types follow the columns that the read options rename or select."""
        pandas_cursor.execute("SELECT 1 AS x, 2 AS x, 'c' AS y", **execute_kwargs)
        assert pandas_cursor.fetchall() == [expected_row]
        assert pandas_cursor.as_pandas().columns.tolist() == expected_columns

    @pytest.mark.parametrize(
        "execute_kwargs",
        [
            {},
            {
                "block_size": 2048,
                "cache_type": "none",
                "s3_max_workers": 3,
                "auto_optimize_chunksize": False,
            },
        ],
    )
    def test_read_options(self, execute_kwargs):
        """The cursor's read options reach the result set, and execute() overrides them.

        No AWS calls; the query and its result set are mocked.
        """
        cursor_kwargs = {
            "block_size": 1024,
            "cache_type": "bytes",
            "s3_max_workers": 2,
            "auto_optimize_chunksize": True,
        }
        cursor = PandasCursor(
            connection=MagicMock(),
            converter=MagicMock(),
            formatter=MagicMock(),
            retry_config=RetryConfig(),
            **cursor_kwargs,
        )
        query_execution = MagicMock(state=AthenaQueryExecution.STATE_SUCCEEDED)
        with (
            patch.object(PandasCursor, "_execute_query", return_value="query_id"),
            patch.object(PandasCursor, "_poll", return_value=query_execution),
            patch("pyathena.pandas.cursor.AthenaPandasResultSet") as result_set_class,
        ):
            cursor.execute("SELECT 1", **execute_kwargs)
        kwargs = result_set_class.call_args.kwargs
        expected = {**cursor_kwargs, **execute_kwargs}
        expected["max_workers"] = expected.pop("s3_max_workers")
        assert {key: kwargs[key] for key in expected} == expected

    @pytest.mark.parametrize(
        "pandas_cursor",
        [
            pytest.param({"converter": _pandas_converter_without_bigint_dtype()}, id="default"),
            pytest.param(
                {
                    "work_group": ENV.managed_work_group,
                    "s3_staging_dir": "",
                    "converter": _pandas_converter_without_bigint_dtype(),
                },
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["pandas_cursor"],
    )
    def test_integer_without_dtype(self, pandas_cursor):
        pandas_cursor.execute(
            "SELECT * FROM (VALUES BIGINT '1', NULL) AS t(col_bigint) ORDER BY col_bigint"
        )
        df = pandas_cursor.as_pandas()
        assert df["col_bigint"].dtype == np.float64
        assert df["col_bigint"].iloc[0] == 1.0
        assert math.isnan(df["col_bigint"].iloc[1])

    @pytest.mark.parametrize(
        ("pandas_cursor", "kwargs"),
        [
            pytest.param({}, {}, id="default"),
            pytest.param({}, {"chunksize": 1}, id="chunked"),
            pytest.param({}, {"index_col": "col_json"}, id="index"),
            pytest.param({}, {"index_col": ["col_int", "col_json"]}, id="multi_index"),
            pytest.param(
                {},
                {
                    "usecols": [
                        "col_int",
                        "col_bigint",
                        "col_json",
                        "col_binary",
                        "col_json_not_null",
                        "col_time",
                    ]
                },
                id="usecols",
            ),
            pytest.param(
                {"work_group": ENV.managed_work_group, "s3_staging_dir": ""},
                {},
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["pandas_cursor"],
    )
    def test_integer_and_json_with_null(self, pandas_cursor, kwargs):
        pandas_cursor.execute(
            """
            SELECT * FROM (VALUES
              (1, BIGINT '9007199254740993', json_parse('9007199254740993'), X'01',
               json_parse('9007199254740995'), CAST('01:02:03' AS TIME)),
              (2, NULL, NULL, NULL, json_parse('9007199254740997'), CAST(NULL AS TIME))
            ) AS t(col_int, col_bigint, col_json, col_binary, col_json_not_null, col_time)
            ORDER BY col_int
            """,
            **kwargs,
        )
        df = pandas_cursor.as_pandas()
        if "chunksize" in kwargs:
            df = pd.concat([df.get_chunk(1), *df])

        def column(name):
            if name in df.index.names:
                return df.index.get_level_values(name)
            return df[name]

        assert column("col_int").dtype == pd.Int64Dtype()
        assert column("col_bigint").dtype == pd.Int64Dtype()
        assert column("col_json").dtype == np.object_
        # A json column without NULL keeps the dtype that pandas infers.
        assert column("col_json_not_null").dtype == np.int64
        assert column("col_bigint").tolist() == [9007199254740993, pd.NA]
        if isinstance(df.index, pd.MultiIndex):
            # A MultiIndex level holds None as NaN.
            json_values = column("col_json").tolist()
            assert json_values[0] == 9007199254740993
            assert isinstance(json_values[0], int)
            assert pd.isna(json_values[1])
        else:
            assert column("col_json").tolist() == [9007199254740993, None]
        assert column("col_json_not_null").tolist() == [9007199254740995, 9007199254740997]
        assert column("col_binary").tolist() == [b"\x01", None]
        assert column("col_time").tolist() == [datetime(2017, 1, 1, 1, 2, 3).time(), None]


@pytest.mark.parametrize("cursor_class", [PandasCursor, AsyncPandasCursor, AioPandasCursor])
def test_s3_max_workers_default(cursor_class):
    # GH-1332: the pandas cursors default s3_max_workers to None, so that the
    # filesystem that reads the result files takes the connection pool of the
    # S3 client; they used to default to cpu_count() * 5.
    default = inspect.signature(cursor_class.__init__).parameters["s3_max_workers"].default
    assert default is None


class TestPandasCursorAthenaDuckDB:
    @requires_duckdb
    def test_get_query_result_stream(self):
        with (
            contextlib.closing(connect(work_group=ENV.duckdb_work_group)) as conn,
            conn.cursor(PandasCursor) as cursor,
        ):
            cursor.execute(RESULT_STREAM_FRAME_QUERY, result_fetcher="GetQueryResultStream")
            df = cursor.as_pandas()
            row = dict(zip(RESULT_STREAM_FRAME_COLUMNS, cursor.fetchone(), strict=True))
        assert list(df.columns) == RESULT_STREAM_FRAME_COLUMNS
        # The dtypes of pandas.read_parquet() for an UNLOAD result.
        assert df.dtypes.astype(str).to_dict() == {
            "bo": "bool",
            "n": "float64",
            "hi": "object",
            "uhi": "object",
            "dec": "object",
            "dt": "datetime64[us]",
            "ts": "datetime64[us]",
            "tstz": "datetime64[us, UTC]",
            **dict.fromkeys(RESULT_STREAM_FRAME_TEXT, "str"),
            "iv": "str",
            "g": "object",
            "l": "object",
            "st": "object",
            "m": "object",
            "ts_ns": "datetime64[ns]",
            # pandas holds no nanoseconds in a time.
            "t_ns": "str",
        }
        assert row["ts_ns"] == pd.Timestamp(RESULT_STREAM_FRAME_TS_NS)
        assert row["t_ns"] == "00:00:00.000000001"
        assert {k: row[k] for k in ("hi", "uhi", "dec", "dt", "ts", "tstz", "iv", "g")} == {
            "hi": Decimal(DUCKDB_HUGEINT_MAX),
            "uhi": Decimal(DUCKDB_UHUGEINT_MAX),
            "dec": Decimal("12.34"),
            "dt": date(2024, 1, 2),
            "ts": datetime(2024, 1, 2, 3, 4, 5, 123456),
            "tstz": datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
            "iv": "1 year 2 months 3 days 04:05:06.789",
            "g": RESULT_STREAM_FRAME_POINT,
        }
        assert {k: row[k] for k in RESULT_STREAM_FRAME_TEXT} == RESULT_STREAM_FRAME_TEXT

    @requires_duckdb
    def test_get_query_result_stream_chunks(self):
        with (
            contextlib.closing(connect(work_group=ENV.duckdb_work_group)) as conn,
            conn.cursor(PandasCursor, chunksize=3000) as cursor,
        ):
            cursor.execute(RESULT_STREAM_CHUNKS_QUERY, result_fetcher="GetQueryResultStream")
            chunks = list(cursor.iter_chunks())
        assert [len(chunk) for chunk in chunks] == [3000, 2000]
        assert pd.concat(chunks)["i"].tolist() == list(range(5000))
