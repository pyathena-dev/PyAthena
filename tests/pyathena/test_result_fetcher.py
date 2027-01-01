# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import asyncio
import io
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody

from pyathena.aio.arrow.cursor import AioArrowCursor
from pyathena.aio.connection import AioConnection
from pyathena.aio.cursor import AioCursor
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.polars.cursor import AioPolarsCursor
from pyathena.aio.result_set import AthenaAioResultSet
from pyathena.aio.s3fs.cursor import AioS3FSCursor
from pyathena.arrow.async_cursor import AsyncArrowCursor
from pyathena.arrow.cursor import ArrowCursor
from pyathena.async_cursor import AsyncCursor, AsyncDictCursor
from pyathena.connection import Connection
from pyathena.converter import DefaultTypeConverter
from pyathena.cursor import Cursor, DictCursor
from pyathena.engine import ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3, ENGINE_DUCKDB
from pyathena.error import OperationalError, ProgrammingError
from pyathena.options import ExecuteOptions
from pyathena.pandas.async_cursor import AsyncPandasCursor
from pyathena.pandas.converter import DefaultPandasTypeConverter
from pyathena.pandas.cursor import PandasCursor
from pyathena.polars.async_cursor import AsyncPolarsCursor
from pyathena.polars.cursor import PolarsCursor
from pyathena.result_set import AthenaDictResultSet, AthenaResultSet
from pyathena.s3fs.async_cursor import AsyncS3FSCursor
from pyathena.s3fs.cursor import S3FSCursor
from pyathena.stream.converter import StreamConverter
from pyathena.util import RetryConfig
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    FAILED_EXECUTION_RESPONSES,
    ThrottledOperation,
    answered_result_stream,
    succeeded_query_execution_data,
)

_OUTPUT_LOCATION = "s3://bucket/path/query-id.csv"
_DDL_OUTPUT_LOCATION = "s3://bucket/path/query-id.txt"
_LABELS = {"Data": [{"VarCharValue": "a"}]}
_FALLBACK_WARNING = "Falling back to GetQueryResults API"
_DENIED_WARNING = "GetQueryResultStream was denied"

# The cursors whose result sets read result files, and so read "S3" and "GetQueryResults".
_FILE_CURSORS = [S3FSCursor, ArrowCursor, PandasCursor, PolarsCursor]


def _connection(connection_class=Connection, **kwargs):
    """Build a connection with placeholder settings; building it sends no request."""
    return connection_class(
        region_name="us-east-1",
        s3_staging_dir="s3://bucket/path/",
        aws_access_key_id="access_key",
        aws_secret_access_key="secret_key",
        **kwargs,
    )


def _responses(
    output_location,
    query="SELECT 1",
    engine_version=ATHENA_ENGINE_VERSION_3,
    described=True,
    statement_types=("DML", "SELECT"),
):
    """Build the responses of a query that succeeds with one integer column ``a`` = 1.

    Args:
        output_location: The output location of the query, or None, as with managed
            query results.
        query: The query, as the query execution reports it.
        engine_version: The engine that ran the query.
        described: Whether ``GetQueryResults`` describes the column; without it, the
            metadata has no columns and no rows, as for a statement without rows.
        statement_types: The ``StatementType`` and ``SubstatementType`` of the query.

    Returns:
        The response to each operation name. ``GetQueryResults`` returns the column
        labels and the row, and the result file on S3 is empty.
    """
    statement_type, substatement_type = statement_types
    query_execution = succeeded_query_execution_data(
        "query-id",
        query,
        datetime.now(UTC),
        statement_type=statement_type,
        substatement_type=substatement_type,
    )
    query_execution["EngineVersion"] = {"EffectiveEngineVersion": engine_version}
    if output_location:
        query_execution["ResultConfiguration"] = {"OutputLocation": output_location}
    if not described:
        return {
            **FAILED_EXECUTION_RESPONSES,
            "GetQueryExecution": {"QueryExecution": query_execution},
            "GetQueryResults": {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": []}, "Rows": []}},
        }
    return {
        **FAILED_EXECUTION_RESPONSES,
        "GetQueryExecution": {"QueryExecution": query_execution},
        "GetQueryResults": {
            "ResultSet": {
                "ResultSetMetadata": {
                    "ColumnInfo": [
                        {
                            "Name": "a",
                            "Type": "integer",
                            "Precision": 10,
                            "Scale": 0,
                            "Nullable": "UNKNOWN",
                        }
                    ]
                },
                # A DDL result has no row of column labels, and its result file is a .txt;
                # it has two rows, so that a lost first row is not restored from the
                # page that S3FS reads with the metadata.
                "Rows": (
                    [{"Data": [{"VarCharValue": "1"}]}, {"Data": [{"VarCharValue": "2"}]}]
                    if output_location and output_location.endswith(".txt")
                    else [_LABELS, {"Data": [{"VarCharValue": "1"}]}]
                ),
            }
        },
        "HeadObject": {"ContentLength": 0},
    }


def _stream_data(*values):
    """Serialize an Arrow IPC stream of the column ``a``, one record batch per argument.

    Args:
        *values: The values of each batch; ``(1,), (), (2,)`` if none are given, so
            that the rows are read from two record batches with an empty one between.

    Returns:
        The stream.
    """
    sink = io.BytesIO()
    schema = pa.schema([("a", pa.int32())])
    with pa.ipc.new_stream(sink, schema) as writer:
        for batch_values in values or ((1,), (), (2,)):
            writer.write_batch(pa.record_batch([pa.array(batch_values, pa.int32())], schema=schema))
    return sink.getvalue()


class _Requests(list):
    """The recorded requests, and the bodies of the ``GetQueryResultStream`` responses."""

    def __init__(self):
        super().__init__()
        self.bodies = []


@contextmanager
def _answered(
    connection,
    output_location,
    query="SELECT 1",
    engine_version=ATHENA_ENGINE_VERSION_3,
    stream_data=None,
    stream_errors=(),
    described=True,
    statement_types=("DML", "SELECT"),
):
    """Answer the Athena and S3 requests of a connection without AWS, and record them.

    Args:
        connection: The connection.
        output_location: The output location of the query, or None.
        query: The query, as the query execution reports it.
        engine_version: The engine that ran the query.
        stream_data: The body of the ``GetQueryResultStream`` responses;
            ``_stream_data()`` if None.
        stream_errors: The error code of each ``GetQueryResultStream`` request in
            turn, or None for a response; the requests after them are answered.
        described: Whether ``GetQueryResults`` describes the column; see
            ``_responses()``.
        statement_types: The ``StatementType`` and ``SubstatementType`` of the query.

    Yields:
        The operation name and parameters of each request, in order, with the bodies
        of the ``GetQueryResultStream`` responses in ``bodies``.
    """
    responses = _responses(output_location, query, engine_version, described, statement_types)
    requests = _Requests()
    data = _stream_data() if stream_data is None else stream_data
    errors = list(stream_errors)

    def answer(operation, parameters):
        requests.append((operation, parameters))
        if operation == "GetQueryResultStream":
            code = errors.pop(0) if errors else None
            if code is not None:
                raise ClientError({"Error": {"Code": code, "Message": "no"}}, operation)
            body = io.BytesIO(data)
            requests.bodies.append(body)
            return {
                "Body": StreamingBody(body, len(data)),
                "ResponseMetadata": {"HTTPHeaders": {"content-length": str(len(data))}},
            }
        response = responses[operation]
        if operation == "GetQueryResults":
            # A page holds at most MaxResults rows, counting the column labels.
            result_set = response["ResultSet"]
            rows = result_set["Rows"][: parameters["MaxResults"]]
            response = {**response, "ResultSet": {**result_set, "Rows": rows}}
        return response

    with (
        patch.object(connection.client, "_make_api_call", side_effect=answer),
        patch.object(connection.s3_client, "_make_api_call", side_effect=answer),
    ):
        yield requests


def _row_source(requests):
    """Tell where a result set read its rows from, from the requests that it sent.

    Every result set reads its metadata with a ``GetQueryResults`` request of one row,
    or with the first page of its rows. The rows are read from ``GetQueryResults``
    with pages of 1,000 rows, from ``GetQueryResultStream`` when a request of it was
    answered, and from S3 starting with ``HeadObject`` on the result file.

    Args:
        requests: The recorded requests.

    Returns:
        ``"GetQueryResults"``, ``"GetQueryResultStream"``, ``"S3"``, or None if it
        read from none of them.
    """
    operations = [operation for operation, _ in requests]
    if requests.bodies:
        assert "HeadObject" not in operations
        return "GetQueryResultStream"
    pages = [
        parameters
        for operation, parameters in requests
        if operation == "GetQueryResults" and parameters["MaxResults"] > 1
    ]
    if "HeadObject" in operations:
        assert not pages
        return "S3"
    return "GetQueryResults" if pages else None


def _fetched_values(cursor):
    """Fetch the rows of a cursor as plain tuples."""
    return [tuple(row) for row in cursor.fetchall()]


@pytest.mark.parametrize("cursor_class", _FILE_CURSORS)
@pytest.mark.parametrize(
    ("result_fetcher", "output_location", "source", "warns"),
    [
        ("auto", _OUTPUT_LOCATION, "S3", False),
        ("auto", None, "GetQueryResults", True),
        ("GetQueryResults", _OUTPUT_LOCATION, "GetQueryResults", False),
        ("GetQueryResults", None, "GetQueryResults", False),
        ("S3", _OUTPUT_LOCATION, "S3", False),
    ],
)
def test_file_result_set_reads_rows_from_selected_source(
    cursor_class, result_fetcher, output_location, source, warns, caplog
):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with caplog.at_level(logging.WARNING), _answered(conn, output_location) as requests:
        cursor.execute("SELECT 1", result_fetcher=result_fetcher)
        values = _fetched_values(cursor)
    assert _row_source(requests) == source
    # The result file is empty; GetQueryResults has the row.
    assert values == ([(1,)] if source == "GetQueryResults" else [])
    assert (_FALLBACK_WARNING in caplog.text) is warns


@pytest.mark.parametrize("cursor_class", _FILE_CURSORS)
@pytest.mark.parametrize("substatement_type", ["UPDATE", "DELETE", "MERGE", "VACUUM_TABLE"])
def test_file_result_set_skips_result_file_of_statements_without_rows(
    cursor_class, substatement_type
):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(conn, _OUTPUT_LOCATION, statement_types=("DML", substatement_type)) as requests:
        cursor.execute("SELECT 1", result_fetcher="S3")
        assert _fetched_values(cursor) == []
    # The stubbed result file is empty, so the rows cannot tell whether it was read;
    # the requests do: neither the result file nor GetQueryResults is read for rows.
    assert _row_source(requests) is None


@pytest.mark.parametrize("cursor_class", _FILE_CURSORS)
def test_get_query_results_reads_ddl_result_with_txt_output(cursor_class):
    # The rows from GetQueryResults are read as CSV, not as the tab-separated .txt file.
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(
        conn, _DDL_OUTPUT_LOCATION, "SHOW TABLES", statement_types=("UTILITY", "SHOW_TABLES")
    ) as requests:
        cursor.execute("SHOW TABLES", result_fetcher="GetQueryResults")
        values = _fetched_values(cursor)
    assert _row_source(requests) == "GetQueryResults"
    assert values == [(1,), (2,)]


@pytest.mark.parametrize("cursor_class", _FILE_CURSORS)
def test_s3_without_output_location_raises(cursor_class):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with (
        _answered(conn, None) as requests,
        pytest.raises(ProgrammingError),
    ):
        cursor.execute("SELECT 1", result_fetcher="S3")
    operations = [operation for operation, _ in requests]
    assert "StartQueryExecution" in operations
    assert "GetQueryResults" not in operations


@pytest.mark.parametrize("result_fetcher", ["auto", "GetQueryResults"])
def test_row_result_set_reads_get_query_results(result_fetcher):
    conn = _connection()
    cursor = conn.cursor(Cursor)
    with _answered(conn, _OUTPUT_LOCATION):
        cursor.execute("SELECT 1", result_fetcher=result_fetcher)
        values = _fetched_values(cursor)
    assert values == [(1,)]


@pytest.mark.parametrize(
    ("cursor_class", "kwargs", "result_fetcher"),
    [
        # Cursor does not read result files.
        (Cursor, {}, "S3"),
        (ArrowCursor, {}, "bogus"),
        # The SELECT is wrapped in UNLOAD, whose result is read from its Parquet files.
        (ArrowCursor, {"unload": True}, "GetQueryResults"),
        # The S3FS result set reads result files as text, not the result stream.
        (S3FSCursor, {}, "GetQueryResultStream"),
    ],
)
def test_unservable_result_fetcher_raises_before_query_starts(cursor_class, kwargs, result_fetcher):
    conn = _connection()
    cursor = conn.cursor(cursor_class, **kwargs)
    with _answered(conn, _OUTPUT_LOCATION) as requests, pytest.raises(ProgrammingError):
        cursor.execute("SELECT 1", result_fetcher=result_fetcher)
    assert requests == []


@pytest.mark.parametrize(
    ("cursor_class", "expected"), [(Cursor, [(1,), (2,)]), (DictCursor, [{"a": 1}, {"a": 2}])]
)
def test_row_result_set_reads_get_query_result_stream(cursor_class, expected):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        values = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    # The metadata comes from a GetQueryResults page of one row.
    assert [p["MaxResults"] for o, p in requests if o == "GetQueryResults"] == [1]
    assert cursor.description == [("a", "integer", None, None, 10, 0, "UNKNOWN")]
    assert values == expected


@pytest.mark.parametrize("cursor_class", [ArrowCursor, PandasCursor, PolarsCursor])
def test_dataframe_result_set_reads_get_query_result_stream(cursor_class):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        values = _fetched_values(cursor)
    assert _row_source(requests) == "GetQueryResultStream"
    # The metadata comes from a GetQueryResults page of one row.
    assert [p["MaxResults"] for o, p in requests if o == "GetQueryResults"] == [1]
    assert values == [(1,), (2,)]
    # The whole stream is read, and its response released.
    assert [body.closed for body in requests.bodies] == [True]


@pytest.mark.parametrize(
    ("cursor_class", "expected"),
    [
        (AsyncCursor, [(1,), (2,)]),
        (AsyncDictCursor, [{"a": 1}, {"a": 2}]),
        (AsyncArrowCursor, [(1,), (2,)]),
        (AsyncPandasCursor, [(1,), (2,)]),
        (AsyncPolarsCursor, [(1,), (2,)]),
    ],
)
@pytest.mark.parametrize("result_fetcher", ["auto", "GetQueryResultStream"])
def test_async_cursor_reads_get_query_result_stream(cursor_class, expected, result_fetcher):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    try:
        with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
            _, future = cursor.execute("SELECT 1", result_fetcher=result_fetcher)
            values = future.result(EVENT_TIMEOUT).fetchall()
    finally:
        cursor.close(wait=True)
    assert _row_source(requests) == "GetQueryResultStream"
    assert values == expected


@pytest.mark.parametrize(
    ("connect_multiplier", "cursor_kwargs", "expected"),
    [
        (10, {}, [(10,), (20,)]),
        (10, {"stream_converter": 100}, [(100,), (200,)]),
        (None, {"stream_converter": 100}, [(100,), (200,)]),
        # An explicit None is the cursor class's default, as for converter.
        (10, {"stream_converter": None}, [(-1,), (-2,)]),
    ],
)
def test_stream_converter_reaches_the_result_set(connect_multiplier, cursor_kwargs, expected):
    # The cursor's converter overrides the connection's.
    def converter(multiplier):
        return StreamConverter({"integer": lambda v: v * multiplier})

    conn = _connection(
        **({"stream_converter": converter(connect_multiplier)} if connect_multiplier else {})
    )

    received = []

    class NegatingCursor(Cursor):
        # A required keyword, which BaseCursor fills with the class default for None.
        def __init__(self, *, stream_converter, **kwargs):
            received.append(stream_converter)
            super().__init__(stream_converter=stream_converter, **kwargs)

        @staticmethod
        def get_default_stream_converter():
            return StreamConverter({"integer": lambda v: -v})

    cursor = conn.cursor(
        NegatingCursor, **{k: v if v is None else converter(v) for k, v in cursor_kwargs.items()}
    )
    with _answered(conn, None, engine_version=ATHENA_DUCKDB):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        assert cursor.fetchall() == expected
    # The cursor receives None itself, not the class default in its place.
    assert (received[0] is None) == (cursor_kwargs.get("stream_converter", 0) is None)


def test_stream_converter_functions_are_looked_up_per_result_set():
    # A function changed while a result set is read applies to the next result set.
    converter = StreamConverter({"integer": lambda v: v * 10})
    conn = _connection(stream_converter=converter)
    cursor = conn.cursor()
    with _answered(conn, None, engine_version=ATHENA_DUCKDB):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        converter.set("integer", lambda v: v * 100)
        # The second row is in the second batch.
        assert cursor.fetchall() == [(10,), (20,)]
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        assert cursor.fetchall() == [(100,), (200,)]


@pytest.mark.parametrize(
    ("cursor_class", "source"),
    [
        (Cursor, "GetQueryResultStream"),
        (DictCursor, "GetQueryResultStream"),
        (ArrowCursor, "GetQueryResultStream"),
        (PandasCursor, "GetQueryResultStream"),
        (PolarsCursor, "GetQueryResultStream"),
        # The S3FS result set does not read the stream.
        (S3FSCursor, "GetQueryResults"),
    ],
)
def test_auto_reads_get_query_result_stream_on_duckdb(cursor_class, source):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert _row_source(requests) == source
    assert len(rows) == (2 if source == "GetQueryResultStream" else 1)


def test_auto_reads_result_file_of_duckdb_query_with_output_location():
    # The stream serves only managed query results, as from a workgroup with S3 results.
    conn = _connection()
    cursor = conn.cursor(ArrowCursor)
    with _answered(conn, _OUTPUT_LOCATION, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1")
    assert _row_source(requests) == "S3"


@contextmanager
def _without_pyarrow():
    with patch("pyathena.result_fetcher.version", side_effect=PackageNotFoundError("pyarrow")):
        yield


def test_auto_reads_get_query_results_without_pyarrow():
    # Without it, the stream cannot serve the query, which is read as before.
    conn = _connection()
    cursor = conn.cursor()
    with (
        _without_pyarrow(),
        _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests,
    ):
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResults"
    assert rows == [(1,)]


class _FalsyConverter(DefaultTypeConverter):
    def __bool__(self):
        return False


@pytest.mark.parametrize("result_fetcher", ["auto", "GetQueryResultStream"])
@pytest.mark.parametrize(
    ("connect_kwargs", "cursor_class", "cursor_kwargs", "execute_kwargs", "match"),
    [
        ({"converter": DefaultTypeConverter()}, Cursor, {}, {}, "converter of the cursor"),
        ({}, DictCursor, {"converter": DefaultTypeConverter()}, {}, "converter of the cursor"),
        # A converter given is given, whatever its truth value.
        ({}, Cursor, {"converter": _FalsyConverter()}, {}, "converter of the cursor"),
        ({}, Cursor, {}, {"result_set_type_hints": {"a": "integer"}}, "result_set_type_hints"),
        (
            {},
            PandasCursor,
            {"converter": DefaultPandasTypeConverter()},
            {},
            "converter of the cursor",
        ),
        # A stream converter does not convert the values of frames.
        (
            {"stream_converter": StreamConverter()},
            PandasCursor,
            {"converter": DefaultPandasTypeConverter()},
            {},
            "converter of the cursor",
        ),
        ({}, PandasCursor, {}, {"parse_dates": ["a"]}, "parse_dates"),
        ({}, PandasCursor, {}, {"na_values": ["NA"]}, "na_values"),
        # The values of a column, under its name.
        ({}, PandasCursor, {}, {"na_values": {"": ["NA"]}}, "na_values"),
        ({}, PandasCursor, {}, {"keep_default_na": True}, "keep_default_na"),
        ({}, PandasCursor, {}, {"quoting": 0}, "quoting"),
        ({}, PandasCursor, {"engine": "c"}, {}, "engine"),
        ({}, PolarsCursor, {}, {"separator": ";"}, "separator"),
    ],
)
def test_stream_rejects_settings_it_does_not_apply(
    result_fetcher, connect_kwargs, cursor_class, cursor_kwargs, execute_kwargs, match
):
    # The settings are not ignored: the query is read with GetQueryResults when asked.
    conn = _connection(**connect_kwargs)
    cursor = conn.cursor(cursor_class, **cursor_kwargs)
    with (
        _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests,
        pytest.raises(ProgrammingError, match=match) as raised,
    ):
        cursor.execute("SELECT 1", result_fetcher=result_fetcher, **execute_kwargs)
    assert "result_fetcher='GetQueryResults'" in str(raised.value)
    assert "GetQueryResultStream" not in [operation for operation, _ in requests]
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1", result_fetcher="GetQueryResults", **execute_kwargs)
    assert _row_source(requests) == "GetQueryResults"


def test_auto_reads_get_query_result_stream_with_a_converter_and_a_stream_converter():
    # The stream converter converts the values instead of the converter.
    conn = _connection()
    cursor = conn.cursor(
        converter=DefaultTypeConverter(),
        stream_converter=StreamConverter({"integer": lambda v: -v}),
    )
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    assert rows == [(-1,), (-2,)]


@pytest.mark.parametrize("na_values", [[""], "", ("",), pd.Series([""])])
def test_auto_reads_get_query_result_stream_with_pandas_options_that_apply(na_values):
    # The CSV options at their defaults, also as a string, as pandas reads one, and
    # dtype_backend, which the stream applies.
    conn = _connection()
    cursor = conn.cursor(PandasCursor, engine="auto")
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        df = cursor.execute("SELECT 1", na_values=na_values, dtype_backend="pyarrow").as_pandas()
    assert _row_source(requests) == "GetQueryResultStream"
    assert str(df["a"].dtype) == "int32[pyarrow]"


@pytest.mark.parametrize("result_fetcher", ["auto", "GetQueryResultStream"])
@pytest.mark.parametrize("cursor_class", [ArrowCursor, PandasCursor, PolarsCursor])
def test_stream_ignores_type_hints_as_the_cursor_does(cursor_class, result_fetcher):
    # These cursors ignore result_set_type_hints when they read GetQueryResults too:
    # the integers in the array are not read as the hint says.
    sink = io.BytesIO()
    batch = pa.record_batch([pa.array([[1, 2]], pa.list_(pa.int32()))], names=["a"])
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    # The metadata describes the array, so that the hint resolves for it.
    with answered_result_stream(conn, [("a", "array")], sink.getvalue()) as requests:
        cursor.execute(
            "SELECT 1",
            result_fetcher=result_fetcher,
            result_set_type_hints={"a": "array(varchar)"},
        )
        values = [list(row[0]) for row in cursor.fetchall()]
    assert _row_source(requests) == "GetQueryResultStream"
    assert values == [[1, 2]]


def test_one_shot_na_values_count_as_given():
    # Telling its values from the default would consume it.
    conn = _connection()
    cursor = conn.cursor(PandasCursor)
    na_values = iter([""])
    with (
        _answered(conn, None, engine_version=ATHENA_DUCKDB),
        pytest.raises(ProgrammingError, match="na_values"),
    ):
        cursor.execute("SELECT 1", na_values=na_values)
    assert list(na_values) == [""]


def test_dict_cursor_keys_stream_rows_by_stream_names_without_metadata():
    # GetQueryResults can describe no columns, as for a statement without rows, while
    # the stream has them.
    conn = _connection()
    cursor = conn.cursor(DictCursor)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB, described=False):
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert rows == [{"a": 1}, {"a": 2}]


class _EarlierResultSet(AthenaResultSet):
    """A result set class with the parameters of PyAthena 4."""

    def __init__(
        self,
        connection,
        converter,
        query_execution,
        arraysize,
        retry_config,
        result_set_type_hints=None,
    ):
        super().__init__(
            connection,
            converter,
            query_execution,
            arraysize,
            retry_config,
            result_set_type_hints=result_set_type_hints,
        )


class _ForwardingDictResultSet(AthenaDictResultSet, _EarlierResultSet):
    """A dict result set class whose constructor passes its arguments on to one with
    the parameters of PyAthena 4."""


class _EarlierAioResultSet(AthenaAioResultSet):
    """An aio result set class whose factory has the parameters of PyAthena 4."""

    @classmethod
    async def create(
        cls,
        connection,
        converter,
        query_execution,
        arraysize,
        retry_config,
        result_set_type_hints=None,
    ):
        return await super().create(
            connection,
            converter,
            query_execution,
            arraysize,
            retry_config,
            result_set_type_hints=result_set_type_hints,
        )


@pytest.mark.parametrize(
    ("cursor_class", "result_set_class", "expected"),
    [(Cursor, _EarlierResultSet, [(1,)]), (DictCursor, _ForwardingDictResultSet, [{"a": 1}])],
)
@pytest.mark.parametrize("engine_version", [ATHENA_ENGINE_VERSION_3, ATHENA_DUCKDB])
def test_result_set_class_with_earlier_parameters_reads_get_query_results(
    cursor_class, result_set_class, expected, engine_version
):
    # Without the settings of the cursor, the result set cannot tell whether its
    # converter applies to the stream, and reads the rows as before.
    conn = _connection()
    cursor = conn.cursor(cursor_class, converter=DefaultTypeConverter())
    cursor._result_set_class = result_set_class
    with _answered(conn, None, engine_version=engine_version) as requests:
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResults"
    assert rows == expected


class _StreamAioResultSet(AthenaAioResultSet):
    """An aio result set class whose factory takes the stream converter, but not
    the settings of the cursor."""

    @classmethod
    async def create(
        cls,
        connection,
        converter,
        query_execution,
        arraysize,
        retry_config,
        result_set_type_hints=None,
        result_fetcher="auto",
        stream_converter=None,
    ):
        return await super().create(
            connection,
            converter,
            query_execution,
            arraysize,
            retry_config,
            result_set_type_hints=result_set_type_hints,
            result_fetcher=result_fetcher,
            stream_converter=stream_converter,
        )


async def test_aio_result_set_factory_without_settings_reads_forced_stream():
    conn = _connection(AioConnection)
    cursor = conn.cursor(AioCursor)
    cursor._result_set_class = _StreamAioResultSet
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        await cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        rows = await cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    assert rows == [(1,), (2,)]


def test_falsy_converter_reads_get_query_results_rows():
    # A converter given is used whatever its truth value, as for the result file.
    converter = _FalsyConverter()
    converter.set("integer", lambda v: -int(v))
    conn = _connection()
    cursor = conn.cursor(S3FSCursor, converter=converter)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB):
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert rows == [(-1,)]


@pytest.mark.parametrize(
    ("output_location", "engine_version"),
    [(_OUTPUT_LOCATION, ATHENA_ENGINE_VERSION_3), (None, ATHENA_DUCKDB)],
)
async def test_aio_result_set_factory_with_earlier_parameters(output_location, engine_version):
    conn = _connection(AioConnection)
    cursor = conn.cursor(AioCursor)
    cursor._result_set_class = _EarlierAioResultSet
    with _answered(conn, output_location, engine_version=engine_version) as requests:
        await cursor.execute("SELECT 1")
        rows = await cursor.fetchall()
    assert _row_source(requests) == "GetQueryResults"
    assert rows == [(1,)]


def test_internal_cursor_reads_with_default_converters():
    # The converters of the connection do not change the values of PyAthena's own
    # queries, which read the stream.
    conn = _connection(
        converter=DefaultTypeConverter(),
        stream_converter=StreamConverter({"integer": lambda v: -v}),
    )
    cursor = conn._internal_cursor(Cursor)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    assert rows == [(1,), (2,)]


_DENIED = "AccessDeniedException"


@pytest.mark.parametrize(
    ("cursor_class", "cursor_kwargs"),
    [
        (Cursor, {}),
        (DictCursor, {}),
        (ArrowCursor, {}),
        (PandasCursor, {}),
        (PandasCursor, {"chunksize": 1}),
        (PolarsCursor, {}),
        (PolarsCursor, {"chunksize": 1}),
    ],
)
def test_auto_reads_get_query_results_when_the_stream_is_denied(
    cursor_class, cursor_kwargs, caplog
):
    # The stream is asked for every query, so that a permission granted later applies,
    # and each denial is logged.
    conn = _connection()
    cursor = conn.cursor(cursor_class, **cursor_kwargs)
    with (
        caplog.at_level(logging.WARNING),
        _answered(
            conn, None, engine_version=ATHENA_DUCKDB, stream_errors=[_DENIED, _DENIED]
        ) as requests,
    ):
        row_counts = []
        for _ in range(3):
            cursor.execute("SELECT 1")
            row_counts.append(len(cursor.fetchall()))
    # One row from GetQueryResults; two from the stream.
    assert row_counts == [1, 1, 2]
    operations = [operation for operation, _ in requests]
    assert operations.count("GetQueryResultStream") == 3
    denials = [r for r in caplog.records if _DENIED_WARNING in r.getMessage()]
    assert [r.levelname for r in denials] == ["WARNING", "WARNING"]
    # Without a traceback.
    assert all(r.exc_info is None for r in denials)


@pytest.mark.parametrize("cursor_class", [AsyncCursor, AsyncPandasCursor])
def test_async_cursor_reads_get_query_results_when_the_stream_is_denied(cursor_class):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    try:
        with _answered(
            conn, None, engine_version=ATHENA_DUCKDB, stream_errors=[_DENIED]
        ) as requests:
            _, future = cursor.execute("SELECT 1")
            rows = future.result(EVENT_TIMEOUT).fetchall()
    finally:
        cursor.close(wait=True)
    assert "GetQueryResultStream" in [operation for operation, _ in requests]
    assert _row_source(requests) == "GetQueryResults"
    assert len(rows) == 1


@pytest.mark.parametrize("cursor_class", [AioCursor, AioPandasCursor])
async def test_aio_cursor_reads_get_query_results_when_the_stream_is_denied(cursor_class):
    conn = _connection(AioConnection)
    cursor = conn.cursor(cursor_class)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_errors=[_DENIED]) as requests:
        await cursor.execute("SELECT 1")
        rows = await cursor.fetchall()
    assert "GetQueryResultStream" in [operation for operation, _ in requests]
    assert _row_source(requests) == "GetQueryResults"
    assert len(rows) == 1


@pytest.mark.parametrize(
    ("result_fetcher", "code"),
    [
        # A forced value does not fall back.
        ("GetQueryResultStream", _DENIED),
        # Only a denial falls back.
        ("auto", "InvalidRequestException"),
    ],
)
@pytest.mark.parametrize("cursor_class", [Cursor, ArrowCursor])
def test_stream_error_raises(result_fetcher, code, cursor_class):
    conn = _connection(retry_config=RetryConfig(attempt=1))
    cursor = conn.cursor(cursor_class)
    with (
        _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_errors=[code]) as requests,
        pytest.raises(OperationalError, match=code),
    ):
        cursor.execute("SELECT 1", result_fetcher=result_fetcher)
    assert _row_source(requests) is None


def test_get_query_result_stream_reads_one_batch_at_a_time():
    # Three batches of 2 MB each: the first fetch reads the first batch and the bytes
    # buffered after it, not the whole stream.
    size = 500_000
    data = _stream_data(*(range(i * size, (i + 1) * size) for i in range(3)))
    conn = _connection()
    cursor = conn.cursor()
    with _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_data=data) as requests:
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        assert requests.bodies[0].tell() < len(data) * 2 / 3
        assert cursor.fetchone() == (0,)
        assert len(cursor.fetchall()) == 3 * size - 1
    assert requests.bodies[0].closed


class _FailingDict(dict):
    def __init__(self, *args, **kwargs):
        raise ValueError("cannot build the row")


@pytest.mark.parametrize(
    ("cursor_kwargs", "stream_data", "error"),
    [
        # Decoding fails: the schema, then bytes that are not a record batch.
        (
            {},
            pa.schema([("a", pa.int32())]).serialize().to_pybytes() + b"x" * 64,
            OperationalError,
        ),
        # Building the rows fails.
        ({"dict_type": _FailingDict}, None, ValueError),
    ],
    ids=["decode", "rows"],
)
def test_failed_first_batch_closes_the_response(cursor_kwargs, stream_data, error):
    # The result set never reaches the cursor, which cannot close the response.
    conn = _connection()
    cursor = conn.cursor(DictCursor, **cursor_kwargs)
    with (
        _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_data=stream_data) as requests,
        pytest.raises(error) as raised,
    ):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
    # The traceback keeps the result set alive, so that garbage collection cannot
    # close the response in its place.
    assert raised.traceback
    assert requests.bodies[0].closed


@pytest.mark.parametrize("encoding", ["plain", "dictionary", "run-end"])
def test_map_representation_follows_the_column_type(encoding):
    # The first batch holds only empty maps, which could be dicts; the list keys of
    # the column make every map of it key-value pairs, in every batch, also when the
    # maps are dictionary-encoded or run-end-encoded.
    map_type = pa.map_(pa.list_(pa.int32()), pa.string())

    def column(values):
        array = pa.array(values, map_type)
        indices = pa.array(range(len(values)), pa.int32())
        if encoding == "dictionary":
            return pa.DictionaryArray.from_arrays(indices, array)
        if encoding == "run-end":
            return pa.RunEndEncodedArray.from_arrays(pa.array(range(1, len(values) + 1)), array)
        return array

    batches = [pa.record_batch([column(values)], names=["a"]) for values in ([[]], [[([1], "v")]])]
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    conn = _connection()
    cursor = conn.cursor()
    with _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_data=sink.getvalue()):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        assert cursor.fetchall() == [([],), ([([1], "v")],)]


@pytest.mark.parametrize(
    ("output_location", "engine_version", "match"),
    [
        # The stream serves only queries with managed query results on DuckDB.
        (_OUTPUT_LOCATION, ATHENA_DUCKDB, "managed query results"),
        (None, ATHENA_ENGINE_VERSION_3, ATHENA_ENGINE_VERSION_3),
    ],
)
def test_unservable_get_query_result_stream_raises(output_location, engine_version, match):
    conn = _connection()
    cursor = conn.cursor()
    with (
        _answered(conn, output_location, engine_version=engine_version) as requests,
        pytest.raises(ProgrammingError, match=match),
    ):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
    operations = [operation for operation, _ in requests]
    assert "StartQueryExecution" in operations
    assert "GetQueryResultStream" not in operations


def test_get_query_result_stream_follows_connection_engine_profiles():
    # The connection's profile of the engine decides, as it does for the requests.
    conn = _connection(engine_profiles=[replace(ENGINE_DUCKDB, supports_result_stream=False)])
    cursor = conn.cursor()
    with (
        _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests,
        pytest.raises(ProgrammingError, match="does not serve"),
    ):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
    assert "GetQueryResultStream" not in [operation for operation, _ in requests]


@pytest.mark.parametrize("installed", [PackageNotFoundError("pyarrow"), "21.0.0"])
def test_get_query_result_stream_without_pyarrow_raises_before_query_starts(installed):
    conn = _connection()
    cursor = conn.cursor()
    with (
        patch("pyathena.result_fetcher.version", side_effect=[installed]),
        _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests,
        pytest.raises(ProgrammingError, match="requires pyarrow 22"),
    ):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
    assert requests == []


def test_get_query_results_on_unload_cursor_for_unwrapped_query():
    # Only SELECT and WITH are wrapped in UNLOAD; other statements have GetQueryResults rows.
    conn = _connection()
    cursor = conn.cursor(ArrowCursor, unload=True)
    with _answered(
        conn, _OUTPUT_LOCATION, "SHOW TABLES", statement_types=("UTILITY", "SHOW_TABLES")
    ) as requests:
        cursor.execute("SHOW TABLES", result_fetcher="GetQueryResults")
        values = _fetched_values(cursor)
    assert _row_source(requests) == "GetQueryResults"
    assert values == [(1,)]


@pytest.mark.parametrize(
    ("connect_value", "cursor_value", "execute_kwargs", "source"),
    [
        ("GetQueryResults", None, {}, "GetQueryResults"),
        ("GetQueryResults", "S3", {}, "S3"),
        ("S3", "S3", {"result_fetcher": "GetQueryResults"}, "GetQueryResults"),
        (
            "S3",
            None,
            {"options": ExecuteOptions(result_fetcher="GetQueryResults")},
            "GetQueryResults",
        ),
        (
            "S3",
            None,
            {"options": ExecuteOptions(result_fetcher="GetQueryResults"), "result_fetcher": "S3"},
            "S3",
        ),
    ],
)
def test_result_fetcher_precedence(connect_value, cursor_value, execute_kwargs, source):
    conn = _connection(result_fetcher=connect_value)
    cursor_kwargs = {"result_fetcher": cursor_value} if cursor_value else {}
    cursor = conn.cursor(ArrowCursor, **cursor_kwargs)
    with _answered(conn, _OUTPUT_LOCATION) as requests:
        cursor.execute("SELECT 1", **execute_kwargs)
    assert _row_source(requests) == source


@pytest.mark.parametrize(
    "cursor_class", [AsyncArrowCursor, AsyncPandasCursor, AsyncPolarsCursor, AsyncS3FSCursor]
)
def test_async_cursor_passes_result_fetcher(cursor_class):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    try:
        with _answered(conn, _OUTPUT_LOCATION) as requests:
            _, future = cursor.execute("SELECT 1", result_fetcher="GetQueryResults")
            future.result(EVENT_TIMEOUT)
    finally:
        cursor.close(wait=True)
    assert _row_source(requests) == "GetQueryResults"


async def test_aio_cursor_rejects_unservable_result_fetcher_before_query_starts():
    conn = _connection(AioConnection)
    cursor = conn.cursor(AioCursor)
    with (
        _answered(conn, _OUTPUT_LOCATION) as requests,
        pytest.raises(ProgrammingError),
    ):
        await cursor.execute("SELECT 1", result_fetcher="S3")
    assert requests == []


@pytest.mark.parametrize(
    "cursor_class", [AioCursor, AioArrowCursor, AioPandasCursor, AioPolarsCursor]
)
@pytest.mark.parametrize("result_fetcher", ["auto", "GetQueryResultStream"])
async def test_aio_cursor_reads_get_query_result_stream(cursor_class, result_fetcher):
    conn = _connection(AioConnection)
    cursor = conn.cursor(cursor_class)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        await cursor.execute("SELECT 1", result_fetcher=result_fetcher)
        values = await cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    assert values == [(1,), (2,)]


@pytest.mark.parametrize("throttled", [True, False], ids=["throttled", "answered"])
async def test_aio_cursor_cancelled_while_opening_the_stream(throttled):
    """GH-1679: a cancellation stops the retries of the first GetQueryResultStream request.

    The result set, which never reaches the cursor, is closed once the request ends,
    with the response that it returns after the cancellation. Without the stop, the
    retries would wait at least EVENT_TIMEOUT seconds before the next attempt.
    """
    executor = ThreadPoolExecutor()
    asyncio.get_running_loop().set_default_executor(executor)
    conn = _connection(
        AioConnection,
        engine_version=ATHENA_DUCKDB,
        retry_config=RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT),
    )
    cursor = conn.cursor(AioCursor)
    operation = ThrottledOperation(
        block=True, failures=1 if throttled else 0, operation_name="GetQueryResultStream"
    )
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        answer = conn.client._make_api_call.side_effect

        request_ended = threading.Event()

        def blocking(operation_name, parameters):
            if operation_name != "GetQueryResultStream":
                return answer(operation_name, parameters)
            try:
                operation()
                return answer(operation_name, parameters)
            finally:
                request_ended.set()

        conn.client._make_api_call.side_effect = blocking
        # Whether the request had ended when each result set was closed.
        closes = []
        close = AthenaAioResultSet.close

        def record_close(result_set):
            closes.append(request_ended.is_set())
            close(result_set)

        task = asyncio.create_task(
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        )
        try:
            with patch.object(AthenaAioResultSet, "close", record_close):
                assert await asyncio.to_thread(operation.started.wait, EVENT_TIMEOUT)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                operation.release.set()
                executor.shutdown(wait=True)
        finally:
            operation.release.set()
    assert operation.calls == 1
    assert closes == [True]
    assert [body.closed for body in requests.bodies] == ([] if throttled else [True])


@pytest.mark.parametrize(
    "cursor_class", [AioArrowCursor, AioPandasCursor, AioPolarsCursor, AioS3FSCursor]
)
async def test_aio_cursor_passes_result_fetcher(cursor_class):
    conn = _connection(AioConnection)
    cursor = conn.cursor(cursor_class)
    with _answered(conn, _OUTPUT_LOCATION) as requests:
        await cursor.execute("SELECT 1", result_fetcher="GetQueryResults")
    assert _row_source(requests) == "GetQueryResults"


def test_connect_rejects_unknown_result_fetcher():
    with pytest.raises(ProgrammingError):
        _connection(result_fetcher="bogus")


def test_cursor_rejects_unknown_result_fetcher():
    with pytest.raises(ProgrammingError):
        _connection().cursor(result_fetcher="bogus")
