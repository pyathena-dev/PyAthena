# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import io
import logging
import uuid
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError
from unittest.mock import MagicMock, PropertyMock, patch

import pyarrow as pa
import pytest
from botocore.response import StreamingBody

from pyathena.aio.arrow.cursor import AioArrowCursor
from pyathena.aio.connection import AioConnection
from pyathena.aio.cursor import AioCursor
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.polars.cursor import AioPolarsCursor
from pyathena.aio.s3fs.cursor import AioS3FSCursor
from pyathena.arrow.async_cursor import AsyncArrowCursor
from pyathena.arrow.cursor import ArrowCursor
from pyathena.async_cursor import AsyncCursor, AsyncDictCursor
from pyathena.connection import Connection
from pyathena.cursor import Cursor, DictCursor
from pyathena.engine import ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3, ENGINE_DUCKDB
from pyathena.error import OperationalError, ProgrammingError
from pyathena.options import ExecuteOptions
from pyathena.pandas.async_cursor import AsyncPandasCursor
from pyathena.pandas.cursor import PandasCursor
from pyathena.polars.async_cursor import AsyncPolarsCursor
from pyathena.polars.cursor import PolarsCursor
from pyathena.s3fs.async_cursor import AsyncS3FSCursor
from pyathena.s3fs.cursor import S3FSCursor
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    FAILED_EXECUTION_RESPONSES,
    succeeded_query_execution_data,
)

_OUTPUT_LOCATION = "s3://bucket/path/query-id.csv"
_DDL_OUTPUT_LOCATION = "s3://bucket/path/query-id.txt"
_LABELS = {"Data": [{"VarCharValue": "a"}]}
_FALLBACK_WARNING = "Falling back to GetQueryResults API"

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


def _responses(output_location, query="SELECT 1", engine_version=ATHENA_ENGINE_VERSION_3):
    """Build the responses of a query that succeeds with one integer column ``a`` = 1.

    Args:
        output_location: The output location of the query, or None, as with managed
            query results.
        query: The query, as the query execution reports it.
        engine_version: The engine that ran the query.

    Returns:
        The response to each operation name. ``GetQueryResults`` returns the column
        labels and the row, and the result file on S3 is empty.
    """
    query_execution = succeeded_query_execution_data("query-id", query, datetime.now(UTC))
    query_execution["EngineVersion"] = {"EffectiveEngineVersion": engine_version}
    if output_location:
        query_execution["ResultConfiguration"] = {"OutputLocation": output_location}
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
):
    """Answer the Athena and S3 requests of a connection without AWS, and record them.

    Args:
        connection: The connection.
        output_location: The output location of the query, or None.
        query: The query, as the query execution reports it.
        engine_version: The engine that ran the query.
        stream_data: The body of the ``GetQueryResultStream`` responses;
            ``_stream_data()`` if None.

    Yields:
        The operation name and parameters of each request, in order, with the bodies
        of the ``GetQueryResultStream`` responses in ``bodies``.
    """
    responses = _responses(output_location, query, engine_version)
    requests = _Requests()
    data = _stream_data() if stream_data is None else stream_data

    def answer(operation, parameters):
        requests.append((operation, parameters))
        if operation == "GetQueryResultStream":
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
    with pages of 1,000 rows, and from S3 starting with ``HeadObject`` on the result
    file.

    Args:
        requests: The recorded requests.

    Returns:
        ``"GetQueryResults"``, ``"GetQueryResultStream"``, ``"S3"``, or None if it
        read from none of them.
    """
    operations = [operation for operation, _ in requests]
    if "GetQueryResultStream" in operations:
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
def test_get_query_results_reads_ddl_result_with_txt_output(cursor_class):
    # The rows from GetQueryResults are read as CSV, not as the tab-separated .txt file.
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    with _answered(conn, _DDL_OUTPUT_LOCATION, "SHOW TABLES") as requests:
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
        # The result sets that read result files do not read the result stream yet.
        *[(cursor_class, {}, "GetQueryResultStream") for cursor_class in _FILE_CURSORS],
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


@pytest.mark.parametrize(
    ("cursor_class", "expected"),
    [(AsyncCursor, [(1,), (2,)]), (AsyncDictCursor, [{"a": 1}, {"a": 2}])],
)
def test_async_cursor_reads_get_query_result_stream(cursor_class, expected):
    conn = _connection()
    cursor = conn.cursor(cursor_class)
    try:
        with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
            _, future = cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
            values = future.result(EVENT_TIMEOUT).fetchall()
    finally:
        cursor.close(wait=True)
    assert _row_source(requests) == "GetQueryResultStream"
    assert values == expected


def test_auto_reads_get_query_results_on_duckdb():
    # auto does not select the stream yet, even where it could serve the query.
    conn = _connection()
    cursor = conn.cursor()
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        cursor.execute("SELECT 1")
        values = cursor.fetchall()
    assert _row_source(requests) == "GetQueryResults"
    assert values == [(1,)]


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
    ("make_keys", "expected"),
    [
        # An opaque extension type, as DuckDB sends for HUGEINT, over list storage: the
        # keys are lists.
        (
            lambda: pa.ExtensionArray.from_storage(
                pa.opaque(pa.list_(pa.int32()), "t", "v"), pa.array([[1]], pa.list_(pa.int32()))
            ),
            [([1], "v")],
        ),
        # A union, whose members can give equal keys, such as int32 1 and int64 1.
        (
            lambda: pa.UnionArray.from_dense(
                pa.array([0], pa.int8()),
                pa.array([0], pa.int32()),
                [pa.array([1], pa.int32()), pa.array([], pa.int64())],
                ["i", "l"],
            ),
            [(1, "v")],
        ),
        # A built-in extension type over a scalar, whose keys are hashable.
        (
            lambda: pa.ExtensionArray.from_storage(
                pa.uuid(), pa.array([b"\x00" * 16], pa.binary(16))
            ),
            {uuid.UUID(int=0): "v"},
        ),
    ],
    ids=["opaque-list", "union", "uuid"],
)
def test_map_key_classification_unwraps_types(make_keys, expected):
    maps = pa.MapArray.from_arrays([0, 1], make_keys(), pa.array(["v"]))
    _assert_stream_rows(maps, [(expected,)])


@pytest.mark.parametrize(
    ("key_field", "key", "as_dict"),
    [
        # Python times hold microseconds, so nanosecond keys could collide.
        (pa.field("key", pa.time64("ns"), nullable=False), 1000, False),
        (pa.field("key", pa.time64("us"), nullable=False), 1, True),
        # A local time can repeat in a zone with daylight saving time.
        (pa.field("key", pa.timestamp("us", tz="America/New_York"), nullable=False), 1, False),
        (pa.field("key", pa.timestamp("us", tz="UTC"), nullable=False), 1, True),
        # An extension type that the reader does not know, read as its storage.
        (
            pa.field("key", pa.int32(), nullable=False, metadata={b"ARROW:extension:name": b"x.y"}),
            1,
            False,
        ),
    ],
    ids=["time-ns", "time-us", "timestamp-zone", "timestamp-utc", "unknown-extension"],
)
def test_map_key_classification_by_key_field(key_field, key, as_dict):
    map_type = pa.map_(key_field, pa.string())
    keys = pa.array([key], key_field.type)
    maps = pa.MapArray.from_arrays([0, 1], keys, pa.array(["v"]), type=map_type)
    value = keys[0].as_py()
    _assert_stream_rows(maps, [({value: "v"} if as_dict else [(value, "v")],)])


def _assert_stream_rows(column, expected):
    """Check the rows of a result stream of one column, read by ``Cursor``."""
    batch = pa.record_batch([column], names=["a"])
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    conn = _connection()
    cursor = conn.cursor()
    with _answered(conn, None, engine_version=ATHENA_DUCKDB, stream_data=sink.getvalue()):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        assert cursor.fetchall() == expected


def test_get_query_result_stream_without_model_operation_raises_before_query_starts():
    # A botocore without the operation would fail only after the query ran.
    conn = _connection()
    cursor = conn.cursor()
    service_model = MagicMock(operation_names=["StartQueryExecution"])
    with (
        patch.object(
            type(conn.client.meta), "service_model", PropertyMock(return_value=service_model)
        ),
        _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests,
        pytest.raises(ProgrammingError, match="GetQueryResultStream operation"),
    ):
        cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
    assert requests == []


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
    with _answered(conn, _OUTPUT_LOCATION, "SHOW TABLES") as requests:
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


async def test_aio_cursor_reads_get_query_result_stream():
    conn = _connection(AioConnection)
    cursor = conn.cursor(AioCursor)
    with _answered(conn, None, engine_version=ATHENA_DUCKDB) as requests:
        await cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        values = await cursor.fetchall()
    assert _row_source(requests) == "GetQueryResultStream"
    assert values == [(1,), (2,)]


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
