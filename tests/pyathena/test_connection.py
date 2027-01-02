# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib
import inspect
import threading
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from inspect import signature
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.stub import Stubber

import pyathena
from pyathena.aio.arrow.cursor import AioArrowCursor
from pyathena.aio.connection import AioConnection
from pyathena.aio.cursor import AioCursor, AioDictCursor
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.polars.cursor import AioPolarsCursor
from pyathena.aio.s3fs.cursor import AioS3FSCursor
from pyathena.aio.spark.cursor import AioSparkCursor
from pyathena.arrow.async_cursor import AsyncArrowCursor
from pyathena.arrow.cursor import ArrowCursor
from pyathena.async_cursor import AsyncCursor, AsyncDictCursor
from pyathena.connection import Connection
from pyathena.converter import DefaultTypeConverter
from pyathena.cursor import Cursor, DictCursor
from pyathena.engine import (
    ATHENA_DUCKDB,
    ATHENA_ENGINE_VERSION_3,
    ENGINE_DUCKDB,
    ENGINE_VERSION_3,
)
from pyathena.error import NotSupportedError, OperationalError, ProgrammingError
from pyathena.formatter import DefaultParameterFormatter, DuckDBParameterFormatter
from pyathena.fs import s3_filesystem
from pyathena.pandas.async_cursor import AsyncPandasCursor
from pyathena.pandas.cursor import PandasCursor
from pyathena.polars.async_cursor import AsyncPolarsCursor
from pyathena.polars.cursor import PolarsCursor
from pyathena.result_set import WithResultSet
from pyathena.s3fs.async_cursor import AsyncS3FSCursor
from pyathena.s3fs.cursor import S3FSCursor
from pyathena.spark.async_cursor import AsyncSparkCursor
from pyathena.spark.common import SparkBaseCursor
from pyathena.spark.cursor import SparkCursor
from pyathena.stream.converter import StreamConverter
from pyathena.util import RetryConfig, stop_retries_on
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    RawBody,
    STSResponder,
    WatchedLookupLock,
    answered_requests,
    csv_result_responses,
    placeholder_connection,
    record_client_arguments,
    signing_access_key,
)

# Cursors whose arraysize is the GetQueryResults page size, capped at 1000.
PAGED_CURSORS = [Cursor, DictCursor, AsyncCursor, AsyncDictCursor, AioCursor, AioDictCursor]
# Cursors whose arraysize only sets the fetchmany() batch, with no upper limit.
UNCAPPED_CURSORS = [
    ArrowCursor,
    PandasCursor,
    PolarsCursor,
    S3FSCursor,
    AsyncArrowCursor,
    AsyncPandasCursor,
    AsyncPolarsCursor,
    AsyncS3FSCursor,
    AioArrowCursor,
    AioPandasCursor,
    AioPolarsCursor,
    AioS3FSCursor,
]
CURSOR_CLASSES = PAGED_CURSORS + UNCAPPED_CURSORS + [SparkCursor, AsyncSparkCursor, AioSparkCursor]
# Cursors that run on_start_query_execution.
START_CALLBACK_CURSORS = [
    Cursor,
    DictCursor,
    ArrowCursor,
    PandasCursor,
    PolarsCursor,
    S3FSCursor,
    AioCursor,
    AioDictCursor,
    AioArrowCursor,
    AioPandasCursor,
    AioPolarsCursor,
    AioS3FSCursor,
]
# The native asyncio cursors, whose execute() is a coroutine function.
AIO_CURSOR_CLASSES = [
    AioCursor,
    AioDictCursor,
    AioArrowCursor,
    AioPandasCursor,
    AioPolarsCursor,
    AioS3FSCursor,
    AioSparkCursor,
]
# Cursors that pass execute() keyword arguments to a DataFrame reader.
READER_CURSOR_CLASSES = [PandasCursor, PolarsCursor, AsyncPandasCursor, AsyncPolarsCursor]


@pytest.mark.parametrize(
    ("setting", "kwargs", "expected"),
    [
        ("s3_staging_dir", {}, "s3://environment/path/"),
        ("s3_staging_dir", {"s3_staging_dir": None}, "s3://environment/path/"),
        ("s3_staging_dir", {"s3_staging_dir": ""}, None),
        ("s3_staging_dir", {"s3_staging_dir": "s3://explicit/path/"}, "s3://explicit/path/"),
        ("work_group", {}, "environment-workgroup"),
        ("work_group", {"work_group": None}, "environment-workgroup"),
        ("work_group", {"work_group": ""}, None),
        ("work_group", {"work_group": "explicit-workgroup"}, "explicit-workgroup"),
    ],
)
def test_environment_fallback(setting, kwargs, expected, monkeypatch):
    monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://environment/path/")
    monkeypatch.setenv("AWS_ATHENA_WORK_GROUP", "environment-workgroup")
    conn = Connection(
        region_name="us-east-1",
        aws_access_key_id="access_key",
        aws_secret_access_key="secret_key",
        **kwargs,
    )
    try:
        assert getattr(conn, setting) == expected
    finally:
        conn.close()


def test_empty_settings_disable_both_environment_fallbacks(monkeypatch):
    monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://environment/path/")
    monkeypatch.setenv("AWS_ATHENA_WORK_GROUP", "environment-workgroup")
    with pytest.raises(ProgrammingError, match="Required argument"):
        Connection(region_name="us-east-1", s3_staging_dir="", work_group="")


@pytest.mark.parametrize(
    "factory",
    [pyathena.connect, Connection, pyathena.aio_connect, AioConnection.create, AioConnection],
)
def test_connect_keyword_only(factory):
    # aio_connect() and AioConnection.create() raise when they are called.
    with pytest.raises(TypeError):
        factory("s3://bucket/path/")


class RecordingCursor(Cursor):
    def __init__(self, custom_option: Any = None, **kwargs: Any) -> None:
        self.kwargs = {**kwargs, "custom_option": custom_option}
        super().__init__(**kwargs)


def _open_cursor(conn: Connection[Any], cursor_class: type[Any], **kwargs: Any) -> Any:
    if issubclass(cursor_class, SparkBaseCursor):
        # The session was not started, so closing the cursor must not terminate it.
        kwargs["terminate_session_on_close"] = False
    return conn.cursor(cursor_class, **kwargs)


@contextlib.asynccontextmanager
async def _opened_cursor(conn: Connection[Any], cursor_class: type[Any]) -> Any:
    """Open a cursor and close it, awaiting the close of an aio cursor.

    Args:
        conn: The connection.
        cursor_class: The cursor class.

    Yields:
        The cursor.
    """
    cursor = _open_cursor(conn, cursor_class)
    try:
        yield cursor
    finally:
        closed = cursor.close()
        if inspect.isawaitable(closed):
            await closed


@pytest.mark.parametrize("cursor_class", CURSOR_CLASSES)
def test_cursor_constructor_keyword_only(cursor_class):
    # Binds the arguments as a call does before the constructor runs. A call
    # through Connection.cursor() passes every setting by keyword, so a positional
    # setting would fail there as a duplicate keyword argument too.
    with pytest.raises(TypeError):
        signature(cursor_class).bind("positional-setting")


@pytest.mark.parametrize("cursor_class", CURSOR_CLASSES)
async def test_cursor_execute_keyword_only(offline_connection, cursor_class):
    async with _opened_cursor(offline_connection, cursor_class) as cursor:
        # An aio execute() raises when it is called, before it is awaited.
        with pytest.raises(TypeError):
            cursor.execute("SELECT %(value)s", {"value": 1}, "group")


@pytest.mark.parametrize("cursor_class", CURSOR_CLASSES)
def test_cursor_unknown_constructor_keyword(offline_connection, cursor_class):
    with pytest.raises(TypeError, match="unexpected keyword argument 'work_gruop'"):
        offline_connection.cursor(cursor_class, work_gruop="typo")
    offline_connection.cursor_kwargs = {"work_gruop": "typo"}
    with pytest.raises(TypeError, match="unexpected keyword argument 'work_gruop'"):
        offline_connection.cursor(cursor_class)


@pytest.mark.parametrize(
    "given_by", ["connection", "cursor_kwargs", "cursor_kwargs_over_connection"]
)
@pytest.mark.parametrize("cursor_class", CURSOR_CLASSES)
async def test_cursor_accepts_connection_callbacks(offline_connection, cursor_class, given_by):
    """The connection's callbacks, or the ones its cursor_kwargs give over them, run."""
    started, polled, overridden = [], [], []
    callbacks = {"on_start_query_execution": started.append, "on_poll": polled.append}
    if given_by == "connection":
        for name, callback in callbacks.items():
            setattr(offline_connection, name, callback)
    else:
        if given_by == "cursor_kwargs_over_connection":
            for name in callbacks:
                setattr(offline_connection, name, overridden.append)
        offline_connection.cursor_kwargs = callbacks

    with answered_requests(offline_connection.client):
        async with _opened_cursor(offline_connection, cursor_class) as cursor:
            result = None
            with contextlib.suppress(OperationalError):
                result = cursor.execute("SELECT 1")
                if inspect.isawaitable(result):
                    await result
            if isinstance(result, tuple):
                # The Async cursors run the execution in a future.
                result[1].result(timeout=EVENT_TIMEOUT)

    assert [execution.state for execution in polled] == ["FAILED"]
    # The Async and Spark cursors do not run on_start_query_execution.
    assert started == (["query-id"] if cursor_class in START_CALLBACK_CURSORS else [])
    assert overridden == []


# aio/test_connection.py tests the native asyncio cursors.
@pytest.mark.parametrize(
    "cursor_class",
    [c for c in CURSOR_CLASSES if c not in READER_CURSOR_CLASSES + AIO_CURSOR_CLASSES],
)
def test_cursor_execute_unknown_keyword(offline_connection, cursor_class):
    with _open_cursor(offline_connection, cursor_class) as cursor:
        previous = MagicMock(is_closed=False)
        if isinstance(cursor, SparkBaseCursor):
            cursor._calculation_id = "previous"
        elif isinstance(cursor, WithResultSet):
            cursor._query_id = "previous"
            cursor._result_set = previous
        state = vars(cursor).copy()

        with pytest.raises(
            TypeError,
            match=rf"{cursor_class.__name__}\.execute\(\) got an unexpected keyword "
            "argument 'work_gruop'",
        ):
            cursor.execute("SELECT 1", work_gruop="typo")

        assert vars(cursor) == state
        previous.close.assert_not_called()


@pytest.mark.parametrize(
    ("cursor_class", "kwargs"),
    [
        (
            cursor_class,
            {
                "block_size": 64,
                "connect_timeout": 1,
                "request_timeout": 2,
            },
        )
        for cursor_class in (ArrowCursor, AsyncArrowCursor)
    ]
    + [
        (cursor_class, {"block_size": 64, "csv_reader": None, "filesystem_class": None})
        for cursor_class in (S3FSCursor, AsyncS3FSCursor)
    ]
    + [
        (cursor_class, {"chunksize": 10, "parse_dates": []})
        for cursor_class in (PandasCursor, AsyncPandasCursor)
    ]
    + [
        (cursor_class, {"chunksize": 10, "separator": "|"})
        for cursor_class in (PolarsCursor, AsyncPolarsCursor)
    ],
)
def test_cursor_execute_supported_keywords(offline_connection, cursor_class, kwargs):
    cursor = _open_cursor(offline_connection, cursor_class)
    with (
        cursor,
        patch.object(cursor, "_execute_query", side_effect=RuntimeError("query started")),
        pytest.raises(RuntimeError, match="query started"),
    ):
        cursor.execute("SELECT 1", **kwargs)


class TestConnection:
    @pytest.mark.parametrize(
        ("key", "configured", "explicit"),
        [
            ("converter", DefaultTypeConverter(), DefaultTypeConverter()),
            ("kill_on_interrupt", False, True),
            ("retry_config", RetryConfig(attempt=1), RetryConfig(attempt=2)),
            ("schema_name", "configured", "explicit"),
            ("custom_option", True, False),
        ],
    )
    def test_cursor_arguments_override_cursor_kwargs(self, key, configured, explicit):
        cursor_kwargs = {key: configured}
        conn = placeholder_connection(cursor_kwargs=cursor_kwargs)

        cursor = conn.cursor(RecordingCursor, **{key: explicit})

        assert cursor.kwargs[key] is explicit
        # The connection's defaults are not changed by one cursor's arguments.
        assert conn.cursor_kwargs == {key: configured}
        assert conn.cursor(RecordingCursor).kwargs[key] is configured

    def test_cursor_kwargs_override_connection_defaults(self):
        conn = placeholder_connection(
            schema_name="connection",
            kill_on_interrupt=True,
            cursor_kwargs={"schema_name": "configured", "kill_on_interrupt": False},
        )

        cursor = conn.cursor(RecordingCursor)

        assert cursor.kwargs["schema_name"] == "configured"
        assert cursor.kwargs["kill_on_interrupt"] is False

    @pytest.mark.parametrize("cursor_class", PAGED_CURSORS + UNCAPPED_CURSORS)
    def test_cursor_arraysize(self, cursor_class):
        conn = placeholder_connection(cursor_kwargs={"arraysize": 25})

        assert conn.cursor(cursor_class).arraysize == 25
        assert conn.cursor(cursor_class, arraysize=50).arraysize == 50

    @pytest.mark.parametrize("cursor_class", PAGED_CURSORS + UNCAPPED_CURSORS)
    def test_cursor_arraysize_default(self, offline_connection, cursor_class):
        with contextlib.closing(offline_connection.cursor(cursor_class)) as cursor:
            assert cursor.arraysize == 1000

    def test_cursor_arraysize_default_fetch_size(self):
        class SmallPageCursor(Cursor):
            DEFAULT_FETCH_SIZE = 500

        assert placeholder_connection().cursor(SmallPageCursor).arraysize == 500

    @pytest.mark.parametrize("cursor_class", PAGED_CURSORS)
    def test_cursor_arraysize_over_page_size(self, cursor_class):
        with pytest.raises(ProgrammingError):
            placeholder_connection().cursor(cursor_class, arraysize=1001)

    @pytest.mark.parametrize("cursor_class", UNCAPPED_CURSORS)
    def test_cursor_arraysize_uncapped(self, cursor_class):
        assert placeholder_connection().cursor(cursor_class, arraysize=1001).arraysize == 1001

    @pytest.mark.parametrize("cursor_class", PAGED_CURSORS + UNCAPPED_CURSORS)
    def test_cursor_arraysize_not_positive(self, cursor_class):
        with pytest.raises(ProgrammingError):
            placeholder_connection().cursor(cursor_class, arraysize=0)

    @pytest.mark.parametrize("cursor_class", PAGED_CURSORS)
    def test_cursor_arraysize_assignment_paged(self, offline_connection, cursor_class):
        with contextlib.closing(offline_connection.cursor(cursor_class)) as cursor:
            for value in (0, -1, 1001):
                with pytest.raises(ProgrammingError):
                    cursor.arraysize = value

    @pytest.mark.parametrize("cursor_class", UNCAPPED_CURSORS)
    def test_cursor_arraysize_assignment_uncapped(self, offline_connection, cursor_class):
        with contextlib.closing(offline_connection.cursor(cursor_class)) as cursor:
            for value in (0, -1):
                with pytest.raises(ProgrammingError):
                    cursor.arraysize = value
            cursor.arraysize = 10_000
            assert cursor.arraysize == 10_000

    def test_s3_client_built_once_across_threads(self):
        conn = placeholder_connection()
        created = []
        session_client = conn.session.client

        second_build = threading.Event()

        def contended_client(*args, **kwargs):
            created.append(args)
            # Without the lock, another thread would build a client meanwhile.
            if len(created) == 1:
                second_build.wait(1)
            else:
                second_build.set()
            return session_client(*args, **kwargs)

        conn.session.client = contended_client
        barrier = threading.Barrier(8)

        def get_client(_):
            barrier.wait()
            return conn.s3_client

        with ThreadPoolExecutor(max_workers=8) as executor:
            clients = list(executor.map(get_client, range(8)))

        assert created == [("s3",)]
        assert all(client is clients[0] for client in clients)
        assert clients[0].meta.service_model.service_name == "s3"

    def test_s3_client_leaves_out_athena_endpoint(self, isolated_aws_config):
        # GH-576: Athena's endpoint_url (e.g. its VPC endpoint) was sent to S3.
        conn = placeholder_connection(
            endpoint_url="https://athena.us-east-1.amazonaws.com",
            # Athena's API version, which S3 does not have.
            api_version="2017-05-18",
        )

        assert conn.client.meta.endpoint_url == "https://athena.us-east-1.amazonaws.com"
        assert conn.s3_client.meta.endpoint_url == "https://s3.amazonaws.com"
        assert conn.s3_client.meta.service_model.api_version == "2006-03-01"

    def test_s3_client_uses_s3_endpoint_setting(self, isolated_aws_config, monkeypatch):
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://localhost:4566")
        conn = placeholder_connection(endpoint_url="https://athena.us-east-1.amazonaws.com")

        assert conn.s3_client.meta.endpoint_url == "http://localhost:4566"
        assert conn.client.meta.endpoint_url == "https://athena.us-east-1.amazonaws.com"

    def test_s3_filesystem_uses_connection_s3_client(self):
        # A policy with the default codes gets a copy with the S3 codes
        # (GH-1375); one with other codes is used as is.
        conn = placeholder_connection(retry_config=RetryConfig(exceptions=["SlowDown"], attempt=3))

        fs = s3_filesystem(conn, skip_instance_cache=True)

        assert fs.core.client is conn.s3_client
        assert fs.core.retry_config is conn.retry_config

    def test_s3_config_defaults_to_config(self):
        conn = placeholder_connection(config=Config(max_pool_connections=20))

        assert conn.s3_config is conn.config
        assert conn.s3_client.meta.config.max_pool_connections == 20

    def test_s3_config_merged_over_config(self):
        conn = placeholder_connection(
            config=Config(connect_timeout=3, max_pool_connections=20),
            s3_config=Config(max_pool_connections=50, user_agent_extra="s3-agent"),
        )

        s3_config = conn.s3_client.meta.config
        assert s3_config.max_pool_connections == 50
        assert s3_config.connect_timeout == 3
        assert pyathena.user_agent_extra in s3_config.user_agent_extra
        assert "s3-agent" in s3_config.user_agent_extra
        assert conn.client.meta.config.max_pool_connections == 20
        assert "s3-agent" not in conn.client.meta.config.user_agent_extra

    @pytest.mark.parametrize(
        ("kwargs", "prompts"),
        [
            ({"role_arn": "arn:aws:iam::123456789012:role/role"}, False),
            ({"serial_number": "arn:aws:iam::123456789012:mfa/device"}, True),
            (
                {
                    "role_arn": "arn:aws:iam::123456789012:role/role",
                    "serial_number": "arn:aws:iam::123456789012:mfa/device",
                },
                True,
            ),
        ],
        ids=["role_arn", "serial_number", "role_arn_with_mfa"],
    )
    def test_sts_credentials_refreshed(self, offline_aws_config, monkeypatch, kwargs, prompts):
        # GH-1343: the STS credentials were stored as static keys, so every client
        # of a long-lived connection failed with ExpiredToken after duration_seconds.
        now = datetime.now(UTC)
        sts = STSResponder(
            [
                # Expire within the mandatory refresh window, 5 minutes for a
                # duration of 1800 seconds.
                ("ASIAEXPIRING", now + timedelta(minutes=1)),
                ("ASIAREFRESHED", now + timedelta(hours=1)),
            ]
        )
        codes = iter(["111111", "222222"])
        monkeypatch.setattr("builtins.input", lambda _: next(codes))
        signed_with = []

        def responder(body):
            def send(request, **_):
                signed_with.append(signing_access_key(request))
                return AWSResponse(request.url, 200, {}, RawBody(body))

            return send

        with contextlib.closing(
            placeholder_connection(
                botocore_session=sts.botocore_session, duration_seconds=1800, **kwargs
            )
        ) as conn:
            # Athena answers in JSON, S3 in XML.
            conn.client.meta.events.register("before-send", responder(b"{}"))
            conn.s3_client.meta.events.register(
                "before-send", responder(b"<ListAllMyBucketsResult/>")
            )
            conn.client.list_work_groups()
            conn.s3_client.list_buckets()

        assert signed_with == ["ASIAREFRESHED", "ASIAREFRESHED"]
        # The STS requests are signed with the connection's credential arguments.
        assert sts.signed_with == ["access_key", "access_key"]
        action = "AssumeRole" if "role_arn" in kwargs else "GetSessionToken"
        assert [r["Action"] for r in sts.requests] == [action, action]
        # The refresh asks for the same duration as the first request.
        assert [r["DurationSeconds"] for r in sts.requests] == ["1800", "1800"]
        if prompts:
            # Each request prompts for a new MFA code.
            assert [r["TokenCode"] for r in sts.requests] == ["111111", "222222"]
            assert all(r["SerialNumber"] == kwargs["serial_number"] for r in sts.requests)
        else:
            assert all("TokenCode" not in r for r in sts.requests)

    @pytest.mark.parametrize(
        ("kwargs", "requests"),
        [
            ({"role_arn": "arn:aws:iam::123456789012:role/role"}, 2),
            # Each request prompts for an MFA code, so it waits for the mandatory refresh.
            ({"serial_number": "arn:aws:iam::123456789012:mfa/device"}, 1),
        ],
        ids=["role_arn", "serial_number"],
    )
    def test_sts_credentials_advisory_refresh(
        self, offline_aws_config, monkeypatch, kwargs, requests
    ):
        now = datetime.now(UTC)
        sts = STSResponder(
            [
                # Within the advisory refresh window of a duration of an hour (15
                # minutes), but not within the mandatory one (10 minutes).
                ("ASIAADVISORY", now + timedelta(minutes=12)),
                ("ASIAREFRESHED", now + timedelta(hours=1)),
            ]
        )
        monkeypatch.setattr("builtins.input", lambda _: "123456")
        with contextlib.closing(
            placeholder_connection(botocore_session=sts.botocore_session, **kwargs)
        ) as conn:
            conn.session.get_credentials().get_frozen_credentials()

        assert len(sts.requests) == requests
        # The duration defaults to an hour.
        assert all(r["DurationSeconds"] == "3600" for r in sts.requests)

    def test_close_closes_built_clients(self):
        conn = placeholder_connection()
        with (
            patch.object(conn.session, "client") as build,
            patch.object(conn.client, "close") as athena_close,
        ):
            conn.close()

        athena_close.assert_called_once_with()
        # Clients that were not used are not built to be closed.
        build.assert_not_called()

        with (
            patch.object(conn.client, "close") as athena_close,
            patch.object(conn._glue.client, "close") as glue_close,
            patch.object(conn.s3_client, "close") as s3_close,
        ):
            conn.close()

        athena_close.assert_called_once_with()
        glue_close.assert_called_once_with()
        s3_close.assert_called_once_with()

    def test_close_closes_sts_client(self, offline_aws_config):
        # GH-1343: the STS client that refreshes the credentials of role_arn is
        # closed with the connection.
        sts = STSResponder()
        conn = placeholder_connection(
            role_arn="arn:aws:iam::123456789012:role/role", botocore_session=sts.botocore_session
        )
        with patch.object(conn._sts_client, "close") as sts_close:
            conn.close()

        sts_close.assert_called_once_with()

    def test_client_arguments_reach_connection_clients(self, offline_aws_config, monkeypatch):
        sts = STSResponder()
        created = record_client_arguments(monkeypatch, "verify", "use_ssl")
        with contextlib.closing(
            placeholder_connection(
                role_arn="arn:aws:iam::123456789012:role/role",
                botocore_session=sts.botocore_session,
                verify="/path/to/ca.pem",
                use_ssl=False,
            )
        ) as conn:
            # The S3 and Glue clients are created on first use.
            conn.s3_client  # noqa: B018
            conn._glue.client  # noqa: B018

        expected = {"verify": "/path/to/ca.pem", "use_ssl": False}
        assert {"sts", "athena", "s3", "glue"} <= created.keys()
        assert created == {name: [expected] * len(calls) for name, calls in created.items()}

    def test_internal_cursor_leaves_out_default_cursor_options(self):
        cursor_kwargs = {
            "unload": True,
            "chunksize": 10,
            "arraysize": 5000,
            "schema_name": "configured",
        }
        conn = placeholder_connection(
            cursor_class=PandasCursor,
            cursor_kwargs=cursor_kwargs,
            converter=PandasCursor.get_default_converter(True),
        )

        cursor = conn._internal_cursor(Cursor)

        assert type(cursor) is Cursor
        assert cursor._schema_name == "configured"
        assert cursor.arraysize == Cursor.DEFAULT_FETCH_SIZE
        assert type(cursor._converter) is DefaultTypeConverter
        assert conn.cursor_kwargs == cursor_kwargs
        # Creating the cursor directly still passes the options it does not accept.
        with pytest.raises(TypeError, match="unexpected keyword argument 'unload'"):
            conn.cursor(Cursor)

    def test_internal_cursor_leaves_out_custom_cursor_options(self):
        class CustomCursor(Cursor):
            def __init__(self, **kwargs: Any) -> None:
                self.trace_id = kwargs.pop("trace_id")
                super().__init__(**kwargs)

        conn = placeholder_connection(cursor_class=CustomCursor, cursor_kwargs={"trace_id": "x"})

        assert conn.cursor().trace_id == "x"
        assert type(conn._internal_cursor(Cursor)) is Cursor

    @pytest.mark.parametrize(
        "kwargs", [{"result_fetcher": "S3"}, {"cursor_kwargs": {"result_fetcher": "S3"}}]
    )
    def test_internal_cursor_reads_with_auto_result_fetcher(self, kwargs):
        # Cursor cannot read "S3"; PyAthena's own queries read wherever they can.
        conn = placeholder_connection(**kwargs)
        cursor = conn._internal_cursor(Cursor)
        with answered_requests(conn.client, csv_result_responses()):
            cursor.execute("SELECT 1")
        assert cursor.fetchall() == []

    @pytest.mark.parametrize("stream_converter", [None, StreamConverter()])
    def test_cursor_with_earlier_parameters(self, stream_converter):
        # A custom cursor class with the constructor parameters before result_fetcher
        # and stream_converter, which a connection's stream_converter skips.
        class EarlierCursor(Cursor):
            def __init__(
                self,
                *,
                connection,
                converter,
                formatter,
                retry_config,
                s3_staging_dir,
                schema_name,
                catalog_name,
                work_group,
                poll_interval,
                encryption_option,
                kms_key,
                kill_on_interrupt,
                result_reuse_enable,
                result_reuse_minutes,
                on_start_query_execution=None,
                on_poll=None,
            ):
                super().__init__(
                    connection=connection,
                    converter=converter,
                    formatter=formatter,
                    retry_config=retry_config,
                    s3_staging_dir=s3_staging_dir,
                    schema_name=schema_name,
                    catalog_name=catalog_name,
                    work_group=work_group,
                    poll_interval=poll_interval,
                    encryption_option=encryption_option,
                    kms_key=kms_key,
                    kill_on_interrupt=kill_on_interrupt,
                    result_reuse_enable=result_reuse_enable,
                    result_reuse_minutes=result_reuse_minutes,
                    on_start_query_execution=on_start_query_execution,
                    on_poll=on_poll,
                )

        conn = placeholder_connection(stream_converter=stream_converter)
        cursor = conn.cursor(EarlierCursor)
        with answered_requests(conn.client, csv_result_responses()):
            cursor.execute("SELECT 1")
        assert cursor.fetchall() == []

    def test_connection_stream_converter_skips_a_positional_only_parameter(self):
        # A cursor class whose stream_converter is positional-only cannot take it by
        # keyword, so the connection's converter is not passed.
        class PositionalCursor(Cursor):
            def __init__(
                self,
                stream_converter=None,
                /,
                *,
                connection,
                converter,
                formatter,
                retry_config,
                s3_staging_dir,
                schema_name,
                catalog_name,
                work_group,
                poll_interval,
                encryption_option,
                kms_key,
                kill_on_interrupt,
                result_reuse_enable,
                result_reuse_minutes,
                on_start_query_execution=None,
                on_poll=None,
            ):
                super().__init__(
                    connection=connection,
                    converter=converter,
                    formatter=formatter,
                    retry_config=retry_config,
                    s3_staging_dir=s3_staging_dir,
                    schema_name=schema_name,
                    catalog_name=catalog_name,
                    work_group=work_group,
                    poll_interval=poll_interval,
                    encryption_option=encryption_option,
                    kms_key=kms_key,
                    kill_on_interrupt=kill_on_interrupt,
                    result_reuse_enable=result_reuse_enable,
                    result_reuse_minutes=result_reuse_minutes,
                    on_start_query_execution=on_start_query_execution,
                    on_poll=on_poll,
                )

        conn = placeholder_connection(stream_converter=StreamConverter())
        assert isinstance(conn.cursor(PositionalCursor), PositionalCursor)

    def test_cursor_kwargs_named_cursor(self):
        class CustomCursor(Cursor):
            def __init__(self, *, cursor: Any = None, **kwargs: Any) -> None:
                self.custom_cursor = cursor
                super().__init__(**kwargs)

        conn = placeholder_connection(cursor_class=CustomCursor, cursor_kwargs={"cursor": "x"})

        assert conn.cursor().custom_cursor == "x"


def _work_group_response(engine: str | None) -> dict[str, Any]:
    configuration: dict[str, Any] = {}
    if engine is not None:
        configuration["EngineVersion"] = {
            "SelectedEngineVersion": engine,
            "EffectiveEngineVersion": engine,
        }
    return {"WorkGroup": {"Name": "wg", "Configuration": configuration}}


def _count_get_work_group(conn: Connection[Any]) -> list[str]:
    """Record the workgroup of each GetWorkGroup request that the client sends.

    The lookup turns any error into the version 3 profile, so a request that
    the Stubber has no response for would otherwise go unnoticed.
    """
    calls: list[str] = []
    conn.client.meta.events.register(
        "provide-client-params.athena.GetWorkGroup",
        lambda params, **_: calls.append(params["WorkGroup"]),
    )
    return calls


class TestEngineResolution:
    @pytest.mark.parametrize("engine_version", ["duckdb", "AUTO", "Athena engine version 2"])
    def test_unknown_engine_version(self, engine_version):
        with pytest.raises(ProgrammingError, match="Unknown engine_version"):
            placeholder_connection(engine_version=engine_version)

    def test_engine_version_without_request(self):
        conn = placeholder_connection(engine_version=ATHENA_DUCKDB)
        calls = _count_get_work_group(conn)
        with Stubber(conn.client):
            assert conn._resolve_engine_profile("wg") is ENGINE_DUCKDB
        assert calls == []

    @pytest.mark.parametrize(
        ("engine", "expected"),
        [(ATHENA_DUCKDB, ENGINE_DUCKDB), (ATHENA_ENGINE_VERSION_3, ENGINE_VERSION_3)],
    )
    def test_work_group_engine_cached(self, engine, expected):
        conn = placeholder_connection(work_group="wg")
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group", _work_group_response(engine), {"WorkGroup": "wg"}
            )
            assert conn._resolve_engine_profile() is expected
            assert conn._resolve_engine_profile("wg") is expected
            stubber.assert_no_pending_responses()
        assert calls == ["wg"]

    def test_each_work_group_looked_up(self):
        conn = placeholder_connection()
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group", _work_group_response(ATHENA_DUCKDB), {"WorkGroup": "primary"}
            )
            stubber.add_response(
                "get_work_group",
                _work_group_response(ATHENA_ENGINE_VERSION_3),
                {"WorkGroup": "other"},
            )
            assert conn._resolve_engine_profile() is ENGINE_DUCKDB
            assert conn._resolve_engine_profile("other") is ENGINE_VERSION_3
            stubber.assert_no_pending_responses()
        assert calls == ["primary", "other"]

    @pytest.mark.parametrize("engine", [None, "AUTO", "Athena engine version 9"])
    def test_unknown_work_group_engine_assumes_version_3(self, engine, caplog):
        conn = placeholder_connection(work_group="wg")
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group", _work_group_response(engine), {"WorkGroup": "wg"}
            )
            assert conn._resolve_engine_profile() is ENGINE_VERSION_3
            assert conn._resolve_engine_profile() is ENGINE_VERSION_3
            stubber.assert_no_pending_responses()
        assert calls == ["wg"]
        assert "engine_version" in caplog.text

    @pytest.mark.parametrize(
        ("code", "status", "cached"),
        [
            ("AccessDeniedException", 400, True),
            ("InvalidRequestException", 400, True),
            ("ThrottlingException", 400, False),
            ("InternalServerException", 500, False),
            ("ExpiredTokenException", 400, False),
        ],
    )
    def test_failed_lookup_assumes_version_3(self, code, status, cached, caplog):
        conn = placeholder_connection(work_group="wg", retry_config=RetryConfig(attempt=1))
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_client_error(
                "get_work_group", service_error_code=code, http_status_code=status
            )
            if not cached:
                stubber.add_response(
                    "get_work_group", _work_group_response(ATHENA_DUCKDB), {"WorkGroup": "wg"}
                )
            assert conn._resolve_engine_profile() is ENGINE_VERSION_3
            # A denial or a missing workgroup is not asked again; other failures are.
            expected = ENGINE_VERSION_3 if cached else ENGINE_DUCKDB
            assert conn._resolve_engine_profile() is expected
            stubber.assert_no_pending_responses()
        assert calls == (["wg"] if cached else ["wg", "wg"])
        assert "engine_version" in caplog.text

    def test_stopped_lookup_sends_its_first_attempt(self):
        # GH-1679: a stop scope stops the retries of a lookup that does not wait for
        # another, not its first attempt.
        conn = placeholder_connection(work_group="wg")
        stop = threading.Event()
        stop.set()
        with Stubber(conn.client) as stubber, stop_retries_on(stop):
            stubber.add_response(
                "get_work_group", _work_group_response(ATHENA_DUCKDB), {"WorkGroup": "wg"}
            )
            assert conn._resolve_engine_profile() is ENGINE_DUCKDB
            stubber.assert_no_pending_responses()

    def test_lookup_waits_only_for_the_same_work_group(self):
        # GH-1679: a lookup of another workgroup does not wait for a slow one, and
        # a lookup of the same workgroup waits for it and sends no request.
        conn = placeholder_connection()
        started = threading.Event()
        release = threading.Event()
        calls = []

        def answer(operation, parameters):
            calls.append(parameters["WorkGroup"])
            if parameters["WorkGroup"] == "slow":
                started.set()
                assert release.wait(EVENT_TIMEOUT)
            return _work_group_response(ATHENA_DUCKDB)

        with (
            patch.object(conn.client, "_make_api_call", side_effect=answer),
            ThreadPoolExecutor(3) as executor,
        ):
            try:
                first = executor.submit(conn._resolve_engine_profile, "slow")
                assert started.wait(EVENT_TIMEOUT)
                lock = WatchedLookupLock(conn, "slow")
                second = executor.submit(conn._resolve_engine_profile, "slow")
                assert lock.waiting.wait(EVENT_TIMEOUT)
                other = executor.submit(conn._resolve_engine_profile, "other")
                assert other.result(EVENT_TIMEOUT) is ENGINE_DUCKDB
                assert not second.done()
            finally:
                release.set()
            assert first.result(EVENT_TIMEOUT) is ENGINE_DUCKDB
            assert second.result(EVENT_TIMEOUT) is ENGINE_DUCKDB
        assert calls == ["slow", "other"]

    @pytest.mark.parametrize(
        ("kwargs", "lookup", "expected"),
        [
            ({"engine_version": ATHENA_DUCKDB}, None, "SELECT DECIMAL '1.2345'"),
            ({}, ATHENA_DUCKDB, "SELECT DECIMAL '1.2345'"),
            ({}, ATHENA_ENGINE_VERSION_3, "SELECT CAST('1.2345' AS DECIMAL(5,4))"),
            ({}, "AUTO", "SELECT CAST('1.2345' AS DECIMAL(5,4))"),
            ({}, "AccessDeniedException", "SELECT CAST('1.2345' AS DECIMAL(5,4))"),
        ],
    )
    def test_engine_profiles_replace_built_in(self, kwargs, lookup, expected):
        # A given profile is used wherever the built-in one would be: with
        # engine_version, from GetWorkGroup, and as the fallback. Each engine
        # gets the other's formatter, so the query shows which profile ran.
        conn = placeholder_connection(
            work_group="wg",
            engine_profiles=[
                replace(ENGINE_VERSION_3, formatter=DuckDBParameterFormatter()),
                replace(ENGINE_DUCKDB, formatter=DefaultParameterFormatter()),
            ],
            retry_config=RetryConfig(attempt=1),
            **kwargs,
        )
        queries: list[str] = []
        conn.client.meta.events.register(
            "provide-client-params.athena.StartQueryExecution",
            lambda params, **_: queries.append(params["QueryString"]),
        )
        with Stubber(conn.client) as stubber:
            if lookup == "AccessDeniedException":
                stubber.add_client_error("get_work_group", service_error_code=lookup)
            elif lookup is not None:
                stubber.add_response(
                    "get_work_group", _work_group_response(lookup), {"WorkGroup": "wg"}
                )
            stubber.add_response("start_query_execution", {"QueryExecutionId": "query_id"})
            conn.cursor()._execute("SELECT %(d)s", {"d": Decimal("1.2345")})
            stubber.assert_no_pending_responses()
        assert queries == [expected]

    @pytest.mark.parametrize(
        "profiles",
        [
            [replace(ENGINE_DUCKDB, name="duckdb")],
            [ENGINE_DUCKDB, replace(ENGINE_DUCKDB)],
        ],
    )
    def test_invalid_engine_profiles(self, profiles):
        # An unknown engine name and a second profile of one engine are rejected.
        with pytest.raises(ProgrammingError):
            placeholder_connection(engine_profiles=profiles)

    def test_start_query_execution_engine_version(self):
        conn = placeholder_connection(engine_version=ATHENA_DUCKDB)
        request = conn.cursor()._build_start_query_execution_request("SELECT 1")
        assert request["EngineVersion"] == ATHENA_DUCKDB

    def test_start_query_execution_without_engine_version(self):
        request = placeholder_connection().cursor()._build_start_query_execution_request("SELECT 1")
        assert "EngineVersion" not in request


class TestEngineAwareRequests:
    @pytest.mark.parametrize(
        ("engine", "expected"), [(ENGINE_VERSION_3, True), (ENGINE_DUCKDB, False)]
    )
    def test_result_configuration(self, engine, expected):
        # The connection's result location is sent only where the profile has it sent.
        request = (
            placeholder_connection()
            .cursor()
            ._build_start_query_execution_request("SELECT 1", engine=engine)
        )
        assert ("ResultConfiguration" in request) is expected

    def test_result_configuration_opt_in_on_duckdb(self):
        """GH-1751: A replaced profile sends the connection's location to Athena DuckDB."""
        engine = replace(ENGINE_DUCKDB, accepts_result_configuration=True)
        request = (
            placeholder_connection()
            .cursor()
            ._build_start_query_execution_request("SELECT 1", engine=engine)
        )
        assert request["ResultConfiguration"] == {"OutputLocation": "s3://bucket/path/"}

    @pytest.mark.parametrize(
        ("kwargs", "s3_staging_dir", "expected"),
        [
            ({}, "s3://bucket/other/", {"OutputLocation": "s3://bucket/other/"}),
            (
                {"encryption_option": "SSE_S3"},
                None,
                {"EncryptionConfiguration": {"EncryptionOption": "SSE_S3"}},
            ),
            (
                {"encryption_option": "SSE_KMS", "kms_key": "key"},
                "s3://bucket/other/",
                {
                    "OutputLocation": "s3://bucket/other/",
                    "EncryptionConfiguration": {"EncryptionOption": "SSE_KMS", "KmsKey": "key"},
                },
            ),
        ],
        ids=["location", "encryption", "location-encryption"],
    )
    def test_explicit_result_configuration_on_duckdb(self, kwargs, s3_staging_dir, expected):
        """GH-1751: The query's location and the encryption are sent to Athena DuckDB."""
        cursor = placeholder_connection(**kwargs).cursor()
        request = cursor._build_start_query_execution_request(
            "SELECT 1", s3_staging_dir=s3_staging_dir, engine=ENGINE_DUCKDB
        )
        assert request["ResultConfiguration"] == expected

    @pytest.mark.parametrize(
        ("kwargs", "encryption"),
        [
            ({"encryption_option": "SSE_S3"}, {"EncryptionOption": "SSE_S3"}),
            (
                {"encryption_option": "SSE_KMS", "kms_key": "key"},
                {"EncryptionOption": "SSE_KMS", "KmsKey": "key"},
            ),
        ],
        ids=["SSE_S3", "SSE_KMS"],
    )
    def test_encryption_with_connection_location(self, kwargs, encryption):
        cursor = placeholder_connection(**kwargs).cursor()
        request = cursor._build_start_query_execution_request("SELECT 1", engine=ENGINE_VERSION_3)
        assert request["ResultConfiguration"] == {
            "OutputLocation": "s3://bucket/path/",
            "EncryptionConfiguration": encryption,
        }

    def test_kms_key_without_encryption_option_on_duckdb(self):
        # Athena has no key without an option, and the key is not dropped silently.
        cursor = placeholder_connection(kms_key="key").cursor()
        with pytest.raises(ProgrammingError, match="encryption_option"):
            cursor._build_start_query_execution_request("SELECT 1", engine=ENGINE_DUCKDB)

    @pytest.mark.parametrize("engine", [ENGINE_VERSION_3, ENGINE_DUCKDB], ids=lambda e: e.name)
    def test_qmark_parameters(self, engine):
        cursor = placeholder_connection().cursor()
        request = cursor._build_start_query_execution_request(
            "SELECT ?", execution_parameters=["1"], engine=engine
        )
        assert request["ExecutionParameters"] == ["1"]

    def test_qmark_parameters_rejected_by_profile(self):
        cursor = placeholder_connection().cursor()
        engine = replace(ENGINE_DUCKDB, accepts_execution_parameters=False)
        # A qmark query without parameters sends no ExecutionParameters.
        cursor._build_start_query_execution_request("SELECT 1", engine=engine)
        with pytest.raises(NotSupportedError, match="execution parameters"):
            cursor._build_start_query_execution_request(
                "SELECT ?", execution_parameters=["1"], engine=engine
            )

    def test_unload_rejected_on_duckdb(self):
        cursor = placeholder_connection().cursor(ArrowCursor, unload=True)
        cursor._check_unload(ENGINE_VERSION_3)
        with pytest.raises(NotSupportedError, match="unload"):
            cursor._check_unload(ENGINE_DUCKDB)
        # Without the unload option, any engine is accepted.
        placeholder_connection().cursor(ArrowCursor)._check_unload(ENGINE_DUCKDB)

    def test_execute_uses_work_group_engine(self):
        # The connection's result location is left out for the DuckDB workgroup,
        # and the parameters are formatted as DuckDB literals.
        conn = placeholder_connection(work_group="wg")
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group", _work_group_response(ATHENA_DUCKDB), {"WorkGroup": "wg"}
            )
            stubber.add_response(
                "start_query_execution",
                {"QueryExecutionId": "query_id"},
                {
                    "QueryString": "SELECT CAST('1.2345' AS DECIMAL(5,4))",
                    "QueryExecutionContext": {"Database": "default"},
                    "WorkGroup": "wg",
                },
            )
            query_id = conn.cursor()._execute("SELECT %(d)s", {"d": Decimal("1.2345")})
            assert query_id == "query_id"
            stubber.assert_no_pending_responses()

    @pytest.mark.filterwarnings("ignore::DeprecationWarning")
    @pytest.mark.parametrize("given_to", ["connection", "cursor"])
    def test_execute_given_formatter_on_duckdb(self, given_to):
        # A formatter given to the connection or the cursor is used on every engine.
        formatter = DefaultParameterFormatter()
        conn = placeholder_connection(
            engine_version=ATHENA_DUCKDB,
            **({"formatter": formatter} if given_to == "connection" else {}),
        )
        cursor = conn.cursor(**({"formatter": formatter} if given_to == "cursor" else {}))
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "start_query_execution",
                {"QueryExecutionId": "query_id"},
                {
                    "QueryString": "SELECT DECIMAL '1.2345'",
                    "QueryExecutionContext": {"Database": "default"},
                    "EngineVersion": ATHENA_DUCKDB,
                },
            )
            assert cursor._execute("SELECT %(d)s", {"d": Decimal("1.2345")}) == "query_id"
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("given_to", ["connect", "connection", "cursor_kwargs", "cursor"])
    def test_formatter_deprecated(self, given_to):
        # The warning is attributed to the caller, not to PyAthena's frames.
        kwargs: dict[str, Any] = {
            "region_name": "us-east-1",
            "s3_staging_dir": "s3://bucket/path/",
            "aws_access_key_id": "access_key",
            "aws_secret_access_key": "secret_key",
        }
        formatter = DefaultParameterFormatter()
        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            if given_to == "connect":
                pyathena.connect(formatter=formatter, **kwargs)
            elif given_to == "connection":
                Connection(formatter=formatter, **kwargs)
            elif given_to == "cursor_kwargs":
                Connection(cursor_kwargs={"formatter": formatter}, **kwargs)
            else:
                Connection(**kwargs).cursor(formatter=formatter)
        deprecations = [w for w in record if issubclass(w.category, DeprecationWarning)]
        assert [(w.filename, "engine_profiles" in str(w.message)) for w in deprecations] == [
            (__file__, True)
        ]

    def test_formatter_none_not_deprecated(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            placeholder_connection(formatter=None, cursor_kwargs={"formatter": None}).cursor(
                formatter=None
            )

    def test_cursor_without_work_group_uses_primary(self):
        # A cursor that clears the connection's workgroup sends no WorkGroup, which
        # Athena runs on primary, so the engine of primary is looked up.
        conn = placeholder_connection(work_group="wg")
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group",
                _work_group_response(ATHENA_ENGINE_VERSION_3),
                {"WorkGroup": "primary"},
            )
            assert conn.cursor(work_group=None)._resolve_engine_profile() is ENGINE_VERSION_3
        assert calls == ["primary"]

    @pytest.mark.parametrize("unload", [False, True])
    def test_empty_query_fails_before_lookup(self, offline_connection, unload):
        # An empty query needs no GetWorkGroup request, with or without the
        # unload option; offline_connection fails the test on any request.
        cursor = offline_connection.cursor(ArrowCursor, unload=unload)
        with cursor, pytest.raises(ProgrammingError):
            cursor.execute("")

    def test_unload_rejected_after_one_lookup(self):
        # On a DuckDB workgroup the query wrapped in UNLOAD is rejected after the
        # one lookup and never started.
        conn = placeholder_connection()
        calls = _count_get_work_group(conn)
        with Stubber(conn.client) as stubber:
            stubber.add_response(
                "get_work_group", _work_group_response(ATHENA_DUCKDB), {"WorkGroup": "primary"}
            )
            with pytest.raises(NotSupportedError, match="unload"):
                conn.cursor(ArrowCursor, unload=True).execute("SELECT 1")
            stubber.assert_no_pending_responses()
        assert calls == ["primary"]

    def test_unload_engine_looked_up_once(self):
        # The lookup is throttled and falls back to version 3, which is not cached,
        # so a second lookup would ask again. The query is wrapped for, and sent to,
        # the engine of the one lookup.
        conn = placeholder_connection(retry_config=RetryConfig(attempt=1))
        calls = _count_get_work_group(conn)
        queries: list[str] = []
        conn.client.meta.events.register(
            "provide-client-params.athena.StartQueryExecution",
            lambda params, **_: queries.append(params["QueryString"]),
        )
        with Stubber(conn.client) as stubber:
            stubber.add_client_error("get_work_group", service_error_code="ThrottlingException")
            stubber.add_response("start_query_execution", {"QueryExecutionId": "query_id"})
            stubber.add_client_error(
                "get_query_execution", service_error_code="InvalidRequestException"
            )
            with pytest.raises(OperationalError):
                conn.cursor(ArrowCursor, unload=True).execute("SELECT 1")
            stubber.assert_no_pending_responses()
        assert calls == ["primary"]
        assert len(queries) == 1
        assert queries[0].startswith("UNLOAD")
