import contextlib
import textwrap
import uuid
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal
from functools import partial
from itertools import pairwise
from multiprocessing import get_context
from unittest.mock import patch

import botocore.session
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from boto3.session import Session
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.exceptions import ClientError

from pyathena import OperationalError, ProgrammingError
from pyathena.aio.connection import AioConnection
from pyathena.async_cursor import AsyncCursor
from pyathena.connection import Connection
from pyathena.pandas import util
from pyathena.pandas.cursor import PandasCursor
from pyathena.pandas.util import (
    as_pandas,
    generate_ddl,
    get_chunks,
    reset_index,
    to_sql,
)
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena.util import (
    RawBody,
    STSResponder,
    answered_requests,
    connect,
    placeholder_connection,
    query_results_response,
    succeeded_query_execution_data,
)


def test_get_chunks():
    df = pd.DataFrame({"a": [1, 2, 3, 4, 5]})
    actual1 = get_chunks(df)
    assert [len(a) for a in actual1] == [5]
    actual2 = get_chunks(df, chunksize=2)
    assert [len(a) for a in actual2] == [2, 2, 1]
    actual3 = get_chunks(df, chunksize=10)
    assert [len(a) for a in actual3] == [5]

    # empty
    assert list(get_chunks(pd.DataFrame())) == []

    # invalid
    with pytest.raises(ValueError, match="Chunk size argument must be greater than zero"):
        list(get_chunks(df, chunksize=0))
    with pytest.raises(ValueError, match="Chunk size argument must be greater than zero"):
        list(get_chunks(df, chunksize=-1))


def test_reset_index():
    df = pd.DataFrame({"a": [1, 2, 3, 4, 5]})
    reset_index(df)
    assert list(df.columns) == ["index", "a"]

    df = pd.DataFrame({"a": [1, 2, 3, 4, 5]})
    reset_index(df, index_label="__index__")
    assert list(df.columns) == ["__index__", "a"]

    df = pd.DataFrame({"a": [1, 2, 3, 4, 5]})
    with pytest.raises(ValueError, match="Duplicate name"):
        reset_index(df, index_label="a")


def test_as_pandas(cursor):
    cursor.execute(
        """
        SELECT
          col_boolean
          , col_tinyint
          , col_smallint
          , col_int
          , col_bigint
          , col_float
          , col_double
          , col_string
          , col_timestamp
          , CAST(col_timestamp AS time) AS col_time
          , col_date
          , col_binary
          , col_array
          , CAST(col_array AS json) AS col_array_json
          , col_map
          , CAST(col_map AS json) AS col_map_json
          , col_struct
          , col_decimal
        FROM one_row_complex
        """
    )
    df = as_pandas(cursor)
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
    expected = [
        (
            True,
            127,
            32767,
            2147483647,
            9223372036854775807,
            0.5,
            0.25,
            "a string",
            datetime(2017, 1, 1, 0, 0, 0),
            datetime(2017, 1, 1, 0, 0, 0).time(),
            date(2017, 1, 2),
            b"123",
            [1, 2],
            [1, 2],
            {"1": "2", "3": "4"},
            {"1": 2, "3": 4},
            {"a": "1", "b": "2"},
            Decimal("0.1"),
        )
    ]
    assert rows == expected


def test_as_pandas_integer_na_values(cursor):
    cursor.execute(
        """
        SELECT * FROM integer_na_values
        """
    )
    df = as_pandas(cursor, coerce_float=True)
    rows = [(row["a"], row["b"]) for _, row in df.iterrows()]
    # TODO AssertionError: Lists differ:
    #  [(1.0, 2.0), (1.0, nan), (nan, nan)] != [(1.0, 2.0), (1.0, nan), (nan, nan)]
    # assert rows == [
    #     (1.0, 2.0),
    #     (1.0, np.nan),
    #     (np.nan, np.nan),
    # ])
    np.testing.assert_array_equal(rows, [(1, 2), (1, np.nan), (np.nan, np.nan)])


def test_as_pandas_boolean_na_values(cursor):
    cursor.execute(
        """
        SELECT * FROM boolean_na_values
        """
    )
    df = as_pandas(cursor)
    rows = [(row["a"], row["b"]) for _, row in df.iterrows()]
    assert rows == [(True, False), (False, None), (None, None)]


def test_generate_ddl():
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
            "col_timedelta": [np.timedelta64(1, "D")],
            "col_binary": [b"foobar"],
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
            "col_timedelta",
            "col_binary",
        ]
    ]

    actual = generate_ddl(df, "test_table", "s3://bucket/path/to/", "test_schema")
    assert (
        actual.strip()
        == textwrap.dedent(
            """
        CREATE EXTERNAL TABLE IF NOT EXISTS `test_schema`.`test_table` (
        `col_int` INT,
        `col_bigint` BIGINT,
        `col_float` FLOAT,
        `col_double` DOUBLE,
        `col_string` STRING,
        `col_boolean` BOOLEAN,
        `col_timestamp` TIMESTAMP,
        `col_date` DATE,
        `col_timedelta` BIGINT,
        `col_binary` BINARY
        )
        STORED AS PARQUET
        LOCATION 's3://bucket/path/to/'
        """
        ).strip()
    )

    # compression
    actual = generate_ddl(
        df,
        "test_table",
        "s3://bucket/path/to/",
        "test_schema",
        compression="snappy",
    )
    assert (
        actual.strip()
        == textwrap.dedent(
            """
        CREATE EXTERNAL TABLE IF NOT EXISTS `test_schema`.`test_table` (
        `col_int` INT,
        `col_bigint` BIGINT,
        `col_float` FLOAT,
        `col_double` DOUBLE,
        `col_string` STRING,
        `col_boolean` BOOLEAN,
        `col_timestamp` TIMESTAMP,
        `col_date` DATE,
        `col_timedelta` BIGINT,
        `col_binary` BINARY
        )
        STORED AS PARQUET
        LOCATION 's3://bucket/path/to/'
        TBLPROPERTIES ('parquet.compression'='SNAPPY')
        """
        ).strip()
    )

    # partitions
    actual = generate_ddl(
        df,
        "test_table",
        "s3://bucket/path/to/",
        "test_schema",
        partitions=["col_int"],
    )
    assert (
        actual.strip()
        == textwrap.dedent(
            """
        CREATE EXTERNAL TABLE IF NOT EXISTS `test_schema`.`test_table` (
        `col_bigint` BIGINT,
        `col_float` FLOAT,
        `col_double` DOUBLE,
        `col_string` STRING,
        `col_boolean` BOOLEAN,
        `col_timestamp` TIMESTAMP,
        `col_date` DATE,
        `col_timedelta` BIGINT,
        `col_binary` BINARY
        )
        PARTITIONED BY (
        `col_int` INT
        )
        STORED AS PARQUET
        LOCATION 's3://bucket/path/to/'
        """
        ).strip()
    )

    # multiple partitions
    actual = generate_ddl(
        df,
        "test_table",
        "s3://bucket/path/to/",
        "test_schema",
        partitions=["col_int", "col_string"],
    )
    assert (
        actual.strip()
        == textwrap.dedent(
            """
        CREATE EXTERNAL TABLE IF NOT EXISTS `test_schema`.`test_table` (
        `col_bigint` BIGINT,
        `col_float` FLOAT,
        `col_double` DOUBLE,
        `col_boolean` BOOLEAN,
        `col_timestamp` TIMESTAMP,
        `col_date` DATE,
        `col_timedelta` BIGINT,
        `col_binary` BINARY
        )
        PARTITIONED BY (
        `col_int` INT,
        `col_string` STRING
        )
        STORED AS PARQUET
        LOCATION 's3://bucket/path/to/'
        """
        ).strip()
    )

    # complex
    df = pd.DataFrame({"col_complex": np.complex128([1.0, 2.0, 3.0, 4.0, 5.0])})
    with pytest.raises(ValueError, match="is not supported"):
        generate_ddl(df, "test_table", "s3://bucket/path/to/")

    # time
    df = pd.DataFrame({"col_time": [datetime(2020, 1, 1, 0, 0, 0).time()]}, index=["i"])
    with pytest.raises(ValueError, match="is not supported"):
        generate_ddl(df, "test_table", "s3://bucket/path/to/")


def test_generate_ddl_spark_flavor():
    """The Spark flavor renames the columns in the files, but not the partition keys."""
    df = pd.DataFrame({"col a": np.int64([1]), "part (b)": ["x"]})
    actual = generate_ddl(
        df, "test_table", "s3://bucket/path/to/", "test_schema", ["part (b)"], flavor="spark"
    )
    assert (
        actual.strip()
        == textwrap.dedent(
            """
        CREATE EXTERNAL TABLE IF NOT EXISTS `test_schema`.`test_table` (
        `col_a` BIGINT
        )
        PARTITIONED BY (
        `part (b)` STRING
        )
        STORED AS PARQUET
        LOCATION 's3://bucket/path/to/'
        """
        ).strip()
    )


def test_to_sql(cursor):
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
            "col_binary": b"foobar",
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
            "col_binary",
        ]
    ]
    # Uppercase letters: Athena reports names in lowercase, and the existence
    # check behind if_exists has to find the table anyway.
    table_name = f"To_Sql_{uuid.uuid4().hex}"
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        if_exists="fail",
        compression="snappy",
    )
    # table already exists
    with pytest.raises(OperationalError):
        to_sql(
            df,
            table_name,
            cursor._connection,
            location,
            schema=ENV.schema,
            if_exists="fail",
            compression="snappy",
        )
    # replace
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        if_exists="replace",
        compression="snappy",
    )

    cursor.execute(f"SELECT * FROM {table_name}")
    assert cursor.fetchall() == [
        (
            1,
            12345,
            1.0,
            1.2345,
            "a",
            True,
            datetime(2020, 1, 1, 0, 0, 0),
            date(2020, 12, 31),
            b"foobar",
        )
    ]
    assert [(d[0], d[1]) for d in cursor.description] == [
        ("col_int", "integer"),
        ("col_bigint", "bigint"),
        ("col_float", "float"),
        ("col_double", "double"),
        ("col_string", "varchar"),
        ("col_boolean", "boolean"),
        ("col_timestamp", "timestamp"),
        ("col_date", "date"),
        ("col_binary", "varbinary"),
    ]

    # append
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        if_exists="append",
        compression="snappy",
    )
    cursor.execute(f"SELECT * FROM {table_name}")
    assert cursor.fetchall() == [
        (
            1,
            12345,
            1.0,
            1.2345,
            "a",
            True,
            datetime(2020, 1, 1, 0, 0, 0),
            date(2020, 12, 31),
            b"foobar",
        ),
        (
            1,
            12345,
            1.0,
            1.2345,
            "a",
            True,
            datetime(2020, 1, 1, 0, 0, 0),
            date(2020, 12, 31),
            b"foobar",
        ),
    ]


def test_to_sql_with_index(cursor):
    df = pd.DataFrame({"col_int": np.int32([1])})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        if_exists="fail",
        compression="snappy",
        index=True,
        index_label="col_index",
    )
    cursor.execute(f"SELECT * FROM {table_name}")
    assert cursor.fetchall() == [(0, 1)]
    assert [(d[0], d[1]) for d in cursor.description] == [
        ("col_index", "bigint"),
        ("col_int", "integer"),
    ]


def test_to_sql_spark_column_names(cursor):
    """The table declares the column names that the Spark flavor writes."""
    df = pd.DataFrame({"col a": np.int32([1]), "col(b)=c": ["x"]})
    table_name = f"to_sql_{uuid.uuid4().hex}"
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(df, table_name, cursor._connection, location, schema=ENV.schema)
    cursor.execute(f"SELECT * FROM {table_name}")
    assert cursor.fetchall() == [(1, "x")]
    assert [d[0] for d in cursor.description] == ["col_a", "col_b__c"]


@pytest.mark.parametrize(
    "cursor",
    [{"endpoint_url": f"https://athena.{ENV.region_name}.amazonaws.com"}],
    indirect=True,
)
def test_to_sql_athena_endpoint_url(cursor):
    # GH-576: the uploads were sent to Athena's endpoint_url.
    df = pd.DataFrame({"col_int": np.int32([1])})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(df, table_name, cursor._connection, location, schema=ENV.schema, if_exists="fail")
    cursor.execute(f"SELECT * FROM {table_name}")
    assert cursor.fetchall() == [(1,)]


class SpawnProcessPoolExecutor(ProcessPoolExecutor):
    """Process pool whose workers exit with it and keep no environment for later pools."""

    def __init__(self, max_workers=None):
        super().__init__(max_workers, mp_context=get_context("spawn"))


@pytest.mark.parametrize(
    ("executor_class", "connect_kwargs"),
    [
        (ThreadPoolExecutor, {}),
        (SpawnProcessPoolExecutor, {}),
        # As SQLAlchemy passes them without credentials in the URL.
        (ThreadPoolExecutor, {"aws_access_key_id": None, "aws_secret_access_key": None}),
        # GH-1343: the refreshed STS credentials of role_arn, which the arguments do
        # not reproduce, instead of a given session.
        (ThreadPoolExecutor, {"role_arn": "arn:aws:iam::123456789012:role/unused"}),
    ],
)
@pytest.mark.usefixtures("aws_test_schema")
def test_to_sql_session_credentials_and_s3_config(monkeypatch, executor_class, connect_kwargs):
    # GH-1067: the upload workers used the default credential chain instead of
    # the credentials of connect(session=...), and no S3 request used s3_config.
    credentials = Session().get_credentials().get_frozen_credentials()
    session = Session(
        aws_access_key_id=credentials.access_key,
        aws_secret_access_key=credentials.secret_key,
        aws_session_token=credentials.token,
        region_name=ENV.region_name,
    )
    # The default credential chain, as the workers would resolve it, fails.
    for key in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "invalid")
    df = pd.DataFrame({"col_int": np.int32([1, 2])})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    resource = Session.resource
    sts = None
    if "role_arn" in connect_kwargs:
        # AssumeRole is answered locally, and its parsed response is given the
        # credentials of the environment, which the response body leaves out.
        sts = STSResponder()

        def environment_credentials(parsed, **_):
            parsed["Credentials"].update(
                AccessKeyId=credentials.access_key,
                SecretAccessKey=credentials.secret_key,
                SessionToken=credentials.token,
            )

        sts.botocore_session.register("after-call.sts.AssumeRole", environment_credentials)
        connect_kwargs = {**connect_kwargs, "botocore_session": sts.botocore_session}
    else:
        connect_kwargs = {**connect_kwargs, "session": session}
    with (
        contextlib.closing(
            connect(
                schema_name=ENV.schema,
                s3_config=Config(max_pool_connections=37),
                **connect_kwargs,
            )
        ) as conn,
        patch.object(Session, "resource", autospec=True, side_effect=resource) as resources,
    ):
        to_sql(
            df,
            table_name,
            conn,
            location,
            schema=ENV.schema,
            chunksize=1,
            executor_class=executor_class,
            max_workers=2,
        )
        cursor = conn.cursor()
        cursor.execute(f"SELECT * FROM {table_name} ORDER BY col_int")
        assert cursor.fetchall() == [(1,), (2,)]
    # Every S3 resource of this process uses s3_config.
    assert resources.call_args_list
    assert all(c.kwargs["config"].max_pool_connections == 37 for c in resources.call_args_list)
    if sts is not None:
        # The role's credentials came from AssumeRole.
        assert [r["Action"] for r in sts.requests] == ["AssumeRole"]


def test_to_sql_workers_resolve_credentials(cursor):
    # Without a given session, the workers resolve the credentials themselves,
    # so refreshable credentials stay refreshable.
    df = pd.DataFrame({"col_int": np.int32([1])})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    with patch.object(util, "to_parquet", side_effect=util.to_parquet) as to_parquet:
        to_sql(df, table_name, cursor._connection, location, schema=ENV.schema)
    session_kwargs = to_parquet.call_args.args[4]
    assert "aws_secret_access_key" not in session_kwargs


@pytest.mark.parametrize(
    ("connection_class", "connection_kwargs"),
    [
        (Connection, {"cursor_class": AsyncCursor}),
        (AioConnection, {}),
        (Connection, {"cursor_class": PandasCursor, "cursor_kwargs": {"unload": True}}),
    ],
    ids=["async_cursor", "aio_connection", "pandas_cursor_unload"],
)
def test_to_sql_queries_ignore_connection_cursor_class(connection_class, connection_kwargs):
    # GH-1391: the lookup ran on the connection's cursor class, so it failed on
    # an async cursor and an aio connection, and was wrapped in UNLOAD.
    conn = connection_class(
        region_name="us-east-1",
        s3_staging_dir="s3://bucket/path/",
        work_group="to-sql-work-group",
        result_reuse_enable=True,
        aws_access_key_id="access_key",
        aws_secret_access_key="secret_key",
        **connection_kwargs,
    )
    lookup = query_results_response([("table_name", "varchar")])
    # The column labels, then the table that the lookup finds.
    lookup["ResultSet"]["Rows"] = [
        {"Data": [{"VarCharValue": "table_name"}]},
        {"Data": [{"VarCharValue": "existing"}]},
    ]
    responses = {
        "StartQueryExecution": {"QueryExecutionId": "query-id"},
        "GetQueryExecution": {
            "QueryExecution": {
                **succeeded_query_execution_data(
                    "query-id", "SELECT table_name", datetime.now(UTC)
                ),
                "ResultConfiguration": {"OutputLocation": "s3://bucket/path/query-id.csv"},
            }
        },
        "GetQueryResults": lookup,
    }
    df = pd.DataFrame({"col_int": np.int32([1])})
    try:
        with (
            answered_requests(conn.client, responses) as requests,
            pytest.raises(OperationalError),
        ):
            to_sql(df, "existing", conn, "s3://bucket/existing/", if_exists="fail")
    finally:
        conn.close()
    (parameters,) = [p for operation, p in requests if operation == "StartQueryExecution"]
    assert parameters["QueryString"].lstrip().startswith("SELECT table_name")
    # The answer decides whether to drop the table, so it is never a reused result,
    # even when the connection enables result reuse.
    assert (
        parameters["ResultReuseConfiguration"]["ResultReuseByAgeConfiguration"]["Enabled"] is False
    )
    assert parameters["WorkGroup"] == "to-sql-work-group"


@pytest.mark.parametrize(
    ("exceptions", "sends"),
    [
        (["ThrottlingException", "TooManyRequestsException"], 2),
        (["ThrottlingException"], 1),
    ],
    ids=["default", "configured"],
)
def test_to_parquet_retries_s3_errors(exceptions, sends):
    # GH-1408: a policy with the default codes also retries the transient S3
    # errors of the upload, as the S3 filesystem does; one with other codes is
    # used as given.
    session = botocore.session.Session()
    requests = []

    def send(request, **kwargs):
        requests.append(request)
        if len(requests) == 1:
            error = b"<Error><Code>InternalError</Code><Message>Try again</Message></Error>"
            return AWSResponse(request.url, 500, {}, RawBody(error))
        return AWSResponse(request.url, 200, {}, RawBody(b""))

    session.register("before-send.s3.PutObject", send)
    upload = partial(
        util.to_parquet,
        pd.DataFrame({"col_int": np.int32([1])}),
        "bucket",
        "prefix/",
        RetryConfig(exceptions=exceptions, attempt=2, multiplier=0),
        {
            "botocore_session": session,
            "aws_access_key_id": "dummy",
            "aws_secret_access_key": "dummy",
        },
        # botocore sends each attempt once.
        {"region_name": "us-east-1", "config": Config(retries={"total_max_attempts": 1})},
    )
    if sends == 2:
        assert upload().startswith("s3://bucket/prefix/")
    else:
        with pytest.raises(ClientError, match="Try again"):
            upload()
    assert len(requests) == sends


def answer_existing_table(queries):
    """Answer Athena's requests as if the table ``existing`` exists.

    Args:
        queries: A list that receives the first word of each query.

    Returns:
        A side effect for the client's ``_make_api_call``.
    """
    lookup = query_results_response([("table_name", "varchar")])
    # The column labels, then the table that the lookup finds.
    lookup["ResultSet"]["Rows"] = [
        {"Data": [{"VarCharValue": "table_name"}]},
        {"Data": [{"VarCharValue": "existing"}]},
    ]
    responses = {
        "StartQueryExecution": {"QueryExecutionId": "query-id"},
        "GetQueryExecution": {
            "QueryExecution": {
                **succeeded_query_execution_data("query-id", "SELECT", datetime.now(UTC)),
                "ResultConfiguration": {"OutputLocation": "s3://bucket/path/query-id.csv"},
            }
        },
        "GetQueryResults": lookup,
    }

    def answer(operation, parameters):
        if operation == "StartQueryExecution":
            queries.append(parameters["QueryString"].split()[0])
        return responses[operation]

    return answer


@pytest.mark.parametrize(
    "exceptions",
    [["ThrottlingException", "TooManyRequestsException"], ["ThrottlingException"]],
    ids=["default", "configured"],
)
def test_to_sql_replace_retries_s3_errors(exceptions):
    # GH-1408: with if_exists="replace", the listing and the deletion of the
    # existing objects were sent without the retry policy; they retry as the
    # uploads do.
    conn = Connection(
        region_name="us-east-1",
        s3_staging_dir="s3://bucket/path/",
        aws_access_key_id="access_key",
        aws_secret_access_key="secret_key",
        retry_config=RetryConfig(exceptions=exceptions, attempt=2, multiplier=0),
        # botocore sends each attempt once.
        s3_config=Config(retries={"total_max_attempts": 1}),
    )
    # S3 answers the first request of each operation with a transient error.
    errors = {
        "ListObjects": (503, b"<Error><Code>SlowDown</Code><Message>Slow down</Message></Error>"),
        "DeleteObjects": (500, b"<Error><Code>InternalError</Code><Message>x</Message></Error>"),
    }
    answers = {
        "ListObjects": b"<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>"
        b"<Contents><Key>existing/old</Key></Contents></ListBucketResult>",
        "DeleteObjects": b"<DeleteResult><Deleted><Key>existing/old</Key></Deleted></DeleteResult>",
    }
    deleted = []

    def send(request, event_name, **kwargs):
        operation = event_name.rsplit(".", 1)[-1]
        if operation in errors:
            status, error = errors.pop(operation)
            return AWSResponse(request.url, status, {}, RawBody(error))
        if operation == "DeleteObjects":
            deleted.append(request.body)
        return AWSResponse(request.url, 200, {}, RawBody(answers[operation]))

    conn.session.events.register("before-send.s3", send)
    queries = []
    df = pd.DataFrame({"col_int": np.int32([1])})
    try:
        with (
            patch.object(conn.client, "_make_api_call", side_effect=answer_existing_table(queries)),
            patch.object(util, "to_parquet", return_value="s3://bucket/existing/new"),
        ):
            if exceptions == ["ThrottlingException"]:
                with pytest.raises(ClientError, match="Slow down"):
                    to_sql(df, "existing", conn, "s3://bucket/existing/", if_exists="replace")
            else:
                to_sql(df, "existing", conn, "s3://bucket/existing/", if_exists="replace")
    finally:
        conn.close()
    if exceptions == ["ThrottlingException"]:
        assert (deleted, queries) == ([], ["SELECT", "DROP"])
    else:
        (body,) = deleted
        assert b"<Key>existing/old</Key>" in body
        assert queries == ["SELECT", "DROP", "CREATE"]


def test_to_sql_replace_raises_delete_errors():
    # GH-1410: DeleteObjects answers with success also when it cannot delete some
    # of the objects, which remained under the location of the new table.
    conn = Connection(
        region_name="us-east-1",
        s3_staging_dir="s3://bucket/path/",
        aws_access_key_id="access_key",
        aws_secret_access_key="secret_key",
    )
    answers = {
        "ListObjects": b"<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>"
        b"<Contents><Key>existing/old-1</Key></Contents>"
        b"<Contents><Key>existing/old-2</Key></Contents></ListBucketResult>",
        "DeleteObjects": b"<DeleteResult><Deleted><Key>existing/old-1</Key></Deleted>"
        b"<Error><Key>existing/old-2</Key><Code>AccessDenied</Code>"
        b"<Message>Access Denied</Message></Error></DeleteResult>",
    }
    operations = []

    def send(request, event_name, **kwargs):
        operation = event_name.rsplit(".", 1)[-1]
        operations.append(operation)
        return AWSResponse(request.url, 200, {}, RawBody(answers[operation]))

    conn.session.events.register("before-send.s3", send)
    queries = []
    df = pd.DataFrame({"col_int": np.int32([1])})
    try:
        with (
            patch.object(conn.client, "_make_api_call", side_effect=answer_existing_table(queries)),
            patch.object(util, "to_parquet") as upload,
            pytest.raises(OperationalError) as raised,
        ):
            to_sql(df, "existing", conn, "s3://bucket/existing/", if_exists="replace")
    finally:
        conn.close()
    assert str(raised.value) == (
        "Failed to delete objects under s3://bucket/existing/: "
        "bucket/existing/old-2 (AccessDenied: Access Denied)"
    )
    # The deletion is not retried, and nothing is written.
    assert operations.count("DeleteObjects") == 1
    upload.assert_not_called()
    assert queries == ["SELECT", "DROP"]


def test_generate_ddl_quotes_names_and_literals():
    df = pd.DataFrame({"a`b": np.int64([1]), "p`k": ["x"]})
    actual = generate_ddl(
        df,
        "ta`ble",
        "s3://bucket/it's\\x/",
        "sch`ema",
        partitions=["p`k"],
        compression="snappy')",
    )
    assert actual == (
        "CREATE EXTERNAL TABLE IF NOT EXISTS `sch``ema`.`ta``ble` (\n"
        "`a``b` BIGINT\n"
        ")\n"
        "PARTITIONED BY (\n"
        "`p``k` STRING\n"
        ")\n"
        "STORED AS PARQUET\n"
        "LOCATION 's3://bucket/it\\'s\\\\x/'\n"
        "TBLPROPERTIES ('parquet.compression'='SNAPPY\\')')\n"
    )


def test_to_sql_with_partition_values_with_quotes(cursor):
    df = pd.DataFrame({"col_int": np.int64([1, 2]), "part": ["O'Brien", "a\\b  c"]})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(df, table_name, cursor._connection, location, schema=ENV.schema, partitions=["part"])
    # The rows come from the partitions' locations, with their stored values.
    cursor.execute(f"SELECT part, col_int FROM {table_name} ORDER BY col_int")
    assert cursor.fetchall() == [("O'Brien", 1), ("a\\b  c", 2)]


def test_to_sql_with_partitions(cursor):
    df = pd.DataFrame(
        {
            "col_int": np.int32(range(10)),
            "col_bigint": np.int64([12345 for _ in range(10)]),
            "col_string": ["a" for _ in range(10)],
        }
    )
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        partitions=["col_int"],
        if_exists="fail",
        compression="snappy",
    )
    cursor.execute(f"SHOW PARTITIONS {table_name}")
    assert sorted(cursor.fetchall()) == [(f"col_int={i}",) for i in range(10)]
    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
    assert cursor.fetchall() == [(10,)]


def test_to_sql_with_multiple_partitions(cursor):
    df = pd.DataFrame(
        {
            "col_int": np.int32(range(10)),
            "col_bigint": np.int64([12345 for _ in range(10)]),
            "col_string": ["a" for _ in range(5)] + ["b" for _ in range(5)],
        }
    )
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    to_sql(
        df,
        table_name,
        cursor._connection,
        location,
        schema=ENV.schema,
        partitions=["col_int", "col_string"],
        if_exists="fail",
        compression="snappy",
    )
    cursor.execute(f"SHOW PARTITIONS {table_name}")
    assert sorted(cursor.fetchall()) == [(f"col_int={i}/col_string=a",) for i in range(5)] + [
        (f"col_int={i}/col_string=b",) for i in range(5, 10)
    ]
    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
    assert cursor.fetchall() == [(10,)]


def _record_to_sql(df, name, schema, requests, rows=None, **kwargs):
    """Run ``to_sql`` against an existing table, recording what it sends.

    Args:
        df: The DataFrame to write.
        name: The table name.
        schema: The schema name.
        requests: A list that receives ``("query", query string)`` for each query,
            ``("s3", operation name)`` for each S3 request, and
            ``("upload", key prefix)`` for each Parquet upload.
        rows: A list that receives ``(key prefix, {column: values})`` for each
            Parquet upload, if given.
        **kwargs: Other arguments of ``to_sql``.
    """
    conn = placeholder_connection()

    def send(request, event_name, **_):
        requests.append(("s3", event_name.rsplit(".", 1)[-1]))
        body = b"<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>"
        return AWSResponse(request.url, 200, {}, RawBody(body + b"</ListBucketResult>"))

    conn.session.events.register("before-send.s3", send)
    answer = answer_existing_table([])

    def record(operation, parameters):
        if operation == "StartQueryExecution":
            requests.append(("query", parameters["QueryString"]))
        return answer(operation, parameters)

    def upload(df, bucket_name, prefix, *args):
        requests.append(("upload", prefix))
        if rows is not None:
            rows.append((prefix, df.to_dict("list")))

    try:
        with (
            patch.object(conn.client, "_make_api_call", side_effect=record),
            patch.object(util, "to_parquet", side_effect=upload),
        ):
            to_sql(df, name, conn, "s3://bucket/data/", schema=schema, **kwargs)
    finally:
        conn.close()


def test_to_sql_quotes_ddl():
    df = pd.DataFrame({"col": np.int64([1, 2]), "p`k": ["O'Brien", "a\n  b"]})
    requests = []
    _record_to_sql(df, "ta`ble\n  x", "sch`ema", requests, partitions=["p`k"], if_exists="replace")
    table = "`sch``ema`.`ta``ble\n  x`"
    queries = [value for kind, value in requests if kind == "query"]
    # generate_ddl() writes the CREATE statement, which its own test checks.
    assert queries.pop(2).startswith(f"CREATE EXTERNAL TABLE IF NOT EXISTS {table} (\n")
    assert queries == [
        "SELECT table_name\n"
        "FROM information_schema.tables\n"
        "WHERE table_schema = 'sch`ema'\n"
        "AND table_name = 'ta`ble\n  x'",
        f"DROP TABLE {table}",
        f"ALTER TABLE {table}\n"
        'ADD IF NOT EXISTS PARTITION (`p``k` = "O\'Brien") '
        "LOCATION 's3://bucket/data/p`k=O\\'Brien/'\n"
        "PARTITION (`p``k` = 'a\n  b') "
        "LOCATION 's3://bucket/data/p`k=a\\n  b/'",
    ]
    assert sorted(value for kind, value in requests if kind == "upload") == [
        "data/p`k=O'Brien/",
        "data/p`k=a\n  b/",
    ]


def test_to_sql_rejects_partition_value_before_requests():
    # The value that cannot be written is in the last group.
    df = pd.DataFrame({"col": np.int64([1, 2]), "p": ["a-ok", "z\\"]})
    requests = []
    with pytest.raises(ProgrammingError):
        _record_to_sql(df, "existing", "default", requests, partitions=["p"], if_exists="replace")
    # The table is not dropped, and nothing is deleted or written.
    assert requests == []


def _unknown_type(col):
    raise TypeError(f"Unknown type of {col.name}")


@pytest.mark.parametrize(
    ("df", "kwargs", "error"),
    [
        pytest.param(
            pd.DataFrame({"a": [1]}),
            {"index": True, "index_label": "a"},
            ValueError,
            id="duplicate-index-label",
        ),
        pytest.param(
            pd.DataFrame({"p": [1]}, index=pd.MultiIndex.from_tuples([(1, "x")], names=["p", "n"])),
            {"index": True},
            ValueError,
            id="index-level-named-like-column",
        ),
        pytest.param(
            pd.DataFrame({"a": [datetime(2020, 1, 1).time()]}),
            {},
            ValueError,
            id="unsupported-type",
        ),
        pytest.param(
            pd.DataFrame({"a": [1]}),
            {"type_mappings": _unknown_type},
            TypeError,
            id="type-mappings",
        ),
        pytest.param(pd.DataFrame({"a": [1]}), {"chunksize": 0}, ValueError, id="chunksize"),
    ],
)
def test_to_sql_rejects_dataframe_before_requests(df, kwargs, error):
    # GH-1605: these raised after the existing table had been dropped.
    expected = df.copy()
    requests = []
    with pytest.raises(error):
        _record_to_sql(df, "existing", "default", requests, if_exists="replace", **kwargs)
    # The table is not dropped, nothing is deleted or written, and the
    # DataFrame keeps its index and columns.
    assert requests == []
    pd.testing.assert_frame_equal(df, expected)


def test_to_sql_empty_dataframe_accepts_any_chunksize():
    requests = []
    _record_to_sql(
        pd.DataFrame({"a": np.int64([])}),
        "existing",
        "default",
        requests,
        if_exists="append",
        chunksize=0,
    )
    assert [kind for kind, _ in requests] == ["query", "query"]
    assert requests[-1][1].startswith("CREATE EXTERNAL TABLE")


def test_to_sql_with_index_keeps_dataframe():
    df = pd.DataFrame({"col": np.int64([1, 2])}, index=pd.Index([10, 20], name="orig"))
    expected = df.copy()
    requests, rows = [], []
    _record_to_sql(
        df, "existing", "default", requests, rows, if_exists="replace", index=True, index_label="i"
    )
    assert rows == [("data/", {"i": [10, 20], "col": [1, 2]})]
    queries = [value for kind, value in requests if kind == "query"]
    assert queries[-1].startswith(
        "CREATE EXTERNAL TABLE IF NOT EXISTS `default`.`existing` (\n`i` BIGINT,\n`col` BIGINT\n)"
    )
    pd.testing.assert_frame_equal(df, expected)


def test_to_sql_without_repair_table_writes_any_partition_value():
    df = pd.DataFrame({"col": np.int64([1]), "p": ["a\\"]})
    requests = []
    _record_to_sql(
        df,
        "existing",
        "default",
        requests,
        partitions=["p"],
        if_exists="append",
        repair_table=False,
    )
    assert [value for kind, value in requests if kind == "upload"] == ["data/p=a\\/"]
    queries = [value for kind, value in requests if kind == "query"]
    assert queries[-1].startswith("CREATE EXTERNAL TABLE")
    assert not [query for query in queries if query.startswith("ALTER")]


class _WestStr(str):
    def __format__(self, format_spec):
        return "west"

    def __str__(self):
        return "west"


class _EastKey:
    def __format__(self, format_spec):
        return _WestStr("east")


@pytest.mark.parametrize(
    ("values", "text"),
    [
        # The f-string text of the float32 group key, which str() writes as 0.1.
        (pd.array([0.1], dtype="Float32"), "0.10000000149011612"),
        # The text that the key's __format__ returns, formatted once.
        (pd.array([_EastKey()], dtype=object), "east"),
    ],
)
def test_to_sql_partition_value_and_prefix_share_text(values, text):
    df = pd.DataFrame({"col": np.int64([1]), "p": values})
    requests = []
    _record_to_sql(df, "existing", "default", requests, partitions=["p"], if_exists="append")
    assert ("upload", f"data/p={text}/") in requests
    assert requests[-1][1].endswith(f"(`p` = '{text}') LOCATION 's3://bucket/data/p={text}/'")


def test_to_sql_partition_column_named_like_index_level():
    # The index is named like the column but holds other values, and the
    # column holds tuples, which stay one key each.
    df = pd.DataFrame(
        {"col": np.int64([1, 2]), "p": [(1, 2), (3, 4)]}, index=pd.Index([10, 20], name="p")
    )
    requests = []
    _record_to_sql(df, "existing", "default", requests, partitions=["p"], if_exists="append")
    assert sorted(value for kind, value in requests if kind == "upload") == [
        "data/p=(1, 2)/",
        "data/p=(3, 4)/",
    ]


def test_to_sql_partitions_keep_groups_that_compare_equal():
    # pandas groups -0.0 apart from 0.0, and NaN is not a null in an Arrow array.
    # The rows are not in key order, and the index, whose labels are not
    # positions, is reset before the upload.
    values = pa.array([float("nan"), 0.0, -0.0])
    df = pd.DataFrame(
        {"col": np.int64([1, 2, 3]), "p": pd.arrays.ArrowExtensionArray(values)},
        index=pd.Index([2, 0, 1]),
    )
    requests, rows = [], []
    _record_to_sql(
        df, "existing", "default", requests, rows, partitions=["p"], if_exists="append", index=True
    )
    assert sorted(rows, key=lambda row: row[0]) == [
        ("data/p=-0.0/", {"index": [1], "col": [3]}),
        ("data/p=0.0/", {"index": [0], "col": [2]}),
        ("data/p=nan/", {"index": [2], "col": [1]}),
    ]
    (add_partitions,) = [value for _, value in requests if value.startswith("ALTER")]
    assert sorted(clause.strip() for clause in add_partitions.split("PARTITION ")[1:]) == [
        "(`p` = '-0.0') LOCATION 's3://bucket/data/p=-0.0/'",
        "(`p` = '0.0') LOCATION 's3://bucket/data/p=0.0/'",
        "(`p` = 'nan') LOCATION 's3://bucket/data/p=nan/'",
    ]


def _add_partition_statements(values, name="t"):
    df = pd.DataFrame({"col": np.int64(range(len(values))), "p": values})
    requests = []
    _record_to_sql(df, name, "default", requests, partitions=["p"], if_exists="append")
    return [value for _, value in requests if value.startswith("ALTER")]


def test_to_sql_splits_add_partitions_by_query_bytes():
    values = [f"{i:03}{'あ' * 300}" for i in range(300)]
    statements = _add_partition_statements(values)
    # One statement would be short enough in characters, but not in bytes.
    assert sum(len(statement) for statement in statements) < 262144
    assert len(statements) > 1
    header = "ALTER TABLE `default`.`t`\nADD IF NOT EXISTS "
    clauses = []
    for statement in statements:
        assert len(statement.encode()) <= 262144
        assert statement.startswith(header)
        clauses.extend(statement.removeprefix(header).split("\n"))
    # No statement has room for the first clause of the next one.
    for statement, following in pairwise(statements):
        clause = following.removeprefix(header).split("\n")[0]
        assert len(f"{statement}\n{clause}".encode()) > 262144
    assert clauses == [
        f"PARTITION (`p` = '{value}') LOCATION 's3://bucket/data/p={value}/'" for value in values
    ]


def test_to_sql_fills_add_partitions_to_query_limit():
    values = [f"{i:03}{'あ' * 300}" for i in range(100)]
    (statement,) = _add_partition_statements(values)
    # The length of the table name brings the statement to exactly the limit.
    name = "t" * (1 + 262144 - len(statement.encode()))
    (statement,) = _add_partition_statements(values, name)
    assert len(statement.encode()) == 262144
    assert len(_add_partition_statements(values, name + "t")) == 2


def test_to_sql_invalid_args(offline_connection):
    df = pd.DataFrame({"col_int": np.int32([1])})
    table_name = f"""to_sql_{str(uuid.uuid4()).replace("-", "")}"""
    location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
    # invalid if_exists
    with pytest.raises(ValueError, match="is not valid for if_exists"):
        to_sql(
            df,
            table_name,
            offline_connection,
            location,
            schema=ENV.schema,
            if_exists="foobar",
            compression="snappy",
        )
    # invalid compression
    with pytest.raises(ValueError, match="is not valid for compression"):
        to_sql(
            df,
            table_name,
            offline_connection,
            location,
            schema=ENV.schema,
            if_exists="fail",
            compression="foobar",
        )

    # invalid partition key (None)
    with pytest.raises(ValueError, match="is None, no data will be written") as exc_info:
        to_sql(
            df,
            table_name,
            offline_connection,
            location,
            schema=ENV.schema,
            if_exists="fail",
            compression="snappy",
            partitions=[None],
        )
    assert (
        str(exc_info.value)
        == "Partition key: `None` is None, no data will be written to the table."
    )
    # invalid partition key value (None)
    df_with_none = pd.DataFrame({"col_int": np.int32([1]), "partition_key": [None]})
    with pytest.raises(ValueError, match="contains None values") as exc_info:
        to_sql(
            df_with_none,
            table_name,
            offline_connection,
            location,
            schema=ENV.schema,
            if_exists="fail",
            compression="snappy",
            partitions=["partition_key"],
        )
    assert str(exc_info.value) == (
        "Partition key: `partition_key` contains None values, no data will be written to the table."
    )
