import contextlib
import functools
import os
import uuid
from unittest.mock import patch

import boto3
import fsspec.config
import pytest
import sqlalchemy
from botocore.client import BaseClient
from sqlalchemy.ext.asyncio import create_async_engine as _create_async_engine

from pyathena.connection import Connection
from pyathena.spark.common import SparkBaseCursor
from tests import ASYNC_SQLALCHEMY_CONNECTION_STRING, ENV, SQLALCHEMY_CONNECTION_STRING
from tests.pyathena.tables import TABLES, VIEWS, spark_group_by_csv
from tests.pyathena.util import placeholder_connection, read_query


def pytest_configure(config):
    """Register the ``aws`` mark.

    Args:
        config: The pytest config.
    """
    config.addinivalue_line(
        "markers",
        "aws: the test uses AWS through the aws_test_schema fixture "
        "(added from the fixtures that the test requests)",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items):
    """Mark the tests that use AWS, before ``-m`` selects tests by mark.

    Args:
        items: The collected tests.
    """
    for item in items:
        if "aws_test_schema" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.aws)


# The outcome of aws_test_schema's setup in this session: None after a
# success, or the error. The fixture can be called again in a session, because
# pytest forgets a session fixture's result when it tears the fixture down with
# the last test, and pytest-rerunfailures forgets a failed result before a
# rerun; the fixture then neither sets up again nor tries a failed setup again.
_SETUP_ERROR = pytest.StashKey[Exception | None]()
# The removals of the resources that the setup created, run when the session
# finishes rather than as the fixture's teardown: that teardown is part of the
# last test's teardown, where pytest-rerunfailures can rerun the test on a
# removal failure that matches its rerun filters.
_SESSION_CLEANUP = pytest.StashKey[contextlib.ExitStack]()


@pytest.hookimpl(wrapper=True, trylast=True)
def pytest_sessionfinish(session):
    """Remove the resources that ``aws_test_schema`` created in this session.

    They are removed after the hook's ordinary implementations, including
    pytest's teardown of the fixtures that a stopped session left, such as
    ``empty_table``, which drop their tables in the schema, and even if one of
    them fails. As the innermost wrapper, the removals finish before a
    pytest-xdist worker reports to the controller that it has finished.

    Args:
        session: The pytest session.

    Yields:
        Control to the other implementations of the hook.
    """
    with session.stash.get(_SESSION_CLEANUP, contextlib.ExitStack()):
        return (yield)


@pytest.fixture(scope="session")
def aws_test_schema(request):
    """Create the test schema, its tables, their data, and the S3 Tables namespace.

    Each process that runs a test using AWS creates its own, named ``ENV.schema``;
    with pytest-xdist, that is each worker that gets such a test. The resources
    are removed when the session finishes, and those already created are
    removed at once when a later step fails; each removal runs even if an
    earlier one fails. The setup runs at most once in a session, and a failed
    setup is not tried again.

    Args:
        request: The fixture request.

    Returns:
        The schema name.

    Raises:
        RuntimeError: If the setup failed before in this session.
    """
    stash = request.session.stash
    if _SETUP_ERROR in stash:
        if (error := stash[_SETUP_ERROR]) is not None:
            raise RuntimeError("The AWS test session setup failed.") from error
        return ENV.schema
    with contextlib.ExitStack() as cleanup:
        try:
            _create_s3tables_namespace()
            cleanup.callback(_delete_s3tables_namespace)
            cleanup.callback(_delete_data)
            _upload_data()
            cleanup.callback(_drop_database)
            with contextlib.closing(connect()) as conn, conn.cursor() as cursor:
                _create_database(cursor)
                _create_tables(cursor)
        except Exception as e:
            stash[_SETUP_ERROR] = e
            raise
        stash[_SESSION_CLEANUP] = cleanup.pop_all()
    stash[_SETUP_ERROR] = None
    return ENV.schema


@functools.cache
def _s3tables():
    """Return an S3 Tables client and the ARN of ``ENV.s3tables_catalog``'s table bucket.

    The ARN uses the client's region, so the two always agree.

    Returns:
        The client and the table bucket's ARN.

    Raises:
        ValueError: If ``AWS_ATHENA_S3_TABLES_CATALOG`` is not
            ``s3tablescatalog/<table-bucket>``.
    """
    prefix, _, bucket = ENV.s3tables_catalog.partition("/")
    if prefix != "s3tablescatalog" or not bucket:
        raise ValueError(
            "AWS_ATHENA_S3_TABLES_CATALOG must be s3tablescatalog/<table-bucket>, "
            f"not {ENV.s3tables_catalog!r}."
        )
    client = boto3.client("s3tables")
    account = boto3.client("sts").get_caller_identity()["Account"]
    region = client.meta.region_name
    return client, f"arn:aws:s3tables:{region}:{account}:bucket/{bucket}"


def _create_s3tables_namespace():
    """Create this process's S3 Tables namespace when S3 Tables are configured."""
    if not ENV.s3tables_catalog:
        return
    client, arn = _s3tables()
    client.create_namespace(tableBucketARN=arn, namespace=[ENV.s3tables_namespace])


def _delete_s3tables_namespace():
    """Delete this process's S3 Tables namespace and any table left in it."""
    if not ENV.s3tables_catalog:
        return
    client, arn = _s3tables()
    tables = [
        table["name"]
        for page in client.get_paginator("list_tables").paginate(
            tableBucketARN=arn, namespace=ENV.s3tables_namespace
        )
        for table in page["tables"]
    ]
    for table in tables:
        client.delete_table(tableBucketARN=arn, namespace=ENV.s3tables_namespace, name=table)
    client.delete_namespace(tableBucketARN=arn, namespace=ENV.s3tables_namespace)


@functools.cache
def _data_objects():
    """Return the S3 objects the session uploads: the table data files and test files.

    Returns:
        A dict from S3 key to object content.
    """
    prefix = f"{ENV.s3_staging_key}{ENV.schema}"
    objects = {
        ENV.s3_filesystem_test_file_key: b"0123456789",
        f"{prefix}/spark_group_by/spark_group_by.csv": spark_group_by_csv(),
    }
    for table in TABLES:
        if data_file := table.data_file():
            name, content = data_file
            objects[f"{prefix}/{table.name}/{name}"] = content
    return objects


def _upload_data():
    """Upload the objects from ``_data_objects``."""
    client = boto3.client("s3")
    for key, content in _data_objects().items():
        client.put_object(Bucket=ENV.s3_staging_bucket, Key=key, Body=content)


def _delete_data():
    """Delete the objects from ``_data_objects``."""
    client = boto3.client("s3")
    for key in _data_objects():
        client.delete_object(Bucket=ENV.s3_staging_bucket, Key=key)


def _create_database(cursor):
    for q in read_query("create_database.sql.jinja2", schema=ENV.schema):
        cursor.execute(q)


def _drop_database():
    """Drop the test schema and its tables with a connection of its own."""
    with contextlib.closing(connect()) as conn, conn.cursor() as cursor:
        for q in read_query("drop_database.sql.jinja2", schema=ENV.schema):
            cursor.execute(q)


def _create_tables(cursor):
    """Create the tables and views from ``tests.pyathena.tables``.

    Args:
        cursor: The cursor to run the statements with.
    """
    for table in TABLES:
        location = f"{ENV.s3_staging_dir}{ENV.schema}/{table.name}/"
        cursor.execute(table.create_statement(ENV.schema, location))
    for view in VIEWS:
        cursor.execute(view.create_statement(ENV.schema))


def connect(schema_name="default", **kwargs):
    from pyathena import connect

    if "work_group" not in kwargs:
        kwargs["work_group"] = ENV.default_work_group
    return connect(schema_name=schema_name, **kwargs)


def create_engine(**kwargs):
    driver = kwargs.pop("driver", "rest")
    conn_str = SQLALCHEMY_CONNECTION_STRING.replace("+rest", f"+{driver}")
    for arg in [
        "bucket_count",
        "catalog_name",
        "cluster",
        "compression",
        "duration_seconds",
        "file_format",
        "glue_metadata_fallback",
        "kill_on_interrupt",
        "partition",
        "poll_interval",
        "result_reuse_enable",
        "result_reuse_minutes",
        "row_format",
        "serdeproperties",
        "tblproperties",
        "unload",
        "verify",
    ]:
        if arg in kwargs:
            conn_str += f"&{arg}={{{arg}}}"
    return sqlalchemy.engine.create_engine(
        conn_str.format(
            region_name=ENV.region_name,
            schema_name=ENV.schema,
            s3_staging_dir=ENV.s3_staging_dir,
            location=ENV.s3_staging_dir,
            **kwargs,
        )
    )


def create_async_engine(**kwargs):
    driver = kwargs.pop("driver", "aiorest")
    conn_str = ASYNC_SQLALCHEMY_CONNECTION_STRING.replace("+aiorest", f"+{driver}")
    if "unload" in kwargs:
        conn_str += "&unload={unload}"
    return _create_async_engine(
        conn_str.format(
            region_name=ENV.region_name,
            schema_name=ENV.schema,
            s3_staging_dir=ENV.s3_staging_dir,
            location=ENV.s3_staging_dir,
            **kwargs,
        )
    )


def _cursor(cursor_class, request):
    if not hasattr(request, "param"):
        request.param = {}
    with (
        contextlib.closing(
            connect(schema_name=ENV.schema, cursor_class=cursor_class, **request.param)
        ) as conn,
        conn.cursor() as cursor,
    ):
        yield cursor


@pytest.fixture
def cursor(request, aws_test_schema):
    from pyathena.cursor import Cursor

    yield from _cursor(Cursor, request)


@pytest.fixture
def executemany_table(cursor):
    """Isolate mutable DML data for each test and remove it on teardown.

    Groups 1, 2, and 99 match two, one, and zero rows respectively.
    Use a separate cursor so setup and teardown do not change the cursor under test.
    """
    table_name = f"executemany_{uuid.uuid4().hex}"
    table = f"{ENV.schema}.{table_name}"
    with cursor.connection.cursor() as table_cursor:
        try:
            table_cursor.execute(
                f"""
                CREATE TABLE {table} (id INT, group_id INT, value INT)
                LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
                TBLPROPERTIES ('table_type'='ICEBERG')
                """
            )
            table_cursor.execute(f"INSERT INTO {table} VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30)")
            yield table
        finally:
            table_cursor.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture
def empty_table(aws_test_schema):
    """Create an empty ``(a INT, b STRING)`` text table for one test and drop it on teardown.

    The table has its own connection, so a test with any cursor type, including
    the aio cursors, can write to it.

    Yields:
        The table name qualified with ``ENV.schema``.
    """
    table_name = f"empty_{uuid.uuid4().hex}"
    table = f"{ENV.schema}.{table_name}"
    with contextlib.closing(connect(schema_name=ENV.schema)) as conn, conn.cursor() as cursor:
        try:
            cursor.execute(
                f"""
                CREATE EXTERNAL TABLE {table} (a INT, b STRING)
                ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' LINES TERMINATED BY '\\n'
                STORED AS TEXTFILE
                LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table_name}/'
                """
            )
            yield table
        finally:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture
def offline_connection_class():
    """Return the class of ``offline_connection``, which a conftest can override.

    Returns:
        The connection class.
    """
    return Connection


@pytest.fixture
def offline_connection(request, offline_connection_class, offline_aws_config):
    """Yield a connection whose Athena client fails the test if it is called.

    The connection has placeholder settings and credentials, under
    ``offline_aws_config``, and an indirect parameter gives more connection
    arguments. A Spark cursor reports a started session without calling AWS.
    The Glue and S3 clients are not patched; their requests go to the endpoint
    that ``offline_aws_config`` sets.

    Args:
        request: The fixture request, whose ``param`` holds connection arguments.
        offline_connection_class: The connection class.
        offline_aws_config: Replaces the AWS settings of the environment.

    Yields:
        The connection, closed on teardown.
    """
    conn = placeholder_connection(offline_connection_class, **getattr(request, "param", {}))
    try:
        with (
            patch.object(
                conn.client, "_make_api_call", side_effect=AssertionError("unexpected AWS request")
            ) as aws_request,
            patch.object(SparkBaseCursor, "_start_session", return_value="session"),
        ):
            yield conn
        aws_request.assert_not_called()
    finally:
        conn.close()


@pytest.fixture
def dict_cursor(request, aws_test_schema):
    from pyathena.cursor import DictCursor

    yield from _cursor(DictCursor, request)


@pytest.fixture
def async_cursor(request, aws_test_schema):
    from pyathena.async_cursor import AsyncCursor

    yield from _cursor(AsyncCursor, request)


@pytest.fixture
def async_dict_cursor(request, aws_test_schema):
    from pyathena.async_cursor import AsyncDictCursor

    yield from _cursor(AsyncDictCursor, request)


@pytest.fixture
def pandas_cursor(request, aws_test_schema):
    from pyathena.pandas.cursor import PandasCursor

    yield from _cursor(PandasCursor, request)


@pytest.fixture
def async_pandas_cursor(request, aws_test_schema):
    from pyathena.pandas.async_cursor import AsyncPandasCursor

    yield from _cursor(AsyncPandasCursor, request)


@pytest.fixture
def arrow_cursor(request, aws_test_schema):
    from pyathena.arrow.cursor import ArrowCursor

    yield from _cursor(ArrowCursor, request)


@pytest.fixture
def async_arrow_cursor(request, aws_test_schema):
    from pyathena.arrow.async_cursor import AsyncArrowCursor

    yield from _cursor(AsyncArrowCursor, request)


@pytest.fixture
def s3fs_cursor(request, aws_test_schema):
    from pyathena.s3fs.cursor import S3FSCursor

    yield from _cursor(S3FSCursor, request)


@pytest.fixture
def async_s3fs_cursor(request, aws_test_schema):
    from pyathena.s3fs.async_cursor import AsyncS3FSCursor

    yield from _cursor(AsyncS3FSCursor, request)


@pytest.fixture
def polars_cursor(request, aws_test_schema):
    from pyathena.polars.cursor import PolarsCursor

    yield from _cursor(PolarsCursor, request)


@pytest.fixture
def async_polars_cursor(request, aws_test_schema):
    from pyathena.polars.async_cursor import AsyncPolarsCursor

    yield from _cursor(AsyncPolarsCursor, request)


@pytest.fixture
def spark_cursor(request, aws_test_schema):
    from pyathena.spark.cursor import SparkCursor

    if not hasattr(request, "param"):
        request.param = {}
    request.param.update({"work_group": ENV.spark_work_group})
    yield from _cursor(SparkCursor, request)


@pytest.fixture
def async_spark_cursor(request, aws_test_schema):
    from pyathena.spark.async_cursor import AsyncSparkCursor

    if not hasattr(request, "param"):
        request.param = {}
    request.param.update({"work_group": ENV.spark_work_group})
    yield from _cursor(AsyncSparkCursor, request)


@pytest.fixture
def engine(request, aws_test_schema):
    if not hasattr(request, "param"):
        request.param = {}
    engine_ = create_engine(**request.param)
    try:
        with contextlib.closing(engine_.connect()) as conn:
            yield engine_, conn
    finally:
        engine_.dispose()


@pytest.fixture
def offline_engine(request, offline_aws_config):
    """Yield an engine with placeholder credentials and a connection of it.

    The URL gives the ``s3_staging_dir`` and ``location`` options, as
    ``create_engine()`` does, and an indirect parameter gives more URL query
    options, under ``offline_aws_config``. The test fails if any botocore client
    is called meanwhile.

    Args:
        request: The fixture request, whose ``param`` holds more URL query options.
        offline_aws_config: Replaces the AWS settings of the environment.

    Yields:
        The engine and the connection.
    """
    url = sqlalchemy.engine.URL.create(
        "awsathena+rest",
        username="access_key",
        password="secret_key",
        host="athena.us-east-1.amazonaws.com",
        port=443,
        database="default",
        query={
            "s3_staging_dir": "s3://bucket/path/",
            "location": "s3://bucket/path/",
            **getattr(request, "param", {}),
        },
    )
    engine_ = sqlalchemy.engine.create_engine(url)
    with patch.object(
        BaseClient, "_make_api_call", side_effect=AssertionError("unexpected AWS request")
    ) as aws_request:
        try:
            with engine_.connect() as conn:
                yield engine_, conn
        finally:
            engine_.dispose()
    aws_request.assert_not_called()


@pytest.fixture
async def async_engine(request, aws_test_schema):
    if not hasattr(request, "param"):
        request.param = {}
    engine_ = create_async_engine(**request.param)
    try:
        async with engine_.connect() as conn:
            yield engine_, conn
    finally:
        await engine_.dispose()


@pytest.fixture
def isolated_aws_config(monkeypatch, tmp_path):
    """Hide the AWS environment variables and config files of the environment.

    A test that builds clients with this fixture gets the settings it passes,
    not those of the developer or of the offline test target. The legacy boto
    configuration file and the fsspec configuration loaded at import are
    hidden too, and the EC2 instance metadata service stays disabled, so a
    client built without credentials does not find any.

    Args:
        monkeypatch: The pytest monkeypatch fixture.
        tmp_path: The pytest temporary directory, holding no config files.
    """
    for key in list(os.environ):
        if key.startswith("AWS_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("BOTO_CONFIG", str(tmp_path / "boto"))
    monkeypatch.setattr(fsspec.config, "conf", {})
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture
def offline_aws_config(isolated_aws_config, monkeypatch):
    """Hide the AWS settings of the environment and send boto3 requests elsewhere.

    As in the offline test target, ``AWS_ENDPOINT_URL`` is
    ``https://offline.invalid``, whose name does not resolve (RFC 6761), so
    that a request that a boto3 client that uses ``AWS_ENDPOINT_URL`` sends by
    accident fails without reaching AWS, and ``AWS_MAX_ATTEMPTS`` is 1 for the
    clients without their own retry setting.
    The ``S3FileSystem`` that PyAthena creates for PyArrow does not read
    ``AWS_ENDPOINT_URL``; the placeholder credentials of the offline fixtures
    get its requests rejected.

    Args:
        isolated_aws_config: Hides the AWS settings of the environment.
        monkeypatch: The pytest monkeypatch fixture.
    """
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://offline.invalid")
    monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")


@pytest.fixture
def formatter():
    from pyathena.formatter import DefaultParameterFormatter

    return DefaultParameterFormatter()
