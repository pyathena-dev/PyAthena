# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib

import pytest

from pyathena.aio.connection import AioConnection
from tests import ENV


async def _aio_connect(schema_name="default", **kwargs):
    from pyathena import aio_connect

    if "work_group" not in kwargs:
        kwargs["work_group"] = ENV.default_work_group
    return await aio_connect(schema_name=schema_name, **kwargs)


@contextlib.asynccontextmanager
async def _cursor(cursor_class, request):
    """Open a cursor of ``cursor_class`` on a connection to ``ENV.schema``.

    Args:
        cursor_class: The cursor class.
        request: The fixture request, whose ``param`` holds connection options.

    Yields:
        The cursor, closed together with its connection on exit.
    """
    if not hasattr(request, "param"):
        request.param = {}
    conn = await _aio_connect(schema_name=ENV.schema, cursor_class=cursor_class, **request.param)
    try:
        async with conn.cursor() as cursor:
            yield cursor
    finally:
        conn.close()


@pytest.fixture
def offline_connection_class():
    """Return ``AioConnection``, the class of ``offline_connection`` in the aio tests.

    Returns:
        The connection class.
    """
    return AioConnection


@pytest.fixture
async def aio_cursor(request, aws_test_schema):
    from pyathena.aio.cursor import AioCursor

    async with _cursor(AioCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_dict_cursor(request, aws_test_schema):
    from pyathena.aio.cursor import AioDictCursor

    async with _cursor(AioDictCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_pandas_cursor(request, aws_test_schema):
    from pyathena.aio.pandas.cursor import AioPandasCursor

    async with _cursor(AioPandasCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_arrow_cursor(request, aws_test_schema):
    from pyathena.aio.arrow.cursor import AioArrowCursor

    async with _cursor(AioArrowCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_polars_cursor(request, aws_test_schema):
    from pyathena.aio.polars.cursor import AioPolarsCursor

    async with _cursor(AioPolarsCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_s3fs_cursor(request, aws_test_schema):
    from pyathena.aio.s3fs.cursor import AioS3FSCursor

    async with _cursor(AioS3FSCursor, request) as cursor:
        yield cursor


@pytest.fixture
async def aio_spark_cursor(request, aws_test_schema):
    from pyathena.aio.spark.cursor import AioSparkCursor

    if not hasattr(request, "param"):
        request.param = {}
    conn = await _aio_connect(
        schema_name=ENV.schema,
        cursor_class=AioSparkCursor,
        work_group=ENV.spark_work_group,
        **request.param,
    )
    cursor = await AioSparkCursor.create(conn)
    try:
        yield cursor
    finally:
        await cursor.close()
