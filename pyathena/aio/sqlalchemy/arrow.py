# Copyright 2017 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Async SQLAlchemy dialect for Athena that uses ``AioArrowCursor``."""

from typing import TYPE_CHECKING

from pyathena.aio.sqlalchemy.base import AthenaAioDialect
from pyathena.util import override, strtobool

if TYPE_CHECKING:
    from types import ModuleType


class AthenaAioArrowDialect(AthenaAioDialect):
    """Async SQLAlchemy dialect for Amazon Athena with Apache Arrow result format.

    This dialect uses ``AioArrowCursor`` for native asyncio query execution
    with Apache Arrow Table results.

    Connection URL Format:
        ``awsathena+aioarrow://{access_key}:{secret_key}@athena.{region}.amazonaws.com/{schema}``

    Query Parameters:
        In addition to the base dialect parameters:
        - unload: If "true", use UNLOAD for Parquet output

    Example:
        >>> from sqlalchemy.ext.asyncio import create_async_engine
        >>> engine = create_async_engine(
        ...     "awsathena+aioarrow://:@athena.us-west-2.amazonaws.com/default"
        ...     "?s3_staging_dir=s3://my-bucket/athena-results/"
        ...     "&unload=true"
        ... )

    See Also:
        :class:`~pyathena.aio.arrow.cursor.AioArrowCursor`: The underlying async cursor.
        :class:`~pyathena.aio.sqlalchemy.base.AthenaAioDialect`: Base async dialect.
    """

    driver = "aioarrow"
    supports_statement_cache = True

    @override
    def create_connect_args(self, url):
        from pyathena.aio.arrow.cursor import AioArrowCursor

        opts = super()._create_connect_args(url)
        opts.update({"cursor_class": AioArrowCursor})
        cursor_kwargs = {}
        if "unload" in opts:
            cursor_kwargs.update({"unload": strtobool(opts.pop("unload"))})
        if cursor_kwargs:
            opts.update({"cursor_kwargs": cursor_kwargs})
        # The options of the engine's first connection, once it has connected,
        # are kept (see AthenaDialect.initialize()).
        if not self._connected:
            self._connect_options = opts
        return [[], opts]

    @classmethod
    @override
    def import_dbapi(cls) -> "ModuleType":
        return super().import_dbapi()
