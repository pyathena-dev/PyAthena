"""Asynchronous cursor that returns Athena query results as Polars DataFrames."""

from __future__ import annotations

import logging
from concurrent.futures import Future
from multiprocessing import cpu_count
from typing import Any, ClassVar, cast

from pyathena import ProgrammingError
from pyathena.async_cursor import AsyncCursor
from pyathena.common import CursorIterator
from pyathena.model import AthenaQueryExecution
from pyathena.options import ExecuteOptions
from pyathena.polars.converter import (
    DefaultPolarsTypeConverter,
    DefaultPolarsUnloadTypeConverter,
)
from pyathena.polars.result_set import (
    AthenaPolarsResultSet,
)
from pyathena.result_fetcher import ResultFetcher
from pyathena.util import override

_logger = logging.getLogger(__name__)


class AsyncPolarsCursor(AsyncCursor):
    """Asynchronous cursor that returns results as Polars DataFrames.

    This cursor extends AsyncCursor to provide asynchronous query execution
    with results returned as Polars DataFrames using Polars' native reading
    capabilities. It does not require PyArrow for basic functionality, but can
    optionally provide Arrow Table access when PyArrow is installed.

    Features:
        - Asynchronous query execution with concurrent futures
        - Native Polars CSV and Parquet reading (no PyArrow required)
        - Memory-efficient columnar data processing
        - Support for UNLOAD operations with Parquet output
        - Optional Arrow interoperability when PyArrow is installed

    Attributes:
        arraysize: Number of rows to fetch per batch (configurable).

    Example:
        >>> from pyathena.polars.async_cursor import AsyncPolarsCursor
        >>>
        >>> cursor = connection.cursor(AsyncPolarsCursor, unload=True)
        >>> query_id, future = cursor.execute("SELECT * FROM large_table")
        >>>
        >>> # Get result when ready
        >>> result_set = future.result()
        >>> df = result_set.as_polars()
        >>>
        >>> # Optional: Convert to Arrow Table if pyarrow is installed
        >>> table = result_set.as_arrow()

    Note:
        Requires polars to be installed. PyArrow is optional and only needed
        for as_arrow() functionality and for ``result_fetcher="GetQueryResultStream"``.
        UNLOAD operations generate Parquet files
        in S3 for optimal performance.
    """

    _result_fetchers: ClassVar[frozenset[ResultFetcher]] = AthenaPolarsResultSet._result_fetchers

    def __init__(
        self,
        *,
        s3_staging_dir: str | None = None,
        schema_name: str | None = None,
        catalog_name: str | None = None,
        work_group: str | None = None,
        poll_interval: float = 1,
        encryption_option: str | None = None,
        kms_key: str | None = None,
        kill_on_interrupt: bool = True,
        max_workers: int = (cpu_count() or 1) * 5,
        arraysize: int = CursorIterator.DEFAULT_FETCH_SIZE,
        unload: bool = False,
        result_reuse_enable: bool = False,
        result_reuse_minutes: int = CursorIterator.DEFAULT_RESULT_REUSE_MINUTES,
        block_size: int | None = None,
        cache_type: str | None = None,
        chunksize: int | None = None,
        s3_max_workers: int | None = None,
        **kwargs,
    ) -> None:
        """Initialize an AsyncPolarsCursor.

        Args:
            s3_staging_dir: S3 location for query results.
            schema_name: Default schema name.
            catalog_name: Default catalog name.
            work_group: Athena workgroup name.
            poll_interval: Query status polling interval in seconds.
            encryption_option: S3 encryption option (SSE_S3, SSE_KMS, CSE_KMS).
            kms_key: KMS key ARN for encryption.
            kill_on_interrupt: Cancel running query on keyboard interrupt.
            max_workers: Size of the cursor thread pool for waiting and collecting results.
            arraysize: Number of rows to fetch per batch.
            unload: Enable UNLOAD for high-performance Parquet output.
            result_reuse_enable: Enable Athena query result reuse.
            result_reuse_minutes: Minutes to reuse cached results.
            block_size: S3 read block size.
            cache_type: The default fsspec cache type of the S3 filesystem that reads the results,
                such as ``"none"``, ``"bytes"``, ``"readahead"``, ``"blockcache"``, or
                ``"background"``; see ``S3FileSystem``. Without ``cache_type``, PyAthena's
                filesystem reads a Parquet file of a chunked UNLOAD result that is larger than
                32 MiB without a cache.
            chunksize: Number of rows per chunk for memory-efficient processing.
                      If specified, data is loaded lazily in chunks for all data
                      access methods including fetchone(), fetchmany(), and iter_chunks().
            s3_max_workers: The size of the request pool of the S3 filesystem
                that reads the result files. If None, the
                ``max_pool_connections`` of the connection's S3 client (10
                unless set with ``s3_config``).
            **kwargs: Additional connection parameters.

        Example:
            >>> cursor = connection.cursor(AsyncPolarsCursor, unload=True)
            >>> # With chunked processing
            >>> cursor = connection.cursor(AsyncPolarsCursor, chunksize=50000)
        """
        super().__init__(
            s3_staging_dir=s3_staging_dir,
            schema_name=schema_name,
            catalog_name=catalog_name,
            work_group=work_group,
            poll_interval=poll_interval,
            encryption_option=encryption_option,
            kms_key=kms_key,
            kill_on_interrupt=kill_on_interrupt,
            max_workers=max_workers,
            arraysize=arraysize,
            result_reuse_enable=result_reuse_enable,
            result_reuse_minutes=result_reuse_minutes,
            **kwargs,
        )
        self._result_set_class: type[AthenaPolarsResultSet] = AthenaPolarsResultSet
        self._s3_max_workers = s3_max_workers
        self._unload = unload
        self._block_size = block_size
        self._cache_type = cache_type
        self._chunksize = chunksize

    @staticmethod
    @override
    def get_default_converter(
        unload: bool = False,
    ) -> DefaultPolarsTypeConverter | DefaultPolarsUnloadTypeConverter | Any:
        """Get the default type converter for Polars results.

        Args:
            unload: If True, returns converter for UNLOAD (Parquet) results.

        Returns:
            Type converter appropriate for the result format.
        """
        if unload:
            return DefaultPolarsUnloadTypeConverter()
        return DefaultPolarsTypeConverter()

    @property  # type: ignore[explicit-override]  # python/mypy#15900
    @override
    def arraysize(self) -> int:
        """Get the number of rows to fetch per batch."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        """Set the number of rows to fetch per batch.

        Args:
            value: Number of rows to fetch. Must be positive.

        Raises:
            ProgrammingError: If value is not positive.
        """
        if value <= 0:
            raise ProgrammingError("arraysize must be a positive integer value.")
        self._arraysize = value

    @override
    def _metadata_reader_arguments(
        self,
        query_execution: AthenaQueryExecution,
        unload_location: str | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Get the arguments that create the Polars metadata reader of a query's result set.

        Args:
            query_execution: The query execution in a terminal state.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()``, from which the reader options are
                taken; they are read options.

        Returns:
            The keyword arguments for ``AthenaPolarsResultSetMetadataReader``.
        """
        if kwargs is None:
            kwargs = {}
        return dict(
            **super()._metadata_reader_arguments(query_execution),
            unload=self._unload,
            unload_location=unload_location,
            **kwargs,
        )

    @override
    def _result_set_arguments(
        self,
        query_execution: AthenaQueryExecution,
        options: ExecuteOptions,
        unload_location: str | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Get the arguments that create the Polars result set of a query.

        They are the metadata reader arguments and the options of the rows.

        Args:
            query_execution: The query execution in a terminal state.
            options: The execution options of the query.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()`` for the result set and Polars.

        Returns:
            The keyword arguments for ``AthenaPolarsResultSet``.
        """
        if kwargs is None:
            kwargs = {}
        # Taken first, so that the metadata reader does not get them as read options.
        rows = {
            "block_size": kwargs.pop("block_size", self._block_size),
            "cache_type": kwargs.pop("cache_type", self._cache_type),
            "max_workers": kwargs.pop("s3_max_workers", self._s3_max_workers),
            "chunksize": kwargs.pop("chunksize", self._chunksize),
        }
        return dict(
            **self._metadata_reader_arguments(query_execution, unload_location, kwargs),
            converter=self._converter,
            arraysize=self._arraysize,
            result_set_type_hints=options.result_set_type_hints,
            **self._result_fetcher_arguments(options, self._result_set_class),
            **rows,
        )

    @override
    def _collect_result_set(
        self,
        query_id: str,
        options: ExecuteOptions,
        unload_location: str | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> AthenaPolarsResultSet:
        """Wait for the query, then create its Polars result set.

        Args:
            query_id: The Athena query execution ID.
            options: The execution options of the query.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()`` for the result set and Polars.

        Returns:
            The result set.

        Raises:
            ProgrammingError: If the cursor closes before the query finishes.
            OperationalError: If a status request or reading the result fails.
        """
        query_execution = cast(AthenaQueryExecution, self._poll(query_id))
        return self._result_set_class(
            **self._result_set_arguments(query_execution, options, unload_location, kwargs)
        )

    @override
    def execute(
        self,
        operation: str,
        parameters: dict[str, Any] | list[str] | None = None,
        *,
        work_group: str | None = None,
        s3_staging_dir: str | None = None,
        cache_size: int | None = None,
        cache_expiration_time: int | None = None,
        result_reuse_enable: bool | None = None,
        result_reuse_minutes: int | None = None,
        paramstyle: str | None = None,
        result_set_type_hints: dict[str | int, str] | None = None,
        result_fetcher: ResultFetcher | None = None,
        options: ExecuteOptions | None = None,
        **kwargs,
    ) -> tuple[str, Future[AthenaPolarsResultSet | Any]]:
        """Execute a SQL query asynchronously and return results as Polars DataFrames.

        Executes the SQL query on Amazon Athena asynchronously and returns the
        query ID with a future that resolves to a result set for Polars
        DataFrame output.

        Args:
            operation: SQL query string to execute.
            parameters: Query parameters for parameterized queries.
            work_group: Athena workgroup to use for this query.
            s3_staging_dir: S3 location for query results.
            cache_size: Number of queries to check for result caching.
            cache_expiration_time: Cache expiration time in seconds.
            result_reuse_enable: Enable Athena result reuse for this query.
            result_reuse_minutes: Minutes to reuse cached results.
            paramstyle: Parameter style ('qmark' or 'pyformat').
            result_set_type_hints: Athena type signatures for complex-type columns,
                keyed by column name (case-insensitive) or zero-based column index.
            result_fetcher: Where to read the rows from: ``"auto"``,
                ``"GetQueryResults"``, ``"GetQueryResultStream"``, or ``"S3"`` (see
                :mod:`pyathena.result_fetcher`); the cursor's setting if None.
            options: Shared execution options as an
                :class:`~pyathena.options.ExecuteOptions` instance. Individual
                keyword arguments take precedence over ``options`` fields.
            **kwargs: Additional execution parameters passed to Polars read functions.
                ``block_size``, ``cache_type``, ``s3_max_workers``, and ``chunksize``
                override the cursor's values for this query.
                Read function arguments replace the ones the result set chooses, such as
                ``separator``, ``has_header``, ``schema_overrides``, and ``storage_options``
                (see :class:`~pyathena.polars.result_set.AthenaPolarsResultSet`).

        Returns:
            Tuple of (query_id, future) where future resolves to AthenaPolarsResultSet.

        Raises:
            ProgrammingError: If the cursor is closed, if the unload option is
                used without ``s3_staging_dir``, or if a query is converted to
                UNLOAD and its destination contains a single quote, as it does
                when ``s3_staging_dir`` contains one.

        Example:
            >>> query_id, future = cursor.execute("SELECT * FROM sales")
            >>> result_set = future.result()
            >>> df = result_set.as_polars()  # Returns Polars DataFrame
        """
        self._ensure_open()
        options = ExecuteOptions.resolve(
            options,
            work_group=work_group,
            s3_staging_dir=s3_staging_dir,
            cache_size=cache_size,
            cache_expiration_time=cache_expiration_time,
            result_reuse_enable=result_reuse_enable,
            result_reuse_minutes=result_reuse_minutes,
            paramstyle=paramstyle,
            result_set_type_hints=result_set_type_hints,
            result_fetcher=result_fetcher,
        )
        engine = self._resolve_query_engine(operation, options)
        query, execution_parameters, unload_location = self._prepare_unload(
            operation, parameters, options, engine
        )
        query_id = self._execute_query(query, execution_parameters, options=options, engine=engine)
        return (
            query_id,
            self._submit_result_set(
                self._collect_result_set,
                query_id,
                options,
                unload_location,
                kwargs,
            ),
        )
