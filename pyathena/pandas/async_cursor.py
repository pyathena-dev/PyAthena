"""Asynchronous cursor that returns Athena query results as pandas DataFrames."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from concurrent.futures import Future
from multiprocessing import cpu_count
from typing import Any, ClassVar, cast

from pyathena import ProgrammingError
from pyathena.async_cursor import AsyncCursor
from pyathena.common import CursorIterator
from pyathena.model import AthenaQueryExecution
from pyathena.options import ExecuteOptions
from pyathena.pandas.converter import (
    DefaultPandasTypeConverter,
    DefaultPandasUnloadTypeConverter,
)
from pyathena.pandas.result_set import (
    AthenaPandasResultSet,
)
from pyathena.result_fetcher import ResultFetcher
from pyathena.util import override

_logger = logging.getLogger(__name__)


class AsyncPandasCursor(AsyncCursor):
    """Asynchronous cursor that returns results as pandas DataFrames.

    This cursor extends AsyncCursor to provide asynchronous query execution
    with results returned as pandas DataFrames. It's designed for data analysis
    workflows where pandas integration is required and non-blocking query
    execution is beneficial.

    Features:
        - Asynchronous query execution with concurrent futures
        - Direct pandas DataFrame results for data analysis
        - Configurable CSV and Parquet engines for optimal performance
        - Support for chunked processing of large datasets
        - UNLOAD operations for improved performance with large results
        - Memory optimization through configurable chunking

    Attributes:
        arraysize: Default number of rows that fetchmany() returns on the result
            sets this cursor creates.

    Example:
        >>> from pyathena.pandas.async_cursor import AsyncPandasCursor
        >>>
        >>> cursor = connection.cursor(AsyncPandasCursor, chunksize=10000)
        >>> query_id, future = cursor.execute("SELECT * FROM large_table")
        >>>
        >>> # Get result when ready
        >>> result_set = future.result()
        >>> df = result_set.as_pandas()
        >>>
        >>> # Or iterate through chunks for large datasets
        >>> for chunk_df in result_set.iter_chunks():
        ...     process_chunk(chunk_df)

    Note:
        Requires pandas to be installed. For large datasets, consider
        using chunksize or UNLOAD operations for better memory efficiency.
    """

    _result_fetchers: ClassVar[frozenset[ResultFetcher]] = AthenaPandasResultSet._result_fetchers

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
        engine: str = "auto",
        chunksize: int | None = None,
        result_reuse_enable: bool = False,
        result_reuse_minutes: int = CursorIterator.DEFAULT_RESULT_REUSE_MINUTES,
        block_size: int | None = None,
        cache_type: str | None = None,
        auto_optimize_chunksize: bool = False,
        s3_max_workers: int | None = None,
        **kwargs,
    ) -> None:
        """Initialize an AsyncPandasCursor.

        Args:
            s3_staging_dir: S3 location for query results.
            schema_name: Default schema name.
            catalog_name: Default catalog name.
            work_group: Athena workgroup name.
            poll_interval: Query status polling interval in seconds.
            encryption_option: S3 encryption option for query results.
            kms_key: KMS key for encrypting query results.
            kill_on_interrupt: Cancel a query whose start in ``execute()`` is interrupted by
                ``KeyboardInterrupt``. Waiting runs on worker threads, which do not
                receive the interrupt.
            max_workers: Size of the cursor thread pool for waiting and collecting results.
            arraysize: Number of rows to fetch per batch. Must be a positive integer.
            unload: Whether to wrap queries in ``UNLOAD`` and read the Parquet output.
            engine: Parsing engine (``auto``, ``c``, ``python``, or ``pyarrow``).
            chunksize: Number of rows per DataFrame chunk when reading CSV results.
                If set, it takes precedence over ``auto_optimize_chunksize``.
            result_reuse_enable: Whether to enable Athena query result reuse.
            result_reuse_minutes: Maximum age of a reused query result in minutes.
            block_size: Default block size of the S3 filesystem that reads the results.
            cache_type: The default fsspec cache type of the S3 filesystem that reads the results,
                such as ``"none"``, ``"bytes"``, ``"readahead"``, ``"blockcache"``, or
                ``"background"``; see ``S3FileSystem``. Without ``block_size`` or ``cache_type``, a
                CSV result file is read in 32 MiB blocks with fsspec's background cache, which reads
                the next block while pandas parses the current one.
                Without ``cache_type``, PyAthena's filesystem reads a Parquet file of a chunked
                UNLOAD result that is larger than 32 MiB without a cache.
            auto_optimize_chunksize: Whether to choose a chunk size from the size of the
                CSV result file when ``chunksize`` is None.
            s3_max_workers: The size of the request pool of the S3 filesystem
                that reads the result files. If None, the
                ``max_pool_connections`` of the connection's S3 client (10
                unless set with ``s3_config``).
            **kwargs: Other cursor arguments, such as ``connection`` and ``converter``,
                passed to ``AsyncCursor.__init__``.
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
        self._result_set_class: type[AthenaPandasResultSet] = AthenaPandasResultSet
        self._s3_max_workers = s3_max_workers
        self._unload = unload
        self._engine = engine
        self._chunksize = chunksize
        self._block_size = block_size
        self._cache_type = cache_type
        self._auto_optimize_chunksize = auto_optimize_chunksize

    @staticmethod
    @override
    def get_default_converter(
        unload: bool = False,
    ) -> DefaultPandasTypeConverter | Any:
        if unload:
            return DefaultPandasUnloadTypeConverter()
        return DefaultPandasTypeConverter()

    @property  # type: ignore[explicit-override]  # python/mypy#15900
    @override
    def arraysize(self) -> int:
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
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
        """Get the arguments that create the pandas metadata reader of a query's result set.

        Args:
            query_execution: The query execution in a terminal state.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()``, from which the reader options are
                taken; the rest are read options.

        Returns:
            The keyword arguments for ``AthenaPandasResultSetMetadataReader``.
        """
        if kwargs is None:
            kwargs = {}
        return dict(
            **super()._metadata_reader_arguments(query_execution),
            unload=self._unload,
            unload_location=unload_location,
            engine=kwargs.pop("engine", self._engine),
            chunksize=kwargs.pop("chunksize", self._chunksize),
            block_size=kwargs.pop("block_size", self._block_size),
            cache_type=kwargs.pop("cache_type", self._cache_type),
            max_workers=kwargs.pop("s3_max_workers", self._s3_max_workers),
            **kwargs,
        )

    @override
    def _result_set_arguments(
        self,
        query_execution: AthenaQueryExecution,
        options: ExecuteOptions,
        keep_default_na: bool = False,
        na_values: Iterable[str] | None = ("",),
        quoting: int = 1,
        unload_location: str | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Get the arguments that create the pandas result set of a query.

        They are the metadata reader arguments and the options of the rows.

        Args:
            query_execution: The query execution in a terminal state.
            options: The execution options of the query.
            keep_default_na: pandas option for handling NA values.
            na_values: Additional values to recognize as NA.
            quoting: CSV quoting behavior.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()`` for the result set and pandas.

        Returns:
            The keyword arguments for ``AthenaPandasResultSet``.
        """
        if kwargs is None:
            kwargs = {}
        # Taken first, so that the metadata reader does not get it as a read option.
        auto_optimize_chunksize = kwargs.pop(
            "auto_optimize_chunksize", self._auto_optimize_chunksize
        )
        return dict(
            **self._metadata_reader_arguments(query_execution, unload_location, kwargs),
            converter=self._converter,
            arraysize=self._arraysize,
            result_set_type_hints=options.result_set_type_hints,
            **self._result_fetcher_arguments(options, self._result_set_class),
            keep_default_na=keep_default_na,
            na_values=na_values,
            quoting=quoting,
            auto_optimize_chunksize=auto_optimize_chunksize,
        )

    @override
    def _collect_result_set(
        self,
        query_id: str,
        options: ExecuteOptions,
        keep_default_na: bool = False,
        na_values: Iterable[str] | None = ("",),
        quoting: int = 1,
        unload_location: str | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> AthenaPandasResultSet:
        """Wait for the query, then create its pandas result set.

        Args:
            query_id: The Athena query execution ID.
            options: The execution options of the query.
            keep_default_na: pandas option for handling NA values.
            na_values: Additional values to recognize as NA.
            quoting: CSV quoting behavior.
            unload_location: The S3 location of the ``UNLOAD`` output.
            kwargs: Options of ``execute()`` for the result set and pandas.

        Returns:
            The result set.

        Raises:
            ProgrammingError: If the cursor closes before the query finishes.
            OperationalError: If a status request or reading the result fails.
        """
        query_execution = cast(AthenaQueryExecution, self._poll(query_id))
        return self._result_set_class(
            **self._result_set_arguments(
                query_execution,
                options,
                keep_default_na,
                na_values,
                quoting,
                unload_location,
                kwargs,
            )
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
        keep_default_na: bool = False,
        na_values: Iterable[str] | None = ("",),
        quoting: int = 1,
        options: ExecuteOptions | None = None,
        **kwargs,
    ) -> tuple[str, Future[AthenaPandasResultSet | Any]]:
        """Execute a SQL query asynchronously and return results as pandas DataFrames.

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
            keep_default_na: Whether to keep default pandas NA values.
            na_values: Additional values to treat as NA.
            quoting: CSV quoting behavior (pandas csv.QUOTE_* constants).
            options: Shared execution options as an
                :class:`~pyathena.options.ExecuteOptions` instance. Individual
                keyword arguments take precedence over ``options`` fields.
            **kwargs: Additional pandas read_csv/read_parquet parameters.
                ``engine``, ``chunksize``, ``block_size``, ``cache_type``, and
                ``auto_optimize_chunksize`` override the cursor's values for this query.
                ``storage_options`` and, for UNLOAD results, ``filesystem`` replace
                PyAthena's S3 filesystem (see
                :class:`~pyathena.pandas.result_set.AthenaPandasResultSet`).
                ``s3_max_workers`` sets the number of S3 read workers for this query.

        Returns:
            Tuple of (query_id, future) where future resolves to AthenaPandasResultSet.

        Raises:
            ProgrammingError: If the cursor is closed, if the unload option is
                used without ``s3_staging_dir``, or if a query is converted to
                UNLOAD and its destination contains a single quote, as it does
                when ``s3_staging_dir`` contains one.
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
                keep_default_na,
                na_values,
                quoting,
                unload_location,
                kwargs,
            ),
        )
