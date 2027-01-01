"""Cursor that returns Athena query results as pandas DataFrames."""

from __future__ import annotations

import logging
from collections.abc import Callable, Generator, Iterable
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    cast,
)

from pyathena.common import CursorIterator
from pyathena.error import OperationalError, ProgrammingError
from pyathena.model import AthenaQueryExecution
from pyathena.options import ExecuteOptions
from pyathena.pandas.converter import (
    DefaultPandasTypeConverter,
    DefaultPandasUnloadTypeConverter,
)
from pyathena.pandas.result_set import AthenaPandasResultSet, PandasDataFrameIterator
from pyathena.result_fetcher import ResultFetcher
from pyathena.result_set import WithFetch
from pyathena.util import override

if TYPE_CHECKING:
    from pandas import DataFrame

_logger = logging.getLogger(__name__)


class PandasCursor(WithFetch):
    """Cursor for handling pandas DataFrame results from Athena queries.

    This cursor returns query results as pandas DataFrames with memory-efficient
    processing through chunking support and optional automatic chunksize
    optimization for large result sets. It's ideal for data analysis and data
    science workflows.

    The cursor supports both regular CSV-based results and high-performance
    UNLOAD operations that return results in Parquet format, which is significantly
    faster for large datasets and preserves data types more accurately.

    Attributes:
        description: Sequence of column descriptions for the last query.
        rowcount: Number of rows affected by the last query (-1 for SELECT queries).
        arraysize: Default number of rows to fetch with fetchmany().

    Example:
        >>> from pyathena.pandas.cursor import PandasCursor
        >>> cursor = connection.cursor(PandasCursor)
        >>> cursor.execute("SELECT * FROM sales_data WHERE year = 2023")
        >>> df = cursor.as_pandas()  # Returns pandas DataFrame
        >>> print(df.describe())

        # Memory-efficient iteration for large datasets
        >>> cursor = connection.cursor(PandasCursor, chunksize=50_000)
        >>> cursor.execute("SELECT * FROM huge_table")
        >>> for chunk_df in cursor.iter_chunks():
        ...     process_chunk(chunk_df)  # Process data in chunks

        # High-performance UNLOAD for large datasets
        >>> cursor = connection.cursor(PandasCursor, unload=True)
        >>> cursor.execute("SELECT * FROM big_table")
        >>> df = cursor.as_pandas()  # Faster Parquet-based result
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
        unload: bool = False,
        engine: str = "auto",
        chunksize: int | None = None,
        block_size: int | None = None,
        cache_type: str | None = None,
        s3_max_workers: int | None = None,
        result_reuse_enable: bool = False,
        result_reuse_minutes: int = CursorIterator.DEFAULT_RESULT_REUSE_MINUTES,
        auto_optimize_chunksize: bool = False,
        **kwargs,
    ) -> None:
        """Initialize PandasCursor with configuration options.

        Args:
            s3_staging_dir: S3 directory for query result staging.
            schema_name: Default schema name for queries.
            catalog_name: Default catalog name for queries.
            work_group: Athena workgroup name.
            poll_interval: Query polling interval in seconds.
            encryption_option: S3 encryption option.
            kms_key: KMS key for encryption.
            kill_on_interrupt: Cancel query on interrupt signal.
            unload: Use UNLOAD statement for faster result retrieval.
            engine: CSV parsing engine ('auto', 'c', 'python', 'pyarrow').
            chunksize: Number of rows per chunk for memory-efficient processing.
                      If specified, takes precedence over auto_optimize_chunksize.
            block_size: S3 read block size.
            cache_type: The default fsspec cache type of the S3 filesystem that reads the results,
                such as ``"none"``, ``"bytes"``, ``"readahead"``, ``"blockcache"``, or
                ``"background"``; see ``S3FileSystem``. Without ``block_size`` or ``cache_type``, a
                CSV result file is read in 32 MiB blocks with fsspec's background cache, which reads
                the next block while pandas parses the current one.
                Without ``cache_type``, PyAthena's filesystem reads a Parquet file of a chunked
                UNLOAD result that is larger than 32 MiB without a cache.
            s3_max_workers: The size of the request pool of the S3 filesystem
                that reads the result files. If None, the
                ``max_pool_connections`` of the connection's S3 client (10
                unless set with ``s3_config``).
            result_reuse_enable: Enable query result reuse.
            result_reuse_minutes: Result reuse duration in minutes.
            auto_optimize_chunksize: Enable automatic chunksize determination for
                                   large files. Only effective when chunksize is None.
                                   Default: False (no automatic chunking).
            **kwargs: Arguments forwarded to ``WithResultSet.__init__`` and
                ``BaseCursor.__init__``, such as ``arraysize``, ``connection``,
                ``converter``, ``formatter``, and ``retry_config``. Pass pandas
                ``read_csv``/``read_parquet`` options to ``execute()`` instead.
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
            result_reuse_enable=result_reuse_enable,
            result_reuse_minutes=result_reuse_minutes,
            **kwargs,
        )
        self._unload = unload
        self._engine = engine
        self._chunksize = chunksize
        self._block_size = block_size
        self._cache_type = cache_type
        self._s3_max_workers = s3_max_workers
        self._auto_optimize_chunksize = auto_optimize_chunksize

    @staticmethod
    @override
    def get_default_converter(
        unload: bool = False,
    ) -> DefaultPandasTypeConverter | Any:
        if unload:
            return DefaultPandasUnloadTypeConverter()
        return DefaultPandasTypeConverter()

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
        keep_default_na: bool = False,
        na_values: Iterable[str] | None = ("",),
        quoting: int = 1,
        on_start_query_execution: Callable[[str], None] | None = None,
        result_set_type_hints: dict[str | int, str] | None = None,
        result_fetcher: ResultFetcher | None = None,
        options: ExecuteOptions | None = None,
        **kwargs,
    ) -> PandasCursor:
        """Execute a SQL query and return results as pandas DataFrames.

        Executes the SQL query on Amazon Athena and configures the result set
        for pandas DataFrame output. Supports both regular CSV-based results
        and high-performance UNLOAD operations with Parquet format.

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
            keep_default_na: Whether to keep default pandas NA values.
            na_values: Additional values to treat as NA.
            quoting: CSV quoting behavior (pandas csv.QUOTE_* constants).
            on_start_query_execution: Callback invoked with the query ID before ``execute()``
                waits for the query: after the ``StartQueryExecution`` call, or after a
                reusable query ID is found through ``cache_size``.
            result_set_type_hints: Athena type signatures for complex-type columns,
                keyed by column name (case-insensitive) or zero-based column index.
            result_fetcher: Where to read the rows from: ``"auto"``,
                ``"GetQueryResults"``, ``"GetQueryResultStream"``, or ``"S3"`` (see
                :mod:`pyathena.result_fetcher`); the cursor's setting if None.
            options: Shared execution options as an
                :class:`~pyathena.options.ExecuteOptions` instance. Individual
                keyword arguments take precedence over ``options`` fields.
            **kwargs: Additional pandas read_csv/read_parquet parameters.
                ``engine``, ``chunksize``, ``block_size``, ``cache_type``, ``s3_max_workers``,
                and ``auto_optimize_chunksize`` override the cursor's values for this query.
                ``storage_options`` and, for UNLOAD results, ``filesystem`` replace
                PyAthena's S3 filesystem (see
                :class:`~pyathena.pandas.result_set.AthenaPandasResultSet`).

        Returns:
            Self reference for method chaining.

        Raises:
            ProgrammingError: If the cursor is closed, if the unload option is
                used without ``s3_staging_dir``, or if a query is converted to
                UNLOAD and its destination contains a single quote, as it does
                when ``s3_staging_dir`` contains one.

        Example:
            >>> cursor.execute("SELECT * FROM sales WHERE year = %(year)s",
            ...                {"year": 2023})
            >>> df = cursor.as_pandas()  # Returns pandas DataFrame
        """
        self._ensure_open()
        self._reset_state()
        options = ExecuteOptions.resolve(
            options,
            work_group=work_group,
            s3_staging_dir=s3_staging_dir,
            cache_size=cache_size,
            cache_expiration_time=cache_expiration_time,
            result_reuse_enable=result_reuse_enable,
            result_reuse_minutes=result_reuse_minutes,
            paramstyle=paramstyle,
            on_start_query_execution=on_start_query_execution,
            result_set_type_hints=result_set_type_hints,
            result_fetcher=result_fetcher,
        )
        engine = self._resolve_query_engine(operation, options)
        query, execution_parameters, unload_location = self._prepare_unload(
            operation, parameters, options, engine
        )
        self.query_id = self._execute_query(
            query, execution_parameters, options=options, engine=engine
        )

        query_execution = cast(AthenaQueryExecution, self._poll(self.query_id, options))
        if query_execution.state == AthenaQueryExecution.STATE_SUCCEEDED:
            self.result_set = AthenaPandasResultSet(
                connection=self._connection,
                converter=self._converter,
                query_execution=query_execution,
                arraysize=self.arraysize,
                retry_config=self._retry_config,
                keep_default_na=keep_default_na,
                na_values=na_values,
                quoting=quoting,
                unload=self._unload,
                unload_location=unload_location,
                engine=kwargs.pop("engine", self._engine),
                chunksize=kwargs.pop("chunksize", self._chunksize),
                block_size=kwargs.pop("block_size", self._block_size),
                cache_type=kwargs.pop("cache_type", self._cache_type),
                max_workers=kwargs.pop("s3_max_workers", self._s3_max_workers),
                auto_optimize_chunksize=kwargs.pop(
                    "auto_optimize_chunksize", self._auto_optimize_chunksize
                ),
                result_set_type_hints=options.result_set_type_hints,
                **self._result_fetcher_arguments(options, AthenaPandasResultSet),
                **kwargs,
            )
        else:
            raise OperationalError(query_execution.state_change_reason)

        return self

    def as_pandas(self) -> DataFrame | PandasDataFrameIterator:
        """Return DataFrame or PandasDataFrameIterator based on chunksize setting.

        Returns:
            DataFrame when chunksize is None, PandasDataFrameIterator when chunksize is set.

        Raises:
            ProgrammingError: If the cursor is closed or has no result set.
        """
        if not self.has_result_set:
            raise ProgrammingError("No result set.")
        result_set = cast(AthenaPandasResultSet, self.result_set)
        return result_set.as_pandas()

    def iter_chunks(self) -> Generator[DataFrame, None, None]:
        """Iterate over DataFrame chunks for memory-efficient processing.

        This method provides an iterator interface for processing large result sets
        in chunks, preventing memory exhaustion when working with datasets that are
        too large to fit in memory as a single DataFrame.

        Chunking behavior:

        - If chunksize is set, yields chunks of that many rows, except for a result
          read from ``GetQueryResults`` and an UNLOAD result read with options that
          do not allow chunks, such as ``use_threads``, which are yielded whole. See
          :meth:`AthenaPandasResultSet.iter_chunks()
          <pyathena.pandas.result_set.AthenaPandasResultSet.iter_chunks>`.
        - If auto_optimize_chunksize=True and chunksize=None, a CSV result is read in
          chunks of a size that depends on the file size, if the file is large.
        - Otherwise, yields the entire DataFrame.

        Yields:
            DataFrame: Individual chunks of the result set when chunking is enabled,
                      or the entire DataFrame as a single chunk when chunking is disabled.

        Raises:
            ProgrammingError: If the cursor is closed or has no result set when
                the iteration starts, or its result set is closed during the
                iteration, such as by another query of the cursor.

        Example:
            >>> # Explicit chunksize
            >>> cursor = connection.cursor(PandasCursor, chunksize=50000)
            >>> cursor.execute("SELECT * FROM large_table")
            >>> for chunk in cursor.iter_chunks():
            ...     process_chunk(chunk)
            >>>
            >>> # Auto-optimization enabled
            >>> cursor = connection.cursor(PandasCursor, auto_optimize_chunksize=True)
            >>> cursor.execute("SELECT * FROM large_table")
            >>> for chunk in cursor.iter_chunks():
            ...     process_chunk(chunk)  # Chunks determined automatically for large files
            >>>
            >>> # No chunking (default behavior)
            >>> cursor = connection.cursor(PandasCursor)
            >>> cursor.execute("SELECT * FROM large_table")
            >>> for chunk in cursor.iter_chunks():
            ...     process_chunk(chunk)  # Single DataFrame regardless of size
        """
        if not self.has_result_set:
            raise ProgrammingError("No result set.")
        result_set = cast(AthenaPandasResultSet, self.result_set)

        import gc

        with result_set.iter_chunks() as chunks:
            for chunk_count, chunk in enumerate(chunks, 1):
                yield chunk

                # Suggest garbage collection every 10 chunks for large datasets
                if chunk_count % 10 == 0:
                    gc.collect()
