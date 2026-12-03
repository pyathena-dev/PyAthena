"""Cursor that returns Athena query results as Apache Arrow tables."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, cast

from pyathena.arrow.converter import (
    DefaultArrowTypeConverter,
    DefaultArrowUnloadTypeConverter,
)
from pyathena.arrow.result_set import AthenaArrowResultSet
from pyathena.common import CursorIterator
from pyathena.error import OperationalError, ProgrammingError
from pyathena.model import AthenaQueryExecution
from pyathena.options import ExecuteOptions
from pyathena.result_fetcher import ResultFetcher
from pyathena.result_set import WithFetch
from pyathena.util import override

if TYPE_CHECKING:
    import polars as pl
    from pyarrow import Table

_logger = logging.getLogger(__name__)


class ArrowCursor(WithFetch):
    """Cursor for handling Apache Arrow Table results from Athena queries.

    This cursor returns query results as Apache Arrow Tables, which provide
    efficient columnar data processing and memory usage. Arrow Tables are
    especially useful for analytical workloads and data science applications.

    The cursor supports both regular CSV-based results and high-performance
    UNLOAD operations that return results in Parquet format for improved
    performance with large datasets.

    Attributes:
        description: Sequence of column descriptions for the last query.
        rowcount: Number of rows affected by the last query (-1 for SELECT queries).
        arraysize: Default number of rows to fetch with fetchmany().

    Example:
        >>> from pyathena.arrow.cursor import ArrowCursor
        >>> cursor = connection.cursor(ArrowCursor)
        >>> cursor.execute("SELECT * FROM large_table")
        >>> table = cursor.as_arrow()  # Returns pyarrow.Table
        >>> df = table.to_pandas()  # Convert to pandas if needed

        # High-performance UNLOAD for large datasets
        >>> cursor = connection.cursor(ArrowCursor, unload=True)
        >>> cursor.execute("SELECT * FROM huge_table")
        >>> table = cursor.as_arrow()  # Faster Parquet-based result
    """

    _result_fetchers: ClassVar[frozenset[ResultFetcher]] = AthenaArrowResultSet._result_fetchers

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
        result_reuse_enable: bool = False,
        result_reuse_minutes: int = CursorIterator.DEFAULT_RESULT_REUSE_MINUTES,
        connect_timeout: float | None = None,
        request_timeout: float | None = None,
        s3_filesystem_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """Initialize an ArrowCursor.

        Args:
            s3_staging_dir: S3 location for query results.
            schema_name: Default schema name.
            catalog_name: Default catalog name.
            work_group: Athena workgroup name.
            poll_interval: Query status polling interval in seconds.
            encryption_option: S3 encryption option (SSE_S3, SSE_KMS, CSE_KMS).
            kms_key: KMS key ARN for encryption.
            kill_on_interrupt: Cancel running query on keyboard interrupt.
            unload: Enable UNLOAD for high-performance Parquet output.
            result_reuse_enable: Enable Athena query result reuse.
            result_reuse_minutes: Minutes to reuse cached results.
            connect_timeout: Socket connection timeout in seconds for S3 operations.
                Defaults to AWS SDK default (typically 1 second) if not specified.
            request_timeout: Request timeout in seconds for S3 operations.
                Defaults to AWS SDK default (typically 3 seconds) if not specified.
                PyArrow applies it on Windows and macOS only.
            s3_filesystem_kwargs: Keyword arguments for the pyarrow ``S3FileSystem``
                that reads the results, such as ``endpoint_override``, ``scheme``,
                ``proxy_options`` or ``tls_ca_file_path``. They take precedence over
                ``connect_timeout`` and ``request_timeout``; the region, access key,
                secret key, and session token come from the connection.
            **kwargs: Additional connection parameters.

        Example:
            >>> # Use higher timeouts for slow reads of the result files from S3
            >>> cursor = connection.cursor(
            ...     ArrowCursor,
            ...     connect_timeout=10,
            ...     request_timeout=30
            ... )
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
        self._connect_timeout = connect_timeout
        self._request_timeout = request_timeout
        self._s3_filesystem_kwargs = (
            {**s3_filesystem_kwargs} if s3_filesystem_kwargs is not None else None
        )

    @staticmethod
    @override
    def get_default_converter(
        unload: bool = False,
    ) -> DefaultArrowTypeConverter | DefaultArrowUnloadTypeConverter | Any:
        if unload:
            return DefaultArrowUnloadTypeConverter()
        return DefaultArrowTypeConverter()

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
        on_start_query_execution: Callable[[str], None] | None = None,
        result_set_type_hints: dict[str | int, str] | None = None,
        result_fetcher: ResultFetcher | None = None,
        options: ExecuteOptions | None = None,
        **kwargs,
    ) -> ArrowCursor:
        """Execute a SQL query and return results as Apache Arrow Tables.

        Executes the SQL query on Amazon Athena and configures the result set
        for Apache Arrow Table output. Arrow format provides high-performance
        columnar data processing with efficient memory usage.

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
            **kwargs: Result-set overrides: ``block_size``, ``connect_timeout``,
                ``request_timeout``, and ``s3_filesystem_kwargs``. Unknown names raise
                TypeError.
                ``block_size`` sets the read block size for this query, and
                ``connect_timeout``, ``request_timeout``, and ``s3_filesystem_kwargs``
                override the cursor's values.

        Returns:
            Self reference for method chaining.

        Raises:
            ProgrammingError: If the cursor is closed, if the unload option is
                used without ``s3_staging_dir``, or if a query is converted to
                UNLOAD and its destination contains a single quote, as it does
                when ``s3_staging_dir`` contains one.

        Example:
            >>> cursor.execute("SELECT * FROM sales WHERE year = 2023")
            >>> table = cursor.as_arrow()  # Returns Apache Arrow Table
        """
        self._ensure_open()
        self._validate_execute_kwargs(
            kwargs, ("block_size", "connect_timeout", "request_timeout", "s3_filesystem_kwargs")
        )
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
            self.result_set = AthenaArrowResultSet(
                connection=self._connection,
                converter=self._converter,
                query_execution=query_execution,
                arraysize=self.arraysize,
                retry_config=self._retry_config,
                unload=self._unload,
                unload_location=unload_location,
                connect_timeout=kwargs.pop("connect_timeout", self._connect_timeout),
                request_timeout=kwargs.pop("request_timeout", self._request_timeout),
                s3_filesystem_kwargs=kwargs.pop("s3_filesystem_kwargs", self._s3_filesystem_kwargs),
                result_set_type_hints=options.result_set_type_hints,
                **self._result_fetcher_arguments(options, AthenaArrowResultSet),
                **kwargs,
            )
        else:
            raise OperationalError(query_execution.state_change_reason)
        return self

    def as_arrow(self) -> Table:
        """Return query results as an Apache Arrow Table.

        Converts the entire result set into an Apache Arrow Table for efficient
        columnar data processing. Arrow Tables provide excellent performance for
        analytical workloads and interoperability with other data processing frameworks.

        Returns:
            Apache Arrow Table containing all query results.

        Raises:
            ProgrammingError: If the cursor is closed or has no result set.

        Example:
            >>> cursor = connection.cursor(ArrowCursor)
            >>> cursor.execute("SELECT * FROM my_table")
            >>> table = cursor.as_arrow()
            >>> print(f"Table has {table.num_rows} rows and {table.num_columns} columns")
        """
        if not self.has_result_set:
            raise ProgrammingError("No result set.")
        result_set = cast(AthenaArrowResultSet, self.result_set)
        return result_set.as_arrow()

    def as_polars(self) -> pl.DataFrame:
        """Return query results as a Polars DataFrame.

        Converts the Apache Arrow Table to a Polars DataFrame for
        interoperability with the Polars data processing library.

        Returns:
            Polars DataFrame containing all query results.

        Raises:
            ProgrammingError: If the cursor is closed or has no result set.
            ImportError: If polars is not installed.

        Example:
            >>> cursor = connection.cursor(ArrowCursor)
            >>> cursor.execute("SELECT * FROM my_table")
            >>> df = cursor.as_polars()
            >>> print(f"DataFrame has {df.height} rows and {df.width} columns")
        """
        if not self.has_result_set:
            raise ProgrammingError("No result set.")
        result_set = cast(AthenaArrowResultSet, self.result_set)
        return result_set.as_polars()
