"""Base classes and callback types shared by PyAthena cursors."""

from __future__ import annotations

import logging
import sys
import threading
import time
from abc import ABCMeta, abstractmethod
from collections.abc import Callable, Collection
from concurrent.futures import Future, wait
from contextvars import copy_context
from datetime import UTC, datetime, timedelta
from inspect import Parameter, signature
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar, cast

from botocore.exceptions import BotoCoreError, ClientError

import pyathena
from pyathena.converter import Converter, DefaultTypeConverter
from pyathena.engine import ENGINE_VERSION_3, EngineProfile
from pyathena.error import DatabaseError, NotSupportedError, OperationalError, ProgrammingError
from pyathena.formatter import Formatter
from pyathena.glue import GlueMetadataClient
from pyathena.model import (
    AthenaCalculationExecution,
    AthenaCalculationExecutionStatus,
    AthenaCompression,
    AthenaDatabase,
    AthenaFileFormat,
    AthenaQueryExecution,
    AthenaTableMetadata,
)
from pyathena.options import ExecuteOptions
from pyathena.result_fetcher import (
    ResultFetcher,
    check_result_fetcher,
    has_result_stream_operation,
    validate_result_fetcher,
)
from pyathena.stream.converter import DefaultStreamTypeConverter, StreamConverter
from pyathena.util import (
    RetryConfig,
    _get_error_code,
    _is_throttling_error,
    accepts_keyword,
    retry_api_call,
    unstoppable_retries,
)

if TYPE_CHECKING:
    from pyathena.connection import Connection

_logger = logging.getLogger(__name__)


_T = TypeVar("_T")

# How often a wait for a start request wakes up to check for Ctrl-C, so that
# a KeyboardInterrupt is raised promptly where an untimed lock wait cannot be
# interrupted by signals (Windows before Python 3.14).
_INTERRUPT_CHECK_INTERVAL = 0.1

# The catalog that Athena uses when a query names none in its execution
# context. Named in the context, it makes Athena store a run of spaces in a
# string literal of Hive DDL as one space (measured on engine version 3).
_DEFAULT_CATALOG = "awsdatacatalog"

OnPollCallback = Callable[[AthenaQueryExecution | AthenaCalculationExecutionStatus], None]
"""Type of the optional ``on_poll`` callback.

Invoked once per poll iteration with the current execution object: an
:class:`~pyathena.model.AthenaQueryExecution` for SQL queries, or an
:class:`~pyathena.model.AthenaCalculationExecutionStatus` for Spark calculations.
"""


class CursorIterator(metaclass=ABCMeta):
    """Abstract base class providing iteration and result fetching capabilities for cursors.

    This mixin class provides common functionality for iterating through query results
    and managing cursor state. It implements the iterator protocol and provides
    standard fetch methods that conform to the DB API 2.0 specification.

    Attributes:
        DEFAULT_FETCH_SIZE: Default number of rows to fetch per request (1000).
        DEFAULT_RESULT_REUSE_MINUTES: Default minutes for Athena result reuse (60).
        arraysize: Number of rows to fetch with fetchmany() if size not specified.

    Note:
        This is an abstract base class used by concrete cursor implementations.
        It should not be instantiated directly.
    """

    # https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html
    # Valid Range: Minimum value of 1. Maximum value of 1000.
    DEFAULT_FETCH_SIZE: int = 1000
    # https://docs.aws.amazon.com/athena/latest/APIReference/API_ResultReuseByAgeConfiguration.html
    # Specifies, in minutes, the maximum age of a previous query result
    # that Athena should consider for reuse. The default is 60.
    DEFAULT_RESULT_REUSE_MINUTES = 60

    def __init__(self, **kwargs) -> None:
        """Initialize the iterator with no current row and an unknown row count.

        Args:
            **kwargs: Keyword arguments, of which only ``arraysize`` is used. If it is
                absent, ``DEFAULT_FETCH_SIZE`` is used.

        Raises:
            ProgrammingError: If ``arraysize`` is outside the range the
                ``arraysize`` setter accepts.
        """
        super().__init__()
        self.arraysize: int = kwargs.get("arraysize", self.DEFAULT_FETCH_SIZE)
        self._rownumber: int | None = None
        self._rowcount: int = -1  # By default, return -1 to indicate that this is not supported.

    @property
    def arraysize(self) -> int:
        """The default number of rows per ``fetchmany()`` call."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        if value <= 0 or value > self.DEFAULT_FETCH_SIZE:
            raise ProgrammingError(
                f"MaxResults is more than maximum allowed length {self.DEFAULT_FETCH_SIZE}."
            )
        self._arraysize = value

    @property
    def rownumber(self) -> int | None:
        """The zero-based index of the next row, or None if it is unknown."""
        return self._rownumber

    @property
    def rowcount(self) -> int:
        """The number of rows affected by the last operation, or -1 if it is unknown."""
        return self._rowcount

    @abstractmethod
    def fetchone(self):
        """Fetch the next row of the result."""
        raise NotImplementedError  # pragma: no cover

    @abstractmethod
    def fetchmany(self):
        """Fetch the next set of rows of the result."""
        raise NotImplementedError  # pragma: no cover

    @abstractmethod
    def fetchall(self):
        """Fetch all remaining rows of the result."""
        raise NotImplementedError  # pragma: no cover

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __iter__(self):
        return self


class BaseCursor(metaclass=ABCMeta):
    """Abstract base class for all PyAthena cursor implementations.

    This class provides the foundational functionality for executing SQL queries
    and calculations on Amazon Athena. It handles AWS API interactions, query
    execution management, metadata operations, and result polling.

    All concrete cursor implementations (Cursor, DictCursor, PandasCursor,
    ArrowCursor, SparkCursor, AsyncCursor) inherit from this base class and
    implement the abstract methods according to their specific use cases.

    Attributes:
        LIST_QUERY_EXECUTIONS_MAX_RESULTS: Maximum results per query listing API call (50).
        LIST_TABLE_METADATA_MAX_RESULTS: Maximum results per table metadata API call (50).
        LIST_DATABASES_MAX_RESULTS: Maximum results per database listing API call (50).

    Key Features:
        - Query execution and polling with configurable retry logic
        - Table and database metadata operations
        - Result caching and reuse capabilities
        - Encryption and security configuration support
        - Workgroup and catalog management
        - Query cancellation and interruption handling

    Example:
        This is an abstract base class and should not be instantiated directly.
        Use concrete implementations like Cursor or PandasCursor instead:

        >>> cursor = connection.cursor()  # Creates default Cursor
        >>> cursor.execute("SELECT * FROM my_table")
        >>> results = cursor.fetchall()

    Note:
        This class contains AWS service quotas as constants. These limits
        are enforced by the AWS Athena service and should not be modified.
    """

    # https://docs.aws.amazon.com/athena/latest/APIReference/API_ListQueryExecutions.html
    # Valid Range: Minimum value of 0. Maximum value of 50.
    LIST_QUERY_EXECUTIONS_MAX_RESULTS = 50
    # https://docs.aws.amazon.com/athena/latest/APIReference/API_ListTableMetadata.html
    # Valid Range: Minimum value of 1. Maximum value of 50.
    LIST_TABLE_METADATA_MAX_RESULTS = 50
    # https://docs.aws.amazon.com/athena/latest/APIReference/API_ListDatabases.html
    # Valid Range: Minimum value of 1. Maximum value of 50.
    LIST_DATABASES_MAX_RESULTS = 50

    # Whether the cursor runs its queries as UNLOAD; the Arrow, pandas, and Polars
    # cursors set it from their ``unload`` option.
    _unload: bool = False
    # The result fetchers (see pyathena.result_fetcher) that the cursor's result set
    # reads its rows with; the cursors whose result sets read result files extend it.
    _result_fetchers: ClassVar[frozenset[ResultFetcher]] = frozenset({"GetQueryResults"})
    # The result fetcher of the queries of the cursor; execute() can override it.
    _result_fetcher: ResultFetcher = "auto"
    # Whether the converter was given, rather than made from the cursor class's
    # default; Connection.cursor() clears it when it makes the default. A converter
    # given to the cursor does not apply to GetQueryResultStream.
    _converter_given: bool = True

    def __init__(
        self,
        *,
        connection: Connection[Any],
        converter: Converter,
        formatter: Formatter | None,
        retry_config: RetryConfig,
        s3_staging_dir: str | None,
        schema_name: str | None,
        catalog_name: str | None,
        work_group: str | None,
        poll_interval: float,
        encryption_option: str | None,
        kms_key: str | None,
        kill_on_interrupt: bool,
        result_reuse_enable: bool,
        result_reuse_minutes: int,
        on_start_query_execution: Callable[[str], None] | None = None,
        on_poll: OnPollCallback | None = None,
        result_fetcher: ResultFetcher = "auto",
        stream_converter: StreamConverter | None = None,
    ) -> None:
        """Initialize the cursor with the settings it uses to run queries.

        Args:
            connection: The connection that created the cursor.
            converter: Converter for result values. ``Connection.cursor()`` records
                whether it was given or made from the cursor class's default; a
                cursor built directly takes it as given (see
                :mod:`pyathena.result_fetcher`).
            formatter: Formatter for query parameters on every engine. If None,
                the formatter of the engine profile of each query.
            retry_config: Retry configuration for API calls.
            s3_staging_dir: S3 location for query results.
            schema_name: Default schema name.
            catalog_name: Default catalog name.
            work_group: Athena workgroup name.
            poll_interval: Query status polling interval in seconds.
            encryption_option: S3 encryption option (SSE_S3, SSE_KMS, CSE_KMS).
            kms_key: KMS key for encryption.
            kill_on_interrupt: Cancel the execution when a ``KeyboardInterrupt`` interrupts
                starting it or waiting for it.
            result_reuse_enable: Enable Athena query result reuse.
            result_reuse_minutes: Maximum age in minutes of a reused result.
            on_start_query_execution: Callback invoked with each query ID before the cursor
                waits for the query, by cursors whose ``execute()`` supports it.
            on_poll: Callback invoked once per poll iteration with the current
                execution object.
            result_fetcher: Where the result sets read the rows of the queries from;
                see :mod:`pyathena.result_fetcher`. ``execute()`` can override it.
            stream_converter: Converter of the values that the result sets read from
                ``GetQueryResultStream``. If None, the cursor class's default (see
                :meth:`get_default_stream_converter`). The result sets of the Arrow,
                pandas, and Polars cursors do not use it.

        Raises:
            ProgrammingError: If ``result_fetcher`` is not a result fetcher.
        """
        validate_result_fetcher(result_fetcher)
        super().__init__()
        self._connection = connection
        self._converter = converter
        self._formatter = formatter
        self._retry_config = retry_config
        self._s3_staging_dir = s3_staging_dir
        self._schema_name = schema_name
        self._catalog_name = catalog_name
        self._work_group = work_group
        self._poll_interval = poll_interval
        self._encryption_option = encryption_option
        self._kms_key = kms_key
        self._kill_on_interrupt = kill_on_interrupt
        self._result_reuse_enable = result_reuse_enable
        self._result_reuse_minutes = result_reuse_minutes
        # ``on_start_query_execution`` is invoked by cursors whose ``execute()``
        # supports it (the synchronous and aio cursors). Async/Spark cursors return
        # the query id immediately through their execution model and do not invoke it.
        self._on_start_query_execution = on_start_query_execution
        self._on_poll = on_poll
        self._result_fetcher = result_fetcher
        self._stream_converter_given = stream_converter is not None
        self._stream_converter = (
            stream_converter
            if stream_converter is not None
            else self.get_default_stream_converter()
        )
        self._closed = False

    @staticmethod
    def get_default_converter(unload: bool = False) -> DefaultTypeConverter | Any:
        """Get the default type converter for this cursor class.

        Args:
            unload: Whether the converter is for UNLOAD operations. Some cursor
                   types may return different converters for UNLOAD operations.

        Returns:
            The default type converter instance for this cursor type.
        """
        return DefaultTypeConverter()

    @staticmethod
    def get_default_stream_converter() -> StreamConverter:
        """Get the default converter of ``GetQueryResultStream`` values for this cursor class.

        Returns:
            The default stream converter instance for this cursor type.
        """
        return DefaultStreamTypeConverter()

    @classmethod
    def _constructor_keyword_names(cls) -> set[str]:
        """Get the keyword names accepted by the constructors in this class's MRO.

        Returns:
            The named parameters of each ``__init__`` defined in the MRO,
            excluding ``self``.
        """
        names: set[str] = set()
        for base in cls.__mro__:
            if "__init__" in vars(base):
                names.update(
                    name
                    for name, parameter in signature(vars(base)["__init__"]).parameters.items()
                    if parameter.kind in (Parameter.POSITIONAL_OR_KEYWORD, Parameter.KEYWORD_ONLY)
                )
        names.discard("self")
        return names

    @property
    def connection(self) -> Connection[Any]:
        """The connection that created this cursor."""
        return self._connection

    @property
    def is_closed(self) -> bool:
        """Whether ``close()`` has been called on this cursor."""
        return self._closed

    def _ensure_open(self) -> None:
        """Reject an operation on a closed cursor, as DB API 2.0 requires.

        Raises:
            ProgrammingError: If the cursor is closed.
        """
        if self._closed:
            raise ProgrammingError("Cursor is closed.")

    def _resolve_engine_profile(self, work_group: str | None = None) -> EngineProfile:
        """Return the engine that a query of the cursor runs on.

        See ``Connection._resolve_engine_profile()``; it may send a
        ``GetWorkGroup`` request the first time for a workgroup.

        The workgroup is the one that the request targets: the query's, the
        cursor's, or ``primary``, which Athena uses without one.

        Args:
            work_group: The workgroup given for the query; the cursor's if None.

        Returns:
            The engine profile.
        """
        return self._connection._resolve_engine_profile(work_group or self._work_group or "primary")

    def _check_unload(self, engine: EngineProfile) -> None:
        """Reject the unload option on an engine without ``UNLOAD``. No I/O.

        Args:
            engine: The engine that the query runs on.

        Raises:
            NotSupportedError: If the cursor has the unload option and the engine,
                such as Athena DuckDB, has no ``UNLOAD``.
        """
        if self._unload and not engine.supports_unload:
            raise NotSupportedError(f"{engine.name} does not support the unload option.")

    def _get_result_fetcher(self, options: ExecuteOptions) -> ResultFetcher:
        """Return the result fetcher of a query: that of ``options``, or the cursor's.

        Args:
            options: The execution options of the query.

        Returns:
            The requested result fetcher.
        """
        return (
            options.result_fetcher if options.result_fetcher is not None else self._result_fetcher
        )

    def _result_fetcher_arguments(
        self, options: ExecuteOptions, *receivers: Callable[..., Any]
    ) -> dict[str, Any]:
        """Get the arguments of a result set that tell it where to read the rows from.

        ``result_fetcher`` is left out for ``"auto"``, the default of the result sets.
        ``stream_converter`` is passed with ``"GetQueryResultStream"``, and whether
        the converters were given is passed with it when every receiver takes it;
        under ``"auto"``, both are passed only then. A custom result set class with
        the earlier parameters therefore still serves the queries that do not choose
        a result fetcher, and does not read the stream under ``"auto"``.

        Args:
            options: The execution options of the query.
            *receivers: The result set class, and the factory that passes the
                arguments to it, if any.

        Returns:
            The keyword arguments.
        """
        result_fetcher = self._get_result_fetcher(options)
        if result_fetcher not in ("auto", "GetQueryResultStream"):
            return {"result_fetcher": result_fetcher}
        arguments: dict[str, Any] = (
            {} if result_fetcher == "auto" else {"result_fetcher": result_fetcher}
        )
        settings = all(accepts_keyword(r, "_converter_given") for r in receivers)
        # A forced stream needs the stream converter; "auto" passes it only with the
        # settings, without which the result set does not read the stream.
        if result_fetcher == "auto" and not (
            settings and "GetQueryResultStream" in self._result_fetchers
        ):
            return arguments
        arguments["stream_converter"] = self._stream_converter
        if settings:
            arguments.update(
                _converter_given=self._converter_given,
                _stream_converter_given=self._stream_converter_given,
            )
        return arguments

    def _check_result_fetcher(self, operation: str, options: ExecuteOptions) -> None:
        """Reject a result fetcher that cannot serve the query, before it starts. No I/O.

        Args:
            operation: The query, before it is formatted and wrapped in ``UNLOAD``.
            options: The execution options of the query.

        Raises:
            ProgrammingError: If the result fetcher is unknown, the cursor's result set
                does not read it, it is ``"GetQueryResults"`` for a query wrapped in
                ``UNLOAD``, or it is ``"GetQueryResultStream"`` without pyarrow or
                without the operation in the service model of the Athena client.
        """
        result_fetcher = self._get_result_fetcher(options)
        check_result_fetcher(
            result_fetcher,
            self._result_fetchers,
            # As AthenaUnloadResultSetMetadataReader.is_unload tells an UNLOAD result:
            # a query that the cursor wraps, or an UNLOAD statement as written.
            unload_query=self._unload
            and (
                Formatter.wraps_in_unload(operation)
                or operation.strip().upper().startswith("UNLOAD")
            ),
        )
        if result_fetcher == "GetQueryResultStream" and not has_result_stream_operation(
            self._connection.client
        ):
            raise ProgrammingError(
                "result_fetcher='GetQueryResultStream' requires a botocore whose Athena "
                "model has the GetQueryResultStream operation."
            )

    def _validate_execute_kwargs(
        self, kwargs: dict[str, Any], allowed: Collection[str] = ()
    ) -> None:
        """Reject the keyword arguments that ``execute()`` does not support.

        Args:
            kwargs: The extra keyword arguments given to ``execute()``.
            allowed: The extra keyword names that this cursor supports.

        Raises:
            TypeError: If a keyword name is not in ``allowed``.
        """
        for name in kwargs:
            if name not in allowed:
                raise TypeError(
                    f"{type(self).__name__}.execute() got an unexpected keyword argument '{name}'"
                )

    def _build_start_query_execution_request(
        self,
        query: str,
        work_group: str | None = None,
        s3_staging_dir: str | None = None,
        result_reuse_enable: bool | None = None,
        result_reuse_minutes: int | None = None,
        execution_parameters: list[str] | None = None,
        engine: EngineProfile = ENGINE_VERSION_3,
    ) -> dict[str, Any]:
        """Build the parameters of a ``StartQueryExecution`` request. No I/O.

        The execution context names the catalog only when it is not
        ``AwsDataCatalog`` (case-insensitive), the catalog that Athena uses when
        the context names none. On an engine that rejects a
        ``ResultConfiguration``, such as Athena DuckDB, the connection's result
        location is left out; the results then go where the workgroup sends
        them, encrypted as the workgroup's managed results are.

        Args:
            query: The query string.
            work_group: The work group, or None for the cursor's.
            s3_staging_dir: The output location, or None for the cursor's.
            result_reuse_enable: Whether Athena may reuse a previous result, or
                None for the cursor's setting.
            result_reuse_minutes: The maximum age of a reused result, or None
                for the cursor's setting.
            execution_parameters: The values of the query's ``?`` placeholders.
            engine: The engine that the query runs on.

        Returns:
            The request parameters.

        Raises:
            NotSupportedError: If ``execution_parameters`` are given for an engine
                without them, such as Athena DuckDB.
            ProgrammingError: If ``s3_staging_dir`` is given, or the cursor sets an
                encryption option, for an engine that rejects a
                ``ResultConfiguration``. The encryption is not dropped silently.
        """
        if execution_parameters and not engine.accepts_execution_parameters:
            raise NotSupportedError(
                f"{engine.name} does not support execution parameters (paramstyle "
                "'qmark'); use the default 'pyformat' paramstyle."
            )
        if not engine.accepts_result_configuration:
            if s3_staging_dir:
                raise ProgrammingError(
                    f"{engine.name} does not accept a result location for a query; "
                    "it writes the results where the workgroup sends them."
                )
            if self._encryption_option or self._kms_key:
                raise ProgrammingError(
                    f"{engine.name} does not accept the encryption of a query's results; "
                    "the workgroup's managed query results are encrypted. Remove "
                    "encryption_option and kms_key, or set the encryption on the workgroup."
                )
        request: dict[str, Any] = {
            "QueryString": query,
            "QueryExecutionContext": {},
        }
        if self._schema_name:
            request["QueryExecutionContext"].update({"Database": self._schema_name})
        if (self._catalog_name or _DEFAULT_CATALOG).lower() != _DEFAULT_CATALOG:
            request["QueryExecutionContext"].update({"Catalog": self._catalog_name})
        result_configuration: dict[str, Any] = {}
        if self._s3_staging_dir or s3_staging_dir:
            result_configuration["OutputLocation"] = (
                s3_staging_dir if s3_staging_dir else self._s3_staging_dir
            )
        if self._work_group or work_group:
            request.update({"WorkGroup": work_group if work_group else self._work_group})
        if self._encryption_option:
            enc_conf = {
                "EncryptionOption": self._encryption_option,
            }
            if self._kms_key:
                enc_conf.update({"KmsKey": self._kms_key})
            result_configuration["EncryptionConfiguration"] = enc_conf
        if result_configuration and engine.accepts_result_configuration:
            request["ResultConfiguration"] = result_configuration
        if self._result_reuse_enable or result_reuse_enable:
            reuse_conf = {
                "Enabled": result_reuse_enable
                if result_reuse_enable is not None
                else self._result_reuse_enable,
                "MaxAgeInMinutes": result_reuse_minutes
                if result_reuse_minutes is not None
                else self._result_reuse_minutes,
            }
            request["ResultReuseConfiguration"] = {"ResultReuseByAgeConfiguration": reuse_conf}
        if execution_parameters:
            request["ExecutionParameters"] = execution_parameters
        if self._connection.engine_version:
            request["EngineVersion"] = self._connection.engine_version
        return request

    def _build_start_calculation_execution_request(
        self,
        session_id: str,
        code_block: str,
        description: str | None = None,
        client_request_token: str | None = None,
    ):
        request: dict[str, Any] = {
            "SessionId": session_id,
            "CodeBlock": code_block,
        }
        if description:
            request.update({"Description": description})
        if client_request_token:
            request.update({"ClientRequestToken": client_request_token})
        return request

    def _build_list_query_executions_request(
        self,
        work_group: str | None,
        next_token: str | None = None,
        max_results: int | None = None,
    ) -> dict[str, Any]:
        request: dict[str, Any] = {
            "MaxResults": max_results if max_results else self.LIST_QUERY_EXECUTIONS_MAX_RESULTS
        }
        if self._work_group or work_group:
            request.update({"WorkGroup": work_group if work_group else self._work_group})
        if next_token:
            request.update({"NextToken": next_token})
        return request

    def _build_list_table_metadata_request(
        self,
        catalog_name: str | None,
        schema_name: str | None,
        expression: str | None = None,
        next_token: str | None = None,
        max_results: int | None = None,
    ) -> dict[str, Any]:
        request: dict[str, Any] = {
            "CatalogName": catalog_name or self._catalog_name or _DEFAULT_CATALOG,
            "DatabaseName": schema_name if schema_name else self._schema_name,
            "MaxResults": max_results if max_results else self.LIST_TABLE_METADATA_MAX_RESULTS,
        }
        if expression:
            request.update({"Expression": expression})
        if next_token:
            request.update({"NextToken": next_token})
        if self._work_group:
            request.update({"WorkGroup": self._work_group})
        return request

    def _glue_catalog_name(self, catalog_name: str | None) -> str | None:
        """The catalog to read from Glue when Athena throttles.

        Args:
            catalog_name: The requested catalog, or None for the cursor's catalog.

        Returns:
            The catalog name if the fallback is on, the catalog is Glue-backed and
            Glue is still reachable; otherwise None.
        """
        catalog = catalog_name or self._catalog_name or _DEFAULT_CATALOG
        connection = self._connection
        if connection.glue_metadata_fallback and connection._glue.usable_for(catalog):
            return catalog
        return None

    def _glue_request_failed(
        self, e: BotoCoreError | ClientError, description: str, absence_is_final: bool
    ) -> None:
        """Raise Glue's answer that a table is absent; otherwise log the failure.

        After a request that could not reach Glue at all, the connection's
        ``GlueMetadataClient`` stops using Glue, so later throttled requests
        do not wait for it again.

        Args:
            e: The failed Glue request's exception.
            description: What the request does, for the log message.
            absence_is_final: Whether Glue's ``EntityNotFoundException`` answers
                the request.

        Raises:
            OperationalError: For Glue's ``EntityNotFoundException`` when
                ``absence_is_final`` is set.
        """
        if (
            absence_is_final
            and isinstance(e, ClientError)
            and _get_error_code(e) == "EntityNotFoundException"
        ):
            raise OperationalError(*e.args) from e
        unreachable = isinstance(e, GlueMetadataClient.UNREACHABLE_ERRORS)
        suffix = " and not using Glue again on this connection" if unreachable else ""
        _logger.warning(
            f"Glue request to {description} failed: {e}; retrying the Athena request{suffix}."
        )

    def _with_glue_fallback(
        self,
        catalog_name: str | None,
        athena_request: Callable[[Callable[[BaseException], bool] | None, bool], _T],
        glue_request: Callable[[GlueMetadataClient, str], _T],
        description: str,
        logging_: bool = True,
        absence_is_final: bool = False,
    ) -> _T:
        """Run a metadata request, answering its throttling from Glue.

        Athena rate-limits its metadata API per account, separately from Glue.
        In a Glue-backed catalog the first attempt stops at a throttled
        response and the request goes to Glue instead of through the retry
        policy; other errors keep the policy. When the Glue request fails, the
        Athena request continues with the policy. With ``absence_is_final``,
        Glue's answer that the table does not exist is raised instead.

        Args:
            catalog_name: The requested catalog, or None for the cursor's catalog.
            athena_request: Sends the Athena request; receives the predicate
                that stops its retries (or None) and whether to log a failure.
            glue_request: Sends the Glue request; receives the connection's
                ``GlueMetadataClient`` and the catalog name.
            description: What the request does, for log messages.
            logging_: Whether to log a failed request.
            absence_is_final: Whether Glue's ``EntityNotFoundException`` answers
                the request.

        Returns:
            The result of the Athena or the Glue request.

        Raises:
            OperationalError: If the request fails.
        """
        glue_catalog = self._glue_catalog_name(catalog_name)
        if glue_catalog is None:
            return athena_request(None, logging_)
        try:
            return athena_request(_is_throttling_error, False)
        except OperationalError as e:
            if not _is_throttling_error(e.__cause__ or e):
                if logging_:
                    _logger.exception(f"Failed to {description}.")
                raise
        _logger.warning(f"Request to {description} was throttled; reading it from Glue.")
        try:
            return glue_request(self._connection._glue, glue_catalog)
        except (BotoCoreError, ClientError) as e:
            self._glue_request_failed(e, description, absence_is_final)
        return athena_request(None, logging_)

    def _build_list_databases_request(
        self,
        catalog_name: str | None,
        next_token: str | None = None,
        max_results: int | None = None,
    ):
        request: dict[str, Any] = {
            "CatalogName": catalog_name or self._catalog_name or _DEFAULT_CATALOG,
            "MaxResults": max_results if max_results else self.LIST_DATABASES_MAX_RESULTS,
        }
        if next_token:
            request.update({"NextToken": next_token})
        if self._work_group:
            request.update({"WorkGroup": self._work_group})
        return request

    def _list_databases(
        self,
        catalog_name: str | None,
        next_token: str | None = None,
        max_results: int | None = None,
        logging_: bool = True,
        stop_on: Callable[[BaseException], bool] | None = None,
    ) -> tuple[str | None, list[AthenaDatabase]]:
        """List one page of the catalog's databases with ``ListDatabases``.

        Args:
            catalog_name: The catalog, or None for the cursor's catalog.
            next_token: The token of the page to read.
            max_results: The page size.
            logging_: Whether to log a failed request.
            stop_on: Stops the retries at an exception it accepts; used for
                the first attempt of the Glue fallback.

        Returns:
            The next page's token, or None, and the page's databases.

        Raises:
            OperationalError: If the request fails.
        """
        request = self._build_list_databases_request(
            catalog_name=catalog_name,
            next_token=next_token,
            max_results=max_results,
        )
        try:
            response = retry_api_call(
                self.connection._client.list_databases,
                config=self._retry_config,
                logger=_logger,
                stop_on=stop_on,
                **request,
            )
        except Exception as e:
            if logging_:
                _logger.exception("Failed to list databases.")
            raise OperationalError(*e.args) from e
        else:
            return response.get("NextToken"), [
                AthenaDatabase({"Database": r}) for r in response.get("DatabaseList", [])
            ]

    def list_databases(
        self,
        catalog_name: str | None,
        max_results: int | None = None,
    ) -> list[AthenaDatabase]:
        # Pages already read are kept, so a retried request resumes after them.
        """List the catalog's databases.

        In ``AwsDataCatalog`` and S3 Tables catalogs, a throttled request is
        answered from the AWS Glue Data Catalog; see ``glue_metadata_fallback``.

        Args:
            catalog_name: The catalog, or None for the cursor's catalog.
            max_results: The page size of each request.

        Returns:
            The catalog's databases.

        Raises:
            OperationalError: If the request fails.
            ProgrammingError: If the cursor is closed.
        """
        self._ensure_open()
        databases: list[AthenaDatabase] = []
        next_token = None

        def athena_request(
            stop_on: Callable[[BaseException], bool] | None, logging_: bool
        ) -> list[AthenaDatabase]:
            nonlocal next_token
            while True:
                next_token, response = self._list_databases(
                    catalog_name=catalog_name,
                    next_token=next_token,
                    max_results=max_results,
                    logging_=logging_,
                    stop_on=stop_on,
                )
                databases.extend(response)
                if not next_token:
                    return databases

        return self._with_glue_fallback(
            catalog_name, athena_request, GlueMetadataClient.list_databases, "list databases"
        )

    def _build_get_table_metadata_request(
        self,
        table_name: str,
        catalog_name: str | None = None,
        schema_name: str | None = None,
    ) -> dict[str, Any]:
        request: dict[str, Any] = {
            "CatalogName": catalog_name or self._catalog_name or _DEFAULT_CATALOG,
            "DatabaseName": schema_name if schema_name else self._schema_name,
            "TableName": table_name,
        }
        if self._work_group:
            request.update({"WorkGroup": self._work_group})
        return request

    def _get_table_metadata(
        self,
        table_name: str,
        catalog_name: str | None = None,
        schema_name: str | None = None,
        logging_: bool = True,
        stop_on: Callable[[BaseException], bool] | None = None,
    ) -> AthenaTableMetadata:
        """Get one table's metadata with ``GetTableMetadata``.

        Args:
            table_name: The table name.
            catalog_name: The catalog, or None for the cursor's catalog.
            schema_name: The database, or None for the cursor's schema.
            logging_: Whether to log a failed request.
            stop_on: Stops the retries at an exception it accepts; used for
                the first attempt of the Glue fallback.

        Returns:
            The table's metadata.

        Raises:
            OperationalError: If the request fails.
        """
        request = self._build_get_table_metadata_request(
            table_name=table_name,
            catalog_name=catalog_name,
            schema_name=schema_name,
        )
        try:
            response = retry_api_call(
                self._connection.client.get_table_metadata,
                config=self._retry_config,
                logger=_logger,
                stop_on=stop_on,
                **request,
            )
        except Exception as e:
            if logging_:
                _logger.exception("Failed to get table metadata.")
            raise OperationalError(*e.args) from e
        else:
            return AthenaTableMetadata(response)

    def get_table_metadata(
        self,
        table_name: str,
        catalog_name: str | None = None,
        schema_name: str | None = None,
        logging_: bool = True,
    ) -> AthenaTableMetadata:
        """Get one table's metadata.

        In ``AwsDataCatalog`` and S3 Tables catalogs, a throttled request is
        answered from the AWS Glue Data Catalog; see ``glue_metadata_fallback``.

        Args:
            table_name: The table name.
            catalog_name: The catalog, or None for the cursor's catalog.
            schema_name: The database, or None for the cursor's schema.
            logging_: Whether to log a failed request.

        Returns:
            The table's metadata.

        Raises:
            OperationalError: If the request fails, including when the table does
                not exist.
            ProgrammingError: If the cursor is closed.
        """
        self._ensure_open()
        schema_name = schema_name if schema_name else self._schema_name
        return self._with_glue_fallback(
            catalog_name,
            lambda stop_on, logging_: self._get_table_metadata(
                table_name=table_name,
                catalog_name=catalog_name,
                schema_name=schema_name,
                logging_=logging_,
                stop_on=stop_on,
            ),
            lambda glue, catalog: glue.get_table(catalog, schema_name, table_name),
            "get table metadata",
            logging_=logging_,
            absence_is_final=True,
        )

    def _list_table_metadata(
        self,
        catalog_name: str | None = None,
        schema_name: str | None = None,
        expression: str | None = None,
        next_token: str | None = None,
        max_results: int | None = None,
        logging_: bool = True,
        stop_on: Callable[[BaseException], bool] | None = None,
    ) -> tuple[str | None, list[AthenaTableMetadata]]:
        """List one page of a database's table metadata with ``ListTableMetadata``.

        Args:
            catalog_name: The catalog, or None for the cursor's catalog.
            schema_name: The database, or None for the cursor's schema.
            expression: A table name pattern.
            next_token: The token of the page to read.
            max_results: The page size.
            logging_: Whether to log a failed request.
            stop_on: Stops the retries at an exception it accepts; used for
                the first attempt of the Glue fallback.

        Returns:
            The next page's token, or None, and the page's table metadata.

        Raises:
            OperationalError: If the request fails.
        """
        request = self._build_list_table_metadata_request(
            catalog_name=catalog_name,
            schema_name=schema_name,
            expression=expression,
            next_token=next_token,
            max_results=max_results,
        )
        try:
            response = retry_api_call(
                self.connection._client.list_table_metadata,
                config=self._retry_config,
                logger=_logger,
                stop_on=stop_on,
                **request,
            )
        except Exception as e:
            if logging_:
                _logger.exception("Failed to list table metadata.")
            raise OperationalError(*e.args) from e
        else:
            return response.get("NextToken"), [
                AthenaTableMetadata({"TableMetadata": r})
                for r in response.get("TableMetadataList", [])
            ]

    def list_table_metadata(
        self,
        catalog_name: str | None = None,
        schema_name: str | None = None,
        expression: str | None = None,
        max_results: int | None = None,
        logging_: bool = True,
    ) -> list[AthenaTableMetadata]:
        """List a database's table metadata.

        In ``AwsDataCatalog`` and S3 Tables catalogs, a throttled request is
        answered from the AWS Glue Data Catalog; see ``glue_metadata_fallback``.

        Args:
            catalog_name: The catalog, or None for the cursor's catalog.
            schema_name: The database, or None for the cursor's schema.
            expression: A table name pattern.
            max_results: The page size of each request.
            logging_: Whether to log a failed request.

        Returns:
            The metadata of the database's tables.

        Raises:
            OperationalError: If the request fails.
            ProgrammingError: If the cursor is closed.
        """
        self._ensure_open()
        schema_name = schema_name if schema_name else self._schema_name
        # Pages already read are kept, so a retried request resumes after them.
        metadata: list[AthenaTableMetadata] = []
        next_token = None

        def athena_request(
            stop_on: Callable[[BaseException], bool] | None, logging_: bool
        ) -> list[AthenaTableMetadata]:
            nonlocal next_token
            while True:
                next_token, response = self._list_table_metadata(
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    expression=expression,
                    next_token=next_token,
                    max_results=max_results,
                    logging_=logging_,
                    stop_on=stop_on,
                )
                metadata.extend(response)
                if not next_token:
                    return metadata

        return self._with_glue_fallback(
            catalog_name,
            athena_request,
            lambda glue, catalog: glue.list_tables(catalog, schema_name, expression),
            "list table metadata",
            logging_=logging_,
        )

    def _get_query_execution(self, query_id: str) -> AthenaQueryExecution:
        """Get a query execution with ``GetQueryExecution``.

        Args:
            query_id: The query execution ID.

        Returns:
            The query execution.

        Raises:
            OperationalError: If the request fails.
        """
        request: dict[str, Any] = {"QueryExecutionId": query_id}
        try:
            response = retry_api_call(
                self._connection.client.get_query_execution,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            _logger.exception("Failed to get query execution.")
            raise OperationalError(*e.args) from e
        else:
            return AthenaQueryExecution(response)

    def _get_calculation_execution_status(self, query_id: str) -> AthenaCalculationExecutionStatus:
        """Get a calculation's status with ``GetCalculationExecutionStatus``.

        Args:
            query_id: The calculation execution ID.

        Returns:
            The calculation's status.

        Raises:
            OperationalError: If the request fails.
        """
        request: dict[str, Any] = {"CalculationExecutionId": query_id}
        try:
            response = retry_api_call(
                self._connection.client.get_calculation_execution_status,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            _logger.exception("Failed to get calculation execution status.")
            raise OperationalError(*e.args) from e
        else:
            return AthenaCalculationExecutionStatus(response)

    def _get_calculation_execution(self, query_id: str) -> AthenaCalculationExecution:
        """Get a calculation execution with ``GetCalculationExecution``.

        Args:
            query_id: The calculation execution ID.

        Returns:
            The calculation execution.

        Raises:
            OperationalError: If the request fails.
        """
        request: dict[str, Any] = {"CalculationExecutionId": query_id}
        try:
            response = retry_api_call(
                self._connection.client.get_calculation_execution,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            _logger.exception("Failed to get calculation execution.")
            raise OperationalError(*e.args) from e
        else:
            return AthenaCalculationExecution(response)

    def _batch_get_query_execution(self, query_ids: list[str]) -> list[AthenaQueryExecution]:
        try:
            response = retry_api_call(
                self.connection._client.batch_get_query_execution,
                config=self._retry_config,
                logger=_logger,
                QueryExecutionIds=query_ids,
            )
        except Exception as e:
            _logger.exception("Failed to batch get query execution.")
            raise OperationalError(*e.args) from e
        else:
            return [
                AthenaQueryExecution({"QueryExecution": r})
                for r in response.get("QueryExecutions", [])
            ]

    def _list_query_executions(
        self,
        work_group: str | None = None,
        next_token: str | None = None,
        max_results: int | None = None,
    ) -> tuple[str | None, list[AthenaQueryExecution]]:
        request = self._build_list_query_executions_request(
            work_group=work_group, next_token=next_token, max_results=max_results
        )
        try:
            response = retry_api_call(
                self.connection._client.list_query_executions,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            _logger.exception("Failed to list query executions.")
            raise OperationalError(*e.args) from e
        else:
            next_token = response.get("NextToken")
            query_ids = response.get("QueryExecutionIds")
            if not query_ids:
                return next_token, []
            return next_token, self._batch_get_query_execution(query_ids)

    def _poll_until_terminal(
        self, query_id: str
    ) -> AthenaQueryExecution | AthenaCalculationExecution:
        """Poll a query execution until it reaches a terminal state.

        Calls ``on_poll`` with every status and waits between requests (see
        ``_wait_poll_interval()``).

        Args:
            query_id: The query execution ID.

        Returns:
            The query execution in a terminal state.

        Raises:
            OperationalError: If a status request fails.
        """
        while True:
            query_execution = self._get_query_execution(query_id)
            if self._on_poll:
                self._on_poll(query_execution)
            if query_execution.state in AthenaQueryExecution.TERMINAL_STATES:
                return query_execution
            self._wait_poll_interval()

    def _wait_poll_interval(self) -> None:
        """Wait ``poll_interval`` seconds between two status requests."""
        time.sleep(self._poll_interval)

    def _poll(
        self, query_id: str, options: ExecuteOptions | None = None
    ) -> AthenaQueryExecution | AthenaCalculationExecution:
        """Wait for an execution to reach a terminal state.

        On ``KeyboardInterrupt`` with ``kill_on_interrupt`` enabled, requests
        cancellation with ``_cancel_and_wait()`` and re-raises the interrupt.
        Cancellation is a best-effort request, so the execution can still end in
        another terminal state.

        Args:
            query_id: The execution ID.
            options: The options of the query that ``execute()`` started. If
                given, the query-start callbacks run first (see
                ``_call_on_start_query_execution()``), so that an interrupt in
                them also cancels the query.

        Returns:
            The execution in a terminal state.

        Raises:
            KeyboardInterrupt: If interrupted while waiting. A failure to cancel or
                wait for the execution becomes its ``__cause__``.
            OperationalError: If a status request fails.
        """
        try:
            if options is not None:
                self._call_on_start_query_execution(query_id, options)
            return self._poll_until_terminal(query_id)
        except KeyboardInterrupt as interrupt:
            if not self._kill_on_interrupt:
                raise
            _logger.warning("Query canceled by user.")
            try:
                self._cancel_and_wait(query_id)
            except Exception as e:
                raise interrupt from e
            raise

    def _cancel_and_wait(self, query_id: str) -> None:
        """Request cancellation of an execution and wait for a terminal state.

        Args:
            query_id: The execution ID.

        Raises:
            OperationalError: If the cancellation or a status request fails.
        """
        self._cancel(query_id)
        self._poll_until_terminal(query_id)

    def _start_execution(self, start: Callable[[], str]) -> str:
        """Send a start request so that an interrupt stops the execution it starts.

        With ``kill_on_interrupt`` enabled, the request is sent with
        ``_start_in_thread()``. If it is interrupted after the request has begun,
        the cursor records the execution ID with ``_set_interrupted_execution_id()``
        and requests cancellation with ``_cancel_and_wait()``.

        Args:
            start: Sends the start request and returns the execution ID.

        Returns:
            The execution ID.

        Raises:
            KeyboardInterrupt: If interrupted while starting. A failure to start,
                cancel, or wait for the execution becomes its ``__cause__``.
            DatabaseError: If the request fails.
        """
        if not self._kill_on_interrupt:
            return start()

        def stop(execution_id: str) -> None:
            _logger.warning("Query canceled by user.")
            self._set_interrupted_execution_id(execution_id)
            self._cancel_and_wait(execution_id)

        return self._start_in_thread(start, stop)

    def _start_in_thread(self, start: Callable[[], str], release: Callable[[str], None]) -> str:
        """Send a start request on a helper thread so that an interrupt releases what it starts.

        The helper runs the request in a copy of the caller's context, so that the
        caller's retry stop scope applies to it. On ``KeyboardInterrupt``, the
        cursor first tries to abandon the request. This succeeds only if the
        helper has not begun the request by then; the helper then never sends it,
        and the interrupt propagates. Otherwise the cursor waits for the request
        to finish, passes the ID it returns to ``release``, and re-raises the
        interrupt. Another ``KeyboardInterrupt`` during that wait propagates at
        once.

        Args:
            start: Sends the start request and returns the ID of what it starts.
            release: Stops or releases what an interrupted request started.

        Returns:
            The ID that ``start`` returns.

        Raises:
            KeyboardInterrupt: If interrupted while starting. A failure to start
                or of ``release`` becomes its ``__cause__``.
            DatabaseError: If the request fails.
        """
        future: Future[str] = Future()
        context = copy_context()

        def run() -> None:
            # Begin the request only if no interrupt has given up on it yet.
            if not future.set_running_or_notify_cancel():
                return
            try:
                future.set_result(context.run(start))
            except BaseException as e:
                future.set_exception(e)

        try:
            threading.Thread(target=run, name="pyathena-start", daemon=True).start()
            return self._wait_for_start(future)
        except KeyboardInterrupt as interrupt:
            if future.cancel():
                # The helper has not begun the request and never will.
                raise
            try:
                release(self._wait_for_start(future))
            except Exception as e:
                raise interrupt from e
            raise

    @staticmethod
    def _wait_for_start(future: Future[str]) -> str:
        """Wait for a start request on a helper thread to finish.

        Args:
            future: The future of the start request.

        Returns:
            The execution ID.

        Raises:
            DatabaseError: If the request failed.
        """
        while not future.done():
            wait((future,), timeout=_INTERRUPT_CHECK_INTERVAL)
        return future.result()

    def _set_interrupted_execution_id(self, execution_id: str) -> None:  # noqa: B027
        """Record the ID of an execution started by an interrupted start request.

        Does nothing by default; cursors that expose the execution ID override this.

        Args:
            execution_id: The execution ID.
        """

    def _cache_search_limits(
        self, cache_size: int, cache_expiration_time: int
    ) -> tuple[int, datetime | None]:
        """Resolve how far the result cache search looks back. No I/O.

        Args:
            cache_size: The number of recent executions to search, or 0.
            cache_expiration_time: The maximum age of a reused result in
                seconds, or 0 for no limit.

        Returns:
            The number of executions to search, unbounded when only
            ``cache_expiration_time`` is set, and the oldest completion time
            to accept, or None for no limit.
        """
        if cache_size == 0 and cache_expiration_time > 0:
            cache_size = sys.maxsize
        if cache_expiration_time > 0:
            expiration_time = datetime.now(UTC) - timedelta(seconds=cache_expiration_time)
            return cache_size, expiration_time
        return cache_size, None

    def _match_previous_query(
        self,
        query: str,
        query_executions: list[AthenaQueryExecution],
        expiration_time: datetime | None,
        engine: EngineProfile = ENGINE_VERSION_3,
    ) -> tuple[str | None, bool]:
        """Find the latest reusable execution of a query in one page. No I/O.

        Reusable executions are succeeded DML queries with the same query
        string, schema, and catalog (case-insensitive, with no catalog meaning
        ``AwsDataCatalog``, as in Athena) that ran on the same engine. An
        execution without a ``StatementType``, as on Athena DuckDB, is not
        reused, because a DDL statement would then not run again. Executions are checked
        from the latest completion; the check stops at the first one completed
        before ``expiration_time``.

        Args:
            query: The query string.
            query_executions: One page of the work group's executions.
            expiration_time: The oldest completion time to accept, or None for
                no limit.
            engine: The engine that the query runs on.

        Returns:
            The matching query ID or None, and whether the check reached an
            expired execution.
        """
        catalog = (self._catalog_name or _DEFAULT_CATALOG).lower()
        for execution in sorted(
            (
                e
                for e in query_executions
                if e.state == AthenaQueryExecution.STATE_SUCCEEDED
                and e.statement_type == AthenaQueryExecution.STATEMENT_TYPE_DML
            ),
            # https://github.com/python/mypy/issues/9656
            key=lambda e: e.completion_date_time,  # type: ignore[arg-type, return-value]
            reverse=True,
        ):
            if (
                expiration_time
                and execution.completion_date_time
                and execution.completion_date_time.astimezone(UTC) < expiration_time
            ):
                return None, True
            if (
                execution.query == query
                and execution.database == self._schema_name
                and (execution.catalog or _DEFAULT_CATALOG).lower() == catalog
                and execution.effective_engine_version == engine.name
            ):
                return execution.query_id, False
        return None, False

    def _find_previous_query_id(
        self,
        query: str,
        work_group: str | None,
        cache_size: int = 0,
        cache_expiration_time: int = 0,
        engine: EngineProfile = ENGINE_VERSION_3,
    ) -> str | None:
        """Find a previous execution of a query whose result can be reused.

        Searches the work group's recent executions page by page. A failed
        search is logged and treated as a cache miss.

        Args:
            query: The query string.
            work_group: The work group to search, or None for the cursor's.
            cache_size: The number of recent executions to search, or 0.
            cache_expiration_time: The maximum age of a reused result in
                seconds, or 0 for no limit.
            engine: The engine that the query runs on.

        Returns:
            The query ID of the latest reusable execution, or None.
        """
        cache_size, expiration_time = self._cache_search_limits(cache_size, cache_expiration_time)
        query_id = None
        try:
            next_token = None
            while cache_size > 0:
                max_results = min(cache_size, self.LIST_QUERY_EXECUTIONS_MAX_RESULTS)
                cache_size -= max_results
                next_token, query_executions = self._list_query_executions(
                    work_group, next_token=next_token, max_results=max_results
                )
                query_id, expired = self._match_previous_query(
                    query, query_executions, expiration_time, engine
                )
                if query_id or expired or next_token is None:
                    break
        except Exception:
            _logger.warning("Failed to check the cache. Moving on without cache.", exc_info=True)
        return query_id

    def _prepare_query(
        self,
        operation: str,
        parameters: dict[str, Any] | list[str] | None,
        paramstyle: str | None,
        engine: EngineProfile,
    ) -> tuple[str, list[str] | None]:
        """Format query and build execution parameters. No I/O.

        Args:
            operation: SQL query string.
            parameters: Query parameters.
            paramstyle: Parameter style of this call, or ``None`` to use the
                module-level ``pyathena.paramstyle``.
            engine: The engine that the query runs on, whose formatter is used
                unless the cursor has one.

        Returns:
            Tuple of (formatted_query, execution_parameters).
        """
        if paramstyle is None:
            paramstyle = pyathena.paramstyle
        if paramstyle == "qmark":
            query = operation
            execution_parameters = cast(list[str] | None, parameters)
        else:
            formatter = self._formatter if self._formatter is not None else engine.formatter
            query = formatter.format(operation, cast(dict[str, Any] | None, parameters))
            execution_parameters = None
        return query, execution_parameters

    def _check_query(self, operation: str, options: ExecuteOptions) -> None:
        """Check a query before its engine is looked up. No I/O.

        Args:
            operation: SQL query string, before formatting.
            options: The resolved execution options.

        Raises:
            ProgrammingError: If the query is empty, if UNLOAD is enabled without a
                staging directory, or if the result fetcher cannot serve the query.
        """
        if not operation or not operation.strip():
            raise ProgrammingError("Query is none or empty.")
        if self._unload and not (options.s3_staging_dir or self._s3_staging_dir):
            raise ProgrammingError("If the unload option is used, s3_staging_dir is required.")
        self._check_result_fetcher(operation, options)

    def _resolve_query_engine(self, operation: str, options: ExecuteOptions) -> EngineProfile:
        """Check a query locally, then return the engine that it runs on.

        The local checks of ``_check_query()`` come before the engine lookup,
        which may send a ``GetWorkGroup`` request; see
        ``_resolve_engine_profile()``. Formatting errors come after it, because
        the parameters are formatted for the engine.

        Args:
            operation: SQL query string, before formatting.
            options: The resolved execution options.

        Returns:
            The engine profile.

        Raises:
            ProgrammingError: See ``_check_query()``.
            NotSupportedError: If the cursor has the unload option and the engine
                has no ``UNLOAD``.
        """
        self._check_query(operation, options)
        engine = self._resolve_engine_profile(options.work_group)
        self._check_unload(engine)
        return engine

    def _prepare_unload(
        self,
        operation: str,
        parameters: dict[str, Any] | list[str] | None,
        options: ExecuteOptions,
        engine: EngineProfile,
    ) -> tuple[str, list[str] | None, str | None]:
        """Format a query, and wrap it with UNLOAD if enabled. No I/O.

        The query is formatted before it is wrapped, so the formatter never
        reads the UNLOAD destination: a ``%`` in the staging directory is kept
        as written.

        Args:
            operation: SQL query string.
            parameters: Query parameters.
            options: The resolved execution options.
            engine: The engine that ``_resolve_query_engine()`` returned for the
                query.

        Returns:
            Tuple of (query, execution_parameters, unload_location). The
            location is ``None`` unless the query was wrapped.

        Raises:
            ProgrammingError: If the formatter rejects the query or its
                parameters, or if the UNLOAD destination contains a single
                quote, which Athena removes from it. Other exceptions of the
                formatter, such as ``KeyError`` for a missing parameter,
                propagate.
        """
        # _resolve_query_engine() has checked that UNLOAD has a staging directory.
        s3_staging_dir = (options.s3_staging_dir or self._s3_staging_dir) if self._unload else None
        query, execution_parameters = self._prepare_query(
            operation, parameters, options.paramstyle, engine
        )
        if not s3_staging_dir:
            return query, execution_parameters, None
        formatter = self._formatter if self._formatter is not None else engine.formatter
        query, unload_location = formatter.wrap_unload(
            query,
            s3_staging_dir=s3_staging_dir,
            format_=AthenaFileFormat.FILE_FORMAT_PARQUET,
            compression=AthenaCompression.COMPRESSION_SNAPPY,
        )
        if unload_location and "'" in unload_location:
            raise ProgrammingError(
                "If the unload option is used, s3_staging_dir must not contain a single quote: "
                "Athena removes it from the UNLOAD destination, so the result cannot be read."
            )
        return query, execution_parameters, unload_location

    def _call_on_start_query_execution(self, query_id: str, options: ExecuteOptions) -> None:
        """Invoke the connection-level and execute-level query-start callbacks.

        Both callbacks are invoked if set. Called by cursors whose execution
        model supports early access to the query ID (the synchronous and aio
        cursors) once ``_execute()`` or ``_execute_query()`` returns it: after
        the StartQueryExecution API call, or with a reusable query ID found
        through ``cache_size``.
        The synchronous cursors call it through ``_poll()``.

        Args:
            query_id: The query execution ID.
            options: The options of the query.
        """
        if self._on_start_query_execution:
            self._on_start_query_execution(query_id)
        if options.on_start_query_execution:
            options.on_start_query_execution(query_id)

    def _execute(
        self,
        operation: str,
        parameters: dict[str, Any] | list[str] | None = None,
        *,
        options: ExecuteOptions | None = None,
    ) -> str:
        """Format a query for its engine, then start it or find a previous execution to reuse.

        Args:
            operation: SQL query string.
            parameters: Query parameters.
            options: The execution options, used as given, or None for the
                defaults.

        Returns:
            The query execution ID.

        Raises:
            KeyboardInterrupt: If interrupted while starting the query; see
                ``_start_execution()``.
            ProgrammingError: If the query is empty, the result fetcher cannot
                serve the query, the engine rejects a request option, or the
                formatter rejects the query or its parameters. Other exceptions
                of the formatter, such as ``KeyError`` for a missing parameter,
                propagate.
            NotSupportedError: If the engine does not support the unload option
                or execution parameters.
            DatabaseError: If the ``StartQueryExecution`` request fails.
        """
        if options is None:
            options = ExecuteOptions()
        engine = self._resolve_query_engine(operation, options)
        query, execution_parameters = self._prepare_query(
            operation, parameters, options.paramstyle, engine
        )
        return self._execute_query(query, execution_parameters, options=options, engine=engine)

    def _build_execute_request(
        self,
        query: str,
        execution_parameters: list[str] | None,
        options: ExecuteOptions,
        engine: EngineProfile,
    ) -> dict[str, Any]:
        """Build the ``StartQueryExecution`` request of a formatted query. No I/O.

        Args:
            query: The formatted query.
            execution_parameters: The execution parameters (``qmark``), or None.
            options: The resolved execution options.
            engine: The engine that the query runs on.

        Returns:
            The request parameters.

        Raises:
            ProgrammingError: If the engine rejects a request option; see
                ``_build_start_query_execution_request()``.
            NotSupportedError: If the engine has no execution parameters.
        """
        _logger.debug(query)
        return self._build_start_query_execution_request(
            query=query,
            work_group=options.work_group,
            s3_staging_dir=options.s3_staging_dir,
            result_reuse_enable=options.result_reuse_enable,
            result_reuse_minutes=options.result_reuse_minutes,
            execution_parameters=execution_parameters,
            engine=engine,
        )

    def _execute_query(
        self,
        query: str,
        execution_parameters: list[str] | None,
        *,
        options: ExecuteOptions,
        engine: EngineProfile,
    ) -> str:
        """Start a formatted query, or find a previous execution to reuse.

        A query with execution parameters (``qmark``) always starts a new
        execution.

        Args:
            query: The formatted query, which is sent as is.
            execution_parameters: The execution parameters (``qmark``), or None.
            options: The resolved execution options.
            engine: The engine that ``_resolve_query_engine()`` returned for the
                query.

        Returns:
            The query execution ID.

        Raises:
            KeyboardInterrupt: If interrupted while starting the query; see
                ``_start_execution()``.
            ProgrammingError: If the engine rejects a request option.
            NotSupportedError: If the engine has no execution parameters.
            DatabaseError: If the ``StartQueryExecution`` request fails.
        """
        request = self._build_execute_request(query, execution_parameters, options, engine)
        query_id = None
        # Athena does not return the ExecutionParameters of earlier executions,
        # so the cache cannot tell which parameters an execution ran with (#941).
        if not request.get("ExecutionParameters"):
            query_id = self._find_previous_query_id(
                query,
                options.work_group,
                cache_size=options.cache_size,
                cache_expiration_time=options.cache_expiration_time,
                engine=engine,
            )
        if query_id is None:
            query_id = self._start_execution(lambda: self._start_query_execution(request))
        return query_id

    def _start_query_execution(self, request: dict[str, Any]) -> str:
        """Send a ``StartQueryExecution`` request.

        Args:
            request: The request parameters.

        Returns:
            The query execution ID.

        Raises:
            DatabaseError: If the request fails.
        """
        try:
            response = retry_api_call(
                self._connection.client.start_query_execution,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            _logger.exception("Failed to execute query.")
            raise DatabaseError(*e.args) from e
        return cast(str, response.get("QueryExecutionId"))

    @abstractmethod
    def execute(
        self,
        operation: str,
        parameters: dict[str, Any] | list[str] | None = None,
        **kwargs,
    ):
        """Execute a SQL query.

        Args:
            operation: SQL query string.
            parameters: Query parameters.
            **kwargs: Execution options defined by the cursor implementation.
        """
        raise NotImplementedError  # pragma: no cover

    @abstractmethod
    def executemany(
        self,
        operation: str,
        seq_of_parameters: list[dict[str, Any] | list[str] | None],
        **kwargs,
    ) -> None:
        """Execute a SQL query once for each set of parameters.

        Args:
            operation: SQL query string.
            seq_of_parameters: Sequence of parameter sets.
            **kwargs: Execution options defined by the cursor implementation.
        """
        raise NotImplementedError  # pragma: no cover

    @abstractmethod
    def close(self) -> None:
        """Close the cursor."""
        raise NotImplementedError  # pragma: no cover

    def _cancel(self, query_id: str) -> None:
        """Stop a query execution with ``StopQueryExecution``.

        The request cleans up, so a stop scope does not stop its retries (see
        :func:`~pyathena.util.unstoppable_retries`).

        Args:
            query_id: The query execution ID.

        Raises:
            OperationalError: If the request fails.
        """
        request: dict[str, Any] = {"QueryExecutionId": query_id}
        try:
            with unstoppable_retries():
                retry_api_call(
                    self._connection.client.stop_query_execution,
                    config=self._retry_config,
                    logger=_logger,
                    **request,
                )
        except Exception as e:
            _logger.exception("Failed to cancel query.")
            raise OperationalError(*e.args) from e

    def setinputsizes(self, sizes):
        """Accept input sizes as DB API 2.0 requires, and ignore them.

        Args:
            sizes: Sequence of parameter types or sizes.

        Raises:
            ProgrammingError: If the cursor is closed.
        """
        self._ensure_open()

    def setoutputsize(self, size, column=None):
        """Accept a column buffer size as DB API 2.0 requires, and ignore it.

        Args:
            size: Buffer size for large columns.
            column: Index of the column the size applies to, or None for all
                large columns.

        Raises:
            ProgrammingError: If the cursor is closed.
        """
        self._ensure_open()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
