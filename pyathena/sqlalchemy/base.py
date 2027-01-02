"""Base SQLAlchemy dialect for Amazon Athena."""

from __future__ import annotations

import contextlib
import logging
import os
import re
import weakref
from collections.abc import Callable, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from re import Pattern
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    cast,
)

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import exc, schema, types, util
from sqlalchemy.engine import Engine, reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.engine.interfaces import ExecutionContext
from sqlalchemy.sql.compiler import (
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)

import pyathena
from pyathena.connection import Connection as AthenaConnection
from pyathena.cursor import Cursor
from pyathena.engine import ENGINE_DUCKDB, ENGINE_VERSION_3, get_engine_profile
from pyathena.error import OperationalError
from pyathena.formatter import (
    decimal_literal,
    duckdb_decimal_literal,
    duckdb_interval_literal,
    interval_literal,
    trino_quoted_identifier,
    trino_string_literal,
)
from pyathena.glue import GlueMetadataClient
from pyathena.sqlalchemy.compiler import (
    AthenaDDLCompiler,
    AthenaDuckDBDDLCompiler,
    AthenaDuckDBStatementCompiler,
    AthenaDuckDBTypeCompiler,
    AthenaStatementCompiler,
    AthenaTypeCompiler,
)
from pyathena.sqlalchemy.preparer import (
    AthenaDMLIdentifierPreparer,
    AthenaDuckDBIdentifierPreparer,
)
from pyathena.sqlalchemy.types import (
    TINYINT,
    AthenaArray,
    AthenaBinary,
    AthenaDate,
    AthenaDouble,
    AthenaFloat,
    AthenaInterval,
    AthenaJSON,
    AthenaMap,
    AthenaNumeric,
    AthenaStruct,
    AthenaTimestamp,
)
from pyathena.sqlalchemy.util import _HashableDict, _split_type_arguments
from pyathena.util import (
    THROTTLING_ERROR_CODES,
    RetryConfig,
    _get_error_code,
    _without_retries,
    override,
    strtobool,
)

if TYPE_CHECKING:
    from types import ModuleType

    from sqlalchemy import (
        URL,
        ClauseElement,
        Connection,
        PoolProxiedConnection,
    )
    from sqlalchemy.engine.interfaces import (
        DBAPIConnection,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
    )
    from sqlalchemy.sql.schema import SchemaItem

_logger = logging.getLogger(__name__)

# SQLAlchemy 2.1 adds CreateTableAs, which Select.into() returns.
_CreateTableAs: Any = getattr(schema, "CreateTableAs", None)


ischema_names: dict[str, type[Any]] = {
    "boolean": types.BOOLEAN,
    "float": types.FLOAT,
    "double": types.DOUBLE,
    "real": types.FLOAT,
    "tinyint": TINYINT,
    "smallint": types.SMALLINT,
    "integer": types.INTEGER,
    "int": types.INTEGER,
    "bigint": types.BIGINT,
    # DuckDB's names of types that Glue stores under another name, which its
    # information_schema still reports for the columns of a view.
    "utinyint": TINYINT,
    "usmallint": types.SMALLINT,
    "uinteger": types.INTEGER,
    "ubigint": types.BIGINT,
    "hugeint": types.DECIMAL,
    "uhugeint": types.DECIMAL,
    "timestamp_s": types.TIMESTAMP,
    "timestamp_ms": types.TIMESTAMP,
    "timestamp_ns": types.TIMESTAMP,
    "interval": types.String,
    "enum": types.String,
    "bit": types.String,
    "decimal": types.DECIMAL,
    "char": types.CHAR,
    "varchar": types.VARCHAR,
    "string": types.String,
    "date": types.DATE,
    "time": types.TIME,
    "timestamp": types.TIMESTAMP,
    # The names of the time zone types of Athena DuckDB, reflected with
    # timezone=True: Glue's name for a Hive table, and DuckDB's names in its
    # information_schema.
    "timestamptz": types.TIMESTAMP,
    "timestamp with time zone": types.TIMESTAMP,
    "time with time zone": types.TIME,
    "binary": types.BINARY,
    "varbinary": types.BINARY,
    # The names of a BLOB column of Athena DuckDB: Glue's for an Iceberg table,
    # and DuckDB's in its information_schema.
    "varbyte": types.BINARY,
    "blob": types.BINARY,
    "array": AthenaArray,
    "map": types.String,
    "struct": AthenaStruct,
    "row": AthenaStruct,
    "json": types.JSON,
    "uuid": types.String,
}


class _PingConnection:
    """A DBAPI connection whose ``cursor()`` opens an API cursor.

    ``AthenaDialect.do_ping()`` passes it to ``DefaultDialect.do_ping()``, so the ping
    does not run through the connection's default cursor class. Other attributes are
    those of the pinged connection, which ``is_disconnect()`` receives before
    SQLAlchemy 2.0.5.
    """

    def __init__(self, connection: Any) -> None:
        """Wrap the pinged connection.

        Args:
            connection: The pinged DBAPI connection, or the async adapter around one.
        """
        self._connection = connection

    def cursor(self) -> Any:
        """Open an API cursor on the pinged connection.

        Returns:
            The cursor, wrapped by the async adapter for an async connection.
        """
        return self._connection._internal_cursor(Cursor)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


@dataclass(frozen=True)
class _EngineSyntax:
    """How the dialect compiles SQL for, and reflects tables on, one Athena engine.

    Attributes:
        statement_compiler: The statement compiler class.
        ddl_compiler: The DDL compiler class.
        type_compiler_cls: The type compiler class.
        preparer: The identifier preparer class.
        supports_views: Whether the engine has views.
        supports_comments: Whether SQLAlchemy sets comments with separate statements.
        information_schema_columns: The columns of ``information_schema.columns``
            that give a column's position, name, type, comment, and whether it
            is a partition key.
        view_definitions_from_glue: Whether view definitions are read from AWS
            Glue instead of with ``SHOW CREATE VIEW``.
        json_parse_function: The function that makes a JSON value of JSON text,
            for the JSON elements of ARRAY parameters and literals.
        decimal_literal: The function that renders a ``Decimal`` inline.
        interval_literal: The function that renders a ``timedelta`` inline.
        interval_qualifier: The qualifier that follows the text of an INTERVAL
            literal of a value that is not a ``timedelta``.
    """

    statement_compiler: type[SQLCompiler]
    ddl_compiler: type[DDLCompiler]
    type_compiler_cls: type[GenericTypeCompiler]
    preparer: type[IdentifierPreparer]
    supports_views: bool
    supports_comments: bool
    information_schema_columns: str
    view_definitions_from_glue: bool
    json_parse_function: Literal["JSON_PARSE", "json"]
    decimal_literal: Callable[[Decimal], str]
    interval_literal: Callable[[timedelta], str]
    interval_qualifier: str


# The syntax of each engine, keyed by the name of its EngineProfile.
_ENGINE_SYNTAXES: dict[str, _EngineSyntax] = {
    ENGINE_VERSION_3.name: _EngineSyntax(
        statement_compiler=AthenaStatementCompiler,
        ddl_compiler=AthenaDDLCompiler,
        type_compiler_cls=AthenaTypeCompiler,
        preparer=AthenaDMLIdentifierPreparer,
        supports_views=True,
        # The DDL compiler writes comments into CREATE TABLE itself.
        supports_comments=False,
        information_schema_columns="ordinal_position, column_name, data_type, comment, extra_info",
        view_definitions_from_glue=False,
        json_parse_function="JSON_PARSE",
        decimal_literal=decimal_literal,
        interval_literal=interval_literal,
        interval_qualifier=" DAY TO SECOND",
    ),
    ENGINE_DUCKDB.name: _EngineSyntax(
        statement_compiler=AthenaDuckDBStatementCompiler,
        ddl_compiler=AthenaDuckDBDDLCompiler,
        type_compiler_cls=AthenaDuckDBTypeCompiler,
        preparer=AthenaDuckDBIdentifierPreparer,
        supports_views=True,
        supports_comments=True,
        # DuckDB has no partition information there.
        information_schema_columns=(
            "ordinal_position, column_name, data_type, column_comment, NULL AS extra_info"
        ),
        # Athena DuckDB has no SHOW CREATE VIEW; Glue keeps the SQL of its views.
        view_definitions_from_glue=True,
        # DuckDB has no json_parse(); its json() parses JSON text.
        json_parse_function="json",
        # DuckDB reads DECIMAL '...' as DECIMAL(18,3).
        decimal_literal=duckdb_decimal_literal,
        # DuckDB rejects DAY TO SECOND.
        interval_literal=duckdb_interval_literal,
        interval_qualifier="",
    ),
}


class AthenaDialect(DefaultDialect):
    """SQLAlchemy dialect for Amazon Athena.

    This dialect enables SQLAlchemy to communicate with Amazon Athena,
    allowing you to use SQLAlchemy's ORM and Core features with Athena
    as the backend database engine.

    The dialect handles Athena-specific SQL syntax, data type mapping,
    and schema reflection. It supports table creation with Athena-specific
    options like file format, compression, and partitioning.

    Connection URL Format:
        ``awsathena+rest://{access_key}:{secret_key}@athena.{region}.amazonaws.com/{schema}``

    Query Parameters:
        - s3_staging_dir: S3 location for query results (required without work_group)
        - work_group: Athena workgroup name
        - catalog_name: Data catalog name (default: AwsDataCatalog)
        - poll_interval: Query status polling interval in seconds

    Example:
        >>> from sqlalchemy import create_engine
        >>> engine = create_engine(
        ...     "awsathena+rest://:@athena.us-west-2.amazonaws.com/default"
        ...     "?s3_staging_dir=s3://my-bucket/athena-results/"
        ... )
        >>> with engine.connect() as conn:
        ...     result = conn.execute(text("SELECT * FROM my_table"))

    Dialect Options:
        Table-level options (prefix with ``awsathena_``):
            - location: S3 location for table data
            - compression: Compression format (SNAPPY, GZIP, etc.)
            - file_format: File format (PARQUET, ORC, etc.)
            - row_format: Row format specification
            - tblproperties: Table properties dictionary

        Column-level options:
            - partition: Mark column as partition key
            - cluster: Mark column as clustering key

    Engines:
        The dialect compiles SQL for the engine that the connection's queries
        run on: Athena engine version 3, or Athena DuckDB. The first connection
        of a SQLAlchemy engine decides it, as ``pyathena.connect()`` resolves
        the engine of a query: from ``engine_version``, else from the
        workgroup with ``GetWorkGroup``. With ``engine_version`` in the URL
        query, statements compiled before any connection use that engine too;
        otherwise they use Athena engine version 3. A later connection that
        resolves another engine fails, so a workgroup whose engine changes
        needs a new SQLAlchemy engine.

    See Also:
        SQLAlchemy Dialects:
        https://docs.sqlalchemy.org/en/20/dialects/
    """

    name: str = "awsathena"
    preparer: type[IdentifierPreparer] = AthenaDMLIdentifierPreparer
    statement_compiler: type[SQLCompiler] = AthenaStatementCompiler
    ddl_compiler: type[DDLCompiler] = AthenaDDLCompiler
    type_compiler_cls: ClassVar[type[GenericTypeCompiler]] = AthenaTypeCompiler
    # The cursor renders bound values into the statement with its formatter.
    default_paramstyle: str = "pyformat"
    max_identifier_length: int = 255
    cte_follows_insert: bool = True
    supports_alter: bool = False
    supports_pk_autoincrement: bool | None = False
    supports_default_values: bool = False
    supports_empty_insert: bool = False
    supports_multivalues_insert: bool = True
    # Render executemany inserts as multi-row INSERT statements. Athena has no
    # RETURNING, so batching must also apply to inserts without it. The page
    # size keeps typical rows well below Athena's 262,144-byte query limit.
    use_insertmanyvalues: bool = True
    use_insertmanyvalues_wo_returning: bool = True
    insertmanyvalues_page_size: int = 100
    # Coerce these options from engine_from_config string values.
    engine_config_types: Mapping[str, Any] = util.immutabledict(
        {
            **DefaultDialect.engine_config_types,
            "insertmanyvalues_page_size": util.asint,
            "use_insertmanyvalues": util.asbool,
        }
    )
    supports_sane_rowcount: bool = True
    supports_sane_multi_rowcount: bool = True
    supports_native_decimal: bool = True
    supports_native_boolean: bool = True
    supports_unicode_statements: bool | None = True
    supports_unicode_binds: bool | None = True
    supports_statement_cache: bool = True
    returns_unicode_strings: bool | None = True
    description_encoding: bool | None = None
    postfetch_lastrowid: bool = False
    construct_arguments: list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None = [  # noqa: RUF012
        (
            schema.Table,
            {
                "location": None,
                "compression": None,
                "row_format": None,
                "file_format": None,
                "serdeproperties": None,
                "tblproperties": None,
                "bucket_count": None,
            },
        ),
        (
            schema.Column,
            {
                "partition": False,
                "partition_transform": None,
                "partition_transform_bucket_count": None,
                "partition_transform_truncate_length": None,
                "cluster": False,
            },
        ),
        *([(_CreateTableAs, {"properties": None})] if _CreateTableAs is not None else []),
    ]

    colspecs: dict[type[Any], type[Any]] = {  # noqa: RUF012
        types.LargeBinary: AthenaBinary,
        types.BINARY: AthenaBinary,
        types.VARBINARY: AthenaBinary,
        types.ARRAY: AthenaArray,
        types.Date: AthenaDate,
        types.DateTime: AthenaTimestamp,
        types.Double: AthenaDouble,
        types.Float: AthenaFloat,
        types.Interval: AthenaInterval,
        types.JSON: AthenaJSON,
        types.Numeric: AthenaNumeric,
    }

    ischema_names: dict[str, type[Any]] = ischema_names

    # The engine that the dialect compiles for; see _set_engine().
    _engine_name: str = ENGINE_VERSION_3.name
    _engine_syntax: _EngineSyntax = _ENGINE_SYNTAXES[ENGINE_VERSION_3.name]
    # Whether a connection has decided the engine, in initialize().
    _engine_connected: bool = False

    _connect_options: dict[str, Any] = {}  # type: ignore[override]  # noqa: RUF012
    _pattern_column_type: Pattern[str] = re.compile(r"^([a-zA-Z]+)(?:$|[\(|<](.+)[\)|>]$)")
    # Metadata failures that information_schema answers better than a retry.
    # Throttling, because one query costs less than the retry ladder, and a
    # MetadataException that survived unwrapping, because a federated catalog
    # reports a missing table in its connector's words rather than in Glue's
    # EntityNotFoundException envelope.
    _FALLBACK_ERROR_CODES: tuple[str, ...] = (*THROTTLING_ERROR_CODES, "MetadataException")

    # Engine options that the connection URL query can also set.
    _URL_ENGINE_OPTIONS: tuple[str, ...] = ("insertmanyvalues_page_size", "use_insertmanyvalues")

    def __init__(self, json_deserializer=None, json_serializer=None, **kwargs):
        """Initialize the dialect.

        Args:
            json_deserializer: Callable used to deserialize JSON values, or
                ``None`` for the default.
            json_serializer: Callable used to serialize JSON values, or ``None``
                for the default.
            **kwargs: Keyword arguments forwarded to ``DefaultDialect.__init__``.
                Those that are URL engine options take precedence over the same
                options in the connection URL query. The dialect always uses
                the ``pyformat`` paramstyle, so a ``paramstyle`` given here or
                set on the DB API module is not used.
        """
        kwargs["paramstyle"] = self.default_paramstyle
        DefaultDialect.__init__(self, **kwargs)
        self._json_deserializer = json_deserializer
        self._json_serializer = json_serializer
        # create_engine passes only the options its caller gave; those take
        # precedence over the same options in the URL query.
        self._explicit_engine_options = frozenset(
            name for name in self._URL_ENGINE_OPTIONS if name in kwargs
        )
        # The cursor options of the connection that initializes the dialect,
        # read in initialize(), and the arguments of the connections that
        # connect() creates until then, by connection identity. An entry holds its
        # connection weakly and goes with it, so a dialect that is never
        # initialized keeps no closed connections.
        self._connected = False
        self._connection_arguments: dict[int, tuple[weakref.ref[Any], dict[str, Any]]] = {}
        self._connection_s3_staging_dir: str | None = None
        self._connection_catalog_name: str | None = None

    def _set_engine(self, name: str) -> None:
        """Compile SQL for, and reflect tables on, an engine.

        Args:
            name: The name of the engine's ``EngineProfile``.
        """
        syntax = _ENGINE_SYNTAXES[name]
        self._engine_name = name
        self._engine_syntax = syntax
        self.statement_compiler = syntax.statement_compiler
        self.ddl_compiler = syntax.ddl_compiler
        self.type_compiler_instance = self.type_compiler = syntax.type_compiler_cls(self)
        self.preparer = syntax.preparer
        self.identifier_preparer = syntax.preparer(self)
        self.supports_views = syntax.supports_views
        self.supports_comments = syntax.supports_comments

    def _connection_engine_name(self, dbapi_connection: Any) -> str:
        """Return the engine of the queries of a connection's default cursor.

        Args:
            dbapi_connection: The PyAthena connection, or the async adapter around one.

        Returns:
            The name of the engine's ``EngineProfile``.

        Raises:
            OperationalError: If ``GetWorkGroup`` failed in a way that a later
                request may not, such as throttling.
        """
        # As the cursor does, a query without a workgroup targets primary.
        work_group = self._cursor_option(dbapi_connection, "work_group") or "primary"
        profile, final = dbapi_connection._lookup_engine_profile(work_group)
        if not final:
            raise OperationalError(
                f"Failed to get the engine of workgroup {work_group!r}. "
                "Connect again, or pass engine_version in the connection URL to choose "
                "the engine without GetWorkGroup."
            )
        return cast(str, profile.name)

    @override
    def on_connect(self) -> Callable[[Any], None] | None:
        def check_engine(dbapi_connection: Any) -> None:
            # SQLAlchemy calls this before initialize() on the first connection,
            # which decides the engine.
            if not self._engine_connected:
                return
            name = self._connection_engine_name(dbapi_connection)
            if name != self._engine_name:
                raise OperationalError(
                    f"The connection runs queries on {name!r}, but this SQLAlchemy engine "
                    f"compiles them for {self._engine_name!r}, the engine of its first "
                    "connection. Create a new SQLAlchemy engine after the engine of the "
                    "workgroup changes."
                )

        return check_engine

    @classmethod
    @override
    def import_dbapi(cls) -> ModuleType:
        return pyathena

    @classmethod
    @override
    def dbapi(cls) -> ModuleType:  # type: ignore[override]
        return pyathena

    def _raw_connection(self, connection: Engine | Connection) -> PoolProxiedConnection:
        if isinstance(connection, Engine):
            return connection.raw_connection()
        return connection.connection

    @override
    def create_connect_args(self, url: URL) -> tuple[tuple[str], MutableMapping[str, Any]]:
        # Connection string format:
        #   awsathena+rest://
        #   {aws_access_key_id}:{aws_secret_access_key}@athena.{region_name}.amazonaws.com:443/
        #   {schema_name}?s3_staging_dir={s3_staging_dir}&...
        return cast(tuple[str], ()), self._create_connect_args(url)

    def _create_connect_args(self, url: URL) -> dict[str, Any]:
        """Build ``pyathena.connect()`` arguments from a SQLAlchemy URL.

        Query parameters are passed through, with the known boolean, integer
        and float options converted from their string form. The
        ``insertmanyvalues_page_size`` and ``use_insertmanyvalues`` parameters
        configure this dialect instead and are not passed through; the same
        options given to ``create_engine`` take precedence.

        Args:
            url: The SQLAlchemy URL.

        Returns:
            The connection arguments.
        """
        opts: dict[str, Any] = {
            "aws_access_key_id": url.username if url.username else None,
            "aws_secret_access_key": url.password if url.password else None,
            "region_name": re.sub(
                r"^athena\.([a-z0-9-]+)\.amazonaws\.(com|com.cn)$", r"\1", url.host
            )
            if url.host
            else None,
            "schema_name": url.database if url.database else "default",
        }
        opts.update(url.query)
        if "verify" in opts:
            verify = opts["verify"]
            # If a ValueError occurs, it is probably the file name of the CA certificate being used.
            with contextlib.suppress(ValueError):
                verify = strtobool(verify)
            opts.update({"verify": verify})
        if "use_ssl" in opts:
            opts.update({"use_ssl": strtobool(opts["use_ssl"])})
        if "duration_seconds" in opts:
            opts.update({"duration_seconds": int(opts["duration_seconds"])})
        if "poll_interval" in opts:
            opts.update({"poll_interval": float(opts["poll_interval"])})
        if "kill_on_interrupt" in opts:
            opts.update({"kill_on_interrupt": strtobool(opts["kill_on_interrupt"])})
        if "result_reuse_enable" in opts:
            opts.update({"result_reuse_enable": strtobool(opts["result_reuse_enable"])})
        if "glue_metadata_fallback" in opts:
            opts.update({"glue_metadata_fallback": strtobool(opts["glue_metadata_fallback"])})
        if "result_reuse_minutes" in opts:
            opts.update({"result_reuse_minutes": int(opts["result_reuse_minutes"])})
        # Remove these URL options even when an explicit create_engine value
        # overrides them, and parse them only when they apply.
        page_size = opts.pop("insertmanyvalues_page_size", None)
        if (
            page_size is not None
            and "insertmanyvalues_page_size" not in self._explicit_engine_options
        ):
            self.insertmanyvalues_page_size = int(page_size)
        use_insertmanyvalues = opts.pop("use_insertmanyvalues", None)
        if (
            use_insertmanyvalues is not None
            and "use_insertmanyvalues" not in self._explicit_engine_options
        ):
            self.use_insertmanyvalues = strtobool(use_insertmanyvalues)
        # The engine of the connections, so that statements compiled before the
        # first connection use it; an unknown name fails in connect(). Once a
        # connection has decided the engine, the URL does not change it.
        profile = get_engine_profile(opts.get("engine_version"))
        if profile is not None and not self._engine_connected:
            self._set_engine(profile.name)
        # The DDL compiler reads the URL's options until the dialect is
        # initialized, and from then on the arguments of the initializing
        # connection if the dialect created it (see initialize()). A copy,
        # so that neither driver dialects, which call this method and then add
        # to the returned dict, nor SQLAlchemy versions that update it with
        # connect_args change it.
        if not self._connected:
            self._connect_options = dict(opts)
        return opts

    @override
    def connect(self, *cargs: Any, **cparams: Any) -> DBAPIConnection:
        # SQLAlchemy passes the URL's options merged with connect_args and with
        # the changes of do_connect event handlers. initialize() takes those
        # of the connection that it initializes the dialect with.
        connection = super().connect(*cargs, **cparams)
        if not self._connected:
            # The callback removes the entry before the connection's identity
            # can be reused.
            arguments, key = self._connection_arguments, id(connection)
            arguments[key] = (weakref.ref(connection, lambda _: arguments.pop(key, None)), cparams)
        return connection

    @staticmethod
    def _cursor_option(raw_connection: PoolProxiedConnection, name: str) -> Any:
        """Return a cursor option, letting ``cursor_kwargs`` override the connection default."""
        return raw_connection.cursor_kwargs.get(name, getattr(raw_connection, name))

    @override
    def initialize(self, connection: Connection) -> None:
        # SQLAlchemy's listener on the pool's connect event calls this for new
        # connections until a call succeeds. From then on, DDL uses that
        # connection's staging directory and catalog, which its cursor_kwargs
        # override, also when creator= or a do_connect handler returns a
        # connection that differs from the connection options. They
        # are read first, so that a connection without them changes no dialect
        # state. The DDL options are the arguments that connect() created the
        # connection with; one that the dialect did not create, such as one
        # that creator= returns, leaves the URL's.
        raw_connection = self._raw_connection(connection)
        # The connection decides the engine first. A failure here leaves the
        # engine undecided, and SQLAlchemy initializes the dialect again on the
        # next connection.
        self._set_engine(self._connection_engine_name(raw_connection.dbapi_connection))
        self._engine_connected = True
        s3_staging_dir = self._cursor_option(raw_connection, "s3_staging_dir") or None
        catalog_name = self._cursor_option(raw_connection, "catalog_name")
        created = self._connection_arguments.pop(id(raw_connection.dbapi_connection), None)
        # super() sets default_schema_name before checks that can raise, such
        # as the label_length check; a connection that fails them leaves none.
        default_schema_name = self.default_schema_name
        try:
            super().initialize(connection)
        except BaseException:
            self.default_schema_name = default_schema_name
            raise
        self._connection_s3_staging_dir = s3_staging_dir
        self._connection_catalog_name = catalog_name
        if created is not None:
            self._connect_options = created[1]
        self._connected = True
        self._connection_arguments.clear()

    @property
    def default_s3_staging_dir(self) -> str | None:
        """The S3 staging directory of the cursors that run the engine's statements.

        Once the dialect is initialized, it is the staging directory of the
        connection that initialized it, normally the engine's first, which
        ``connect_args`` can set. Before that, it comes from the
        ``s3_staging_dir`` option of the connection URL, else from the
        ``AWS_ATHENA_S3_STAGING_DIR`` environment variable, and an empty
        string, which a ``URL`` object can give, disables it. A dialect without
        connection options, such as one that no engine created or a mock
        engine's, has none.

        Returns:
            The staging directory, or ``None`` when there is none.
        """
        if self._connected:
            return self._connection_s3_staging_dir
        # A dialect that no engine created has no connection options, and the
        # environment variable alone does not give it a staging directory.
        if not self._connect_options:
            return None
        s3_staging_dir = self._connect_options.get("s3_staging_dir")
        if s3_staging_dir is None:
            s3_staging_dir = os.getenv(AthenaConnection._ENV_S3_STAGING_DIR)
        return cast(str | None, s3_staging_dir) or None

    @property
    def default_catalog_name(self) -> str | None:
        """The catalog of the cursors that run the engine's statements.

        Once the dialect is initialized, it is the catalog of the connection
        that initialized it, normally the engine's first, which
        ``connect_args`` can set. Before that, it comes from the
        ``catalog_name`` option of the connection URL.

        Returns:
            The catalog name, or ``None`` when none is given, such as before
            the dialect is initialized when the URL has no ``catalog_name``,
            or when ``cursor_kwargs`` set it to ``None``.
        """
        if self._connected:
            return self._connection_catalog_name
        return cast(str | None, self._connect_options.get("catalog_name"))

    @property
    def _ddl_schema_name(self) -> str:
        """The schema in the location of a table that DDL leaves without one.

        It is ``default_schema_name`` once the dialect is initialized. Before
        that, it is the ``schema_name`` that the connection URL gives, or
        Athena's ``default`` database.
        """
        return self.default_schema_name or self._connect_options.get("schema_name") or "default"

    @classmethod
    def _reflection_schema(cls, raw_connection: PoolProxiedConnection, schema: str | None) -> str:
        """Return the schema that a reflection call reads.

        Without an explicit schema, it is the database that statements run in:
        the cursor's ``schema_name``, which ``cursor_kwargs`` can override, or
        Athena's ``default`` database when the cursor has none.

        Args:
            raw_connection: The pooled DB-API connection.
            schema: The schema passed to the reflection call, if any.

        Returns:
            The schema name.
        """
        return schema or cls._cursor_option(raw_connection, "schema_name") or "default"

    @override
    def _get_default_schema_name(self, connection: Connection) -> str:
        # DefaultDialect.initialize() calls this before checks that can still
        # fail, such as the label_length check. The default schema is the
        # database that unqualified statements and reflection without a schema
        # use on that connection; no query is needed to find it.
        return self._reflection_schema(self._raw_connection(connection), None)

    @staticmethod
    def _fold_table_name(catalog: str | None, name: str) -> str:
        """Glue lowercases table names, so ``AwsDataCatalog`` lookups fold case.

        Without a catalog, a lookup reads ``AwsDataCatalog``.
        """
        return name.lower() if (catalog or "awsdatacatalog").lower() == "awsdatacatalog" else name

    @reflection.cache
    def _get_schemas(self, connection, **kw):
        raw_connection = self._raw_connection(connection)
        catalog = self._cursor_option(raw_connection, "catalog_name")
        with raw_connection.driver_connection.cursor() as cursor:  # type: ignore[union-attr]
            try:
                return cursor.list_databases(catalog)
            except pyathena.error.OperationalError as e:
                if _get_error_code(e.__cause__ or e) == "InvalidRequestException":
                    return []
                raise

    def _get_table(self, connection, table_name: str, schema: str | None = None, **kw):
        raw_connection = self._raw_connection(connection)
        catalog = self._cursor_option(raw_connection, "catalog_name")
        schema = self._reflection_schema(raw_connection, schema)
        name = self._fold_table_name(catalog, str(table_name))
        # Key by the metadata request, not the reflection method's arguments.
        # Listings and individual lookups share positive results in this Inspector.
        info_cache = kw.get("info_cache")
        if info_cache is None:
            info_cache = {}
        cache_key = ("pyathena_table_metadata", catalog, schema, name)
        metadata = info_cache.get(cache_key)
        if metadata is not None:
            return metadata
        try:
            with raw_connection.driver_connection.cursor() as cursor:  # type: ignore[union-attr]
                metadata = self._lookup_table(cursor, schema, name, table_name)
        except pyathena.error.OperationalError as e:
            # A federated catalog reports a missing table in its connector's own
            # words, so ask information_schema whether it exists, as column
            # reflection does. Throttling still propagates: the query cannot
            # supply a comment or options, only absence.
            code = _get_error_code(e.__cause__ or e, unwrap_metadata=True)
            if not self._is_connector_error(code, catalog):
                raise
            # Columns already reflected from information_schema show the table exists.
            columns_key = ("pyathena_information_schema_columns", catalog, schema, name)
            if info_cache.get(columns_key) is not None or (
                self._columns_from_information_schema(raw_connection, schema, name)
            ):
                raise
            raise exc.NoSuchTableError(table_name) from e
        info_cache[cache_key] = metadata
        return metadata

    @staticmethod
    def _lookup_table(cursor: Any, schema: str | None, name: str, table_name: str) -> Any:
        """Fetch one table's metadata, raising ``NoSuchTableError`` when it is absent."""
        try:
            # GetTableMetadata limits table names to 128 characters, while
            # Athena SQL and ListTableMetadata support longer table names.
            if len(table_name) > 128:
                lowered = name.lower()
                expression = re.escape(lowered)
                # ListTableMetadata limits its regex filter to 256 characters.
                # Unusual catalog names can exceed that after regex escaping.
                listed = cursor.list_table_metadata(
                    schema_name=schema,
                    expression=expression if len(expression) <= 256 else None,
                    logging_=False,
                )
                metadata = next(
                    (m for m in listed if m.name is not None and m.name.lower() == lowered),
                    None,
                )
                if metadata is None:
                    raise exc.NoSuchTableError(table_name)
                return metadata
            return cursor.get_table_metadata(table_name, schema_name=schema, logging_=False)
        except pyathena.error.OperationalError as e:
            if _get_error_code(e.__cause__ or e, unwrap_metadata=True) == (
                "EntityNotFoundException"
            ):
                raise exc.NoSuchTableError(table_name) from e
            raise

    def _get_columns(self, connection, table_name: str, schema: str | None = None, **kw):
        raw_connection = self._raw_connection(connection)
        catalog = self._cursor_option(raw_connection, "catalog_name")
        schema = self._reflection_schema(raw_connection, schema)
        name = self._fold_table_name(catalog, str(table_name))
        info_cache = kw.get("info_cache")
        if info_cache is None:
            info_cache = {}
        # Columns already reflected from information_schema stay in use until
        # Inspector.clear_cache(), even if a later listing seeds full metadata.
        columns_key = ("pyathena_information_schema_columns", catalog, schema, name)
        columns = info_cache.get(columns_key)
        if columns is not None:
            return columns
        metadata_key = ("pyathena_table_metadata", catalog, schema, name)
        metadata = info_cache.get(metadata_key)
        if metadata is not None:
            return self._columns_from_metadata(metadata)
        # A metadata request the fallback can answer switches to
        # information_schema at once instead of waiting out the retry policy; the
        # query answers existence and columns, while table comments and options
        # still need the API. Other retryable codes keep the connection's policy.
        # A retry_config given in cursor_kwargs replaces that policy entirely, so
        # its own retries still run before the fallback.
        if "retry_config" in raw_connection.cursor_kwargs:
            retry_config = raw_connection.cursor_kwargs["retry_config"]
        else:
            retry_config = self._without_fallback_retries(
                raw_connection.retry_config  # type: ignore[union-attr]
            )
        with raw_connection.driver_connection.cursor(  # type: ignore[union-attr]
            retry_config=retry_config
        ) as cursor:
            try:
                metadata = self._lookup_table(cursor, schema, name, table_name)
            except pyathena.error.OperationalError as e:
                code = _get_error_code(e.__cause__ or e, unwrap_metadata=True)
                if not self._is_fallback_error(code, catalog):
                    raise
                _logger.warning(
                    f"Table metadata request for {table_name} failed with {code}; "
                    "reflecting columns from information_schema."
                )
                columns = self._columns_from_information_schema(raw_connection, schema, name)
                if not columns:
                    raise exc.NoSuchTableError(table_name) from e
                info_cache[columns_key] = columns
                return columns
        info_cache[metadata_key] = metadata
        return self._columns_from_metadata(metadata)

    @staticmethod
    def _is_fallback_error(code: str | None, catalog: str | None) -> bool:
        """Whether the information_schema fallback answers this failed request.

        The codes are those in ``_FALLBACK_ERROR_CODES``: throttling always, as
        one query costs less than the retry ladder, and a ``MetadataException``
        where ``_is_connector_error`` accepts it.
        """
        return code in THROTTLING_ERROR_CODES or AthenaDialect._is_connector_error(code, catalog)

    @staticmethod
    def _is_connector_error(code: str | None, catalog: str | None) -> bool:
        """Whether ``information_schema`` may decide absence for this error.

        A ``MetadataException`` that survived unwrapping only outside the Glue
        Data Catalog. Glue states missing tables and permission failures in an
        envelope this client recognizes, so an unrecognized one there has an
        unknown cause, and answering it from ``information_schema`` would report
        a table the caller merely cannot see as absent. A federated catalog has
        no such envelope: it reports a missing table in its connector's own
        words, which cannot be recognized at all.
        """
        return (
            code == "MetadataException"
            and (catalog or "awsdatacatalog").lower() != "awsdatacatalog"
        )

    @classmethod
    def _without_fallback_retries(cls, retry_config: RetryConfig) -> RetryConfig:
        """Copy a policy without the codes the information_schema fallback answers.

        Retrying those spends the policy's whole budget on a question one query
        settles; specific wrapped Glue codes stay retryable.

        Args:
            retry_config: The connection's retry policy.

        Returns:
            A new policy without ``_FALLBACK_ERROR_CODES``.
        """
        return _without_retries(retry_config, cls._FALLBACK_ERROR_CODES)

    @staticmethod
    def _internal_cursor(raw_connection: PoolProxiedConnection) -> Any:
        """Open an API cursor for the queries this dialect parses itself.

        Reflection reads these rows directly, so they must not arrive in the
        result format chosen for user queries: ``ArrowCursor``, ``PandasCursor``,
        ``PolarsCursor``, and their variants can report a NULL or blank value as
        NaN, as an empty string, or as a dropped row, depending on the cursor and
        on UNLOAD.

        The converter is pinned too: a connection-level one chosen for one of those
        cursors would otherwise be applied to this one.

        The async connection adapter maps ``Cursor`` to its own counterpart and
        returns its wrapper, so this is typed by the interface used here rather
        than by the class requested.
        """
        return raw_connection.driver_connection._internal_cursor(Cursor)  # type: ignore[union-attr]

    @override
    def do_ping(self, dbapi_connection: DBAPIConnection) -> bool:
        # When unload is enabled in the default cursor, SELECT 1 is wrapped in UNLOAD
        # which Athena rejects with MISSING_COLUMN_NAME because the column is unnamed.
        # Using the plain cursor here performs the SELECT without the UNLOAD.
        # The ping still runs in DefaultDialect.do_ping(), which before SQLAlchemy 2.0.5
        # is also where a failed ping is checked for a disconnect.
        return super().do_ping(cast("DBAPIConnection", _PingConnection(dbapi_connection)))

    def _column(self, name: str | None, type_: str, comment: str | None, partition: bool | None):
        return {
            "name": name,
            "type": self._get_column_type(type_),
            "nullable": True,
            "default": None,
            "autoincrement": False,
            # An empty comment is no comment, whichever path reported it.
            "comment": comment or None,
            "dialect_options": {"awsathena_partition": partition},
        }

    def _columns_from_metadata(self, metadata: Any):
        return [self._column(c.name, c.type, c.comment, None) for c in metadata.columns] + [
            self._column(c.name, c.type, c.comment, True) for c in metadata.partition_keys
        ]

    def _columns_from_information_schema(
        self, raw_connection: PoolProxiedConnection, schema: str | None, table_name: str
    ):
        # Athena resolves identifiers case-insensitively and information_schema
        # reports lowercase names; plain equality keeps the filter pushed down.
        # The answer must reflect the catalog now, so query result reuse is off.
        schema_literal = trino_string_literal(str(schema).lower())
        table_literal = trino_string_literal(table_name.lower())
        with self._internal_cursor(raw_connection) as cursor:
            cursor.execute(
                f"SELECT {self._engine_syntax.information_schema_columns} "
                "FROM information_schema.columns "
                f"WHERE table_schema = {schema_literal} AND table_name = {table_literal}",
                result_reuse_enable=False,
            )
            rows = cursor.fetchall()
        # Sort here: the query has no ORDER BY, so its result order is Athena's.
        return [
            self._column(
                column_name,
                # Athena exposes Hive STRING as unbounded VARCHAR in information_schema.
                "string" if data_type.lower() == "varchar" else data_type,
                comment,
                extra_info == "partition key" or None,
            )
            for _, column_name, data_type, comment, extra_info in sorted(
                rows, key=lambda row: int(row[0])
            )
        ]

    def _get_tables(self, connection, schema: str | None = None, **kw):
        raw_connection = self._raw_connection(connection)
        catalog = self._cursor_option(raw_connection, "catalog_name")
        schema = self._reflection_schema(raw_connection, schema)
        info_cache = kw.get("info_cache")
        if info_cache is None:
            info_cache = {}
        cache_key = ("pyathena_table_metadata_list", catalog, schema)
        tables = info_cache.get(cache_key)
        if tables is not None:
            return tables
        with raw_connection.driver_connection.cursor() as cursor:  # type: ignore[union-attr]
            tables = cursor.list_table_metadata(schema_name=schema)
        info_cache[cache_key] = tables
        for metadata in tables:
            if metadata.name is None:
                continue
            name = self._fold_table_name(catalog, metadata.name)
            # Preserve earlier reflection results until Inspector.clear_cache().
            info_cache.setdefault(("pyathena_table_metadata", catalog, schema, name), metadata)
        return tables

    @override
    def get_schema_names(self, connection, **kw):
        schemas = self._get_schemas(connection, **kw)
        return [s.name for s in schemas]

    @override
    def get_table_names(self, connection: Connection, schema: str | None = None, **kw):
        # Tables created by Athena are always classified as `EXTERNAL_TABLE`,
        # but Athena can also query tables classified as `MANAGED_TABLE`, `EXTERNAL`, or `customer`.
        # Managed Tables are created by default when creating tables via Spark when
        # Glue has been enabled as the Hive Metastore for Elastic Map Reduce (EMR) clusters.
        # With Athena Federation, tables in the database that are connected to Athena via lambda
        # function, is classified as `EXTERNAL` and fully queryable
        tables = self._get_tables(connection, schema, **kw)
        return [
            t.name
            for t in tables
            if t.table_type in ["EXTERNAL_TABLE", "MANAGED_TABLE", "EXTERNAL", "customer"]
        ]

    @override
    def get_view_names(self, connection: Connection, schema: str | None = None, **kw):
        tables = self._get_tables(connection, schema, **kw)
        return [t.name for t in tables if t.table_type == "VIRTUAL_VIEW"]

    @override
    def get_table_comment(
        self, connection: Connection, table_name: str, schema: str | None = None, **kw
    ):
        metadata = self._get_table(connection, table_name, schema=schema, **kw)
        # An empty comment is no comment here too; the DDL compiler skips one.
        return {"text": metadata.comment or None}

    @override
    def get_table_options(
        self, connection: Connection, table_name: str, schema: str | None = None, **kw
    ):
        metadata = self._get_table(connection, table_name, schema=schema, **kw)
        # TODO The metadata retrieved from the API does not seem to include bucketing information.
        return {
            "awsathena_location": metadata.location,
            "awsathena_compression": metadata.compression,
            "awsathena_row_format": metadata.row_format,
            "awsathena_file_format": metadata.file_format,
            "awsathena_serdeproperties": _HashableDict(metadata.serde_properties),
            "awsathena_tblproperties": _HashableDict(metadata.table_properties),
        }

    @override
    @reflection.cache
    def has_table(self, connection: Connection, table_name: str, schema: str | None = None, **kw):
        try:
            return bool(self.get_columns(connection, table_name, schema, **kw))
        except exc.NoSuchTableError:
            return False

    @override
    @reflection.cache
    def get_view_definition(
        self, connection: Connection, view_name: str, schema: str | None = None, **kw
    ):
        raw_connection = self._raw_connection(connection)
        schema = self._reflection_schema(raw_connection, schema)
        if self._engine_syntax.view_definitions_from_glue:
            return self._view_definition_from_glue(raw_connection, schema, view_name)
        query = (
            f"SHOW CREATE VIEW {trino_quoted_identifier(schema)}."
            f"{trino_quoted_identifier(view_name)};"
        )
        with self._internal_cursor(raw_connection) as cursor:
            try:
                cursor.execute(query)
            except pyathena.error.OperationalError as e:
                # Athena runs SHOW CREATE VIEW for a missing view and fails the
                # query, which the cursor reports without an underlying API
                # error. execute() also fetches the first result page, and a
                # failed API call there carries its error as the cause: that is
                # a failed read of a view that exists, not a missing one. Any
                # query that ends without success is still read as absence, as
                # before; its state is not kept and its error codes do not
                # single out a missing view.
                if e.__cause__ is not None:
                    raise
                raise exc.NoSuchTableError(f"{schema}.{view_name}") from e
            rows = cursor.fetchall()
        # Athena returns the definition one line per row and blank lines as
        # empty values, which are part of the definition.
        return "\n".join(row[0] or "" for row in rows)

    def _view_definition_from_glue(
        self, raw_connection: PoolProxiedConnection, schema: str | None, view_name: str
    ) -> str:
        """Read a view's SQL from AWS Glue.

        Args:
            raw_connection: The pooled connection.
            schema: The view's schema.
            view_name: The view name.

        Returns:
            The SQL that created the view, without ``CREATE VIEW``.

        Raises:
            NoSuchTableError: If there is no such view.
            NotImplementedError: If Glue does not hold the catalog.
            OperationalError: If the Glue request fails otherwise.
        """
        # Without a catalog, the view is read from AwsDataCatalog, as other lookups are.
        catalog = self._cursor_option(raw_connection, "catalog_name") or "AwsDataCatalog"
        if not GlueMetadataClient.supports(catalog):
            raise NotImplementedError(
                f"View definitions are read from AWS Glue, which does not hold {catalog!r}."
            )
        name = self._fold_table_name(catalog, view_name)
        try:
            text = raw_connection._get_view_text(catalog, schema, name)
        except ClientError as e:
            if _get_error_code(e) == "EntityNotFoundException":
                raise exc.NoSuchTableError(f"{schema}.{view_name}") from e
            raise OperationalError(*e.args) from e
        except BotoCoreError as e:
            raise OperationalError(*e.args) from e
        if text is None:
            raise exc.NoSuchTableError(f"{schema}.{view_name}")
        return cast(str, text)

    @override
    @reflection.cache
    def get_columns(self, connection: Connection, table_name: str, schema: str | None = None, **kw):
        return self._get_columns(connection, table_name, schema=schema, **kw)

    def _get_column_type(self, type_: str, _nested: bool = False):
        """Map an Athena column type string to a SQLAlchemy type.

        Accepts both the Hive (``struct<a:int>``, ``map<int,int>``) and the
        Trino (``row(a integer)``, ``map(integer, integer)``) spellings, and
        parses the element, key, value, and field types of ARRAY, MAP, and
        STRUCT/ROW types.

        Args:
            type_: The column type reported by Athena.
            _nested: Whether ``type_`` is nested in another type. A nested MAP
                or STRUCT/ROW that cannot be parsed raises, so that the
                enclosing type is reported as unrecognized.

        Returns:
            The SQLAlchemy type. A type name that is not recognized, such as
            ``foo`` in ``struct<a:foo>``, becomes ``NullType`` in place with a
            warning. A type that cannot be parsed, such as ``map<int>`` or
            ``varchar(x)``, makes its innermost enclosing ARRAY ``NullType``
            with a warning; without an enclosing ARRAY, a top-level MAP or
            STRUCT/ROW becomes ``NullType`` instead.

        Raises:
            ValueError: If a type cannot be parsed and neither an enclosing
                ARRAY nor a top-level MAP or STRUCT/ROW handles it, for example
                a top-level ``varchar(x)`` or a nested ``map<int>``.
            TypeError: In the same case, for a DECIMAL type with more
                arguments than SQLAlchemy's ``DECIMAL`` accepts.
        """
        type_ = type_.strip()
        # DuckDB writes an ARRAY type as item[], or item[n] with a fixed size.
        array = re.fullmatch(r"(.+)\[\d*\]", type_, re.DOTALL)
        if array:
            try:
                return AthenaArray(self._get_column_type(array.group(1), _nested=True))
            except (TypeError, ValueError):
                util.warn(f"Did not recognize type '{type_}'")
                return types.NullType()
        match = self._pattern_column_type.match(type_)
        if match:
            name = match.group(1).lower()
            length = match.group(2)
            # Hive writes struct<name:type>; Trino row(name type) and DuckDB
            # STRUCT(name type) separate a field's name from its type by a space.
            hive_syntax = type_[match.end(1)] == "<" if length else False
        else:
            name = type_.lower()
            length = None
            hive_syntax = False

        # Glue reports the ARRAY columns of Iceberg tables created on Athena
        # DuckDB as list<item>.
        if name in ("array", "list"):
            try:
                return AthenaArray(self._get_column_type(length, _nested=True) if length else None)
            except (TypeError, ValueError):
                util.warn(f"Did not recognize type '{type_}'")
                return types.NullType()
        if not _nested and name in ("map", "row", "struct") and length:
            try:
                return self._get_column_type(type_, _nested=True)
            except (TypeError, ValueError):
                util.warn(f"Did not recognize type '{type_}'")
                return types.NullType()
        if _nested and name == "map" and length:
            key, value = _split_type_arguments(length)
            return AthenaMap(
                self._get_column_type(key, _nested=True),
                self._get_column_type(value, _nested=True),
            )
        if _nested and name in ("row", "struct") and length:
            fields = []
            for field in _split_type_arguments(length):
                pattern = (
                    r'\s*("(?:[^"]|"")*"|`(?:[^`]|``)*`|[^:]+)\s*:\s*(.+)'
                    if hive_syntax
                    else r'\s*("(?:[^"]|"")*"|`(?:[^`]|``)*`|[^\s:]+)(?:\s*:\s*|\s+)(.+)'
                )
                match = re.fullmatch(
                    pattern,
                    field,
                )
                if match is None:
                    raise ValueError(f"Invalid ROW field: {field!r}")
                field_name, field_type = match.groups()
                field_name = field_name.strip()
                if field_name[0] in ('"', "`"):
                    quote = field_name[0]
                    field_name = field_name[1:-1].replace(quote * 2, quote)
                fields.append((field_name, self._get_column_type(field_type, _nested=True)))
            return AthenaStruct(*fields)

        if name in self.ischema_names:
            col_type = self.ischema_names[name]
        else:
            util.warn(f"Did not recognize type '{type_}'")
            col_type = types.NullType

        if name in ("timestamptz", "timestamp with time zone", "time with time zone"):
            return col_type(timezone=True)
        args = []
        if length:
            if col_type is types.DECIMAL:
                args = [int(arg) for arg in length.split(",")]
            elif col_type is types.CHAR or col_type is types.VARCHAR:
                args = [int(length)]

        return col_type(*args)

    @override
    def get_foreign_keys(
        self, connection: Connection, table_name: str, schema: str | None = None, **kw
    ) -> list[ReflectedForeignKeyConstraint]:
        # Athena has no support for foreign keys.
        return []  # pragma: no cover

    @override
    def get_pk_constraint(
        self, connection: Connection, table_name: str, schema: str | None = None, **kw
    ) -> ReflectedPrimaryKeyConstraint:
        # Athena has no support for primary keys.
        return {"name": None, "constrained_columns": []}  # pragma: no cover

    @override
    def get_indexes(
        self, connection: Connection, table_name: str, schema: str | None = None, **kw
    ) -> list[ReflectedIndex]:
        # Athena has no support for indexes.
        return []  # pragma: no cover

    @override
    def do_execute(self, cursor, statement, parameters, context=None):
        """Execute a statement with the DB API cursor.

        SQLAlchemy calls this once per page of an "insertmanyvalues" insert.
        For those pages, the execution context's row count accumulates the
        cursor row counts, so that ``CursorResult.rowcount`` reports the total
        like ``Cursor.executemany``, or -1 if any page has an unknown count.

        Args:
            cursor: The DB API cursor.
            statement: The SQL statement.
            parameters: The statement parameters.
            context: The SQLAlchemy execution context, if any.
        """
        cursor.execute(statement, parameters, **self._execute_kwargs(context))

        # An executemany context reaches do_execute only for insertmanyvalues
        # pages; other executemany statements go through do_executemany.
        if isinstance(context, DefaultExecutionContext) and context.executemany:
            total = context._rowcount
            count = cursor.rowcount
            if total is None:
                context._rowcount = count
            else:
                context._rowcount = total + count if total >= 0 and count >= 0 else -1

    def _execute_kwargs(self, context: ExecutionContext | None) -> dict[str, Any]:
        """Build the keyword arguments that every ``do_execute*`` method passes to the cursor.

        The dialect's paramstyle is passed so that the module-level
        ``pyathena.paramstyle`` does not change how the cursor reads the
        statement that this dialect compiled.

        Args:
            context: The SQLAlchemy execution context, if any.

        Returns:
            The ``paramstyle`` and, when the ``on_start_query_execution``
            execution option is set, that callback.
        """
        kwargs: dict[str, Any] = {"paramstyle": self.paramstyle}
        if isinstance(context, ExecutionContext) and context.execution_options is not None:
            callback = context.execution_options.get("on_start_query_execution")
            if callback is not None:
                kwargs["on_start_query_execution"] = callback
        return kwargs

    @override
    def do_executemany(self, cursor, statement, parameters, context=None):
        """Execute a statement once for each parameter set with the DB API cursor.

        Args:
            cursor: The DB API cursor.
            statement: The SQL statement.
            parameters: The parameter sets, one per execution.
            context: The SQLAlchemy execution context, if any.
        """
        cursor.executemany(statement, parameters, **self._execute_kwargs(context))

    @override
    def do_execute_no_params(self, cursor, statement, context=None):
        """Execute a statement without parameters with the DB API cursor.

        SQLAlchemy calls this for a statement without parameters under the
        ``no_parameters`` execution option.

        Args:
            cursor: The DB API cursor.
            statement: The SQL statement.
            context: The SQLAlchemy execution context, if any.
        """
        cursor.execute(statement, **self._execute_kwargs(context))

    @override
    def do_rollback(self, dbapi_connection: PoolProxiedConnection) -> None:
        # No transactions for Athena
        pass  # pragma: no cover

    def _check_unicode_returns(
        self, connection: Connection, additional_tests: list[Any] | None = None
    ) -> bool:
        # Requests gives back Unicode strings
        return True  # pragma: no cover

    def _check_unicode_description(self, connection: Connection) -> bool:
        # Requests gives back Unicode strings
        return True  # pragma: no cover
