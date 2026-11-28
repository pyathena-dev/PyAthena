"""Formatting of query parameters as SQL literals, and wrapping of queries in UNLOAD."""

from __future__ import annotations

import logging
import math
import re
import textwrap
import uuid
from abc import ABCMeta, abstractmethod
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any, Literal

from pyathena.error import ProgrammingError
from pyathena.model import AthenaCompression, AthenaFileFormat
from pyathena.util import override

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _ComplexParameter:
    """Typed complex value supplied by the SQLAlchemy dialect."""

    constructor: Literal["ARRAY", "MAP", "ROW", "JSON_PARSE", "json", "FROM_HEX"]
    values: tuple[Any, ...]


class Formatter(metaclass=ABCMeta):
    """Abstract base class for formatting Python values for SQL queries.

    Formatters handle the conversion of Python objects to SQL-compatible
    string representations for use in parameterized queries. They ensure
    proper escaping and formatting of values based on their types.

    This class provides a framework for mapping Python types to formatting
    functions and handles the formatting process during query preparation.

    Attributes:
        mappings: Dictionary mapping Python types to formatting functions.
    """

    def __init__(
        self,
        mappings: dict[type[Any], Callable[[Formatter, Callable[[str], str], Any], Any]],
        default: Callable[[Formatter, Callable[[str], str], Any], Any] | None = None,
    ) -> None:
        """Initialize the formatter.

        Args:
            mappings: Formatting functions keyed by Python type.
            default: Formatting function for types not in ``mappings``.
        """
        self._mappings = mappings
        self._default = default

    @property
    def mappings(
        self,
    ) -> dict[type[Any], Callable[[Formatter, Callable[[str], str], Any], Any]]:
        """Get the current parameter formatting mappings.

        Returns:
            Dictionary mapping Python types to formatting functions.
        """
        return self._mappings

    def get(self, type_) -> Callable[[Formatter, Callable[[str], str], Any], Any] | None:
        """Get the formatting function for a specific Python type.

        Args:
            type_: The Python value to get formatter for.

        Returns:
            The formatting function for the type, or the default formatter if not found.
        """
        return self.mappings.get(type(type_), self._default)

    def set(
        self,
        type_: type[Any],
        formatter: Callable[[Formatter, Callable[[str], str], Any], Any],
    ) -> None:
        """Set the formatting function for a Python type.

        Args:
            type_: The Python type.
            formatter: The formatting function to use for this type.
        """
        self.mappings[type_] = formatter

    def remove(self, type_: type[Any]) -> None:
        """Remove the formatting function for a Python type.

        Args:
            type_: The Python type to remove.
        """
        self.mappings.pop(type_, None)

    def update(
        self, mappings: dict[type[Any], Callable[[Formatter, Callable[[str], str], Any], Any]]
    ) -> None:
        """Update multiple formatting functions at once.

        Args:
            mappings: Dictionary of Python types to formatting functions.
        """
        self.mappings.update(mappings)

    @abstractmethod
    def format(self, operation: str, parameters: dict[str, Any] | None = None) -> str:
        """Format a query with its parameters.

        Args:
            operation: SQL query string.
            parameters: Query parameters.

        Returns:
            The formatted query.
        """
        raise NotImplementedError  # pragma: no cover

    @staticmethod
    def wrap_unload(
        operation: str,
        s3_staging_dir: str,
        format_: str = AthenaFileFormat.FILE_FORMAT_PARQUET,
        compression: str = AthenaCompression.COMPRESSION_SNAPPY,
    ) -> tuple[str, str | None]:
        """Wrap a SELECT query with UNLOAD statement for high-performance result retrieval.

        Transforms SELECT or WITH queries into UNLOAD statements that export results
        directly to S3 in optimized formats (Parquet, ORC) with compression. This
        approach is significantly faster than standard CSV-based result retrieval
        for large datasets and preserves data types more accurately.

        Args:
            operation: SQL query to wrap. Only SELECT and WITH statements are wrapped.
            s3_staging_dir: Base S3 directory for storing UNLOAD results, ending
                with ``/``.
            format_: Output file format. Defaults to Parquet for optimal performance.
            compression: Compression algorithm. Defaults to Snappy for balanced
                       compression ratio and speed.

        Returns:
            Tuple containing:
            - Modified UNLOAD query string
            - S3 location where results will be stored (None if not SELECT/WITH)

        Example:
            >>> query = "SELECT * FROM sales WHERE year = 2023"
            >>> unload_query, location = Formatter.wrap_unload(
            ...     query, "s3://my-bucket/results/"
            ... )
            >>> print(unload_query)
            UNLOAD (
                SELECT * FROM sales WHERE year = 2023
            )
            TO 's3://my-bucket/results/unload/20231215/<uuid>/'
            WITH (
                format = 'PARQUET',
                compression = 'SNAPPY'
            )

        Raises:
            ProgrammingError: If the query is None, empty, or only whitespace.

        Note:
            Only SELECT and WITH statements are wrapped. Other statement types
            are returned unchanged with location=None.
        """
        if not operation or not operation.strip():
            raise ProgrammingError("Query is none or empty.")

        operation_upper = operation.strip().upper()
        if operation_upper.startswith(("SELECT", "WITH")):
            now = datetime.now(UTC).strftime("%Y%m%d")
            location = f"{s3_staging_dir}unload/{now}/{uuid.uuid4()!s}/"
            operation = textwrap.dedent(
                f"""
                UNLOAD (
                \t{operation.strip()}
                )
                TO '{location}'
                WITH (
                \tformat = '{format_}',
                \tcompression = '{compression}'
                )
                """
            )
        else:
            location = None
        return operation, location


def _escape_trino(val: str) -> str:
    escaped = val.replace("'", "''")
    return f"'{escaped}'"


_LEADING_COMMENT_PATTERN = re.compile(
    r"^(?:\s*(?:/\*.*?\*/|--[^\n]*(?:\n|$)))+",
    re.DOTALL,
)

# Statements executed by the Hive DDL engine, where the backslash escaping
# convention of _escape_hive() is the correct one. Everything else is assumed
# to be executed by Trino, which requires single quotes to be doubled and
# treats a backslash inside a string literal as an ordinary character.
#
# Defaulting to the Trino escaper is deliberate: it is the fail-safe
# direction. Doubling a quote in a Hive statement is at worst a formatting
# bug, because the Hive lexer concatenates adjacent string literals, while
# backslash-escaping a quote in a Trino statement lets the parameter value
# terminate the string literal and inject SQL.
#
# CREATE TABLE is only treated as Hive DDL when it is not a CTAS statement.
# CREATE TABLE ... AS SELECT and CREATE VIEW are executed by Trino.
_HIVE_STATEMENT_PATTERN = re.compile(
    r"""^(?:
          ALTER\s+(?:DATABASE|SCHEMA|TABLE)\b
        | CREATE\s+(?:DATABASE|SCHEMA)\b
        | CREATE\s+(?:EXTERNAL\s+)?TABLE\b(?!.*\bAS\b)
        | DROP\s+(?:DATABASE|SCHEMA|TABLE)\b
        | MSCK\s+REPAIR\b
        | SHOW\b
        | DESC(?:RIBE)?\b
    )""",
    re.IGNORECASE | re.VERBOSE | re.DOTALL,
)


def _strip_leading_comments(operation: str) -> str:
    """Remove leading SQL comments and whitespace.

    Statement type detection must not be defeated by a leading comment such
    as ``/* generated by ... */ DELETE FROM ...``.
    """
    match = _LEADING_COMMENT_PATTERN.match(operation)
    if match:
        operation = operation[match.end() :]
    return operation.lstrip()


def _get_escaper(operation: str) -> Callable[[str], str]:
    """Select the escaper matching the engine that will parse the statement."""
    if _HIVE_STATEMENT_PATTERN.match(_strip_leading_comments(operation)):
        return _escape_hive
    return _escape_trino


def _escape_hive(val: str) -> str:
    escaped = (
        val.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
        .replace("\t", "\\t")
    )
    return f"'{escaped}'"


def _format_none(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return "null"


def _format_default(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return val


def _date_literal(value: date) -> str:
    """Render a date as an Athena DATE literal.

    Args:
        value: The date to render. A datetime is rendered as its date part.

    Returns:
        The DATE literal, with a four-digit year.
    """
    return f"DATE '{value.year:04d}-{value.month:02d}-{value.day:02d}'"


def _format_date(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return _date_literal(val)


def _timestamp_literal(value: datetime, precision: int | None = None) -> str:
    """Render a datetime as an Athena TIMESTAMP literal.

    Without a precision, values with a sub-millisecond part keep all six
    fractional digits and produce a ``timestamp(6)`` literal, and other values
    use three digits and produce a ``timestamp(3)`` literal.

    Args:
        value: The datetime to render. Its time zone, if any, is not rendered.
        precision: The number of fractional-second digits, from 0 to 6.
            Digits beyond it are truncated.

    Returns:
        The TIMESTAMP literal, with a four-digit year.
    """
    if precision is None:
        precision = 3 if value.microsecond % 1000 == 0 else 6
    text = value.replace(tzinfo=None).isoformat(sep=" ", timespec="seconds")
    if precision:
        text += "." + f"{value.microsecond:06d}"[:precision]
    return f"TIMESTAMP '{text}'"


def _format_datetime(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return _timestamp_literal(val)


def _format_bool(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return str(val)


def _format_str(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return escaper(val)


def _format_binary(
    formatter: Formatter, escaper: Callable[[str], str], val: bytes | bytearray | memoryview
) -> str:
    return f"X'{val.hex()}'"


def _format_seq(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    results = []
    for v in val:
        func = formatter.get(v)
        if not func:
            raise TypeError(f"{type(v)} is not defined formatter.")
        formatted = func(formatter, escaper, v)
        if not isinstance(
            formatted,
            (str,),
        ):
            # force string format
            if isinstance(
                formatted,
                (
                    float,
                    Decimal,
                ),
            ):
                formatted = f"{formatted:f}"
            else:
                formatted = f"{formatted}"
        results.append(formatted)
    return f"""({", ".join(results)})"""


def _format_decimal(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    escaped = escaper(f"{val:f}")
    return f"DECIMAL {escaped}"


def _format_complex(
    formatter: Formatter, escaper: Callable[[str], str], val: _ComplexParameter
) -> str:
    items = []
    for value in val.values:
        if isinstance(value, (bytes, bytearray)):
            items.append(f"X'{value.hex()}'")
            continue
        processor = formatter.get(value)
        if processor is None:
            raise TypeError(f"{type(value)} is not defined formatter.")
        items.append(str(processor(formatter, escaper, value)))
    opening, closing = ("[", "]") if val.constructor == "ARRAY" else ("(", ")")
    return f"{val.constructor}{opening}{', '.join(items)}{closing}"


def _format_operation(
    formatter: Formatter,
    operation: str,
    parameters: dict[str, Any] | None,
    get_escaper: Callable[[str], Callable[[str], str]],
) -> str:
    """Substitute the formatted parameters into a ``pyformat`` operation.

    Args:
        formatter: The formatter whose mappings format each parameter.
        operation: SQL query string.
        parameters: Query parameters.
        get_escaper: Returns the string escaper for the stripped operation.

    Returns:
        The formatted query.

    Raises:
        ProgrammingError: If the operation is empty or the parameters are not a dict.
        TypeError: If a parameter has no formatting function.
    """
    if not operation or not operation.strip():
        raise ProgrammingError("Query is none or empty.")
    operation = operation.strip()

    escaper = get_escaper(operation)

    kwargs: dict[str, Any] | None = None
    if parameters is not None:
        kwargs = {}
        if not parameters:
            pass
        elif isinstance(parameters, dict):
            for k, v in parameters.items():
                func = formatter.get(v)
                if not func:
                    raise TypeError(f"{type(v)} is not defined formatter.")
                kwargs.update({k: func(formatter, escaper, v)})
        else:
            raise ProgrammingError(f"Unsupported parameter (Support for dict only): {parameters}")

    return (operation % kwargs).strip() if kwargs is not None else operation.strip()


_DEFAULT_FORMATTERS: dict[type[Any], Callable[[Formatter, Callable[[str], str], Any], Any]] = {
    _ComplexParameter: _format_complex,
    type(None): _format_none,
    date: _format_date,
    datetime: _format_datetime,
    int: _format_default,
    float: _format_default,
    Decimal: _format_decimal,
    bool: _format_bool,
    str: _format_str,
    bytes: _format_binary,
    bytearray: _format_binary,
    memoryview: _format_binary,
    list: _format_seq,
    set: _format_seq,
    tuple: _format_seq,
}


class DefaultParameterFormatter(Formatter):
    """Default implementation of the Formatter for SQL parameter formatting.

    This formatter provides standard formatting for common Python types used
    in SQL parameters. It handles proper escaping and quoting to prevent
    SQL injection and ensure valid SQL syntax.

    Supported types:
        - None: Converts to SQL NULL
        - Strings: Properly escaped and quoted
        - Binary data: bytes, bytearray, memoryview as hexadecimal literals
        - Numbers: int, float, Decimal
        - Dates and timestamps: date (DATE literal), datetime (TIMESTAMP literal)
        - Booleans: Converted to SQL boolean literals
        - Sequences: list, tuple, set (for IN clauses)

    Example:
        >>> formatter = DefaultParameterFormatter()
        >>> sql = formatter.format(
        ...     "SELECT * FROM users WHERE name = %(name)s AND age > %(age)s",
        ...     {"name": "John's Data", "age": 25}
        ... )
        >>> print(sql)
        SELECT * FROM users WHERE name = 'John''s Data' AND age > 25
    """

    def __init__(self) -> None:
        """Initialize the formatter with the default formatting functions and no default."""
        super().__init__(mappings=deepcopy(_DEFAULT_FORMATTERS), default=None)

    @override
    def format(self, operation: str, parameters: dict[str, Any] | None = None) -> str:
        return _format_operation(self, operation, parameters, _get_escaper)


def _format_duckdb_float(formatter: Formatter, escaper: Callable[[str], str], val: float) -> Any:
    # A finite float stays a float, so that numeric placeholders such as %(v).1f
    # keep working; %s renders its repr(). As on engine version 3, DuckDB reads
    # a literal without an exponent as a DECIMAL and one with an exponent as a
    # DOUBLE. NaN and the infinities have no literal.
    if math.isfinite(val):
        return val
    return f"CAST('{val}' AS DOUBLE)"


def _format_duckdb_seq(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> str:
    # Unlike _format_seq(), each element is rendered with str(), so a float
    # keeps all its digits instead of six fractional ones.
    results = []
    for v in val:
        func = formatter.get(v)
        if not func:
            raise TypeError(f"{type(v)} is not defined formatter.")
        results.append(str(func(formatter, escaper, v)))
    return f"({', '.join(results)})"


def _format_duckdb_decimal(
    formatter: Formatter, escaper: Callable[[str], str], val: Decimal
) -> str:
    # DuckDB reads DECIMAL '...' as DECIMAL(18,3), which rounds the value, so
    # the type is spelled out with the precision and scale of the value.
    if not val.is_finite():
        raise ProgrammingError(f"A DECIMAL parameter must be finite: {val}")
    text = f"{val:f}"
    integer, _, fraction = text.lstrip("-").partition(".")
    scale = len(fraction)
    precision = max(len(integer.lstrip("0")) + scale, 1)
    return f"CAST('{text}' AS DECIMAL({precision},{scale}))"


def _format_duckdb_datetime(
    formatter: Formatter, escaper: Callable[[str], str], val: datetime
) -> str:
    # A DuckDB TIMESTAMP always has microsecond precision. An aware value keeps
    # its offset as a TIMESTAMPTZ literal.
    text = val.isoformat(sep=" ")
    if val.utcoffset() is None:
        return f"TIMESTAMP '{text}'"
    return f"TIMESTAMPTZ '{text}'"


def _format_duckdb_time(formatter: Formatter, escaper: Callable[[str], str], val: time) -> str:
    text = val.isoformat()
    if val.utcoffset() is None:
        return f"TIME '{text}'"
    return f"TIMETZ '{text}'"


_DUCKDB_FORMATTERS: dict[type[Any], Callable[[Formatter, Callable[[str], str], Any], Any]] = {
    **_DEFAULT_FORMATTERS,
    datetime: _format_duckdb_datetime,
    time: _format_duckdb_time,
    float: _format_duckdb_float,
    Decimal: _format_duckdb_decimal,
    list: _format_duckdb_seq,
    set: _format_duckdb_seq,
    tuple: _format_duckdb_seq,
}


def _get_duckdb_escaper(operation: str) -> Callable[[str], str]:
    # DuckDB parses every statement, and like Trino it doubles a single quote
    # and treats a backslash as an ordinary character.
    return _escape_trino


class DuckDBParameterFormatter(Formatter):
    """Formatter of SQL parameters for the Athena DuckDB engine.

    It formats the ``pyformat`` parameters as DuckDB literals, because the
    engine rejects ``ExecutionParameters``. Strings always have their single
    quotes doubled, as DuckDB has no Hive DDL statements that use backslash
    escaping. The other values differ from ``DefaultParameterFormatter`` as
    follows:

    - ``Decimal``: a ``CAST`` to the precision and scale of the value, for
      example ``CAST('1.2345' AS DECIMAL(5,4))``. Non-finite values are
      rejected.
    - ``float``: its ``repr()`` for ``%s``, also inside a sequence, which
      DuckDB reads as a DECIMAL without an exponent and as a DOUBLE with one;
      NaN and the infinities are a ``CAST`` to ``DOUBLE``.
    - ``datetime``: a ``TIMESTAMP`` literal, or a ``TIMESTAMPTZ`` literal with
      the offset of an aware value.
    - ``time``: a ``TIME`` literal, or a ``TIMETZ`` literal for an aware value.

    The operation is sent as given, as one statement; it is not split on
    semicolons, and the engine rejects a request with more than one statement.

    Example:
        >>> formatter = DuckDBParameterFormatter()
        >>> formatter.format(
        ...     "SELECT * FROM t WHERE price = %(price)s", {"price": Decimal("1.2345")}
        ... )
        "SELECT * FROM t WHERE price = CAST('1.2345' AS DECIMAL(5,4))"
    """

    def __init__(self) -> None:
        """Initialize the formatter with the DuckDB formatting functions and no default."""
        super().__init__(mappings=deepcopy(_DUCKDB_FORMATTERS), default=None)

    @override
    def format(self, operation: str, parameters: dict[str, Any] | None = None) -> str:
        return _format_operation(self, operation, parameters, _get_duckdb_escaper)
