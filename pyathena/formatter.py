"""Formatting of query parameters as SQL literals, and wrapping of queries in UNLOAD."""

from __future__ import annotations

import logging
import math
import re
import uuid
from abc import ABCMeta, abstractmethod
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Literal

from pyathena.error import ProgrammingError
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
    def wraps_in_unload(operation: str) -> bool:
        """Whether ``wrap_unload()`` wraps a query: a SELECT or WITH statement.

        Args:
            operation: SQL query, also after leading comments.

        Returns:
            True if the query is a SELECT or WITH statement.
        """
        return bool(_UNLOAD_QUERY_PATTERN.match(_strip_leading_comments(operation.strip())))

    @staticmethod
    def wrap_unload(
        operation: str,
        s3_staging_dir: str,
        format_: str = "PARQUET",
        compression: str = "SNAPPY",
    ) -> tuple[str, str | None]:
        """Wrap a SELECT query with UNLOAD statement for high-performance result retrieval.

        Transforms SELECT or WITH queries into UNLOAD statements that export results
        directly to S3 in optimized formats (Parquet, ORC) with compression. This
        approach is significantly faster than standard CSV-based result retrieval
        for large datasets and preserves data types more accurately.

        Args:
            operation: SQL query to wrap, with its parameters already formatted.
                Only SELECT and WITH statements are wrapped, also after leading
                comments. The query is embedded as written, comments included,
                apart from surrounding whitespace and a final semicolon.
            s3_staging_dir: Base S3 directory for storing UNLOAD results, ending
                with ``/``.
            format_: Output file format. Defaults to Parquet for optimal performance.
            compression: Compression algorithm. Defaults to Snappy for balanced
                       compression ratio and speed.

        Returns:
            Tuple containing:
            - Modified UNLOAD query string. The destination, format, and
              compression are written with ``trino_string_literal()``, so the
              statement must not be formatted again: a ``%`` in them is kept
              as written.
            - S3 location where results will be stored (None if not SELECT/WITH).
              Athena (engine version 3) removes a single quote from the UNLOAD
              destination, so with one in ``s3_staging_dir`` the results are
              stored elsewhere.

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
            Only SELECT and WITH statements are wrapped, also after leading
            comments. Other statement types are returned unchanged with
            location=None.
        """
        if not operation or not operation.strip():
            raise ProgrammingError("Query is none or empty.")

        if not Formatter.wraps_in_unload(operation):
            return operation, None
        query = operation.strip()
        # A statement terminator would end the query inside the parentheses.
        query = query.removesuffix(";").rstrip()
        now = datetime.now(UTC).strftime("%Y%m%d")
        location = f"{s3_staging_dir}unload/{now}/{uuid.uuid4()!s}/"
        operation = (
            f"UNLOAD (\n\t{query}\n)\n"
            f"TO {trino_string_literal(location)}\n"
            f"WITH (\n"
            f"\tformat = {trino_string_literal(format_)},\n"
            f"\tcompression = {trino_string_literal(compression)}\n"
            f")"
        )
        return operation, location


def trino_string_literal(value: str) -> str:
    """Render a string as a string literal of a statement that Athena parses with Trino.

    Trino reads a single quote doubled as one quote and a backslash as an
    ordinary character. A literal written by this function is unsafe in a
    statement that Athena parses with Hive, such as ``ALTER TABLE``, where a
    backslash escapes the next character; use ``hive_string_literal()`` there.

    Args:
        value: The string to render.

    Returns:
        The value in single quotes, with each single quote doubled, such as
        ``'it''s'``. A ``%`` is not doubled.
    """
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def trino_quoted_identifier(value: str) -> str:
    """Render a name as a quoted identifier of a statement that Athena parses with Trino.

    The name is always quoted, so a reserved word, a dot, or a space in it stays
    part of the name. Use it for one part of a qualified name,
    such as ``f"{trino_quoted_identifier(schema)}.{trino_quoted_identifier(table)}"``.

    Args:
        value: The name to render.

    Returns:
        The name in double quotes, with each double quote doubled, such as
        ``"a""b"``. A ``%`` is not doubled.
    """
    escaped = value.replace('"', '""')
    return f'"{escaped}"'


def hive_string_literal(value: str) -> str:
    r"""Render a string as a string literal of a statement that Athena parses with Hive.

    Athena parses most DDL statements, such as ``CREATE EXTERNAL TABLE`` and
    ``ALTER TABLE``, with Hive, where a backslash escapes the next character in
    a string literal. A literal written by this function is unsafe in a
    statement that Athena parses with Trino, such as ``SELECT``,
    ``CREATE TABLE AS SELECT``, or ``CREATE VIEW``, where a backslash is an
    ordinary character; use ``trino_string_literal()`` there.

    Args:
        value: The string to render.

    Returns:
        The value in single quotes, with each backslash and single quote
        preceded by a backslash, and each carriage return, line feed, and tab
        written as ``\r``, ``\n``, and ``\t``, such as ``'it\'s'``. A ``%`` is
        not doubled.
    """
    escaped = (
        value.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
        .replace("\t", "\\t")
    )
    return f"'{escaped}'"


def hive_quoted_identifier(value: str) -> str:
    """Render a name as a quoted identifier of a statement that Athena parses with Hive.

    The name is always quoted, and a backslash in it is an ordinary character.
    Use it for one part of a qualified name, such as
    ``f"{hive_quoted_identifier(schema)}.{hive_quoted_identifier(table)}"``.

    Args:
        value: The name to render.

    Returns:
        The name in backticks, with each backtick in it doubled. A ``%`` is not
        doubled.
    """
    escaped = value.replace("`", "``")
    return f"`{escaped}`"


# The text of a Hive string literal in each quote, in which a backslash takes
# the next character with it. The single quote is tried first.
_HIVE_QUOTED_TEXT_PATTERNS = {
    quote: re.compile(rf"(?:[^{quote}\\]|\\.)*+", re.DOTALL) for quote in ("'", '"')
}


def hive_partition_value(value: str) -> str:
    r"""Render a string as a partition value of a partition spec of ``ALTER TABLE``.

    Athena (engine version 3) stores a partition value of
    ``ALTER TABLE ... ADD PARTITION`` as the text between its quotes, without
    reading a backslash as an escape, so ``'it\'s'`` is stored as ``it\'s``.
    ``ALTER TABLE ... DROP PARTITION`` and
    ``ALTER TABLE ... PARTITION (...) SET LOCATION`` match a partition by that
    text too. When the query execution context names the catalog, as it does
    for a ``catalog_name`` other than ``awsdatacatalog``, Athena may store a run
    of spaces as one space. This function writes the value as it is, in quotes
    that the value can stand between. Other string literals of the statement,
    such as its ``LOCATION``, are written by ``hive_string_literal()``. To pass
    a partition value as a query parameter, wrap it in ``HivePartitionValue``.

    Args:
        value: The partition value to render.

    Returns:
        The value in single quotes, or in double quotes if it reads as one
        string only between them, such as ``"O'Brien"``. A ``%`` is not
        doubled.

    Raises:
        ProgrammingError: If the value can stand between neither quote. In a
            string, a backslash takes the next character with it, so a value
            cannot when it has an odd number of consecutive backslashes at its
            end, or both a single quote and a double quote that no odd number
            of consecutive backslashes precedes.
    """
    for quote, pattern in _HIVE_QUOTED_TEXT_PATTERNS.items():
        if pattern.fullmatch(value):
            # The matched text itself, where a subclass's __format__ or
            # __add__, such as a str Enum's or MarkupSafe's, renders another.
            return f"{quote}{str.__str__(value)}{quote}"
    raise ProgrammingError(
        f"The partition value {value!r} cannot be written in a partition spec: "
        "it has an odd number of consecutive backslashes at its end, or both a single quote "
        "and a double quote that no odd number of consecutive backslashes precedes."
    )


@dataclass(frozen=True)
class HivePartitionValue:
    """A query parameter that is a partition value of a partition spec of ``ALTER TABLE``.

    A ``str`` parameter of an ``ALTER TABLE`` statement is written by
    ``hive_string_literal()``, whose backslashes Athena stores and matches as
    part of a partition value. In a statement whose ``str`` parameters
    ``DefaultParameterFormatter`` writes by ``hive_string_literal()``, it
    writes this class by ``hive_partition_value()``, as Athena stores the
    value:

    .. code-block:: python

        cursor.execute(
            "ALTER TABLE t ADD PARTITION (p = %(p)s) LOCATION %(location)s",
            {
                "p": HivePartitionValue("O'Brien"),
                "location": "s3://bucket/t/p=O'Brien/",
            },
        )

    In any other statement, such as one that Athena parses with Trino or a
    ``CREATE TABLE`` statement that contains the word ``AS``, and with
    ``DuckDBParameterFormatter``, the value is written as a ``str`` parameter
    of the statement is.

    Attributes:
        value: The partition value.
    """

    value: str


# Whitespace and comments, such as those between the keywords of a statement.
# A block comment ends at its first */, and a line comment at a carriage return
# or a line feed, as in the Hive and Trino lexers. The possessive quantifier
# keeps a failed match from trying other splits of the comments, which would
# take exponential time and could extend a block comment over a later */.
_KEYWORD_SEPARATOR = r"(?:\s|/\*.*?\*/|--[^\r\n]*)++"

_LEADING_COMMENT_PATTERN = re.compile(rf"^{_KEYWORD_SEPARATOR}", re.DOTALL)

# Statements that Athena parses with the Hive DDL engine, where a backslash
# escapes the next character in a string literal, as hive_string_literal()
# writes it. Athena parses everything else with Trino, which requires single
# quotes to be doubled and treats a backslash as an ordinary character.
#
# A statement is treated as Hive DDL only when its keywords identify it, and
# every other statement gets the Trino escaper: backslash-escaping a quote in a
# Trino statement lets the parameter value end the string literal and inject
# SQL. Athena has no CTAS form of CREATE EXTERNAL TABLE, and it parses
# SHOW VIEWS and SHOW FUNCTIONS with Trino, unlike the SHOW statements below.
# CREATE TABLE is classified by _get_escaper().
_HIVE_STATEMENT_PATTERN = re.compile(
    rf"""^(?:
          ALTER{_KEYWORD_SEPARATOR}(?:DATABASE|SCHEMA|TABLE)\b
        | CREATE{_KEYWORD_SEPARATOR}(?:DATABASE|SCHEMA)\b
        | CREATE{_KEYWORD_SEPARATOR}EXTERNAL{_KEYWORD_SEPARATOR}TABLE\b
        | DROP{_KEYWORD_SEPARATOR}(?:DATABASE|SCHEMA|TABLE)\b
        | MSCK{_KEYWORD_SEPARATOR}REPAIR\b
        | SHOW{_KEYWORD_SEPARATOR}(?:DATABASES|PARTITIONS|SCHEMAS|TABLES|TBLPROPERTIES)\b
        | DESC(?:RIBE)?\b
    )""",
    re.IGNORECASE | re.VERBOSE | re.DOTALL,
)

# CREATE TABLE without the word AS is Iceberg DDL, which Hive parses. With the
# word AS, it is either a CTAS statement, which Trino parses, or Iceberg DDL
# with AS in its text, such as in a comment or a placeholder name.
_CREATE_TABLE_PATTERN = re.compile(
    rf"^CREATE{_KEYWORD_SEPARATOR}TABLE\b", re.IGNORECASE | re.DOTALL
)
_AS_KEYWORD_PATTERN = re.compile(r"\bAS\b", re.IGNORECASE)

# A query that wrap_unload() converts, after its leading comments.
_UNLOAD_QUERY_PATTERN = re.compile(r"(?ai:SELECT|WITH)\b")

# An odd run of backslashes before a quote or at the end of a string. The Hive
# lexer reads a literal written by trino_string_literal() as one or more
# adjacent string literals over the same text, unless the value has such a
# run: then it reads the last backslash as an escape of the next quote, and
# part of the value or of the statement after it falls outside a string
# literal.
_HIVE_ESCAPED_QUOTE_PATTERN = re.compile(r"(?<!\\)(?:\\\\)*\\(?='|\Z)")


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
    operation = _strip_leading_comments(operation)
    if _HIVE_STATEMENT_PATTERN.match(operation):
        return hive_string_literal
    if _CREATE_TABLE_PATTERN.match(operation):
        if _AS_KEYWORD_PATTERN.search(operation):
            return _escape_hive_or_trino
        return hive_string_literal
    return trino_string_literal


def _escape_hive_or_trino(value: str) -> str:
    """Quote a string for a statement that Athena may parse with Trino or Hive.

    The value is quoted as ``trino_string_literal()`` quotes it. The Hive
    lexer reads that text as one or more adjacent string literals, which Hive
    DDL rejects when there are several, unless the value has an odd run of
    backslashes before a quote or at its end: the Hive lexer reads the last
    backslash as an escape, so part of the value or of the statement falls
    outside a literal.

    Args:
        value: The string to quote.

    Returns:
        The quoted string literal.

    Raises:
        ProgrammingError: If the value has an odd run of backslashes before a
            quote or at its end.
    """
    if _HIVE_ESCAPED_QUOTE_PATTERN.search(value):
        raise ProgrammingError(
            "A string parameter with an odd number of consecutive backslashes before a quote "
            "or at its end cannot be quoted for a CREATE TABLE statement containing "
            "AS, which Athena may parse as CREATE TABLE AS SELECT or as Hive DDL."
        )
    return trino_string_literal(value)


def _format_none(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return "null"


def _format_default(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return val


def double_literal(value: float) -> str:
    """Render a float as an Athena DOUBLE expression.

    Athena (engine version 3) reads a number with a decimal point or an
    exponent as a DOUBLE, such as ``0.1``.

    Args:
        value: The float to render, which may be a subclass such as
            ``numpy.float64``.

    Returns:
        The ``repr()`` of its float value, which reads back as the same double,
        such as ``0.1``, ``1e-20``, or ``1e+22``, or ``nan()``, ``infinity()``,
        or ``-infinity()`` for NaN or infinity. The value is read directly, so
        ``__float__``, ``__repr__``, and ``__format__`` of a subclass do not
        apply.
    """
    if math.isnan(value):
        return "nan()"
    if math.isinf(value):
        return "infinity()" if math.copysign(1.0, value) > 0 else "-infinity()"
    return float.__repr__(value)


def _format_float(formatter: Formatter, escaper: Callable[[str], str], val: float) -> Any:
    """Format a float parameter.

    Args:
        formatter: The formatter in use.
        escaper: The string escaper of the statement, unused.
        val: The float to format.

    Returns:
        A finite value unchanged, so that a placeholder such as ``%(x).2f`` can
        format it, or the expression of ``double_literal()`` otherwise.
    """
    return val if math.isfinite(val) else double_literal(val)


def date_literal(value: date) -> str:
    """Render a date as an Athena DATE literal.

    Args:
        value: The date to render. A datetime is rendered as its date part.

    Returns:
        The DATE literal, with a four-digit year.
    """
    return f"DATE '{value.year:04d}-{value.month:02d}-{value.day:02d}'"


def _format_date(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return date_literal(val)


def timestamp_literal(value: datetime, precision: int | None = None) -> str:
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
    return timestamp_literal(val)


def interval_literal(value: timedelta) -> str:
    """Render a timedelta as an Athena ``INTERVAL ... DAY TO SECOND`` literal.

    Athena keeps milliseconds in a day-to-second interval, so digits below a
    millisecond are truncated toward zero, as Athena truncates them. The sign
    applies to the whole value, such as ``INTERVAL '-1 02:00:00.000' DAY TO
    SECOND`` for ``-timedelta(days=1, hours=2)``.

    Args:
        value: The timedelta to render.

    Returns:
        The INTERVAL DAY TO SECOND literal.
    """
    milliseconds = abs(value) // timedelta(milliseconds=1)
    sign = "-" if value < timedelta(0) and milliseconds else ""
    seconds, millis = divmod(milliseconds, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    return (
        f"INTERVAL '{sign}{days} {hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}' "
        "DAY TO SECOND"
    )


def duckdb_interval_literal(value: timedelta) -> str:
    """Render a timedelta as an Athena DuckDB INTERVAL literal.

    DuckDB rejects the ``DAY TO SECOND`` qualifier of ``interval_literal()``,
    so the literal gives whole days and a time with microseconds, which DuckDB
    intervals keep. The sign of the value applies to both parts, such as
    ``INTERVAL '-1 day -02:00:00.000001'`` for
    ``-timedelta(days=1, hours=2, microseconds=1)``.

    Args:
        value: The timedelta to render.

    Returns:
        The INTERVAL literal, such as ``INTERVAL '1 day 02:00:00.000000'``.
    """
    microseconds = abs(value) // timedelta(microseconds=1)
    sign = "-" if value < timedelta(0) else ""
    seconds, micros = divmod(microseconds, 1_000_000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    unit = "day" if days == 1 else "days"
    return (
        f"INTERVAL '{sign}{days} {unit} {sign}{hours:02d}:{minutes:02d}:{seconds:02d}.{micros:06d}'"
    )


def _format_timedelta(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return interval_literal(val)


def _format_duckdb_timedelta(
    formatter: Formatter, escaper: Callable[[str], str], val: timedelta
) -> str:
    return duckdb_interval_literal(val)


def _format_bool(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return str(val)


def _format_str(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return escaper(val)


def varbinary_literal(value: bytes | bytearray | memoryview) -> str:
    """Render binary data as an Athena VARBINARY literal.

    Args:
        value: The bytes to render.

    Returns:
        ``X'<hex>'`` with two lowercase hexadecimal digits for each byte, such
        as ``X'00ff'``. The bytes are read through ``memoryview``, so ``hex()``
        of a subclass does not apply.
    """
    return f"X'{memoryview(value).hex()}'"


def _format_binary(
    formatter: Formatter, escaper: Callable[[str], str], val: bytes | bytearray | memoryview
) -> str:
    return varbinary_literal(val)


def _format_seq(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    """Format a list, set, or tuple parameter as a parenthesized list.

    Each element is formatted with the function for its type. A float result
    is written by ``double_literal()``, a ``Decimal`` result in fixed-point
    notation, and any other result that is not a string with ``str()``.

    Args:
        formatter: The formatter in use.
        escaper: The string escaper of the statement.
        val: The sequence to format.

    Returns:
        The elements joined with commas, in parentheses.

    Raises:
        TypeError: If an element has no formatting function.
    """
    results = []
    for v in val:
        func = formatter.get(v)
        if not func:
            raise TypeError(f"{type(v)} is not defined formatter.")
        formatted = func(formatter, escaper, v)
        if isinstance(formatted, float):
            formatted = double_literal(formatted)
        elif isinstance(formatted, Decimal):
            formatted = f"{formatted:f}"
        elif not isinstance(formatted, str):
            formatted = f"{formatted}"
        results.append(formatted)
    return f"""({", ".join(results)})"""


def decimal_literal(value: Decimal) -> str:
    """Render a Decimal as an Athena DECIMAL literal.

    Athena (engine version 3) reads a number with a decimal point, such as
    ``5.52``, as a DOUBLE, so a Decimal needs the DECIMAL literal to keep its
    type and digits.

    Args:
        value: The Decimal to render, which may be a subclass.

    Returns:
        ``DECIMAL '<value>'`` with the value in fixed-point notation and its own
        scale, such as ``DECIMAL '5.520'`` for ``Decimal('5.520')`` or
        ``DECIMAL '1000'`` for ``Decimal('1E+3')``. NaN and infinity are
        written the same way, such as ``DECIMAL 'NaN'``. Athena rejects these,
        and a literal whose precision or scale is above 38. The value is read
        directly, so ``__format__`` and ``__str__`` of a subclass do not apply.
    """
    return f"DECIMAL '{Decimal.__format__(value, 'f')}'"


def duckdb_decimal_literal(value: Decimal) -> str:
    """Render a finite Decimal as an Athena DuckDB DECIMAL literal.

    DuckDB reads ``DECIMAL '...'`` as ``DECIMAL(18,3)``, which rounds a value
    with more fractional digits, so the literal casts the text to the precision
    and scale of the value.

    Args:
        value: The Decimal to render, which may be a subclass.

    Returns:
        ``CAST('<value>' AS DECIMAL(<precision>,<scale>))`` with the value in
        fixed-point notation, such as ``CAST('1.2345' AS DECIMAL(5,4))``. The
        value is read directly, so ``__format__`` of a subclass does not apply.

    Raises:
        ValueError: If the value is NaN or infinite, which a DECIMAL cannot hold.
    """
    if not value.is_finite():
        raise ValueError(f"A DECIMAL value must be finite: {value}")
    text = Decimal.__format__(value, "f")
    integer, _, fraction = text.lstrip("-").partition(".")
    scale = len(fraction)
    precision = max(len(integer.lstrip("0")) + scale, 1)
    return f"CAST('{text}' AS DECIMAL({precision},{scale}))"


def _format_decimal(formatter: Formatter, escaper: Callable[[str], str], val: Any) -> Any:
    return decimal_literal(val)


def _format_complex(
    formatter: Formatter, escaper: Callable[[str], str], val: _ComplexParameter
) -> str:
    items = []
    for value in val.values:
        if isinstance(value, (bytes, bytearray)):
            items.append(varbinary_literal(value))
            continue
        processor = formatter.get(value)
        if processor is None:
            raise TypeError(f"{type(value)} is not defined formatter.")
        items.append(str(processor(formatter, escaper, value)))
    opening, closing = ("[", "]") if val.constructor == "ARRAY" else ("(", ")")
    return f"{val.constructor}{opening}{', '.join(items)}{closing}"


def _format_partition_value(
    formatter: Formatter, escaper: Callable[[str], str], val: HivePartitionValue
) -> str:
    """Format a ``HivePartitionValue`` parameter.

    The value is written by ``hive_partition_value()`` only in a statement
    whose ``str`` parameters are written by ``hive_string_literal()``. In any
    other statement, the closing quote of that literal could be escaped or
    doubled differently, so the value is written by the escaper of the
    statement, as a ``str`` parameter is.

    Args:
        formatter: The formatter in use.
        escaper: The string escaper of the statement.
        val: The partition value.

    Returns:
        The partition value as a string literal.

    Raises:
        ProgrammingError: If the value cannot be written in the statement.
    """
    if escaper is hive_string_literal:
        return hive_partition_value(val.value)
    return escaper(val.value)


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
    HivePartitionValue: _format_partition_value,
    type(None): _format_none,
    date: _format_date,
    datetime: _format_datetime,
    timedelta: _format_timedelta,
    int: _format_default,
    float: _format_float,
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
        - HivePartitionValue: A partition value as Athena stores it
        - Binary data: bytes, bytearray, memoryview as hexadecimal literals
        - Numbers: int, float, Decimal
        - Dates and timestamps: date (DATE literal), datetime (TIMESTAMP literal)
        - Intervals: timedelta (INTERVAL ... DAY TO SECOND literal)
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
    # Each element is rendered with str() of its DuckDB literal: a finite float
    # as its repr(), as _format_seq() renders it, and a Decimal as its CAST.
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
    if not val.is_finite():
        raise ProgrammingError(f"A DECIMAL parameter must be finite: {val}")
    return duckdb_decimal_literal(val)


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
    timedelta: _format_duckdb_timedelta,
    list: _format_duckdb_seq,
    set: _format_duckdb_seq,
    tuple: _format_duckdb_seq,
}


def _get_duckdb_escaper(operation: str) -> Callable[[str], str]:
    # DuckDB parses every statement, and like Trino it doubles a single quote
    # and treats a backslash as an ordinary character.
    return trino_string_literal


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
    - ``timedelta``: an ``INTERVAL`` literal of days and a time with
      microseconds, for example ``INTERVAL '1 day 02:00:00.000000'``.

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
