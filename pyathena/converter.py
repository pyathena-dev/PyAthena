"""Conversion of Athena result values to Python objects."""

from __future__ import annotations

import binascii
import functools
import json
import logging
import re
from abc import ABCMeta, abstractmethod
from collections.abc import Callable, Iterable
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from decimal import Decimal
from typing import Any, ClassVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pyathena.error import DataError
from pyathena.parser import (
    TypedValueConverter,
    TypeNode,
    TypeSignatureParser,
    _split_array_items,
    _split_native_array_items,
)
from pyathena.util import override, strtobool

_logger = logging.getLogger(__name__)


def _to_date(value: str | datetime | date | None) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(value)


def _to_datetime(varchar_value: str | None) -> datetime | None:
    """Convert an Athena TIMESTAMP value of any precision to a datetime.

    Args:
        varchar_value: The value as ``YYYY-MM-DD HH:MM:SS`` followed by an optional
            fraction of up to 12 digits, or None.

    Returns:
        The datetime, or None. Digits beyond microseconds are truncated.
    """
    if varchar_value is None:
        return None
    return datetime.fromisoformat(varchar_value)


# The length of Athena timestamp text, such as "2020-01-02 03:04:05.123456", that holds
# the fraction a time unit can represent. Athena writes up to 12 fractional digits.
_TIMESTAMP_TEXT_LENGTHS: dict[str, int] = {"s": 19, "ms": 23, "us": 26, "ns": 29}


_UTC_OFFSET_PATTERN: re.Pattern[str] = re.compile(r"([+-])(\d{2}):(\d{2})")


def _parse_utc_offset(value: str) -> timezone | None:
    """Parse a ``+HH:MM`` or ``-HH:MM`` UTC offset.

    Args:
        value: The text to parse.

    Returns:
        The fixed-offset time zone, or None if the text is not an offset.
    """
    match = _UTC_OFFSET_PATTERN.fullmatch(value)
    if not match:
        return None
    sign, hours, minutes = match.groups()
    offset = timedelta(hours=int(hours), minutes=int(minutes))
    return timezone(-offset if sign == "-" else offset)


@functools.cache
def _parse_time_zone(value: str) -> tzinfo:
    """Parse the time zone of an Athena TIMESTAMP WITH TIME ZONE value.

    Args:
        value: A ``+HH:MM`` or ``-HH:MM`` UTC offset or an IANA time zone name.

    Returns:
        The fixed-offset time zone or ``ZoneInfo``.

    Raises:
        DataError: If the IANA time zone database available to Python cannot
            provide a zone with the name.
    """
    offset = _parse_utc_offset(value)
    if offset is not None:
        return offset
    try:
        return ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError, OSError) as e:
        raise DataError(
            f"Unknown time zone {value!r}. "
            "Update the tzdata package or the system time zone database."
        ) from e


def _to_datetime_with_tz(varchar_value: str | None) -> datetime | None:
    """Convert an Athena TIMESTAMP WITH TIME ZONE value to an aware datetime.

    Athena writes a value with a zone name as the local time in that zone. A local
    time that a change of the zone's UTC offset, such as DST, repeats or skips does
    not identify one instant, so it is not converted.

    Args:
        varchar_value: The value as text with a trailing zone name or ``+HH:MM`` /
            ``-HH:MM`` UTC offset, or None. An empty string, which pandas returns
            for NULL, is None.

    Returns:
        The aware datetime, or None. Digits beyond microseconds are truncated.

    Raises:
        DataError: If the zone name is unknown, or the local time is ambiguous or
            does not exist in the zone.
    """
    if not varchar_value:
        return None
    datetime_, _, tz = varchar_value.rpartition(" ")
    zone = _parse_time_zone(tz)
    value = datetime.fromisoformat(datetime_).replace(tzinfo=zone)
    if isinstance(zone, timezone):
        return value
    # PEP 495: fold=0 and fold=1 give different offsets only at a transition. At a
    # repeated local time, fold=0 is the earlier instant; at a skipped one, the later.
    folded = value.replace(fold=1)
    if value.utcoffset() != folded.utcoffset():
        if value.timestamp() < folded.timestamp():
            reason = "is ambiguous: the local time occurs twice"
        else:
            reason = "does not exist: the local time is skipped"
        raise DataError(
            f"{varchar_value!r} {reason} in {tz}. Convert the value to UTC in SQL, "
            "for example with AT TIME ZONE 'UTC'."
        )
    return value


def _to_time(varchar_value: str | None) -> time | None:
    """Convert an Athena TIME value of any precision to a time.

    Args:
        varchar_value: The value as ``HH:MM:SS`` followed by an optional fraction of
            up to 12 digits, or None. An empty string is None.

    Returns:
        The time, or None. Digits beyond microseconds are truncated.
    """
    if not varchar_value:
        return None
    return time.fromisoformat(varchar_value)


def _to_time_with_tz(varchar_value: str | None) -> time | None:
    """Convert an Athena TIME WITH TIME ZONE value to an aware time.

    Args:
        varchar_value: The value as text with a trailing ``+HH:MM`` or ``-HH:MM``
            offset, or None. An empty string, which pandas returns for NULL, is
            None.

    Returns:
        The time with a fixed-offset ``tzinfo``, or None. Digits beyond microseconds
        are truncated.
    """
    if not varchar_value:
        return None
    index = max(varchar_value.rfind("+"), varchar_value.rfind("-"))
    return time.fromisoformat(varchar_value[:index]).replace(
        tzinfo=_parse_utc_offset(varchar_value[index:])
    )


def _to_float(varchar_value: str | None) -> float | None:
    if varchar_value is None:
        return None
    return float(varchar_value)


def _to_int(varchar_value: str | None) -> int | None:
    if varchar_value is None:
        return None
    return int(varchar_value)


def _to_decimal(varchar_value: str | None) -> Decimal | None:
    if not varchar_value:
        return None
    return Decimal(varchar_value)


def _to_boolean(varchar_value: str | None) -> bool | None:
    if not varchar_value:
        return None
    return strtobool(varchar_value)


def _to_binary(varchar_value: str | None) -> bytes | None:
    if varchar_value is None:
        return None
    return binascii.a2b_hex("".join(varchar_value.split(" ")))


def _to_json(varchar_value: str | None) -> Any | None:
    """Convert an Athena JSON value to a Python value.

    Args:
        varchar_value: The JSON text, or None. An empty string, which pandas and the
            Arrow CSV reader return for NULL, is None; Athena never returns empty JSON
            text.

    Returns:
        The decoded value, or None for SQL NULL.
    """
    if not varchar_value:
        return None
    return json.loads(varchar_value)


def _to_array(varchar_value: str | None) -> list[Any] | str | None:
    """Convert array data to Python list.

    Supports two formats:
    1. JSON format: '[1, 2, 3]' or '["a", "b", "c"]' (recommended)
    2. Athena native format: '[1, 2, 3]' (basic cases only)

    For complex arrays, use CAST(array_column AS JSON) in your SQL query.

    Args:
        varchar_value: String representation of array data

    Returns:
        List representation of array, the original string if the value is
        too complex to parse (so the data is preserved), or None if the
        input is None or does not look like an array
    """
    if varchar_value is None:
        return None

    # Quick check: if it doesn't look like an array, return None
    if not (varchar_value.startswith("[") and varchar_value.endswith("]")):
        return None

    # Optimize: Try JSON parsing first (most reliable)
    try:
        result = json.loads(varchar_value)
        if isinstance(result, list):
            return result
    except json.JSONDecodeError:
        # If JSON parsing fails, fall back to basic parsing for simple cases
        pass

    inner = varchar_value[1:-1]
    if not inner:
        return []

    try:
        # For nested arrays, too complex for basic parsing
        if "[" in inner:
            # Contains nested arrays - keep the original string
            # instead of silently dropping the value
            return varchar_value
        # Try native parsing (including struct arrays); if the helper had to
        # give up (or skip any item), keep the original string
        result = _parse_array_native(inner)
        return result if result is not None else varchar_value
    except Exception:
        return varchar_value


def _to_map(varchar_value: str | None) -> dict[str, Any] | str | None:
    """Convert map data to Python dictionary.

    Supports two formats:
    1. JSON format: '{"key1": "value1", "key2": "value2"}' (recommended)
    2. Athena native format: '{key1=value1, key2=value2}' (basic cases only)

    For complex maps, use CAST(map_column AS JSON) in your SQL query.

    Args:
        varchar_value: String representation of map data

    Returns:
        Dictionary representation of map, the original string if the value
        is too complex to parse (so the data is preserved), or None if the
        input is None or does not look like a map
    """
    if varchar_value is None:
        return None

    # Quick check: if it doesn't look like a map, return None
    if not (varchar_value.startswith("{") and varchar_value.endswith("}")):
        return None

    # Optimize: Check if it looks like JSON vs Athena native format
    # JSON objects typically have quoted keys: {"key": value}
    # Athena native format has unquoted keys: {key=value}
    inner_preview = varchar_value[1:10] if len(varchar_value) > 10 else varchar_value[1:-1]

    if '"' in inner_preview or varchar_value.startswith('{"'):
        # Likely JSON format - try JSON parsing
        try:
            result = json.loads(varchar_value)
            return result if isinstance(result, dict) else None
        except json.JSONDecodeError:
            # If JSON parsing fails, fall back to native format parsing
            pass

    inner = varchar_value[1:-1].strip()
    if not inner:
        return {}

    try:
        # MAP format is always key=value pairs
        # But for complex structures, keep the original string
        if any(char in inner for char in "()[]"):
            # Contains complex structures (arrays, structs), skip parsing
            # and keep the original string instead of silently dropping it
            return varchar_value
        # If the helper had to give up (or skip any pair, e.g. nested
        # braces-only values like '{a={b=1}}'), keep the original string
        result = _parse_map_native(inner)
        return result if result is not None else varchar_value
    except Exception:
        return varchar_value


def _to_struct(varchar_value: str | None) -> dict[str, Any] | str | None:
    """Convert struct data to Python dictionary.

    Supports two formats:
    1. JSON format: '{"key": "value", "num": 123}' (recommended)
    2. Athena native format: '{key=value, num=123}' (basic cases only)

    For complex structs, use CAST(struct_column AS JSON) in your SQL query.

    Args:
        varchar_value: String representation of struct data

    Returns:
        Dictionary representation of struct, the original string if the
        value is too complex to parse (so the data is preserved), or None
        if the input is None or does not look like a struct
    """
    if varchar_value is None:
        return None

    # Quick check: if it doesn't look like a struct, return None
    if not (varchar_value.startswith("{") and varchar_value.endswith("}")):
        return None

    # Optimize: Check if it looks like JSON vs Athena native format
    # JSON objects typically have quoted keys: {"key": value}
    # Athena native format has unquoted keys: {key=value}
    inner_preview = varchar_value[1:10] if len(varchar_value) > 10 else varchar_value[1:-1]

    if '"' in inner_preview or varchar_value.startswith('{"'):
        # Likely JSON format - try JSON parsing
        try:
            result = json.loads(varchar_value)
            return result if isinstance(result, dict) else None
        except json.JSONDecodeError:
            # If JSON parsing fails, fall back to native format parsing
            pass

    inner = varchar_value[1:-1].strip()
    if not inner:
        return {}

    try:
        if "=" in inner:
            # Named struct: {a=1, b=2}; if the helper had to give up
            # (or skip any pair), keep the original string
            result = _parse_named_struct(inner)
            return result if result is not None else varchar_value
        # Unnamed struct: {Alice, 25}
        return _parse_unnamed_struct(inner)
    except Exception:
        # Keep the original string instead of silently dropping the value
        return varchar_value


def _parse_array_native(inner: str) -> list[Any] | None:
    """Parse array native format: 1, 2, 3 or {a, b}, {c, d}.

    Args:
        inner: Interior content of array without brackets.

    Returns:
        List with parsed values, or None if no valid values were found or
        any item had to be skipped. Returning None on a skipped item lets
        callers fall back to the original string, so the result is always
        either fully parsed or the intact raw value - never a partial list.
    """
    result = []

    # Split as Athena joins the items, respecting brace groupings
    items = _split_native_array_items(inner)

    for item in items:
        # Handle struct (ROW) values in format {a, b, c} or {key=value, ...}
        if item.strip().startswith("{") and item.strip().endswith("}"):
            # This is a struct value - parse it as a struct
            struct_value = _to_struct(item.strip())
            if struct_value is None:
                return None
            result.append(struct_value)
            continue

        # Items with nested arrays or complex quoting (safety check):
        # give up entirely instead of silently dropping the item
        if any(char in item for char in '[]="'):
            return None

        # Convert item to appropriate type
        converted_item = _convert_value(item)
        result.append(converted_item)

    return result if result else None


def _parse_map_native(inner: str) -> dict[str, Any] | None:
    """Parse map native format: key1=value1, key2=value2.

    Args:
        inner: Interior content of map without braces.

    Returns:
        Dictionary with parsed key-value pairs, or None if no valid pairs
        were found or any pair had to be skipped. Returning None on a
        skipped pair lets callers fall back to the original string, so the
        result is always either fully parsed or the intact raw value -
        never a partial dict.
    """
    result = {}

    # Simple split by comma for basic cases
    pairs = [pair.strip() for pair in inner.split(",")]

    for pair in pairs:
        if not pair:
            continue

        # A chunk without '=' is not a parseable pair: give up entirely
        # instead of silently dropping it
        if "=" not in pair:
            return None

        key, value = pair.split("=", 1)
        key = key.strip()
        value = value.strip()

        # Pairs with special characters (safety check): give up entirely
        # instead of silently dropping the pair
        if any(char in key for char in '{}="') or any(char in value for char in '{}="'):
            return None

        # Convert both key and value to appropriate types
        converted_key = _convert_value(key)
        converted_value = _convert_value(value)
        # Always use string keys for consistency with expected test behavior
        result[str(converted_key)] = converted_value

    return result if result else None


def _parse_named_struct(inner: str) -> dict[str, Any] | None:
    """Parse named struct format: key1=value1, key2=value2.

    Supports nested structs: outer={inner_key=inner_value}, field=value.

    Args:
        inner: Interior content of struct without braces.

    Returns:
        Dictionary with parsed key-value pairs, or None if no valid pairs
        were found or any pair had to be skipped. Returning None on a
        skipped pair lets callers fall back to the original string, so the
        result is always either fully parsed or the intact raw value -
        never a partial dict.
    """
    result = {}

    # Use smart split to handle nested structures
    pairs = _split_array_items(inner)

    for pair in pairs:
        if not pair:
            continue

        # A chunk without '=' is not a parseable pair: give up entirely
        # instead of silently dropping it
        if "=" not in pair:
            return None

        key, value = pair.split("=", 1)
        key = key.strip()
        value = value.strip()

        # Keys with special characters (safety check): give up entirely
        # instead of silently dropping the pair
        if any(char in key for char in '{}="'):
            return None

        # Handle nested struct values
        if value.startswith("{") and value.endswith("}"):
            # Try to parse as nested struct
            nested_struct = _to_struct(value)
            if nested_struct is not None:
                result[key] = nested_struct
                continue

        # Convert value to appropriate type
        result[key] = _convert_value(value)

    return result if result else None


def _parse_unnamed_struct(inner: str) -> dict[str, Any]:
    """Parse unnamed struct format: Alice, 25.

    Args:
        inner: Interior content of struct without braces.

    Returns:
        Dictionary with indexed keys mapping to parsed values.
    """
    values = [v.strip() for v in inner.split(",")]
    return {str(i): _convert_value(value) for i, value in enumerate(values)}


def _convert_value(value: str) -> Any:
    """Convert string value without type inference.

    Returns the string as-is, except for null which becomes None.
    This is a safe default that avoids incorrect type conversions
    (e.g., converting varchar "1234" to int 1234 inside complex types).

    Use :class:`~pyathena.parser.TypedValueConverter` for type-aware conversion.

    Args:
        value: String value to convert.

    Returns:
        None for "null" values, otherwise the original string.
    """
    if value.lower() == "null":
        return None
    return value


def _to_default(varchar_value: str | None) -> str | None:
    return varchar_value


_DEFAULT_CONVERTERS: dict[str, Callable[[str | None], Any | None]] = {
    "boolean": _to_boolean,
    "tinyint": _to_int,
    "smallint": _to_int,
    "integer": _to_int,
    "bigint": _to_int,
    "float": _to_float,
    "real": _to_float,
    "double": _to_float,
    "char": _to_default,
    "varchar": _to_default,
    "string": _to_default,
    "timestamp": _to_datetime,
    "timestamp with time zone": _to_datetime_with_tz,
    "date": _to_date,
    "time": _to_time,
    "time with time zone": _to_time_with_tz,
    "varbinary": _to_binary,
    "array": _to_array,
    "map": _to_map,
    "row": _to_struct,
    "decimal": _to_decimal,
    "json": _to_json,
    "blob": _to_binary,
}

# Athena DuckDB type names whose lower-case form is not a v3 converter key.
# Any other name lower-cases unchanged, so a v3 name round-trips and an unknown
# DuckDB name (``uuid``, ``interval``, ``enum``) uses the default converter.
_TYPE_ALIASES: dict[str, str] = {
    "struct": "row",
    "hugeint": "bigint",
    "uhugeint": "bigint",
    "utinyint": "bigint",
    "usmallint": "bigint",
    "uinteger": "bigint",
    "ubigint": "bigint",
    "timestamp_s": "timestamp",
    "timestamp_ms": "timestamp",
    "timestamp_ns": "timestamp",
}


def canonicalize_column_info(column_info: Iterable[dict[str, Any]]) -> tuple[dict[str, Any], ...]:
    """Normalizes type names to be lowercase.

    This is already true for Athena engine version v3, but Athena DuckDB reports upper case names.
    """
    result = []
    for column in column_info:
        lower = str(column.get("Type", "")).lower()
        result.append({**column, "Type": _TYPE_ALIASES.get(lower, lower)})
    return tuple(result)


class Converter(metaclass=ABCMeta):
    """Abstract base class for converting Athena data types to Python objects.

    Converters handle the transformation of string values returned by Athena
    into appropriate Python data types. Different cursor implementations may
    use different converters to optimize for their specific use cases.

    This class provides a framework for mapping Athena data type names to
    conversion functions and handles the conversion process during result
    set processing.

    Attributes:
        mappings: Dictionary mapping Athena type names to conversion functions.
        types: Optional dictionary mapping type names to Python type objects.
    """

    def __init__(
        self,
        mappings: dict[str, Callable[[str | None], Any | None]],
        default: Callable[[str | None], Any | None] = _to_default,
        types: dict[str, type[Any]] | None = None,
    ) -> None:
        """Initialize the converter.

        Args:
            mappings: Conversion functions keyed by Athena type name. An empty
                value is replaced with an empty dict.
            default: Conversion function for types not in ``mappings``.
            types: Python types keyed by Athena type name, returned by
                ``get_dtype()``. None is replaced with an empty dict.
        """
        if mappings:
            self._mappings = mappings
        else:
            self._mappings = {}
        self._default = default
        if types:
            self._types = types
        else:
            self._types = {}

    @property
    def mappings(self) -> dict[str, Callable[[str | None], Any | None]]:
        """Get the current type conversion mappings.

        Returns:
            Dictionary mapping Athena data types to conversion functions.
        """
        return self._mappings

    @property
    def types(self) -> dict[str, type[Any]]:
        """Get the current type mappings for result set descriptions.

        Returns:
            Dictionary mapping Athena data types to Python types.
        """
        return self._types

    def get(self, type_: str) -> Callable[[str | None], Any | None]:
        """Get the conversion function for a specific Athena data type.

        Args:
            type_: The Athena data type name.

        Returns:
            The conversion function for the type, or the default converter if not found.
        """
        return self.mappings.get(type_, self._default)

    def set(self, type_: str, converter: Callable[[str | None], Any | None]) -> None:
        """Set a custom conversion function for an Athena data type.

        Args:
            type_: The Athena data type name.
            converter: The conversion function to use for this type.
        """
        self.mappings[type_] = converter

    def remove(self, type_: str) -> None:
        """Remove a custom conversion function for an Athena data type.

        Args:
            type_: The Athena data type name to remove.
        """
        self.mappings.pop(type_, None)

    def get_dtype(self, type_: str, precision: int = 0, scale: int = 0) -> type[Any] | None:
        """Get the data type for a given Athena type.

        Subclasses may override this to provide custom type handling
        (e.g., for decimal types with precision and scale).

        Args:
            type_: The Athena data type name.
            precision: The precision for decimal types.
            scale: The scale for decimal types.

        Returns:
            The corresponding Python type, or None if not found.
        """
        return self._types.get(type_)

    def update(self, mappings: dict[str, Callable[[str | None], Any | None]]) -> None:
        """Update multiple conversion functions at once.

        Args:
            mappings: Dictionary of type names to conversion functions.
        """
        self.mappings.update(mappings)

    @abstractmethod
    def convert(self, type_: str, value: str | None, type_hint: str | None = None) -> Any | None:
        """Convert a value returned by Athena to a Python object.

        Args:
            type_: The Athena data type name.
            value: The string value to convert, or None.
            type_hint: Optional Athena DDL type signature of the value.

        Returns:
            The converted value.
        """
        raise NotImplementedError  # pragma: no cover


class DefaultTypeConverter(Converter):
    """Default implementation of the Converter for standard Python types.

    This converter provides mappings for all standard Athena data types to
    their corresponding Python types using built-in conversion functions.
    It's used by the standard Cursor class by default.

    Supported conversions:
        - Numeric types: integer, bigint, real, double, decimal
        - String types: varchar, char
        - Date/time types: date, timestamp, time (with timezone support)
        - Boolean: boolean
        - Binary: varbinary
        - Complex types: array, map, row/struct
        - JSON: json

    When ``type_hint`` is provided (an Athena DDL type signature string like
    ``"array(row(name varchar, age integer))"``), nested values within complex
    types are converted according to the specified types instead of using
    heuristic inference.

    Example:
        >>> converter = DefaultTypeConverter()
        >>> converter.convert('integer', '42')
        42
        >>> converter.convert('date', '2023-01-15')
        datetime.date(2023, 1, 15)
        >>> converter.convert('array', '[1, 2, 3]', type_hint='array(varchar)')
        ['1', '2', '3']
    """

    _HIVE_SYNTAX_RE: ClassVar[re.Pattern[str]] = re.compile(r"[<>:]")
    _HIVE_REPLACEMENTS: ClassVar[dict[str, str]] = {"<": "(", ">": ")", ":": " "}

    def __init__(self) -> None:
        """Initialize the converter with the default conversion functions."""
        super().__init__(mappings=deepcopy(_DEFAULT_CONVERTERS), default=_to_default)
        self._parser = TypeSignatureParser()
        self._typed_converter = TypedValueConverter(
            converters=_DEFAULT_CONVERTERS,
            default_converter=_to_default,
            struct_parser=_to_struct,
        )
        self._parsed_hints: dict[str, TypeNode] = {}

    @staticmethod
    def _normalize_hive_syntax(type_str: str) -> str:
        """Normalize Hive-style DDL syntax to Trino-style.

        Converts angle-bracket notation (``array<struct<a:int>>``) to
        parenthesized notation (``array(struct(a int))``).

        Args:
            type_str: Type signature string, possibly using Hive syntax.

        Returns:
            Normalized type signature using Trino-style parenthesized notation.
        """
        if "<" not in type_str:
            return type_str
        return DefaultTypeConverter._HIVE_SYNTAX_RE.sub(
            lambda m: DefaultTypeConverter._HIVE_REPLACEMENTS[m.group()], type_str
        )

    @override
    def convert(self, type_: str, value: str | None, type_hint: str | None = None) -> Any | None:
        """Convert a string value to the appropriate Python type.

        When ``type_hint`` is provided, uses the typed converter for precise
        conversion of complex types. If the typed converter returns ``None``
        (indicating a parse failure), falls back to the standard untyped
        converter so that data is never silently lost.

        Args:
            type_: The Athena data type name (e.g., "integer", "varchar", "array").
            value: The string value to convert, or None.
            type_hint: Optional Athena DDL type signature for precise complex type
                conversion (e.g., "array(varchar)", "row(name varchar, age integer)").

        Returns:
            The converted Python value, or None if the input value was None.
        """
        if value is None:
            return None
        if type_hint:
            type_node = self._parse_type_hint(type_hint)
            result = self._typed_converter.convert(value, type_node)
            if result is not None:
                return result
            # Typed conversion returned None — this means a parse failure
            # (actual SQL NULLs are caught by the `value is None` check above).
            # Fall back to untyped conversion to avoid silent data loss.
            return self.get(type_)(value)
        converter = self.get(type_)
        return converter(value)

    def _parse_type_hint(self, type_hint: str) -> TypeNode:
        """Parse a type hint string into a TypeNode, with caching.

        Normalizes Hive-style syntax (``array<int>``) to Trino-style
        (``array(integer)``) before parsing, so both syntaxes share the
        same cache entry.

        Args:
            type_hint: Athena DDL type signature string.

        Returns:
            Parsed TypeNode.
        """
        normalized = self._normalize_hive_syntax(type_hint)
        if normalized not in self._parsed_hints:
            self._parsed_hints[normalized] = self._parser.parse(normalized)
        return self._parsed_hints[normalized]
