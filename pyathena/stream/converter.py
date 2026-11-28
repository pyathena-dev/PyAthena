# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Convert the values of a ``GetQueryResultStream`` result to Python values.

A :class:`StreamConverter` converts the values of a result stream as a
:class:`~pyathena.converter.Converter` converts the text of ``GetQueryResults``:
with conversion functions keyed by the Athena type name, which comes from the
``ATHENA:type`` metadata of each Arrow field, canonicalized as the type names of
``cursor.description`` are. A function receives a value that is never None: the
Python value that pyarrow reads, or the plain value that the stream reader decodes
from DuckDB's own layout (see :func:`pyathena.stream.reader.decoder`):

====================================  =========================================
Athena type                           Value that the function receives
====================================  =========================================
``hugeint``, ``uhugeint``             ``int``
``bignum``                            ``int``
``time with time zone``               aware ``time``
``bit``                               ``str``, such as ``"101"``
``uuid``                              ``uuid.UUID``
``json``                              ``str``, the JSON text
``interval``                          ``pyarrow.MonthDayNano``
``timestamp_ns``, ``timestamptz_ns``  ``int``: nanoseconds since the epoch
``time_ns``                           ``int``: nanoseconds since midnight
``float``                             ``float``, the 32-bit value widened
``geometry``, ``blob``                ``bytes``
``array``                             ``list`` of converted values
``struct``                            ``dict`` of converted values
``map``                               ``dict``, or ``list`` of key-value tuples
====================================  =========================================

Values in arrays, maps, and structs are converted by the functions of their own
types. A map is a dict when its key type is one of ``DICT_KEY_TYPES`` and its
converted keys are hashable and distinct, and a list of key-value tuples otherwise.
"""

from __future__ import annotations

import json
import struct
from collections.abc import Callable
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Context, Decimal, localcontext
from typing import TYPE_CHECKING, Any, cast

from pyathena.error import DataError
from pyathena.stream.reader import decoder, readable_type, type_name, value_type

if TYPE_CHECKING:
    from pyarrow import Array, Field

# A function that converts a value of a result stream, never None.
StreamConversion = Callable[[Any], Any]

_EPOCH = datetime(1970, 1, 1)

# DuckDB's infinite timestamps, which it writes as infinity and -infinity.
_INFINITE_TIMESTAMPS: dict[int, str] = {2**63 - 1: "infinity", -(2**63 - 1): "-infinity"}

# The Athena types whose default conversions give distinct, hashable values, and so
# can be the keys of a dict. A TIME WITH TIME ZONE cannot: aware times at the same
# instant compare equal. Nor can JSON, which decodes to any value, or a container.
DICT_KEY_TYPES: frozenset[str] = frozenset(
    {
        "boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "hugeint",
        "utinyint",
        "usmallint",
        "uinteger",
        "ubigint",
        "uhugeint",
        "bignum",
        "float",
        "double",
        "decimal",
        "varchar",
        "blob",
        "geometry",
        "bit",
        "uuid",
        "date",
        "time",
        "time_ns",
        "timestamp",
        "timestamp_s",
        "timestamp_ms",
        "timestamp_ns",
        "timestamp with time zone",
        "timestamptz_ns",
        "interval",
    }
)


class StreamConverter:
    """Converts the values of a ``GetQueryResultStream`` result, by Athena type name.

    The conversion functions of ``mappings`` are keyed by Athena type name, as
    those of :class:`~pyathena.converter.Converter` are; see the module docstring for
    the value that each receives. A type without a function keeps the value that the
    stream reader reads. Pass a converter to ``connect()`` or ``cursor()`` as
    ``stream_converter``.

    Example:
        >>> converter = DefaultStreamTypeConverter()
        >>> converter.set("hugeint", int)  # HUGEINT as int instead of Decimal
        >>> conn = pyathena.connect(..., stream_converter=converter)
    """

    def __init__(self, mappings: dict[str, StreamConversion] | None = None) -> None:
        """Initialize the converter.

        Args:
            mappings: Conversion functions keyed by Athena type name.
        """
        self._mappings: dict[str, StreamConversion] = dict(mappings) if mappings else {}

    @property
    def mappings(self) -> dict[str, StreamConversion]:
        """The conversion functions, keyed by Athena type name."""
        return self._mappings

    def get(self, type_: str) -> StreamConversion:
        """Get the conversion function of a type.

        Args:
            type_: The Athena type name.

        Returns:
            The function, or one that returns the value as it is if the type has
            none, as :meth:`pyathena.converter.Converter.get` returns the default
            function.
        """
        return self.mappings.get(type_, _identity)

    def set(self, type_: str, converter: StreamConversion) -> None:
        """Set the conversion function of a type.

        Args:
            type_: The Athena type name.
            converter: The function.
        """
        self.mappings[type_] = converter

    def remove(self, type_: str) -> None:
        """Remove the conversion function of a type, if any.

        Args:
            type_: The Athena type name.
        """
        self.mappings.pop(type_, None)

    def update(self, mappings: dict[str, StreamConversion]) -> None:
        """Set the conversion functions of several types.

        Args:
            mappings: Conversion functions keyed by Athena type name.
        """
        self.mappings.update(mappings)

    def column_reader(self, field: Field) -> Callable[[Array], list[Any]]:
        """Get the function that reads the values of a column of a result stream.

        The conversion functions are looked up here, once: a result set makes the
        readers of its columns from its first record batch, and a function changed
        after that applies to the next result sets.

        Args:
            field: The Arrow field of the column, from the schema of the stream.

        Returns:
            A function from an array of the column to its converted values.

        Raises:
            RuntimeError: If the lookup of a conversion function, here, or a
                conversion function, in the reader, raises ``StopIteration`` or
                ``StopAsyncIteration``, which would otherwise end the iteration of the
                rows early; the exception is its cause.
        """
        cast_type = readable_type(field.type)
        try:
            convert = self._field_converter(field)
        except (StopIteration, StopAsyncIteration) as e:
            # From a get() of a subclass; see read() below.
            raise RuntimeError("A conversion lookup ended an iteration.") from e
        if convert is None and cast_type == field.type:
            return lambda array: cast(list[Any], array.to_pylist())

        def read(array: Array) -> list[Any]:
            if cast_type != array.type:
                array = array.cast(cast_type)
            values = array.to_pylist()
            if convert is None:
                return cast(list[Any], values)
            try:
                return [None if v is None else convert(v) for v in values]
            except (StopIteration, StopAsyncIteration) as e:
                raise RuntimeError("A conversion function ended an iteration.") from e

        return read

    def _field_converter(self, field: Field) -> StreamConversion | None:
        """Compose the conversion of the values of a field, nested fields included.

        Args:
            field: The Arrow field.

        Returns:
            The conversion of a value that ``to_pylist()`` reads, with maps as lists
            of key-value tuples; None if the values are kept as they are.
        """
        import pyarrow as pa

        t = pa.types
        data_type = value_type(field.type)
        name = type_name(field)
        container: StreamConversion | None
        if t.is_list(data_type) or t.is_large_list(data_type) or t.is_fixed_size_list(data_type):
            item = self._field_converter(data_type.value_field)
            container = (
                None
                if item is None
                else lambda values: [None if v is None else item(v) for v in values]
            )
        elif t.is_struct(data_type):
            fields = {
                data_type.field(i).name: c
                for i in range(data_type.num_fields)
                if (c := self._field_converter(data_type.field(i))) is not None
            }
            container = (
                None
                if not fields
                else lambda value: {
                    k: v if v is None or k not in fields else fields[k](v) for k, v in value.items()
                }
            )
        elif t.is_map(data_type):
            container = self._map_converter(data_type)
        else:
            container = decoder(data_type)
        mapping = self.get(name) if name else None
        if mapping is None or mapping is _identity:
            return container
        if container is None:
            return mapping
        return lambda value: mapping(container(value))

    def _map_converter(self, data_type: Any) -> StreamConversion:
        """Compose the conversion of the values of a map type, read as key-value tuples.

        Args:
            data_type: The map type.

        Returns:
            The conversion, which makes a dict when the key type is one of
            ``DICT_KEY_TYPES`` and the converted keys are hashable and distinct.
        """
        key_converter = self._field_converter(data_type.key_field)
        item_converter = self._field_converter(data_type.item_field)
        key = _identity if key_converter is None else key_converter
        item = _identity if item_converter is None else item_converter

        def pairs(value: list[tuple[Any, Any]]) -> list[tuple[Any, Any]]:
            return [(key(k), None if v is None else item(v)) for k, v in value]

        if type_name(data_type.key_field) not in DICT_KEY_TYPES:
            return pairs

        def to_dict(value: list[tuple[Any, Any]]) -> dict[Any, Any] | list[tuple[Any, Any]]:
            entries = pairs(value)
            try:
                result = dict(entries)
            except TypeError:
                # Keys that a custom function makes unhashable.
                return entries
            # Keys that Python reads as equal, such as DuckDB's TIME 00:00:00 and
            # 24:00:00, keep every entry.
            return result if len(result) == len(entries) else entries

        return to_dict


class DefaultStreamTypeConverter(StreamConverter):
    """The default converter of ``GetQueryResultStream`` values for the row cursors.

    A scalar value is the Python value that
    :class:`~pyathena.converter.DefaultTypeConverter` makes of the ``GetQueryResults``
    text of the same value, so that both result fetchers return the same values:

    - ``HUGEINT``, ``UHUGEINT``: ``Decimal``
    - ``UUID``: ``str``; ``JSON``: decoded
    - ``BIGNUM``: its text
    - ``INTERVAL``: DuckDB's text, such as ``"1 year 2 months 3 days 04:05:06.789"``.
      Arrow holds the time of an interval in a signed 64-bit count of nanoseconds,
      about 2,562,047 hours; DuckDB's writer wraps a longer one around, which
      raises ``DataError`` when the wrapped count is not whole microseconds, and
      can go unnoticed for times beyond about 73,000 years.
    - ``TIMESTAMP_NS``, ``TIMESTAMPTZ_NS``, ``TIME_NS``: DuckDB's text, which Python
      cannot hold
    - ``FLOAT``: the float of its shortest text (see ``_to_shortest_float32()``).
      DuckDB writes more digits of the same 32-bit float for some large whole
      numbers, such as ``34501912`` for ``34501910``, and the floats differ.
    - ``TIMESTAMP WITH TIME ZONE``: with ``datetime.UTC``
    - ``GEOMETRY``: DuckDB's escaped text of its bytes

    ``TIME WITH TIME ZONE`` and ``BIT`` keep the values that the reader decodes, and
    the other types those of pyarrow. Values in arrays, maps, and structs are
    converted the same way and keep their types, unlike the text of
    ``GetQueryResults``.
    """

    def __init__(self) -> None:
        """Initialize the converter with the default conversion functions."""
        super().__init__(mappings=deepcopy(_DEFAULT_STREAM_CONVERTERS))


def _identity(value: Any) -> Any:
    return value


def _to_decimal(value: int) -> Decimal:
    return Decimal(value)


def _to_digits(value: int) -> str:
    """Write an int in decimal, beyond the digit limit of ``str(int)``.

    ``str()`` refuses ints of more than 4,300 digits by default, and so does
    ``Decimal(int)`` where the pure Python ``decimal`` module serves it.

    Args:
        value: The int.

    Returns:
        The decimal text.
    """
    sign, value = ("-", -value) if value < 0 else ("", value)
    chunks = []
    while value >= _DIGITS_CHUNK:
        value, chunk = divmod(value, _DIGITS_CHUNK)
        chunks.append(f"{chunk:018d}")
    chunks.append(str(value))
    return sign + "".join(reversed(chunks))


_DIGITS_CHUNK = 10**18


def _to_uuid_text(value: Any) -> str:
    return str(value)


def _escape_blob(value: Any) -> Any:
    r"""Write bytes as DuckDB writes a BLOB or GEOMETRY as text.

    Args:
        value: The bytes; another value is returned as it is.

    Returns:
        The text, with printable ASCII bytes other than the backslash and the quotes
        as themselves, and the other bytes as ``\xHH``.
    """
    if not isinstance(value, bytes):
        return value
    return "".join(chr(b) if b in _BLOB_TEXT_BYTES else f"\\x{b:02X}" for b in value)


# The bytes that DuckDB writes as themselves in the text of a BLOB.
_BLOB_TEXT_BYTES: frozenset[int] = frozenset(range(0x20, 0x7F)) - {0x22, 0x27, 0x5C}


def _format_fraction(nanoseconds: int) -> str:
    """Format the fraction of a second as DuckDB writes it: without trailing zeros."""
    if not nanoseconds:
        return ""
    return "." + f"{nanoseconds:09d}".rstrip("0")


def _format_timestamp_ns(value: int) -> str:
    if value in _INFINITE_TIMESTAMPS:
        return _INFINITE_TIMESTAMPS[value]
    seconds, nanoseconds = divmod(value, 1_000_000_000)
    moment = _EPOCH + timedelta(seconds=seconds)
    return f"{moment:%Y-%m-%d %H:%M:%S}{_format_fraction(nanoseconds)}"


def _format_timestamptz_ns(value: int) -> str:
    if value in _INFINITE_TIMESTAMPS:
        return _INFINITE_TIMESTAMPS[value]
    return _format_timestamp_ns(value) + "+00"


def _format_time_ns(value: int) -> str:
    seconds, nanoseconds = divmod(value, 1_000_000_000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    return f"{hour:02d}:{minute:02d}:{second:02d}{_format_fraction(nanoseconds)}"


def _format_interval(value: Any) -> str:
    """Format an interval as DuckDB writes it, such as ``1 year 2 months 3 days 04:05:06``.

    Args:
        value: The ``MonthDayNano`` of the interval.

    Returns:
        The text.
    """
    months, days, nanoseconds = value.months, value.days, value.nanoseconds
    if nanoseconds % 1000:
        # DuckDB intervals hold microseconds, which the Arrow writer multiplies into
        # a signed 64-bit count of nanoseconds; beyond about 2,562,047 hours, the
        # product wraps around.
        raise DataError(
            f"The interval {value!r} exceeds the time that an Arrow interval holds, "
            "about 2,562,047 hours; read it with result_fetcher='GetQueryResults'."
        )
    # Years and months are split as C divides, toward zero.
    years = int(months / 12)
    months -= years * 12
    parts = [
        f"{n} {unit}{'' if abs(n) == 1 else 's'}"
        for n, unit in ((years, "year"), (months, "month"), (days, "day"))
        if n
    ]
    if nanoseconds or not parts:
        sign = "-" if nanoseconds < 0 else ""
        # DuckDB intervals hold microseconds.
        seconds, microsecond = divmod(abs(nanoseconds) // 1000, 1_000_000)
        minutes, second = divmod(seconds, 60)
        hours, minute = divmod(minutes, 60)
        parts.append(
            f"{sign}{hours:02d}:{minute:02d}:{second:02d}{_format_fraction(microsecond * 1000)}"
        )
    return " ".join(parts)


def _to_shortest_float32(value: float) -> float:
    """Convert a FLOAT to the float of its shortest text, as DuckDB mostly writes it.

    The text is the shortest decimal that reads back as the same 32-bit float. When
    two decimals of that length read back as the value at the same distance from it,
    as 1048576.2 and 1048576.3 do for 1048576.25, the text has one more digit, as
    DuckDB writes it.

    Args:
        value: The value of the 32-bit float, widened to a Python float.

    Returns:
        The float of the text, such as 0.1 for the 32-bit float nearest to 0.1.
    """
    if value != value or value in (float("inf"), float("-inf")) or value == 0:
        return value
    # The magnitude, so that a value and its negation have the same digits.
    sign, magnitude = (-1.0, -value) if value < 0 else (1.0, value)
    # A context of its own, without the caller's or the default's traps; its
    # precision and exponents hold the exact decimal of any 32-bit float.
    context = Context(prec=1100, Emin=-999_999, Emax=999_999, traps=[])
    with localcontext(context):
        exact = Decimal.from_float(magnitude)
        low, high, inclusive = _float32_rounding_interval(magnitude)
        for digits in range(1, 10):
            # The decimals of this many digits on either side of the value; the
            # shortest text need not be the nearest decimal, as 1.2379401e27 is not
            # for 2**90.
            quantum = Decimal(1).scaleb(exact.adjusted() - digits + 1)
            candidates = set()
            for rounding in (ROUND_FLOOR, ROUND_CEILING):
                candidate = exact.quantize(quantum, rounding=rounding)
                if low <= candidate <= high if inclusive else low < candidate < high:
                    candidates.add(candidate)
            if not candidates:
                continue
            nearest = min(candidates, key=lambda c: abs(c - exact))
            if all(c == nearest or abs(c - exact) != abs(nearest - exact) for c in candidates):
                return sign * float(nearest)
    return value


def _float32_rounding_interval(value: float) -> tuple[Decimal, Decimal, bool]:
    """Get the decimals that round to a positive 32-bit float, exactly.

    Args:
        value: The 32-bit float, widened to a Python float. The decimal context must
            hold its exact decimal.

    Returns:
        The midpoints with the neighboring 32-bit floats, and whether they round to
        the value: under round-half-to-even, a midpoint rounds to the float with an
        even significand.
    """
    bits = struct.unpack("<I", struct.pack("<f", value))[0]
    exact = Decimal.from_float(value)
    lower = Decimal.from_float(struct.unpack("<f", struct.pack("<I", bits - 1))[0])
    if bits + 1 >= 0x7F800000:
        # Above the largest float, the next would-be float is 2**128.
        upper = Decimal(2) ** 128
    else:
        upper = Decimal.from_float(struct.unpack("<f", struct.pack("<I", bits + 1))[0])
    return (lower + exact) / 2, (exact + upper) / 2, bits % 2 == 0


def _to_utc(value: datetime) -> datetime:
    """Give a timestamp in UTC ``datetime.UTC``, as the text of ``GetQueryResults`` does.

    Athena DuckDB sends ``TIMESTAMP WITH TIME ZONE`` in UTC, which pyarrow reads with
    ``ZoneInfo("UTC")``; a timestamp in another zone is returned as it is.
    """
    if str(value.tzinfo) == "UTC":
        return value.replace(tzinfo=UTC)
    return value


_DEFAULT_STREAM_CONVERTERS: dict[str, StreamConversion] = {
    "hugeint": _to_decimal,
    "uhugeint": _to_decimal,
    "bignum": _to_digits,
    "uuid": _to_uuid_text,
    "json": json.loads,
    "interval": _format_interval,
    "timestamp_ns": _format_timestamp_ns,
    "timestamptz_ns": _format_timestamptz_ns,
    "time_ns": _format_time_ns,
    "float": _to_shortest_float32,
    "timestamp with time zone": _to_utc,
    "geometry": _escape_blob,
}
