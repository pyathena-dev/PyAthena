# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Convert the values of a ``GetQueryResultStream`` result to Python values.

The row result sets read each column of a record batch with the function that
:func:`column_reader` returns for its Arrow type. A scalar value is the Python value
that :class:`~pyathena.converter.DefaultTypeConverter` makes of the text of the same
value from ``GetQueryResults``, so that both result fetchers return the same values:

- ``HUGEINT`` and ``UHUGEINT`` (``arrow.opaque``) as ``Decimal``
- ``UUID`` (``arrow.uuid``) as ``str``
- ``JSON`` (``arrow.json``) decoded
- ``TIME WITH TIME ZONE`` (``arrow.opaque``) as an aware ``time``
- ``BIT`` and ``BIGNUM`` (``arrow.opaque``) as their text, such as ``"101"``
- ``INTERVAL`` as its DuckDB text, such as ``"1 year 2 months 3 days 04:05:06.789"``
- ``TIMESTAMP_NS``, ``TIMESTAMPTZ_NS``, and ``TIME_NS`` as their DuckDB text, which
  Python cannot hold
- ``FLOAT`` as the float of its shortest text, which reads back as the same 32-bit
  float, with one more digit when two shortest texts are equally near (see
  ``_to_shortest_float32()``). DuckDB writes the same text for almost every value;
  for some large whole numbers it writes more digits of the same 32-bit float, such
  as ``34501912`` for ``34501910``, and the two Python floats differ.
- ``TIMESTAMP WITH TIME ZONE`` with ``datetime.UTC``
- ``GEOMETRY``, which is Arrow binary as ``BLOB`` is, as DuckDB's escaped text,
  told apart by the ``ATHENA:type`` metadata of its field

The other values are those of pyarrow, as are the values of Arrow layouts that
Athena DuckDB does not send, such as run-end encoding, list views, and unions.
Values in arrays, maps, and structs are converted the same way, and so are typed,
unlike the text of ``GetQueryResults``. A map is a dict when its key type gives
safe dict keys (see :func:`_is_dict_key`) and its converted keys are distinct, and a
list of key-value tuples otherwise; the key type decides, not the values.
"""

from __future__ import annotations

import json
import re
import struct
from collections.abc import Callable
from datetime import UTC, datetime, time, timedelta, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, Context, Decimal, localcontext
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from pyarrow import Array, DataType, Field

# The field metadata that holds the DuckDB type name of a column or a nested value.
_ATHENA_TYPE_KEY = b"ATHENA:type"

# A function that converts one value, never None.
_ValueConverter = Callable[[Any], Any]

_EPOCH = datetime(1970, 1, 1)
# The offset of a DuckDB TIME WITH TIME ZONE is stored as this bound minus the
# offset in seconds, in the low 24 bits; the microseconds of the day are above it.
_TIME_TZ_MAX_OFFSET = 16 * 60 * 60 - 1
# The zone of an Arrow timestamp type that is a fixed UTC offset.
_FIXED_OFFSET_PATTERN = re.compile(r"[+-]\d{2}:\d{2}")


def column_reader(field: Field) -> Callable[[Array], list[Any]]:
    """Get the function that reads the values of a column.

    Args:
        field: The Arrow field of the column, from the schema of the stream.

    Returns:
        A function from an array of the column to its Python values.
    """
    data_type = field.type
    converter = _value_converter(field)
    cast_type = _readable_type(data_type)
    if converter is None and cast_type == data_type and not _contains_map(data_type):
        return lambda array: cast(list[Any], array.to_pylist())

    def read(array: Array) -> list[Any]:
        if cast_type != array.type:
            array = array.cast(cast_type)
        # Maps are read as key-value tuples, which their converters make dicts.
        values = array.to_pylist()
        if converter is None:
            # Maps under an extension type that pyarrow converts in its own way.
            return cast(list[Any], values)
        return [None if v is None else converter(v) for v in values]

    return read


def _value_converter(field: Field) -> _ValueConverter | None:
    """Get the converter of the values of a field, as ``to_pylist()`` reads them.

    Maps are read as lists of key-value tuples; the converter of a map type makes
    them dicts when the keys are safe dict keys.

    Args:
        field: The Arrow field.

    Returns:
        The converter, or None if the values need no conversion.
    """
    import pyarrow as pa

    data_type = field.type
    t = pa.types
    if (field.metadata or {}).get(_ATHENA_TYPE_KEY) == b"GEOMETRY" and (
        t.is_binary(data_type) or t.is_large_binary(data_type)
    ):
        return _escape_blob
    if isinstance(data_type, pa.UuidType):
        return str
    if isinstance(data_type, pa.JsonType):
        return json.loads
    if isinstance(data_type, pa.OpaqueType):
        return _OPAQUE_CONVERTERS.get(data_type.type_name)
    if isinstance(data_type, pa.BaseExtensionType):
        # bool8 and extension types that pyarrow converts in their own way.
        return None
    if t.is_dictionary(data_type):
        return _value_converter(field.with_type(data_type.value_type))
    if t.is_interval(data_type):
        return _format_interval
    if t.is_float32(data_type):
        return _to_shortest_float32
    if t.is_timestamp(data_type):
        if data_type.unit == "ns":
            return _format_timestamp_ns if data_type.tz is None else _format_timestamptz_ns
        if data_type.tz in ("UTC", "+00:00"):
            return _replace_utc
        return None
    if t.is_time(data_type) and data_type.unit == "ns":
        return _format_time_ns
    if t.is_map(data_type):
        return _map_converter(data_type)
    if t.is_list(data_type) or t.is_large_list(data_type) or t.is_fixed_size_list(data_type):
        item = _value_converter(data_type.value_field)
        if item is None:
            return None
        return lambda values: [None if v is None else item(v) for v in values]
    if t.is_struct(data_type):
        converters = {
            data_type.field(i).name: c
            for i in range(data_type.num_fields)
            if (c := _value_converter(data_type.field(i))) is not None
        }
        if not converters:
            return None
        return lambda value: {
            k: v if v is None or k not in converters else converters[k](v) for k, v in value.items()
        }
    return None


def _map_converter(data_type: DataType) -> _ValueConverter:
    """Get the converter of the values of a map type, read as key-value tuples.

    Args:
        data_type: The map type.

    Returns:
        The converter, which makes a dict when the keys are safe dict keys.
    """
    key = _value_converter(data_type.key_field) or _identity
    item = _value_converter(data_type.item_field) or _identity

    def pairs(value: list[tuple[Any, Any]]) -> list[tuple[Any, Any]]:
        return [(key(k), None if v is None else item(v)) for k, v in value]

    if not _is_dict_key(data_type.key_field):
        return pairs

    def to_dict(value: list[tuple[Any, Any]]) -> dict[Any, Any] | list[tuple[Any, Any]]:
        entries = pairs(value)
        result = dict(entries)
        # Keys that Python reads as equal, such as DuckDB's TIME 00:00:00 and
        # 24:00:00, keep every entry as pairs.
        return result if len(result) == len(entries) else entries

    return to_dict


def _identity(value: Any) -> Any:
    return value


def _readable_type(data_type: DataType) -> DataType:
    """Get the type to cast a type to before ``to_pylist()``.

    Nanosecond timestamps and times are read as their int64 values, which Python
    cannot hold otherwise; their converters format them.

    Args:
        data_type: The Arrow type.

    Returns:
        The type, with nanosecond timestamps and times replaced by int64.
    """
    import pyarrow as pa

    t = pa.types
    if (t.is_timestamp(data_type) or t.is_time(data_type)) and data_type.unit == "ns":
        return pa.int64()
    if t.is_dictionary(data_type):
        # Decoded when its values need a cast.
        value_type = _readable_type(data_type.value_type)
        return data_type if value_type == data_type.value_type else value_type
    if t.is_list(data_type):
        return pa.list_(data_type.value_field.with_type(_readable_type(data_type.value_type)))
    if t.is_large_list(data_type):
        return pa.large_list(data_type.value_field.with_type(_readable_type(data_type.value_type)))
    if t.is_fixed_size_list(data_type):
        return pa.list_(
            data_type.value_field.with_type(_readable_type(data_type.value_type)),
            data_type.list_size,
        )
    if t.is_struct(data_type):
        return pa.struct(
            [
                data_type.field(i).with_type(_readable_type(data_type.field(i).type))
                for i in range(data_type.num_fields)
            ]
        )
    if t.is_map(data_type):
        return pa.map_(
            data_type.key_field.with_type(_readable_type(data_type.key_type)),
            data_type.item_field.with_type(_readable_type(data_type.item_type)),
        )
    return data_type


def _escape_blob(value: bytes) -> str:
    r"""Write bytes as DuckDB writes a BLOB or GEOMETRY as text.

    Args:
        value: The bytes.

    Returns:
        The text, with printable ASCII bytes other than the backslash as themselves
        and the other bytes as ``\xHH``.
    """
    return "".join(chr(b) if 0x20 <= b < 0x7F and b != 0x5C else f"\\x{b:02X}" for b in value)


def _to_hugeint(value: bytes) -> Decimal:
    return Decimal(int.from_bytes(value, "little", signed=True))


def _to_uhugeint(value: bytes) -> Decimal:
    return Decimal(int.from_bytes(value, "little", signed=False))


def _to_time_tz(value: bytes) -> time:
    """Convert a DuckDB TIME WITH TIME ZONE to an aware time.

    Args:
        value: The 8 bytes of the value, little-endian.

    Returns:
        The time with a fixed-offset ``tzinfo``.
    """
    bits = int.from_bytes(value, "little")
    micros = bits >> 24
    offset = _TIME_TZ_MAX_OFFSET - (bits & 0xFFFFFF)
    seconds, microsecond = divmod(micros, 1_000_000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    return time(hour, minute, second, microsecond, tzinfo=timezone(timedelta(seconds=offset)))


def _to_bit(value: bytes) -> str:
    """Convert a DuckDB BIT to its text.

    Args:
        value: The bytes of the value: the number of padding bits, then the bits,
            which start with the padding.

    Returns:
        The bits as ``0`` and ``1``.
    """
    bits = "".join(f"{b:08b}" for b in value[1:])
    return bits[value[0] :]


def _to_bignum(value: bytes) -> str:
    """Convert a DuckDB BIGNUM to its text.

    Args:
        value: The bytes of the value: a 3-byte header whose top bit is set for a
            positive number, then the magnitude, big-endian. A negative number has
            every byte inverted.

    Returns:
        The decimal text.
    """
    negative = not value[0] & 0x80
    if negative:
        value = bytes(~b & 0xFF for b in value)
    text = _digits(int.from_bytes(value[3:], "big"))
    return f"-{text}" if negative and text != "0" else text


def _digits(value: int) -> str:
    """Write a non-negative int in decimal, beyond the digit limit of ``str(int)``.

    ``str()`` refuses ints of more than 4,300 digits by default, and so does
    ``Decimal(int)`` where the pure Python ``decimal`` module serves it.

    Args:
        value: The int.

    Returns:
        The decimal digits.
    """
    chunks = []
    while value >= _DIGITS_CHUNK:
        value, chunk = divmod(value, _DIGITS_CHUNK)
        chunks.append(f"{chunk:018d}")
    chunks.append(str(value))
    return "".join(reversed(chunks))


_DIGITS_CHUNK = 10**18


_OPAQUE_CONVERTERS: dict[str, _ValueConverter] = {
    "hugeint": _to_hugeint,
    "uhugeint": _to_uhugeint,
    "time_tz": _to_time_tz,
    "bit": _to_bit,
    "bignum": _to_bignum,
}


def _format_fraction(nanoseconds: int) -> str:
    """Format the fraction of a second as DuckDB writes it: without trailing zeros."""
    if not nanoseconds:
        return ""
    return "." + f"{nanoseconds:09d}".rstrip("0")


# DuckDB's infinite timestamps, which it writes as infinity and -infinity.
_INFINITE_TIMESTAMPS: dict[int, str] = {2**63 - 1: "infinity", -(2**63 - 1): "-infinity"}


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
        micros = abs(nanoseconds) // 1000
        seconds, microsecond = divmod(micros, 1_000_000)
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


def _replace_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC)


def _contains_map(data_type: DataType) -> bool:
    """Tell whether an Arrow type has a map at any level.

    Args:
        data_type: The Arrow type.

    Returns:
        Whether the type has a map.
    """
    import pyarrow as pa

    data_type = _value_type(data_type)
    if pa.types.is_map(data_type):
        return True
    if pa.types.is_nested(data_type):
        return any(_contains_map(data_type.field(i).type) for i in range(data_type.num_fields))
    return False


# The DuckDB types of arrow.opaque keys whose converted values are distinct and hashable.
# A TIME WITH TIME ZONE is not: aware times at the same instant compare equal.
_OPAQUE_DICT_KEYS: frozenset[str] = frozenset({"hugeint", "uhugeint", "bit", "bignum"})


def _is_dict_key(key_field: Field) -> bool:
    """Tell whether every value of the key field of a map type is a safe dict key.

    These are the values that convert to distinct, hashable Python values: integers,
    floats, booleans, strings, binaries, decimals, dates, times, timestamps,
    durations, and intervals, with timestamps only without a zone or in UTC, as a
    local time can repeat; also dictionary-encoded, and the keys of ``arrow.bool8``, ``arrow.uuid``,
    and the ``arrow.opaque`` types of ``_OPAQUE_DICT_KEYS``. Other keys, such as nested
    values, unions, whose members can give equal values, JSON, which decodes to any
    value, and other extension types, registered or not, are not.

    Args:
        key_field: The key field of the map type.

    Returns:
        Whether the keys can be the keys of a dict.
    """
    import pyarrow as pa

    if b"ARROW:extension:name" in (key_field.metadata or {}):
        # An extension type that pyarrow does not know, read as its storage type.
        return False
    data_type = key_field.type
    while pa.types.is_dictionary(data_type):
        data_type = data_type.value_type
    if isinstance(data_type, (pa.Bool8Type, pa.UuidType)):
        return True
    if isinstance(data_type, pa.OpaqueType):
        return data_type.type_name in _OPAQUE_DICT_KEYS
    if isinstance(data_type, pa.BaseExtensionType):
        return False
    t = pa.types
    if t.is_timestamp(data_type) and not _is_fixed_zone(data_type.tz):
        # A local time can repeat in a zone with daylight saving time.
        return False
    return bool(
        t.is_integer(data_type)
        or t.is_floating(data_type)
        or t.is_boolean(data_type)
        or t.is_string(data_type)
        or t.is_large_string(data_type)
        or t.is_string_view(data_type)
        or t.is_binary(data_type)
        or t.is_large_binary(data_type)
        or t.is_binary_view(data_type)
        or t.is_fixed_size_binary(data_type)
        or t.is_decimal(data_type)
        or t.is_date(data_type)
        or t.is_time(data_type)
        or t.is_timestamp(data_type)
        or t.is_duration(data_type)
        or t.is_interval(data_type)
    )


def _is_fixed_zone(zone: str | None) -> bool:
    """Tell whether the zone of an Arrow timestamp type has one fixed offset.

    Args:
        zone: The zone: None, ``UTC``, an offset such as ``+05:30``, or a zone name.

    Returns:
        Whether every local time of the zone is one instant.
    """
    return zone is None or zone == "UTC" or bool(_FIXED_OFFSET_PATTERN.fullmatch(zone))


def _value_type(data_type: DataType) -> DataType:
    """Get the Arrow type of the Python values of a type.

    That is the storage type of an extension type, and the value type of a
    dictionary type.

    Args:
        data_type: The Arrow type.

    Returns:
        The type of the values.
    """
    import pyarrow as pa

    while True:
        if isinstance(data_type, pa.BaseExtensionType):
            data_type = data_type.storage_type
        elif pa.types.is_dictionary(data_type):
            data_type = data_type.value_type
        else:
            return data_type
