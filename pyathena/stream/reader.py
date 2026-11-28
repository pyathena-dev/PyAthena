# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The Arrow layout of the values that Athena DuckDB sends in a result stream.

Internal to :mod:`pyathena.stream`. This module knows how values are stored in
Arrow, not how they are converted: it names the Athena type of a field, casts the
types whose values Python cannot hold, and decodes the values that DuckDB stores in
its own binary layouts (``arrow.opaque``) to plain Python values. The converters of
:mod:`pyathena.stream.converter` receive these plain values.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import time, timedelta, timezone
from typing import TYPE_CHECKING, Any

from pyathena.converter import _canonicalize_type_name

if TYPE_CHECKING:
    from pyarrow import DataType, Field

# The field metadata that holds the DuckDB type name of a column or a nested value.
ATHENA_TYPE_KEY = b"ATHENA:type"

# The offset of a DuckDB TIME WITH TIME ZONE is stored as this bound minus the
# offset in seconds, in the low 24 bits; the microseconds of the day are above it.
_TIME_TZ_MAX_OFFSET = 16 * 60 * 60 - 1

# The Athena type names of the arrow.opaque types that DuckDB sends.
_OPAQUE_TYPE_NAMES: dict[str, str] = {
    "hugeint": "hugeint",
    "uhugeint": "uhugeint",
    "time_tz": "time with time zone",
    "bit": "bit",
    "bignum": "bignum",
}


def type_name(field: Field) -> str | None:
    """Get the Athena type name of a field, canonicalized as ``GetQueryResults`` names.

    The name comes from the ``ATHENA:type`` metadata that Athena DuckDB puts on every
    field, nested ones too; a field without it is named after its Arrow type.

    Args:
        field: The Arrow field.

    Returns:
        The name, such as ``hugeint``, ``array``, or ``time with time zone``; None for
        an Arrow type without an Athena name.
    """
    name = (field.metadata or {}).get(ATHENA_TYPE_KEY)
    if name:
        return _canonicalize_type_name(name.decode())
    return _arrow_type_name(field.type)


def _arrow_type_name(data_type: DataType) -> str | None:
    """Name an Arrow type as Athena DuckDB names the type that it sends as it.

    Args:
        data_type: The Arrow type.

    Returns:
        The Athena type name, or None.
    """
    import pyarrow as pa

    t = pa.types
    if t.is_dictionary(data_type):
        return _arrow_type_name(data_type.value_type)
    if isinstance(data_type, pa.Bool8Type) or t.is_boolean(data_type):
        return "boolean"
    if isinstance(data_type, pa.UuidType):
        return "uuid"
    if isinstance(data_type, pa.JsonType):
        return "json"
    if isinstance(data_type, pa.OpaqueType):
        return _OPAQUE_TYPE_NAMES.get(data_type.type_name)
    if isinstance(data_type, pa.BaseExtensionType):
        return None
    names: list[tuple[Callable[[DataType], bool], str]] = [
        (t.is_int8, "tinyint"),
        (t.is_int16, "smallint"),
        (t.is_int32, "integer"),
        (t.is_int64, "bigint"),
        (t.is_uint8, "utinyint"),
        (t.is_uint16, "usmallint"),
        (t.is_uint32, "uinteger"),
        (t.is_uint64, "ubigint"),
        (t.is_float32, "float"),
        (t.is_float64, "double"),
        (t.is_decimal, "decimal"),
        (t.is_string, "varchar"),
        (t.is_large_string, "varchar"),
        (t.is_binary, "blob"),
        (t.is_large_binary, "blob"),
        (t.is_date, "date"),
        (t.is_interval, "interval"),
        (t.is_list, "array"),
        (t.is_large_list, "array"),
        (t.is_fixed_size_list, "array"),
        (t.is_struct, "struct"),
        (t.is_map, "map"),
    ]
    for is_type, name in names:
        if is_type(data_type):
            return name
    if t.is_time(data_type):
        return "time_ns" if data_type.unit == "ns" else "time"
    if t.is_timestamp(data_type):
        if data_type.tz is None:
            return "timestamp_ns" if data_type.unit == "ns" else "timestamp"
        return "timestamptz_ns" if data_type.unit == "ns" else "timestamp with time zone"
    return None


def readable_type(data_type: DataType) -> DataType:
    """Get the type to cast an array to before ``to_pylist()``.

    Nanosecond timestamps and times, which Python cannot hold, are read as their
    int64 values; a dictionary is decoded when its values need that cast.

    Args:
        data_type: The Arrow type.

    Returns:
        The type to cast to, or ``data_type`` if no cast is needed.
    """
    import pyarrow as pa

    t = pa.types
    if (t.is_timestamp(data_type) or t.is_time(data_type)) and data_type.unit == "ns":
        return pa.int64()
    if t.is_dictionary(data_type):
        value_type = readable_type(data_type.value_type)
        return data_type if value_type == data_type.value_type else value_type
    if t.is_list(data_type):
        return pa.list_(data_type.value_field.with_type(readable_type(data_type.value_type)))
    if t.is_large_list(data_type):
        return pa.large_list(data_type.value_field.with_type(readable_type(data_type.value_type)))
    if t.is_fixed_size_list(data_type):
        return pa.list_(
            data_type.value_field.with_type(readable_type(data_type.value_type)),
            data_type.list_size,
        )
    if t.is_struct(data_type):
        return pa.struct(
            [
                data_type.field(i).with_type(readable_type(data_type.field(i).type))
                for i in range(data_type.num_fields)
            ]
        )
    if t.is_map(data_type):
        return pa.map_(
            data_type.key_field.with_type(readable_type(data_type.key_type)),
            data_type.item_field.with_type(readable_type(data_type.item_type)),
        )
    return data_type


def decoder(data_type: DataType) -> Callable[[Any], Any] | None:
    """Get the function that decodes the values that DuckDB stores in its own layout.

    ``to_pylist()`` reads an ``arrow.opaque`` value as the bytes of its storage. The
    decoder makes the plain Python value of each:

    - ``HUGEINT`` and ``UHUGEINT``: ``int``
    - ``TIME WITH TIME ZONE``: an aware ``time``
    - ``BIT``: its text, such as ``"101"``
    - ``BIGNUM``: ``int``

    Args:
        data_type: The Arrow type of a value, not a container.

    Returns:
        The decoder, or None for a value that ``to_pylist()`` reads as it is.
    """
    import pyarrow as pa

    if pa.types.is_dictionary(data_type):
        return decoder(data_type.value_type)
    if isinstance(data_type, pa.OpaqueType):
        return _OPAQUE_DECODERS.get(data_type.type_name)
    return None


def value_type(data_type: DataType) -> DataType:
    """Get the Arrow type of the values of a dictionary type, or the type itself.

    Args:
        data_type: The Arrow type.

    Returns:
        The type of the values.
    """
    import pyarrow as pa

    while pa.types.is_dictionary(data_type):
        data_type = data_type.value_type
    return data_type


def _decode_hugeint(value: bytes) -> int:
    return int.from_bytes(value, "little", signed=True)


def _decode_uhugeint(value: bytes) -> int:
    return int.from_bytes(value, "little", signed=False)


def _decode_time_tz(value: bytes) -> time:
    """Decode a DuckDB TIME WITH TIME ZONE.

    Args:
        value: The 8 bytes of the value, little-endian: the microseconds of the day
            in the high 40 bits, and the offset in the low 24.

    Returns:
        The time with a fixed-offset ``tzinfo``.
    """
    bits = int.from_bytes(value, "little")
    offset = _TIME_TZ_MAX_OFFSET - (bits & 0xFFFFFF)
    seconds, microsecond = divmod(bits >> 24, 1_000_000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    # DuckDB's 24:00:00, the end of the day, is midnight, as Python reads the text.
    return time(hour % 24, minute, second, microsecond, tzinfo=timezone(timedelta(seconds=offset)))


def _decode_bit(value: bytes) -> str:
    """Decode a DuckDB BIT.

    Args:
        value: The bytes of the value: the number of padding bits, then the bits,
            which start with the padding.

    Returns:
        The bits as ``0`` and ``1``.
    """
    return "".join(f"{b:08b}" for b in value[1:])[value[0] :]


def _decode_bignum(value: bytes) -> int:
    """Decode a DuckDB BIGNUM.

    Args:
        value: The bytes of the value: a 3-byte header whose top bit is set for a
            positive number, then the magnitude, big-endian. A negative number has
            every byte inverted.

    Returns:
        The number.
    """
    negative = not value[0] & 0x80
    if negative:
        value = bytes(~b & 0xFF for b in value)
    magnitude = int.from_bytes(value[3:], "big")
    return -magnitude if negative else magnitude


_OPAQUE_DECODERS: dict[str, Callable[[Any], Any]] = {
    "hugeint": _decode_hugeint,
    "uhugeint": _decode_uhugeint,
    "time_tz": _decode_time_tz,
    "bit": _decode_bit,
    "bignum": _decode_bignum,
}
