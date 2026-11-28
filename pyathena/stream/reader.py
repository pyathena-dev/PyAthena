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
:mod:`pyathena.stream.converter` receive these plain values. It also writes the
text that DuckDB writes for the values that have no Python or Arrow type of their
own, and replaces the Arrow types that pandas and Polars do not read in the tables
of the Arrow, pandas, and Polars cursors (:func:`normalize_table`, and
:func:`to_polars` for Polars).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import time, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal

from pyathena.converter import _canonicalize_type_name
from pyathena.error import DataError

if TYPE_CHECKING:
    import polars as pl
    from pyarrow import Array, DataType, Field, Table

# The library whose frame normalize_table() prepares a table for.
FrameLibrary = Literal["arrow", "pandas", "polars"]

# The Arrow type of HUGEINT and UHUGEINT outside Polars, which holds every value of
# both: UHUGEINT goes up to 2**128 - 1, a number of 39 digits.
_HUGEINT_ARROW_PRECISION = 39

# The prefix of the field metadata of an extension type that pyarrow does not register.
_EXTENSION_KEY_PREFIX = b"ARROW:extension:"

# The field metadata that holds the DuckDB type name of a column or a nested value.
ATHENA_TYPE_KEY = b"ATHENA:type"

# The offset of a DuckDB TIME WITH TIME ZONE is stored as this bound minus the
# offset in seconds, in the low 24 bits; the microseconds of the day are above it.
_TIME_TZ_MAX_OFFSET = 16 * 60 * 60 - 1

# The size of the parts in which format_digits() writes an int.
_DIGITS_CHUNK = 10**18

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


def normalize_table(table: Table, target: FrameLibrary) -> Table:
    """Replace the types of a table of a result stream that the target does not read.

    The types are replaced in arrays, maps, and structs too:

    - ``boolean`` (``arrow.bool8``): ``bool``
    - ``hugeint``, ``uhugeint``: ``decimal256(39, 0)``, or the 16 bytes of their
      storage for Polars, which :func:`to_polars` reads as
      ``Int128`` and ``UInt128``
    - ``uuid``, ``json``, ``time with time zone``, ``bit``, ``bignum``: ``string``,
      the text that DuckDB writes, as ``GetQueryResults`` gives it
    - ``interval``: kept for Arrow; DuckDB's text (see :func:`format_interval`) for
      pandas and Polars
    - ``geometry`` and other extension types: kept for Arrow; their storage type,
      such as ``binary``, for pandas and Polars

    For pandas and Polars, the names of extension types that pyarrow does not
    register, such as ``geoarrow.wkb`` on a ``geometry`` field, are removed from the
    field metadata, so that Polars 2 does not read such a column as an extension
    type. The columns that hold none of these types are kept as they are, without
    copies.

    Args:
        table: The table, whose record batches are those of the stream.
        target: The library whose frame is built from the table. For ``"polars"``,
            HUGEINT and UHUGEINT values are kept as the 16 bytes of their storage,
            which :func:`to_polars` reads.

    Returns:
        The table.

    Raises:
        DataError: If an interval for pandas or Polars holds a time that Arrow does
            not hold; see :func:`format_interval`.
    """
    import pyarrow as pa

    if not table.num_columns:
        # A table without columns keeps its number of rows only as it is.
        return table
    columns = []
    fields = []
    for field, column in zip(table.schema, table.columns, strict=True):
        # The type of a column without chunks is normalized as that of an empty array.
        chunks = column.chunks or [pa.nulls(0, field.type)]
        # Whether an array is replaced depends on its type alone, as does the new type.
        normalized = [_normalize(chunk, target) for chunk in chunks]
        if normalized[0] is None:
            columns.append(column)
            fields.append(field)
            continue
        data_type = normalized[0].type
        columns.append(pa.chunked_array(normalized, data_type))
        fields.append(field.with_type(data_type))
    if target != "arrow":
        for i, field in enumerate(fields):
            plain = _without_extension_names(field)
            if not plain.equals(field, check_metadata=True):
                # A cast that changes the metadata of nested fields copies no values.
                columns[i] = columns[i].cast(plain.type)
                fields[i] = plain
    return pa.Table.from_arrays(columns, schema=pa.schema(fields, metadata=table.schema.metadata))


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


def _time_tz_parts(value: bytes) -> tuple[int, int, int, int, int]:
    """Split a DuckDB TIME WITH TIME ZONE into its fields.

    Args:
        value: The 8 bytes of the value, little-endian: the microseconds of the day
            in the high 40 bits, and the offset in the low 24.

    Returns:
        The hour, which is 24 for DuckDB's end of the day, the minute, the second, the
        microsecond, and the offset from UTC in seconds.
    """
    bits = int.from_bytes(value, "little")
    offset = _TIME_TZ_MAX_OFFSET - (bits & 0xFFFFFF)
    seconds, microsecond = divmod(bits >> 24, 1_000_000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    return hour, minute, second, microsecond, offset


def _decode_time_tz(value: bytes) -> time:
    """Decode a DuckDB TIME WITH TIME ZONE.

    Args:
        value: The 8 bytes of the value; see ``_time_tz_parts()``.

    Returns:
        The time with a fixed-offset ``tzinfo``.
    """
    hour, minute, second, microsecond, offset = _time_tz_parts(value)
    # DuckDB's 24:00:00, the end of the day, is midnight, as Python reads the text.
    return time(hour % 24, minute, second, microsecond, tzinfo=timezone(timedelta(seconds=offset)))


def format_time_tz(value: bytes) -> str:
    """Write a DuckDB TIME WITH TIME ZONE as DuckDB writes it, such as ``12:34:56+05:30``.

    The minutes and seconds of the offset are written only when they are not zero,
    as in ``12:34:56.789+05``, and the end of the day is ``24:00:00``.

    Args:
        value: The 8 bytes of the value; see ``_time_tz_parts()``.

    Returns:
        The text.
    """
    hour, minute, second, microsecond, offset = _time_tz_parts(value)
    hours, rest = divmod(abs(offset), 3600)
    minutes, seconds = divmod(rest, 60)
    zone = f"{'-' if offset < 0 else '+'}{hours:02d}"
    if minutes or seconds:
        zone += f":{minutes:02d}"
    if seconds:
        zone += f":{seconds:02d}"
    return f"{hour:02d}:{minute:02d}:{second:02d}{format_fraction(microsecond * 1000)}{zone}"


def format_fraction(nanoseconds: int) -> str:
    """Format the fraction of a second as DuckDB writes it: without trailing zeros."""
    if not nanoseconds:
        return ""
    return "." + f"{nanoseconds:09d}".rstrip("0")


def format_digits(value: int) -> str:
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


def format_interval(value: Any) -> str:
    """Format an interval as DuckDB writes it, such as ``1 year 2 months 3 days 04:05:06``.

    Args:
        value: The ``MonthDayNano`` of the interval.

    Returns:
        The text.

    A time that DuckDB's writer wrapped around and that is still whole
    microseconds, which takes a time beyond about 73,000 years, goes unnoticed.

    Raises:
        DataError: If the time of the interval is not whole microseconds, as when
            DuckDB's writer wrapped a time longer than Arrow holds.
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
            f"{sign}{hours:02d}:{minute:02d}:{second:02d}{format_fraction(microsecond * 1000)}"
        )
    return " ".join(parts)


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


def _normalize(array: Array, target: FrameLibrary) -> Array | None:
    """Replace the types of an array that the target does not read, recursively.

    Args:
        array: The array.
        target: The library whose frame is built from the array.

    Returns:
        The array with the types of :func:`normalize_table`, or None if it holds none
        of the types that are replaced.
    """
    import pyarrow as pa

    t = pa.types
    data_type = array.type
    if isinstance(data_type, pa.Bool8Type):
        return array.storage.cast(pa.bool_())
    if isinstance(data_type, pa.UuidType):
        return _map_values(array.storage, lambda v: str(uuid.UUID(bytes=v)), pa.string())
    if isinstance(data_type, pa.JsonType):
        return array.storage
    if isinstance(data_type, pa.OpaqueType):
        return _normalize_opaque(array, target)
    if isinstance(data_type, pa.BaseExtensionType):
        # Another extension type, such as a GeoArrow type that is registered.
        if target == "arrow":
            return None
        storage = array.storage
        normalized = _normalize(storage, target)
        return storage if normalized is None else normalized
    if t.is_interval(data_type) and target != "arrow":
        return _map_values(array, format_interval, pa.string())
    if t.is_list(data_type) or t.is_large_list(data_type):
        offsets, values = _list_parts(array)
        values = _normalize(values, target)
        if values is None:
            return None
        list_type = pa.list_ if t.is_list(data_type) else pa.large_list
        array_class = pa.ListArray if t.is_list(data_type) else pa.LargeListArray
        return array_class.from_arrays(
            offsets,
            values,
            type=list_type(data_type.value_field.with_type(values.type)),
            mask=_null_mask(array),
        )
    if t.is_fixed_size_list(data_type):
        size = data_type.list_size
        values = _normalize(array.values.slice(array.offset * size, len(array) * size), target)
        if values is None:
            return None
        return pa.FixedSizeListArray.from_arrays(
            values,
            type=pa.list_(data_type.value_field.with_type(values.type), size),
            mask=_null_mask(array),
        )
    if t.is_struct(data_type):
        # DuckDB writes the children of a NULL struct as NULL. flatten(), which would
        # hide them, fails for a union child on some pyarrow releases.
        children = [array.field(i) for i in range(data_type.num_fields)]
        normalized = [_normalize(child, target) for child in children]
        if all(child is None for child in normalized):
            return None
        arrays = [o if n is None else n for o, n in zip(children, normalized, strict=True)]
        return pa.StructArray.from_arrays(
            arrays,
            fields=[data_type.field(i).with_type(a.type) for i, a in enumerate(arrays)],
            mask=_null_mask(array),
        )
    if t.is_map(data_type):
        offsets, entries = _list_parts(array)
        keys, items = entries.field(0), entries.field(1)
        new_keys, new_items = _normalize(keys, target), _normalize(items, target)
        if new_keys is None and new_items is None:
            return None
        keys = keys if new_keys is None else new_keys
        items = items if new_items is None else new_items
        return pa.MapArray.from_arrays(
            offsets,
            keys,
            items,
            type=pa.map_(
                data_type.key_field.with_type(keys.type),
                data_type.item_field.with_type(items.type),
                # Converted keys, such as BIGNUM text, can sort otherwise.
                keys_sorted=data_type.keys_sorted and new_keys is None,
            ),
            mask=_null_mask(array),
        )
    return None


def _normalize_opaque(array: Array, target: FrameLibrary) -> Array | None:
    """Replace an array of one of DuckDB's own binary layouts.

    Args:
        array: The ``arrow.opaque`` array.
        target: The library whose frame is built from the array.

    Returns:
        The array: HUGEINT and UHUGEINT as ``decimal256(39, 0)``, or as their storage
        for Polars; TIME WITH TIME ZONE, BIT, and BIGNUM as DuckDB's text; another
        layout as its storage, or None for Arrow, which keeps it.
    """
    import pyarrow as pa

    type_name = array.type.type_name
    storage = array.storage
    decode = decoder(array.type)
    if type_name in ("hugeint", "uhugeint") and decode is not None:
        if target == "polars":
            return storage
        return _map_values(
            storage, lambda v: Decimal(decode(v)), pa.decimal256(_HUGEINT_ARROW_PRECISION, 0)
        )
    if type_name == "time_tz":
        return _map_values(storage, format_time_tz, pa.string())
    if type_name == "bit" and decode is not None:
        return _map_values(storage, decode, pa.string())
    if type_name == "bignum" and decode is not None:
        return _map_values(storage, lambda v: format_digits(decode(v)), pa.string())
    return None if target == "arrow" else storage


def _map_values(array: Array, function: Callable[[Any], Any], data_type: DataType) -> Array:
    """Apply a function to the values of an array, keeping its NULL values.

    Args:
        array: The array.
        function: The function, which receives the Python value of each non-NULL value.
        data_type: The Arrow type of the values that the function returns.

    Returns:
        The array of the returned values.
    """
    import pyarrow as pa

    return pa.array([None if v is None else function(v) for v in array.to_pylist()], data_type)


def _without_extension_names(field: Field) -> Field:
    """Remove the extension names and metadata from the metadata of a field, recursively.

    Args:
        field: The field.

    Returns:
        The field, with those of its nested fields too.
    """
    import pyarrow as pa

    t = pa.types
    data_type = field.type
    if t.is_list(data_type):
        data_type = pa.list_(_without_extension_names(data_type.value_field))
    elif t.is_large_list(data_type):
        data_type = pa.large_list(_without_extension_names(data_type.value_field))
    elif t.is_fixed_size_list(data_type):
        data_type = pa.list_(_without_extension_names(data_type.value_field), data_type.list_size)
    elif t.is_struct(data_type):
        data_type = pa.struct([_without_extension_names(f) for f in data_type])
    elif t.is_map(data_type):
        data_type = pa.map_(
            _without_extension_names(data_type.key_field),
            _without_extension_names(data_type.item_field),
            keys_sorted=data_type.keys_sorted,
        )
    metadata = {
        k: v for k, v in (field.metadata or {}).items() if not k.startswith(_EXTENSION_KEY_PREFIX)
    }
    field = field.with_type(data_type)
    return field.with_metadata(metadata) if metadata else field.remove_metadata()


def _list_parts(array: Array) -> tuple[Array, Array]:
    """Get the offsets and the values of the lists or maps of an array.

    The values are those of the lists of the array alone, also of a slice of it, so
    that the values of other rows are not converted, and the offsets start at 0, so
    that the array is built again with its NULL values (see ``_null_mask()``).

    Args:
        array: The array of lists or maps.

    Returns:
        The offsets, starting at 0, and the values that they point into.
    """
    import pyarrow.compute as pc

    offsets = array.offsets
    first, last = offsets[0].as_py(), offsets[-1].as_py()
    values = array.values
    if not array.offset and not first and last == len(values):
        return offsets, values
    return pc.subtract(offsets, offsets[0]), values.slice(first, last - first)


def _null_mask(array: Array) -> Array | None:
    """Get the mask of the NULL values of an array, or None without any."""
    return array.is_null() if array.null_count else None


def to_polars(table: Table, names: list[str]) -> pl.DataFrame:
    """Build the Polars DataFrame of a table of a ``GetQueryResultStream`` result.

    The types that Polars does not read are replaced (see :func:`normalize_table`),
    and HUGEINT and UHUGEINT values
    become ``Int128`` and ``UInt128``, which Polars holds but does not convert to
    Arrow or pandas.

    Args:
        table: The table, whose record batches are those of the stream.
        names: The names of the columns of the DataFrame, in column order.

    Returns:
        The DataFrame.

    Raises:
        DataError: If an interval holds a time that Arrow does not hold.
    """
    import polars as pl

    normalized = normalize_table(table, "polars").rename_columns(names)
    df = pl.from_arrow(normalized)
    assert isinstance(df, pl.DataFrame)
    exprs = []
    for i, (name, field) in enumerate(zip(names, table.schema, strict=True)):
        # By position: pl.col() reads a name such as "^x$" as a regular expression.
        converted = _int128_expr(pl.nth(i), field.type, df.dtypes[i])
        if converted is not None:
            exprs.append(converted[0].alias(name))
    return df.with_columns(exprs) if exprs else df


def _int128_expr(
    expr: pl.Expr, data_type: DataType, dtype: pl.DataType
) -> tuple[pl.Expr, pl.DataType] | None:
    """Get the expression that reads the HUGEINT and UHUGEINT values of a column.

    :func:`normalize_table` keeps these values for Polars as the 16 bytes of their
    storage, little-endian, which Polars reads as binary values.

    Args:
        expr: The expression of the values.
        data_type: The Arrow type of the values in the stream.
        dtype: The Polars type of the values that ``polars.from_arrow()`` read.

    Returns:
        The expression that reads them as ``Int128`` and ``UInt128``, and the Polars
        type of its values; None if the values hold neither type.
    """
    import polars as pl
    import pyarrow as pa

    t = pa.types
    if isinstance(data_type, pa.OpaqueType):
        int_type = {"hugeint": pl.Int128, "uhugeint": pl.UInt128}.get(data_type.type_name)
        if int_type is None:
            return None
        return expr.bin.reinterpret(dtype=int_type, endianness="little"), int_type()
    if isinstance(data_type, pa.BaseExtensionType):
        return _int128_expr(expr, data_type.storage_type, dtype)
    if t.is_list(data_type) or t.is_large_list(data_type):
        inner = _int128_expr(pl.element(), data_type.value_type, dtype.inner)  # type: ignore[attr-defined]
        if inner is None:
            return None
        return expr.list.eval(inner[0]), pl.List(inner[1])
    if t.is_fixed_size_list(data_type):
        inner = _int128_expr(pl.element(), data_type.value_type, dtype.inner)  # type: ignore[attr-defined]
        if inner is None:
            return None
        return expr.arr.eval(inner[0]), pl.Array(inner[1], data_type.list_size)
    if t.is_struct(data_type):
        polars_fields = dtype.fields  # type: ignore[attr-defined]
        exprs = []
        fields = []
        for i in range(data_type.num_fields):
            name = polars_fields[i].name
            inner = _int128_expr(pl.field(name), data_type.field(i).type, polars_fields[i].dtype)
            if inner is None:
                fields.append(polars_fields[i])
            else:
                exprs.append(inner[0].alias(name))
                fields.append(pl.Field(name, inner[1]))
        if not exprs:
            return None
        return expr.struct.with_fields(exprs), pl.Struct(fields)
    if t.is_map(data_type):
        return _int128_map_expr(expr, data_type, dtype)
    return None


def _int128_map_expr(
    expr: pl.Expr, data_type: Any, dtype: pl.DataType
) -> tuple[pl.Expr, pl.DataType] | None:
    """Get the expression that reads the HUGEINT and UHUGEINT values of a map.

    Polars 1 reads an Arrow map as a list of key-value structs, and Polars 2 as a
    ``Map``, which is cast to such a list to read its entries and cast back.

    Args:
        expr: The expression of the maps.
        data_type: The Arrow ``MapType`` of the maps in the stream.
        dtype: The Polars type of the maps.

    Returns:
        The expression and the Polars type of its values, or None.
    """
    import polars as pl
    import pyarrow as pa

    map_type = getattr(pl, "Map", None)
    is_map = map_type is not None and isinstance(dtype, map_type)
    key_field, item_field = data_type.key_field, data_type.item_field
    entries = (
        pl.Struct({key_field.name: dtype.key, item_field.name: dtype.value})  # type: ignore[attr-defined]
        if is_map
        else dtype.inner  # type: ignore[attr-defined]
    )
    inner = _int128_expr(pl.element(), pa.struct([key_field, item_field]), entries)
    if inner is None:
        return None
    if not is_map:
        return expr.list.eval(inner[0]), pl.List(inner[1])
    key_type, item_type = (f.dtype for f in inner[1].fields)  # type: ignore[attr-defined]
    new_type = map_type(key_type, item_type)  # type: ignore[misc]
    return expr.cast(pl.List(entries)).list.eval(inner[0]).cast(new_type), new_type
