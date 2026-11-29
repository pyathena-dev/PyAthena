# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Utilities for the tables of a result stream that the DataFrame cursors read.

Internal to PyAthena. :func:`normalize_table` replaces the Arrow types that pandas
and Polars do not read in the tables of the Arrow, pandas, and Polars cursors, and
:func:`to_polars` builds the Polars DataFrame of a table. The values that DuckDB
stores in its own layouts are decoded by :mod:`pyathena.stream.decoder`.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, cast

from pyathena.stream.decoder import (
    format_digits,
    format_interval,
    format_time_ns,
    format_time_tz,
    format_timestamp_ns,
    format_timestamptz_ns,
    get_decoder,
    readable_type,
)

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


def normalize_table(table: Table, target: FrameLibrary) -> Table:
    """Replace the types of a table of a result stream that the target does not read.

    The types are replaced in arrays, maps, and structs too:

    - ``boolean`` (``arrow.bool8``): ``bool``
    - ``hugeint``, ``uhugeint``: ``decimal256(39, 0)``, or the 16 bytes of their
      storage for Polars, which :func:`to_polars` reads as
      ``Int128`` and ``UInt128``
    - ``uuid``, ``json``, ``time with time zone``, ``bit``, ``bignum``: ``string``,
      the text that DuckDB writes, as ``GetQueryResults`` gives it
    - ``interval``: kept for Arrow; DuckDB's text for pandas and Polars (see
      :func:`~pyathena.stream.decoder.format_interval`)
    - ``time_ns``: kept for Arrow and Polars; DuckDB's text for pandas, whose times
      hold no nanoseconds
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
            not hold; see :func:`~pyathena.stream.decoder.format_interval`.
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
    import pyarrow.compute as pc

    t = pa.types
    data_type = array.type
    if t.is_dictionary(data_type):
        return _normalize_dictionary(array, target)
    if t.is_run_end_encoded(data_type):
        # Polars does not read run-end encoding, nor pandas the values that Arrow
        # keeps for itself alone, such as nanosecond times; Arrow keeps it unless its
        # values are replaced.
        if target == "arrow" and _normalize(pa.nulls(0, data_type.value_type), target) is None:
            return None
        decoded = pc.run_end_decode(array)
        normalized = _normalize(decoded, target)
        return decoded if normalized is None else normalized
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
    if t.is_time(data_type) and data_type.unit == "ns" and target == "pandas":
        # pandas reads times as datetime.time, which holds no nanoseconds.
        return _map_values(array.cast(pa.int64()), format_time_ns, pa.string())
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


def _normalize_dictionary(array: Array, target: FrameLibrary) -> Array | None:
    """Replace a dictionary array that the target does not read as it is.

    A dictionary is decoded when its values have a type that is replaced, and for
    Polars when its values are not text, which Polars decodes itself; a NULL map
    would otherwise be read as an empty one by Polars 1.39. pandas gets signed
    indices, since pyarrow 22 does not convert unsigned ones to pandas.

    Args:
        array: The dictionary array.
        target: The library whose frame is built from the array.

    Returns:
        The array, or None if it is kept, such as one of ENUM text.
    """
    import pyarrow as pa

    t = pa.types
    data_type = array.type
    value_type = data_type.value_type
    if _normalize(pa.nulls(0, value_type), target) is not None or (
        target == "polars" and not (t.is_string(value_type) or t.is_large_string(value_type))
    ):
        decoded = array.dictionary_decode()
        normalized = _normalize(decoded, target)
        return decoded if normalized is None else normalized
    if target == "pandas" and t.is_unsigned_integer(data_type.index_type):
        index_type = {8: pa.int16(), 16: pa.int32()}.get(data_type.index_type.bit_width, pa.int64())
        return array.cast(pa.dictionary(index_type, value_type, data_type.ordered))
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
    decode = get_decoder(array.type)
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


def column_values(array: Array) -> list[Any]:
    """Read the values of a column of an Arrow table of the stream, for the fetch methods.

    The values are those of ``to_pylist()``, with maps as lists of key-value tuples,
    except the values of ``TIMESTAMP_NS``, ``TIMESTAMPTZ_NS``, and ``TIME_NS``, which
    Python cannot hold: they are DuckDB's text, as the row cursors give them by
    default, also in arrays, maps, and structs.

    Args:
        array: The array of a column of a table that :func:`normalize_table` made for
            Arrow.

    Returns:
        The values.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    if pa.types.is_run_end_encoded(array.type):
        array = pc.run_end_decode(array)
    format_ = _nanosecond_formatter(array.type)
    if format_ is None:
        return cast(list[Any], array.to_pylist())
    values = array.cast(readable_type(array.type)).to_pylist()
    return [None if v is None else format_(v) for v in values]


def _nanosecond_formatter(data_type: DataType) -> Callable[[Any], Any] | None:
    """Get the function that writes the nanosecond values in a value as DuckDB's text.

    Args:
        data_type: The Arrow type of the values.

    Returns:
        The function, which receives a value that ``to_pylist()`` reads after a cast to
        :func:`~pyathena.stream.decoder.readable_type`, never None; None if the type
        holds no nanosecond values.
    """
    import pyarrow as pa

    t = pa.types
    if t.is_dictionary(data_type) or t.is_run_end_encoded(data_type):
        return _nanosecond_formatter(data_type.value_type)
    if t.is_timestamp(data_type) and data_type.unit == "ns":
        return format_timestamp_ns if data_type.tz is None else format_timestamptz_ns
    if t.is_time(data_type) and data_type.unit == "ns":
        return format_time_ns
    if t.is_list(data_type) or t.is_large_list(data_type) or t.is_fixed_size_list(data_type):
        element = _nanosecond_formatter(data_type.value_type)
        if element is None:
            return None
        format_element: Callable[[Any], Any] = element
        return lambda values: [None if v is None else format_element(v) for v in values]
    if t.is_struct(data_type):
        fields = {
            data_type.field(i).name: f
            for i in range(data_type.num_fields)
            if (f := _nanosecond_formatter(data_type.field(i).type)) is not None
        }
        if not fields:
            return None
        return lambda value: {
            k: v if v is None or k not in fields else fields[k](v) for k, v in value.items()
        }
    if t.is_map(data_type):
        key = _nanosecond_formatter(data_type.key_type) or _identity
        item = _nanosecond_formatter(data_type.item_type) or _identity
        if key is _identity and item is _identity:
            return None
        return lambda pairs: [(key(k), None if v is None else item(v)) for k, v in pairs]
    return None


def _identity(value: Any) -> Any:
    return value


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
    import pyarrow as pa

    normalized = normalize_table(table, "polars").rename_columns(names)
    if getattr(pl, "Map", None) is None:
        # Polars 1 reads a map as a list of key-value structs, and some releases, such
        # as 1.39, read a NULL map as an empty list; a list of the structs keeps it NULL.
        fields = [f.with_type(_maps_as_lists(f.type)) for f in normalized.schema]
        if any(f.type != n.type for f, n in zip(fields, normalized.schema, strict=True)):
            normalized = normalized.cast(pa.schema(fields, metadata=normalized.schema.metadata))
    df = pl.from_arrow(normalized)
    assert isinstance(df, pl.DataFrame)
    exprs = []
    for i, (name, field) in enumerate(zip(names, table.schema, strict=True)):
        # By position: pl.col() reads a name such as "^x$" as a regular expression.
        converted = _int128_expr(pl.nth(i), field.type, df.dtypes[i])
        if converted is not None:
            exprs.append(converted[0].alias(name))
    return df.with_columns(exprs) if exprs else df


def _maps_as_lists(data_type: DataType) -> DataType:
    """Replace the map types in a type with lists of their key-value structs, recursively.

    Args:
        data_type: The Arrow type.

    Returns:
        The type, or ``data_type`` without maps.
    """
    import pyarrow as pa

    t = pa.types
    if t.is_map(data_type):
        entries = pa.struct(
            [
                data_type.key_field.with_type(_maps_as_lists(data_type.key_type)),
                data_type.item_field.with_type(_maps_as_lists(data_type.item_type)),
            ]
        )
        return pa.list_(pa.field("entries", entries, nullable=False))
    if t.is_list(data_type):
        return pa.list_(data_type.value_field.with_type(_maps_as_lists(data_type.value_type)))
    if t.is_large_list(data_type):
        return pa.large_list(data_type.value_field.with_type(_maps_as_lists(data_type.value_type)))
    if t.is_fixed_size_list(data_type):
        return pa.list_(
            data_type.value_field.with_type(_maps_as_lists(data_type.value_type)),
            data_type.list_size,
        )
    if t.is_struct(data_type):
        return pa.struct([f.with_type(_maps_as_lists(f.type)) for f in data_type])
    return data_type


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
    if t.is_dictionary(data_type):
        # normalize_table() decodes it.
        return _int128_expr(expr, data_type.value_type, dtype)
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
