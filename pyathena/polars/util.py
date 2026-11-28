# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Utilities for converting Polars types to Athena metadata.

This module provides functions to convert Polars schema and type information
to Athena-compatible column metadata, enabling proper type mapping when
reading query results in Polars format, and to build Polars DataFrames of the
Arrow tables of ``GetQueryResultStream`` results.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pyathena.stream.reader import normalize_table

if TYPE_CHECKING:
    import polars as pl
    from pyarrow import DataType, Table


def to_column_info(schema: pl.Schema) -> tuple[dict[str, Any], ...]:
    """Convert a Polars schema to Athena column information.

    Iterates through all fields in the schema and converts each field's
    type information to an Athena-compatible column metadata dictionary.

    Args:
        schema: A Polars Schema object containing field definitions.

    Returns:
        A tuple of dictionaries, each containing column metadata with keys:
        - Name: The column name
        - Type: The Athena SQL type name
        - Precision: Numeric precision (0 for non-numeric types)
        - Scale: Numeric scale (0 for non-numeric types)
        - Nullable: Always "NULLABLE" for Polars types
    """
    columns = []
    for name, dtype in schema.items():
        type_, precision, scale = get_athena_type(dtype)
        columns.append(
            {
                "Name": name,
                "Type": type_,
                "Precision": precision,
                "Scale": scale,
                "Nullable": "NULLABLE",
            }
        )
    return tuple(columns)


def get_athena_type(dtype: Any) -> tuple[str, int, int]:
    """Map a Polars data type to an Athena SQL type.

    Converts Polars type identifiers to corresponding Athena SQL type names
    with appropriate precision and scale values. Handles all common Polars
    types including numeric, string, binary, temporal, and complex types.

    Args:
        dtype: A Polars DataType object to convert.

    Returns:
        A tuple of (type_name, precision, scale) where:
        - type_name: The Athena SQL type (e.g., "varchar", "bigint", "timestamp")
        - precision: The numeric precision or max length
        - scale: The numeric scale (decimal places)

    Note:
        Unknown types default to "string" with maximum varchar length.
        Decimal types preserve their original precision and scale.
    """
    import polars as pl

    # Use base_type() to handle parameterized types correctly
    # (e.g., Datetime(time_unit="us") -> Datetime)
    base_dtype = dtype.base_type() if hasattr(dtype, "base_type") else dtype

    # Type mapping: Polars type -> (Athena type, precision, scale)
    type_mapping: dict[Any, tuple[str, int, int]] = {
        pl.Boolean: ("boolean", 0, 0),
        pl.Int8: ("tinyint", 3, 0),
        pl.Int16: ("smallint", 5, 0),
        pl.Int32: ("integer", 10, 0),
        pl.Int64: ("bigint", 19, 0),
        pl.UInt8: ("tinyint", 3, 0),
        pl.UInt16: ("smallint", 5, 0),
        pl.UInt32: ("integer", 10, 0),
        pl.UInt64: ("bigint", 19, 0),
        pl.Float32: ("float", 17, 0),
        pl.Float64: ("double", 17, 0),
        pl.String: ("varchar", 2147483647, 0),
        pl.Utf8: ("varchar", 2147483647, 0),
        pl.Date: ("date", 0, 0),
        pl.Datetime: ("timestamp", 3, 0),
        pl.Time: ("time", 0, 0),
        pl.Binary: ("varbinary", 1073741824, 0),
    }

    # Check base type using both base_dtype and original dtype
    for polars_type, athena_info in type_mapping.items():
        if base_dtype == polars_type or dtype == polars_type:
            return athena_info

    # Nested types are matched by their outer type, not by the types they contain.
    if base_dtype == pl.List:
        return ("array", 0, 0)
    if base_dtype == pl.Struct:
        return ("row", 0, 0)
    # Polars 2.0 reads a Parquet map as Map; Polars 1.x reads it as a list of structs.
    map_dtype = getattr(pl, "Map", None)
    if map_dtype is not None and base_dtype == map_dtype:
        return ("map", 0, 0)

    # Handle parameterized types that didn't match above
    dtype_str = str(dtype).lower()
    if "decimal" in dtype_str:
        # Extract precision and scale from Decimal type if available
        if hasattr(dtype, "precision") and hasattr(dtype, "scale"):
            return ("decimal", dtype.precision, dtype.scale)
        return ("decimal", 38, 9)  # Default precision and scale

    return ("string", 2147483647, 0)


def to_microseconds(dtype: Any, maps: bool = True) -> Any:
    """Get a dtype whose nanosecond Datetimes, at any nesting level, are in microseconds.

    Args:
        dtype: The dtype.
        maps: Whether to keep Map dtypes. If False, a Map that holds nanosecond
            Datetimes is a List of Structs of its key and value, which Polars 2.0 needs
            to read INT96 timestamps in a Parquet map at microseconds
            (pola-rs/polars#30031).

    Returns:
        The dtype with microsecond Datetimes.
    """
    import polars as pl

    if isinstance(dtype, pl.Datetime):
        return pl.Datetime("us", dtype.time_zone) if dtype.time_unit == "ns" else dtype
    if isinstance(dtype, pl.List):
        return pl.List(to_microseconds(dtype.inner, maps))
    if isinstance(dtype, pl.Struct):
        return pl.Struct({f.name: to_microseconds(f.dtype, maps) for f in dtype.fields})
    map_dtype = getattr(pl, "Map", None)
    if map_dtype is not None and isinstance(dtype, map_dtype):
        key, value = to_microseconds(dtype.key, maps), to_microseconds(dtype.value, maps)
        if maps or (key, value) == (dtype.key, dtype.value):
            return map_dtype(key, value)
        return pl.List(pl.Struct({"key": key, "value": value}))
    return dtype


def to_polars(table: Table, names: list[str]) -> pl.DataFrame:
    """Build the Polars DataFrame of a table of a ``GetQueryResultStream`` result.

    The types that Polars does not read are replaced (see
    :func:`pyathena.stream.reader.normalize_table`), and HUGEINT and UHUGEINT values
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

    :func:`pyathena.stream.reader.normalize_table` keeps these values for Polars as
    the 16 bytes of their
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
