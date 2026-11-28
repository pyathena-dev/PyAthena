# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import polars as pl
import pyarrow as pa
import pytest

from pyathena.polars.util import get_athena_type, to_polars
from tests.pyathena.util import (
    DUCKDB_HUGEINT_MAX_BYTES,
    DUCKDB_HUGEINT_MIN_BYTES,
    DUCKDB_MINUS_ONE_BYTES,
    DUCKDB_TWO_BYTES,
    duckdb_opaque,
    nested_stream_table,
)


@pytest.mark.parametrize(
    ("dtype", "expected"),
    [
        (pl.List(pl.Int32), ("array", 0, 0)),
        (pl.List(pl.Struct({"x": pl.Int32})), ("array", 0, 0)),
        (pl.Struct({"x": pl.Int32}), ("row", 0, 0)),
        (pl.Struct({"x": pl.List(pl.Int32)}), ("row", 0, 0)),
    ],
)
def test_get_athena_type_nested(dtype, expected):
    assert get_athena_type(dtype) == expected


@pytest.mark.skipif(not hasattr(pl, "Map"), reason="Polars 1.x has no Map type")
def test_get_athena_type_map():
    assert get_athena_type(pl.Map(pl.String, pl.Int32)) == ("map", 0, 0)
    assert get_athena_type(pl.Map(pl.String, pl.List(pl.Int32))) == ("map", 0, 0)
    assert get_athena_type(pl.List(pl.Map(pl.String, pl.Int32))) == ("array", 0, 0)


def test_to_polars_reads_128_bit_integers():
    table = pa.table(
        {
            "h": duckdb_opaque(
                "hugeint", pa.binary(16), [DUCKDB_HUGEINT_MAX_BYTES, DUCKDB_HUGEINT_MIN_BYTES, None]
            ),
            "u": duckdb_opaque(
                "uhugeint", pa.binary(16), [DUCKDB_MINUS_ONE_BYTES, DUCKDB_TWO_BYTES, None]
            ),
            "i": pa.array([pa.MonthDayNano([0, 1, 0]), None, None], pa.month_day_nano_interval()),
        }
    )
    df = to_polars(table, ["h", "u", "i"])
    assert df.schema == pl.Schema({"h": pl.Int128, "u": pl.UInt128, "i": pl.String})
    assert df.rows() == [
        (2**127 - 1, 2**128 - 1, "1 day"),
        (-(2**127), 2, None),
        (None, None, None),
    ]


def test_to_polars_reads_128_bit_integers_in_nested_types():
    df = to_polars(nested_stream_table(), ["l", "s", "m", "f"])
    assert df.schema["l"] == pl.List(pl.Int128)
    assert df.schema["s"] == pl.Struct({"u": pl.String, "b": pl.Boolean, "h": pl.Int128})
    assert df.schema["f"] == pl.Array(pl.Int128, 2)
    # Polars 1 reads a map as a list of key-value structs, and Polars 2 as a Map.
    map_type = getattr(pl, "Map", None)
    if map_type is not None:
        assert df.schema["m"] == map_type(pl.String, pl.Int128)
        maps = [{"b": 2**127 - 1, "c": None}, {"d": 2}]
    else:
        assert df.schema["m"] == pl.List(pl.Struct({"key": pl.String, "value": pl.Int128}))
        maps = [
            [{"key": "b", "value": 2**127 - 1}, {"key": "c", "value": None}],
            [{"key": "d", "value": 2}],
        ]
    assert df["l"].to_list() == [[2**127 - 1, None], None, [2]]
    assert [None if s is None else s["h"] for s in df["s"].to_list()] == [-1, None, None]
    assert df["f"].to_list() == [[2, 2], [2, 2], [2**127 - 1, None]]
    # Some Polars releases, such as 1.39, read a NULL map of Arrow as an empty one, so
    # only the other rows are compared.
    assert df["m"].gather([0, 2]).to_list() == maps


def test_to_polars_reads_columns_by_position():
    # pl.col() reads "^x$" as a regular expression, which matches the column x.
    table = pa.table(
        [
            duckdb_opaque("hugeint", pa.binary(16), [b"\x01" + b"\x00" * 15]),
            duckdb_opaque("hugeint", pa.binary(16), [DUCKDB_TWO_BYTES]),
        ],
        names=["^x$", "x"],
    )
    df = to_polars(table, ["^x$", "x"])
    assert df.columns == ["^x$", "x"]
    assert df.rows() == [(1, 2)]


def test_to_polars_reads_geometry_as_binary():
    # GEOMETRY, whose geoarrow.wkb type pyarrow does not register; Polars 2 reads a
    # field with the extension name in its metadata as an extension type.
    names = {b"ARROW:extension:name": b"geoarrow.wkb", b"ARROW:extension:metadata": b"{}"}
    table = pa.Table.from_arrays(
        [
            pa.array([b"\x01"]),
            pa.array([[b"\x01"]], pa.list_(pa.field("g", pa.binary(), metadata=names))),
        ],
        schema=pa.schema(
            [
                pa.field("g", pa.binary(), metadata=names),
                pa.field("l", pa.list_(pa.field("g", pa.binary(), metadata=names))),
            ]
        ),
    )
    df = to_polars(table, ["g", "l"])
    assert df.schema == pl.Schema({"g": pl.Binary, "l": pl.List(pl.Binary)})
    assert df.rows() == [(b"\x01", [b"\x01"])]
