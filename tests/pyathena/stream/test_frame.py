# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

from decimal import Decimal

import polars as pl
import pyarrow as pa
import pytest

from pyathena.error import DataError
from pyathena.stream.frame import iter_chunks, normalize_table, to_polars

_HUGEINT_MAX = b"\xff" * 15 + b"\x7f"
_HUGEINT_MIN = b"\x00" * 15 + b"\x80"
_MINUS_ONE = b"\xff" * 16
_TWO = b"\x02" + b"\x00" * 15
# The nanoseconds of an interval of 3,000,000 hours, which DuckDB's writer wraps around
# the signed 64-bit nanoseconds of Arrow, leaving a count that is not whole microseconds.
_WRAPPED = 3_000_000 * 3_600 * 10**9 - 2**64


def _opaque(type_name, storage_type, values):
    """An ``arrow.opaque`` array of DuckDB values, as GetQueryResultStream sends it."""
    return pa.ExtensionArray.from_storage(
        pa.opaque(storage_type, type_name, "DuckDB"), pa.array(values, storage_type)
    )


def _hugeint(*values):
    return _opaque("hugeint", pa.binary(16), list(values))


def _uuid(*values):
    return pa.ExtensionArray.from_storage(
        pa.uuid(), pa.array([v and bytes.fromhex(v) for v in values], pa.binary(16))
    )


def _bool8(*values):
    return pa.ExtensionArray.from_storage(pa.bool8(), pa.array(list(values), pa.int8()))


def _table(column, metadata=None):
    return pa.Table.from_arrays(
        [column], schema=pa.schema([pa.field("c", column.type, metadata=metadata)])
    )


def _column(table):
    return table.schema.field(0).type, table.column(0).to_pylist()


_TEXT_TYPES = [
    (lambda: _bool8(1, 0, None), pa.bool_(), [True, False, None]),
    (
        lambda: _uuid("b07395cd80b543ec9f4f41a5b7f06d25", None),
        pa.string(),
        ["b07395cd-80b5-43ec-9f4f-41a5b7f06d25", None],
    ),
    (
        lambda: pa.ExtensionArray.from_storage(pa.json_(), pa.array(['{"a": [1, 2]}', None])),
        pa.string(),
        ['{"a": [1, 2]}', None],
    ),
    (
        lambda: _opaque(
            "time_tz",
            pa.binary(8),
            [
                b"\xa7\x93\x00\x805W\x92\x02",
                b"\x7fQ\x01\xc0\x1d\xc8\x1d\x14",
                b"\x00\x00\x00@SU\x92\x02",
                b"\xfe\xc1\x01\x00\xb0\xeb\x0e\n",
                b"\xaf\x9a\x00\x08&\xe6\x8b\n",
                b"\xff\xe0\x00\x00`\xd7\x1d\x14",
                None,
            ],
        ),
        pa.string(),
        # As DuckDB writes them: offsets without zero minutes and seconds, and the
        # end of the day as 24:00:00.
        [
            "03:04:05.123456+05:30",
            "23:59:59-08",
            "03:04:05+15:59:59",
            "12:00:00-15:59:59",
            "12:34:56.789+05",
            "24:00:00+00",
            None,
        ],
    ),
    (
        lambda: _opaque("bit", pa.binary(), [b"\x05\xfd", b"\x00\x00\xf0", None]),
        pa.string(),
        ["101", "0000000011110000", None],
    ),
    (
        lambda: _opaque(
            "bignum", pa.binary(), [b"\x7f\xff\xfe\xfe", b"\x80\x00\x02\x01\x00", None]
        ),
        pa.string(),
        ["-1", "256", None],
    ),
]


@pytest.mark.parametrize("target", ["arrow", "pandas", "polars"])
@pytest.mark.parametrize(("make_array", "data_type", "values"), _TEXT_TYPES)
def test_normalize_table_replaces_types_without_a_reader(target, make_array, data_type, values):
    assert _column(normalize_table(_table(make_array()), target)) == (data_type, values)


@pytest.mark.parametrize(
    "make_array",
    [
        lambda: _opaque("other", pa.binary(), [b"\x01", None]),
        lambda: pa.ExtensionArray.from_storage(
            pa.fixed_shape_tensor(pa.int8(), [1]), pa.array([[1], None], pa.list_(pa.int8(), 1))
        ),
    ],
    ids=["opaque", "extension"],
)
def test_normalize_table_keeps_other_extension_types_for_arrow(make_array):
    array = make_array()
    assert _column(normalize_table(_table(array), "arrow")) == (array.type, array.to_pylist())


@pytest.mark.parametrize("target", ["pandas", "polars"])
@pytest.mark.parametrize(
    "make_array",
    [
        lambda: _opaque("other", pa.binary(), [b"\x01", None]),
        lambda: pa.ExtensionArray.from_storage(
            pa.fixed_shape_tensor(pa.int8(), [1]), pa.array([[1], None], pa.list_(pa.int8(), 1))
        ),
    ],
    ids=["opaque", "extension"],
)
def test_normalize_table_reads_other_extension_types_as_storage(target, make_array):
    array = make_array()
    expected = (array.type.storage_type, array.storage.to_pylist())
    assert _column(normalize_table(_table(array), target)) == expected


@pytest.mark.parametrize("target", ["pandas", "polars"])
def test_normalize_table_removes_extension_names(target):
    # GEOMETRY, whose geoarrow.wkb type pyarrow does not register, in a list too.
    names = {b"ARROW:extension:name": b"geoarrow.wkb", b"ARROW:extension:metadata": b"{}"}
    athena = {b"ATHENA:type": b"GEOMETRY"}
    table = pa.Table.from_arrays(
        [
            pa.array([b"\x01"]),
            pa.array([[b"\x01"]], pa.list_(pa.field("g", pa.binary(), metadata=names))),
        ],
        schema=pa.schema(
            [
                pa.field("g", pa.binary(), metadata={**names, **athena}),
                pa.field("l", pa.list_(pa.field("g", pa.binary(), metadata=names))),
            ]
        ),
    )
    normalized = normalize_table(table, target)
    assert normalized.schema.field("g").metadata == athena
    assert normalized.schema.field("l").type.value_field.metadata is None
    assert normalized.to_pylist() == [{"g": b"\x01", "l": [b"\x01"]}]
    if target == "polars":
        assert to_polars(table, ["g", "l"]).schema == pl.Schema(
            {"g": pl.Binary, "l": pl.List(pl.Binary)}
        )


@pytest.mark.parametrize("target", ["arrow", "pandas"])
@pytest.mark.parametrize(
    ("make_array", "values"),
    [
        (
            lambda: _hugeint(_HUGEINT_MAX, _HUGEINT_MIN, _MINUS_ONE, None),
            [2**127 - 1, -(2**127), -1, None],
        ),
        (
            lambda: _opaque("uhugeint", pa.binary(16), [_MINUS_ONE, _TWO, None]),
            [2**128 - 1, 2, None],
        ),
    ],
)
def test_normalize_table_reads_128_bit_integers_as_decimals(target, make_array, values):
    expected = [None if v is None else Decimal(v) for v in values]
    assert _column(normalize_table(_table(make_array()), target)) == (
        pa.decimal256(39, 0),
        expected,
    )


def test_normalize_table_keeps_intervals_for_arrow():
    column = pa.array([pa.MonthDayNano([14, 3, 14706789000000])], pa.month_day_nano_interval())
    assert _column(normalize_table(_table(column), "arrow")) == (
        pa.month_day_nano_interval(),
        [pa.MonthDayNano([14, 3, 14706789000000])],
    )


@pytest.mark.parametrize("target", ["pandas", "polars"])
def test_normalize_table_writes_intervals_as_text(target):
    column = pa.array(
        [pa.MonthDayNano([14, 3, 14706789000000]), pa.MonthDayNano([0, 0, 0]), None],
        pa.month_day_nano_interval(),
    )
    assert _column(normalize_table(_table(column), target)) == (
        pa.string(),
        ["1 year 2 months 3 days 04:05:06.789", "00:00:00", None],
    )


@pytest.mark.parametrize("target", ["pandas", "polars"])
def test_normalize_table_rejects_wrapped_intervals(target):
    column = pa.array([pa.MonthDayNano([0, 0, _WRAPPED])], pa.month_day_nano_interval())
    with pytest.raises(DataError):
        normalize_table(_table(column), target)


@pytest.mark.parametrize("target", ["pandas", "polars"])
def test_normalize_table_reads_only_the_values_of_its_rows(target):
    interval = pa.month_day_nano_interval()
    lists = pa.array(
        [[pa.MonthDayNano([0, 1, 0])], [pa.MonthDayNano([0, 0, _WRAPPED])]], pa.list_(interval)
    )
    # The first row, as a chunk of one row takes it.
    assert normalize_table(_table(lists).slice(0, 1), target).to_pylist() == [{"c": ["1 day"]}]


def test_normalize_table_keeps_other_columns_and_metadata():
    metadata = {b"ATHENA:type": b"BOOLEAN"}
    table = pa.Table.from_arrays(
        [_bool8(1), pa.array([b"\x01"], pa.binary()), pa.array([1], pa.int32())],
        schema=pa.schema(
            [
                pa.field("b", pa.bool8(), metadata=metadata),
                # GEOMETRY, whose geoarrow.wkb type pyarrow does not register.
                pa.field("g", pa.binary(), metadata={b"ARROW:extension:name": b"geoarrow.wkb"}),
                pa.field("i", pa.int32()),
            ],
            metadata={b"k": b"v"},
        ),
    )
    normalized = normalize_table(table, "arrow")
    assert normalized.schema == pa.schema(
        [
            pa.field("b", pa.bool_(), metadata=metadata),
            pa.field("g", pa.binary(), metadata={b"ARROW:extension:name": b"geoarrow.wkb"}),
            pa.field("i", pa.int32()),
        ],
        metadata={b"k": b"v"},
    )
    # Schema equality ignores the metadata of the fields.
    assert [f.metadata for f in normalized.schema] == [
        metadata,
        {b"ARROW:extension:name": b"geoarrow.wkb"},
        None,
    ]
    assert normalized.schema.metadata == {b"k": b"v"}
    assert normalized.to_pylist() == [{"b": True, "g": b"\x01", "i": 1}]


def _nested_table():
    """A table of nested types, sliced from its second row, with NULL containers."""
    hugeint = _hugeint(_MINUS_ONE, _HUGEINT_MAX, None, _TWO, _TWO, _TWO)
    columns = {
        "l": pa.ListArray.from_arrays(
            pa.array([0, 1, 3, 3, 4], pa.int32()),
            hugeint.slice(0, 4),
            mask=pa.array([False, False, True, False]),
        ),
        "s": pa.StructArray.from_arrays(
            [
                _uuid("00" * 16, "b07395cd80b543ec9f4f41a5b7f06d25", None, None),
                _bool8(1, 0, 1, None),
                _hugeint(_TWO, _MINUS_ONE, _TWO, None),
            ],
            names=["u", "b", "h"],
            mask=pa.array([False, False, True, False]),
        ),
        "m": pa.MapArray.from_arrays(
            pa.array([0, 1, 3, 3, 4], pa.int32()),
            pa.array(["a", "b", "c", "d"]),
            hugeint.slice(0, 4),
            mask=pa.array([False, False, True, False]),
        ),
        "f": pa.FixedSizeListArray.from_arrays(_hugeint(*[_TWO] * 6, _HUGEINT_MAX, None), 2),
    }
    return pa.table(columns).slice(1)


def test_normalize_table_replaces_types_in_nested_types():
    normalized = normalize_table(_nested_table(), "arrow")
    assert [f.type for f in normalized.schema] == [
        pa.list_(pa.decimal256(39, 0)),
        pa.struct([("u", pa.string()), ("b", pa.bool_()), ("h", pa.decimal256(39, 0))]),
        pa.map_(pa.string(), pa.decimal256(39, 0)),
        pa.list_(pa.decimal256(39, 0), 2),
    ]
    uuid = "b07395cd-80b5-43ec-9f4f-41a5b7f06d25"
    assert normalized.to_pylist() == [
        {
            "l": [Decimal(2**127 - 1), None],
            "s": {"u": uuid, "b": False, "h": Decimal(-1)},
            "m": [("b", Decimal(2**127 - 1)), ("c", None)],
            "f": [Decimal(2), Decimal(2)],
        },
        {"l": None, "s": None, "m": None, "f": [Decimal(2), Decimal(2)]},
        {
            "l": [Decimal(2)],
            "s": {"u": None, "b": None, "h": None},
            "m": [("d", Decimal(2))],
            "f": [Decimal(2**127 - 1), None],
        },
    ]


@pytest.mark.parametrize("target", ["arrow", "pandas", "polars"])
def test_normalize_table_without_rows(target):
    schema = pa.schema([("b", pa.bool8()), ("l", pa.list_(pa.uuid()))])
    normalized = normalize_table(pa.Table.from_batches([], schema=schema), target)
    assert normalized.num_rows == 0
    assert [f.type for f in normalized.schema] == [pa.bool_(), pa.list_(pa.string())]


def test_normalize_table_keeps_sorted_map_keys():
    column = pa.MapArray.from_arrays(
        pa.array([0, 1], pa.int32()),
        pa.array(["k"]),
        _hugeint(_TWO),
        type=pa.map_(pa.string(), pa.opaque(pa.binary(16), "hugeint", "DuckDB"), keys_sorted=True),
    )
    assert normalize_table(_table(column), "arrow").schema.field(0).type.keys_sorted


def test_normalize_table_unsorts_converted_map_keys():
    # BIGNUM keys 2 and 10, whose text sorts otherwise.
    keys = _opaque("bignum", pa.binary(), [b"\x80\x00\x01\x02", b"\x80\x00\x01\x0a"])
    column = pa.MapArray.from_arrays(
        pa.array([0, 2], pa.int32()),
        keys,
        pa.array([1, 2], pa.int32()),
        type=pa.map_(keys.type, pa.int32(), keys_sorted=True),
    )
    normalized = normalize_table(_table(column), "arrow")
    assert not normalized.schema.field(0).type.keys_sorted
    assert normalized.to_pylist() == [{"c": [("2", 1), ("10", 2)]}]


def test_normalize_table_without_columns_keeps_its_rows():
    table = pa.table({"a": [1, 2]}).drop_columns(["a"])
    assert normalize_table(table, "pandas").num_rows == 2


def test_normalize_table_writes_large_bignums():
    # A positive BIGNUM: a 3-byte header of the top bit and the length of the
    # magnitude, then the magnitude.
    value = 10**5000
    magnitude = value.to_bytes(2077, "big")
    header = (0x800000 | len(magnitude)).to_bytes(3, "big")
    column = _opaque("bignum", pa.binary(), [header + magnitude])
    assert _column(normalize_table(_table(column), "arrow")) == (pa.string(), ["1" + "0" * 5000])


def test_to_polars_reads_128_bit_integers():
    table = pa.table(
        {
            "h": _hugeint(_HUGEINT_MAX, _HUGEINT_MIN, None),
            "u": _opaque("uhugeint", pa.binary(16), [_MINUS_ONE, _TWO, None]),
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
    df = to_polars(_nested_table(), ["l", "s", "m", "f"])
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
    table = pa.table([_hugeint(b"\x01" + b"\x00" * 15), _hugeint(_TWO)], names=["^x$", "x"])
    df = to_polars(table, ["^x$", "x"])
    assert df.columns == ["^x$", "x"]
    assert df.rows() == [(1, 2)]


@pytest.mark.parametrize(
    ("sizes", "size", "expected"),
    [
        ([3, 2, 4], 4, [[0, 1, 2, 3], [4, 5, 6, 7], [8]]),
        ([3, 2, 4], 9, [list(range(9))]),
        ([1, 1], 1, [[0], [1]]),
        ([], 2, []),
    ],
)
def test_iter_chunks(sizes, size, expected):
    schema = pa.schema([("a", pa.int64())])
    batches = []
    start = 0
    for n in sizes:
        batches.append(
            pa.record_batch([pa.array(range(start, start + n), pa.int64())], schema=schema)
        )
        start += n
    chunks = list(iter_chunks(schema, iter(batches), size))
    assert [chunk.column(0).to_pylist() for chunk in chunks] == expected
    assert all(chunk.schema == schema for chunk in chunks)
