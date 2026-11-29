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
from pyathena.stream.util import normalize_table, to_polars
from tests.pyathena.util import (
    DUCKDB_HUGEINT_MAX_BYTES as _HUGEINT_MAX,
)
from tests.pyathena.util import (
    DUCKDB_HUGEINT_MIN_BYTES as _HUGEINT_MIN,
)
from tests.pyathena.util import (
    DUCKDB_MINUS_ONE_BYTES as _MINUS_ONE,
)
from tests.pyathena.util import (
    DUCKDB_TWO_BYTES as _TWO,
)
from tests.pyathena.util import (
    duckdb_bool8 as _bool8,
)
from tests.pyathena.util import (
    duckdb_opaque as _opaque,
)
from tests.pyathena.util import (
    duckdb_uuid as _uuid,
)
from tests.pyathena.util import (
    nested_stream_table as _nested_table,
)

# The nanoseconds of an interval of 3,000,000 hours, which DuckDB's writer wraps around
# the signed 64-bit nanoseconds of Arrow, leaving a count that is not whole microseconds.
_WRAPPED = 3_000_000 * 3_600 * 10**9 - 2**64


def _hugeint(*values):
    return _opaque("hugeint", pa.binary(16), list(values))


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


def test_normalize_table_writes_nanosecond_times_as_text_for_pandas():
    # pandas reads a time as datetime.time, and fails on the nanoseconds of the first.
    column = pa.array([[1], [86_399_999_999_999], None], pa.list_(pa.time64("ns")))
    assert _column(normalize_table(_table(column), "pandas")) == (
        pa.list_(pa.string()),
        [["00:00:00.000000001"], ["23:59:59.999999999"], None],
    )


@pytest.mark.parametrize("target", ["arrow", "polars"])
def test_normalize_table_keeps_nanosecond_times(target):
    column = pa.array([1, None], pa.time64("ns"))
    assert normalize_table(_table(column), target).column("c").type == pa.time64("ns")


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
            "h": _opaque("hugeint", pa.binary(16), [_HUGEINT_MAX, _HUGEINT_MIN, None]),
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
    # A NULL map stays NULL, which Polars 1.39 reads as an empty map from an Arrow map.
    assert df["m"].to_list() == [maps[0], None, maps[1]]


@pytest.mark.parametrize(
    ("target", "expected_type", "expected"),
    [
        ("arrow", pa.decimal256(39, 0), Decimal(2)),
        ("pandas", pa.decimal256(39, 0), Decimal(2)),
        ("polars", pa.binary(16), _TWO),
    ],
)
def test_normalize_table_decodes_dictionaries_of_replaced_types(target, expected_type, expected):
    values = _opaque("hugeint", pa.binary(16), [_TWO])
    column = pa.DictionaryArray.from_arrays(pa.array([0, None, 0], pa.int8()), values)
    assert _column(normalize_table(_table(column), target)) == (
        expected_type,
        [expected, None, expected],
    )


@pytest.mark.parametrize("target", ["arrow", "pandas", "polars"])
def test_normalize_table_keeps_dictionaries_of_text(target):
    column = pa.array(["a", None, "a"]).dictionary_encode()
    assert normalize_table(_table(column), target).column("c").type == column.type


@pytest.mark.parametrize(
    ("target", "index_type"),
    [("arrow", pa.uint8()), ("pandas", pa.int16()), ("polars", pa.uint8())],
)
def test_normalize_table_gives_pandas_signed_dictionary_indices(target, index_type):
    # As DuckDB can send an ENUM; pyarrow 22 does not convert unsigned indices to pandas.
    column = pa.DictionaryArray.from_arrays(pa.array([0, None], pa.uint8()), pa.array(["red"]))
    assert _column(normalize_table(_table(column), target)) == (
        pa.dictionary(index_type, pa.string()),
        ["red", None],
    )


@pytest.mark.parametrize("target", ["arrow", "pandas", "polars"])
def test_normalize_table_decodes_run_end_encoding(target):
    # Kept for Arrow, which reads it; pandas fails on the nanoseconds of the time, and
    # Polars does not read run-end encoding.
    column = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3], pa.int32()), pa.array([1, None], pa.time64("ns"))
    )
    data_type, values = _column(normalize_table(_table(column), target))
    expected_type = {
        "arrow": column.type,
        "pandas": pa.string(),
        "polars": pa.time64("ns"),
    }[target]
    assert data_type == expected_type
    if target == "pandas":
        assert values == ["00:00:00.000000001", "00:00:00.000000001", None]


def test_to_polars_keeps_null_maps_of_dictionaries():
    maps = pa.array([None, []], pa.map_(pa.string(), pa.int32()))
    column = pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), maps)
    values = to_polars(_table(column), ["c"])["c"].to_list()
    # An empty map is [] in Polars 1 and {} in Polars 2.
    assert values[0] is None
    assert len(values[1]) == 0


def test_to_polars_reads_128_bit_integers_in_dictionaries():
    values = _opaque("hugeint", pa.binary(16), [_HUGEINT_MAX])
    column = pa.DictionaryArray.from_arrays(pa.array([0, None], pa.int8()), values)
    df = to_polars(_table(column), ["c"])
    assert df.schema == pl.Schema({"c": pl.Int128})
    assert df["c"].to_list() == [2**127 - 1, None]


def test_to_polars_reads_columns_by_position():
    # pl.col() reads "^x$" as a regular expression, which matches the column x.
    table = pa.table(
        [
            _opaque("hugeint", pa.binary(16), [b"\x01" + b"\x00" * 15]),
            _opaque("hugeint", pa.binary(16), [_TWO]),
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
