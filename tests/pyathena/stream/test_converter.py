# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import decimal
import uuid
from datetime import UTC, datetime, time
from decimal import Decimal

import pyarrow as pa
import pytest

from pyathena.converter import DefaultTypeConverter
from pyathena.error import DataError
from pyathena.stream.converter import DefaultStreamTypeConverter, StreamConverter


def datetime_utc(*args):
    return datetime(*args, tzinfo=UTC)


def _read(array, metadata=None, converter=None):
    """Read an array as a column of the stream, whose field has ``metadata``."""
    converter = converter or DefaultStreamTypeConverter()
    return converter.column_reader(pa.field("a", array.type, metadata=metadata))(array)


def _opaque(type_name, storage_type, value):
    """An ``arrow.opaque`` array of one DuckDB value, as GetQueryResultStream sends it."""
    return pa.ExtensionArray.from_storage(
        pa.opaque(storage_type, type_name, "DuckDB"), pa.array([value], storage_type)
    )


_TEN_TO_5000 = (10**5000).to_bytes((10**5000).bit_length() // 8 + 1, "big")


def _interval(months, days, nanoseconds):
    return pa.array([pa.MonthDayNano([months, days, nanoseconds])], pa.month_day_nano_interval())


_SAME_VALUES = [
    (
        lambda: _opaque("hugeint", pa.binary(16), b"\xff" * 15 + b"\x7f"),
        "hugeint",
        "170141183460469231731687303715884105727",
    ),
    (
        lambda: _opaque("hugeint", pa.binary(16), b"\x00" * 15 + b"\x80"),
        "hugeint",
        "-170141183460469231731687303715884105728",
    ),
    (lambda: _opaque("hugeint", pa.binary(16), b"\xff" * 16), "hugeint", "-1"),
    (
        lambda: _opaque("uhugeint", pa.binary(16), b"\xff" * 16),
        "uhugeint",
        "340282366920938463463374607431768211455",
    ),
    (
        lambda: _opaque("time_tz", pa.binary(8), b"\xa7\x93\x00\x805W\x92\x02"),
        "time with time zone",
        "03:04:05.123456+05:30",
    ),
    (
        lambda: _opaque("time_tz", pa.binary(8), b"\x7fQ\x01\xc0\x1d\xc8\x1d\x14"),
        "time with time zone",
        "23:59:59-08",
    ),
    (
        lambda: _opaque("time_tz", pa.binary(8), b"\xff\xe0\x00\x00\x00\x00\x00\x00"),
        "time with time zone",
        "00:00:00+00",
    ),
    (
        lambda: _opaque("time_tz", pa.binary(8), b"\x00\x00\x00@SU\x92\x02"),
        "time with time zone",
        "03:04:05+15:59:59",
    ),
    (
        lambda: _opaque("time_tz", pa.binary(8), b"\xfe\xc1\x01\x00\xb0\xeb\x0e\n"),
        "time with time zone",
        "12:00:00-15:59:59",
    ),
    (lambda: _opaque("bit", pa.binary(), b"\x05\xfd"), "bit", "101"),
    (lambda: _opaque("bit", pa.binary(), b"\x07\xff"), "bit", "1"),
    (lambda: _opaque("bit", pa.binary(), b"\x00\x00\xf0"), "bit", "0000000011110000"),
    (lambda: _opaque("bit", pa.binary(), b"\x07\xffU"), "bit", "101010101"),
    (lambda: _opaque("bignum", pa.binary(), b"\x7f\xff\xfe\xfe"), "bignum", "-1"),
    (lambda: _opaque("bignum", pa.binary(), b"\x80\x00\x01\x00"), "bignum", "0"),
    (lambda: _opaque("bignum", pa.binary(), b"\x80\x00\x02\x01\x00"), "bignum", "256"),
    (lambda: _opaque("bignum", pa.binary(), b"\x7f\xff\xfd\xfe\xff"), "bignum", "-256"),
    (
        lambda: _opaque(
            "bignum",
            pa.binary(),
            b"\x80\x00\x19\x13\xaa\xf5\x04\xe4\xbc\x1eb\x17?\x87\xa47\x8c7\xb4\x9c\x8c\xcf"
            b"\xf1\x96\xce?\n\xd2",
        ),
        "bignum",
        "123456789012345678901234567890123456789012345678901234567890",
    ),
    (
        lambda: _opaque(
            "bignum",
            pa.binary(),
            b"\x7f\xff\xe6\xecU\n\xfb\x1bC\xe1\x9d\xe8\xc0x[\xc8s\xc8Kcs0\x0ei1\xc0\xf5-",
        ),
        "bignum",
        "-123456789012345678901234567890123456789012345678901234567890",
    ),
    (
        lambda: pa.ExtensionArray.from_storage(
            pa.uuid(), pa.array([bytes.fromhex("b07395cd80b543ec9f4f41a5b7f06d25")], pa.binary(16))
        ),
        "uuid",
        "b07395cd-80b5-43ec-9f4f-41a5b7f06d25",
    ),
    (
        lambda: pa.ExtensionArray.from_storage(pa.json_(), pa.array(['{"a": [1, 2]}'])),
        "json",
        '{"a": [1, 2]}',
    ),
    (lambda: _interval(0, 1, 0), "interval", "1 day"),
    (
        lambda: _interval(14, 3, 14706789000000),
        "interval",
        "1 year 2 months 3 days 04:05:06.789",
    ),
    (lambda: _interval(-12, -2, -1000000000), "interval", "-1 year -2 days -00:00:01"),
    (lambda: _interval(0, 0, 0), "interval", "00:00:00"),
    (lambda: _interval(14, 0, 0), "interval", "1 year 2 months"),
    (lambda: _interval(0, 0, 90000000000000), "interval", "25:00:00"),
    (lambda: _interval(0, 0, 1000), "interval", "00:00:00.000001"),
    (lambda: _interval(1, 0, 0), "interval", "1 month"),
    (lambda: _interval(-1, 0, 0), "interval", "-1 month"),
    (lambda: _interval(24, 0, 0), "interval", "2 years"),
    (lambda: _interval(0, 1, 3600000000000), "interval", "1 day 01:00:00"),
    (lambda: _interval(0, 0, -90000000000000), "interval", "-25:00:00"),
    (lambda: _interval(0, 0, 1500000000), "interval", "00:00:01.5"),
    (lambda: _interval(0, 0, -500000000), "interval", "-00:00:00.5"),
    (lambda: _interval(1, 0, -1000000000), "interval", "1 month -00:00:01"),
    (lambda: _interval(0, -1, 0), "interval", "-1 day"),
    (lambda: _interval(0, 0, 360300000000000), "interval", "100:05:00"),
    (lambda: _interval(11, 0, 0), "interval", "11 months"),
    (
        lambda: pa.array([1704164645123456789], pa.timestamp("ns")),
        "timestamp_ns",
        "2024-01-02 03:04:05.123456789",
    ),
    (
        lambda: pa.array([1704164645000000000], pa.timestamp("ns")),
        "timestamp_ns",
        "2024-01-02 03:04:05",
    ),
    (
        lambda: pa.array([1704164645100000000], pa.timestamp("ns")),
        "timestamp_ns",
        "2024-01-02 03:04:05.1",
    ),
    (
        lambda: pa.array([-2208891354500000000], pa.timestamp("ns")),
        "timestamp_ns",
        "1900-01-02 03:04:05.5",
    ),
    (
        lambda: pa.array([1704164645000000000], pa.timestamp("ns", tz="UTC")),
        "timestamptz_ns",
        "2024-01-02 03:04:05+00",
    ),
    (
        lambda: pa.array([1704164645500000000], pa.timestamp("ns", tz="UTC")),
        "timestamptz_ns",
        "2024-01-02 03:04:05.5+00",
    ),
    (lambda: pa.array([11045000000000], pa.time64("ns")), "time_ns", "03:04:05"),
    (lambda: pa.array([1], pa.time64("ns")), "time_ns", "00:00:00.000000001"),
    (
        lambda: pa.array([1704164645123000], pa.timestamp("us", tz="UTC")),
        "timestamp with time zone",
        "2024-01-02 03:04:05.123+00",
    ),
    (lambda: pa.array([0.1], pa.float32()), "float", "0.1"),
    (lambda: pa.array([1e20], pa.float32()), "float", "1e+20"),
    (lambda: pa.array([3.4028235e38], pa.float32()), "float", "3.4028235e+38"),
    (lambda: pa.array([1e-45], pa.float32()), "float", "1e-45"),
    (lambda: pa.array([123456.7], pa.float32()), "float", "123456.7"),
    (lambda: pa.array([float("inf")], pa.float32()), "float", "inf"),
    (lambda: pa.array([-0.0], pa.float32()), "float", "-0.0"),
    # Two texts of 8 digits read back as this value, at the same distance; DuckDB
    # writes 9 digits, and the same digits for the negation.
    (lambda: pa.array([1048576.25], pa.float32()), "float", "1048576.25"),
    (lambda: pa.array([-1048576.25], pa.float32()), "float", "-1048576.25"),
    # 7.038531e-26 lies just below the midpoint with the next lower 32-bit float, and
    # its double rounds onto that midpoint.
    (lambda: pa.array([7.0385313e-26], pa.float32()), "float", "7.0385313e-26"),
    # 33554450 is the midpoint with the next lower 32-bit float, whose significand is
    # even, so it reads back as that float, not as this one.
    (lambda: pa.array([33554452.0], pa.float32()), "float", "33554452"),
    # The shortest text is not always the nearest decimal of its length.
    (lambda: pa.array([2.0**90], pa.float32()), "float", "1.2379401e+27"),
    (lambda: pa.array([2**63 - 1], pa.timestamp("ns")), "timestamp_ns", "infinity"),
    (lambda: pa.array([-(2**63 - 1)], pa.timestamp("ns")), "timestamp_ns", "-infinity"),
    (
        lambda: pa.array([2**63 - 1], pa.timestamp("ns", tz="UTC")),
        "timestamptz_ns",
        "infinity",
    ),
    # More digits than Python writes for an int by default (4,300).
    (
        lambda: _opaque(
            "bignum",
            pa.binary(),
            b"\x80" + len(_TEN_TO_5000).to_bytes(2, "big") + _TEN_TO_5000,
        ),
        "bignum",
        "1" + "0" * 5000,
    ),
]


def _map(keys, values=("v",)):
    return pa.MapArray.from_arrays([0, len(keys)], keys, pa.array(list(values)))


def _keys(type_, values):
    return pa.array(values, type_)


class TestStreamConverter:
    """Tests for converting stream values with any conversion functions."""

    @pytest.mark.parametrize(
        ("make_array", "metadata", "received"),
        [
            (lambda: _opaque("hugeint", pa.binary(16), b"\xff" * 16), None, -1),
            (lambda: _opaque("uhugeint", pa.binary(16), b"\xff" * 16), None, 2**128 - 1),
            (lambda: _opaque("bignum", pa.binary(), b"\x7f\xff\xfe\xfe"), None, -1),
            (
                lambda: _opaque("time_tz", pa.binary(8), b"\xff\xe0\x00\x00\x00\x00\x00\x00"),
                None,
                datetime(2024, 1, 1, tzinfo=UTC).timetz(),
            ),
            (lambda: _opaque("bit", pa.binary(), b"\x05\xfd"), None, "101"),
            (
                lambda: pa.ExtensionArray.from_storage(
                    pa.uuid(), pa.array([b"\x00" * 16], pa.binary(16))
                ),
                None,
                uuid.UUID(int=0),
            ),
            (
                lambda: pa.ExtensionArray.from_storage(pa.json_(), pa.array(['{"a": 1}'])),
                None,
                '{"a": 1}',
            ),
            (lambda: _interval(1, 2, 3000), None, pa.MonthDayNano([1, 2, 3000])),
            (lambda: pa.array([1], pa.timestamp("ns")), None, 1),
            (lambda: pa.array([1], pa.time64("ns")), None, 1),
            (lambda: pa.array([0.1], pa.float32()), None, 0.10000000149011612),
            (lambda: pa.array([b"\x01"]), {b"ATHENA:type": b"GEOMETRY"}, b"\x01"),
        ],
        ids=[
            "hugeint",
            "uhugeint",
            "bignum",
            "time-tz",
            "bit",
            "uuid",
            "json",
            "interval",
            "timestamp-ns",
            "time-ns",
            "float",
            "geometry",
        ],
    )
    def test_conversion_functions_receive_plain_values(self, make_array, metadata, received):
        # The documented input of a conversion function of each type.
        array = make_array()
        name = (metadata or {}).get(b"ATHENA:type", b"").decode().lower() or None
        values = []

        def record(value):
            values.append(value)
            return value

        converter = StreamConverter()
        [field_name] = [
            name
            or {
                "hugeint": "hugeint",
                "uhugeint": "uhugeint",
                "bignum": "bignum",
                "time_tz": "time with time zone",
                "bit": "bit",
            }.get(getattr(array.type, "type_name", ""))
            or {
                "extension<arrow.uuid>": "uuid",
                "extension<arrow.json>": "json",
                "month_day_nano_interval": "interval",
                "timestamp[ns]": "timestamp_ns",
                "time64[ns]": "time_ns",
                "float": "float",
            }[str(array.type)]
        ]
        converter.set(field_name, record)
        _read(array, metadata, converter)
        assert values == [received]
        assert type(values[0]) is type(received)

    def test_custom_conversion_applies_to_nested_values(self):
        hugeint = _opaque("hugeint", pa.binary(16), b"\x02" + b"\x00" * 15)
        array = pa.ListArray.from_arrays(pa.array([0, 1], pa.int32()), hugeint)
        converter = DefaultStreamTypeConverter()
        converter.set("hugeint", lambda value: f"id:{value}")
        assert _read(array, converter=converter) == [["id:2"]]

    def test_false_callable_conversion_applies_in_maps(self):
        class Text:
            def __bool__(self):
                return False

            def __call__(self, value):
                return str(value)

        # The keys and the items are integers, which both sides convert.
        converter = StreamConverter({"integer": Text()})
        array = pa.MapArray.from_arrays(
            [0, 1], pa.array([1], pa.int32()), pa.array([2], pa.int32())
        )
        assert _read(array, converter=converter) == [{"1": "2"}]

    def test_custom_key_conversion_to_unhashable_keeps_pairs(self):
        converter = DefaultStreamTypeConverter()
        converter.set("varchar", list)
        array = pa.MapArray.from_arrays([0, 1], pa.array(["k"]), pa.array([1], pa.int32()))
        assert _read(array, converter=converter) == [[(["k"], 1)]]

    def test_get_returns_a_function_for_every_type(self):
        # As Converter.get returns its default function, a type without a function
        # returns the value as it is, so that a function can wrap the previous one.
        converter = DefaultStreamTypeConverter()
        previous = converter.get("integer")
        converter.set("integer", lambda value: previous(value) + 1)
        assert _read(pa.array([1], pa.int32()), converter=converter) == [2]

    def test_reads_use_the_mappings_of_a_subclass(self):
        class OwnMappings(StreamConverter):
            def __init__(self):
                super().__init__()
                self.own = {"integer": str}

            @property
            def mappings(self):
                return self.own

        converter = OwnMappings()
        array = pa.array([1], pa.int32())
        assert _read(array, converter=converter) == ["1"]
        converter.set("integer", lambda v: v * 10)
        assert _read(array, converter=converter) == [10]
        converter.update({"integer": lambda v: v + 1})
        assert _read(array, converter=converter) == [2]
        converter.remove("integer")
        assert _read(array, converter=converter) == [1]

    def test_reads_use_the_get_of_a_subclass(self):
        class TextIntegers(StreamConverter):
            def get(self, type_):
                return str if type_ == "integer" else super().get(type_)

        assert _read(pa.array([1], pa.int32()), converter=TextIntegers()) == ["1"]

    @pytest.mark.parametrize("stop", [StopIteration, StopAsyncIteration])
    @pytest.mark.parametrize("raised_by", ["conversion", "lookup"])
    def test_stop_iteration_from_a_conversion_is_an_error(self, stop, raised_by):
        class Stop(stop):
            def __repr__(self):
                raise ValueError("repr")

        original = Stop()

        def convert(value):
            raise original

        class LookupStops(StreamConverter):
            def get(self, type_):
                raise original

        converter = (
            StreamConverter({"integer": convert}) if raised_by == "conversion" else LookupStops()
        )
        array = pa.array([1], pa.int32())
        field = pa.field("a", array.type)
        if raised_by == "lookup":
            # Raised when the reader is made, not when it reads.
            with pytest.raises(RuntimeError) as raised:
                converter.column_reader(field)
        else:
            reader = converter.column_reader(field)
            with pytest.raises(RuntimeError) as raised:
                reader(array)
        assert raised.value.__cause__ is original

    def test_list_is_named_array(self):
        # DuckDB names a list LIST, which is the "array" of GetQueryResults.
        converter = StreamConverter({"array": len})
        array = pa.array([[1, 2]], pa.list_(pa.int32()))
        assert _read(array, {b"ATHENA:type": b"LIST"}, converter) == [2]

    def test_type_name_comes_from_the_field_metadata(self):
        # A timestamp[s] is named after its Arrow type without the metadata.
        converter = StreamConverter({"timestamp_s": lambda v: "s", "timestamp": lambda v: "us"})
        array = pa.array([0], pa.timestamp("s"))
        assert _read(array, {b"ATHENA:type": b"TIMESTAMP_S"}, converter) == ["s"]
        assert _read(array, None, converter) == ["us"]


class TestDefaultStreamTypeConverter:
    """Tests for the default conversions, which give the values of GetQueryResults."""

    @pytest.mark.parametrize(("make_array", "type_", "text"), _SAME_VALUES)
    def test_values_match_get_query_results(self, make_array, type_, text):
        array = make_array()
        expected = DefaultTypeConverter().convert(type_, text)
        [value] = _read(array)
        # repr() tells apart the types, the sign of a zero, and the time zones.
        assert repr(value) == repr(expected)

    def test_values_in_nested_types(self):
        # Nanosecond values are cast below a list, and opaque values are converted in a
        # struct; NULL stays None at every level.
        array = pa.array(
            [
                {"ts": [1704164645000000001, None], "i": 1},
                None,
            ],
            pa.struct([("ts", pa.list_(pa.timestamp("ns"))), ("i", pa.int32())]),
        )
        hugeint = _opaque("hugeint", pa.binary(16), b"\x02" + b"\x00" * 15)
        struct = pa.StructArray.from_arrays([hugeint], names=["h"])
        assert _read(array) == [
            {"ts": ["2024-01-02 03:04:05.000000001", None], "i": 1},
            None,
        ]
        assert repr(_read(struct)) == repr([{"h": Decimal(2)}])
        dictionary = pa.DictionaryArray.from_arrays(
            pa.array([0], pa.int32()), pa.array([1], pa.time64("ns"))
        )
        assert _read(dictionary) == ["00:00:00.000000001"]

    @pytest.mark.parametrize(
        ("value", "text"),
        [
            (
                b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?",
                "\\x01\\x01" + "\\x00" * 9 + "\\xF0?",
            ),
            (b"\\A \x7f", "\\x5CA \\x7F"),
            # DuckDB writes quotes as escapes: the WKB of POINT(9 11.5) has 0x22 and 0x27.
            (
                b"\x01\x01" + b"\x00" * 9 + b'"@' + b"\x00" * 6 + b"'@",
                "\\x01\\x01" + "\\x00" * 9 + "\\x22@" + "\\x00" * 6 + "\\x27@",
            ),
        ],
    )
    def test_geometry_is_escaped_text(self, value, text):
        # GEOMETRY is Arrow binary, as BLOB is; the metadata of its field tells it apart,
        # and GetQueryResults gives its escaped text, which the converter keeps.
        array = pa.array([value])
        assert _read(array, {b"ATHENA:type": b"GEOMETRY"}) == [
            DefaultTypeConverter().convert("geometry", text)
        ]
        assert _read(array, {b"ATHENA:type": b"BLOB"}) == [value]
        # Nested fields carry their own metadata.
        struct = pa.StructArray.from_arrays(
            [array, array],
            fields=[
                pa.field("g", pa.binary(), metadata={b"ATHENA:type": b"GEOMETRY"}),
                pa.field("b", pa.binary(), metadata={b"ATHENA:type": b"BLOB"}),
            ],
        )
        assert _read(struct) == [{"g": text, "b": value}]

    def test_geometry_tag_on_text_keeps_the_text(self):
        # Only binary fields hold the bytes of a GEOMETRY.
        array = pa.array(["POINT (1 2)"])
        assert _read(array, {b"ATHENA:type": b"GEOMETRY"}) == ["POINT (1 2)"]

    @pytest.mark.parametrize(
        ("make_map", "expected"),
        [
            # Converted keys that are distinct and hashable.
            (
                lambda: _map(
                    pa.ExtensionArray.from_storage(
                        pa.uuid(), pa.array([b"\x00" * 16], pa.binary(16))
                    )
                ),
                {"00000000-0000-0000-0000-000000000000": "v"},
            ),
            (lambda: _map(_keys(pa.time64("ns"), [1000])), {"00:00:00.000001": "v"}),
            (
                lambda: _map(_opaque("hugeint", pa.binary(16), b"\x01" + b"\x00" * 15)),
                {Decimal(1): "v"},
            ),
            (
                lambda: _map(_keys(pa.timestamp("us", tz="UTC"), [0])),
                {datetime_utc(1970, 1, 1): "v"},
            ),
            # A fixed offset has no repeated local time.
            (
                lambda: _map(_keys(pa.timestamp("us", tz="+05:30"), [0])),
                "dict",
            ),
            # Keys that are lists, or can collide.
            (
                lambda: _map(_opaque("x", pa.list_(pa.int32()), [1])),
                [([1], "v")],
            ),
            (
                lambda: _map(_opaque("time_tz", pa.binary(8), b"\xff\xe0\x00\x00\x00\x00\x00\x00")),
                [(datetime(2024, 1, 1, tzinfo=UTC).timetz(), "v")],
            ),
            (
                lambda: _map(
                    pa.UnionArray.from_dense(
                        pa.array([0], pa.int8()),
                        pa.array([0], pa.int32()),
                        [pa.array([1], pa.int32()), pa.array([], pa.int64())],
                        ["i", "l"],
                    )
                ),
                [(1, "v")],
            ),
            (lambda: _map(pa.ExtensionArray.from_storage(pa.json_(), pa.array(["1"]))), [(1, "v")]),
            # Keys that Python reads as equal keep every entry: 05:30 and 06:30 UTC on
            # 2024-11-03 are both 01:30 in New York, which compare equal in one zone.
            (
                lambda: _map(
                    _keys(
                        pa.timestamp("s", tz="America/New_York"),
                        [1730611800, 1730615400],
                    ),
                    ("a", "b"),
                ),
                "colliding-zone",
            ),
            (
                lambda: _map(_keys(pa.time64("us"), [0, 86400000000]), ("a", "b")),
                [(time(0), "a"), (time(0), "b")],
            ),
        ],
        ids=[
            "uuid",
            "time-ns",
            "hugeint",
            "timestamp-utc",
            "timestamp-offset",
            "opaque-list",
            "time-tz",
            "union",
            "json",
            "repeated-local-time",
            "colliding",
        ],
    )
    def test_map_keys(self, make_map, expected):
        array = make_map()
        [value] = _read(array)
        # The keys and items as pyarrow reads them, which each case converts or keeps.
        entries = array.to_pylist()[0]
        if expected == "dict":
            assert value == dict(entries)
        elif expected == "colliding-zone":
            assert value == entries
        else:
            assert repr(value) == repr(expected)

    def test_map_representation_per_level(self):
        # The outer map has string keys and holds a map with list keys.
        inner_type = pa.map_(pa.list_(pa.int32()), pa.string())
        array = pa.array([[("k", [([1], "v")])]], pa.map_(pa.string(), inner_type))
        assert _read(array) == [{"k": [([1], "v")]}]

    def test_float_ignores_the_decimal_defaults(self):
        # The conversion uses a decimal context of its own, not one made from the
        # defaults, whose changes new contexts inherit.
        defaults = decimal.DefaultContext
        saved = (defaults.prec, defaults.Emax, dict(defaults.traps))
        defaults.prec, defaults.Emax = 3, 9
        defaults.traps[decimal.Inexact] = True
        try:
            # The largest 32-bit float needs every digit of the precision of its own.
            array = pa.array([3.4028235e38], pa.float32())
            # The caller's context is made from the changed defaults too.
            with decimal.localcontext(defaults):
                [value] = _read(array)
            assert (type(value), value) == (float, 3.4028235e38)
        finally:
            defaults.prec, defaults.Emax = saved[0], saved[1]
            defaults.traps.update(saved[2])

    def test_time_with_time_zone_at_the_end_of_the_day_is_midnight(self):
        # DuckDB's TIMETZ '24:00:00+00' reads as midnight from both result fetchers.
        value = ((86_400_000_000 << 24) | 57599).to_bytes(8, "little")
        array = _opaque("time_tz", pa.binary(8), value)
        midnight = datetime(2024, 1, 1, tzinfo=UTC).timetz()
        assert _read(array) == [midnight]
        assert DefaultTypeConverter().convert("time with time zone", "24:00:00+00") == midnight
        assert DefaultTypeConverter().convert("time", "24:00:00") == midnight.replace(tzinfo=None)

    def test_interval_beyond_the_arrow_range_raises(self):
        # 3,000,000 hours wrap around the signed 64-bit nanoseconds of an Arrow interval,
        # which leaves a count that is not whole microseconds.
        wrapped = 3_000_000 * 3_600 * 10**9 - 2**64
        with pytest.raises(DataError):
            _read(_interval(0, 0, wrapped))
