# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import io
from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pytest
from pyarrow import csv

from pyathena.arrow.converter import (
    DefaultArrowTypeConverter,
    DefaultArrowUnloadTypeConverter,
    _to_null,
    _to_timestamp,
)
from tests.pyathena import DUCKDB_HUGEINT_MAX, DUCKDB_HUGEINT_MIN


class TestDefaultArrowUnloadTypeConverter:
    def test_convert_delegates_to_default(self):
        """convert() dispatches through the default converter instead of returning None."""
        converter = DefaultArrowUnloadTypeConverter()
        assert converter.convert("varchar", "hello") == "hello"


def test_to_null():
    """Empty strings become null in every chunk, including a sliced and an empty one."""
    column = pa.chunked_array(
        [
            pa.array(["03:04:05.123", "", None, "03:04:05"], pa.string()),
            pa.array(["", "", "03:04:05.123+05:30", ""], pa.string()).slice(1, 2),
            pa.array([], pa.string()),
        ]
    )
    values = _to_null(column)
    assert values.type == pa.string()
    assert values.to_pylist() == [
        "03:04:05.123",
        None,
        None,
        "03:04:05",
        None,
        "03:04:05.123+05:30",
    ]
    assert values.null_count == 3


@pytest.mark.parametrize(
    ("unit", "microseconds"),
    [
        ("s", [0, 0, 0, 0, 0]),
        ("ms", [0, 123000, 123000, 123000, 123000]),
        ("us", [0, 123000, 123456, 123456, 123456]),
    ],
)
def test_to_timestamp(unit, microseconds):
    """Timestamp text with up to 12 fractional digits is truncated to the unit.

    NULL can be null or an empty string, depending on the CSV read options.
    """
    column = pa.chunked_array(
        [
            pa.array(
                [
                    "2020-01-02 03:04:05",
                    "2020-01-02 03:04:05.123",
                    "2020-01-02 03:04:05.123456",
                    "2020-01-02 03:04:05.123456789",
                    "2020-01-02 03:04:05.123456789012",
                    "0001-01-01 00:00:00.000",
                    "",
                    None,
                ],
                pa.string(),
            )
        ]
    )
    values = _to_timestamp(column, pa.timestamp(unit))
    assert values.type == pa.timestamp(unit)
    assert values.to_pylist() == [
        *(datetime(2020, 1, 2, 3, 4, 5, us) for us in microseconds),
        datetime(1, 1, 1),
        None,
        None,
    ]


@pytest.mark.parametrize(
    ("type_", "dtype"),
    [
        ("utinyint", pa.uint8()),
        ("usmallint", pa.uint16()),
        ("uinteger", pa.uint32()),
        ("ubigint", pa.uint64()),
        ("hugeint", pa.string()),
        ("timestamp_ns", pa.timestamp("ns")),
    ],
)
def test_duckdb_dtypes(type_, dtype):
    assert DefaultArrowTypeConverter().get_dtype(type_) == dtype


@pytest.mark.parametrize(
    "value",
    [
        str(DUCKDB_HUGEINT_MAX),
        str(DUCKDB_HUGEINT_MIN),
    ],
)
def test_duckdb_hugeint_full_range(value):
    converter = DefaultArrowTypeConverter()
    table = csv.read_csv(
        io.BytesIO(f"v\n{value}\n".encode()),
        convert_options=csv.ConvertOptions(column_types={"v": converter.get_dtype("hugeint")}),
    )
    assert converter.convert("hugeint", table.column("v")[0].as_py()) == Decimal(value)
