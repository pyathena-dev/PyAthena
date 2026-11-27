# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import io
from datetime import datetime
from decimal import Decimal

import polars as pl
import pytest

from pyathena.polars.converter import (
    DefaultPolarsTypeConverter,
    DefaultPolarsUnloadTypeConverter,
    _to_datetimes,
)
from tests.pyathena import DUCKDB_HUGEINT_MAX, DUCKDB_HUGEINT_MIN


class TestDefaultPolarsUnloadTypeConverter:
    def test_convert_delegates_to_default(self):
        """convert() dispatches through the default converter instead of returning None."""
        converter = DefaultPolarsUnloadTypeConverter()
        assert converter.convert("varchar", "hello") == "hello"


@pytest.mark.parametrize("lazy", [False, True], ids=["dataframe", "lazyframe"])
@pytest.mark.parametrize(
    ("dtype", "microseconds"),
    [
        (pl.Datetime, [0, 123000, 123456, 123456, 123456]),
        (pl.Datetime("ms"), [0, 123000, 123000, 123000, 123000]),
        (pl.Datetime("us"), [0, 123000, 123456, 123456, 123456]),
    ],
)
def test_to_datetimes(dtype, microseconds, lazy):
    """Timestamp text with up to 12 fractional digits is truncated to the time unit.

    NULL can be null or an empty string, depending on the read options. A column that
    the frame does not have, such as one not selected, is skipped. A LazyFrame is
    converted in its query plan.
    """
    df = pl.DataFrame(
        {
            "t": [
                "2020-01-02 03:04:05",
                "2020-01-02 03:04:05.123",
                "2020-01-02 03:04:05.123456",
                "2020-01-02 03:04:05.123456789",
                "2020-01-02 03:04:05.123456789012",
                "0001-01-01 00:00:00.000",
                "",
                None,
            ]
        }
    )
    result = _to_datetimes(df.lazy() if lazy else df, {"t": dtype, "missing": dtype})
    if lazy:
        assert isinstance(result, pl.LazyFrame)
        result = result.collect()
    assert result.schema["t"] == dtype
    assert result["t"].to_list() == [
        *(datetime(2020, 1, 2, 3, 4, 5, us) for us in microseconds),
        datetime(1, 1, 1),
        None,
        None,
    ]


@pytest.mark.parametrize(
    ("type_", "dtype"),
    [
        ("utinyint", pl.UInt8),
        ("usmallint", pl.UInt16),
        ("uinteger", pl.UInt32),
        ("ubigint", pl.UInt64),
        ("hugeint", pl.String),
        ("timestamp_ns", pl.Datetime("ns")),
    ],
)
def test_duckdb_dtypes(type_, dtype):
    # A bare pl.Datetime equals any Datetime, so the repr also checks the time unit.
    result = DefaultPolarsTypeConverter().get_dtype(type_)
    assert (result, repr(result)) == (dtype, repr(dtype))


@pytest.mark.parametrize(
    "value",
    [
        str(DUCKDB_HUGEINT_MAX),
        str(DUCKDB_HUGEINT_MIN),
    ],
)
def test_duckdb_hugeint_full_range(value):
    converter = DefaultPolarsTypeConverter()
    df = pl.read_csv(
        io.BytesIO(f"v\n{value}\n".encode()),
        schema_overrides={"v": converter.get_dtype("hugeint")},
    )
    assert converter.convert("hugeint", df["v"][0]) == Decimal(value)
