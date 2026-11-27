# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

from decimal import Decimal

import pandas as pd
import pytest

from pyathena.pandas.converter import DefaultPandasTypeConverter
from tests.pyathena import DUCKDB_HUGEINT_MAX


class TestDefaultPandasTypeConverter:
    def test_convert_delegates_to_mapping(self):
        """convert() dispatches through self.get(type_) instead of returning None.

        Verifies both the explicit mapping path (boolean → _to_boolean)
        and the default converter path (varchar → _to_default), plus
        None passthrough.
        """
        converter = DefaultPandasTypeConverter()
        assert converter.convert("boolean", "true") is True
        assert converter.convert("varchar", "hello") == "hello"
        assert converter.convert("varchar", None) is None


@pytest.mark.parametrize(
    ("type_", "dtype"),
    [
        ("utinyint", pd.UInt8Dtype()),
        ("usmallint", pd.UInt16Dtype()),
        ("uinteger", pd.UInt32Dtype()),
        ("ubigint", pd.UInt64Dtype()),
    ],
)
def test_duckdb_unsigned_dtypes(type_, dtype):
    assert DefaultPandasTypeConverter().get_dtype(type_) == dtype


def test_duckdb_hugeint_converter():
    value = str(DUCKDB_HUGEINT_MAX)
    assert DefaultPandasTypeConverter().convert("hugeint", value) == Decimal(value)


@pytest.mark.parametrize("type_", ["timestamp_s", "timestamp_ms"])
def test_duckdb_timestamp_converters_read_empty_as_null(type_):
    # pandas passes an empty string for a NULL field of a CSV column with a converter.
    assert DefaultPandasTypeConverter().convert(type_, "") is None


def test_duckdb_timestamp_ns_converter():
    value = "2024-01-02 03:04:05.123456789"
    assert DefaultPandasTypeConverter().convert("timestamp_ns", value) == pd.Timestamp(value)
