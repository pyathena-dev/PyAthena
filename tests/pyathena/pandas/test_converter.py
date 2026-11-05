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


def test_duckdb_hugeint_and_timestamp_ns_converters():
    converter = DefaultPandasTypeConverter()
    hugeint = "99999999999999999999999999999999999999"
    timestamp_ns = "2024-01-02 03:04:05.123456789"
    assert converter.convert("hugeint", hugeint) == Decimal(hugeint)
    assert converter.convert("timestamp_ns", timestamp_ns) == pd.Timestamp(timestamp_ns)
