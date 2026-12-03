"""Type converters for pandas cursor results."""

from __future__ import annotations

import logging
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from pyathena.converter import (
    Converter,
    _to_binary,
    _to_blob,
    _to_boolean,
    _to_datetime,
    _to_datetime_with_tz,
    _to_decimal,
    _to_default,
    _to_json,
    _to_time_with_tz,
)
from pyathena.util import override

_logger = logging.getLogger(__name__)


def _to_timestamp_ns(value: str | None) -> Any | None:
    """Convert nanosecond timestamp text without reducing its precision."""
    if value is None:
        return None
    import pandas as pd

    return pd.Timestamp(value)


_DEFAULT_PANDAS_CONVERTERS: dict[str, Callable[[str | None], Any | None]] = {
    "boolean": _to_boolean,
    "decimal": _to_decimal,
    "hugeint": _to_decimal,
    "uhugeint": _to_decimal,
    "timestamp_s": _to_datetime,
    "timestamp_ms": _to_datetime,
    "timestamp_ns": _to_timestamp_ns,
    "varbinary": _to_binary,
    "blob": _to_blob,
    "json": _to_json,
    "time with time zone": _to_time_with_tz,
    "timestamp with time zone": _to_datetime_with_tz,
}


class DefaultPandasTypeConverter(Converter):
    """Optimized type converter for pandas DataFrame results.

    This converter is specifically designed for the PandasCursor and provides
    optimized type conversion that works well with pandas data types.
    It minimizes conversions for types that pandas handles efficiently
    and only converts complex types that need special handling.

    The converter focuses on:
        - Preserving numeric types for pandas optimization
        - Converting only complex types (json, binary, etc.)
        - Maintaining compatibility with pandas data type inference

    Example:
        >>> from pyathena.pandas.converter import DefaultPandasTypeConverter
        >>> converter = DefaultPandasTypeConverter()
        >>>
        >>> # Used automatically by PandasCursor
        >>> cursor = connection.cursor(PandasCursor)
        >>> # converter is applied automatically to results

    Note:
        This converter is used by default in PandasCursor.
        Most users don't need to instantiate it directly.
    """

    def __init__(self) -> None:
        """Initialize the converter with the default pandas conversion functions and dtypes."""
        super().__init__(
            mappings=deepcopy(_DEFAULT_PANDAS_CONVERTERS),
            default=_to_default,
            types=self._dtypes,
        )

    @property
    def _dtypes(self) -> dict[str, type[Any]]:
        if not hasattr(self, "__dtypes"):
            import pandas as pd

            self.__dtypes = {
                "tinyint": pd.Int64Dtype(),
                "smallint": pd.Int64Dtype(),
                "integer": pd.Int64Dtype(),
                "bigint": pd.Int64Dtype(),
                "utinyint": pd.UInt8Dtype(),
                "usmallint": pd.UInt16Dtype(),
                "uinteger": pd.UInt32Dtype(),
                "ubigint": pd.UInt64Dtype(),
                "float": float,
                "real": float,
                "double": float,
                "char": str,
                "varchar": str,
                "string": str,
                "array": str,
                "map": str,
                "row": str,
                "struct": str,
                "bit": str,
            }
        return self.__dtypes

    @override
    def convert(self, type_: str, value: str | None, type_hint: str | None = None) -> Any | None:
        converter = self.get(type_)
        return converter(value)


class DefaultPandasUnloadTypeConverter(Converter):
    """Type converter for pandas UNLOAD operations.

    This converter is designed for use with UNLOAD queries that write
    results directly to Parquet files in S3. Since UNLOAD operations
    bypass the normal conversion process and write data in native
    Parquet format, this converter has minimal functionality.

    Note:
        Used automatically when PandasCursor is configured with unload=True.
        UNLOAD results are read directly as DataFrames from Parquet files.
    """

    def __init__(self) -> None:
        """Initialize the converter with no type mappings."""
        super().__init__(
            mappings={},
            default=_to_default,
        )

    @override
    def convert(self, type_: str, value: str | None, type_hint: str | None = None) -> Any | None:
        converter = self.get(type_)
        return converter(value)
