# Copyright 2025 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Athena MAP types."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine

from pyathena.sqlalchemy.array import (
    AthenaArray,
    _ArrayTypeInspector,
    _CompositeValueType,
    _DecodeType,
)
from pyathena.sqlalchemy.util import COMPARISON_OPERATOR_CLASSES
from pyathena.util import override


class AthenaMap(_CompositeValueType, TypeEngine[dict[str, Any]]):
    """SQLAlchemy type for Athena MAP complex type.

    MAP represents a collection of key-value pairs where all keys have the
    same type and all values have the same type.

    Args:
        key_type: SQLAlchemy type for map keys. Defaults to String.
        value_type: SQLAlchemy type for map values. Defaults to String.

    Example:
        >>> from sqlalchemy import Column, Table, MetaData, types
        >>> from pyathena.sqlalchemy.types import AthenaMap
        >>> metadata = MetaData()
        >>> settings = Table('settings', metadata,
        ...     Column('config', AthenaMap(types.String, types.Integer))
        ... )

    See Also:
        AWS Athena MAP Type:
        https://docs.aws.amazon.com/athena/latest/ug/maps.html
    """

    __visit_name__ = "map"
    _constructor = "MAP"

    # COMPARISON also allows ordering, which Athena rejects for MAP values;
    # EQUALITY, which excludes it, exists only from SQLAlchemy 2.1.9.
    operator_classes = COMPARISON_OPERATOR_CLASSES

    def __init__(self, key_type: Any = None, value_type: Any = None) -> None:
        """Initialize the MAP type.

        Args:
            key_type: SQLAlchemy type or type class for map keys. A type class is
                instantiated. Defaults to ``String``.
            value_type: SQLAlchemy type or type class for map values. A type class
                is instantiated. Defaults to ``String``.
        """
        if key_type is None:
            self.key_type: TypeEngine[Any] = sqltypes.String()
        elif isinstance(key_type, TypeEngine):
            self.key_type = key_type
        else:
            # Assume it's a SQLAlchemy type class and instantiate it
            self.key_type = key_type()

        if value_type is None:
            self.value_type: TypeEngine[Any] = sqltypes.String()
        elif isinstance(value_type, TypeEngine):
            self.value_type = value_type
        else:
            # Assume it's a SQLAlchemy type class and instantiate it
            self.value_type = value_type()

    @property
    @override
    def _static_cache_key(self):
        return (
            super()._static_cache_key,
            _ArrayTypeInspector.element_variant_keys(self._element_types()),
        )

    @override
    def _element_types(self) -> list[TypeEngine[Any]]:
        return [self.key_type, self.value_type]

    @override
    def _elements(self, value: Any) -> list[tuple[Any, TypeEngine[Any]]]:
        if not isinstance(value, Mapping):
            raise TypeError("MAP values must be mappings.")
        return [
            (list(value), AthenaArray(self.key_type)),
            (list(value.values()), AthenaArray(self.value_type)),
        ]

    @override
    def _decode_value(self, value: Any, decode: _DecodeType, as_tuple: bool) -> Any:
        items = value.items() if isinstance(value, dict) else value
        return {
            decode(key, self.key_type, False): decode(item, self.value_type, as_tuple)
            for key, item in items
        }

    @property
    @override
    def python_type(self) -> type:
        return dict


class MAP(AthenaMap):
    """Uppercase alias for AthenaMap type."""

    __visit_name__ = "MAP"
