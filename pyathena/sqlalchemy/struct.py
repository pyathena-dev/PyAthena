# Copyright 2025 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Athena STRUCT (ROW) types."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine

from pyathena.sqlalchemy.array import _ArrayTypeInspector, _CompositeValueType, _DecodeType
from pyathena.sqlalchemy.util import COMPARISON_OPERATOR_CLASSES
from pyathena.util import override


class AthenaStruct(_CompositeValueType, TypeEngine[dict[str, Any]]):
    """SQLAlchemy type for Athena STRUCT/ROW complex type.

    STRUCT represents a record with named fields, similar to a database row
    or a Python dictionary with typed values. Each field has a name and a
    data type.

    Args:
        *fields: Field specifications. Each can be either:
            - A string (field name, defaults to STRING type)
            - A tuple of (field_name, field_type)

    Example:
        >>> from sqlalchemy import Column, Table, MetaData, types
        >>> from pyathena.sqlalchemy.types import AthenaStruct
        >>> metadata = MetaData()
        >>> users = Table('users', metadata,
        ...     Column('address', AthenaStruct(
        ...         ('street', types.String),
        ...         ('city', types.String),
        ...         ('zip_code', types.Integer)
        ...     ))
        ... )

    See Also:
        AWS Athena STRUCT Type:
        https://docs.aws.amazon.com/athena/latest/ug/rows-and-structs.html
    """

    __visit_name__ = "struct"
    _constructor = "ROW"

    operator_classes = COMPARISON_OPERATOR_CLASSES

    def __init__(self, *fields: str | tuple[str, Any]) -> None:
        """Initialize the STRUCT type.

        Args:
            *fields: Field specifications. A string is a field name of type
                ``String``. A ``(field_name, field_type)`` tuple names a field and
                its SQLAlchemy type or type class; a type class is instantiated.

        Raises:
            ValueError: If a field specification is neither a string nor a
                two-element tuple.
        """
        self.fields: dict[str, TypeEngine[Any]] = {}

        for field in fields:
            if isinstance(field, str):
                self.fields[field] = sqltypes.String()
            elif isinstance(field, tuple) and len(field) == 2:
                field_name, field_type = field
                if isinstance(field_type, TypeEngine):
                    self.fields[field_name] = field_type
                else:
                    # Assume it's a SQLAlchemy type class and instantiate it
                    self.fields[field_name] = field_type()
            else:
                raise ValueError(f"Invalid field specification: {field}")

    def __getitem__(self, key: str) -> TypeEngine[Any]:
        return self.fields[key]

    @property
    @override
    def _static_cache_key(self):
        return (
            type(self),
            tuple((name, type_._static_cache_key) for name, type_ in self.fields.items()),
            _ArrayTypeInspector.element_variant_keys(self._element_types()),
        )

    @override
    def _element_types(self) -> list[TypeEngine[Any]]:
        return list(self.fields.values())

    @override
    def _elements(self, value: Any) -> list[tuple[Any, TypeEngine[Any]]]:
        if isinstance(value, Mapping):
            if set(value) != set(self.fields):
                raise ValueError("ROW value fields must match the declared fields.")
            values = [value[name] for name in self.fields]
        elif isinstance(value, (list, tuple)) and len(value) == len(self.fields):
            values = list(value)
        else:
            raise TypeError("ROW values must match the declared fields.")
        return list(zip(values, self.fields.values(), strict=True))

    @override
    def _decode_value(self, value: Any, decode: _DecodeType, as_tuple: bool) -> Any:
        if not self.fields:
            return value
        return {
            name: decode(value[name], field_type, as_tuple)
            for name, field_type in self.fields.items()
        }

    @override
    def adapt(self, cls, **kw):
        """Return a copy of this type as ``cls`` with the same fields.

        SQLAlchemy's copy cannot pass the fields to the variadic constructor,
        so a dialect implementation would have none.

        Args:
            cls: The type class to adapt to.
            **kw: Adaptation keyword arguments.

        Returns:
            The adapted type.
        """
        adapted = super().adapt(cls, **kw)
        adapted.fields = dict(self.fields)
        return adapted

    @property
    @override
    def python_type(self) -> type:
        return dict


class STRUCT(AthenaStruct):
    """Uppercase alias for AthenaStruct type."""

    __visit_name__ = "STRUCT"
