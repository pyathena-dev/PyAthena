"""Public SQLAlchemy type imports for PyAthena.

Type-specific implementations live in their own modules. Re-export them here
so existing ``pyathena.sqlalchemy.types`` imports remain supported.
"""

from __future__ import annotations

import math
import numbers
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from sqlalchemy import types
from sqlalchemy.sql import sqltypes

from pyathena.formatter import _float_literal
from pyathena.sqlalchemy.array import ARRAY, AthenaArray
from pyathena.sqlalchemy.map import MAP, AthenaMap
from pyathena.sqlalchemy.struct import STRUCT, AthenaStruct
from pyathena.sqlalchemy.temporal import AthenaDate, AthenaTimestamp
from pyathena.util import override

if TYPE_CHECKING:
    from sqlalchemy import Dialect
    from sqlalchemy.sql.type_api import _LiteralProcessorType, _ResultProcessorType

__all__ = [
    "ARRAY",
    "MAP",
    "STRUCT",
    "TINYINT",
    "AthenaArray",
    "AthenaBinary",
    "AthenaDate",
    "AthenaDouble",
    "AthenaFloat",
    "AthenaJSON",
    "AthenaMap",
    "AthenaStruct",
    "AthenaTimestamp",
    "Tinyint",
]


class AthenaBinary(types.LargeBinary):
    """SQLAlchemy binary type with Athena hexadecimal literals."""

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[bytes]:
        def process(value: bytes) -> str:
            return f"X'{value.hex()}'"

        return process


class AthenaFloat(types.Float):  # type: ignore[type-arg]
    """SQLAlchemy floating-point type with Athena DOUBLE literals.

    The dialect adapts ``Float`` and its subclasses other than ``Double`` to
    this type, and ``Double`` to ``AthenaDouble``.
    """

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[Any]:
        """Return a processor that renders a value as an Athena DOUBLE literal.

        A float, including a subclass such as ``numpy.float64``, renders as the
        shortest literal that reads back as the same value. NaN and infinity,
        also of another real number or a ``Decimal``, render as ``nan()``,
        ``infinity()``, and ``-infinity()``. Other values, such as an ``int``
        or a finite ``Decimal``, render with ``str()``.

        Args:
            dialect: The dialect rendering the value.

        Returns:
            The processor.
        """

        def process(value: Any) -> str:
            if isinstance(value, float) or (
                isinstance(value, (numbers.Real, Decimal)) and not math.isfinite(value)
            ):
                return _float_literal(value)
            return str(value)

        return process


class AthenaDouble(AthenaFloat, types.Double):  # type: ignore[type-arg]
    """SQLAlchemy double-precision type with Athena DOUBLE literals.

    The dialect adapts ``Double`` and its subclasses to this type, which
    renders literals as ``AthenaFloat`` does and is still a ``Double``.
    """


class AthenaJSON(types.JSON):
    """SQLAlchemy JSON type that keeps the values PyAthena has decoded.

    PyAthena's default converters decode results of the Athena ``json`` type,
    so this type returns them unchanged, and a JSON string scalar stays a
    ``str``. If the cursor returns the text of a ``json`` result instead, for
    example through a custom converter that does not decode it, this type
    returns that text unchanged. Results of other Athena types, such as JSON
    text in a ``varchar`` column, are decoded with the dialect's JSON
    deserializer.
    """

    @override
    def result_processor(
        self, dialect: Dialect, coltype: object
    ) -> _ResultProcessorType[Any] | None:
        """Return a processor decoding JSON text of Athena types other than ``json``.

        Args:
            dialect: The dialect fetching the value.
            coltype: The Athena type name from the cursor description.

        Returns:
            The processor, or None for the Athena ``json`` type.
        """
        if coltype == "json":
            return None
        processor: _ResultProcessorType[Any] | None = super().result_processor(dialect, coltype)
        return processor


class Tinyint(sqltypes.Integer):
    """SQLAlchemy type for Athena TINYINT (8-bit signed integer).

    TINYINT stores values from -128 to 127. This type is useful for
    columns that contain small integer values to optimize storage.
    """

    __visit_name__ = "tinyint"


class TINYINT(Tinyint):
    """Uppercase alias for Tinyint type.

    This provides SQLAlchemy-style uppercase naming convention.
    """

    __visit_name__ = "TINYINT"
