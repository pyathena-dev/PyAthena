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

from pyathena.formatter import decimal_literal, double_literal, varbinary_literal
from pyathena.sqlalchemy.array import ARRAY, AthenaArray
from pyathena.sqlalchemy.map import MAP, AthenaMap
from pyathena.sqlalchemy.struct import STRUCT, AthenaStruct
from pyathena.sqlalchemy.temporal import AthenaDate, AthenaInterval, AthenaTimestamp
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
    "AthenaInterval",
    "AthenaJSON",
    "AthenaMap",
    "AthenaNumeric",
    "AthenaStruct",
    "AthenaTimestamp",
    "Tinyint",
]


class AthenaBinary(types.LargeBinary):
    """SQLAlchemy binary type with Athena hexadecimal literals."""

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[bytes]:
        return varbinary_literal


class AthenaNumeric(types.Numeric):  # type: ignore[type-arg]
    """SQLAlchemy fixed-point type with Athena DECIMAL literals.

    The dialect adapts ``Numeric`` and its subclasses other than ``Float``, such
    as ``DECIMAL`` and ``NUMERIC``, to this type. A subclass of ``Numeric`` is
    adapted too, so its own processors do not apply to Athena; subclass this
    type or use a ``TypeDecorator`` instead.
    """

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[Any]:
        """Return a processor that renders a value as an Athena literal.

        A ``Decimal`` renders as a DECIMAL literal of the dialect's engine:
        ``decimal_literal()`` on Athena engine version 3 and
        ``duckdb_decimal_literal()`` on Athena DuckDB, read when the value is
        rendered, since the first connection decides the engine. A float renders
        as a DOUBLE with ``double_literal()``, and other values, such as an
        ``int``, with the literal processor of SQLAlchemy's ``Numeric``.

        Args:
            dialect: The dialect rendering the value.

        Returns:
            The processor.
        """
        fallback: _LiteralProcessorType[Any] = super().literal_processor(dialect)

        def process(value: Any) -> str:
            if isinstance(value, Decimal):
                syntax = getattr(dialect, "_engine_syntax", None)
                render = decimal_literal if syntax is None else syntax.decimal_literal
                return render(value)
            if isinstance(value, float):
                return double_literal(value)
            return fallback(value)

        return process


class AthenaFloat(types.Float):  # type: ignore[type-arg]
    """SQLAlchemy floating-point type with Athena DOUBLE literals.

    The dialect adapts ``Float`` and its subclasses other than ``Double`` to
    this type, and ``Double`` to ``AthenaDouble``.
    """

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[Any]:
        """Return a processor that renders a value as an Athena DOUBLE literal.

        A float, including a subclass such as ``numpy.float64``, renders with
        ``double_literal()``, which reads its stored value: the ``repr()`` of a
        finite value, which reads back as the same double, and ``nan()``,
        ``infinity()``, or ``-infinity()`` otherwise. A ``Decimal`` NaN or
        infinity, and another real number that is not an integer and whose
        ``float()`` value is NaN or infinite, render as those expressions too.
        Any other real number, such as an ``int``, ``numpy.int64``, or a finite
        ``numpy.float32``, renders with ``str()``. Other values, such as a
        finite ``Decimal``, render with the literal processor of SQLAlchemy's
        ``Float``.

        Args:
            dialect: The dialect rendering the value.

        Returns:
            The processor.
        """
        fallback: _LiteralProcessorType[Any] = super().literal_processor(dialect)

        def process(value: Any) -> str:
            if isinstance(value, float):
                return double_literal(value)
            if isinstance(value, Decimal):
                if value.is_nan():
                    return double_literal(math.nan)
                if value.is_infinite():
                    return double_literal(-math.inf if value.is_signed() else math.inf)
            elif isinstance(value, numbers.Real):
                if not isinstance(value, numbers.Integral):
                    try:
                        number = float(value)
                    except OverflowError:
                        return str(value)
                    if not math.isfinite(number):
                        return double_literal(number)
                return str(value)
            return fallback(value)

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
