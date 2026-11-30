# Copyright 2025 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import warnings

import pytest
from sqlalchemy import (
    Integer,
    String,
    column,
    exc,
)
from sqlalchemy.sql import operators, sqltypes

from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import AthenaStruct


class TestAthenaStruct:
    def test_invalid_field_specification(self):
        with pytest.raises(ValueError, match="Invalid field specification"):
            AthenaStruct(123)  # Invalid field type

    def test_mixed_field_definitions(self):
        struct_type = AthenaStruct("name", ("age", Integer), ("active", String()))
        assert len(struct_type.fields) == 3
        assert isinstance(struct_type.fields["name"], sqltypes.String)
        assert isinstance(struct_type.fields["age"], sqltypes.Integer)
        assert isinstance(struct_type.fields["active"], sqltypes.String)

    @pytest.mark.parametrize(
        ("operate", "expected"),
        [
            (lambda c, d: c.is_(None), "c IS NULL"),
            (lambda c, d: c == d, "c = d"),
            (lambda c, d: c < d, "c < d"),
        ],
    )
    def test_supported_operators_do_not_warn(self, operate, expected):
        # SQLAlchemy 2.1 warns, when the expression is built, about an operator
        # outside the operator classes of the type.
        with warnings.catch_warnings():
            warnings.simplefilter("error", exc.SADeprecationWarning)
            type_ = AthenaStruct(("x", Integer))
            expression = operate(column("c", type_), column("d", type_))
        assert str(expression.compile(dialect=AthenaDialect())) == expected

    @pytest.mark.skipif(
        not hasattr(operators, "OperatorClass"), reason="SQLAlchemy 2.0 has no operator classes."
    )
    def test_string_match_warns(self):
        with pytest.warns(exc.SADeprecationWarning):
            column("c", AthenaStruct(("x", Integer))).like("x")
