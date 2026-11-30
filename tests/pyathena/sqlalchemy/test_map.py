# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import warnings

import pytest
from sqlalchemy import Integer, String, column, exc
from sqlalchemy.sql import operators

from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import AthenaMap


class TestAthenaMap:
    @pytest.mark.parametrize(
        ("operate", "expected"),
        [
            (lambda c, d: c.is_(None), "c IS NULL"),
            (lambda c, d: c == d, "c = d"),
        ],
    )
    def test_supported_operators_do_not_warn(self, operate, expected):
        # SQLAlchemy 2.1 warns, when the expression is built, about an operator
        # outside the operator classes of the type.
        with warnings.catch_warnings():
            warnings.simplefilter("error", exc.SADeprecationWarning)
            type_ = AthenaMap(String, Integer)
            expression = operate(column("c", type_), column("d", type_))
        assert str(expression.compile(dialect=AthenaDialect())) == expected

    @pytest.mark.skipif(
        not hasattr(operators, "OperatorClass"), reason="SQLAlchemy 2.0 has no operator classes."
    )
    def test_string_match_warns(self):
        with pytest.warns(exc.SADeprecationWarning):
            column("c", AthenaMap(String, Integer)).like("x")
