# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import warnings

import pytest
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    column,
    exc,
    insert,
    select,
)
from sqlalchemy.sql import operators
from sqlalchemy.sql.sqltypes import NullType

from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import MAP, AthenaArray, AthenaMap
from tests.pyathena.util import executed_sql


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

    @pytest.mark.parametrize(
        ("type_", "value", "expected"),
        [
            (
                AthenaMap(String, Integer),
                {"a": 1, "b": None},
                "CAST(MAP(ARRAY['a', 'b'], ARRAY[1, {null}]) AS MAP(VARCHAR, INTEGER))",
            ),
            (
                AthenaMap(String, Integer),
                {},
                "CAST(MAP(ARRAY[], ARRAY[]) AS MAP(VARCHAR, INTEGER))",
            ),
            (
                MAP(String, AthenaArray(Integer)),
                {"a": [1, 2]},
                "CAST(MAP(ARRAY['a'], ARRAY[ARRAY[1, 2]]) AS MAP(VARCHAR, ARRAY(INTEGER)))",
            ),
        ],
    )
    @pytest.mark.parametrize("bound", [True, False])
    def test_value(self, type_, value, expected, bound):
        statement = select(column("m", type_)).where(column("m", type_) == value)
        sql = (
            executed_sql(statement)
            if bound
            else str(
                statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
            )
        )
        # The DB API formatter writes NULL in lowercase.
        assert sql == f"SELECT m \nWHERE m = {expected.format(null='null' if bound else 'NULL')}"

    def test_null_value(self):
        table = Table("t", MetaData(), Column("m", AthenaMap(String, Integer)))
        assert executed_sql(insert(table).values(m=None)) == (
            "INSERT INTO t (m) VALUES (CAST(null AS MAP(VARCHAR, INTEGER)))"
        )

    @pytest.mark.parametrize(
        "map_",
        [
            AthenaMap(NullType(), Integer),
            AthenaMap(String, String().with_variant(NullType(), "awsathena")),
        ],
    )
    def test_null_value_of_unknown_map(self, map_):
        table = Table("t", MetaData(), Column("m", map_))
        assert executed_sql(insert(table).values(m=None)) == "INSERT INTO t (m) VALUES (null)"
