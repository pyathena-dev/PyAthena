# Copyright 2025 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import warnings
from decimal import Decimal

import pytest
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    column,
    exc,
    insert,
    select,
)
from sqlalchemy.dialects import sqlite
from sqlalchemy.sql import operators, sqltypes

from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import STRUCT, AthenaStruct
from tests.pyathena.util import executed_sql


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

    @pytest.mark.parametrize("type_", [AthenaStruct, STRUCT])
    def test_dialect_impl_keeps_fields(self, type_):
        struct = type_(("n", Integer), "label")
        assert list(struct.dialect_impl(AthenaDialect()).fields) == ["n", "label"]

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            # The fields follow the declared order, not the order of the dict.
            ({"label": "x'y", "n": 1}, "ROW(1, 'x''y')"),
            ((1, None), "ROW(1, {null})"),
        ],
    )
    @pytest.mark.parametrize("bound", [True, False])
    def test_value(self, value, expected, bound):
        struct = AthenaStruct(("n", Integer), ("label", String))
        statement = select(column("s", struct)).where(column("s", struct) == value)
        sql = (
            executed_sql(statement)
            if bound
            else str(
                statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
            )
        )
        row = expected.format(null="null" if bound else "NULL")
        assert sql == f"SELECT s \nWHERE s = CAST({row} AS ROW(n INTEGER, label VARCHAR))"

    def test_compared_decimal_takes_declared_scale(self):
        struct = AthenaStruct(("n", Numeric(5, 2)), ("tag", String))
        statement = select(column("s", struct)).where(
            column("s", struct) == (Decimal("1.234"), "x")
        )
        assert executed_sql(statement) == (
            "SELECT s \nWHERE s = "
            "CAST(ROW(DECIMAL '1.234', 'x') AS ROW(n DECIMAL(5, 2), tag VARCHAR))"
        )

    def test_value_fields_must_match(self):
        struct = AthenaStruct(("n", Integer), ("label", String))
        with pytest.raises(exc.StatementError, match="ROW value fields must match"):
            executed_sql(select(column("s", struct)).where(column("s", struct) == {"n": 1}))

    def test_copy_keeps_variant(self):
        struct = AthenaStruct(("a", Integer)).with_variant(String(), "sqlite").evaluates_none()
        assert isinstance(struct.dialect_impl(sqlite.dialect()), String)

    def test_positional_value_of_struct_without_fields(self):
        table = Table("t", MetaData(), Column("s", AthenaStruct()))
        assert executed_sql(insert(table).values(s=(1, (2, "x")))) == (
            "INSERT INTO t (s) VALUES ((1, (2, 'x')))"
        )

    @pytest.mark.parametrize(
        "struct",
        [
            AthenaStruct(),
            AthenaStruct(("a", sqltypes.NullType())),
            AthenaStruct(("r", AthenaStruct())),
        ],
    )
    def test_null_value_of_unknown_struct(self, struct):
        table = Table("t", MetaData(), Column("s", struct))
        assert executed_sql(insert(table).values(s=None)) == "INSERT INTO t (s) VALUES (null)"
