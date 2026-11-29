import json
from decimal import Decimal

import numpy as np
import pytest
from sqlalchemy import cast, column, literal, select, types

from pyathena.sqlalchemy.rest import AthenaRestDialect
from pyathena.sqlalchemy.types import AthenaArray


class _JSONText(types.TypeDecorator):
    impl = types.JSON
    cache_ok = True


class TestAthenaJSON:
    @staticmethod
    def _process(type_, value, coltype, dialect=None):
        dialect = dialect or AthenaRestDialect()
        processor = type_.dialect_impl(dialect).result_processor(dialect, coltype)
        return processor(value) if processor else value

    @pytest.mark.parametrize("type_", [types.JSON(), _JSONText()])
    @pytest.mark.parametrize(
        "value",
        [{"a": 1}, [1, 2, 3], '{"a": 1}', "text", 1, True, None],
    )
    def test_keeps_converted_json_results(self, type_, value):
        assert self._process(type_, value, "json") == value

    @pytest.mark.parametrize("type_", [types.JSON(), _JSONText()])
    @pytest.mark.parametrize(
        ("value", "expected"),
        [('{"a": 1}', {"a": 1}), ("[1, 2, 3]", [1, 2, 3]), ('"text"', "text"), (None, None)],
    )
    def test_decodes_json_text_of_other_types(self, type_, value, expected):
        assert self._process(type_, value, "varchar") == expected

    def test_decodes_json_text_with_dialect_deserializer(self):
        dialect = AthenaRestDialect(json_deserializer=lambda v: ("custom", json.loads(v)))
        assert self._process(types.JSON(), '{"a": 1}', "varchar", dialect) == (
            "custom",
            {"a": 1},
        )
        assert self._process(types.JSON(), {"a": 1}, "json", dialect) == {"a": 1}


class TestAthenaFloat:
    @staticmethod
    def _literal_sql(expression):
        statement = select(expression)
        return str(
            statement.compile(dialect=AthenaRestDialect(), compile_kwargs={"literal_binds": True})
        )

    @pytest.mark.parametrize("type_", [types.Float(), types.Double(), types.REAL()])
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (0.1234567, "0.1234567"),
            (1e-20, "1e-20"),
            (float("nan"), "nan()"),
            (float("inf"), "infinity()"),
            (float("-inf"), "-infinity()"),
            (np.float64(0.1), "0.1"),
            (np.float32("nan"), "nan()"),
            (Decimal("Infinity"), "infinity()"),
            (Decimal("1.50"), "1.50"),
            (Decimal("1E+400"), "1E+400"),
            (Decimal("sNaN"), "nan()"),
            (1, "1"),
            pytest.param(10**400, str(10**400), id="large-int"),
        ],
    )
    def test_literal(self, type_, value, expected):
        assert self._literal_sql(literal(value, type_)) == f"SELECT {expected} AS anon_1"

    def test_array_element_literal(self):
        compiled = self._literal_sql(
            literal([float("nan"), float("-inf"), 1e-20], AthenaArray(types.Float))
        )
        assert "CAST(ARRAY[nan(), -infinity(), 1e-20] AS ARRAY(REAL))" in compiled

    def test_asdecimal_result(self):
        dialect = AthenaRestDialect()
        processor = (
            types.Float(asdecimal=True).dialect_impl(dialect).result_processor(dialect, None)
        )
        result = processor(1.5)
        assert isinstance(result, Decimal)
        assert result == Decimal("1.5")


class _DoubleDescriptor(types.TypeDecorator):
    impl = types.Float
    cache_ok = True

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(types.Double())


class TestAthenaDouble:
    def test_type_descriptor_keeps_double(self):
        statement = select(cast(column("x"), _DoubleDescriptor()))
        assert str(statement.compile(dialect=AthenaRestDialect())) == (
            "SELECT CAST(x AS DOUBLE) AS x"
        )
