import json
import warnings
from decimal import Decimal

import numpy as np
import pytest
from sqlalchemy import cast, column, exc, literal, select, types

from pyathena.sqlalchemy.rest import AthenaRestDialect
from pyathena.sqlalchemy.types import (
    AthenaArray,
    AthenaDate,
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
)


class _JSONText(types.TypeDecorator):
    impl = types.JSON
    cache_ok = True


def _process_result(type_, value, coltype, dialect=None):
    dialect = dialect or AthenaRestDialect()
    processor = type_.dialect_impl(dialect).result_processor(dialect, coltype)
    return processor(value) if processor else value


class TestAthenaJSON:
    @pytest.mark.parametrize("type_", [types.JSON(), _JSONText()])
    @pytest.mark.parametrize(
        "value",
        [{"a": 1}, [1, 2, 3], '{"a": 1}', "text", 1, True, None],
    )
    def test_keeps_converted_json_results(self, type_, value):
        assert _process_result(type_, value, "json") == value

    @pytest.mark.parametrize("type_", [types.JSON(), _JSONText()])
    @pytest.mark.parametrize(
        ("value", "expected"),
        [('{"a": 1}', {"a": 1}), ("[1, 2, 3]", [1, 2, 3]), ('"text"', "text"), (None, None)],
    )
    def test_decodes_json_text_of_other_types(self, type_, value, expected):
        assert _process_result(type_, value, "varchar") == expected

    def test_decodes_json_text_with_dialect_deserializer(self):
        dialect = AthenaRestDialect(json_deserializer=lambda v: ("custom", json.loads(v)))
        assert _process_result(types.JSON(), '{"a": 1}', "varchar", dialect) == (
            "custom",
            {"a": 1},
        )
        assert _process_result(types.JSON(), {"a": 1}, "json", dialect) == {"a": 1}


def _literal_sql(expression, compile_kwargs=None):
    statement = select(expression)
    return str(
        statement.compile(
            dialect=AthenaRestDialect(), compile_kwargs=compile_kwargs or {"literal_binds": True}
        )
    )


class _FloatDecimal(Decimal):
    def __float__(self):
        return 7.0


class _DisplayBytes(bytes):
    def hex(self, *args):
        return "zz'"


class TestAthenaBinary:
    @pytest.mark.parametrize("type_", [types.LargeBinary(), types.VARBINARY()])
    def test_literal(self, type_):
        # The bytes are read directly, not through hex() of a subclass.
        assert _literal_sql(literal(_DisplayBytes(b"\x00\xff"), type_)) == (
            "SELECT X'00ff' AS anon_1"
        )


class TestAthenaNumeric:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (Decimal("5.520"), "DECIMAL '5.520'"),
            (Decimal("1E+3"), "DECIMAL '1000'"),
            (Decimal("NaN"), "DECIMAL 'NaN'"),
            (float("nan"), "nan()"),
            (0.1, "0.1"),
            (5, "5"),
        ],
    )
    @pytest.mark.parametrize(
        ("literal_execute", "compile_kwargs"),
        [(False, {"literal_binds": True}), (True, {"render_postcompile": True})],
    )
    def test_literal(self, value, expected, literal_execute, compile_kwargs):
        expression = literal(value, types.Numeric(10, 2), literal_execute=literal_execute)
        assert _literal_sql(expression, compile_kwargs) == f"SELECT {expected} AS anon_1"

    @pytest.mark.parametrize(
        "type_",
        [types.DECIMAL(10, 2), types.NUMERIC(5), types.Numeric(10, 2, asdecimal=False)],
    )
    def test_adapted_type_literal(self, type_):
        assert _literal_sql(literal(Decimal("5.52"), type_)) == "SELECT DECIMAL '5.52' AS anon_1"

    @pytest.mark.parametrize(
        ("expression", "expected"),
        [
            (literal(Decimal("5.52")), "DECIMAL '5.52'"),
            (column("p", types.Integer) == Decimal("5.52"), "p = DECIMAL '5.52'"),
            (
                column("p", types.Numeric(10, 2)).in_([Decimal("1.5"), Decimal("2")]),
                "p IN (DECIMAL '1.5', DECIMAL '2')",
            ),
        ],
    )
    def test_inferred_type_literal(self, expression, expected):
        assert _literal_sql(expression) == f"SELECT {expected} AS anon_1"

    def test_array_element_literal(self):
        compiled = _literal_sql(
            literal([Decimal("0.12345678901234567890")], AthenaArray(types.Numeric(30, 20)))
        )
        assert "CAST(ARRAY[DECIMAL '0.12345678901234567890'] AS ARRAY(DECIMAL(30, 20)))" in (
            compiled
        )

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [(types.Numeric(10, 2), Decimal("1.5")), (types.Numeric(10, 2, asdecimal=False), 1.5)],
    )
    def test_result(self, type_, expected):
        result = _process_result(type_, Decimal("1.5"), "decimal")
        assert type(result) is type(expected)
        assert result == expected


@pytest.mark.parametrize("type_", [types.Numeric(10, 2), types.Float()])
def test_other_literal_values_render_as_sqlalchemy(type_):
    # A value that is neither a Decimal nor a real number takes SQLAlchemy's own
    # literal processor, which checks that the value is a number in 2.0.52 and
    # later.
    dialect = AthenaRestDialect()
    value = "1 OR 1=1"

    def outcome(processor):
        try:
            return processor(value)
        except Exception as e:
            return type(e)

    adapted = type_.dialect_impl(dialect).literal_processor(dialect)
    assert outcome(adapted) == outcome(type_.literal_processor(dialect))


class TestAthenaFloat:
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
            (_FloatDecimal("-Infinity"), "-infinity()"),
            (Decimal("1.50"), "1.50"),
            (Decimal("1E+400"), "1E+400"),
            (Decimal("sNaN"), "nan()"),
            (1, "1"),
            (np.int64(7), "7"),
            pytest.param(10**400, str(10**400), id="large-int"),
        ],
    )
    def test_literal(self, type_, value, expected):
        assert _literal_sql(literal(value, type_)) == f"SELECT {expected} AS anon_1"

    def test_array_element_literal(self):
        compiled = _literal_sql(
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


_IS_NULL = (lambda c, d: c.is_(None), "c IS NULL")
_EQUAL = (lambda c, d: c == d, "c = d")
_LESS = (lambda c, d: c < d, "c < d")
_SUBTRACT = (lambda c, d: c - d, "c - d")


@pytest.mark.parametrize(
    ("type_", "operation"),
    [
        *((AthenaTimestamp(), operation) for operation in (_IS_NULL, _EQUAL, _LESS, _SUBTRACT)),
        *((AthenaDate(), operation) for operation in (_IS_NULL, _EQUAL, _LESS, _SUBTRACT)),
        *((AthenaMap(types.String, types.Integer), operation) for operation in (_IS_NULL, _EQUAL)),
        *(
            (AthenaStruct(("x", types.Integer)), operation)
            for operation in (_IS_NULL, _EQUAL, _LESS)
        ),
    ],
)
def test_supported_operators_do_not_warn(type_, operation):
    # SQLAlchemy 2.1 warns when an expression uses an operator outside the
    # operator classes of its type.
    operate, expected = operation
    with warnings.catch_warnings():
        warnings.simplefilter("error", exc.SADeprecationWarning)
        expression = operate(column("c", type_), column("d", type_))
    assert str(expression.compile(dialect=AthenaRestDialect())) == expected
