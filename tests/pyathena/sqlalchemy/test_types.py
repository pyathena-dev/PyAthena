import json
import warnings

import pytest
from sqlalchemy import column, exc, types

from pyathena.sqlalchemy.rest import AthenaRestDialect
from pyathena.sqlalchemy.types import (
    AthenaDate,
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
)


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
