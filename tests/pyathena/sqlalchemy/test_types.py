import json

import numpy as np
import pytest
from sqlalchemy import exc, literal, select, types

from pyathena.sqlalchemy.rest import AthenaRestDialect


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


def _literal_sql(expression, compile_kwargs):
    statement = select(expression)
    return str(statement.compile(dialect=AthenaRestDialect(), compile_kwargs=compile_kwargs))


@pytest.mark.parametrize(
    "type_", [types.Numeric(10, 2), types.DECIMAL(10, 2), types.Float(), types.Double()]
)
@pytest.mark.parametrize("value", ["1 OR 1=1", np.int64(7)], ids=["string", "numpy_int64"])
@pytest.mark.parametrize(
    ("literal_execute", "compile_kwargs"),
    [(False, {"literal_binds": True}), (True, {"render_postcompile": True})],
)
def test_non_numeric_literal_raises(type_, value, literal_execute, compile_kwargs):
    # SQLAlchemy's own literal processor checks that decimal.Decimal() reads the
    # value as a number.
    expression = literal(value, type_, literal_execute=literal_execute)
    with pytest.raises(exc.CompileError):
        _literal_sql(expression, compile_kwargs)
