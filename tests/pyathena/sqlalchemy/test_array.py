import json
import pickle
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace

import pytest
from sqlalchemy import (
    JSON,
    LABEL_STYLE_TABLENAME_PLUS_COL,
    Column,
    Integer,
    MetaData,
    String,
    Table,
    all_,
    any_,
    bindparam,
    cast,
    column,
    func,
    insert,
    literal,
    literal_column,
    select,
    text,
    types,
    update,
)
from sqlalchemy import exc as sa_exc
from sqlalchemy.orm import declarative_base

import pyathena
from pyathena.formatter import DefaultParameterFormatter
from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import (
    ARRAY,
    AthenaArray,
    AthenaDate,
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
)
from tests.pyathena.util import executed_sql, fetched_scalar, recording_engine


class Color(Enum):
    RED = "red"


class OffsetInteger(types.TypeDecorator):
    impl = Integer
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return value - 1 if value is not None else None

    def process_result_value(self, value, dialect):
        return value + 1 if value is not None else None


class YesNoBoolean(types.TypeDecorator):
    impl = types.Boolean
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return value == "Y" if isinstance(value, str) else value


class DelegatingInterval(types.TypeDecorator):
    impl = types.Interval
    cache_ok = True

    def bind_processor(self, dialect):
        return super().bind_processor(dialect)

    def result_processor(self, dialect, coltype):
        return super().result_processor(dialect, coltype)


class DecoratedTimestamp(types.TypeDecorator):
    impl = types.TIMESTAMP
    cache_ok = True

    def process_result_value(self, value, dialect):
        assert value is None or isinstance(value, datetime)
        return value


class JSONEncodedDict(types.TypeDecorator):
    impl = String
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return json.dumps(value)

    def process_result_value(self, value, dialect):
        return json.loads(value)


class TupleArray(types.TypeDecorator):
    impl = AthenaArray(Integer)
    cache_ok = True

    def process_result_value(self, value, dialect):
        return tuple(value) if value is not None else None


class RawDouble(types.TypeDecorator):
    impl = types.Double(asdecimal=True, decimal_return_scale=2)
    cache_ok = True

    def result_processor(self, dialect, coltype):
        return lambda value: ("raw", type(self.impl).__name__, type(value), value)


class FreshImplementation(types.TypeDecorator):
    impl = types.String
    cache_ok = True

    def __init__(self, implementation):
        super().__init__()
        self.implementation = implementation
        self.loads = 0

    def load_dialect_impl(self, dialect):
        self.loads += 1
        return dialect.type_descriptor(self.implementation())


class PrefixString(types.TypeDecorator):
    impl = types.String
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return f"prefix:{value}"

    def bind_expression(self, bindvalue):
        return func.upper(bindvalue)


def _array_update_table(type_=None):
    return Table(
        "arrays",
        MetaData(),
        Column("id", Integer),
        Column("items", type_ or AthenaArray(Integer)),
    )


class TestAthenaArray:
    @pytest.mark.parametrize(
        ("signature", "expected"),
        [
            ("array<integer>", AthenaArray(types.INTEGER)),
            ("ARRAY(ARRAY(VARCHAR(32)))", AthenaArray(AthenaArray(types.VARCHAR(32)))),
            ("array<decimal(18,7)>", AthenaArray(types.DECIMAL(18, 7))),
            (
                "array<map<string,array<int>>>",
                AthenaArray(AthenaMap(String, AthenaArray(types.INTEGER))),
            ),
            (
                'array<struct<"a,b":decimal(10,2),`c:d`:varchar(17)>>',
                AthenaArray(
                    AthenaStruct(("a,b", types.DECIMAL(10, 2)), ("c:d", types.VARCHAR(17)))
                ),
            ),
        ],
    )
    def test_array_reflection_preserves_element_types(self, signature, expected):
        actual = AthenaDialect()._get_column_type(signature)
        assert isinstance(actual, types.ARRAY)
        assert actual._static_cache_key == expected._static_cache_key

    @pytest.mark.parametrize("dimensions", [0, -1, True, 1.5])
    def test_array_rejects_invalid_dimensions(self, dimensions):
        with pytest.raises(ValueError, match="positive integer"):
            AthenaArray(Integer, dimensions=dimensions)

    def test_array_rejects_ambiguous_dimensions(self):
        with pytest.raises(ValueError, match="either nested ARRAY types or dimensions"):
            AthenaArray(AthenaArray(Integer), dimensions=2)

    def test_array_cache_key_includes_nested_fields(self):
        first = AthenaArray(AthenaStruct(("x", Integer)))
        second = AthenaArray(AthenaStruct(("x", String)))
        assert first._static_cache_key != second._static_cache_key
        assert hash(first._static_cache_key)

    @pytest.mark.parametrize(
        ("item_type", "value"),
        [
            (types.Numeric(), Decimal("1.50")),
            (types.Numeric(scale=2), Decimal("1.50")),
            (AthenaStruct(("amount", types.Numeric())), {"amount": Decimal("1.50")}),
        ],
    )
    def test_array_decimal_bind_requires_precision(self, item_type, value):
        statement = select(literal([value], AthenaArray(item_type)))
        with pytest.raises(sa_exc.CompileError, match="explicit Numeric precision"):
            statement.compile(dialect=AthenaDialect())

    def test_explicit_array_decimal_cast_keeps_default_precision(self):
        value = literal([Decimal("1.50")], AthenaArray(types.Numeric(10, 2)))
        sql = str(cast(value, AthenaArray(types.Numeric())).compile(dialect=AthenaDialect()))
        assert sql == "CAST(CAST(%(param_1)s AS ARRAY(DECIMAL(10, 2))) AS ARRAY(DECIMAL))"

    @pytest.mark.parametrize(
        "signature",
        [
            "array<map<int>>",
            "array<struct<x>>",
            "array<decimal(nope,2)>",
            "array(row(integer, varchar))",
        ],
    )
    def test_array_reflection_warns_for_unrecognized_nested_type(self, signature):
        with pytest.warns(sa_exc.SAWarning, match="Did not recognize type"):
            type_ = AthenaDialect()._get_column_type(signature)
        assert isinstance(type_, types.NullType)


@pytest.mark.parametrize(
    "type_",
    [AthenaArray(Integer), AthenaMap(String, Integer), AthenaStruct(("a", Integer))],
)
@pytest.mark.parametrize(
    ("negate", "expected"),
    [(False, "c IN (NULL) AND (1 != 1)"), (True, "(c NOT IN (NULL) OR (1 = 1))")],
)
@pytest.mark.xfail(
    reason="SQLAlchemy renders a bind expression around the empty-set expression of an empty IN",
    strict=True,
)
def test_empty_in(type_, negate, expected):
    value = column("c", type_)
    condition = value.not_in([]) if negate else value.in_([])
    assert executed_sql(select(column("x")).where(condition)) == f"SELECT x \nWHERE {expected}"


@pytest.mark.parametrize(
    ("type_", "values", "expected"),
    [
        (
            AthenaArray(types.Numeric(5, 2)),
            [[Decimal("1.234")]],
            "c IN (CAST(ARRAY[DECIMAL '1.234'] AS ARRAY(DECIMAL(5, 2))))",
        ),
        (
            AthenaMap(String, Integer),
            [{"k": 1}, {}],
            "c IN (CAST(MAP(ARRAY['k'], ARRAY[1]) AS MAP(VARCHAR, INTEGER)), "
            "CAST(MAP(ARRAY[], ARRAY[]) AS MAP(VARCHAR, INTEGER)))",
        ),
        (AthenaStruct(("a", Integer)), [(1,)], "c IN (CAST(ROW(1) AS ROW(a INTEGER)))"),
    ],
)
@pytest.mark.parametrize("bound", [True, False])
def test_in_casts_each_value(type_, values, expected, bound):
    statement = select(column("x")).where(column("c", type_).in_(values))
    sql = (
        executed_sql(statement)
        if bound
        else str(statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True}))
    )
    assert sql == f"SELECT x \nWHERE {expected}"


@pytest.mark.parametrize("bound", [True, False])
def test_null_value_is_typed(bound):
    statement = select(literal(None, AthenaArray(Integer)))
    sql = (
        executed_sql(statement)
        if bound
        else str(statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True}))
    )
    assert "transform(CAST(null AS ARRAY(INTEGER))" in sql.replace("NULL", "null")


@pytest.mark.xfail(
    reason="SQLAlchemy splits a literal-execute IN value at ', ' to apply a bind expression",
    strict=True,
)
def test_literal_execute_in():
    parameter = bindparam("values", expanding=True, literal_execute=True)
    statement = select(column("x")).where(column("c", AthenaArray(Integer)).in_(parameter))
    assert executed_sql(statement, {"values": [[1, 2]]}) == (
        "SELECT x \nWHERE c IN (CAST(ARRAY[1, 2] AS ARRAY(INTEGER)))"
    )


def test_in_resolves_decorators_once():
    class Counted(types.TypeDecorator):
        impl = Integer
        cache_ok = True
        loads = 0

        def load_dialect_impl(self, dialect):
            type(self).loads += 1
            return Integer()

    value = column("c", AthenaMap(String, Counted()))
    statement = select(column("x")).where(value.in_([{"k": 1}]))
    engine, calls = recording_engine()
    with engine.connect() as conn:
        conn.execute(statement)
        loads = Counted.loads
        for _ in range(5):
            conn.execute(statement)
    assert len(calls) == 6
    assert Counted.loads == loads


@pytest.mark.parametrize(
    ("declared", "variant", "value", "expected"),
    [
        (
            AthenaArray(String()),
            AthenaArray(String().with_variant(Integer(), "awsathena")),
            [1],
            "ARRAY(INTEGER)",
        ),
        (
            AthenaMap(String(), String()),
            AthenaMap(String().with_variant(Integer(), "awsathena"), String()),
            {1: "a"},
            "MAP(INTEGER, VARCHAR)",
        ),
        (
            AthenaMap(String(), String()),
            AthenaMap(String(), String().with_variant(Integer(), "awsathena")),
            {"a": 1},
            "MAP(VARCHAR, INTEGER)",
        ),
        (
            AthenaStruct(("x", String())),
            AthenaStruct(("x", String().with_variant(Integer(), "awsathena"))),
            (1,),
            "ROW(x INTEGER)",
        ),
        (
            AthenaStruct(("x", AthenaMap(String(), String()))),
            AthenaStruct(("x", AthenaMap(String(), String().with_variant(Integer(), "awsathena")))),
            ({"a": 1},),
            "ROW(x MAP(VARCHAR, INTEGER))",
        ),
        (
            AthenaMap(String(), types.ARRAY(String())),
            AthenaMap(String(), types.ARRAY(String().with_variant(Integer(), "awsathena"))),
            {"a": [1]},
            "MAP(VARCHAR, ARRAY(INTEGER))",
        ),
        (
            AthenaMap(String(), String().with_variant(types.ARRAY(String()), "awsathena")),
            AthenaMap(
                String(),
                String().with_variant(
                    types.ARRAY(String().with_variant(Integer(), "awsathena")), "awsathena"
                ),
            ),
            {"a": [1]},
            "MAP(VARCHAR, ARRAY(INTEGER))",
        ),
    ],
    ids=[
        "array-item",
        "map-key",
        "map-value",
        "row-field",
        "nested-map-value",
        "nested-array-item",
        "variant-array-item",
    ],
)
def test_element_variant_is_not_served_from_compiled_cache(declared, variant, value, expected):
    engine, calls = recording_engine()
    with engine.connect() as conn:
        conn.execute(select(literal(value, declared)))
        conn.execute(select(literal(value, variant)))
    assert f"AS {expected})" in calls[-1][1]


class UncacheableString(types.TypeDecorator):
    impl = String
    cache_ok = False


def test_element_variant_of_another_dialect_is_not_part_of_cache_key():
    pickler = SimpleNamespace(dumps=pickle.dumps, loads=pickle.loads)
    row_type = AthenaStruct(
        ("s", String().with_variant(types.PickleType(pickler=pickler), "sqlite"))
    )
    assert executed_sql(select(literal(("ok",), row_type))) == (
        "SELECT CAST(ROW('ok') AS ROW(s VARCHAR)) AS anon_1"
    )


class PrefixedMap(AthenaMap):
    def __init__(self, prefix, key_type=None, value_type=None):
        super().__init__(key_type, value_type)
        self.prefix = prefix

    def bind_processor(self, dialect):
        process = super().bind_processor(dialect)
        return lambda value: process({key: f"{self.prefix}{item}" for key, item in value.items()})


def test_uncacheable_elements_of_different_types_are_not_served_from_compiled_cache():
    engine, calls = recording_engine()
    with engine.connect() as conn:
        conn.execute(select(literal(["a"], AthenaArray(UncacheableString()))))
        conn.execute(select(literal({"k": "v"}, AthenaMap(String, UncacheableString()))))
    assert calls[-1][1] == "SELECT CAST(%(param_1)s AS MAP(VARCHAR, VARCHAR)) AS anon_1"


class PrefixedString(UncacheableString):
    cache_ok = False

    def __init__(self, prefix):
        super().__init__()
        self.prefix = prefix

    def process_bind_param(self, value, dialect):
        return self.prefix + value


@pytest.mark.parametrize(
    ("make_type", "value", "expected"),
    [
        (
            lambda element: AthenaStruct(("x", String().with_variant(element, "awsathena"))),
            ("v",),
            "ROW('second:v')",
        ),
        (lambda element: AthenaStruct(("x", element)), ("v",), "ROW('second:v')"),
        (
            lambda element: AthenaStruct(("y", AthenaStruct(("x", element)))),
            (("v",),),
            "ROW(ROW('second:v'))",
        ),
        (lambda element: AthenaArray(element), ["v"], "ARRAY['second:v']"),
        (
            lambda element: AthenaMap(element, String),
            {"v": "k"},
            "MAP(ARRAY['second:v'], ARRAY['k'])",
        ),
        (
            lambda element: AthenaMap(String, element),
            {"k": "v"},
            "MAP(ARRAY['k'], ARRAY['second:v'])",
        ),
        (
            lambda element: AthenaStruct(("x", types.ARRAY(element))),
            (["v"],),
            "ROW(ARRAY['second:v'])",
        ),
    ],
    ids=[
        "row-field-variant",
        "row-field",
        "nested-row-field",
        "array-item",
        "map-key",
        "map-value",
        "row-field-array-item",
    ],
)
def test_different_uncacheable_elements_do_not_share_compiled_statement(make_type, value, expected):
    engine, calls = recording_engine()
    with engine.connect() as conn:
        for prefix in ("first:", "second:"):
            conn.execute(select(literal(value, make_type(PrefixedString(prefix)))))
    (_, operation, parameters) = calls[-1]
    assert expected in DefaultParameterFormatter().format(operation, parameters)


@pytest.mark.parametrize(
    ("make_statement"),
    [
        lambda element: select(
            literal(("v",), AthenaStruct(("x", String().with_variant(element, "awsathena"))))
        ),
        lambda element: select(literal(("v",), AthenaStruct(("x", element)))),
        lambda element: select(
            literal((("v",),), AthenaStruct(("y", AthenaStruct(("x", element)))))
        ),
        lambda element: select(literal((["v"],), AthenaStruct(("x", types.ARRAY(element))))),
        lambda element: select(literal(["v"], AthenaArray(element))),
        lambda element: select(column("c", AthenaArray(element, dimensions=2))[1]),
        lambda element: select(
            literal(["v"], AthenaArray(element.with_variant(String(), "awsathena")))
        ),
        lambda element: select(
            literal(
                ("v",),
                AthenaStruct(
                    ("x", types.ARRAY(UncacheableString()).with_variant(String(), "awsathena"))
                ),
            )
        ),
    ],
    ids=[
        "row-field-variant",
        "row-field",
        "nested-row-field",
        "row-field-array-item",
        "array-item",
        "array-index",
        "array-item-with-athena-variant",
        "row-field-array-with-athena-variant",
    ],
)
def test_same_uncacheable_element_shares_compiled_statement(make_statement):
    element = UncacheableString()
    engine, _ = recording_engine()
    with engine.connect() as conn:
        conn.execute(make_statement(element))
        result = conn.execute(make_statement(element))
    assert result.context.cache_hit == AthenaDialect.CACHE_HIT


def test_map_subclass_arguments_are_part_of_cache_key():
    engine, calls = recording_engine()
    with engine.connect() as conn:
        for prefix in ("first:", "second:"):
            conn.execute(select(literal({"k": "v"}, PrefixedMap(prefix, String, String))))
    (_, operation, parameters) = calls[-1]
    assert DefaultParameterFormatter().format(operation, parameters) == (
        "SELECT CAST(MAP(ARRAY['k'], ARRAY['second:v']) AS MAP(VARCHAR, VARCHAR)) AS anon_1"
    )


@pytest.mark.parametrize(
    ("column_type", "value", "expected"),
    [
        (AthenaMap(String, types.Numeric()), None, "null"),
        (AthenaStruct(("n", types.Numeric()), ("tag", String)), None, "null"),
        (
            AthenaStruct(("x", AthenaMap(String, AthenaArray(types.Numeric())))),
            None,
            "null",
        ),
        (
            AthenaStruct(("n", types.Numeric()), ("tag", String)),
            (Decimal("1.5"), "x"),
            "ROW(DECIMAL '1.5', 'x')",
        ),
        (
            AthenaMap(String, types.Numeric()),
            {"a": Decimal("1.5")},
            "MAP(ARRAY['a'], ARRAY[DECIMAL '1.5'])",
        ),
    ],
    ids=["map-null", "row-null", "nested-null", "row-tuple", "map-dict"],
)
@pytest.mark.parametrize("bound", [True, False])
def test_imprecise_decimal_map_and_row_values_are_not_cast(column_type, value, expected, bound):
    statement = insert(Table("t", MetaData(), Column("c", column_type))).values(c=value)
    sql = (
        executed_sql(statement)
        if bound
        else str(statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True}))
    )
    assert sql.replace("NULL", "null") == f"INSERT INTO t (c) VALUES ({expected})"


def test_imprecise_decimal_map_value_is_not_rounded_after_null():
    table = Table("t", MetaData(), Column("c", AthenaMap(String, types.Numeric())))
    engine, calls = recording_engine()
    with engine.connect() as conn:
        conn.execute(insert(table).values(c=None))
        conn.execute(insert(table).values(c={"a": Decimal("1.5")}))
    (_, operation, parameters) = calls[-1]
    assert DefaultParameterFormatter().format(operation, parameters) == (
        "INSERT INTO t (c) VALUES (MAP(ARRAY['a'], ARRAY[DECIMAL '1.5']))"
    )


@pytest.mark.parametrize(
    ("comparison", "parameters", "expected"),
    [
        (
            any_(column("items", AthenaArray(OffsetInteger()))) == bindparam("v"),
            {"v": 3},
            "2 = _pyathena_element_0",
        ),
        (
            any_(column("items", AthenaArray(YesNoBoolean()))) == bindparam("v"),
            {"v": "Y"},
            "True = _pyathena_element_0",
        ),
        (
            any_(column("items", AthenaArray(OffsetInteger())))
            == bindparam("v", type_=types.Boolean()),
            {"v": 3},
            "2 = _pyathena_element_0",
        ),
        (
            any_(column("items", AthenaArray(OffsetInteger()))).between(
                bindparam("low"), bindparam("high")
            ),
            {"low": 3, "high": 5},
            "_pyathena_element_0 BETWEEN 2 AND 4",
        ),
        (
            any_(column("items", AthenaArray(Integer, dimensions=2))).between([1, 2], [3, 4]),
            None,
            "_pyathena_element_0 BETWEEN CAST(ARRAY[1, 2] AS ARRAY(INTEGER)) "
            "AND CAST(ARRAY[3, 4] AS ARRAY(INTEGER))",
        ),
        (
            any_(
                column("items", Integer().with_variant(AthenaArray(Integer), "awsathena"))
            ).between(1, 3),
            None,
            "_pyathena_element_0 BETWEEN 1 AND 3",
        ),
        (
            any_(column("items", AthenaArray(OffsetInteger()))).between(bindparam("v", 3), 3),
            None,
            "_pyathena_element_0 BETWEEN 3 AND 2",
        ),
        (
            bindparam("v") == any_(column("items", AthenaArray(OffsetInteger()))),
            {"v": 3},
            "3 = _pyathena_element_0",
        ),
        (
            any_(column("items", AthenaArray(OffsetInteger()))) == literal(3, Integer()),
            None,
            "3 = _pyathena_element_0",
        ),
        (
            func.json_array_contains(
                any_(column("items", AthenaArray(JSON))), literal(True)
            ).as_comparison(2, 1),
            None,
            "json_array_contains(_pyathena_element_0, True)",
        ),
    ],
    ids=[
        "untyped_comparison",
        "decorated_boolean_element",
        "explicit_boolean",
        "untyped_between",
        "two_dimensional_between",
        "variant_between",
        "value_keeps_its_type",
        "bind_written_first",
        "explicit_type",
        "function_argument",
    ],
)
def test_quantified_comparison_bind_types(comparison, parameters, expected):
    # A bind parameter compared with an element gets the element type when
    # SQLAlchemy typed it for the quantifier; one with its own type keeps it.
    assert executed_sql(select(comparison), parameters) == (
        f"SELECT any_match((items), _pyathena_element_0 -> {expected}) AS anon_1"
    )


def test_quantified_between_moved_bounds_compile_again():
    items = column("items", AthenaArray(OffsetInteger()))
    moved = select(any_(items).between(func.abs(column("x", Integer)), bindparam("high")))
    expected = (
        "SELECT zip_with(ARRAY[ROW(abs(x), 4)], ARRAY[(items)], "
        "(_pyathena_element_1, _pyathena_element_2) -> any_match(_pyathena_element_2, "
        "_pyathena_element_0 -> _pyathena_element_0 BETWEEN "
        "_pyathena_element_1[1] AND _pyathena_element_1[2]))[1] AS anon_1"
    )
    # Compiling leaves the caller's bounds as they were, including their types.
    original = str(moved.params(high=True).compile(compile_kwargs={"literal_binds": True}))
    assert executed_sql(moved, {"high": 5}) == expected
    assert executed_sql(moved, {"high": 5}) == expected
    assert str(moved.params(high=True).compile(compile_kwargs={"literal_binds": True})) == original


def test_in_requires_numeric_precision():
    statement = select(column("x")).where(column("c", AthenaArray(types.Numeric())).in_([[1]]))
    with pytest.raises(sa_exc.CompileError, match="require explicit Numeric precision"):
        executed_sql(statement)


class TestAthenaArrayComparator:
    @staticmethod
    def _compile_sql(expression):
        return str(
            expression.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
        )

    @pytest.mark.parametrize("array_type", [AthenaArray(Integer), types.ARRAY(Integer)])
    @pytest.mark.parametrize("index", [-2, 0, 1, 100])
    def test_array_index(self, array_type, index):
        value = column("items", array_type)
        assert (
            self._compile_sql(value[index]) == f"element_at(items, NULLIF(greatest({index}, 0), 0))"
        )
        assert isinstance(value[index].type, Integer)

    def test_array_dimensions_and_zero_indexes(self):
        value = column(
            "items", AthenaArray(Integer, dimensions=3, zero_indexes=True, as_tuple=True)
        )
        assert value[0].type.dimensions == 2
        assert value[0][0].type.dimensions == 1
        assert isinstance(value[0][0][0].type, Integer)
        assert value[0].type.as_tuple
        assert value[0].type.zero_indexes
        assert "NULLIF(greatest(1, 0), 0)" in self._compile_sql(value[0])
        assert "greatest(1, 1)" in self._compile_sql(value[:0])
        assert "least(1, cardinality(items))" in self._compile_sql(value[:0])
        assert "cardinality(items)" in self._compile_sql(value[0:])
        nested = column("nested", AthenaArray(AthenaArray(String)))
        assert isinstance(nested[1].type, AthenaArray)
        assert isinstance(nested[1][1].type, String)

    @pytest.mark.parametrize(
        "bounds", [slice(None), slice(1, 2), slice(-2, 100), slice(3, 1), slice(1, 3, 1)]
    )
    def test_array_slice(self, bounds):
        value = column("items", AthenaArray(Integer))
        result = value[bounds]
        assert result.type is value.type
        sql = self._compile_sql(result)
        assert sql.startswith("slice(items, greatest(")
        assert "greatest(least(" in sql

    @pytest.mark.parametrize("step", [0, 2, -1, True, 1.0, bindparam("step", 1)])
    def test_array_slice_rejects_steps(self, step):
        with pytest.raises(sa_exc.CompileError, match="step"):
            self._compile_sql(column("items", AthenaArray(Integer))[1:3:step])

    def test_decorated_array_index_and_slice(self):
        items = column("items", TupleArray())
        assert self._compile_sql(items[1]) == "element_at(items, NULLIF(greatest(1, 0), 0))"
        assert isinstance(items[1].type, Integer)
        compiled = select(items[1:2]).compile(dialect=AthenaDialect())
        assert "transform(slice(items," in str(compiled)
        # The slice keeps the decorator's result processing.
        assert fetched_scalar(select(items[1:2]), '{"_pyathena_array":["1","2"]}') == (1, 2)


class TestArrayTypeInspector:
    @pytest.mark.parametrize(
        ("type_", "value", "expected"),
        [
            (TupleArray(), 2, "2"),
            (String().with_variant(TupleArray(), "awsathena"), 2, "2"),
            (Integer().with_variant(TupleArray(), "awsathena"), 2, "2"),
            (String().with_variant(AthenaArray(String), "awsathena"), "a", "'a'"),
        ],
    )
    def test_decorated_and_variant_array_quantifiers(self, type_, value, expected):
        items = column("items", type_)
        statement = select(any_(items) == value, all_(items) > value)
        sql = str(
            statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
        )
        assert f"any_match((items), _pyathena_element_0 -> {expected} = _pyathena_element_0)" in sql
        assert f"all_match((items), _pyathena_element_1 -> {expected} < _pyathena_element_1)" in sql

    @pytest.mark.parametrize(
        ("type_", "ddl", "dml"),
        [
            (types.ARRAY(Integer), "ARRAY<INT>", "ARRAY(INTEGER)"),
            (AthenaArray(), "ARRAY<STRING>", "ARRAY(VARCHAR)"),
            (ARRAY(String(12)), "ARRAY<STRING>", "ARRAY(VARCHAR)"),
            (types.ARRAY(String, dimensions=2), "ARRAY<ARRAY<STRING>>", "ARRAY(ARRAY(VARCHAR))"),
            (AthenaArray(AthenaArray(Integer)), "ARRAY<ARRAY<INT>>", "ARRAY(ARRAY(INTEGER))"),
            (AthenaArray(types.Numeric(12, 3)), "ARRAY<DECIMAL(12, 3)>", "ARRAY(DECIMAL(12, 3))"),
            (AthenaArray(types.Float), "ARRAY<FLOAT>", "ARRAY(REAL)"),
            (AthenaArray(types.BINARY), "ARRAY<BINARY>", "ARRAY(VARBINARY)"),
        ],
    )
    def test_array_type_rendering(self, type_, ddl, dml):
        dialect = AthenaDialect()
        assert type_.compile(dialect=dialect) == ddl
        assert str(cast(literal(None), type_).compile(dialect=dialect)).endswith(f"AS {dml})")
        assert isinstance(type_.dialect_impl(dialect), types.ARRAY)

    @pytest.mark.parametrize("item_type", [types.Double, types.DOUBLE, types.DOUBLE_PRECISION])
    def test_array_double_precision_cast(self, item_type):
        sql = str(cast(literal(None), AthenaArray(item_type)).compile(dialect=AthenaDialect()))
        assert "AS ARRAY(DOUBLE)" in sql

    def test_untyped_array_preserves_json_scalar_types(self):
        dialect = AthenaDialect()
        untyped = AthenaArray(types.NullType())
        sql = str(select(Column("items", untyped)).compile(dialect=dialect))
        assert "json_format" not in sql
        assert untyped.result_processor(dialect, None)('[1,{"x":2},[3]]') == [1, {"x": 2}, [3]]
        with pytest.raises(sa_exc.CompileError, match="explicit element type"):
            select(literal([1], untyped)).compile(dialect=dialect)

    @pytest.mark.parametrize(
        "item_type",
        [
            AthenaMap(String, types.NullType()),
            AthenaStruct(("a", Integer), ("b", types.NullType())),
        ],
    )
    def test_unknown_nested_element_skips_the_json_projection(self, item_type):
        sql = str(select(Column("items", AthenaArray(item_type))).compile(dialect=AthenaDialect()))
        assert "json_format" not in sql

    def test_struct_element_without_fields_keeps_its_value(self):
        processor = AthenaArray(AthenaStruct()).result_processor(AthenaDialect(), None)
        assert processor('{"_pyathena_array": [{"a": "1"}]}') == [{"a": "1"}]

    def test_unknown_array_does_not_rewrite_ordering(self):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(types.NullType())))
        sql = str(select(table).order_by(text("lower(name)")).compile(dialect=AthenaDialect()))
        assert "ORDER BY lower(name)" in sql
        assert "anon_1" not in sql

    @pytest.mark.parametrize(
        ("item_type", "ddl", "dml"),
        [
            (AthenaDate(), "DATE", "DATE"),
            (AthenaTimestamp(), "TIMESTAMP", "TIMESTAMP(6)"),
            (AthenaTimestamp(precision=3), "TIMESTAMP", "TIMESTAMP(3)"),
        ],
    )
    def test_array_athena_temporal_element_type_compilation(self, item_type, ddl, dml):
        dialect = AthenaDialect()
        array = AthenaArray(item_type)
        assert dialect.type_compiler_instance.process(array) == f"ARRAY<{ddl}>"
        assert f"AS ARRAY({dml})" in str(select(literal([], array)).compile(dialect=dialect))


class TestArrayValueProcessor:
    @pytest.mark.parametrize(
        ("type_", "value", "expected"),
        [
            (AthenaArray(Integer), [1, None, 3], "ARRAY[1, NULL, 3]"),
            (
                AthenaArray(String),
                ["thr'ee", "réve🐍 illé", "a,b", "null"],
                "ARRAY['thr''ee', 'réve🐍 illé', 'a,b', 'null']",
            ),
            (
                AthenaArray(String, dimensions=2),
                [["one"], [], None],
                "ARRAY[ARRAY['one'], ARRAY[], NULL]",
            ),
            (AthenaArray(types.Date), [date(2025, 1, 2)], "ARRAY[DATE '2025-01-02']"),
            (AthenaArray(AthenaDate), [date(2025, 1, 2)], "ARRAY[DATE '2025-01-02']"),
            (
                AthenaArray(AthenaTimestamp),
                [datetime(2025, 1, 2, 3, 4, 5)],
                "ARRAY[TIMESTAMP '2025-01-02 03:04:05.000']",
            ),
            (
                AthenaArray(types.DateTime),
                [datetime(2025, 1, 2, 3, 4, 5, 123456)],
                "ARRAY[TIMESTAMP '2025-01-02 03:04:05.123456']",
            ),
            (AthenaArray(types.BINARY), [b"\x00\xff"], "ARRAY[X'00ff']"),
            (
                AthenaArray(types.Interval()),
                [timedelta(hours=1)],
                "ARRAY[INTERVAL '0 01:00:00.000' DAY TO SECOND]",
            ),
            (
                AthenaArray(types.Interval(native=False)),
                [timedelta(hours=1)],
                "ARRAY[TIMESTAMP '1970-01-01 01:00:00.000']",
            ),
            (AthenaArray(Integer), [], "ARRAY[]"),
            (AthenaArray(Integer), None, "NULL"),
        ],
    )
    def test_array_bound_and_literal_values(self, type_, value, expected):
        dialect = AthenaDialect()
        assert type_.literal_processor(dialect)(value) == expected
        bound = type_.bind_processor(dialect)(value)
        actual = DefaultParameterFormatter().format("SELECT %(value)s", {"value": bound})
        assert actual == "SELECT " + expected.replace("NULL", "null")

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            (AthenaArray(types.Date), "ARRAY[DATE '2025-01-02'' --']"),
            (AthenaArray(types.DateTime), "ARRAY[TIMESTAMP '2025-01-02'' --']"),
        ],
    )
    def test_array_literal_renders_temporal_string_elements(self, type_, expected):
        assert type_.literal_processor(AthenaDialect())(["2025-01-02' --"]) == expected

    def test_array_binary_binding_uses_native_literals(self):
        dialect = AthenaDialect(dbapi=pyathena)
        processor = AthenaArray(types.BINARY).bind_processor(dialect)
        assert (
            DefaultParameterFormatter().format("SELECT %(value)s", {"value": processor([b"\xff"])})
            == "SELECT ARRAY[X'ff']"
        )

    @pytest.mark.parametrize("value", [[[1]], "[1]", {"x": 1}])
    def test_array_binding_rejects_incorrect_shape(self, value):
        with pytest.raises(TypeError, match="ARRAY"):
            AthenaArray(Integer).bind_processor(AthenaDialect())(value)

    def test_array_textual_sql_preserves_native_fallback(self):
        value = "[[one, two], [a,b]]"
        assert (
            AthenaArray(String, dimensions=2).result_processor(AthenaDialect(), None)(value)
            == value
        )

    @pytest.mark.parametrize(
        ("type_", "encoded", "expected"),
        [
            (AthenaArray(Integer), '["1",null,"3"]', [1, None, 3]),
            (AthenaArray(String), '["001","null","a,b",""]', ["001", "null", "a,b", ""]),
            (
                AthenaArray(Integer, dimensions=2, as_tuple=True),
                '[["1"],[],null]',
                ((1,), (), None),
            ),
            (
                AthenaArray(types.Numeric(30, 20)),
                '["0.12345678901234567890"]',
                [Decimal("0.12345678901234567890")],
            ),
            (AthenaArray(types.Double()), '["0.1"]', [0.1]),
            (
                AthenaArray(types.Float(asdecimal=True)),
                '["0.123456789012345"]',
                [Decimal("0.1234567890")],
            ),
            (
                AthenaArray(types.Double(asdecimal=True, decimal_return_scale=2)),
                '["2.675"]',
                [Decimal("2.67")],
            ),
            (AthenaArray(types.Date), '["2025-01-02"]', [date(2025, 1, 2)]),
            (AthenaArray(AthenaDate), '["2025-01-02"]', [date(2025, 1, 2)]),
            (
                AthenaArray(AthenaTimestamp),
                '["2025-01-02 03:04:05"]',
                [datetime(2025, 1, 2, 3, 4, 5)],
            ),
            (
                AthenaArray(types.DateTime),
                '["2025-01-02 03:04:05.1","2025-01-02 03:04:05.123456789","2025-01-02T03:04:05"]',
                [
                    datetime(2025, 1, 2, 3, 4, 5, 100000),
                    datetime(2025, 1, 2, 3, 4, 5, 123456),
                    datetime(2025, 1, 2, 3, 4, 5),
                ],
            ),
            (AthenaArray(types.BINARY), '["00FF",""]', [b"\x00\xff", b""]),
            (
                AthenaArray(types.Interval()),
                '["-0 00:00:00.001",null]',
                [-timedelta(milliseconds=1), None],
            ),
            (AthenaArray(types.JSON), '[{"fraction":0.1}]', [{"fraction": 0.1}]),
            (
                AthenaArray(AthenaMap(Integer, String)),
                '[[["1","001"],["2",null]]]',
                [{1: "001", 2: None}],
            ),
            (
                AthenaArray(AthenaStruct(("name", String), ("n", Integer))),
                '[{"name":"001","n":"2"},null]',
                [{"name": "001", "n": 2}, None],
            ),
        ],
    )
    def test_array_result_conversion(self, type_, encoded, expected):
        processor = type_.result_processor(AthenaDialect(), None)
        assert processor(encoded) == expected
        assert processor(json.loads(encoded)) == expected
        assert processor(json.dumps({"_pyathena_array": json.loads(encoded)})) == expected
        assert processor('{"_pyathena_array":null}') is None
        assert processor(None) is None

    @pytest.mark.parametrize(
        ("item_type", "implementation"),
        [
            (RawDouble(), "AthenaDouble"),
            (OffsetInteger().with_variant(RawDouble(), "awsathena"), "Double"),
        ],
    )
    def test_float_decorator_elements_receive_floats(self, item_type, implementation):
        processor = AthenaArray(item_type).result_processor(AthenaDialect(), None)
        assert processor('["1.375",null]') == [
            ("raw", implementation, float, 1.375),
            ("raw", implementation, type(None), None),
        ]

    @pytest.mark.parametrize(
        ("implementation", "expected"),
        [(types.Double, [1.0, 2.0, 3.0]), (types.Integer, [1, 2, 3])],
    )
    def test_decorator_implementation_loaded_once(self, implementation, expected):
        decorator = FreshImplementation(implementation)
        processor = AthenaArray(decorator).result_processor(AthenaDialect(), None)
        assert processor('["1"]') == expected[:1]
        loads = decorator.loads
        assert processor('["1","2","3"]') == expected
        assert 0 < loads == decorator.loads

    def test_array_custom_element_processors(self):
        dialect = AthenaDialect()
        enum = AthenaArray(types.Enum(Color))
        assert enum.result_processor(dialect, None)('["RED"]') == [Color.RED]
        decorated = AthenaArray(OffsetInteger())
        assert decorated.result_processor(dialect, None)('["4"]') == [5]
        sql = str(select(literal([5], decorated)).compile(dialect=dialect))
        assert "ARRAY(INTEGER)" in sql

    @pytest.mark.parametrize(
        ("item_type", "value"),
        [
            (DecoratedTimestamp(), datetime(2025, 1, 2, 3, 4, 5)),
            (JSONEncodedDict(), {"x": 1}),
            (OffsetInteger().with_variant(String(), "awsathena"), "unchanged"),
        ],
    )
    def test_decorator_bind_literal_and_result_paths(self, item_type, value):
        dialect = AthenaDialect()
        array = AthenaArray(item_type)
        bind = array.bind_processor(dialect)([value])
        rendered = DefaultParameterFormatter().format("SELECT %(value)s", {"value": bind})
        assert "ARRAY[" in rendered
        literal_sql = array.literal_processor(dialect)([value])
        assert "ARRAY[" in literal_sql
        select(literal([value], array)).compile(dialect=dialect)
        encoded = (
            value.isoformat(" ")
            if isinstance(value, datetime)
            else (json.dumps(value) if isinstance(value, dict) else value)
        )
        assert array.result_processor(dialect, None)(json.dumps([encoded])) == [value]

    @pytest.mark.parametrize(
        ("item_type", "value", "encoded", "sql", "projection"),
        [
            (
                String().with_variant(Integer(), "awsathena"),
                1,
                "1",
                "ARRAY[1]",
                "CAST(CAST(_pyathena_array_0 AS VARCHAR) AS JSON)",
            ),
            (
                String().with_variant(AthenaMap(String, Integer), "awsathena"),
                {"a": 1},
                {"a": "1"},
                "ARRAY[MAP(ARRAY['a'], ARRAY[1])]",
                "map_entries(_pyathena_array_0)",
            ),
        ],
    )
    def test_element_variant_bind_literal_and_result_paths(
        self, item_type, value, encoded, sql, projection
    ):
        dialect = AthenaDialect()
        array = AthenaArray(item_type)
        bind = array.bind_processor(dialect)([value])
        rendered = DefaultParameterFormatter().format("SELECT %(value)s", {"value": bind})
        assert rendered == f"SELECT {sql}"
        assert array.literal_processor(dialect)([value]) == sql
        assert array.result_processor(dialect, None)(json.dumps([encoded])) == [value]
        assert projection in str(select(column("items", array)).compile(dialect=dialect))

    def test_decorator_processors_use_native_interval(self):
        dialect = AthenaDialect()
        array = AthenaArray(DelegatingInterval())
        bind = array.bind_processor(dialect)([timedelta(minutes=2)])
        assert DefaultParameterFormatter().format("SELECT %(v)s", {"v": bind}) == (
            "SELECT ARRAY[INTERVAL '0 00:02:00.000' DAY TO SECOND]"
        )
        assert array.result_processor(dialect, None)('["0 00:02:00.000"]') == [timedelta(minutes=2)]

    def test_unhashable_decorator_elements(self):
        class UnhashableInteger(types.TypeDecorator):
            impl = Integer
            cache_ok = True
            __hash__ = None  # type: ignore[assignment]

        dialect = AthenaDialect()
        array = AthenaArray(UnhashableInteger())
        bind = array.bind_processor(dialect)([1])
        assert DefaultParameterFormatter().format("SELECT %(v)s", {"v": bind}) == "SELECT ARRAY[1]"
        assert array.literal_processor(dialect)([1]) == "ARRAY[1]"
        assert array.result_processor(dialect, None)('["1"]') == [1]

    def test_array_pickle_type_uses_overridden_processors(self):
        dialect = AthenaDialect(dbapi=SimpleNamespace(Binary=bytes, paramstyle="pyformat"))
        array = AthenaArray(types.PickleType())
        bound = array.bind_processor(dialect)([5])
        assert pickle.loads(bound.values[0]) == 5
        assert array.result_processor(dialect, None)(json.dumps([bound.values[0].hex()])) == [5]


class TestArrayJSONProjection:
    def test_array_result_projection_does_not_change_subquery_type(self):
        table = Table("array_values", MetaData(), Column("items", AthenaArray(Integer)))
        subquery = select(table.c["items"]).subquery()
        compiled = str(select(subquery.c["items"]).compile(dialect=AthenaDialect()))
        assert compiled.count("json_format(") == 1
        assert "SELECT array_values.items AS items" in compiled
        assert isinstance(subquery.c["items"].type, types.ARRAY)

    def test_array_distinct_and_union_keep_native_ordering(self):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(Integer)))
        for statement in (
            select(table.c["items"]).distinct().order_by("items"),
            select(table.c["items"]).union_all(select(table.c["items"])).order_by("items"),
        ):
            sql = str(statement.compile(dialect=AthenaDialect()))
            assert sql.count("json_format(") == 1
            assert "ORDER BY anon_1.items" in sql

    def test_array_textual_ordering_and_hive_field_spaces(self):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        sql = str(select(table).order_by(text("id DESC")).compile(dialect=AthenaDialect()))
        assert "ORDER BY anon_1.id DESC" in sql
        reflected = AthenaDialect()._get_column_type("array<struct<first name:string>>")
        assert list(reflected.item_type.fields) == ["first name"]
        assert isinstance(reflected.item_type.fields["first name"], String)

    def test_textual_ordering_list_and_unresolved_expression(self):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        sql = str(select(table).order_by(text("items DESC, id")).compile(dialect=AthenaDialect()))
        assert "ORDER BY anon_1.items DESC, anon_1.id" in sql
        with pytest.raises(sa_exc.CompileError, match="column expressions"):
            select(table).order_by(text("cardinality(items)")).compile(dialect=AthenaDialect())

    def test_array_ordering_ordinals_use_selected_positions(self):
        first = Table(
            "first_table", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        second = Table("second_table", MetaData(), Column("id", Integer))
        sql = str(
            select(first.c.id, second.c.id, first.c["items"])
            .order_by(text("2"))
            .compile(dialect=AthenaDialect())
        )
        assert "ORDER BY anon_1.id_1" in sql
        sql = str(
            select(first)
            .set_label_style(LABEL_STYLE_TABLENAME_PLUS_COL)
            .order_by(text("1"))
            .compile(dialect=AthenaDialect())
        )
        assert "ORDER BY anon_1.first_table_id" in sql
        numeric = Table(
            "numeric", MetaData(), Column("id", Integer), Column("1", AthenaArray(Integer))
        )
        sql = str(select(numeric).order_by(text('"1"')).compile(dialect=AthenaDialect()))
        assert 'ORDER BY anon_1."1"' in sql

    @pytest.mark.parametrize(
        "ordering", ["id > 5", "coalesce(name, ')')", "CASE WHEN id > 5 THEN 0 ELSE 1 END"]
    )
    def test_unsupported_array_text_ordering_raises_compile_error(self, ordering):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(Integer)))
        with pytest.raises(sa_exc.CompileError, match="column expressions"):
            select(table).order_by(text(ordering)).compile(dialect=AthenaDialect())

    def test_array_ordering_resolves_unselected_from_columns(self):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        statement = select(table.c["items"]).order_by("id")
        sql = str(statement.compile(dialect=AthenaDialect()))
        assert "arrays.id AS _pyathena_order_0" in sql
        assert "ORDER BY anon_1._pyathena_order_0" in sql

    def test_array_ordering_resolves_qualified_selected_label(self):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(Integer)))
        sql = str(
            select(table.c["items"]).order_by("arrays_items").compile(dialect=AthenaDialect())
        )
        assert "ORDER BY anon_1.items" in sql

    def test_array_ordering_unknown_label_raises_compile_error(self):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(Integer)))
        with pytest.raises(sa_exc.CompileError, match="resolve ARRAY ORDER BY label"):
            select(table).order_by("missing").compile(dialect=AthenaDialect())

    @pytest.mark.parametrize(
        "projection", [text("id"), literal_column("*"), literal_column("arrays.*")]
    )
    @pytest.mark.parametrize("operation", ["order_by", "distinct", "union_all"])
    def test_array_rewrite_rejects_untracked_projection(self, projection, operation):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        statement = select(projection, table.c["items"])
        if operation == "order_by":
            statement = statement.order_by(table.c.id)
        elif operation == "distinct":
            statement = statement.distinct()
        else:
            statement = statement.union_all(statement)
        with pytest.raises(sa_exc.CompileError, match="explicit SELECT columns"):
            statement.compile(dialect=AthenaDialect())

    def test_array_rewrite_keeps_explicit_literal_columns(self):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        sql = str(
            select(literal_column("id"), table.c["items"])
            .order_by(table.c["items"])
            .compile(dialect=AthenaDialect())
        )
        assert sql.startswith("SELECT anon_1.id, json_format(")

    @pytest.mark.parametrize("compound", [False, True])
    def test_decorated_array_keeps_native_ordering(self, compound):
        statement = select(literal([10], TupleArray()).label("items"))
        if compound:
            statement = statement.union_all(select(literal([2], TupleArray()).label("items")))
        statement = statement.order_by("items")
        assert "ORDER BY anon_1.items" in str(statement.compile(dialect=AthenaDialect()))
        # The rewritten projection keeps the decorator's result processing.
        assert fetched_scalar(statement, '{"_pyathena_array":["2",null]}') == (2, None)

    def test_array_variant_keeps_transport_projection(self):
        type_ = String().with_variant(AthenaArray(Integer), "awsathena")
        statement = select(literal([2], type_).label("items")).order_by("items")
        assert "transform(anon_1.items" in str(statement.compile(dialect=AthenaDialect()))
        # The variant's ARRAY type processes the result, not the String type.
        assert fetched_scalar(statement, '{"_pyathena_array":["2"]}') == [2]

    @pytest.mark.parametrize("compound", [False, True])
    def test_array_ordering_rejects_columns_outside_distinct_or_union(self, compound):
        table = Table(
            "arrays", MetaData(), Column("id", Integer), Column("items", AthenaArray(Integer))
        )
        statement = select(table.c["items"])
        statement = statement.union_all(statement) if compound else statement.distinct()
        with pytest.raises(sa_exc.CompileError, match="must refer to selected columns"):
            statement.order_by(table.c.id).compile(dialect=AthenaDialect())
        sql = str(statement.order_by(table.c["items"]).compile(dialect=AthenaDialect()))
        assert sql.count("FROM (") == 1
        assert "ORDER BY anon_1.items" in sql

    @pytest.mark.parametrize("expression", ["cardinality(items)", "arrays.id", "1"])
    def test_array_rewrite_requires_labels_for_literal_expressions(self, expression):
        table = Table("arrays", MetaData(), Column("items", AthenaArray(Integer)))
        value = literal_column(expression)
        with pytest.raises(sa_exc.CompileError, match="require an explicit label"):
            select(value, table.c["items"]).distinct().compile(dialect=AthenaDialect())
        sql = str(
            select(value.label("value"), table.c["items"])
            .distinct()
            .compile(dialect=AthenaDialect())
        )
        assert sql.startswith("SELECT anon_1.value, json_format(")


class TestArrayAssignmentType:
    def test_binary_element_assignment_uses_native_hex_parameter(self):
        table = _array_update_table(AthenaArray(types.BINARY))
        statement = table.update().values({table.c["items"][1]: b"\x00\xff"})
        assert "FROM_HEX('00ff')" in executed_sql(statement)

    def test_explicit_assignment_type_and_callable_value(self):
        table = _array_update_table(AthenaArray(types.String))
        stmt = table.update().values(
            {table.c["items"][1]: bindparam("value", type_=PrefixString(), callable_=lambda: "a")}
        )
        assert "upper('prefix:a')" in executed_sql(stmt)


class TestArrayUpdate:
    def test_multiple_updates_to_one_array_are_rejected(self):
        table = _array_update_table()
        values = table.c["items"]
        for assignments in (
            {values[1]: 2, values[2]: 3},
            {values: [], values[1]: 2},
            {values[1]: 2, "items": []},
        ):
            with pytest.raises(sa_exc.CompileError, match="one assignment"):
                table.update().values(assignments).compile(dialect=AthenaDialect())

    def test_only_final_index_may_be_a_slice(self):
        table = _array_update_table(AthenaArray(Integer, dimensions=2))
        with pytest.raises(sa_exc.CompileError, match="final"):
            table.update().values({table.c["items"][1:2][1]: [2]}).compile(dialect=AthenaDialect())

    def test_bound_indices_and_values_are_reused_without_mutation(self):
        table = _array_update_table()
        expression = table.c["items"][bindparam("index")]
        statement = table.update().values({expression: bindparam("value"), table.c.id: 2})
        compiled = statement.compile(dialect=AthenaDialect())
        assert set(compiled.params) == {"index", "value", "id"}
        assert str(statement.compile(dialect=AthenaDialect())) == str(compiled)

    def test_partial_update_requires_target_table_column(self):
        table = _array_update_table()
        for column_ in (Column("items", AthenaArray(Integer)), _array_update_table().c["items"]):
            with pytest.raises(sa_exc.CompileError, match="target table"):
                table.update().values({column_[1]: 2}).compile(dialect=AthenaDialect())

    def test_ordered_partial_update_with_sql_expression(self):
        table = _array_update_table()
        items = table.c["items"]
        statement = table.update().ordered_values((items[2], items[1] + 1), (table.c.id, 2))
        compiled = str(statement.compile(dialect=AthenaDialect()))
        assert compiled.index("SET items=") < compiled.index(", id=")
        assert "element_at(arrays.items" in compiled

    def test_orm_partial_update_and_renamed_attribute_conflicts(self):
        base = declarative_base()

        class Model(base):
            __tablename__ = "arrays"
            id = Column(Integer, primary_key=True)
            values = Column("stored", AthenaArray(Integer), key="db_key")

        sql = str(update(Model).values({Model.values[1]: 2}).compile(dialect=AthenaDialect()))
        assert "UPDATE arrays SET stored=concat(" in sql
        for whole in (Model.values, "values"):
            with pytest.raises(sa_exc.CompileError, match="one assignment"):
                update(Model).values({Model.values[1]: 2, whole: []}).compile(
                    dialect=AthenaDialect()
                )


class TestArrayUpdateCompiler:
    def test_bound_index_uses_write_index_processor(self):
        table = _array_update_table()
        statement = table.update().values({table.c["items"][bindparam("index")]: 9})
        assert "IF(2 > 0, 2, " in executed_sql(statement, {"index": 2})
        for value in (1.5, True, None, "1"):
            with pytest.raises(sa_exc.StatementError) as raised:
                executed_sql(statement, {"index": value})
            assert isinstance(raised.value.orig, ValueError)
        # A literal_execute index is rendered when the statement runs, and checked then.
        literal_index = table.update().values(
            {table.c["items"][bindparam("index", literal_execute=True)]: 9}
        )
        assert "IF(2 > 0, 2, " in executed_sql(literal_index, {"index": 2})
        for value in (1.5, True, "1"):
            with pytest.raises(sa_exc.StatementError) as raised:
                executed_sql(literal_index, {"index": value})
            # SQLAlchemy reports the failed literal rendering, caused by the check.
            assert isinstance(raised.value.orig.__cause__, ValueError)

    def test_callable_index_and_slice_value(self):
        table = _array_update_table(AthenaArray(types.String))
        compiled = (
            table.update()
            .values({table.c["items"][bindparam("index", callable_=lambda: 1)]: "a"})
            .compile(dialect=AthenaDialect())
        )
        assert compiled.params["index"] == 1
        table.update().values(
            {table.c["items"][1:2]: bindparam("values", callable_=lambda: ["a"])}
        ).compile(dialect=AthenaDialect())

    @pytest.mark.parametrize(
        ("target", "value"),
        [(1, 2), (4, None), (slice(2, 3), [4]), (slice(2, 2), []), (slice(None), [])],
    )
    def test_partial_update_compiles_to_one_whole_column_assignment(self, target, value):
        table = _array_update_table()
        statement = table.update().values({table.c["items"][target]: value}).where(table.c.id == 1)
        original_key = statement._generate_cache_key().key
        compiled = statement.compile(dialect=AthenaDialect())
        sql = str(compiled)
        assert sql.startswith("UPDATE arrays SET items=")
        assert "SET element_at" not in sql
        assert "SELECT" not in sql
        assert "WHERE arrays.id =" in sql
        assert statement._generate_cache_key().key == original_key
        assert "ARRAY[" in executed_sql(statement)

    @pytest.mark.parametrize("index", [0, -1, None, 1.5, True])
    def test_invalid_partial_update_index(self, index):
        table = _array_update_table()
        with pytest.raises(sa_exc.CompileError, match="indices"):
            table.update().values({table.c["items"][index]: 1}).compile(dialect=AthenaDialect())

    def test_nested_and_zero_indexed_update(self):
        table = _array_update_table(AthenaArray(Integer, dimensions=2, zero_indexes=True))
        statement = table.update().values({table.c["items"][0][2]: 7})
        sql = str(
            statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
        )
        assert "ARRAY[concat(" in sql
        assert "sequence(" not in sql
        assert "IF(1 > 0, 1," in sql
        assert "IF(3 > 0, 3," in sql

    @pytest.mark.parametrize(
        "array_type",
        [
            types.ARRAY(Integer),
            TupleArray(),
            AthenaArray(Integer).with_variant(AthenaArray(Integer), "awsathena"),
        ],
    )
    @pytest.mark.parametrize("index", [1, bindparam("index")])
    def test_array_implementations_partial_update(self, array_type, index):
        table = _array_update_table(array_type)
        sql = str(
            table.update().values({table.c["items"][index]: 2}).compile(dialect=AthenaDialect())
        )
        assert "SET items=concat(" in sql

    @pytest.mark.parametrize("target", [1, slice(1, 2)])
    @pytest.mark.parametrize("expression", [False, True])
    def test_decimal_assignment_requires_precision(self, target, expression):
        value = [Decimal("1.23")] if isinstance(target, slice) else Decimal("1.23")
        table = _array_update_table(AthenaArray(types.Numeric()))
        if expression:
            value = table.c["items"][target]
        with pytest.raises(sa_exc.CompileError, match="precision"):
            table.update().values({table.c["items"][target]: value}).compile(
                dialect=AthenaDialect()
            )
        table = _array_update_table(AthenaArray(types.Numeric(8, 2)))
        if expression:
            value = table.c["items"][target]
        sql = str(
            table.update()
            .values({table.c["items"][target]: value})
            .compile(dialect=AthenaDialect())
        )
        assert "DECIMAL(8, 2)" in sql

    def test_write_index_expression_keeps_its_argument_types(self):
        table = _array_update_table()
        index = func.length("abc")
        statement = table.update().values({table.c["items"][index]: 9})
        assert "length('abc')" in executed_sql(statement)

    def test_null_slice_assignment_rejected(self):
        table = _array_update_table()
        with pytest.raises(sa_exc.CompileError, match="non-NULL array"):
            table.update().values({table.c["items"][1:2]: None}).compile(dialect=AthenaDialect())
