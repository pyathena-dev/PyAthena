# Copyright 2025 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import warnings
from collections import UserString
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from unittest.mock import MagicMock

import numpy as np
import pytest
from sqlalchemy import (
    Column,
    Date,
    Float,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    all_,
    any_,
    bindparam,
    cast,
    column,
    create_engine,
    delete,
    exc,
    func,
    over,
    select,
    table,
    text,
    type_coerce,
    types,
    union_all,
    update,
)
from sqlalchemy import schema as sa_schema
from sqlalchemy import values as sql_values
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import aliased, declarative_base
from sqlalchemy.sql import ddl as sql_ddl
from sqlalchemy.sql import literal, literal_column, operators, quoted_name
from sqlalchemy.sql.compiler import FROM_LINTING, SQLCompiler
from sqlalchemy.sql.ddl import (
    CreateTable,
    DropColumnComment,
    DropTable,
    DropTableComment,
)
from sqlalchemy.sql.elements import BinaryExpression

from pyathena.engine import ENGINE_DUCKDB
from pyathena.formatter import DefaultParameterFormatter, DuckDBParameterFormatter
from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.compiler import AthenaTypeCompiler
from pyathena.sqlalchemy.pandas import AthenaPandasDialect
from pyathena.sqlalchemy.types import (
    ARRAY,
    MAP,
    STRUCT,
    AthenaArray,
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
)
from tests import ENV
from tests.pyathena.util import decorated, executed_sql, fetched_scalar, recording_engine

# Bind parameter names from SQLAlchemy's DifficultParametersTest.
DIFFICULT_PARAMETER_NAMES = [
    "boring",
    "per cent",
    "per % cent",
    "%percent",
    "par(ens)",
    "percent%(ens)yah",
    "col:ons",
    "_starts_with_underscore",
    "dot.s",
    "more :: %colons%",
    "_name",
    "___name",
    "[BracketsAndCase]",
    "42numbers",
    "percent%signs",
    "has spaces",
    "/slashes/",
    "more/slashes",
    "q?marks",
    "1param",
    "1col:on",
]


# SQLAlchemy 2.1 adds CreateView and Select.into(), and makes the private
# _DropView of SQLAlchemy 2.0 public as DropView.
CreateView = getattr(sa_schema, "CreateView", None)
CreateTableAs = getattr(sa_schema, "CreateTableAs", None)
DropView = getattr(sa_schema, "DropView", None) or sql_ddl._DropView
requires_create_view = pytest.mark.skipif(
    CreateView is None, reason="CreateView and Select.into() require SQLAlchemy 2.1"
)

# Names that the Trino (DML) and Hive (DDL) preparers quote differently, and
# their Trino quoting.
TRINO_QUOTED_NAMES = [
    ("select", '"select"'),
    ("unnest", '"unnest"'),
    ("date", "date"),
    ("_events", "_events"),
    ('a"b', '"a""b"'),
]


class _StrProxy:
    """A proxy of a string that isinstance() takes for a str, as Werkzeug's LocalProxy."""

    def __init__(self, value):
        self._value = value

    @property
    def __class__(self):
        return str

    def __getattr__(self, name):
        return getattr(self._value, name)

    def __str__(self):
        return self._value

    def __hash__(self):
        return hash(self._value)

    def __eq__(self, other):
        return self._value == other

    def __getitem__(self, index):
        return self._value[index]

    def __len__(self):
        return len(self._value)

    def __iter__(self):
        return iter(self._value)

    def __add__(self, other):
        return self._value + other

    def __radd__(self, other):
        return other + self._value


class _VersionHint(str, Enum):
    VERSION = "FOR VERSION AS OF 1"


class _FormattedInt(int):
    """An int whose formatting is not its number."""

    def __format__(self, format_spec):
        return "4 BUCKETS --"


class TestAthenaTypeCompiler:
    @pytest.mark.parametrize("precision", [None, 3])
    def test_timestamp_ddl_ignores_precision(self, precision):
        compiler = AthenaTypeCompiler(AthenaDialect())
        assert compiler.process(AthenaTimestamp(precision)) == "TIMESTAMP"

    def test_complex_types_render_hive_syntax_without_column(self):
        compiler = AthenaDialect().type_compiler_instance
        struct_type = AthenaStruct(
            ("profile", AthenaStruct(("name", String), ("age", Integer))),
            ("metrics", AthenaMap(String, Integer)),
        )
        map_type = AthenaMap(Integer, AthenaStruct(("n", Integer)))
        expected_struct = "STRUCT<profile:STRUCT<name:STRING, age:INT>, metrics:MAP<STRING, INT>>"
        assert compiler.process(struct_type) == expected_struct
        assert struct_type.compile(dialect=AthenaDialect()) == expected_struct
        assert compiler.process(map_type) == "MAP<INT, STRUCT<n:INT>>"
        assert compiler.process(struct_type, type_expression=Column("c", struct_type)) == (
            expected_struct
        )

    @pytest.mark.parametrize(
        ("type_", "ddl", "cast_type"),
        [
            (Integer(), "INT", "INTEGER"),
            (types.INTEGER(), "INT", "INTEGER"),
            (types.CLOB(), "STRING", "VARCHAR"),
            (types.Text(), "STRING", "VARCHAR"),
            (types.VARCHAR(10), "VARCHAR(10)", "VARCHAR"),
            (types.BINARY(), "BINARY", "VARBINARY"),
            (
                AthenaStruct(("name", String), ("age", Integer)),
                "STRUCT<name:STRING, age:INT>",
                "ROW(name VARCHAR, age INTEGER)",
            ),
            (
                STRUCT(("id", Integer), ("title", String)),
                "STRUCT<id:INT, title:STRING>",
                "ROW(id INTEGER, title VARCHAR)",
            ),
            (AthenaMap(), "MAP<STRING, STRING>", "MAP(VARCHAR, VARCHAR)"),
            (AthenaMap(String, Integer), "MAP<STRING, INT>", "MAP(VARCHAR, INTEGER)"),
            (MAP(Integer, String), "MAP<INT, STRING>", "MAP(INTEGER, VARCHAR)"),
        ],
    )
    def test_ddl_and_cast_types(self, type_, ddl, cast_type):
        dialect = AthenaDialect()
        assert dialect.type_compiler_instance.process(type_) == ddl
        assert str(cast(column("x"), type_).compile(dialect=dialect)) == f"CAST(x AS {cast_type})"

    @pytest.mark.parametrize(
        "type_",
        [
            types.NullType(),
            AthenaArray(types.NullType()),
            AthenaMap(Integer, types.NullType()),
            AthenaStruct(("a", Integer), ("b", types.NullType())),
        ],
    )
    def test_null_type_is_rejected_in_ddl(self, type_):
        dialect = AthenaDialect()
        with pytest.raises(exc.CompileError, match="Can't generate DDL for NullType"):
            dialect.type_compiler_instance.process(type_)

    def test_null_type_cast_is_unchanged(self):
        assert str(cast(column("x"), types.NullType()).compile(dialect=AthenaDialect())) == (
            "CAST(x AS NULL)"
        )

    @pytest.mark.parametrize(
        "type_", [types.JSON(), AthenaArray(types.JSON), AthenaMap(String, types.JSON)]
    )
    def test_json_is_rejected_in_ddl_and_kept_in_cast(self, type_):
        dialect = AthenaDialect()
        with pytest.raises(exc.CompileError, match="not supported in Athena DDL"):
            dialect.type_compiler_instance.process(type_)
        assert "JSON" in str(cast(column("x"), type_).compile(dialect=dialect))

    @pytest.mark.parametrize(
        ("type_", "ddl", "cast_type"),
        [
            (types.Float(), "FLOAT", "REAL"),
            (types.FLOAT(), "FLOAT", "REAL"),
            (types.REAL(), "FLOAT", "REAL"),
            (types.Double(), "DOUBLE", "DOUBLE"),
            (types.DOUBLE(), "DOUBLE", "DOUBLE"),
            (types.DOUBLE_PRECISION(), "DOUBLE", "DOUBLE"),
        ],
    )
    def test_floating_point_types(self, type_, ddl, cast_type):
        dialect = AthenaDialect()
        assert dialect.type_compiler_instance.process(type_) == ddl
        assert str(cast(column("x"), type_).compile(dialect=dialect)) == f"CAST(x AS {cast_type})"


class _ShiftedInteger(types.TypeDecorator):
    """An integer whose bound value adds a column that only SQL text names."""

    impl = Integer
    cache_ok = True

    def bind_expression(self, bindvalue):
        return bindvalue + literal_column("_pyathena_element_0")


class _DecoratedDateTime(types.TypeDecorator):
    impl = types.DateTime
    cache_ok = True


class _DecoratedMillisecondTimestamp(types.TypeDecorator):
    impl = AthenaTimestamp(precision=3)
    cache_ok = True


class _NestedDecoratedDateTime(types.TypeDecorator):
    impl = _DecoratedDateTime
    cache_ok = True


class _DialectScaleZeroNumeric(types.TypeDecorator):
    """A NUMERIC(10, 2) whose Athena implementation is NUMERIC(10, 0)."""

    impl = Numeric(10, 2)
    cache_ok = True

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(Numeric(10, 0))


class _Cents(types.TypeDecorator):
    """A NUMERIC(10, 2) that quantizes its bound values to cents."""

    impl = Numeric(10, 2)
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return None if value is None else Decimal(value).quantize(Decimal("0.01"))


class _DialectNumericFloat(types.TypeDecorator):
    """A FLOAT whose Athena implementation is a scale-0 NUMERIC."""

    impl = Float
    cache_ok = True

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(Numeric(10, 0))


class TestAthenaStatementCompiler:
    """Test cases for Athena statement compiler functionality."""

    def setup_method(self):
        """Set up test fixtures."""
        self.dialect = AthenaDialect()
        self.metadata = MetaData(schema=ENV.schema)
        self.test_table = Table(
            "test_athena_statement_compiler",
            self.metadata,
            Column("id", Integer),
            Column("data", ARRAY(String)),
            Column("numbers", ARRAY(Integer)),
        )

    @pytest.mark.parametrize(
        ("expression", "expected"),
        [
            (
                func.filter(column("numbers", ARRAY(Integer)), literal("x -> x > 0")),
                "SELECT filter(numbers, x -> x > 0) AS filter_1",
            ),
            (
                func.filter(
                    func.array(literal(1), literal(2), literal(3), literal(-1)),
                    literal("x -> x > 0"),
                ),
                "SELECT filter(array(%(param_1)s, %(param_2)s, %(param_3)s, %(param_4)s), "
                "x -> x > 0) AS filter_1",
            ),
            (
                func.filter(
                    column("numbers", ARRAY(Integer)), literal("x -> x IS NOT NULL AND x > 5")
                ),
                "SELECT filter(numbers, x -> x IS NOT NULL AND x > 5) AS filter_1",
            ),
            (
                func.filter(
                    column("data", ARRAY(String)), literal("x -> x['timestamp'] > '2023-01-01'")
                ),
                "SELECT filter(data, x -> x['timestamp'] > '2023-01-01') AS filter_1",
            ),
            (
                func.count(
                    func.filter(
                        column("data", ARRAY(String)),
                        literal(
                            "x -> x['timestamp'] <= '2023-10-10' "
                            "AND x['timestamp'] >= '2023-10-01' AND x['action_count'] >= 2"
                        ),
                    )
                ),
                "SELECT count(filter(data, x -> x['timestamp'] <= '2023-10-10' "
                "AND x['timestamp'] >= '2023-10-01' AND x['action_count'] >= 2)) AS count_1",
            ),
        ],
        ids=["basic", "array_literal", "complex_lambda", "nested_access", "integration_example"],
    )
    def test_visit_filter_func(self, expression, expected):
        # A string literal is the lambda itself, so it is rendered unquoted.
        compiled = select(expression).compile(
            dialect=self.dialect, compile_kwargs={"render_postcompile": True}
        )
        assert str(compiled) == expected

    def test_visit_filter_func_cached(self):
        # The statements share one cache key, so the second one reuses the
        # compiled form of the first and still runs its own lambda.
        engine, calls = recording_engine()
        numbers = column("numbers", ARRAY(Integer))
        with engine.connect() as conn:
            for lambda_ in ("x -> x > 1", "x -> x % 2 = 1"):
                conn.execute(select(func.filter(numbers, lambda_)))
        formatter = DefaultParameterFormatter()
        assert [formatter.format(operation, parameters) for _, operation, parameters in calls] == [
            "SELECT filter(numbers, x -> x > 1) AS filter_1",
            "SELECT filter(numbers, x -> x % 2 = 1) AS filter_1",
        ]

    @pytest.mark.parametrize("type_", [String, None], ids=["string", "untyped"])
    def test_visit_filter_func_execution_parameter(self, type_):
        statement = select(
            func.filter(column("numbers", ARRAY(Integer)), bindparam("lambda_", type_=type_))
        )
        assert executed_sql(statement, {"lambda_": "x -> x > 1"}) == (
            "SELECT filter(numbers, x -> x > 1) AS filter_1"
        )

    def test_visit_filter_func_typed_bind(self):
        # A bind of another type is a value, not the lambda text.
        statement = select(
            func.filter(column("numbers", ARRAY(Integer)), bindparam("lambda_", type_=Integer))
        )
        assert str(statement.compile(dialect=self.dialect)) == (
            "SELECT filter(numbers, %(lambda_)s) AS filter_1"
        )

    def test_visit_filter_func_literal_binds(self):
        expression = func.filter(column("numbers", ARRAY(Integer)), literal("x -> x > 0"))
        compiled = select(expression).compile(
            dialect=self.dialect, compile_kwargs={"literal_binds": True}
        )
        assert str(compiled) == "SELECT filter(numbers, x -> x > 0) AS filter_1"

    def test_visit_filter_func_wrong_argument_count(self):
        """Test filter() function with wrong number of arguments."""
        # Test error when wrong number of arguments provided
        stmt = select(func.filter(self.test_table.c.numbers))
        with pytest.raises(
            exc.CompileError, match="filter\\(\\) function expects exactly 2 arguments"
        ):
            stmt.compile(dialect=self.dialect)

        stmt = select(
            func.filter(self.test_table.c.numbers, literal("x -> x > 0"), literal("extra_arg"))
        )
        with pytest.raises(
            exc.CompileError, match="filter\\(\\) function expects exactly 2 arguments"
        ):
            stmt.compile(dialect=self.dialect)

    @pytest.mark.parametrize(
        ("expression", "expected"),
        [
            (
                literal_column("15", type_=Integer()) / literal_column("10", type_=Integer()),
                "SELECT 15 / CAST(10 AS DOUBLE) AS anon_1",
            ),
            (
                literal(15) / literal(10),
                "SELECT 15 / CAST(10 AS DOUBLE) AS anon_1",
            ),
            (
                literal_column("5.52", type_=types.DECIMAL(10, 2))
                / literal_column("2.4", type_=Numeric(10, 4)),
                "SELECT CAST(5.52 AS DECIMAL(38, 2)) / CAST(2.4 AS DECIMAL(38, 4)) AS anon_1",
            ),
            (
                literal_column("5.52", type_=Numeric(10, 2)) / literal_column("2", type_=Integer()),
                "SELECT CAST(5.52 AS DECIMAL(38, 2)) / 2 AS anon_1",
            ),
            (
                # SQLAlchemy types the product NUMERIC(10, 2); Athena types it decimal(20, 4).
                (column("x", type_=Numeric(10, 2)) * column("x", type_=Numeric(10, 2)))
                / column("y", type_=Numeric(10, 4)),
                "SELECT (x * x) / y AS anon_1",
            ),
            (
                literal_column("5.52", type_=Float()) / literal_column("2.4", type_=Float()),
                "SELECT CAST(5.52 AS DOUBLE) / CAST(2.4 AS DOUBLE) AS anon_1",
            ),
            # A TypeDecorator operand divides as its impl type.
            (
                literal_column("15", type_=Integer())
                / literal_column("2.4", type_=decorated(decorated(Float()))),
                "SELECT CAST(15 AS DOUBLE) / CAST(2.4 AS DOUBLE) AS anon_1",
            ),
            (
                literal_column("15", type_=decorated(Integer()))
                / literal_column("10", type_=Integer()),
                "SELECT 15 / CAST(10 AS DOUBLE) AS anon_1",
            ),
            (
                literal_column("5.52", type_=decorated(Numeric(10, 2)))
                / literal_column("2", type_=Integer()),
                "SELECT CAST(5.52 AS DECIMAL(38, 2)) / 2 AS anon_1",
            ),
            (
                # SQLAlchemy 2.1 types the product as the TypeDecorator, 2.0 as FLOAT.
                (column("x", type_=decorated(Float())) * column("y", type_=Integer()))
                / column("z", type_=Integer()),
                "SELECT CAST((x * y) AS DOUBLE) / CAST(z AS DOUBLE) AS anon_1",
            ),
            (
                # Neither a variant of the impl nor load_dialect_impl() is read.
                literal_column("5", type_=Integer())
                / literal_column(
                    "2", type_=decorated(Float().with_variant(Numeric(10, 0), "awsathena"))
                ),
                "SELECT CAST(5 AS DOUBLE) / CAST(2 AS DOUBLE) AS anon_1",
            ),
            (
                literal_column("5", type_=Integer())
                / literal_column("2", type_=_DialectNumericFloat()),
                "SELECT CAST(5 AS DOUBLE) / CAST(2 AS DOUBLE) AS anon_1",
            ),
            (
                # The statement cache key does not include a variant, so it is not read.
                literal_column(
                    "5.52", type_=decorated(Float()).with_variant(Integer(), "awsathena")
                )
                / literal_column("2", type_=Integer()),
                "SELECT CAST(5.52 AS DOUBLE) / CAST(2 AS DOUBLE) AS anon_1",
            ),
        ],
    )
    def test_visit_truediv_binary(self, expression, expected):
        compiled = select(expression).compile(
            dialect=self.dialect, compile_kwargs={"literal_binds": True}
        )

        assert str(compiled) == expected

    def test_visit_truediv_binary_decimal_bind(self):
        # SQLAlchemy gives the bind the column's NUMERIC(10, 2), but the formatted
        # value keeps its own scale.
        statement = select(literal_column("5.52", type_=Numeric(10, 2)) / Decimal("1.2345"))
        assert executed_sql(statement) == (
            "SELECT CAST(5.52 AS DECIMAL(38, 2)) / DECIMAL '1.2345' AS anon_1"
        )

    def test_visit_truediv_binary_double_quotient_in_array(self):
        # The documented way to give an INTEGER quotient, which SQLAlchemy types
        # NUMERIC, the DOUBLE type that Athena computes.
        quotient = column("i", type_=Integer()) / column("j", type_=Integer())
        double = func.array_agg(type_coerce(quotient, types.Double()))
        sql = executed_sql(select(double.concat([0.25])))
        assert "array_agg(i / CAST(j AS DOUBLE)) || CAST(ARRAY[0.25] AS ARRAY(DOUBLE))" in sql
        (element,) = fetched_scalar(select(double), '{"_pyathena_array":["0.125"]}')
        assert type(element) is float
        assert element == 0.125

    def _compile_sql(self, expression):
        return str(expression.compile(dialect=self.dialect, compile_kwargs={"literal_binds": True}))

    def _compile_stored_sql(self, expression):
        # The DDL compiler compiles the SELECT of CreateView and Select.into(),
        # and the expressions of other DDL, with this statement compiler, which
        # has no statement of its own.
        compiler = self.dialect.ddl_compiler(self.dialect, None).sql_compiler
        return compiler.process(expression, literal_binds=True)

    @pytest.mark.parametrize(
        ("operand", "expected"),
        [
            (select(column("y", Integer)).scalar_subquery(), "(SELECT y)"),
            (sql_values(column("n", Integer)).data([(7,)]).scalar_values(), "(VALUES (7))"),
            (func.max(column("id", Integer)), "max(id)"),
            (func.abs(column("x", Integer)) + 1, "abs(x) + 1"),
            (
                over(literal_column("row_number()"), order_by=column("id", Integer)),
                "row_number() OVER (ORDER BY id)",
            ),
        ],
    )
    def test_array_quantified_operand_outside_lambda(self, operand, expected):
        # Athena rejects a lambda that contains a subquery, an aggregate, or a
        # window function.
        items = column("items", AthenaArray(Integer))
        sql = self._compile_sql(operand < all_(items))
        assert sql == (
            f"zip_with(ARRAY[{expected}], ARRAY[(items)], "
            "(_pyathena_element_1, _pyathena_element_2) -> all_match(_pyathena_element_2, "
            "_pyathena_element_0 -> _pyathena_element_1 < _pyathena_element_0))[1]"
        )

    @pytest.mark.parametrize(
        ("comparison", "expected"),
        [
            (
                any_(column("items", AthenaArray(Integer))).between(
                    func.abs(column("x", Integer)), 3
                ),
                "zip_with(ARRAY[ROW(abs(x), 3)], ARRAY[(items)], "
                "(_pyathena_element_1, _pyathena_element_2) -> any_match(_pyathena_element_2, "
                "_pyathena_element_0 -> _pyathena_element_0 BETWEEN "
                "_pyathena_element_1[1] AND _pyathena_element_1[2]))[1]",
            ),
            (
                ~all_(column("items", AthenaArray(Integer))).between(
                    1, func.max(column("x", Integer))
                ),
                "zip_with(ARRAY[ROW(1, max(x))], ARRAY[(items)], "
                "(_pyathena_element_1, _pyathena_element_2) -> all_match(_pyathena_element_2, "
                "_pyathena_element_0 -> _pyathena_element_0 NOT BETWEEN "
                "_pyathena_element_1[1] AND _pyathena_element_1[2]))[1]",
            ),
            (
                any_(column("items", AthenaArray(Integer))).between(column("x", Integer), 3),
                "any_match((items), _pyathena_element_0 -> _pyathena_element_0 BETWEEN x AND 3)",
            ),
        ],
        ids=["lower_bound", "upper_bound_negated", "column_bounds"],
    )
    def test_array_quantified_between_bounds(self, comparison, expected):
        # When either bound has to be evaluated outside the lambda, both bounds
        # are passed in one ROW.
        assert self._compile_sql(comparison) == expected

    def test_array_quantified_function_comparison_stays_in_lambda(self):
        # The arguments of a function used as a comparison are not moved.
        words = column("words", AthenaArray(String))
        comparison = func.starts_with(func.lower(column("name", String)), any_(words))
        assert self._compile_sql(comparison.as_comparison(1, 2)) == (
            "any_match((words), _pyathena_element_0 -> "
            "starts_with(lower(name), _pyathena_element_0))"
        )

    @pytest.mark.parametrize("orm", [False, True], ids=["function", "orm_hybrid_expression"])
    def test_array_quantified_function_comparison_compiles_again(self, orm):
        # Compiling leaves the caller's function as it was, also for the
        # annotated function of an ORM hybrid expression.
        if orm:
            base = declarative_base()

            class Person(base):
                __tablename__ = "people"
                id = Column(Integer, primary_key=True)
                name = Column(String)
                words = Column(AthenaArray(String))

                @hybrid_property
                def starts_with_word(self):
                    return func.starts_with(self.name, any_(self.words))

            comparison = Person.starts_with_word.expression.as_comparison(1, 2)
        else:
            people = table("people", column("name", String), column("words", AthenaArray(String)))
            comparison = func.starts_with(people.c.name, any_(people.c.words)).as_comparison(1, 2)
        expected = (
            "any_match((people.words), _pyathena_element_0 -> "
            "starts_with(people.name, _pyathena_element_0))"
        )
        assert self._compile_sql(comparison) == expected
        assert self._compile_sql(comparison) == expected

    @pytest.mark.parametrize(
        ("operand", "expected"),
        [
            (
                column("x", Integer),
                "all_match((items), _pyathena_element_0 -> _pyathena_element_0 < x)",
            ),
            (
                func.max(column("x", Integer)),
                "zip_with(ARRAY[max(x)], ARRAY[(items)], "
                "(_pyathena_element_1, _pyathena_element_2) -> all_match(_pyathena_element_2, "
                "_pyathena_element_0 -> _pyathena_element_0 < _pyathena_element_1))[1]",
            ),
        ],
    )
    def test_array_quantifier_on_the_left(self, operand, expected):
        # SQLAlchemy operators put the quantifier on the right; a directly built
        # comparison can keep it on the left.
        items = column("items", AthenaArray(Integer))
        comparison = BinaryExpression(all_(items), operand, operators.lt)
        assert self._compile_sql(comparison) == expected

    @pytest.mark.parametrize(("aggregate", "function"), [(any_, "any_match"), (all_, "all_match")])
    @pytest.mark.parametrize(
        ("op", "sql_operator"),
        [
            (operators.eq, "="),
            (operators.ne, "!="),
            (operators.lt, "<"),
            (operators.le, "<="),
            (operators.gt, ">"),
            (operators.ge, ">="),
        ],
    )
    def test_array_quantified_comparison(self, aggregate, function, op, sql_operator):
        items = column("items", AthenaArray(Integer))
        sql = self._compile_sql(op(2, aggregate(items)))
        assert sql == (
            f"{function}((items), _pyathena_element_0 -> 2 {sql_operator} _pyathena_element_0)"
        )

    def test_array_quantifier_null_negation_and_legacy_methods(self):
        items = column("items", AthenaArray(Integer))
        assert "NULL = _pyathena_element_0" in self._compile_sql(any_(items) == None)  # noqa: E711
        assert self._compile_sql(items.any(2)) == self._compile_sql(any_(items) == 2)
        assert self._compile_sql(items.all(2, operator=operators.lt)) == self._compile_sql(
            all_(items) > 2
        )
        assert self._compile_sql(~items.any(2)).startswith("NOT (any_match(")
        assert "2 > _pyathena_element_0" in self._compile_sql(any_(items) < 2)

    @pytest.mark.parametrize(
        ("scalar", "expected"),
        [
            (column("_pyathena_element_0", Integer), "_pyathena_element_0"),
            (literal_column("_pyathena_element_0 + 1"), "_pyathena_element_0 + 1"),
            (literal_column('"_pyathena_element_0" + 1'), '"_pyathena_element_0" + 1'),
            (text("_pyathena_element_0 + 1"), "_pyathena_element_0 + 1"),
            (
                Table("_pyathena_element_0", MetaData(), Column("id", Integer)).c.id,
                "_pyathena_element_0.id",
            ),
            (
                Table(
                    "events", MetaData(), Column("id", Integer), schema="_pyathena_element_0"
                ).c.id,
                "_pyathena_element_0.events.id",
            ),
        ],
    )
    def test_array_lambda_does_not_capture_column_names(self, scalar, expected):
        items = column("items", AthenaArray(Integer))
        sql = self._compile_sql(scalar == any_(items))
        assert f"_pyathena_element_1 -> {expected} = _pyathena_element_1" in sql

    def test_array_lambda_does_not_capture_column_names_without_statement(self):
        items = column("items", AthenaArray(Integer))
        sql = self._compile_stored_sql(column("_pyathena_element_0", Integer) == any_(items))
        assert "_pyathena_element_1 -> _pyathena_element_0 = _pyathena_element_1" in sql

    @pytest.mark.parametrize("stored", [False, True])
    def test_array_lambda_does_not_capture_names_outside_the_comparison(self, stored):
        # The comparison names _pyathena_element_0 only through SQL that
        # bind_expression() renders. It sits in a subquery and only the outer
        # SELECT names that column, so the outermost statement must be scanned.
        events = Table(
            "events",
            MetaData(),
            Column("_pyathena_element_0", Integer),
            Column("items", AthenaArray(Integer)),
        )
        statement = select(events.c["_pyathena_element_0"]).where(
            select(events.c["items"])
            .where(literal(1, _ShiftedInteger()) == any_(events.c["items"]))
            .exists()
        )
        sql = self._compile_stored_sql(statement) if stored else self._compile_sql(statement)
        assert "_pyathena_element_1 -> 1 + _pyathena_element_0 = _pyathena_element_1" in sql

    @requires_create_view
    @pytest.mark.parametrize("construct", ["view", "into"])
    def test_stored_select_array_lambda_does_not_capture_column_names(self, construct):
        events = Table("events", MetaData(), Column("items", AthenaArray(Integer)))
        statement = select(events.c["items"]).where(
            column("_pyathena_element_0", Integer) == any_(events.c["items"])
        )
        ddl = CreateView(statement, "v") if construct == "view" else statement.into("v")
        sql = str(ddl.compile(dialect=self.dialect))
        assert (
            "any_match((events.items), "
            "_pyathena_element_1 -> _pyathena_element_0 = _pyathena_element_1)"
        ) in sql

    def test_array_index_does_not_repeat_expression(self):
        items = column("items", AthenaArray(Integer))
        index = cast(func.floor(func.random() * 3), Integer) - 1
        sql = self._compile_sql(items[index])
        assert sql.count("random()") == 1
        assert "NULLIF(greatest(" in sql

    def test_multidimensional_array_quantifier_bind_type(self):
        items = column("items", AthenaArray(Integer, dimensions=2))
        assert "CAST(ARRAY[1, 2] AS ARRAY(INTEGER)) =" in self._compile_sql(items.any([1, 2]))

    def test_quantifier_preserves_explicit_array_bind(self):
        items = column("items", AthenaArray(Integer))
        needle = literal([1, 2], items.type)
        sql = self._compile_sql(needle == any_(func.array_agg(items)))
        assert "CAST(ARRAY[1, 2] AS ARRAY(INTEGER)) = _pyathena_element_0" in sql
        unknown = column("unknown", AthenaArray(types.NullType()))
        sql = self._compile_sql(needle == any_(unknown))
        assert "CAST(ARRAY[1, 2] AS ARRAY(INTEGER)) = _pyathena_element_0" in sql

    def test_subquery_any_remains_unchanged(self):
        sql = self._compile_sql(any_(select(column("item", Integer)).scalar_subquery()) == 2)
        assert "ANY (SELECT item)" in sql
        assert "any_match" not in sql
        items = column("items", AthenaArray(Integer))
        array_subquery = self._compile_sql(select(items == any_(select(items).scalar_subquery())))
        assert "ANY (SELECT items" in array_subquery
        assert "any_match" not in array_subquery

    def test_array_concat_and_cache_bind_values(self):
        items = column("items", AthenaArray(Integer))
        assert self._compile_sql(items.concat([2])) == "items || CAST(ARRAY[2] AS ARRAY(INTEGER))"
        first = select(items[bindparam("index")]).where(any_(items) == 2)
        second = select(items[bindparam("index")]).where(any_(items) == 3)
        assert first._generate_cache_key().key == second._generate_cache_key().key
        assert self._compile_sql(first.params(index=1)) != self._compile_sql(first.params(index=2))

    def test_quantifier_boolean_left_operand(self):
        flags = column("flags", AthenaArray(types.Boolean))
        assert "any_match" in self._compile_sql(any_(flags) == True)  # noqa: E712
        assert "all_match" in self._compile_sql(all_(flags) != False)  # noqa: E712
        assert "IS DISTINCT FROM" in self._compile_sql(any_(flags).is_distinct_from(True))
        assert self._compile_sql(any_(flags) != True) == (  # noqa: E712
            "any_match((flags), _pyathena_element_0 -> _pyathena_element_0 != true)"
        )
        comparison = any_(flags) == True  # noqa: E712
        assert self._compile_sql(~comparison.self_group()) == (
            "NOT (any_match((flags), _pyathena_element_0 -> _pyathena_element_0 = true))"
        )

    def test_quantifier_join_linter_tracks_original_tables(self):
        left = table("left_table", column("value", Integer))
        right = table("right_table", column("items", AthenaArray(Integer)))
        query = select(left, right).where(left.c.value == any_(right.c["items"]))
        with warnings.catch_warnings():
            warnings.simplefilter("error", exc.SAWarning)
            query.compile(dialect=AthenaDialect(), linting=FROM_LINTING)

    def test_generic_array_slice_step_is_rendered_for_cache_validation(self):
        items = column("items", types.ARRAY(Integer))
        query = select(items[2:3:1])
        compiled = query.compile(dialect=AthenaDialect())
        assert "Unsupported ARRAY slice step" in str(compiled)
        assert list(compiled.params.values()).count(1) == 1
        assert query._generate_cache_key().key == select(items[2:3:2])._generate_cache_key().key
        step_name = next(name for name, value in compiled.params.items() if value == 1)
        assert f"IF(%({step_name})s = 1" in str(compiled)
        assert "IF(1 = 1, slice(items, " in executed_sql(query)
        # The cached statement checks each step value it is executed with.
        engine, _ = recording_engine()
        with engine.connect() as conn:
            conn.execute(query)
            with pytest.raises(exc.StatementError) as raised:
                conn.execute(select(items[2:3:2]))
            assert isinstance(raised.value.orig, ValueError)
            for invalid in (1.0, None):
                with pytest.raises(exc.StatementError) as raised:
                    conn.execute(query, {step_name: invalid})
                assert isinstance(raised.value.orig, ValueError)
        native = column("items", AthenaArray(Integer))
        assert (
            select(native[1:3:1])._generate_cache_key().key
            == select(native[1:3])._generate_cache_key().key
        )
        with pytest.raises(exc.CompileError, match="step"):
            native[1:3:2]

    def test_stepped_array_aggregate_with_inferred_element_type(self):
        expression = func.array_agg(func.length("abc"))[1:2:1]
        sql = self._compile_sql(select(expression))
        assert "array_agg(length('abc'))" in sql
        assert "Unsupported ARRAY slice step" in sql
        assert "ARRAY(NULL)" not in sql

    @pytest.mark.parametrize(
        ("type_", "value", "expected"),
        [
            (Date, date(2012, 10, 15), "DATE '2012-10-15'"),
            (types.DATE, date(1727, 4, 1), "DATE '1727-04-01'"),
            (
                types.DateTime,
                datetime(2012, 10, 15, 12, 57, 18, 39642),
                "TIMESTAMP '2012-10-15 12:57:18.039642'",
            ),
            (
                types.DATETIME,
                datetime(2012, 10, 15, 12, 57, 18),
                "TIMESTAMP '2012-10-15 12:57:18.000'",
            ),
            (
                types.TIMESTAMP,
                datetime(2012, 10, 15, 12, 57, 18, 396),
                "TIMESTAMP '2012-10-15 12:57:18.000396'",
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("literal_execute", "compile_kwargs"),
        [(False, {"literal_binds": True}), (True, {"render_postcompile": True})],
    )
    def test_datetime_literal(self, type_, value, expected, literal_execute, compile_kwargs):
        stmt = select(literal(value, type_, literal_execute=literal_execute))
        sql = str(stmt.compile(dialect=self.dialect, compile_kwargs=compile_kwargs))
        assert sql == f"SELECT {expected} AS anon_1"

    @pytest.mark.parametrize(
        ("expression", "expected"),
        [
            (
                cast(column("col", String), types.DateTime),
                "CAST(col AS TIMESTAMP(6))",
            ),
            (
                cast(column("col", String), _DecoratedDateTime()),
                "CAST(col AS TIMESTAMP(6))",
            ),
            (
                cast(column("col", String), _NestedDecoratedDateTime()),
                "CAST(col AS TIMESTAMP(6))",
            ),
            (
                cast(column("col", String), AthenaTimestamp(precision=3)),
                "CAST(col AS TIMESTAMP(3))",
            ),
            (
                cast(column("col", String), _DecoratedMillisecondTimestamp()),
                "CAST(col AS TIMESTAMP(3))",
            ),
            (
                literal(
                    [datetime(2012, 10, 15, 12, 57, 18, 789999)],
                    AthenaArray(AthenaTimestamp(precision=3)),
                ),
                "CAST(ARRAY[TIMESTAMP '2012-10-15 12:57:18.789'] AS ARRAY(TIMESTAMP(3)))",
            ),
            (
                column("items", AthenaArray(types.DateTime)).concat(
                    [datetime(2012, 10, 15, 12, 57, 18, 396)]
                ),
                "items || CAST(ARRAY[TIMESTAMP '2012-10-15 12:57:18.000396'] "
                "AS ARRAY(TIMESTAMP(6)))",
            ),
        ],
    )
    def test_timestamp_cast_keeps_microseconds(self, expression, expected):
        assert expected in self._compile_sql(select(expression))

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            (types.String(50), "VARCHAR"),
            (types.Text(), "VARCHAR"),
            (types.CHAR(3), "VARCHAR"),
            (types.LargeBinary(), "VARBINARY"),
            (types.VARBINARY(), "VARBINARY"),
            (types.Float(), "REAL"),
            (types.REAL(), "REAL"),
            (types.Double(), "DOUBLE"),
            (types.Numeric(10, 2), "DECIMAL(10, 2)"),
            (types.ARRAY(String), "ARRAY(VARCHAR)"),
            (AthenaMap(String, Integer), "MAP(VARCHAR, INTEGER)"),
            (AthenaStruct(("name", String)), "ROW(name VARCHAR)"),
            (Integer().with_variant(String(50), "awsathena"), "VARCHAR"),
            (Integer().with_variant(Float(), "awsathena"), "REAL"),
            (String().with_variant(Integer(), "awsathena"), "INTEGER"),
            (String().with_variant(Integer(), "postgresql"), "VARCHAR"),
            (decorated(String()).with_variant(Float(), "awsathena"), "REAL"),
            (
                types.DateTime().with_variant(AthenaTimestamp(precision=3), "awsathena"),
                "TIMESTAMP(3)",
            ),
            (types.ARRAY(String().with_variant(Integer(), "awsathena")), "ARRAY(INTEGER)"),
            (
                types.ARRAY(types.DateTime().with_variant(AthenaTimestamp(3), "awsathena")),
                "ARRAY(TIMESTAMP(3))",
            ),
            (
                AthenaMap(String, decorated(String().with_variant(Integer(), "awsathena"))),
                "MAP(VARCHAR, INTEGER)",
            ),
        ],
    )
    def test_cast_resolves_variants_and_decorators(self, type_, expected):
        for target in (type_, decorated(type_), decorated(decorated(type_))):
            assert self._compile_sql(cast(column("col"), target)) == f"CAST(col AS {expected})"

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            (
                AthenaStruct(("name", String), ("age", Integer)),
                "ROW(name VARCHAR, age INTEGER)",
            ),
            (
                AthenaStruct(
                    ("personal", AthenaStruct(("name", String), ("age", Integer))),
                    ("scores", types.ARRAY(Integer)),
                    ("attrs", AthenaMap(String, String)),
                ),
                "ROW(personal ROW(name VARCHAR, age INTEGER), scores ARRAY(INTEGER), "
                "attrs MAP(VARCHAR, VARCHAR))",
            ),
            (
                AthenaMap(String, AthenaStruct(("value", String), ("count", Integer))),
                "MAP(VARCHAR, ROW(value VARCHAR, count INTEGER))",
            ),
            (
                AthenaMap(String, AthenaMap(Integer, AthenaStruct(("n", Integer)))),
                "MAP(VARCHAR, MAP(INTEGER, ROW(n INTEGER)))",
            ),
            (
                types.ARRAY(AthenaMap(String, AthenaStruct(("n", Integer)))),
                "ARRAY(MAP(VARCHAR, ROW(n INTEGER)))",
            ),
            (
                AthenaStruct(("tags", AthenaMap(String, types.ARRAY(Integer)))),
                "ROW(tags MAP(VARCHAR, ARRAY(INTEGER)))",
            ),
        ],
    )
    def test_complex_cast_keeps_dml_syntax(self, type_, expected):
        assert self._compile_sql(cast(column("col"), type_)) == f"CAST(col AS {expected})"

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            (types.JSON(), "JSON"),
            (types.ARRAY(types.JSON), "ARRAY(JSON)"),
            (AthenaMap(String, types.JSON), "MAP(VARCHAR, JSON)"),
            (types.CLOB(), "VARCHAR"),
        ],
    )
    def test_cast_renders_types_rejected_or_respelled_in_ddl(self, type_, expected):
        assert self._compile_sql(cast(column("col"), type_)) == f"CAST(col AS {expected})"

    @pytest.mark.parametrize(
        ("base", "expected"),
        [
            (types.String, "VARCHAR"),
            (types.LargeBinary, "VARBINARY"),
            (types.Float, "REAL"),
            (types.Double, "DOUBLE"),
            (types.DateTime, "TIMESTAMP(6)"),
        ],
    )
    @pytest.mark.parametrize("visit_name", ["pyathena_custom", "DATE", "INTEGER", "JSON"])
    def test_cast_renders_subclass_by_base_class(self, base, expected, visit_name):
        # oracle.DATE, for example, subclasses DateTime with the visit name DATE.
        type_ = type("Custom", (base,), {"__visit_name__": visit_name})()
        assert self._compile_sql(cast(column("col"), type_)) == f"CAST(col AS {expected})"
        assert self._compile_sql(cast(column("col"), types.ARRAY(type_))) == (
            f"CAST(col AS ARRAY({expected}))"
        )

    def test_cast_applies_compilation_rule_of_decorator(self):
        class _Wide(types.TypeDecorator):
            impl = types.Integer
            cache_ok = True

        @compiles(_Wide, "awsathena")
        def _compile_wide(type_, compiler, **kw):
            return "BIGINT"

        assert self._compile_sql(cast(column("col"), _Wide())) == "CAST(col AS BIGINT)"
        # Element types render their resolved implementation.
        assert self._compile_sql(cast(column("col"), types.ARRAY(_Wide()))) == (
            "CAST(col AS ARRAY(INTEGER))"
        )

    def test_array_bind_rejects_decorated_numeric_without_precision(self):
        class _Amount(types.TypeDecorator):
            impl = types.Numeric
            cache_ok = True

        @compiles(_Amount, "awsathena")
        def _compile_amount(type_, compiler, **kw):
            return "DECIMAL"

        with pytest.raises(exc.CompileError, match="explicit Numeric precision"):
            self._compile_sql(select(literal([Decimal("1.23")], AthenaArray(_Amount()))))

    def test_array_bind_rejects_numeric_subclass_without_precision(self):
        class _Money(types.Numeric):
            __visit_name__ = "pyathena_money"
            cache_ok = True

        @compiles(_Money, "awsathena")
        def _compile_money(type_, compiler, **kw):
            return "DECIMAL"

        with pytest.raises(exc.CompileError, match="explicit Numeric precision"):
            self._compile_sql(select(literal([Decimal("1.23")], AthenaArray(_Money()))))

    def test_array_assignment_rejects_unknown_value_type(self):
        items = Table(
            "items",
            MetaData(),
            Column(
                "a",
                AthenaArray(types.NullType()).with_variant(AthenaArray(Integer), "awsathena"),
            ),
        )
        with pytest.raises(exc.CompileError, match="explicit element type"):
            items.update().values({items.c.a[1]: 1}).compile(dialect=self.dialect)

    @pytest.mark.parametrize(
        "type_", [AthenaStruct(), types.ARRAY(AthenaStruct()), AthenaMap(String, AthenaStruct())]
    )
    def test_cast_to_empty_struct_raises(self, type_):
        with pytest.raises(exc.CompileError, match="ROW requires at least one field"):
            self._compile_sql(cast(column("col"), type_))

    def test_timestamp_precision_applies_to_compared_values(self):
        col = column("col", AthenaTimestamp(precision=3))
        value = datetime(2012, 10, 15, 12, 57, 18, 789999)
        assert self._compile_sql(select(col).where(col == value)) == (
            "SELECT col \nWHERE col = TIMESTAMP '2012-10-15 12:57:18.789'"
        )
        bound = select(col).where(col == value).compile(dialect=self.dialect).binds["col_1"]
        processor = bound.type.dialect_impl(self.dialect).bind_processor(self.dialect)
        assert processor(bound.value) == datetime(2012, 10, 15, 12, 57, 18, 789000)

    def test_array_slice_fallback_keeps_bare_timestamp(self):
        items = column("items", types.ARRAY(types.DateTime))
        sql = str(select(items[2:3:1]).compile(dialect=self.dialect))
        assert "CAST(ARRAY[] AS ARRAY(TIMESTAMP))" in sql

    def test_timestamp_precision_in_cache_key(self):
        value = datetime(2012, 10, 15, 12, 57, 18, 789999)
        millis = select(literal(value, AthenaTimestamp(precision=3), literal_execute=True))
        micros = select(literal(value, AthenaTimestamp(precision=6), literal_execute=True))
        assert millis._generate_cache_key() != micros._generate_cache_key()

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [(types.Date, "DATE '2012-10-15 10%%'"), (types.DateTime, "TIMESTAMP '2012-10-15 10%%'")],
    )
    def test_temporal_string_literal_doubles_percent(self, type_, expected):
        assert self._compile_sql(select(literal("2012-10-15 10%", type_))) == (
            f"SELECT {expected} AS anon_1"
        )

    @pytest.mark.parametrize("name", DIFFICULT_PARAMETER_NAMES)
    def test_difficult_expanding_bind_parameter_name(self, name):
        id_ = column("id", Integer)
        stmt = select(id_).where(id_.in_(bindparam(name, value=[1, 2])))
        assert executed_sql(stmt, {name: [4, 1]}).endswith("WHERE id IN (4, 1)")

    def test_like_pattern_is_not_truncated(self):
        # A pattern that looks like a pyformat placeholder is a plain value.
        stmt = select(column("x", String)).where(column("x", String).like("%(x)s"))
        assert executed_sql(stmt).endswith("WHERE x LIKE '%(x)s'")

    @pytest.mark.parametrize(
        ("cursor_kwargs", "expected"),
        [(None, "default"), ({"schema_name": "tenant"}, "tenant")],
        ids=["default_database", "cursor_kwargs_schema"],
    )
    def test_schema_translate_map_none_names_cursor_database(self, cursor_kwargs, expected):
        # A None target names the database that the engine's first connection runs
        # unqualified statements in.
        engine, calls = recording_engine(cursor_kwargs=cursor_kwargs)
        table = Table("events", MetaData(schema="logical"), Column("id", Integer))
        with engine.connect().execution_options(schema_translate_map={"logical": None}) as conn:
            conn.execute(select(table.c.id))

        ((_, operation, _),) = calls
        assert " ".join(operation.split()) == f"SELECT {expected}.events.id FROM {expected}.events"

    @pytest.mark.parametrize(
        ("aliases", "hint", "expected"),
        [
            (("a",), "FOR VERSION AS OF 1", " FOR VERSION AS OF 1 AS a"),
            (("a",), "FOR SYSTEM_VERSION AS OF 1", " FOR SYSTEM_VERSION AS OF 1 AS a"),
            (
                ("a",),
                "FOR TIMESTAMP AS OF current_timestamp",
                " FOR TIMESTAMP AS OF current_timestamp AS a",
            ),
            (
                ("a",),
                "FOR SYSTEM_TIME AS OF current_timestamp",
                " FOR SYSTEM_TIME AS OF current_timestamp AS a",
            ),
            (("a",), "for version as of 1", " for version as of 1 AS a"),
            (("a",), " FOR VERSION AS OF 1", "  FOR VERSION AS OF 1 AS a"),
            (("a",), "FOR\nVERSION\tAS  OF 1", " FOR\nVERSION\tAS  OF 1 AS a"),
            (("a", "b"), "FOR VERSION AS OF 1", " FOR VERSION AS OF 1 AS b"),
            (("a",), "TABLESAMPLE BERNOULLI (50)", " AS a TABLESAMPLE BERNOULLI (50)"),
            (("a",), _VersionHint.VERSION, " FOR VERSION AS OF 1 AS a"),
        ],
        ids=[
            "version",
            "system_version",
            "timestamp",
            "system_time",
            "lower_case",
            "leading_whitespace",
            "whitespace_between_keywords",
            "nested_alias",
            "other_hint_follows_alias",
            "str_enum",
        ],
    )
    def test_time_travel_hint_precedes_alias(self, aliases, hint, expected):
        from_ = Table("Weird AS Table", MetaData(), Column("id", Integer), schema="My Schema")
        for alias in aliases:
            from_ = from_.alias(alias)
        statement = select(from_.c.id).with_hint(from_, hint)
        assert self._compile_sql(statement).endswith(
            f'\nFROM "My Schema"."Weird AS Table"{expected}'
        )

    def test_time_travel_hint_of_orm_alias_precedes_alias(self):
        base = declarative_base()

        class Event(base):
            __tablename__ = "events"
            id = Column(Integer, primary_key=True)

        event = aliased(Event, name="a")
        statement = select(event.id).with_hint(event, "FOR VERSION AS OF 1")
        assert self._compile_sql(statement).endswith("\nFROM events FOR VERSION AS OF 1 AS a")

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("events", 'events FOR VERSION AS OF 1 AS events_1, "My Schema".events'),
            (
                "Weird AS Table",
                '"Weird AS Table" FOR VERSION AS OF 1 AS "Weird_AS_Table_1", '
                '"My Schema"."Weird AS Table"',
            ),
        ],
        ids=["plain", "quoted_with_as"],
    )
    def test_time_travel_hint_precedes_generated_alias(self, name, expected):
        # SQLAlchemy aliases a table without a schema that shares its name with
        # a table with a schema.
        table = Table(name, MetaData(), Column("id", Integer))
        other = Table(name, MetaData(), Column("id", Integer), schema="My Schema")
        statement = select(table.c.id, other.c.id).with_hint(table, "FOR VERSION AS OF 1")
        assert self._compile_sql(statement).endswith(f"\nFROM {expected}")

    @pytest.mark.parametrize("name", ["BASIC", "my AS t"])
    def test_time_travel_hint_of_unaliased_table_with_as_in_name(self, name):
        table = Table(name, MetaData(), Column("id", Integer))
        statement = select(table.c.id).with_hint(table, "FOR VERSION AS OF 1")
        assert self._compile_sql(statement).endswith(f'\nFROM "{name}" FOR VERSION AS OF 1')

    @pytest.mark.parametrize(
        ("kind", "expected"),
        [
            (
                "subquery",
                "SELECT x.id FROM (SELECT events.id AS id FROM events) AS x FOR VERSION AS OF 1",
            ),
            (
                "lateral",
                "SELECT x.id FROM LATERAL (SELECT events.id AS id FROM events) AS x "
                "FOR VERSION AS OF 1",
            ),
        ],
        ids=["subquery", "lateral"],
    )
    def test_time_travel_hint_of_subquery_is_not_applied_to_its_tables(self, kind, expected):
        table = Table("events", MetaData(), Column("id", Integer))
        subquery = getattr(select(table.c.id), kind)("x")
        statement = select(subquery.c.id).with_hint(subquery, "FOR VERSION AS OF 1")
        assert " ".join(self._compile_sql(statement).split()) == expected

    def test_time_travel_hint_under_appending_hook(self):
        # A compiler hook after the Athena compiler in the MRO that appends text
        # to every rendered table and alias. A SELECT appends it after the hint
        # is placed; an UPDATE target is rendered with it first, so the hint
        # stays after it.
        class AppendingHooks(SQLCompiler):
            def visit_table(self, table, **kw):
                return f"{super().visit_table(table, **kw)} /* table */"

            def visit_alias(self, alias, **kw):
                return f"{super().visit_alias(alias, **kw)} /* alias */"

        class HookedCompiler(self.dialect.statement_compiler, AppendingHooks):
            pass

        table = Table("events", MetaData(), Column("id", Integer))
        alias = table.alias("a")
        statement = select(alias.c.id).with_hint(alias, "FOR VERSION AS OF 1")
        assert HookedCompiler(self.dialect, statement).string.endswith(
            "\nFROM events /* table */ FOR VERSION AS OF 1 AS a /* alias */"
        )
        statement = update(alias).values(id=1).with_hint("FOR VERSION AS OF 1")
        assert HookedCompiler(self.dialect, statement).string.startswith(
            "UPDATE events /* table */ AS a /* alias */ FOR VERSION AS OF 1 SET "
        )
        statement = update(table).values(id=1).with_hint("FOR VERSION AS OF 1")
        assert HookedCompiler(self.dialect, statement).string.startswith(
            "UPDATE events /* table */ FOR VERSION AS OF 1 SET "
        )

    @pytest.mark.parametrize(
        ("name", "schema", "rendering"),
        [
            ("events", None, "events_archive"),
            ("events", None, "events_archive AS events"),
            # SQLCompiler cannot render a schema name with square brackets under
            # schema_translate_map (CompileError) or an int name (AttributeError).
            # It cannot render an empty name on SQLAlchemy 2.0 (IndexError), and
            # renders it as "" on 2.1, which the hooked text does not start with.
            ("events", "tenant[1]", '"events AS archive"'),
            ("", None, "events AS archive"),
            (1, None, "events AS archive"),
            ("events", None, "events AS "),
        ],
        ids=[
            "renamed",
            "aliased",
            "unrenderable_schema",
            "empty_name",
            "non_string_name",
            "as_without_name",
        ],
    )
    def test_time_travel_hint_of_table_renamed_by_hook(self, name, schema, rendering):
        # A compiler hook that renders the table under another name and formats
        # its hint, as SQLCompiler.visit_table() does. The hint keeps
        # SQLAlchemy's placement after the text.
        class RenamingHooks(SQLCompiler):
            def visit_table(self, table, asfrom=False, iscrud=False, fromhints=None, **kw):
                text = rendering
                if fromhints and table in fromhints:
                    text = self.format_from_hint_text(text, table, fromhints[table], iscrud)
                return text

        class HookedCompiler(self.dialect.statement_compiler, RenamingHooks):
            pass

        # Table() converts a name to a string; table() keeps it.
        from_ = (
            Table(name, MetaData(), Column("id", Integer), schema=schema)
            if isinstance(name, str)
            else table(name, column("id"))
        )
        statement = (
            select(literal_column("1")).select_from(from_).with_hint(from_, "FOR VERSION AS OF 1")
        )
        compiler = HookedCompiler(
            self.dialect, statement, schema_translate_map={"other": "physical"}
        )
        assert compiler.string.endswith(f"\nFROM {rendering} FOR VERSION AS OF 1")

    @pytest.mark.parametrize(
        "name", [UserString("events"), _StrProxy("events")], ids=["user_string", "str_proxy"]
    )
    def test_time_travel_hint_of_hooked_table_keeps_quoting_cache(self, name):
        # A compiler hook that renders a table whose name is not a str. Quoting
        # that name to compare it would cache it in the identifier preparer,
        # which then returns it for the table named "events".
        class RenamingHooks(SQLCompiler):
            def visit_table(self, table, asfrom=False, iscrud=False, fromhints=None, **kw):
                if type(table.name) is str:
                    return super().visit_table(
                        table, asfrom=asfrom, iscrud=iscrud, fromhints=fromhints, **kw
                    )
                text = "physical AS archive"
                if fromhints and table in fromhints:
                    text = self.format_from_hint_text(text, table, fromhints[table], iscrud)
                return text

        dialect = AthenaDialect()

        class HookedCompiler(dialect.statement_compiler, RenamingHooks):
            pass

        hooked = table(name, column("id"))
        statement = (
            select(literal_column("1"))
            .select_from(hooked, table("events", column("id")))
            .with_hint(hooked, "FOR VERSION AS OF 1")
        )
        assert HookedCompiler(dialect, statement).string.endswith(
            "\nFROM physical AS archive FOR VERSION AS OF 1, events"
        )

    # SQLCompiler cannot render an int name, and renders a UserString name as a
    # UserString.
    @pytest.mark.parametrize("name", [1, UserString("archive")], ids=["int", "user_string"])
    def test_time_travel_hint_of_alias_named_by_hook(self, name):
        # A compiler hook that names an alias whose name is not a str. The
        # hint keeps SQLAlchemy's placement after the text.
        class NamingHooks(SQLCompiler):
            def visit_alias(self, alias, ashint=False, fromhints=None, **kw):
                if ashint:
                    return "archive"
                text = "events AS archive"
                if fromhints and alias in fromhints:
                    text = self.format_from_hint_text(text, alias, fromhints[alias], False)
                return text

        dialect = AthenaDialect()

        class HookedCompiler(dialect.statement_compiler, NamingHooks):
            pass

        alias = table("events", column("id")).alias(name)
        statement = (
            select(literal_column("1")).select_from(alias).with_hint(alias, "FOR VERSION AS OF 1")
        )
        assert HookedCompiler(dialect, statement).string.endswith(
            "\nFROM events AS archive FOR VERSION AS OF 1"
        )
        # The name was not quoted to compare it, which would cache it in the
        # identifier preparer for the table named "archive".
        statement = select(literal_column("1")).select_from(table("archive", column("id")))
        assert dialect.statement_compiler(dialect, statement).string.endswith("\nFROM archive")

    def test_none_hint_of_dml_target_renders_no_hint(self):
        # A DML hint of None renders nothing, as SQLCompiler does.
        table_ = Table("events", MetaData(), Column("id", Integer))
        statement = update(table_).values(id=1).with_hint(None)
        assert self._compile_sql(statement) == "UPDATE events SET id=1"

    @pytest.mark.parametrize("hint", [UserString(""), b""], ids=["user_string", "bytes"])
    def test_empty_hint_that_is_not_a_string_renders_no_hint(self, hint):
        # An empty hint that is not a string, unlike SQLAlchemy's annotation,
        # renders nothing, as SQLCompiler does.
        table_ = Table("events", MetaData(), Column("id", Integer))
        statement = select(table_.c.id).with_hint(table_, hint)
        assert self._compile_sql(statement).endswith("\nFROM events")

    def test_hint_that_only_passes_isinstance_is_not_read(self):
        # A mock that isinstance() takes for a str is not read as a hint.
        hint = MagicMock(spec=str)
        hint.upper.side_effect = AssertionError("the hint was read")
        hint.rpartition.side_effect = AssertionError("the hint was read")
        alias = Table("events", MetaData(), Column("id", Integer)).alias("a")
        statement = update(alias).values(id=1).with_hint(hint)
        assert self._compile_sql(statement).startswith("UPDATE events AS a ")

    def test_time_travel_hint_of_generated_alias_passes_text_of_its_own(self):
        # A compiler hook after the Athena compiler in the MRO receives the
        # table part of the text it was given, as a plain str, not the
        # quoted_name that SQLCompiler renders for the table.
        received = []

        class RecordingHooks(SQLCompiler):
            def format_from_hint_text(self, sqltext, table, hint, iscrud):
                received.append((type(sqltext), sqltext))
                return super().format_from_hint_text(sqltext, table, hint, iscrud)

        class HookedCompiler(self.dialect.statement_compiler, RecordingHooks):
            pass

        table_ = Table("events", MetaData(), Column("id", Integer))
        other = Table("events", MetaData(), Column("id", Integer), schema="db")
        statement = select(table_.c.id, other.c.id).with_hint(table_, "FOR VERSION AS OF 1")
        HookedCompiler(self.dialect, statement)
        assert received == [(str, "events")]

    def test_time_travel_hint_of_dml_target_in_cte_keeps_generated_alias(self):
        # SQLAlchemy gives an UPDATE target inside a CTE the alias that it
        # generates when the SELECT also has a table of the same name with a
        # schema. The hint of a DML target keeps SQLAlchemy's placement.
        table_ = Table("events", MetaData(), Column("id", Integer))
        other = Table("events", MetaData(), Column("id", Integer), schema="db")
        cte = (
            update(table_)
            .values(id=1)
            .with_hint("FOR VERSION AS OF 1")
            .returning(table_.c.id)
            .cte("d")
        )
        statement = select(cte.c.id, other.c.id, table_.c.id)
        assert "(UPDATE events AS events_1 FOR VERSION AS OF 1 SET " in self._compile_sql(statement)

    def test_time_travel_hint_precedes_generated_alias_of_hook(self):
        # A compiler hook that renders every alias with a lower-case AS and a
        # comment that reads the alias name, including the alias that
        # SQLAlchemy generates.
        class AliasSuffixHooks(SQLCompiler):
            def get_render_as_alias_suffix(self, alias_name_text):
                return f" as {alias_name_text} /* {alias_name_text[0]} */"

        class HookedCompiler(self.dialect.statement_compiler, AliasSuffixHooks):
            pass

        table = Table("events", MetaData(), Column("id", Integer))
        other = Table("events", MetaData(), Column("id", Integer), schema="db")
        statement = select(table.c.id, other.c.id).with_hint(table, "FOR VERSION AS OF 1")
        assert HookedCompiler(self.dialect, statement).string.endswith(
            "\nFROM events FOR VERSION AS OF 1 as events_1 /* e */, db.events"
        )

    def test_time_travel_hint_of_alias_applies_schema_translate_map(self):
        engine, calls = recording_engine()
        alias = Table("events", MetaData(schema="logical"), Column("id", Integer)).alias("a")
        statement = select(alias.c.id).with_hint(alias, "FOR VERSION AS OF 1")
        with engine.connect().execution_options(schema_translate_map={"logical": "tenant"}) as conn:
            conn.execute(statement)

        ((_, operation, _),) = calls
        assert " ".join(operation.split()) == (
            "SELECT a.id FROM tenant.events FOR VERSION AS OF 1 AS a"
        )

    @pytest.mark.parametrize(
        ("shape", "hint", "expected"),
        [
            (
                "two_froms",
                "FOR VERSION AS OF 1\n-- audit",
                "SELECT count(*) AS count_1 \nFROM events FOR VERSION AS OF 1\n-- audit\n, other",
            ),
            (
                "join",
                "FOR VERSION AS OF 1 -- audit",
                "SELECT events.id \nFROM events FOR VERSION AS OF 1 -- audit\n "
                "JOIN other ON events.id = other.id",
            ),
            (
                "alias",
                "FOR VERSION AS OF 1 -- audit",
                "SELECT count(*) AS count_1 \n"
                "FROM events FOR VERSION AS OF 1 -- audit\n AS a, other",
            ),
            (
                "generated_alias",
                "FOR VERSION AS OF 1 -- audit",
                "SELECT events_1.id, db.events.id AS id_1 \n"
                "FROM events FOR VERSION AS OF 1 -- audit\n AS events_1, db.events",
            ),
            (
                "subquery",
                "FOR VERSION AS OF 1 -- audit",
                "SELECT anon_1.id \nFROM (SELECT events.id AS id \n"
                "FROM events FOR VERSION AS OF 1 -- audit\n) AS anon_1",
            ),
            (
                "delete",
                "-- audit",
                "DELETE FROM events -- audit\n WHERE events.id = 1",
            ),
            (
                "update",
                "-- audit",
                "UPDATE events -- audit\n SET id=2 WHERE events.id = 1",
            ),
            (
                # Recognition reads the hint as given: quoted_name keeps the
                # case of quote=True in upper(), so the hint follows the alias.
                "alias",
                quoted_name("for version as of 1 -- audit", True),
                "SELECT count(*) AS count_1 \n"
                "FROM events AS a for version as of 1 -- audit\n, other",
            ),
            (
                "two_froms",
                "FOR VERSION AS OF 1 -- audit\r",
                "SELECT count(*) AS count_1 \nFROM events FOR VERSION AS OF 1 -- audit\r\n, other",
            ),
            (
                "two_froms",
                "FOR VERSION AS OF 1 -- audit\n",
                "SELECT count(*) AS count_1 \nFROM events FOR VERSION AS OF 1 -- audit\n, other",
            ),
            (
                "two_froms",
                "FOR VERSION AS OF 1 -- audit\n/* note */",
                "SELECT count(*) AS count_1 \n"
                "FROM events FOR VERSION AS OF 1 -- audit\n/* note */, other",
            ),
        ],
        ids=[
            "two_froms",
            "join",
            "alias",
            "generated_alias",
            "subquery",
            "delete",
            "update",
            "quoted_name_keeps_recognition",
            "comment_before_carriage_return",
            "ended_by_line_break",
            "comment_on_earlier_line",
        ],
    )
    def test_hint_ending_with_line_comment_ends_its_line(self, shape, hint, expected):
        events = Table("events", MetaData(), Column("id", Integer))
        other = Table("other", MetaData(), Column("id", Integer))
        alias = events.alias("a")
        statements = {
            "two_froms": lambda: select(func.count())
            .select_from(events, other)
            .with_hint(events, hint),
            "join": lambda: select(events.c.id)
            .join(other, events.c.id == other.c.id)
            .with_hint(events, hint),
            "alias": lambda: select(func.count()).select_from(alias, other).with_hint(alias, hint),
            # SQLAlchemy aliases a table without a schema that shares its name
            # with a table with a schema.
            "generated_alias": lambda: select(
                events.c.id,
                Table("events", MetaData(), Column("id", Integer), schema="db").c.id,
            ).with_hint(events, hint),
            "subquery": lambda: select(events.c.id).with_hint(events, hint).subquery().select(),
            "delete": lambda: delete(events).where(events.c.id == 1).with_hint(hint),
            "update": lambda: update(events).values(id=2).where(events.c.id == 1).with_hint(hint),
        }
        statement = statements[shape]()
        assert self._compile_sql(statement) == expected

    @pytest.mark.parametrize(
        ("hints", "expected"),
        [
            (
                ["-- first", "-- second"],
                "SELECT events.id \nFROM events -- first\n -- second\n "
                "UNION ALL SELECT other.id \nFROM other",
            ),
            (
                ["/* first */", "-- second"],
                "SELECT events.id \nFROM events /* first */ -- second\n "
                "UNION ALL SELECT other.id \nFROM other",
            ),
        ],
        ids=["line_comments", "block_comment_then_line_comment"],
    )
    def test_statement_hint_ending_with_line_comment_ends_its_line(self, hints, expected):
        events = Table("events", MetaData(), Column("id", Integer))
        other = Table("other", MetaData(), Column("id", Integer))
        first = select(events.c.id)
        for hint in hints:
            first = first.with_statement_hint(hint)
        statement = union_all(first, select(other.c.id))
        assert self._compile_sql(statement) == expected


class TestAthenaDDLCompiler:
    """Compile-only (no AWS) tests for the DDL compiler.

    Covers column type rendering in CREATE TABLE, where STRUCT and nested MAP
    types use Hive syntax, S3 Tables support, and identifier quoting, which
    follows Trino for views and CREATE TABLE AS.

    S3 Tables are queried by setting the connection ``catalog_name`` to
    ``s3tablescatalog/<table-bucket>`` and using the namespace as the table
    schema (a two-part ``namespace.table`` identifier). They use managed
    storage, so CREATE TABLE emits only TBLPROPERTIES (no LOCATION, ROW FORMAT,
    or STORED AS clauses).
    """

    def _s3tables_dialect(self, **connect_opts):
        dialect = AthenaDialect()
        dialect._connect_options = {
            "catalog_name": "s3tablescatalog/bucket",
            "schema_name": "pyathena",
            **connect_opts,
        }
        return dialect

    def _ddl(self, *columns):
        table = Table(
            "events",
            MetaData(schema="analytics"),
            *columns,
            awsathena_location="s3://bucket/events/",
            awsathena_file_format="PARQUET",
        )
        return str(CreateTable(table).compile(dialect=AthenaDialect()))

    @pytest.mark.parametrize(
        ("schema", "schema_translate_map", "expected_table", "expected_location"),
        [
            ("logical", {"logical": "tenant"}, "tenant.events", "tenant"),
            (None, {None: "tenant"}, "tenant.events", "tenant"),
            # The translated name keeps the DDL quoting rules and reserved words.
            ("logical", {"logical": "external"}, "`external`.events", "external"),
            ("other", {"logical": "tenant"}, "other.events", "other"),
        ],
    )
    def test_ddl_applies_schema_translate_map(
        self, schema, schema_translate_map, expected_table, expected_location
    ):
        engine, calls = recording_engine(query="s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F")
        table = Table("events", MetaData(schema=schema), Column("id", Integer))
        with engine.connect().execution_options(schema_translate_map=schema_translate_map) as conn:
            conn.execute(CreateTable(table))
            conn.execute(DropTable(table))

        (_, create, _), (_, drop, _) = calls
        assert f"CREATE EXTERNAL TABLE {expected_table} (" in create
        assert f"LOCATION 's3://bucket/path/{expected_location}/events/'" in create
        assert drop.strip() == f"DROP TABLE {expected_table}"

    @requires_create_view
    @pytest.mark.parametrize(("name", "expected"), TRINO_QUOTED_NAMES)
    def test_trino_ddl_quotes_names_with_double_quotes(self, name, expected):
        # Athena parses CREATE VIEW and CREATE TABLE AS with Trino, which
        # rejects backticks.
        statement = select(Table("source", MetaData(), Column("id", Integer)).c.id)
        dialect = AthenaDialect()
        view = CreateView(statement, name)
        assert str(view.compile(dialect=dialect)).startswith(f"CREATE VIEW {expected} AS ")
        ctas = statement.into(name)
        assert str(ctas.compile(dialect=dialect)).startswith(f"CREATE TABLE {expected} AS ")

    @pytest.mark.parametrize(("name", "expected"), TRINO_QUOTED_NAMES)
    def test_trino_drop_view_quotes_names_with_double_quotes(self, name, expected):
        # Athena parses DROP VIEW with Trino, which rejects backticks.
        view = Table(name, MetaData(), Column("id", Integer))
        sql = str(DropView(view).compile(dialect=AthenaDialect()))
        assert sql.strip() == f"DROP VIEW {expected}"

    @requires_create_view
    def test_ctas_properties(self):
        source = Table("source", MetaData(), Column("id", Integer), Column("dt", String))
        ctas = CreateTableAs(
            select(source.c.id, source.c.dt),
            "copy",
            awsathena_properties={
                "format": "TEXTFILE",
                "field_delimiter": "'",
                "external_location": "s3://bucket/a%b\\c/",
                "is_external": True,
                "bucket_count": 3,
                "bucketed_by": ("id",),
                "partitioned_by": ["dt"],
            },
        )
        engine, calls = recording_engine()
        with engine.connect() as conn:
            conn.execute(ctas)
        ((_, operation, parameters),) = calls
        # Trino literals: a quote is doubled and a backslash is not escaped.
        assert DefaultParameterFormatter().format(operation, parameters).strip() == (
            "CREATE TABLE copy WITH (format = 'TEXTFILE', field_delimiter = '''', "
            "external_location = 's3://bucket/a%b\\c/', is_external = true, bucket_count = 3, "
            "bucketed_by = ARRAY['id'], partitioned_by = ARRAY['dt']) "
            "AS SELECT source.id, source.dt \nFROM source"
        )

    @requires_create_view
    def test_ctas_properties_set_after_into(self):
        metadata = MetaData()
        source = Table("source", MetaData(), Column("id", Integer))
        ctas = select(source.c.id).into("copy", metadata=metadata)
        ctas.dialect_kwargs["awsathena_properties"] = {
            "table_type": "ICEBERG",
            "is_external": False,
        }
        engine, calls = recording_engine()
        metadata.create_all(engine, checkfirst=False)
        ((_, sql, _),) = calls
        assert sql.strip().startswith(
            "CREATE TABLE copy WITH (table_type = 'ICEBERG', is_external = false) AS SELECT"
        )

    @requires_create_view
    @pytest.mark.parametrize("value", [None, 1.5, ["dt", None]])
    def test_ctas_property_of_unsupported_type_raises(self, value):
        source = Table("source", MetaData(), Column("id", Integer))
        ctas = CreateTableAs(select(source.c.id), "copy", awsathena_properties={"format": value})
        with pytest.raises(exc.CompileError, match="CREATE TABLE AS property `format`"):
            ctas.compile(dialect=AthenaDialect())

    @requires_create_view
    def test_trino_ddl_applies_schema_translate_map(self):
        engine, calls = recording_engine()
        source = Table("source", MetaData(schema="src"), Column("id", Integer))
        view = CreateView(select(source.c.id), "events", schema="dst")
        translate_map = {"src": "my src", "dst": "my-dst"}
        with engine.connect().execution_options(schema_translate_map=translate_map) as conn:
            conn.execute(view)
            conn.execute(select(source.c.id).into("copy", schema="dst"))

        create_view, create_ctas = (sql.strip() for _, sql, _ in calls)
        body = 'SELECT "my src".source.id \nFROM "my src".source'
        assert create_view == f'CREATE VIEW "my-dst".events AS {body}'
        assert create_ctas == f'CREATE TABLE "my-dst".copy AS {body}'

    def test_trino_drop_view_applies_schema_translate_map(self):
        engine, calls = recording_engine()
        view = Table("events", MetaData(schema="dst"), Column("id", Integer))
        with engine.connect().execution_options(schema_translate_map={"dst": "my-dst"}) as conn:
            conn.execute(DropView(view))

        ((_, drop_view, _),) = calls
        assert drop_view.strip() == 'DROP VIEW "my-dst".events'

    @pytest.mark.parametrize(
        ("schema", "schema_translate_map", "cursor_kwargs", "expected_table", "expected_location"),
        [
            ("logical", {"logical": None}, None, "default.events", "default"),
            ("logical", {"logical": None}, {"schema_name": "tenant"}, "tenant.events", "tenant"),
            (None, None, {"schema_name": "tenant"}, "events", "tenant"),
        ],
        ids=["none_target_default", "none_target_cursor_kwargs", "unqualified_cursor_kwargs"],
    )
    def test_ddl_default_schema_names_cursor_database(
        self, schema, schema_translate_map, cursor_kwargs, expected_table, expected_location
    ):
        # The default location of a table mapped to None or left without a schema
        # names the database of the engine's first connection, even when it
        # differs from the URL database.
        engine, calls = recording_engine(
            query="s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F", cursor_kwargs=cursor_kwargs
        )
        table = Table("events", MetaData(schema=schema), Column("id", Integer))
        with engine.connect().execution_options(schema_translate_map=schema_translate_map) as conn:
            conn.execute(CreateTable(table))
            conn.execute(DropTable(table))

        (_, create, _), (_, drop, _) = calls
        assert f"CREATE EXTERNAL TABLE {expected_table} (" in create
        assert f"LOCATION 's3://bucket/path/{expected_location}/events/'" in create
        assert drop.strip() == f"DROP TABLE {expected_table}"

    def test_create_table_location_is_escaped(self):
        table = Table(
            "events",
            MetaData(),
            Column("id", Integer),
            awsathena_location="s3://bucket/o'brien\\x%20y\t\n/",
        )
        assert r"LOCATION 's3://bucket/o\'brien\\x%20y\t\n/'" in executed_sql(CreateTable(table))

    @pytest.mark.parametrize(
        ("option", "clause"),
        [
            ("awsathena_serdeproperties", "WITH SERDEPROPERTIES"),
            ("awsathena_tblproperties", "TBLPROPERTIES"),
        ],
    )
    def test_create_table_dict_properties_are_escaped(self, option, clause):
        table = Table(
            "events",
            MetaData(),
            Column("id", Integer),
            awsathena_location="s3://bucket/events/",
            awsathena_row_format="SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'",
            **{option: {"it's %": "a\\b\t100%\n", "skip.header.line.count": 1}},
        )
        expected = "\n".join(
            [
                f"{clause} (",
                "\t" + r"'it\'s %' = 'a\\b\t100%\n',",
                "\t'skip.header.line.count' = '1'",
                ")",
            ]
        )
        assert expected in executed_sql(CreateTable(table))

    def test_create_table_compression_is_escaped(self):
        table = Table(
            "events",
            MetaData(),
            Column("id", Integer),
            awsathena_location="s3://bucket/events/",
            awsathena_file_format="PARQUET",
            awsathena_compression="it's\\%",
        )
        assert r"'parquet.compression' = 'it\'s\\%'" in executed_sql(CreateTable(table))

    def test_create_table_s3tables_catalog_omits_location(self):
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            Column("name", String),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = str(CreateTable(table).compile(dialect=self._s3tables_dialect()))
        assert "CREATE TABLE pyathena.tbl (" in ddl
        assert "CREATE EXTERNAL TABLE" not in ddl
        assert "LOCATION" not in ddl
        assert "'table_type' = 'ICEBERG'" in ddl

    def test_create_table_s3tables_partition_transform(self):
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            Column("dt", Date, awsathena_partition=True, awsathena_partition_transform="day"),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = str(CreateTable(table).compile(dialect=self._s3tables_dialect()))
        assert "PARTITIONED BY (" in ddl
        assert "day(dt)" in ddl
        assert "LOCATION" not in ddl

    def test_create_iceberg_table_without_s3tables_catalog_requires_location(self):
        # Regression: an Iceberg table on a non-S3-Tables catalog still needs a location.
        table = Table(
            "tbl",
            MetaData(schema="some_db"),
            Column("id", Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        with pytest.raises(exc.CompileError, match="location of the table should be specified"):
            CreateTable(table).compile(dialect=AthenaDialect())

    def test_create_table_s3tables_catalog_case_insensitive(self):
        # Athena resolves catalog names case-insensitively, so detection must too.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        dialect = self._s3tables_dialect(catalog_name="S3TablesCatalog/bucket")
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert "LOCATION" not in ddl

    @pytest.mark.parametrize(
        "tblproperties",
        [
            None,
            # Mentioning "iceberg" outside the table_type value does not make an
            # Iceberg table.
            {"table_type": "HIVE", "note": "iceberg migration"},
        ],
    )
    def test_create_table_s3tables_non_iceberg_raises(self, tblproperties):
        # S3 Tables support only Iceberg tables; a missing table_type must fail at
        # compile time instead of emitting CREATE EXTERNAL TABLE without LOCATION.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_tblproperties=tblproperties,
        )
        with pytest.raises(exc.CompileError):
            CreateTable(table).compile(dialect=self._s3tables_dialect())

    def test_create_table_s3tables_explicit_location_raises(self):
        # An explicit awsathena_location conflicts with managed storage and must not
        # be silently discarded.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        with pytest.raises(exc.CompileError, match="managed storage"):
            CreateTable(table).compile(dialect=self._s3tables_dialect())

    @pytest.mark.parametrize(
        ("tblproperties", "is_iceberg"),
        [
            ({"table_type": "ICEBERG"}, True),
            ({"TABLE_TYPE": "iceberg", "format": "parquet"}, True),
            ({"table_type": "HIVE"}, False),
            ({"table_type": "HIVE", "note": "iceberg migration"}, False),
            ({"comment_iceberg": "x", "table_type_note": "y"}, False),
            ({"note": "table_type iceberg"}, False),
            ("'table_type'='ICEBERG'", True),
            ("\t'format' = 'parquet',\n\t'table_type' = 'iceberg'", True),
            ("'table_type'=\"ICEBERG\"", True),
            ('"table_type"="ICEBERG"', True),
            ("'table_type'='HIVE','note'='iceberg migration'", False),
            ("'note'='\\'table_type\\'=\\'iceberg\\''", False),
            ("'table_type'='HIVE','note'=\"'table_type'='ICEBERG'\"", False),
            ("'note'=\"it's\",'table_type'='ICEBERG'", True),
        ],
    )
    def test_create_table_iceberg_requires_table_type_iceberg(self, tblproperties, is_iceberg):
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
            awsathena_tblproperties=tblproperties,
        )
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert ddl.strip().startswith("CREATE TABLE" if is_iceberg else "CREATE EXTERNAL TABLE")

    @pytest.mark.parametrize(
        ("tblproperties", "is_iceberg"),
        [
            ("'table_type'='ICEBERG'", True),
            ("'table_type'=\"ICEBERG\"", True),
            ("'table_type'='HIVE','note'='iceberg migration'", False),
        ],
    )
    def test_create_table_iceberg_from_connection_tblproperties(self, tblproperties, is_iceberg):
        table = Table("tbl", MetaData(schema="pyathena"), Column("id", Integer))
        dialect = AthenaDialect()
        dialect._connect_options = {
            "schema_name": "pyathena",
            "location": "s3://bucket/path/to/",
            "tblproperties": tblproperties,
        }
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert ddl.strip().startswith("CREATE TABLE" if is_iceberg else "CREATE EXTERNAL TABLE")

    def test_create_table_s3tables_omits_connection_level_formats(self):
        # Connection-level file_format/row_format must not leak STORED AS or
        # ROW FORMAT clauses into managed Iceberg DDL.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        dialect = self._s3tables_dialect(file_format="PARQUET", row_format="SERDE 'serde.Class'")
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert "STORED AS" not in ddl
        assert "ROW FORMAT" not in ddl
        assert "LOCATION" not in ddl
        assert "'table_type' = 'ICEBERG'" in ddl

    def test_create_connect_args_stores_connect_options_for_subclass_dialects(self):
        # Subclass dialects (pandas, arrow, etc.) call _create_connect_args directly
        # from their own create_connect_args; the connection options (including
        # catalog_name for S3 Tables detection) must still land on the dialect.
        dialect = AthenaPandasDialect()
        dialect.create_connect_args(
            make_url(
                "awsathena+pandas://athena.us-west-2.amazonaws.com:443/pyathena"
                "?s3_staging_dir=s3://bucket/path/to/"
                "&catalog_name=s3tablescatalog/bucket"
            )
        )
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert "LOCATION" not in ddl

    @pytest.mark.parametrize(
        ("query", "env_s3_staging_dir", "schema", "expected"),
        [
            ("location=s3://bucket/base", None, None, "s3://bucket/base/shared/events/"),
            (
                "s3_staging_dir=s3://bucket/staging",
                "s3://bucket/env/",
                None,
                "s3://bucket/staging/shared/events/",
            ),
            (
                "location=s3://bucket/base&s3_staging_dir=s3://bucket/staging/",
                None,
                None,
                "s3://bucket/base/shared/events/",
            ),
            ("work_group=wg", "s3://bucket/env", None, "s3://bucket/env/shared/events/"),
            ("location=s3://bucket/base/", None, "other", "s3://bucket/base/other/events/"),
        ],
    )
    def test_create_table_default_location(
        self, monkeypatch, query, env_s3_staging_dir, schema, expected
    ):
        # Without awsathena_location, the location is <base>/<schema>/<table>/ in the
        # database that the statement's cursor runs in. Before the engine connects,
        # the base comes from the URL or the environment variable.
        if env_s3_staging_dir is None:
            monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        else:
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", env_s3_staging_dir)
        engine = create_engine(f"awsathena+rest://athena.us-west-2.amazonaws.com/shared?{query}")
        table = Table("events", MetaData(schema=schema), Column("id", Integer))
        ddl = str(CreateTable(table).compile(engine))
        assert f"LOCATION '{expected}'" in ddl

    @pytest.mark.parametrize(
        ("query", "env_s3_staging_dir"),
        [
            ({"work_group": "wg"}, None),
            ({"work_group": "wg", "s3_staging_dir": ""}, "s3://bucket/env/"),
        ],
        ids=["no_staging_dir", "empty_staging_dir"],
    )
    def test_create_table_without_base_location_raises(
        self, monkeypatch, query, env_s3_staging_dir
    ):
        # An empty staging directory, which a URL object can give, disables the
        # environment variable.
        if env_s3_staging_dir is None:
            monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        else:
            monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", env_s3_staging_dir)
        engine = create_engine(
            URL.create(
                "awsathena+rest",
                host="athena.us-west-2.amazonaws.com",
                database="shared",
                query=query,
            )
        )
        table = Table("events", MetaData(), Column("id", Integer))
        with pytest.raises(exc.CompileError):
            CreateTable(table).compile(engine)

    @pytest.mark.parametrize(
        ("file_format", "expected"),
        [
            ("PARQUET", "'parquet.compression' = 'SNAPPY'"),
            ("parquet", "'parquet.compression' = 'SNAPPY'"),
            ("ORC", "'orc.compress' = 'SNAPPY'"),
            ("orc", "'orc.compress' = 'SNAPPY'"),
            ("TEXTFILE", "'write.compression' = 'SNAPPY'"),
        ],
    )
    def test_create_table_compression_follows_file_format_case_insensitively(
        self, file_format, expected
    ):
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
            awsathena_file_format=file_format,
            awsathena_compression="SNAPPY",
        )
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert f"STORED AS {file_format}" in ddl
        assert expected in ddl
        assert ddl.count("compress") == 1

    @pytest.mark.parametrize(
        ("file_format", "expected"),
        [
            ("parquet", "'parquet.compression' = 'snappy'"),
            ("orc", "'orc.compress' = 'snappy'"),
        ],
    )
    def test_create_table_compression_from_connection_options(self, file_format, expected):
        # Connection strings such as ``?file_format=parquet&compression=snappy``
        # pass the options through unchanged.
        dialect = AthenaDialect()
        dialect._connect_options = {"file_format": file_format, "compression": "snappy"}
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
        )
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert expected in ddl
        assert ddl.count("compress") == 1

    @pytest.mark.parametrize(
        ("input_format", "output_format", "serde", "expected"),
        [
            (
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "'parquet.compression' = 'SNAPPY'",
            ),
            (
                "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
                "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
                "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
                "'orc.compress' = 'SNAPPY'",
            ),
            (
                "org.apache.hadoop.mapred.TextInputFormat",
                "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                "'write.compression' = 'SNAPPY'",
            ),
        ],
        ids=["parquet", "orc", "text"],
    )
    def test_create_table_compression_from_reflected_formats(
        self, input_format, output_format, serde, expected
    ):
        # Reflection returns the file format as an INPUTFORMAT/OUTPUTFORMAT
        # clause and the row format as a SERDE clause.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
            awsathena_file_format=f"INPUTFORMAT '{input_format}' OUTPUTFORMAT '{output_format}'",
            awsathena_row_format=f"SERDE '{serde}'",
            awsathena_compression="SNAPPY",
        )
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert expected in ddl
        assert ddl.count("compress") == 1

    def test_create_table_compression_replaces_table_property(self):
        # Reflection returns the compression both as an option and as a table property.
        table = Table(
            "tbl",
            MetaData(schema="pyathena"),
            Column("id", Integer),
            awsathena_location="s3://bucket/path/to/",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={"parquet.compression": "GZIP", "classification": "parquet"},
        )
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert (
            "TBLPROPERTIES (\n"
            "\t'classification' = 'parquet',\n"
            "\t'parquet.compression' = 'SNAPPY'\n"
            ")"
        ) in ddl

    def _bucketed_ddl(self, table_kwargs, connect_opts, cluster=True):
        """Compile CREATE TABLE for a table whose ``id`` column may be clustered."""
        dialect = AthenaDialect()
        dialect._connect_options = {"location": "s3://bucket/path/to/", **connect_opts}
        table = Table(
            "tbl",
            MetaData(),
            Column("id", Integer, awsathena_cluster=cluster),
            **table_kwargs,
        )
        return str(CreateTable(table).compile(dialect=dialect))

    @pytest.mark.parametrize(
        ("table_kwargs", "connect_opts", "cluster", "expected"),
        [
            ({"awsathena_bucket_count": 4}, {}, True, ") INTO 4 BUCKETS\n"),
            ({"awsathena_bucket_count": np.int64(4)}, {}, True, ") INTO 4 BUCKETS\n"),
            # The number is rendered, not the value's own formatting.
            ({"awsathena_bucket_count": _FormattedInt(4)}, {}, True, ") INTO 4 BUCKETS\n"),
            # The URL gives the connection option as a string of digits.
            ({}, {"bucket_count": "08"}, True, ") INTO 8 BUCKETS\n"),
            # A table count is used without validating the connection's.
            (
                {"awsathena_bucket_count": 4},
                {"bucket_count": "bad"},
                True,
                ") INTO 4 BUCKETS\n",
            ),
            # An empty option is unset, as for the other table options.
            ({"awsathena_bucket_count": ""}, {"bucket_count": "8"}, True, ") INTO 8 BUCKETS\n"),
            ({}, {"bucket_count": ""}, True, None),
            # The count of a table without clustered columns is not used.
            ({}, {"bucket_count": "not a number"}, False, None),
        ],
        ids=[
            "table",
            "numpy",
            "int-subclass",
            "connection",
            "table-over-connection",
            "empty-table",
            "empty-connection",
            "unclustered",
        ],
    )
    def test_create_table_bucket_count(self, table_kwargs, connect_opts, cluster, expected):
        ddl = self._bucketed_ddl(table_kwargs, connect_opts, cluster)
        if expected is None:
            assert "CLUSTERED BY" not in ddl
        else:
            assert expected in ddl

    @pytest.mark.parametrize(
        ("table_kwargs", "connect_opts", "option"),
        [
            ({"awsathena_bucket_count": "4 BUCKETS --"}, {}, "awsathena_bucket_count"),
            # A count of zero is rejected instead of falling back to the connection's.
            ({"awsathena_bucket_count": 0}, {"bucket_count": "8"}, "awsathena_bucket_count"),
            ({"awsathena_bucket_count": True}, {}, "awsathena_bucket_count"),
            ({"awsathena_bucket_count": 1.5}, {}, "awsathena_bucket_count"),
            # str.isdigit() accepts it, but int() does not.
            ({"awsathena_bucket_count": "\u00b2"}, {}, "awsathena_bucket_count"),
            ({}, {"bucket_count": "4 BUCKETS --"}, "bucket_count"),
        ],
        ids=[
            "table-text",
            "table-zero",
            "table-bool",
            "table-float",
            "table-superscript",
            "connection-text",
        ],
    )
    def test_create_table_rejects_invalid_bucket_count(self, table_kwargs, connect_opts, option):
        with pytest.raises(exc.CompileError, match=rf"\b{option}\b"):
            self._bucketed_ddl(table_kwargs, connect_opts)

    def _iceberg_partition_table(self, transform, option=None, value=None):
        """Build an Iceberg table whose ``id`` column is partitioned by a transform.

        The transform argument option is left out when ``value`` is ``None``.
        """
        argument = {} if value is None else {f"awsathena_{option}": value}
        return Table(
            "tbl",
            MetaData(),
            Column(
                "id",
                Integer,
                awsathena_partition=True,
                awsathena_partition_transform=transform,
                **argument,
            ),
            awsathena_location="s3://bucket/path/to/",
            awsathena_tblproperties={"table_type": "ICEBERG"},
        )

    @pytest.mark.parametrize(
        ("transform", "option", "value", "expected"),
        [
            ("bucket", "partition_transform_bucket_count", 16, "bucket(16, id)"),
            ("bucket", "partition_transform_bucket_count", "016", "bucket(16, id)"),
            ("BUCKET", "partition_transform_bucket_count", 16, "BUCKET(16, id)"),
            ("truncate", "partition_transform_truncate_length", "04", "truncate(4, id)"),
        ],
        ids=["bucket-int", "bucket-string", "bucket-upper-case", "truncate"],
    )
    def test_create_iceberg_table_partition_transform_argument(
        self, transform, option, value, expected
    ):
        table = self._iceberg_partition_table(transform, option, value)
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert f"PARTITIONED BY (\n\t{expected}\n)" in ddl

    @pytest.mark.parametrize(
        ("transform", "option", "value"),
        [
            ("bucket", "partition_transform_bucket_count", "16) --"),
            ("bucket", "partition_transform_bucket_count", None),
            ("Bucket", "partition_transform_bucket_count", None),
            ("truncate", "partition_transform_truncate_length", 0),
        ],
        ids=["bucket-text", "bucket-unset", "bucket-mixed-case-unset", "truncate-zero"],
    )
    def test_create_iceberg_table_rejects_invalid_partition_transform_argument(
        self, transform, option, value
    ):
        # Before, an invalid argument was copied into the statement; a missing or
        # zero one left the column out of PARTITIONED BY, or rendered the
        # transform without its argument when it was not in lower case.
        table = self._iceberg_partition_table(transform, option, value)
        with pytest.raises(exc.CompileError, match=rf"\bawsathena_{option}\b"):
            CreateTable(table).compile(dialect=AthenaDialect())

    @pytest.mark.parametrize("transform", ["bukcet", "identity"])
    def test_create_iceberg_table_rejects_unknown_partition_transform(self, transform):
        # Before, the column was left out of PARTITIONED BY.
        table = self._iceberg_partition_table(transform)
        with pytest.raises(exc.CompileError, match=r"\bawsathena_partition_transform\b"):
            CreateTable(table).compile(dialect=AthenaDialect())

    def test_create_hive_table_ignores_partition_transform(self):
        table = Table(
            "tbl",
            MetaData(),
            Column("id", Integer),
            Column("dt", Date, awsathena_partition=True, awsathena_partition_transform="bukcet"),
            awsathena_location="s3://bucket/path/to/",
        )
        ddl = str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert "PARTITIONED BY (\n\tdt DATE\n)" in ddl

    def test_create_table_renders_hive_struct_syntax(self):
        ddl = self._ddl(
            Column("id", Integer),
            Column("scores", AthenaArray(Integer)),
            Column(
                "profile",
                AthenaStruct(
                    ("name", String),
                    ("age", Integer),
                    ("ratio", Float(24)),
                    ("address", AthenaStruct(("city", String), ("zip", Integer))),
                ),
            ),
            Column(
                "labels",
                AthenaMap(String, AthenaStruct(("value", String), ("count", Integer))),
            ),
            Column(
                "nested_maps",
                AthenaMap(String, AthenaMap(Integer, AthenaStruct(("n", Integer)))),
            ),
            Column("tag_lists", AthenaMap(String, AthenaArray(String))),
            Column(
                "mixed",
                AthenaStruct(
                    ("tags", AthenaArray(String)),
                    ("attrs", AthenaMap(String, Integer)),
                    ("scores", AthenaArray(Integer)),
                ),
            ),
            Column(
                "deep",
                AthenaArray(
                    AthenaMap(String, AthenaStruct(("value", String), ("flag", types.Boolean)))
                ),
            ),
        )
        assert "id INT" in ddl
        assert "scores ARRAY<INT>" in ddl
        assert (
            "profile STRUCT<name:STRING, age:INT, ratio:FLOAT, "
            "address:STRUCT<city:STRING, zip:INT>>"
        ) in ddl
        assert "labels MAP<STRING, STRUCT<value:STRING, count:INT>>" in ddl
        assert "nested_maps MAP<STRING, MAP<INT, STRUCT<n:INT>>>" in ddl
        assert "tag_lists MAP<STRING, ARRAY<STRING>>" in ddl
        assert (
            "mixed STRUCT<tags:ARRAY<STRING>, attrs:MAP<STRING, INT>, scores:ARRAY<INT>>"
        ) in ddl
        assert "deep ARRAY<MAP<STRING, STRUCT<value:STRING, flag:BOOLEAN>>>" in ddl
        assert "ROW(" not in ddl
        assert "INTEGER" not in ddl
        assert "REAL" not in ddl
        assert "FLOAT(" not in ddl

    def test_struct_field_quoting_follows_ddl_preparer(self):
        struct_type = AthenaStruct(
            ("date", String),
            ("select", Integer),
            ('na"me', String),
            ("a`b", String),
            ("first name", String),
            ("_hidden", Integer),
        )
        ddl = self._ddl(Column("payload", struct_type))
        assert (
            'payload STRUCT<`date`:STRING, `select`:INT, `na"me`:STRING, '
            "`a``b`:STRING, `first name`:STRING, `_hidden`:INT>"
        ) in ddl
        cast_sql = str(cast(column("payload"), struct_type).compile(dialect=AthenaDialect()))
        assert cast_sql == (
            'CAST(payload AS ROW(date VARCHAR, "select" INTEGER, "na""me" VARCHAR, '
            '"a`b" VARCHAR, "first name" VARCHAR, _hidden INTEGER))'
        )

    @pytest.mark.parametrize(
        "type_", [AthenaStruct(), AthenaArray(AthenaStruct()), AthenaMap(String, AthenaStruct())]
    )
    def test_empty_struct_column_raises(self, type_):
        with pytest.raises(
            exc.CompileError,
            match=r"column 'empty'.*STRUCT requires at least one field",
        ):
            self._ddl(Column("empty", type_))

    def test_json_column_raises(self):
        with pytest.raises(
            exc.CompileError, match=r"column 'payload'.*not supported in Athena DDL"
        ):
            self._ddl(Column("payload", types.JSON))

    def test_integer_subclass_and_decorator_columns_use_int(self):
        ddl = self._ddl(
            Column("decorated", decorated(Integer())),
            Column("subclassed", type("MyInteger", (Integer,), {})()),
            Column("variant", Integer().with_variant(types.BigInteger(), "awsathena")),
            Column("text_value", types.CLOB),
        )
        assert "decorated INT,\n" in ddl
        assert "subclassed INT,\n" in ddl
        assert "variant BIGINT,\n" in ddl
        assert "text_value STRING\n" in ddl
        assert "INTEGER" not in ddl

    def test_unsupported_type_inside_struct_column_still_raises(self):
        with pytest.raises(exc.CompileError, match="not supported"):
            self._ddl(Column("payload", AthenaStruct(("when", types.Time))))

    def test_scalar_and_float_column_ddl_is_unchanged(self):
        ddl = self._ddl(
            Column("id", Integer),
            Column("label", String),
            Column("flag", types.Boolean),
            Column("ratio", Float),
            Column("ratio_prec", Float(24)),
            Column("real_value", types.REAL),
            Column("float_value", types.FLOAT),
            Column("wide", types.Double),
            Column("amount", Numeric(10, 2)),
        )
        assert "id INT" in ddl
        assert "label STRING" in ddl
        assert "flag BOOLEAN" in ddl
        assert "ratio FLOAT" in ddl
        assert "ratio_prec FLOAT" in ddl
        assert "real_value FLOAT" in ddl
        assert "float_value FLOAT" in ddl
        assert "wide DOUBLE" in ddl
        assert "amount DECIMAL(10, 2)" in ddl
        assert "INTEGER" not in ddl
        assert "REAL" not in ddl
        assert "FLOAT(" not in ddl


def _duckdb_engine(query="s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F"):
    """Create an engine for Athena DuckDB that compiles without connecting."""
    return create_engine(
        f"awsathena+rest://athena.us-west-2.amazonaws.com/default?engine_version=DuckDB&{query}"
    )


class TestAthenaDuckDBTypeCompiler:
    @pytest.mark.parametrize(
        ("type_", "expected"),
        [
            (Integer(), "INTEGER"),
            (String(10), "VARCHAR"),
            (types.Text(), "VARCHAR"),
            (types.LargeBinary(), "BLOB"),
            (types.VARBINARY(), "BLOB"),
            (types.DateTime(), "TIMESTAMP"),
            (types.DateTime(timezone=True), "TIMESTAMPTZ"),
            (AthenaTimestamp(3), "TIMESTAMP"),
            (types.Time(), "TIME"),
            (types.Time(timezone=True), "TIMETZ"),
            (Numeric(), "DECIMAL(38, 0)"),
            (Numeric(10), "DECIMAL(10)"),
            (Numeric(10, 2), "DECIMAL(10, 2)"),
            (AthenaArray(Integer), "INTEGER[]"),
            (AthenaArray(Integer, dimensions=2), "INTEGER[][]"),
            (
                AthenaStruct(("a b", Integer), ("select", String), ("name", AthenaArray(String))),
                'STRUCT("a b" INTEGER, "select" VARCHAR, name VARCHAR[])',
            ),
            (AthenaMap(String, AthenaArray(Integer)), "MAP(VARCHAR, INTEGER[])"),
        ],
    )
    def test_ddl_and_cast_types(self, type_, expected):
        dialect = _duckdb_engine().dialect
        assert type_.compile(dialect=dialect) == expected
        assert str(cast(column("x"), type_).compile(dialect=dialect)) == f"CAST(x AS {expected})"


def _duckdb_sql(element):
    """Compile an expression or statement for Athena DuckDB with its values inline."""
    return str(element.compile(_duckdb_engine(), compile_kwargs={"literal_binds": True}))


class TestAthenaDuckDBStatementCompiler:
    def test_array_quantifier_mirrors_operator(self):
        # SQLAlchemy keeps the aggregate on the left only for == True, so the
        # comparison is built directly: every element is greater than 2.
        comparison = BinaryExpression(
            all_(column("items", AthenaArray(Integer))), literal(2), operators.gt
        )
        assert _duckdb_sql(comparison) == (
            "CASE WHEN (items) IS NULL THEN NULL ELSE 2 < ALL ((items)) END"
        )

    def test_array_quantifier_bind_parameter_has_element_type(self):
        # SQLAlchemy types an untyped bind parameter written after the
        # quantifier as BOOLEAN; it is compared with an element.
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        with engine.connect() as connection:
            connection.execute(
                select(any_(column("items", AthenaArray(Integer))) == bindparam("v")), {"v": 3}
            )
        ((_, operation, parameters),) = calls
        assert DuckDBParameterFormatter().format(operation, parameters) == (
            "SELECT CASE WHEN (items) IS NULL THEN NULL ELSE 3 = ANY ((items)) END AS anon_1"
        )

    @pytest.mark.parametrize("decorated_side", ["left", "right"])
    def test_decimal_division_reads_type_decorators(self, decorated_side):
        # A TypeDecorator divides as its impl type, on either side, so the quotient
        # is cast with the scale that Athena engine version 3 gives it.
        decimal = Numeric(10, 2)
        wrapped = decorated(decimal)
        left, right = (wrapped, Integer()) if decorated_side == "left" else (Integer(), wrapped)
        assert _duckdb_sql(column("a", left) / column("b", right)) == (
            "CAST(a / b AS DECIMAL(38, 2))"
        )

    @pytest.mark.parametrize(
        ("left", "right"),
        [
            # The scale of Athena engine version 3 is the larger scale of the two;
            # SQLAlchemy types the quotient as the right operand.
            (Numeric(10, 2), Numeric(10, 0)),
            (Numeric(10, 0), Numeric(10, 2)),
            # The Athena variant of a with_variant() type gives its scale.
            (Numeric(10, 0).with_variant(Numeric(10, 2), "awsathena"), Numeric(10, 0)),
            # An operand of another type has no scale.
            (Numeric(10, 2), None),
        ],
        ids=["larger_dividend_scale", "larger_divisor_scale", "variant", "untyped_divisor"],
    )
    def test_decimal_quotient_scale(self, left, right):
        assert _duckdb_sql(column("a", left) / column("b", right)) == (
            "CAST(a / b AS DECIMAL(38, 2))"
        )

    @pytest.mark.parametrize(
        ("type_", "scale"),
        [
            # The operands are cast with the declared impl, Numeric(10, 2), not
            # with load_dialect_impl().
            (_DialectScaleZeroNumeric(), 2),
            # The operands are cast with the base type, not with the Athena variant.
            (Numeric(10, 0).with_variant(Numeric(10, 2), "awsathena"), 0),
        ],
        ids=["type_decorator", "variant"],
    )
    def test_decimal_quotient_takes_the_scale_of_literal_column_casts(self, type_, scale):
        # A typed literal_column() is cast to DECIMAL(38, s) as on Athena engine
        # version 3, and the quotient takes the scale of those casts.
        quotient = literal_column("1.00", type_) / literal_column("4.00", type_)
        assert _duckdb_sql(quotient) == (
            f"CAST(CAST(1.00 AS DECIMAL(38, {scale})) / CAST(4.00 AS DECIMAL(38, {scale})) "
            f"AS DECIMAL(38, {scale}))"
        )

    @pytest.mark.parametrize(
        ("quotient", "scale"),
        [
            # The scale of a bound Decimal is the scale of its value, not of the
            # Numeric(10, 2) that SQLAlchemy gives it, as on Athena engine version 3.
            (literal_column("5.52", Numeric(10, 2)) / Decimal("1.2345"), 4),
            (literal(Decimal("5.52")) / literal(Decimal("2.4")), 2),
            (
                literal(Decimal("5.52"), literal_execute=True)
                / literal(Decimal("2.4"), literal_execute=True),
                2,
            ),
            (column("i", Integer()) / Decimal("2.5"), 1),
            # type_coerce() writes the bound parameter that it types.
            (type_coerce(literal(Decimal("1.25")), Numeric()) / literal_column("1", Integer()), 2),
            # The formatter writes the value that the bind processor returns, 1.00.
            (literal(Decimal("1"), _Cents()) / literal_column("4", Integer()), 2),
        ],
        ids=[
            "column_type",
            "untyped",
            "literal_execute",
            "integer_dividend",
            "type_coerce",
            "bind_processor",
        ],
    )
    def test_bound_decimal_quotient_takes_the_scale_of_its_values(self, quotient, scale):
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        with engine.connect() as connection:
            connection.execute(select(quotient))
            sql = str(select(quotient).compile(connection, compile_kwargs={"literal_binds": True}))
        ((_, operation, parameters),) = calls
        assert f"AS DECIMAL(38, {scale}))" in DuckDBParameterFormatter().format(
            operation, parameters
        )
        assert f"AS DECIMAL(38, {scale}))" in sql

    @pytest.mark.parametrize(
        ("quotient", "expected"),
        [
            (
                column("a", Numeric(4, 2)) // column("b", Numeric(4, 2)),
                "FLOOR(CAST(a / b AS DECIMAL(38, 2)))",
            ),
            (
                column("a", Numeric(2, 0)) // column("b", Numeric(2, 0)),
                "CAST(FLOOR(a / b) AS DECIMAL(38, 0))",
            ),
        ],
        ids=["scale", "no_scale"],
    )
    def test_decimal_floor_division(self, quotient, expected):
        # FLOOR of the DOUBLE quotient can be one too low, so a quotient with a
        # scale is rounded to it first.
        assert _duckdb_sql(quotient) == expected

    @pytest.mark.parametrize(
        ("quotient", "scale"),
        [
            # Both operands are typed Numeric(), with scale 0, but the values have
            # scale 1 and 2, so the quotient is rounded to it before FLOOR, as on
            # Athena engine version 3: 2.9 // 3 is 1 and 0.29 // 0.01 is 29.
            (literal(Decimal("2.9")) // literal(Decimal("3")), 1),
            (literal(Decimal("0.29")) // literal(Decimal("0.01")), 2),
            (literal(Decimal("3")) // literal(Decimal("2")), 0),
        ],
        ids=["scale_1", "scale_2", "no_scale"],
    )
    def test_bound_decimal_floor_division(self, quotient, scale):
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        with engine.connect() as connection:
            connection.execute(select(quotient))
            sql = str(select(quotient).compile(connection, compile_kwargs={"literal_binds": True}))
        ((_, operation, parameters),) = calls
        executed = DuckDBParameterFormatter().format(operation, parameters)
        # FLOOR first for scale 0, rounding first otherwise.
        assert f"CASE WHEN {scale} = 0 THEN CAST(FLOOR(" in executed
        assert "ELSE FLOOR(CAST(" in executed
        assert f"AS DECIMAL(38, {scale}))) END" in executed
        # With literal_binds, the form of the scale is written alone.
        assert "CASE" not in sql
        assert (f"AS DECIMAL(38, {scale})))" if scale else "AS DECIMAL(38, 0))") in sql

    def test_untyped_bound_floor_division(self):
        # A bindparam() without a value or type is NullType until it is executed.
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        with engine.connect() as connection:
            connection.execute(
                select(bindparam("x") // literal(Decimal("3"))), {"x": Decimal("2.9")}
            )
        ((_, operation, parameters),) = calls
        assert "CASE WHEN 1 = 0 THEN" in DuckDBParameterFormatter().format(operation, parameters)

    def test_postcompile_quotient_keeps_the_scale_of_its_literal(self):
        # render_postcompile writes the literal_execute value into the SQL, and
        # the parameters keep the scale it was written with.
        quotient = literal(Decimal("1.25"), literal_execute=True) / literal_column("1", Integer())
        compiled = select(quotient).compile(
            _duckdb_engine(), compile_kwargs={"render_postcompile": True}
        )
        sql = DuckDBParameterFormatter().format(str(compiled), compiled.params)
        assert "CAST('1.25' AS DECIMAL(3,2)) / 1 AS DECIMAL(38, 2))" in sql

    def test_cached_quotient_takes_the_scale_of_each_execution(self):
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        with engine.connect() as connection:
            for value in (Decimal("5.5"), Decimal("5.123")):
                connection.execute(select(literal(value) / literal(Decimal("2"))))
        scales = [
            DuckDBParameterFormatter().format(operation, parameters).split("AS DECIMAL(38, ")[1][0]
            for _, operation, parameters in calls
        ]
        assert scales == ["1", "3"]

    def test_interval_quotient_is_not_cast(self):
        # SQLAlchemy types an INTERVAL divided by a number as an INTERVAL.
        quotient = literal_column("INTERVAL '6 hours'", types.Interval()) / column(
            "n", Numeric(4, 0)
        )
        assert _duckdb_sql(quotient) == "INTERVAL '6 hours' / n"

    def test_floor_division_resolves_variants(self):
        # DuckDB's // divides DOUBLE values without flooring them.
        type_ = Integer().with_variant(types.Double(), "awsathena")
        assert _duckdb_sql(cast(literal(7), type_) // cast(literal(2), type_)) == (
            "FLOOR(CAST(7 AS DOUBLE) / CAST(2 AS DOUBLE))"
        )

    def test_array_quantifier_rejects_other_operators(self):
        tags = column("tags", AthenaArray(String))
        with pytest.raises(exc.CompileError):
            _duckdb_sql(tags.any("a%", operator=operators.like_op))

    @pytest.mark.parametrize(
        ("value", "type_", "expected"),
        [
            # The cast takes the precision and scale of the value, not of the type.
            (Decimal("1.2345"), Numeric(10, 2), "CAST('1.2345' AS DECIMAL(5,4))"),
            (
                (Decimal("1.2345"),),
                AthenaStruct(("n", Numeric(5, 4))),
                "CAST(ROW(CAST('1.2345' AS DECIMAL(5,4))) AS STRUCT(n DECIMAL(5, 4)))",
            ),
            (
                [Decimal("1.2345")],
                AthenaArray(Numeric(5, 4)),
                "CAST(ARRAY[CAST('1.2345' AS DECIMAL(5,4))] AS DECIMAL(5, 4)[])",
            ),
        ],
        ids=["scalar", "row_field", "array_element"],
    )
    def test_inline_decimal_keeps_its_scale(self, value, type_, expected):
        # DuckDB reads DECIMAL '1.2345' as DECIMAL(18,3), which rounds it to 1.235.
        assert expected in _duckdb_sql(select(literal(value, type_)))

    def test_inline_decimal_follows_the_connected_engine(self):
        # An engine without engine_version renders for version 3 until its first
        # connection reports Athena DuckDB.
        engine, _ = recording_engine(engine_profile=ENGINE_DUCKDB)
        statement = select(literal(Decimal("1.2345"), Numeric(5, 4)))
        compile_kwargs = {"literal_binds": True}
        assert "DECIMAL '1.2345'" in str(statement.compile(engine, compile_kwargs=compile_kwargs))
        with engine.connect() as connection:
            sql = str(statement.compile(connection, compile_kwargs=compile_kwargs))
        assert "CAST('1.2345' AS DECIMAL(5,4))" in sql

    def test_inline_decimal_must_be_finite(self):
        with pytest.raises(exc.CompileError) as raised:
            _duckdb_sql(select(literal(Decimal("NaN"), Numeric(5, 4))))
        assert isinstance(raised.value.__cause__, ValueError)

    def test_array_json_elements(self):
        # The engine of the first connection decides the function, also for a
        # statement compiled before it.
        engine, calls = recording_engine(engine_profile=ENGINE_DUCKDB)
        statement = select(literal([{"a": 1}], AthenaArray(types.JSON)))
        assert "JSON_PARSE('{\"a\": 1}')" in str(
            statement.compile(engine, compile_kwargs={"literal_binds": True})
        )
        with engine.connect() as connection:
            connection.execute(statement)
            literal_sql = str(statement.compile(connection, compile_kwargs={"literal_binds": True}))
        ((_, operation, parameters),) = calls
        assert "CAST(ARRAY[json('{\"a\": 1}')] AS JSON[])" in literal_sql
        assert "CAST(ARRAY[json('{\"a\": 1}')] AS JSON[])" in (
            DuckDBParameterFormatter().format(operation, parameters)
        )


class TestAthenaDuckDBDDLCompiler:
    def test_create_hive_table(self):
        table = Table(
            "events",
            MetaData(schema="analytics"),
            # Comments are set by separate statements, not in CREATE TABLE.
            Column("id", Integer, comment="identifier"),
            Column("select", String),
            Column("join", String),
            Column("dt", String, awsathena_partition=True),
            Column("payload", types.LargeBinary),
            comment="events",
            awsathena_location="s3://bucket/events",
            awsathena_file_format="PARQUET",
            awsathena_compression="SNAPPY",
            awsathena_tblproperties={"classification": "parquet"},
        )
        assert str(CreateTable(table).compile(_duckdb_engine())) == (
            "\nCREATE TABLE analytics.events (\n"
            "\tid INTEGER,\n"
            '\t"select" VARCHAR,\n'
            '\t"join" VARCHAR,\n'
            "\tdt VARCHAR,\n"
            "\tpayload BLOB\n"
            ")\n"
            "PARTITIONED BY (\n"
            "\tdt\n"
            ")\n"
            "WITH (\n"
            "\ttype = 'HIVE',\n"
            "\tformat = 'PARQUET',\n"
            "\tcompression = 'SNAPPY',\n"
            "\tlocation = 's3://bucket/events/',\n"
            "\t'classification' = 'parquet'\n"
            ")\n"
        )

    def test_create_iceberg_table_from_connection_options(self):
        table = Table(
            "events",
            MetaData(),
            Column(
                "id",
                Integer,
                awsathena_partition=True,
                awsathena_partition_transform="bucket",
                awsathena_partition_transform_bucket_count=4,
            ),
            Column(
                "name",
                String,
                awsathena_partition=True,
                awsathena_partition_transform="truncate",
                awsathena_partition_transform_truncate_length=3,
            ),
            # A partition column of the connection, with its transform.
            Column("ts", types.DateTime, awsathena_partition_transform="day"),
        )
        engine = _duckdb_engine(
            "location=s3%3A%2F%2Fbucket%2Fbase&partition=ts&tblproperties="
            "%27table_type%27%3D%27ICEBERG%27%2C%27write.target-file-size-bytes%27%3D%27536870912%27"
        )
        assert str(CreateTable(table).compile(engine)) == (
            "\nCREATE TABLE events (\n"
            "\tid INTEGER,\n"
            "\tname VARCHAR,\n"
            "\tts TIMESTAMP\n"
            ")\n"
            "PARTITIONED BY (\n"
            "\tbucket(4, id),\n"
            "\ttruncate(3, name),\n"
            "\tday(ts)\n"
            ")\n"
            "WITH (\n"
            "\ttype = 'ICEBERG',\n"
            "\tlocation = 's3://bucket/base/default/events/',\n"
            "\t'write.target-file-size-bytes' = '536870912'\n"
            ")\n"
        )

    def test_create_table_requires_location(self, monkeypatch):
        monkeypatch.delenv("AWS_ATHENA_S3_STAGING_DIR", raising=False)
        table = Table("events", MetaData(), Column("id", Integer))
        with pytest.raises(exc.CompileError, match="requires a table location"):
            CreateTable(table).compile(_duckdb_engine("work_group=wg"))

    @pytest.mark.parametrize(
        ("schema", "schema_translate_map", "cursor_kwargs", "expected_table", "expected_location"),
        [
            ("logical", {"logical": "tenant"}, None, "tenant.events", "tenant"),
            (None, {None: "tenant"}, None, "tenant.events", "tenant"),
            ("logical", {"logical": None}, {"schema_name": "tenant"}, "tenant.events", "tenant"),
            (None, None, {"schema_name": "tenant"}, "events", "tenant"),
        ],
        ids=["translated", "none_key", "none_target_cursor_kwargs", "unqualified_cursor_kwargs"],
    )
    def test_ddl_schema_as_on_version_3(
        self, schema, schema_translate_map, cursor_kwargs, expected_table, expected_location
    ):
        # DDL names the table and its default location with the translated schema,
        # or the database of the connection that initialized the dialect.
        engine, calls = recording_engine(
            query="s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F",
            cursor_kwargs=cursor_kwargs,
            engine_profile=ENGINE_DUCKDB,
        )
        table = Table("events", MetaData(schema=schema), Column("id", Integer))
        with engine.connect().execution_options(schema_translate_map=schema_translate_map) as conn:
            conn.execute(CreateTable(table))
            conn.execute(DropTable(table))

        (_, create, _), (_, drop, _) = calls
        assert f"CREATE TABLE {expected_table} (" in create
        assert f"location = 's3://bucket/path/{expected_location}/events/'" in create
        assert drop.strip() == f"DROP TABLE {expected_table}"

    def test_create_table_location_from_environment(self, monkeypatch):
        # Before the dialect is initialized, the staging directory of the
        # environment gives the default location, as on Athena engine version 3.
        monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://bucket/env/")
        table = Table("events", MetaData(schema="analytics"), Column("id", Integer))
        sql = str(CreateTable(table).compile(_duckdb_engine("work_group=wg")))
        assert "location = 's3://bucket/env/analytics/events/'" in sql

    @pytest.mark.parametrize(
        ("table_kwargs", "column_kwargs", "query", "option"),
        [
            ({"awsathena_row_format": "SERDE 'x'"}, {}, "", "row_format"),
            ({"awsathena_serdeproperties": {"a": "b"}}, {}, "", "serdeproperties"),
            ({"awsathena_bucket_count": 4}, {}, "", "bucket_count"),
            ({}, {"awsathena_cluster": True}, "", "cluster"),
            ({}, {}, "&cluster=id", "cluster"),
            ({}, {}, "&row_format=SERDE+%27x%27", "row_format"),
        ],
    )
    def test_unsupported_table_options_raise(self, table_kwargs, column_kwargs, query, option):
        table = Table(
            "events",
            MetaData(),
            Column("id", Integer, **column_kwargs),
            awsathena_location="s3://bucket/events/",
            **table_kwargs,
        )
        engine = _duckdb_engine(f"s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2F{query}")
        with pytest.raises(
            exc.CompileError, match=f"does not support the table options `{option}`"
        ):
            CreateTable(table).compile(engine)

    @requires_create_view
    def test_ctas_properties(self):
        source = Table("source", MetaData(), Column("id", Integer))
        ctas = CreateTableAs(
            select(source.c.id),
            "copy",
            awsathena_properties={
                "type": "ICEBERG",
                "location": "s3://bucket/copy/",
                "format-version": "2",
                "overwrite": True,
            },
        )
        assert str(ctas.compile(_duckdb_engine())).strip() == (
            "CREATE TABLE copy WITH ('type' = 'ICEBERG', 'location' = 's3://bucket/copy/', "
            "'format-version' = '2', 'overwrite' = true) AS SELECT source.id \nFROM source"
        )

    def test_create_all_sets_comments(self):
        engine, calls = recording_engine(
            query="engine_version=DuckDB", engine_profile=ENGINE_DUCKDB
        )
        metadata = MetaData(schema="analytics")
        Table(
            "events",
            metadata,
            Column("id", Integer, comment="it's 100% the id"),
            Column("name", String),
            comment="it's 100% events",
            awsathena_location="s3://bucket/events/",
        )
        metadata.create_all(engine, checkfirst=False)
        statements = [
            DuckDBParameterFormatter().format(operation, parameters).strip()
            for _, operation, parameters in calls
        ]
        assert statements[0].startswith("CREATE TABLE analytics.events (")
        assert statements[1:] == [
            "ALTER TABLE analytics.events SET (comment = 'it''s 100% events')",
            "COMMENT ON COLUMN analytics.events.id IS 'it''s 100% the id'",
        ]

    @pytest.mark.parametrize(
        ("construct", "expected"),
        [
            (DropTableComment, "ALTER TABLE analytics.events SET (comment = '')"),
            (
                lambda table: DropColumnComment(table.c.id),
                "COMMENT ON COLUMN analytics.events.id IS NULL",
            ),
        ],
    )
    def test_drop_comment_statements(self, construct, expected):
        table = Table(
            "events",
            MetaData(schema="analytics"),
            Column("id", Integer, comment="identifier"),
            comment="events",
        )
        assert str(construct(table).compile(_duckdb_engine())) == expected
