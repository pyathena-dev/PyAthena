import warnings
from datetime import date, datetime, timedelta

import pandas as pd
import pyarrow as pa
import pytest
from sqlalchemy import (
    Column,
    MetaData,
    Table,
    cast,
    column,
    create_engine,
    exc,
    literal,
    literal_column,
    select,
    types,
)
from sqlalchemy.schema import CreateTable
from sqlalchemy.sql import operators

from pyathena.engine import ENGINE_DUCKDB
from pyathena.sqlalchemy.base import AthenaDialect
from pyathena.sqlalchemy.types import (
    AthenaDate,
    AthenaTimestamp,
)
from tests.pyathena.util import executed_sql, fetched_scalar, recording_engine


def _duckdb_sql(statement):
    """Compile a statement for Athena DuckDB with its values inline."""
    engine = create_engine(
        "awsathena+rest://athena.us-west-2.amazonaws.com/default?engine_version=DuckDB"
    )
    return str(statement.compile(engine, compile_kwargs={"literal_binds": True}))


class TestAthenaDate:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (date(2017, 1, 1), "DATE '2017-01-01'"),
            (datetime(2017, 1, 1, 12, 34, 56), "DATE '2017-01-01'"),
        ],
    )
    def test_process_renders_date_only_literal(self, value, expected):
        assert AthenaDate.process(value) == expected

    def test_process_falls_back_to_str(self):
        assert AthenaDate.process("2017-01-01") == "DATE '2017-01-01'"

    def test_process_escapes_str(self):
        assert AthenaDate.process("2017-01-01' OR 1=1 --") == "DATE '2017-01-01'' OR 1=1 --'"

    @pytest.mark.parametrize("type_", [types.Date, types.DATE, AthenaDate])
    def test_python_type(self, type_):
        assert type_().dialect_impl(AthenaDialect()).python_type is date

    @pytest.mark.parametrize(
        ("operate", "expected"),
        [
            (lambda c, d: c.is_(None), "c IS NULL"),
            (lambda c, d: c == d, "c = d"),
            (lambda c, d: c < d, "c < d"),
            (lambda c, d: c + literal_column("INTERVAL '1' DAY"), "c + INTERVAL '1' DAY"),
        ],
    )
    def test_supported_operators_do_not_warn(self, operate, expected):
        # SQLAlchemy 2.1 warns, when the expression is built, about an operator
        # outside the operator classes of the type.
        with warnings.catch_warnings():
            warnings.simplefilter("error", exc.SADeprecationWarning)
            expression = operate(column("c", AthenaDate()), column("d", AthenaDate()))
        assert str(expression.compile(dialect=AthenaDialect())) == expected

    @pytest.mark.skipif(
        not hasattr(operators, "OperatorClass"), reason="SQLAlchemy 2.0 has no operator classes."
    )
    def test_string_match_warns(self):
        with pytest.warns(exc.SADeprecationWarning):
            column("c", AthenaDate()).like("x")


class TestAthenaTimestamp:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            # A sub-millisecond part keeps all six digits (timestamp(6));
            # other values keep three digits (timestamp(3)).
            (
                datetime(2017, 1, 1, 12, 34, 56, 789012),
                "TIMESTAMP '2017-01-01 12:34:56.789012'",
            ),
            (
                datetime(2017, 1, 1, 12, 34, 56, 789000),
                "TIMESTAMP '2017-01-01 12:34:56.789'",
            ),
            (
                datetime(2017, 1, 1, 12, 34, 56),
                "TIMESTAMP '2017-01-01 12:34:56.000'",
            ),
        ],
    )
    def test_process_renders_literal_precision(self, value, expected):
        assert AthenaTimestamp.process(value) == expected

    def test_process_falls_back_to_str(self):
        assert (
            AthenaTimestamp.process("2017-01-01 12:34:56.789")
            == "TIMESTAMP '2017-01-01 12:34:56.789'"
        )

    def test_process_escapes_str(self):
        assert (
            AthenaTimestamp.process("2017-01-01' OR 1=1 --") == "TIMESTAMP '2017-01-01'' OR 1=1 --'"
        )

    @pytest.mark.parametrize(
        ("precision", "expected"),
        [
            (0, "TIMESTAMP '2017-01-01 12:34:56'"),
            (3, "TIMESTAMP '2017-01-01 12:34:56.789'"),
            (6, "TIMESTAMP '2017-01-01 12:34:56.789999'"),
        ],
    )
    def test_literal_processor_precision(self, precision, expected):
        processor = AthenaTimestamp(precision=precision).literal_processor(AthenaDialect())
        assert processor(datetime(2017, 1, 1, 12, 34, 56, 789999)) == expected

    @pytest.mark.parametrize(
        ("precision", "expected"),
        [
            (0, datetime(2017, 1, 1, 12, 34, 56)),
            (3, datetime(2017, 1, 1, 12, 34, 56, 789000)),
            (5, datetime(2017, 1, 1, 12, 34, 56, 789990)),
        ],
    )
    def test_bind_processor_truncates(self, precision, expected):
        processor = AthenaTimestamp(precision=precision).bind_processor(AthenaDialect())
        assert processor(datetime(2017, 1, 1, 12, 34, 56, 789999)) == expected
        assert processor(None) is None

    @pytest.mark.parametrize("precision", [None, 6])
    def test_bind_processor_without_truncation(self, precision):
        assert AthenaTimestamp(precision=precision).bind_processor(AthenaDialect()) is None

    @pytest.mark.parametrize("precision", [-1, 7, 3.0, True, "3"])
    def test_invalid_precision(self, precision):
        with pytest.raises(ValueError, match="precision"):
            AthenaTimestamp(precision=precision)

    @pytest.mark.parametrize(
        "type_", [types.DateTime, types.DATETIME, types.TIMESTAMP, AthenaTimestamp]
    )
    def test_python_type(self, type_):
        assert type_().dialect_impl(AthenaDialect()).python_type is datetime

    @pytest.mark.parametrize(
        ("operate", "expected"),
        [
            (lambda c, d: c.is_(None), "c IS NULL"),
            (lambda c, d: c == d, "c = d"),
            (lambda c, d: c < d, "c < d"),
            (lambda c, d: c + literal_column("INTERVAL '1' DAY"), "c + INTERVAL '1' DAY"),
        ],
    )
    def test_supported_operators_do_not_warn(self, operate, expected):
        # SQLAlchemy 2.1 warns, when the expression is built, about an operator
        # outside the operator classes of the type.
        with warnings.catch_warnings():
            warnings.simplefilter("error", exc.SADeprecationWarning)
            expression = operate(column("c", AthenaTimestamp()), column("d", AthenaTimestamp()))
        assert str(expression.compile(dialect=AthenaDialect())) == expected

    @pytest.mark.skipif(
        not hasattr(operators, "OperatorClass"), reason="SQLAlchemy 2.0 has no operator classes."
    )
    def test_string_match_warns(self):
        with pytest.warns(exc.SADeprecationWarning):
            column("c", AthenaTimestamp()).like("x")


class TestAthenaInterval:
    @pytest.mark.parametrize(
        ("type_", "delta", "interval"),
        [
            (types.DateTime, timedelta(days=1, hours=2), "1 02:00:00.000"),
            (AthenaTimestamp, timedelta(days=1, hours=2), "1 02:00:00.000"),
            # Athena adds only whole days to a DATE.
            (types.Date, timedelta(days=2), "2 00:00:00.000"),
            (AthenaDate, timedelta(days=2), "2 00:00:00.000"),
        ],
    )
    @pytest.mark.parametrize("bound", [True, False])
    def test_timedelta_operand(self, type_, delta, interval, bound):
        statement = select(column("c", type_()) + delta)
        sql = (
            executed_sql(statement)
            if bound
            else str(
                statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True})
            )
        )
        assert sql == f"SELECT c + INTERVAL '{interval}' DAY TO SECOND AS anon_1"

    @pytest.mark.parametrize(
        ("value", "interval"),
        [
            (pd.Timedelta(hours=2), "0 02:00:00.000"),
            # Truncated toward zero, as a timedelta is.
            (pd.Timedelta(-999_999, unit="ns"), "0 00:00:00.000"),
            (pd.Timedelta(hours=-2, nanoseconds=-1), "-0 02:00:00.000"),
        ],
    )
    def test_timedelta_subclass(self, value, interval):
        statement = select(literal(value, types.Interval()))
        expected = f"SELECT INTERVAL '{interval}' DAY TO SECOND AS anon_1"
        assert executed_sql(statement) == expected
        assert (
            str(statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True}))
            == expected
        )

    def test_string_literal(self):
        statement = select(literal("1 02:00:00", types.Interval()))
        assert (
            str(statement.compile(dialect=AthenaDialect(), compile_kwargs={"literal_binds": True}))
            == "SELECT INTERVAL '1 02:00:00' DAY TO SECOND AS anon_1"
        )

    def test_cast(self):
        statement = select(cast(column("x"), types.Interval()))
        assert str(statement.compile(dialect=AthenaDialect())) == (
            "SELECT CAST(x AS INTERVAL DAY TO SECOND) AS x"
        )

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("-1 02:03:04.005", -timedelta(days=1, hours=2, minutes=3, seconds=4, milliseconds=5)),
            ("-0 00:00:00.001", -timedelta(milliseconds=1)),
            (None, None),
        ],
    )
    def test_result(self, value, expected):
        assert fetched_scalar(select(column("i", types.Interval())), value) == expected

    @pytest.mark.parametrize(
        ("statement", "expected"),
        [
            (
                select(literal(-timedelta(days=1, hours=2, microseconds=1), types.Interval())),
                "SELECT INTERVAL '-1 day -02:00:00.000001' AS anon_1",
            ),
            (
                select(column("c", types.DateTime()) + timedelta(hours=2)),
                "SELECT c + INTERVAL '0 days 02:00:00.000000' AS anon_1",
            ),
            (
                select(literal("1 day", types.Interval())),
                "SELECT INTERVAL '1 day' AS anon_1",
            ),
            (select(cast(column("x"), types.Interval())), "SELECT CAST(x AS INTERVAL) AS x"),
        ],
        ids=["timedelta", "operand", "string", "cast"],
    )
    def test_duckdb_sql(self, statement, expected):
        # DuckDB rejects the DAY TO SECOND qualifier.
        assert _duckdb_sql(statement) == expected

    def test_literal_follows_the_connected_engine(self):
        # An engine without engine_version renders for version 3 until its first
        # connection reports Athena DuckDB.
        engine, _ = recording_engine(engine_profile=ENGINE_DUCKDB)
        statement = select(literal(timedelta(hours=2), types.Interval()))
        compile_kwargs = {"literal_binds": True}
        assert "DAY TO SECOND" in str(statement.compile(engine, compile_kwargs=compile_kwargs))
        with engine.connect() as connection:
            sql = str(statement.compile(connection, compile_kwargs=compile_kwargs))
        assert sql == "SELECT INTERVAL '0 days 02:00:00.000000' AS anon_1"

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            # Athena DuckDB writes days and a time, each with its own sign.
            ("-1 day -02:00:00.000001", -timedelta(days=1, hours=2, microseconds=1)),
            ("29 days 23:59:59", timedelta(days=29, hours=23, minutes=59, seconds=59)),
            ("1 day -02:00:00", timedelta(hours=22)),
            ("40 days", timedelta(days=40)),
            ("36:00:00", timedelta(hours=36)),
            ("-00:00:00.000001", -timedelta(microseconds=1)),
            # The Arrow cursor returns the interval of GetQueryResultStream as is.
            (
                pa.MonthDayNano([0, -1, -7_200_000_001_000]),
                -timedelta(days=1, hours=2, microseconds=1),
            ),
        ],
    )
    def test_duckdb_result(self, value, expected):
        assert fetched_scalar(select(column("i", types.Interval())), value) == expected

    @pytest.mark.parametrize(
        "value", ["2 months 14 days", "1 year 00:00:01", pa.MonthDayNano([2, 14, 0])]
    )
    def test_duckdb_result_with_months_is_rejected(self, value):
        # A timedelta cannot hold months.
        with pytest.raises(ValueError):  # noqa: PT011 - the message is not part of the contract.
            fetched_scalar(select(column("i", types.Interval())), value)

    def test_interval_column_is_rejected_in_ddl(self):
        table = Table(
            "t", MetaData(), Column("i", types.Interval()), awsathena_location="s3://b/t/"
        )
        with pytest.raises(exc.CompileError, match="native=False"):
            CreateTable(table).compile(dialect=AthenaDialect())

    def test_emulated_interval_keeps_timestamp(self):
        interval = types.Interval(native=False)
        table = Table("t", MetaData(), Column("i", interval), awsathena_location="s3://b/t/")
        assert "i TIMESTAMP" in str(CreateTable(table).compile(dialect=AthenaDialect()))
        assert executed_sql(select(literal(timedelta(hours=1), interval))) == (
            "SELECT TIMESTAMP '1970-01-01 01:00:00.000' AS anon_1"
        )
        assert fetched_scalar(select(column("i", interval)), datetime(1970, 1, 1, 1)) == timedelta(
            hours=1
        )
