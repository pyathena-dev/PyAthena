"""Athena DATE and TIMESTAMP types and literal conversion."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from sqlalchemy import types
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import NativeForEmulated, TypeEngine

from pyathena.formatter import (
    date_literal,
    interval_literal,
    timestamp_literal,
    trino_string_literal,
)
from pyathena.sqlalchemy.util import DATETIME_OPERATOR_CLASSES
from pyathena.util import override

if TYPE_CHECKING:
    from sqlalchemy import Dialect
    from sqlalchemy.sql.operators import OperatorType
    from sqlalchemy.sql.type_api import (
        _BindProcessorType,
        _LiteralProcessorType,
        _ResultProcessorType,
    )


class AthenaTimestamp(TypeEngine[datetime]):
    """SQLAlchemy type for Athena TIMESTAMP values.

    This type handles the conversion of Python datetime objects to Athena's
    TIMESTAMP literal syntax. When used in queries, datetime values are
    rendered as ``TIMESTAMP 'YYYY-MM-DD HH:MM:SS.mmm'``, or with six
    fractional digits (``timestamp(6)``) when the value has a sub-millisecond
    part. Iceberg tables store microseconds; Hive tables store milliseconds.

    With a ``precision``, bound values and literals, including values compared
    with a column of this type, are truncated to that many fractional digits,
    and casts render ``TIMESTAMP(precision)``. Without one, casts render
    ``TIMESTAMP(6)``. ``CREATE TABLE`` always renders ``TIMESTAMP``.

    Example:
        >>> from sqlalchemy import Column, Table, MetaData, cast, select
        >>> from pyathena.sqlalchemy.types import AthenaTimestamp
        >>> metadata = MetaData()
        >>> events = Table('events', metadata,
        ...     Column('event_time', AthenaTimestamp)
        ... )
        >>> millis = select(cast(events.c.event_time, AthenaTimestamp(precision=3)))
    """

    __visit_name__ = "TIMESTAMP"

    operator_classes = DATETIME_OPERATOR_CLASSES

    def __init__(self, precision: int | None = None) -> None:
        """Initialize the type.

        Args:
            precision: The number of fractional-second digits, from 0 to 6,
                or None for the default rendering.

        Raises:
            ValueError: If ``precision`` is not an integer from 0 to 6.
        """
        if precision is not None and (
            not isinstance(precision, int) or isinstance(precision, bool) or not 0 <= precision <= 6
        ):
            raise ValueError(f"TIMESTAMP precision must be an integer from 0 to 6: {precision!r}")
        self.precision = precision

    @property
    @override
    def python_type(self) -> type[datetime]:
        """The Python type of TIMESTAMP values.

        Returns:
            ``datetime.datetime``.
        """
        return datetime

    @override
    def bind_processor(self, dialect: Dialect) -> _BindProcessorType[datetime] | None:
        """Return a processor truncating bound datetimes to the precision.

        Args:
            dialect: The dialect binding the value.

        Returns:
            The processor, or None without a precision below 6.
        """
        if self.precision is None or self.precision == 6:
            return None
        unit = 10 ** (6 - self.precision)

        def process(value: datetime | Any | None) -> datetime | Any | None:
            if isinstance(value, datetime):
                return value.replace(microsecond=value.microsecond // unit * unit)
            return value

        return process

    @override
    def coerce_compared_value(self, op: OperatorType | None, value: Any) -> TypeEngine[Any]:
        """Keep this type for a datetime compared with a column of it.

        Args:
            op: The comparison operator.
            value: The compared value.

        Returns:
            This type for a datetime, so its precision applies.
        """
        if isinstance(value, datetime):
            return self
        return super().coerce_compared_value(op, value)

    @staticmethod
    def process(
        value: datetime | Any | None,
        quote: Callable[[str], str] = trino_string_literal,
        precision: int | None = None,
    ) -> str:
        """Render a value as an Athena TIMESTAMP literal.

        Args:
            value: A datetime, or any other value rendered with ``str()``.
            quote: The function quoting a value that is not a datetime.
            precision: The number of fractional-second digits for a datetime,
                or None for the default rendering.

        Returns:
            The TIMESTAMP literal.
        """
        if isinstance(value, datetime):
            return timestamp_literal(value, precision)
        return f"TIMESTAMP {quote(str(value))}"

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[datetime] | None:
        """Return the literal renderer for the dialect.

        Args:
            dialect: The dialect compiling the statement.

        Returns:
            A function rendering a value as a TIMESTAMP literal.
        """
        return partial(self.process, quote=_string_quote(dialect), precision=self.precision)


class AthenaDate(TypeEngine[date]):
    """SQLAlchemy type for Athena DATE values.

    This type handles the conversion of Python date objects to Athena's
    DATE literal syntax. When used in queries, date values are rendered
    as ``DATE 'YYYY-MM-DD'``.

    Example:
        >>> from sqlalchemy import Column, Table, MetaData
        >>> from pyathena.sqlalchemy.types import AthenaDate
        >>> metadata = MetaData()
        >>> orders = Table('orders', metadata,
        ...     Column('order_date', AthenaDate)
        ... )
    """

    __visit_name__ = "DATE"

    operator_classes = DATETIME_OPERATOR_CLASSES

    @property
    @override
    def python_type(self) -> type[date]:
        """The Python type of DATE values.

        Returns:
            ``datetime.date``.
        """
        return date

    @staticmethod
    def process(value: date | Any, quote: Callable[[str], str] = trino_string_literal) -> str:
        """Render a value as an Athena DATE literal.

        Args:
            value: A date, or any other value rendered with ``str()``.
            quote: The function quoting a value that is not a date.

        Returns:
            The DATE literal.
        """
        # datetime is a subclass of date, so this branch also covers datetime,
        # which is truncated to its date part.
        if isinstance(value, date):
            return date_literal(value)
        return f"DATE {quote(str(value))}"

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[date] | None:
        """Return the literal renderer for the dialect.

        Args:
            dialect: The dialect compiling the statement.

        Returns:
            A function rendering a value as a DATE literal.
        """
        return partial(self.process, quote=_string_quote(dialect))


_INTERVAL_DAY_TO_SECOND = re.compile(r"(-?)(\d+) (\d+):(\d+):(\d+)(?:\.(\d+))?")
# DuckDB's interval text: days and a time, each with its own sign, such as
# "-1 day -02:00:00.000001", "40 days", or "36:00:00".
_DUCKDB_INTERVAL = re.compile(
    r"(?:(?P<days>-?\d+) days?(?: |$))?"
    r"(?:(?P<sign>-?)(?P<hours>\d+):(?P<minutes>\d+):(?P<seconds>\d+)(?:\.(?P<fraction>\d+))?)?"
)
_DUCKDB_INTERVAL_MONTHS = re.compile(r"-?\d+ (?:years?|months?)\b")


class AthenaInterval(NativeForEmulated, sqltypes._AbstractInterval):  # type: ignore[misc]
    """SQLAlchemy type for Athena ``INTERVAL DAY TO SECOND`` values.

    The dialect adapts ``Interval`` to this type, so a ``timedelta`` operand,
    such as in ``column + timedelta(hours=2)``, renders as an INTERVAL with
    ``interval_literal()``, or ``duckdb_interval_literal()`` on Athena DuckDB,
    and an interval result is returned as a ``timedelta``. Athena engine
    version 3 has no interval column type: an ``Interval()`` column in its DDL
    raises ``CompileError``. ``Interval(native=False)`` keeps SQLAlchemy's emulation,
    which stores a ``timedelta`` as a TIMESTAMP after the epoch.
    """

    __visit_name__ = "INTERVAL"
    native = True

    @property
    @override
    def python_type(self) -> type[timedelta]:
        """The Python type of interval values.

        Returns:
            ``timedelta``.
        """
        return timedelta

    @override
    def bind_processor(self, dialect: Dialect) -> _BindProcessorType[timedelta] | None:
        """Return a processor passing a timedelta subclass as a timedelta.

        The DB API formatter renders a ``timedelta`` as an INTERVAL, but not a
        subclass of it, such as ``pandas.Timedelta``.

        Args:
            dialect: The dialect binding the value.

        Returns:
            The processor.
        """

        def process(value: timedelta | Any | None) -> timedelta | Any | None:
            if isinstance(value, timedelta) and type(value) is not timedelta:
                # Truncate toward zero, as interval_literal() does, before
                # dropping the precision that the subclass may have.
                microseconds = timedelta(microseconds=abs(value) // timedelta(microseconds=1))
                return -microseconds if value < timedelta(0) else microseconds
            return value

        return process

    @staticmethod
    def process(
        value: timedelta | Any,
        quote: Callable[[str], str] = trino_string_literal,
        render: Callable[[timedelta], str] = interval_literal,
        qualifier: str = " DAY TO SECOND",
    ) -> str:
        """Render a value as an Athena INTERVAL literal.

        The defaults render ``INTERVAL ... DAY TO SECOND`` for Athena engine
        version 3.

        Args:
            value: A timedelta, or any other value rendered with ``str()``.
            quote: The function quoting a value that is not a timedelta.
            render: The function rendering a timedelta, ``interval_literal()``
                or, for Athena DuckDB, ``duckdb_interval_literal()``.
            qualifier: The qualifier after the text of a value that is not a
                timedelta, empty for Athena DuckDB.

        Returns:
            The INTERVAL literal.
        """
        if isinstance(value, timedelta):
            return render(value)
        return f"INTERVAL {quote(str(value))}{qualifier}"

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[timedelta] | None:
        """Return the literal renderer for the dialect.

        The INTERVAL syntax of the dialect's engine is read when a value is
        rendered, since the first connection decides the engine.

        Args:
            dialect: The dialect compiling the statement.

        Returns:
            A function rendering a value as an INTERVAL literal.
        """
        quote = _string_quote(dialect)

        def process(value: timedelta | Any) -> str:
            syntax = getattr(dialect, "_engine_syntax", None)
            if syntax is None:
                return self.process(value, quote)
            return self.process(value, quote, syntax.interval_literal, syntax.interval_qualifier)

        return process

    @override
    def result_processor(
        self, dialect: Dialect, coltype: object
    ) -> _ResultProcessorType[timedelta] | None:
        """Return a processor that reads an Athena interval as a ``timedelta``.

        Args:
            dialect: The dialect fetching the value.
            coltype: The Athena type name from the cursor description.

        Returns:
            A function parsing the text of an interval into a ``timedelta``.
        """
        return self.parse

    def parse(self, value: Any) -> timedelta | None:
        """Parse the text of an Athena interval.

        Athena engine version 3 returns an ``INTERVAL DAY TO SECOND`` as
        ``[-]D HH:MM:SS.fff``, such as ``-0 00:00:00.001``, whose sign applies
        to the whole value. Athena DuckDB returns an INTERVAL as DuckDB writes
        it, days and a time that each have their own sign, such as
        ``-1 day -02:00:00.000001``, ``40 days``, or ``36:00:00``, or, through
        the Arrow cursor, as a ``pyarrow.MonthDayNano``.

        Args:
            value: The text of the interval, a ``pyarrow.MonthDayNano``, a
                ``timedelta``, or None.

        Returns:
            The ``timedelta``, or None for None.

        Raises:
            ValueError: If the text is not an interval of either form, or is a
                DuckDB interval with months or years, which a ``timedelta``
                cannot hold.
        """
        if value is None or isinstance(value, timedelta):
            return value
        if not isinstance(value, str):
            # A pyarrow.MonthDayNano; DuckDB intervals hold whole microseconds.
            if value.months:
                raise ValueError(_months_message(value))
            return timedelta(days=value.days, microseconds=value.nanoseconds // 1000)
        match = _INTERVAL_DAY_TO_SECOND.fullmatch(value)
        if match is not None:
            sign, days, hours, minutes, seconds, fraction = match.groups()
            interval = timedelta(
                days=int(days),
                hours=int(hours),
                minutes=int(minutes),
                seconds=int(seconds),
                microseconds=int((fraction or "").ljust(6, "0")[:6]),
            )
            return -interval if sign else interval
        match = _DUCKDB_INTERVAL.fullmatch(value)
        if match is not None and (match["days"] is not None or match["hours"] is not None):
            time = timedelta(
                hours=int(match["hours"] or 0),
                minutes=int(match["minutes"] or 0),
                seconds=int(match["seconds"] or 0),
                microseconds=int((match["fraction"] or "").ljust(6, "0")[:6]),
            )
            return timedelta(days=int(match["days"] or 0)) + (-time if match["sign"] else time)
        if _DUCKDB_INTERVAL_MONTHS.search(value):
            raise ValueError(_months_message(value))
        raise ValueError(f"Invalid INTERVAL value: {value!r}")


def _months_message(value: Any) -> str:
    """Return the message of the error for an interval with months or years.

    Args:
        value: The interval.

    Returns:
        The message.
    """
    return (
        f"The interval {value!r} has months or years, which a timedelta cannot hold; "
        "read it as text, such as with type_coerce(expression, String())"
    )


def _string_quote(dialect: Dialect) -> Callable[[str], str]:
    """Return the dialect's string literal renderer.

    It also doubles ``%`` for dialects whose paramstyle needs it.

    Args:
        dialect: The dialect compiling the statement.

    Returns:
        A function rendering a string as a quoted SQL literal.
    """
    return types.String().literal_processor(dialect) or trino_string_literal
