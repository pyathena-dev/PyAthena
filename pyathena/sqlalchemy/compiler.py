"""SQLAlchemy type, statement, and DDL compilers for Amazon Athena."""

from __future__ import annotations

import operator
import re
from collections.abc import Callable, Mapping
from decimal import Decimal
from itertools import chain, product
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlalchemy import exc, select, type_coerce, types, util
from sqlalchemy.sql import literal_column, operators, visitors
from sqlalchemy.sql import util as sql_util
from sqlalchemy.sql.compiler import (
    OPERATORS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)
from sqlalchemy.sql.elements import (
    BindParameter,
    Cast,
    ClauseList,
    CollectionAggregate,
    ColumnClause,
    ExpressionClauseList,
    Null,
    Over,
    Slice,
    TextClause,
    TypeCoerce,
    UnaryExpression,
    _label_reference,
    _textual_label_reference,
)
from sqlalchemy.sql.functions import FunctionAsBinary, FunctionElement
from sqlalchemy.sql.schema import Column
from sqlalchemy.sql.selectable import (
    CompoundSelect,
    FromClauseAlias,
    ScalarSelect,
    ScalarValues,
    SelectBase,
    TableClause,
)

from pyathena.formatter import hive_string_literal
from pyathena.model import (
    AthenaFileFormat,
    AthenaPartitionTransform,
    AthenaRowFormatSerde,
)
from pyathena.sqlalchemy.array import (
    _ArraySliceStepType,
    _ArrayTypeInspector,
    _ArrayUpdate,
    _ArrayUpdateCompiler,
)
from pyathena.sqlalchemy.preparer import AthenaDDLIdentifierPreparer
from pyathena.sqlalchemy.types import (
    AthenaMap,
    AthenaStruct,
    AthenaTimestamp,
)
from pyathena.sqlalchemy.util import _split_type_arguments
from pyathena.util import override

if TYPE_CHECKING:
    from sqlalchemy import (
        CheckConstraint,
        Dialect,
        ForeignKeyConstraint,
        PrimaryKeyConstraint,
        Table,
        UniqueConstraint,
    )
    from sqlalchemy.sql.ddl import CreateTable, ExecutableDDLElement
    from sqlalchemy.sql.elements import BinaryExpression, ClauseElement
    from sqlalchemy.sql.functions import Function
    from sqlalchemy.sql.selectable import GenerativeSelect
    from sqlalchemy.sql.type_api import TypeEngine, _LiteralProcessorType

    from pyathena.sqlalchemy.base import AthenaDialect

    _DialectArgDict = Mapping[str, Any]
    CreateColumn = Any

# Prefix of the Athena data catalog name registered for an Amazon S3 Tables
# table bucket (e.g. ``s3tablescatalog/my-bucket``). It is selected via the
# connection ``catalog_name``. S3 Tables are Iceberg-backed and use managed
# storage, so their CREATE TABLE statements must not include a LOCATION clause.
# https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrations-query-athena.html
S3_TABLES_CATALOG_PREFIX = "s3tablescatalog/"

# A string literal in TBLPROPERTIES, quoted with ``'`` or ``"``, in which a
# backslash escapes the next character.
_TABLE_PROPERTY_LITERAL = r"""'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*\""""
# A ``'key' = 'value'`` pair in TBLPROPERTIES given as a string.
_TABLE_PROPERTY_PATTERN = re.compile(
    rf"({_TABLE_PROPERTY_LITERAL})\s*=\s*({_TABLE_PROPERTY_LITERAL})", re.DOTALL
)


class AthenaTypeCompiler(GenericTypeCompiler):
    """Type compiler for Amazon Athena DDL types.

    Athena parses DDL statements such as CREATE TABLE with Hive type syntax,
    and queries with Trino type syntax. This compiler renders the Hive types.
    It is the dialect's type compiler, so it renders CREATE TABLE column types
    and ``TypeEngine.compile()``. ``AthenaStatementCompiler`` renders the
    types of CAST expressions with ``AthenaDMLTypeCompiler``.

    INTEGER renders as INT, FLOAT and REAL as FLOAT, and binary types as
    BINARY. String, TEXT, CLOB, and CHAR, NCHAR, VARCHAR, or NVARCHAR
    without a length render as STRING; with a length, CHAR, NCHAR, VARCHAR,
    and NVARCHAR render as CHAR(n) or VARCHAR(n). Complex
    types render as ``STRUCT<name:type>``, ``MAP<key, value>``, and
    ``ARRAY<item>``. TIME, JSON, a STRUCT without fields, and ``NullType``
    have no Athena DDL type and raise ``CompileError``.

    See Also:
        AWS Athena Data Types:
        https://docs.aws.amazon.com/athena/latest/ug/data-types.html
    """

    @override
    def visit_FLOAT(self, type_: types.Float[Any], **kw: Any) -> str:
        return self.visit_REAL(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_REAL(self, type_: types.REAL[Any], **kw: Any) -> str:
        return "FLOAT"

    @override
    def visit_DOUBLE(self, type_, **kw) -> str:
        return "DOUBLE"

    @override
    def visit_DOUBLE_PRECISION(self, type_, **kw) -> str:
        return "DOUBLE"

    @override
    def visit_NUMERIC(self, type_: types.Numeric[Any], **kw: Any) -> str:
        return self.visit_DECIMAL(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_DECIMAL(self, type_: types.DECIMAL[Any], **kw: Any) -> str:
        if type_.precision is None:
            return "DECIMAL"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    def visit_TINYINT(self, type_: types.Integer, **kw: Any) -> str:
        """Render a TINYINT type.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            ``TINYINT``.
        """
        return "TINYINT"

    @override
    def visit_INTEGER(self, type_: types.Integer, **kw: Any) -> str:
        return "INT"

    @override
    def visit_SMALLINT(self, type_: types.SmallInteger, **kw: Any) -> str:
        return "SMALLINT"

    @override
    def visit_BIGINT(self, type_: types.BigInteger, **kw: Any) -> str:
        return "BIGINT"

    @override
    def visit_TIMESTAMP(self, type_: types.TIMESTAMP, **kw: Any) -> str:
        return "TIMESTAMP"

    @override
    def visit_DATETIME(self, type_: types.DateTime, **kw: Any) -> str:
        return self.visit_TIMESTAMP(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_DATE(self, type_: types.Date, **kw: Any) -> str:
        return "DATE"

    def visit_INTERVAL(self, type_: TypeEngine[Any], **kw: Any) -> str:
        """Reject an interval column, which Athena tables do not have.

        Args:
            type_: The interval type.
            **kw: Compilation keyword arguments.

        Raises:
            CompileError: Always; ``Interval(native=False)`` stores a TIMESTAMP.
        """
        raise exc.CompileError(
            f"Data type `{type_}` is not supported in Athena tables; "
            "use Interval(native=False) to store an interval as a TIMESTAMP"
        )

    @override
    def visit_TIME(self, type_: types.Time, **kw: Any) -> str:
        raise exc.CompileError(f"Data type `{type_}` is not supported")

    @override
    def visit_CLOB(self, type_: types.CLOB, **kw: Any) -> str:
        return self.visit_TEXT(type_, **kw)

    @override
    def visit_NCLOB(self, type_: types.Text, **kw: Any) -> str:
        return self.visit_TEXT(type_, **kw)

    @override
    def visit_CHAR(self, type_: types.CHAR, **kw: Any) -> str:
        if type_.length:
            return self._render_string_type("CHAR", type_.length, type_.collation)
        return "STRING"

    @override
    def visit_NCHAR(self, type_: types.NCHAR, **kw: Any) -> str:
        return self.visit_CHAR(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_VARCHAR(self, type_: types.String, **kw: Any) -> str:
        if type_.length:
            return self._render_string_type("VARCHAR", type_.length, type_.collation)
        return "STRING"

    @override
    def visit_NVARCHAR(self, type_: types.NVARCHAR, **kw: Any) -> str:
        return self.visit_VARCHAR(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_TEXT(self, type_: types.Text, **kw: Any) -> str:
        return "STRING"

    @override
    def visit_BLOB(self, type_: types.LargeBinary, **kw: Any) -> str:
        return self.visit_BINARY(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_BINARY(self, type_: types.BINARY, **kw: Any) -> str:
        return "BINARY"

    @override
    def visit_VARBINARY(self, type_: types.VARBINARY, **kw: Any) -> str:
        return self.visit_BINARY(type_, **kw)  # type: ignore[arg-type]

    @override
    def visit_BOOLEAN(self, type_: types.Boolean, **kw: Any) -> str:
        return "BOOLEAN"

    def visit_JSON(self, type_: types.JSON, **kw: Any) -> str:
        """Reject a JSON type, which Athena DDL does not accept.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Raises:
            CompileError: Always.
        """
        raise exc.CompileError(f"Data type `{type_}` is not supported in Athena DDL")

    @override
    def visit_string(self, type_, **kw):
        return "STRING"

    @override
    def visit_unicode(self, type_, **kw):
        return "STRING"

    @override
    def visit_unicode_text(self, type_, **kw):
        return "STRING"

    def visit_tinyint(self, type_, **kw):
        """Render a tinyint type through ``visit_TINYINT``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            ``TINYINT``.
        """
        return self.visit_TINYINT(type_, **kw)

    @override
    def visit_enum(self, type_, **kw):
        return self.visit_string(type_, **kw)

    @util.memoized_property
    def _preparer(self) -> AthenaDDLIdentifierPreparer:
        """The DDL identifier preparer that quotes STRUCT field names."""
        return AthenaDDLIdentifierPreparer(self.dialect)

    def visit_struct(self, type_, **kw):
        """Render a STRUCT type as ``STRUCT<name:type, ...>``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The STRUCT type clause.

        Raises:
            CompileError: If the type is not an ``AthenaStruct`` or has no fields.
        """
        if not isinstance(type_, AthenaStruct):
            raise exc.CompileError(f"Cannot render `{type_!r}` as STRUCT")
        if not type_.fields:
            raise exc.CompileError("STRUCT requires at least one field")
        fields = ", ".join(
            f"{self._preparer.quote(name)}:{self.process(field_type, **kw)}"
            for name, field_type in type_.fields.items()
        )
        return f"STRUCT<{fields}>"

    def visit_STRUCT(self, type_, **kw):
        """Render a STRUCT type through ``visit_struct``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The STRUCT type clause.
        """
        return self.visit_struct(type_, **kw)

    def visit_map(self, type_, **kw):
        """Render a MAP type as ``MAP<key, value>``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The MAP type clause.

        Raises:
            CompileError: If the type is not an ``AthenaMap``.
        """
        if not isinstance(type_, AthenaMap):
            raise exc.CompileError(f"Cannot render `{type_!r}` as MAP")
        key_type_str = self.process(type_.key_type, **kw)
        value_type_str = self.process(type_.value_type, **kw)
        return f"MAP<{key_type_str}, {value_type_str}>"

    def visit_MAP(self, type_, **kw):
        """Render a MAP type through ``visit_map``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The MAP type clause.
        """
        return self.visit_map(type_, **kw)

    def visit_array(self, type_, **kw):
        """Render an ARRAY type as ``ARRAY<item>``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ARRAY type clause.

        Raises:
            CompileError: If the type is not an ARRAY.
        """
        if not isinstance(type_, types.ARRAY):
            raise exc.CompileError(f"Cannot render `{type_!r}` as ARRAY")
        return f"ARRAY<{self.process(_ArrayTypeInspector.item_type(type_), **kw)}>"

    def visit_ARRAY(self, type_, **kw):
        """Render an ARRAY type through ``visit_array``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ARRAY type clause.
        """
        return self.visit_array(type_, **kw)


class AthenaDMLTypeCompiler(GenericTypeCompiler):
    """Type compiler for the Trino types of Amazon Athena queries.

    ``AthenaStatementCompiler`` renders the types of CAST expressions with
    this compiler, while ``AthenaTypeCompiler`` renders the Hive types of
    DDL statements.

    A type is resolved through its ``with_variant()`` type for this dialect
    and the implementation of a TypeDecorator, and then matched by class:
    ARRAY, ``AthenaMap``, and ``AthenaStruct`` render as ``ARRAY(item)``,
    ``MAP(key, value)``, and ``ROW(name type)``; String types as VARCHAR;
    binary types as VARBINARY; Double types as DOUBLE; other Float types as
    REAL; and DateTime types as ``TIMESTAMP(6)`` or ``TIMESTAMP(precision)``.
    Subclasses of these types render the same way whatever their visit name.
    Other types render through their visit methods; ``process()`` dispatches
    the declared type, so a compilation rule registered for a TypeDecorator
    applies to it, while ``process_element()`` and the elements of ARRAY,
    MAP, and ROW types dispatch the resolved type.

    Two keyword arguments of ``process()`` adjust the rendering:

    - ``require_precision``: Reject a Numeric type without a precision.
    - ``timestamp_precision``: When False, render DateTime types as a bare
      ``TIMESTAMP``. A cast that only types an empty value uses it, because
      Athena widens a bare ``TIMESTAMP`` to the other operand's precision
      instead of widening that operand.

    See Also:
        AWS Athena Data Types:
        https://docs.aws.amazon.com/athena/latest/ug/data-types.html
    """

    @util.memoized_property
    def _type_inspector(self) -> _ArrayTypeInspector:
        """The inspector that resolves variants and TypeDecorators for this dialect."""
        return _ArrayTypeInspector(self.dialect)

    @override
    def process(self, type_: TypeEngine[Any], **kw: Any) -> str:
        resolved = self._type_inspector.dialect_type(type_)
        if isinstance(resolved, types.ARRAY):
            return self.visit_array(resolved, **kw)
        if isinstance(resolved, AthenaMap):
            return self.visit_map(resolved, **kw)
        if isinstance(resolved, AthenaStruct):
            return self.visit_struct(resolved, **kw)
        if isinstance(resolved, types.String):
            return "VARCHAR"
        if isinstance(resolved, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return "VARBINARY"
        if isinstance(resolved, types.Double):
            return "DOUBLE"
        if isinstance(resolved, types.Float):
            return "REAL"
        if isinstance(resolved, (types.DateTime, AthenaTimestamp)):
            return self.visit_TIMESTAMP(resolved, **kw)  # type: ignore[arg-type]
        if (
            kw.get("require_precision")
            and isinstance(resolved, types.Numeric)
            and resolved.precision is None
        ):
            raise exc.CompileError(
                "ARRAY, MAP, and ROW decimal values require explicit Numeric precision; "
                "specify precision and scale to avoid implicit rounding"
            )
        # Dispatch the declared type so a compilation rule registered for a
        # TypeDecorator still applies.
        return super().process(type_, **kw)

    def process_element(self, type_: TypeEngine[Any], **kw: Any) -> str:
        """Render a resolved type that must be known, such as an ARRAY, MAP, or ROW element.

        Unlike ``process()``, a TypeDecorator is always rendered as its
        implementation, so a compilation rule registered for it does not apply.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The type clause.

        Raises:
            CompileError: If the type is unknown.
        """
        resolved = self._type_inspector.dialect_type(type_)
        if isinstance(resolved, types.NullType):
            raise exc.CompileError("Bound ARRAY values require an explicit element type")
        return self.process(resolved, **kw)

    @override
    def visit_NUMERIC(self, type_: types.Numeric[Any], **kw: Any) -> str:
        return self.visit_DECIMAL(type_, **kw)  # type: ignore[arg-type]

    def visit_tinyint(self, type_, **kw):
        """Render a tinyint type.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            ``TINYINT``.
        """
        return "TINYINT"

    def visit_TINYINT(self, type_, **kw):
        """Render a TINYINT type.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            ``TINYINT``.
        """
        return "TINYINT"

    @override
    def visit_TIMESTAMP(self, type_: types.TIMESTAMP, **kw: Any) -> str:
        # A bare TIMESTAMP is timestamp(3) in Athena and truncates microseconds.
        if not kw.get("timestamp_precision", True):
            return "TIMESTAMP"
        if isinstance(type_, AthenaTimestamp) and type_.precision is not None:
            return f"TIMESTAMP({type_.precision})"
        return "TIMESTAMP(6)"

    def visit_INTERVAL(self, type_: TypeEngine[Any], **kw: Any) -> str:
        """Return Athena's day-to-second interval type.

        Args:
            type_: The interval type.
            **kw: Compilation keyword arguments.

        Returns:
            ``INTERVAL DAY TO SECOND``.
        """
        return "INTERVAL DAY TO SECOND"

    @override
    def visit_TIME(self, type_: types.Time, **kw: Any) -> str:
        raise exc.CompileError(f"Data type `{type_}` is not supported")

    def visit_JSON(self, type_: types.JSON, **kw: Any) -> str:
        """Render a JSON type.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            ``JSON``.
        """
        return "JSON"

    @override
    def visit_null(self, type_, **kw):
        return "NULL"

    def visit_struct(self, type_: Any, **kw: Any) -> str:
        """Render a STRUCT type as ``ROW(name type, ...)``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ROW type clause.

        Raises:
            CompileError: If the type is not an ``AthenaStruct``, has no fields,
                or has a field of unknown type.
        """
        if not isinstance(type_, AthenaStruct):
            raise exc.CompileError(f"Cannot render `{type_!r}` as ROW")
        if not type_.fields:
            raise exc.CompileError("ROW requires at least one field")
        preparer = self.dialect.identifier_preparer
        fields = ", ".join(
            f"{preparer.quote(name)} {self.process_element(field_type, **kw)}"
            for name, field_type in type_.fields.items()
        )
        return f"ROW({fields})"

    def visit_STRUCT(self, type_, **kw):
        """Render a STRUCT type through ``visit_struct``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ROW type clause.
        """
        return self.visit_struct(type_, **kw)

    def visit_map(self, type_: Any, **kw: Any) -> str:
        """Render a MAP type as ``MAP(key, value)``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The MAP type clause.

        Raises:
            CompileError: If the type is not an ``AthenaMap`` or has a key or
                value of unknown type.
        """
        if not isinstance(type_, AthenaMap):
            raise exc.CompileError(f"Cannot render `{type_!r}` as MAP")
        key_type_str = self.process_element(type_.key_type, **kw)
        value_type_str = self.process_element(type_.value_type, **kw)
        return f"MAP({key_type_str}, {value_type_str})"

    def visit_MAP(self, type_, **kw):
        """Render a MAP type through ``visit_map``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The MAP type clause.
        """
        return self.visit_map(type_, **kw)

    def visit_array(self, type_: Any, **kw: Any) -> str:
        """Render an ARRAY type as ``ARRAY(item)``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ARRAY type clause.

        Raises:
            CompileError: If the type is not an ARRAY or its item type is unknown.
        """
        if not isinstance(type_, types.ARRAY):
            raise exc.CompileError(f"Cannot render `{type_!r}` as ARRAY")
        return f"ARRAY({self.process_element(_ArrayTypeInspector.item_type(type_), **kw)})"

    def visit_ARRAY(self, type_, **kw):
        """Render an ARRAY type through ``visit_array``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ARRAY type clause.
        """
        return self.visit_array(type_, **kw)


class _AthenaLambda(types.String):
    """The type of a bind parameter that holds the text of a lambda expression."""

    @override
    def literal_processor(self, dialect: Dialect) -> _LiteralProcessorType[Any]:
        """Return a processor that renders the lambda text as SQL, not as a string.

        Args:
            dialect: The dialect rendering the value.

        Returns:
            The processor, which doubles ``%`` for paramstyles that need it.
        """
        double_percents = dialect.identifier_preparer._double_percents

        def process(value: Any) -> str:
            text = str(value)
            return text.replace("%", "%%") if double_percents else text

        return process


class AthenaStatementCompiler(SQLCompiler):
    """SQL statement compiler for Amazon Athena queries.

    This compiler generates Athena-compatible SQL statements from SQLAlchemy
    expression constructs. It handles Athena-specific SQL syntax including:

    - Function name mapping (e.g., char_length -> length)
    - Lambda expressions in functions like filter()
    - CAST expressions with Athena type requirements
    - OFFSET/LIMIT clause ordering (Athena uses OFFSET before LIMIT)
    - Time travel hints (FOR TIMESTAMP AS OF, FOR VERSION AS OF)

    The compiler ensures that generated SQL is compatible with Presto/Trino
    syntax used by Athena engine versions 2 and 3.

    See Also:
        AWS Athena SQL Reference:
        https://docs.aws.amazon.com/athena/latest/ug/ddl-sql-reference.html
    """

    # The start of a time-travel hint, matched against hint.upper(), with any
    # of the whitespace that Athena reads before and between the keywords.
    _TIME_TRAVEL_HINT_PATTERN: ClassVar[re.Pattern[str]] = re.compile(
        r"[ \t\r\n]*FOR[ \t\r\n]+(?:TIMESTAMP|SYSTEM_TIME|VERSION|SYSTEM_VERSION)"
        r"[ \t\r\n]+AS[ \t\r\n]+OF"
    )
    # Whitespace, AS, whitespace, and the first character of a name, as an
    # alias follows a rendered table; the rendered table that precedes the
    # match marks where the alias starts. A match starts only at the first
    # whitespace of a run, so a search stays linear.
    _ALIAS_KEYWORD_PATTERN: ClassVar[re.Pattern[str]] = re.compile(
        r"(?<![ \t\r\n])[ \t\r\n]+[Aa][Ss][ \t\r\n]+[^ \t\r\n]"
    )

    @util.memoized_property
    def _array_type_inspector(self):
        return _ArrayTypeInspector(self.dialect)

    @util.memoized_property
    def _dml_type_compiler(self) -> AthenaDMLTypeCompiler:
        """The type compiler for the Trino types of CAST expressions."""
        return AthenaDMLTypeCompiler(self.dialect)

    # The SQL of the ARRAY operations. AthenaDuckDBStatementCompiler spells
    # them for DuckDB; the operations built from them are shared.

    def _array_element_sql(self, array: str, index: str) -> str:
        """Return the element at a one-based index, or NULL when there is none."""
        return f"element_at({array}, {index})"

    def _array_length_sql(self, array: str) -> str:
        """Return the number of elements of an array."""
        return f"cardinality({array})"

    def _array_slice_sql(self, array: str, start: str, length: str) -> str:
        """Return ``length`` elements from a one-based ``start`` of at least 1.

        ``length`` is never negative.
        """
        return f"slice({array}, {start}, {length})"

    def _array_range_sql(self, array: str, start: str | None, stop: str | None) -> str:
        """Return the elements between inclusive one-based bounds, clipped to the array.

        A bound of None is the beginning or end of the array; a NULL bound gives NULL.
        """
        start = f"greatest({'1' if start is None else start}, 1)"
        stop = self._array_length_sql(array) if stop is None else stop
        length = f"greatest(least({stop}, {self._array_length_sql(array)}) - {start} + 1, 0)"
        return self._array_slice_sql(array, start, length)

    def _array_repeat_sql(self, element: str, count: str) -> str:
        """Return an array of ``count`` copies of an element."""
        return f"repeat({element}, {count})"

    def _failure_sql(self, message: str) -> str:
        """Return a BIGINT expression that fails the query with a message.

        Args:
            message: The SQL of a VARCHAR expression.

        Returns:
            The SQL of the expression.
        """
        return f"CAST({message} AS BIGINT)"

    def _array_failure_sql(self, message: str, empty: Callable[[], str]) -> str:
        """Return an ARRAY expression that fails the query with a message.

        Args:
            message: The SQL of a VARCHAR expression.
            empty: Returns the SQL of an empty array of the expression's type.

        Returns:
            The SQL of the expression.
        """
        return self._array_slice_sql(empty(), self._failure_sql(message), "0")

    def visit_char_length_func(self, fn: Function[Any], **kw: Any) -> str:
        """Render ``char_length()`` as Athena ``length()``.

        Args:
            fn: The function expression.
            **kw: Compiler keyword arguments.

        Returns:
            The ``length()`` function call.
        """
        return f"length{self.function_argspec(fn, **kw)}"

    @staticmethod
    def _original_froms(elements):
        for element in elements:
            while element._is_clone_of is not None:
                element = element._is_clone_of
            yield element

    @override
    def visit_update(self, update_stmt, visiting_cte=None, **kw):
        """Rewrite partial array assignments into one native Athena UPDATE."""
        return super().visit_update(
            _ArrayUpdate.rewrite(update_stmt, self.dialect), visiting_cte=visiting_cte, **kw
        )

    def visit_athena_array_update(self, expression, **kw):
        """Render the whole-column expression of a partial ARRAY assignment.

        Args:
            expression: The ``_ArrayUpdate`` expression created by ``visit_update``.
            **kw: Compiler keyword arguments.

        Returns:
            The SQL expression assigned to the ARRAY column.
        """
        return _ArrayUpdateCompiler(self).process(expression, **kw)

    def _array_lambda_names(self, comparison: BinaryExpression[Any], count: int) -> list[str]:
        """Return lambda variable names for an ARRAY quantified comparison.

        The comparison becomes the body of the lambda, so the name avoids the
        names in the comparison and in the statement: element names, textual
        SQL, and the names and schemas of the tables of their elements. The
        statement is the compiled one, or, when the compiler has none, the
        outermost statement being compiled, such as the SELECT that
        ``CreateView`` or ``Select.into()`` stores; without either, only the
        comparison is scanned. Schemas are checked as declared: a compiled
        statement is reused with other ``schema_translate_map`` values, so the
        translated names are not known here.

        Args:
            comparison: The comparison with an ``any_()`` or ``all_()`` operand.
            count: The number of names to return.

        Returns:
            ``count`` ``_pyathena_element_<n>`` names that none of these names
            contains and that this compiler has not returned before.
        """
        scopes: list[ClauseElement] = [comparison]
        if self.statement is not None:
            scopes.append(self.statement)
        elif self.stack:
            scopes.append(self.stack[0]["selectable"])
        names: set[str] = set()
        for element in chain.from_iterable(visitors.iterate(scope) for scope in scopes):
            if isinstance(element, TextClause):
                names.add(element.text.lower())
                continue
            table = getattr(element, "table", None)
            for name in (
                getattr(element, "name", None),
                getattr(table, "name", None),
                getattr(table, "schema", None),
            ):
                if name is not None:
                    names.add(str(name).lower())
        index = getattr(self, "_array_lambda_index", 0)
        variables = []
        for _ in range(count):
            # Textual SQL can embed a column name inside a larger expression.
            while any(f"_pyathena_element_{index}" in name for name in names):
                index += 1
            variables.append(f"_pyathena_element_{index}")
            index += 1
        self._array_lambda_index = index
        return variables

    def _compared_as_element(
        self,
        operand: Any,
        aggregate: CollectionAggregate[Any],
        item_type: TypeEngine[Any],
        element_comparison: bool,
    ) -> Any:
        """Give a bind parameter compared with an ARRAY quantifier the element type.

        The SQL compares the operand with each element, while SQLAlchemy types
        a bind parameter for the comparison with the quantifier: an untyped one
        gets the quantifier's BOOLEAN type, and a value gets the array's scalar
        item type, or the declared type of a column that is an array only in
        this dialect. A BOOLEAN value of IN or argument of a function used as a
        comparison is not retyped for being BOOLEAN, and a bind parameter with
        another type keeps it, as one compared with a column does.

        Args:
            operand: An operand compared with the quantifier.
            aggregate: The ``any_()`` or ``all_()`` of the comparison.
            item_type: The array's element type in this dialect.
            element_comparison: Whether the comparison compares the operand
                with an element, which IN and a function used as a comparison
                do not.

        Returns:
            The operand, or a copy of the bind parameter with the element type.
        """
        if isinstance(operand, BindParameter) and (
            isinstance(item_type, types.ARRAY)
            or (
                operand.type is aggregate.element.type
                and operand.type._type_affinity is not types.ARRAY
            )
            or (element_comparison and type(operand.type) is types.Boolean)
        ):
            return operand._with_binary_element_type(item_type)
        return operand

    @override
    def visit_binary(
        self,
        binary,
        override_operator=None,
        eager_grouping=False,
        from_linter=None,
        lateral_from_linter=None,
        **kw,
    ):
        kw.update(
            eager_grouping=eager_grouping,
            from_linter=from_linter,
            lateral_from_linter=lateral_from_linter,
        )
        aggregate_on_left = isinstance(binary.left, CollectionAggregate)
        aggregate, operand = (
            (binary.left, binary.right) if aggregate_on_left else (binary.right, binary.left)
        )
        array_type = (
            self._array_type_inspector.array_type(aggregate.element.type)
            if isinstance(aggregate, CollectionAggregate)
            and not isinstance(aggregate.element, ScalarSelect)
            else None
        )
        if array_type is not None:
            item_type = _ArrayTypeInspector.item_type(array_type)
            element_comparison = not isinstance(binary, FunctionAsBinary) and (
                binary.operator not in (operators.in_op, operators.not_in_op)
            )
            if not aggregate_on_left:
                operand = self._compared_as_element(
                    operand, aggregate, item_type, element_comparison
                )
            elif binary.operator in (
                operators.between_op,
                operators.not_between_op,
            ) and isinstance(operand, ExpressionClauseList):
                # Replace the bounds in a copy, not in the caller's list.
                bounds = operand._clone()
                bounds.clauses = tuple(
                    self._compared_as_element(bound, aggregate, item_type, element_comparison)
                    for bound in operand.clauses
                )
                operand = bounds
            if from_linter is not None and operators.is_comparison(binary.operator):
                if lateral_from_linter is not None:
                    enclosing = [kw["enclosing_lateral"]]
                    lateral_from_linter.edges.update(
                        product(
                            self._original_froms(binary.left._from_objects + enclosing),
                            self._original_froms(binary.right._from_objects + enclosing),
                        )
                    )
                else:
                    from_linter.edges.update(
                        product(
                            self._original_froms(binary.left._from_objects),
                            self._original_froms(binary.right._from_objects),
                        )
                    )
            return self._quantified_comparison_sql(
                binary,
                operand,
                aggregate,
                aggregate_on_left,
                item_type,
                element_comparison,
                override_operator,
                **kw,
            )
        return super().visit_binary(binary, override_operator=override_operator, **kw)

    def _quantified_comparison_sql(
        self,
        binary,
        operand,
        aggregate,
        aggregate_on_left,
        item_type,
        element_comparison,
        override_operator,
        **kw,
    ):
        """Render a comparison with ``any_()`` or ``all_()`` of an array.

        It renders ``any_match()`` or ``all_match()`` with a lambda that
        compares each element. An operand that Athena rejects in a lambda, such
        as a subquery or a function call, is evaluated outside it and passed in
        through ``zip_with()``.

        Args:
            binary: The comparison.
            operand: The value compared with each element.
            aggregate: The ``any_()`` or ``all_()`` of the array.
            aggregate_on_left: Whether the aggregate is the left side of the comparison.
            item_type: The type of the elements.
            element_comparison: Whether the comparison compares the operand
                with an element, which IN and a function used as a comparison
                do not.
            override_operator: The operator to render instead of the comparison's.
            **kw: Compiler keyword arguments.

        Returns:
            The SQL of the comparison.
        """
        # Athena rejects a lambda that contains a subquery, an aggregate, or a
        # window function, so an operand with a subquery, a function call, or
        # a window is evaluated outside the lambda and passed in through
        # zip_with(); both bounds of BETWEEN are passed in one ROW. The values
        # of IN and the arguments of a function used as a comparison stay
        # inside it.
        moved = element_comparison and any(
            isinstance(element, (SelectBase, ScalarValues, FunctionElement, Over))
            for element in visitors.iterate(operand)
        )
        variable, *outside = self._array_lambda_names(binary, 3 if moved else 1)
        predicate = binary._clone()
        if isinstance(predicate, FunctionAsBinary):
            # Its left and right are entries of the function's argument list,
            # which the clone shares with the caller. Copy the function, its
            # grouping, and the list, not the arguments; an annotated function
            # copies the list that it memoizes, so drop that.
            sql_function = predicate.sql_function._clone()
            grouping = sql_function.clause_expr._clone()
            arguments = cast(ClauseList, grouping.element)._clone()
            arguments.clauses = list(arguments.clauses)
            grouping.element = arguments
            sql_function.clause_expr = grouping
            sql_function._reset_memoizations()
            predicate.sql_function = sql_function
        element: Column[Any] = Column(variable, item_type)
        compared = operand
        if moved:
            operand_variable, array_variable = outside
            if binary.operator in (operators.between_op, operators.not_between_op):
                low, high = operand.clauses
                compared = operand._clone()
                compared.clauses = (
                    literal_column(f"{operand_variable}[1]", low.type),
                    literal_column(f"{operand_variable}[2]", high.type),
                )
                value = f"ROW({self.process(low, **kw)}, {self.process(high, **kw)})"
            else:
                compared = Column(operand_variable, operand.type)
                value = self.process(operand, **kw)
        predicate.left, predicate.right = (
            (element, compared) if aggregate_on_left else (compared, element)
        )
        sql = super().visit_binary(predicate, override_operator=override_operator, **kw)
        function = "any_match" if aggregate.operator is operators.any_op else "all_match"
        array = self.process(aggregate.element, **kw)
        if not moved:
            return f"{function}({array}, {variable} -> {sql})"
        match = f"{function}({array_variable}, {variable} -> {sql})"
        return (
            f"zip_with(ARRAY[{value}], ARRAY[{array}], "
            f"({operand_variable}, {array_variable}) -> {match})[1]"
        )

    def visit_getitem_binary(self, binary, operator, **kw):
        """Render an ARRAY index as ``element_at()`` and an ARRAY slice as ``slice()``.

        Slice bounds are inclusive and clamped to the array. An index below 1 is
        passed to ``element_at()`` as NULL.

        Args:
            binary: The index or slice expression.
            operator: The getitem operator.
            **kw: Compiler keyword arguments.

        Returns:
            The rendered index or slice expression.

        Raises:
            CompileError: If the indexed expression is not an ARRAY, or if a slice
                step is not None or 1.
        """
        array_type = self._array_type_inspector.array_type(binary.left.type)
        if array_type is None:
            raise exc.CompileError("Athena indexing requires an ARRAY expression")
        array = self.process(binary.left, **kw)
        if isinstance(binary.right, Slice):
            bounds = binary.right
            if not isinstance(bounds.step, Null) and not (
                isinstance(bounds.step, BindParameter)
                and bounds.step.unique
                and type(bounds.step.value) is int
                and bounds.step.value == 1
            ):
                raise exc.CompileError("Athena ARRAY slices support only step=None or step=1")
            start = None if isinstance(bounds.start, Null) else self.process(bounds.start, **kw)
            stop = None if isinstance(bounds.stop, Null) else self.process(bounds.stop, **kw)
            sql = self._array_range_sql(array, start, stop)
            return self._array_slice_step(sql, bounds.step, array_type, **kw)
        index_expression = binary.right
        if (
            isinstance(index_expression, BindParameter)
            and self._array_type_inspector.array_type(index_expression.type) is not None
        ):
            index_expression = index_expression._with_binary_element_type(types.Integer())
        index = self.process(index_expression, **kw)
        # NULLIF and greatest() give NULL for an index below 1 or NULL.
        return self._array_element_sql(array, f"NULLIF(greatest({index}, 0), 0)")

    def _array_slice_step(self, sql, step, array_type, **kw):
        if isinstance(step, Null):
            return sql
        if isinstance(step, BindParameter):
            step = step._with_binary_element_type(_ArraySliceStepType())
        step_sql = self.process(step, **kw)
        message = (
            "concat('Unsupported ARRAY slice step: ', "
            f"coalesce(CAST({step_sql} AS VARCHAR), 'NULL'))"
        )

        def empty() -> str:
            if _ArrayTypeInspector.has_unknown_element(array_type):
                return self._array_slice_sql(sql, "1", "0")
            empty_type = self._dml_type_compiler.process_element(
                array_type, timestamp_precision=False
            )
            return f"CAST(ARRAY[] AS {empty_type})"

        return f"IF({step_sql} = 1, {sql}, {self._array_failure_sql(message, empty)})"

    @override
    def translate_select_structure(self, select_stmt, **kw):
        """Keep DISTINCT and ordering on native arrays before result serialization."""
        if (
            not self.stack
            and not kw.get("asfrom")
            and not select_stmt._annotations.get("_pyathena_array_result")
            and (select_stmt._distinct or select_stmt._order_by_clauses)
            and any(self._has_array_result(column) for column in select_stmt.selected_columns)
        ):
            return self._array_result_select(select_stmt)
        return select_stmt

    @override
    def visit_compound_select(self, cs, asfrom=False, compound_index=None, **kw):
        if (
            not self.stack
            and not asfrom
            and any(self._has_array_result(column) for column in cs.selected_columns)
        ):
            original_columns = list(cs.selected_columns)
            rendered = self.process(self._array_result_select(cs), **kw)
            self._result_columns = [
                entry._replace(objects=(*entry.objects, original))
                for entry, original in zip(self._result_columns, original_columns, strict=True)
            ]
            return rendered
        return super().visit_compound_select(cs, asfrom=asfrom, compound_index=compound_index, **kw)

    def _has_array_result(self, column):
        type_ = self._array_type_inspector.array_type(column.type)
        return type_ is not None and not _ArrayTypeInspector.has_unknown_element(type_)

    def _array_result_select(self, statement):
        if any(
            isinstance(column, TextClause)
            or (getattr(column, "is_literal", False) and column.name.rstrip().endswith("*"))
            for column in statement._all_selected_columns
        ):
            raise exc.CompileError(
                "Ordered, DISTINCT, and compound ARRAY results require explicit SELECT columns; "
                "use SQLAlchemy column expressions or literal_column() instead of text(), "
                "and select(table) instead of a wildcard"
            )
        if any(
            getattr(column, "is_literal", False)
            and not re.fullmatch(r'(?:[^\W\d]\w*|"(?:[^"]|"")+")', column.name)
            for column in statement._all_selected_columns
        ):
            raise exc.CompileError(
                "Literal SQL expressions in ordered, DISTINCT, and compound ARRAY results "
                "require an explicit label; use literal_column(...).label(...)"
            )
        columns = list(statement.selected_columns)
        inner = statement.order_by(None).limit(None).offset(None)
        ordering = []
        hidden: list[Any] = []
        label_resolve = (
            dict(statement.selected_columns.items())
            if isinstance(statement, CompoundSelect)
            else statement._compile_state_factory(statement, self)._label_resolve_dict[0]
        )

        def resolve_label(element: Any, **kw: Any) -> Any:
            if isinstance(element, _textual_label_reference):
                try:
                    return label_resolve[element.element]
                except KeyError as error:
                    raise exc.CompileError(
                        f"Can't resolve ARRAY ORDER BY label {element.element!r}"
                    ) from error
            if isinstance(element, _label_reference):
                return element.element
            return None

        clauses: list[Any] = []
        for clause in statement._order_by_clauses:
            if isinstance(clause, TextClause):
                try:
                    clauses.extend(TextClause(part) for part in _split_type_arguments(clause.text))
                except ValueError as error:
                    raise exc.CompileError(
                        "Textual ARRAY ordering must name selected columns; "
                        "use SQLAlchemy column expressions for other ordering"
                    ) from error
            else:
                clauses.append(clause)
        for clause in clauses:
            if isinstance(clause, TextClause):
                match = re.fullmatch(
                    r'\s*("(?:[^"]|"")+"|[\w]+)(?:\s+(ASC|DESC))?(?:\s+NULLS\s+(FIRST|LAST))?\s*',
                    clause.text,
                    re.IGNORECASE,
                )
                if match:
                    name, direction, nulls = match.groups()
                    quoted = name.startswith('"')
                    name = name[1:-1].replace('""', '"') if quoted else name
                    target = None
                    if not quoted and name.isdigit() and 1 <= int(name) <= len(columns):
                        target = columns[int(name) - 1]
                    elif name in statement.selected_columns:
                        target = statement.selected_columns[name]
                    if target is not None:
                        clause = target
                        if direction:
                            clause = clause.desc() if direction.upper() == "DESC" else clause.asc()
                        if nulls:
                            clause = (
                                clause.nulls_first()
                                if nulls.upper() == "FIRST"
                                else clause.nulls_last()
                            )
                if isinstance(clause, TextClause):
                    raise exc.CompileError(
                        "Textual ARRAY ordering must name selected columns; "
                        "use SQLAlchemy column expressions for other ordering"
                    )
            clause = visitors.replacement_traverse(clause, {}, resolve_label)
            modifiers = []
            while isinstance(clause, UnaryExpression) and clause.modifier in (
                operators.asc_op,
                operators.desc_op,
                operators.nulls_first_op,
                operators.nulls_last_op,
            ):
                modifiers.append(clause.modifier)
                clause = clause.element
            index = next((i for i, column in enumerate(columns) if column.compare(clause)), None)
            if (
                index is None
                and hasattr(inner, "add_columns")
                and not inner._distinct
                and not isinstance(clause, TextClause)
            ):
                name = f"_pyathena_order_{len(hidden)}"
                while name in statement.selected_columns:
                    name += "_"
                hidden.append(clause.label(name))
                index = len(columns) + len(hidden) - 1
            ordering.append((clause, index, modifiers))

        if hidden:
            inner = inner.add_columns(*hidden)
        source = inner.subquery()
        outer = select(*list(source.c)[: len(columns)])
        adapter = sql_util.ClauseAdapter(source)
        for clause, index, modifiers in ordering:
            expression = source.c[index] if index is not None else adapter.traverse(clause)
            if any(from_ is not source for from_ in expression._from_objects):
                raise exc.CompileError(
                    "DISTINCT and compound ARRAY ORDER BY expressions "
                    "must refer to selected columns"
                )
            for modifier in reversed(modifiers):
                expression = UnaryExpression(expression, modifier=modifier)
            outer = outer.order_by(expression)
        outer = outer.offset(statement._offset_clause)
        if statement._fetch_clause is not None:
            outer = outer.fetch(statement._fetch_clause, **statement._fetch_clause_options)
        else:
            outer = outer.limit(statement._limit_clause)
        return outer._annotate({"_pyathena_array_result": True})

    def visit_filter_func(self, fn: Function[Any], **kw: Any) -> str:
        """Render Athena ``filter()`` with a lambda expression.

        A string or untyped bind parameter second argument, such as the string
        ``"x -> x > 1"``, is the text of the lambda and is rendered unquoted, so
        pass only trusted text. Other arguments are compiled as they are.

        Args:
            fn: The function expression.
            **kw: Compiler keyword arguments.

        Returns:
            The ``filter()`` function call, such as ``filter(ARRAY[1, 2, 3], x -> x > 1)``.

        Raises:
            CompileError: If the function does not have exactly two arguments.
        """
        if len(fn.clauses.clauses) != 2:
            raise exc.CompileError(
                f"filter() function expects exactly 2 arguments, got {len(fn.clauses.clauses)}"
            )

        array_expr = fn.clauses.clauses[0]
        lambda_expr = fn.clauses.clauses[1]

        # Process the array expression normally
        array_sql = self.process(array_expr, **kw)

        if isinstance(lambda_expr, BindParameter) and isinstance(
            lambda_expr.type, (types.String, types.NullType)
        ):
            # A string bind value such as 'x -> x > 0' is the lambda itself. The
            # value is not part of the statement cache key, so it is rendered as a
            # literal_execute parameter when the statement runs, not into the
            # cached SQL. The bind type is part of the key, so the choice is too.
            lambda_sql = self.process(
                type_coerce(lambda_expr, _AthenaLambda()), **{**kw, "literal_execute": True}
            )
        else:
            # Process as regular SQL expression
            lambda_sql = self.process(lambda_expr, **kw)

        return f"filter({array_sql}, {lambda_sql})"

    @override
    def visit_truediv_binary(self, binary, operator, **kw):
        """Render true division with explicit Athena numeric coercions.

        A FLOAT operand makes both operands DOUBLE.
        Otherwise, in a division with a DECIMAL operand, Athena types the operands.
        Only a ``literal_column()`` typed DECIMAL with a precision is cast, to
        ``DECIMAL(38, scale)`` with its own scale, since Athena reads a decimal
        literal as DOUBLE; the widest precision keeps the cast from overflowing.
        An INTEGER divisor of an INTEGER dividend is made DOUBLE.
        A ``TypeDecorator`` operand is classified by its declared ``impl`` type.

        Args:
            binary: The division expression.
            operator: The division operator.
            **kw: Compiler keyword arguments.

        Returns:
            The division SQL.
        """
        left_type = self._division_operand_type(binary.left)
        right_type = self._division_operand_type(binary.right)

        if isinstance(left_type, types.Float) or isinstance(right_type, types.Float):
            division_type: TypeEngine[Any] = types.DOUBLE()
            return (
                self.process(Cast(binary.left, division_type), **kw)
                + " / "
                + self.process(Cast(binary.right, division_type), **kw)
            )

        if isinstance(left_type, types.Numeric) or isinstance(right_type, types.Numeric):
            return (
                self.process(self._cast_decimal_literal_column(binary.left, left_type), **kw)
                + " / "
                + self.process(self._cast_decimal_literal_column(binary.right, right_type), **kw)
            )

        if isinstance(left_type, types.Integer) and isinstance(right_type, types.Integer):
            return (
                self.process(binary.left, **kw)
                + " / "
                + self.process(Cast(binary.right, types.DOUBLE()), **kw)
            )

        return super().visit_truediv_binary(binary, operator, **kw)

    def _division_operand_type(self, operand):
        """Return the type that classifies an operand of a division.

        A ``TypeDecorator`` is read as its declared ``impl``, without
        ``load_dialect_impl()``. A ``with_variant()`` type is read as its base type,
        since the statement cache key does not include the variants.

        Args:
            operand: An operand of a division.

        Returns:
            The operand type, with any ``TypeDecorator`` replaced by its ``impl`` type.
        """
        type_ = operand.type
        while isinstance(type_, types.TypeDecorator):
            type_ = type_.impl_instance
        return type_

    def _cast_decimal_literal_column(self, operand, operand_type):
        """Cast a ``literal_column()`` typed DECIMAL with a precision to ``DECIMAL(38, scale)``.

        Athena reads a decimal literal such as ``5.52`` as DOUBLE, so a literal column
        keeps its declared DECIMAL type only through a cast. The widest precision keeps
        the cast from overflowing.

        Args:
            operand: An operand of a division.
            operand_type: The type that classifies the operand, from
                ``_division_operand_type()``.

        Returns:
            The cast operand, or the operand itself if it is not such a literal column.
        """
        if (
            isinstance(operand, ColumnClause)
            and operand.is_literal
            and isinstance(operand_type, types.Numeric)
            and operand_type.precision is not None
        ):
            return Cast(operand, types.DECIMAL(38, operand_type.scale or 0))
        return operand

    @override
    def visit_cast(self, cast: Cast[Any], **kwargs):
        """Render a CAST with the Athena DML name of the target type.

        Args:
            cast: The CAST expression.
            **kwargs: Compiler keyword arguments.

        Returns:
            The CAST SQL.

        Raises:
            CompileError: For a type that cannot be cast.
        """
        bound_value = cast._annotations.get("_pyathena_array_bind", False)
        inspector = self._array_type_inspector
        if (
            bound_value
            and isinstance(inspector.dialect_type(cast.type), (AthenaMap, AthenaStruct))
            and (
                inspector.has_unknown_type(cast.type) or inspector.has_imprecise_decimal(cast.type)
            )
        ):
            # A MAP or ROW whose types are not known, such as a reflected one,
            # binds its value without the cast. So does one with a decimal type
            # without a precision, which the cast would round to scale zero.
            return self.process(cast.clause, **kwargs)
        type_clause = self._dml_type_compiler.process(cast.type, require_precision=bound_value)
        return f"CAST({self.process(cast.clause, **kwargs)} AS {type_clause})"

    def visit_athena_array_json_projection(self, expression, **kw):
        """Render an ARRAY result column as a JSON envelope string.

        Args:
            expression: The ``_ArrayJSONProjection`` expression.
            **kw: Compiler keyword arguments.

        Returns:
            The SQL expression that serializes the ARRAY value as JSON.
        """
        value = self.process(expression.element, **kw)
        encoded = self._array_json(value, expression.array_type)
        # An object envelope keeps SQL NULL and CSV null markers out of the transport.
        return f"json_format(CAST(MAP(ARRAY['_pyathena_array'], ARRAY[{encoded}]) AS JSON))"

    def _array_json(self, value, type_, depth=0):
        type_ = self._array_type_inspector.dialect_type(type_)
        # Each recursive value becomes JSON, including map keys and typed scalar leaves.
        variable = f"_pyathena_array_{depth}"
        if isinstance(type_, types.ARRAY):
            child = self._array_json(variable, _ArrayTypeInspector.item_type(type_), depth + 1)
            return f"CAST(transform({value}, {variable} -> {child}) AS JSON)"
        if isinstance(type_, AthenaMap):
            key = self._array_json(f"{variable}[1]", type_.key_type, depth + 1)
            item = self._array_json(f"{variable}[2]", type_.value_type, depth + 1)
            return (
                f"CAST(transform(map_entries({value}), {variable} -> ARRAY[{key}, {item}]) AS JSON)"
            )
        if isinstance(type_, AthenaStruct) and type_.fields:
            names = ", ".join(
                self.render_literal_value(name, types.String()) for name in type_.fields
            )
            fields = ", ".join(
                self._array_json(f"({value}).{self.preparer.quote(name)}", field_type, depth + 1)
                for name, field_type in type_.fields.items()
            )
            return (
                f"IF({value} IS NULL, CAST(NULL AS JSON), "
                f"CAST(MAP(ARRAY[{names}], ARRAY[{fields}]) AS JSON))"
            )
        if isinstance(type_, (types.JSON, types.NullType, AthenaStruct)):
            return f"CAST({value} AS JSON)"
        if isinstance(type_, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return f"CAST(to_hex({value}) AS JSON)"
        return f"CAST(CAST({value} AS VARCHAR) AS JSON)"

    @override
    def limit_clause(self, select: GenerativeSelect, **kw):
        text = []
        if select._offset_clause is not None:
            text.append(" OFFSET " + self.process(select._offset_clause, **kw))
        if select._limit_clause is not None:
            text.append(" LIMIT " + self.process(select._limit_clause, **kw))
        return "\n".join(text)

    @override
    def get_from_hint_text(self, table, text):
        return text

    @override
    def format_from_hint_text(self, sqltext, table, hint, iscrud):
        """Place a time-travel hint of a table before the table's alias.

        Athena reads ``FOR ... AS OF`` between a table and its alias.
        ``SQLCompiler.visit_alias()`` passes the rendered table followed by the
        alias; in a SELECT, ``SQLCompiler.visit_table()`` passes a table without
        a schema followed by the alias that it can generate when the FROM
        clause also has an unaliased table of the same name with a schema. The
        hint goes between the table and the alias, so the table keeps its
        quoting and schema translation. Other hints, tables without an alias,
        unaliased DML target tables, and subqueries keep SQLAlchemy's placement
        after the text. Any hint that ends with a line comment also ends with a
        line break, as ``_end_line_comment()`` describes.

        Args:
            sqltext: The rendered FROM element.
            table: The element that the hint applies to.
            hint: The hint text.
            iscrud: Whether the element is the target of a DML statement.

        Returns:
            The FROM element with the hint.
        """
        # The time-travel recognition reads the hint as given: a quoted_name
        # keeps its own upper().
        ended = self._end_line_comment(hint)
        element = table
        while isinstance(element, FromClauseAlias):
            element = element.element
        if (
            isinstance(element, TableClause)
            # A DML target table keeps the default placement: its text may end
            # with what a subclass hook appended.
            and not (element is table and iscrud)
            # A hint that is not a string, unlike SQLAlchemy's annotation, is
            # not read. The type itself, not isinstance(), which a proxy can
            # satisfy.
            and issubclass(type(hint), str)
            and self._TIME_TRAVEL_HINT_PATTERN.match(hint.upper())
        ):
            try:
                parts = self._split_alias(sqltext, table, element is table)
            except Exception:
                # A table or an alias that only a subclass hook can render.
                parts = None
            if parts is not None:
                prefix, suffix = parts
                return super().format_from_hint_text(prefix, table, ended, iscrud) + suffix
        return super().format_from_hint_text(sqltext, table, ended, iscrud)

    @override
    def get_statement_hint_text(self, hint_texts):
        """Join the statement hints of a SELECT.

        Each hint that ends with a line comment also ends with a line break, as
        ``_end_line_comment()`` describes.

        Args:
            hint_texts: The statement hint texts for this dialect.

        Returns:
            The statement hint text.
        """
        return super().get_statement_hint_text(
            [self._end_line_comment(text) for text in hint_texts]
        )

    def _end_line_comment(self, hint):
        """End a hint's trailing line comment with a line break.

        What follows a hint is rendered on the hint's line, such as an alias,
        another FROM element, a JOIN, the WHERE clause of a DELETE, a UNION, or
        a closing parenthesis. A line comment at the end of the hint would turn
        that text into a comment. A hint whose last line contains ``--`` gets a
        line break, even when the ``--`` is not a comment, such as one in a
        string literal that the hint closes; a line break between tokens does
        not change what the statement does.

        Args:
            hint: A FROM hint or a statement hint.

        Returns:
            The hint, with a line break when it needs one.
        """
        # The type itself, not isinstance(), which a proxy can satisfy.
        if issubclass(type(hint), str) and "--" in hint.rpartition("\n")[2]:
            return hint + "\n"
        return hint

    def _split_alias(self, sqltext, table, is_table):
        """Split the rendered text of a FROM element before its alias.

        For an alias, the suffix is SQLCompiler's own alias name, as
        ``visit_alias()`` rendered it, without what a subclass hook may append.
        For a table, the text must continue the table as ``visit_table()``
        renders it with AS and a name, such as the alias that it generates;
        other text, such as a name that a subclass hook rendered differently,
        does not split, and text without AS does not render the table again.
        Only names that are strings, as SQLAlchemy annotates them, are rendered
        again: the identifier preparer caches what it quotes for later
        statements.

        Args:
            sqltext: The rendered FROM element.
            table: The table or alias that the hint applies to.
            is_table: Whether ``table`` is a table rather than an alias.

        Returns:
            The text before the alias and the alias suffix, or ``None`` when the
            text does not split.
        """
        # The type itself, not isinstance(), which a proxy can satisfy.
        schema = table.schema if is_table else None
        if not issubclass(type(table.name), str) or not (
            schema is None or issubclass(type(schema), str)
        ):
            return None
        if is_table:
            if self._ALIAS_KEYWORD_PATTERN.search(sqltext) is None:
                return None
            prefix = SQLCompiler.visit_table(self, table, asfrom=True)
            suffix = sqltext.removeprefix(prefix)
            if sqltext.startswith(prefix) and self._ALIAS_KEYWORD_PATTERN.match(suffix):
                # The caller's text, not the rendering, which can be a
                # quoted_name.
                return sqltext[: len(prefix)], suffix
            return None
        suffix = self.get_render_as_alias_suffix(SQLCompiler.visit_alias(self, table, ashint=True))
        prefix = sqltext.removesuffix(suffix)
        if prefix != sqltext:
            return prefix, suffix
        return None


class AthenaDDLCompiler(DDLCompiler):
    """DDL compiler for Amazon Athena CREATE TABLE and related statements.

    This compiler generates Athena-compatible DDL statements including support
    for Athena-specific table options:

    - External table creation (EXTERNAL keyword for Hive-style tables)
    - Iceberg table creation (managed tables with ACID support)
    - Amazon S3 Tables (Iceberg-backed, managed storage): set the connection
      ``catalog_name`` to ``s3tablescatalog/<table-bucket>`` and use the
      namespace as the table ``schema``. The LOCATION clause is omitted since
      storage is managed.
    - File formats: PARQUET, ORC, TEXTFILE, JSON, AVRO, etc.
    - Row formats with SerDe specifications
    - Compression settings for various file formats
    - Table locations in S3
    - Partitioning (both Hive-style and Iceberg transforms)
    - Bucketing/clustering for optimized queries

    Athena parses most DDL with Hive, so the compiler quotes identifiers with
    backticks and the DDL reserved words. ``CREATE VIEW``, ``DROP VIEW``, and
    ``CREATE TABLE AS``, which Athena parses with Trino, use the double quotes
    and reserved words of DML instead.

    Example:
        A table created with this compiler might generate::

            CREATE EXTERNAL TABLE IF NOT EXISTS my_schema.my_table (
                id INT,
                name STRING
            )
            PARTITIONED BY (
                dt STRING
            )
            STORED AS PARQUET
            LOCATION 's3://my-bucket/my-table/'
            TBLPROPERTIES ('parquet.compression' = 'SNAPPY')

    See Also:
        AWS Athena CREATE TABLE:
        https://docs.aws.amazon.com/athena/latest/ug/create-table.html
    """

    # The visit names of the DDL statements that Athena parses with Trino.
    _TRINO_STATEMENTS: ClassVar[frozenset[str]] = frozenset(
        {"create_view", "drop_view", "create_table_as"}
    )

    _parsed_by_trino: bool
    _preparer: IdentifierPreparer

    # The column option that gives the argument of each Iceberg partition
    # transform that takes one.
    _PARTITION_TRANSFORM_ARGUMENTS: ClassVar[Mapping[str, str]] = {
        AthenaPartitionTransform.PARTITION_TRANSFORM_BUCKET: "partition_transform_bucket_count",
        AthenaPartitionTransform.PARTITION_TRANSFORM_TRUNCATE: (
            "partition_transform_truncate_length"
        ),
    }

    @property  # type: ignore[explicit-override]  # python/mypy#15900
    @override
    def preparer(self) -> IdentifierPreparer:
        return self._preparer

    @preparer.setter
    def preparer(self, value: IdentifierPreparer) -> None:
        """Keep the assigned preparer for a statement in ``_TRINO_STATEMENTS``.

        Any other statement replaces a preparer that is not an
        ``AthenaDDLIdentifierPreparer`` with one. ``Compiled.__init__`` assigns
        the dialect's DML preparer and then, for a ``schema_translate_map``, a
        copy of the current preparer that renders schema placeholders, so
        translated schemas are quoted like the statement's other names.

        Args:
            value: The preparer to use.
        """
        if not self._parsed_by_trino and not isinstance(value, AthenaDDLIdentifierPreparer):
            value = AthenaDDLIdentifierPreparer(self.dialect)
        self._preparer = value

    def __init__(
        self,
        dialect: AthenaDialect,
        statement: ExecutableDDLElement,
        schema_translate_map: dict[str | None, str | None] | None = None,
        render_schema_translate: bool = False,
        compile_kwargs: dict[str, Any] | None = None,
    ):
        """Initialize the DDL compiler with the preparer for the statement's parser.

        Args:
            dialect: The Athena dialect.
            statement: The DDL statement to compile.
            schema_translate_map: Schema translation map forwarded to
                ``DDLCompiler``.
            render_schema_translate: Whether to render schema translation,
                forwarded to ``DDLCompiler``.
            compile_kwargs: Compiler keyword arguments. ``None`` is replaced with
                an empty mapping.
        """
        # Compiled.__init__ assigns the preparer before it stores the statement.
        self._parsed_by_trino = (
            statement is not None and statement.__visit_name__ in self._TRINO_STATEMENTS
        )
        super().__init__(
            dialect=dialect,
            statement=statement,
            render_schema_translate=render_schema_translate,
            schema_translate_map=schema_translate_map,
            compile_kwargs=compile_kwargs or util.immutabledict(),
        )

    def _escape_string_literal(self, value: str) -> str:
        """Return ``value`` as a DDL string literal.

        Percent signs are doubled for the ``pyformat`` parameter style, because
        the cursor formats DDL statements with their (empty) parameters.

        Args:
            value: The string to quote.

        Returns:
            The quoted string literal.
        """
        literal = hive_string_literal(value)
        if self.dialect.identifier_preparer._double_percents:
            literal = literal.replace("%", "%%")
        return literal

    def _literal(self, value: str) -> str:
        """Return ``value`` as a string literal for Trino or DuckDB.

        ``_escape_string_literal()`` writes the literals of the statements that
        Athena parses with Hive.

        Args:
            value: The string to quote.

        Returns:
            The quoted string literal, with percent signs doubled for the
            ``pyformat`` parameter style.
        """
        return self.sql_compiler.render_literal_value(value, types.String())

    def _get_ctas_property_name(self, name: str) -> str:
        """Return the name of a CREATE TABLE AS property as SQL.

        Args:
            name: The property name.

        Returns:
            The name as an identifier, quoted only when it needs quotes.
        """
        return self.preparer.quote(name)

    def _get_ctas_property_value(self, name: str, value: Any) -> str:
        """Return the value of a CREATE TABLE AS property as SQL.

        Args:
            name: The property name, for the error message.
            value: A string, a boolean, an integer, or a list or tuple of them.

        Returns:
            The value as a literal; a list or tuple as ``ARRAY[...]``.

        Raises:
            CompileError: If the value has another type.
        """
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, int):
            return str(int(value))
        if isinstance(value, str):
            return self._literal(value)
        if isinstance(value, (list, tuple)):
            items = ", ".join(self._get_ctas_property_value(name, item) for item in value)
            return f"ARRAY[{items}]"
        raise exc.CompileError(
            f"The CREATE TABLE AS property `{name}` must be a string, a boolean, an integer, "
            f"or a list or tuple of them, not {type(value).__name__}"
        )

    # Not marked with @override, because SQLAlchemy 2.0 has no such method.
    def create_table_select_suffixes(self, element: Any, type_: str, **kw: Any) -> str:
        """Return the WITH clause of CREATE TABLE AS.

        SQLAlchemy 2.1 renders the result between the table name and ``AS``.

        Args:
            element: The ``CreateTableAs`` or ``CreateView`` to compile.
            type_: ``create_table_as`` for a ``CreateTableAs``.
            **kw: Compiler keyword arguments.

        Returns:
            The ``awsathena_properties`` option as ``WITH (...)``, or an empty
            string without properties or for a view.
        """
        if type_ != "create_table_as":
            return ""
        properties = element.dialect_options["awsathena"]["properties"]
        if not properties:
            return ""
        entries = ", ".join(
            f"{self._get_ctas_property_name(name)} = {self._get_ctas_property_value(name, value)}"
            for name, value in properties.items()
        )
        return f"WITH ({entries})"

    def _get_comment_specification(self, comment: str) -> str:
        return f"COMMENT {self._escape_string_literal(comment)}"

    def _get_property_specification(self, key: Any, value: Any) -> str:
        """Return one ``'key' = 'value'`` entry of a property list.

        The key and the value are converted with ``str()`` and quoted as string
        literals, so they are the text that Athena stores.

        Args:
            key: The property name.
            value: The property value.

        Returns:
            The property entry, indented with a tab.
        """
        return (
            f"\t{self._escape_string_literal(str(key))} = {self._escape_string_literal(str(value))}"
        )

    def _get_property_entries(self, properties: str | dict[Any, Any]) -> list[str]:
        """Return the entries of a property list.

        A dict gives one entry per item, with the key and the value quoted as
        string literals. A string is a property list inserted as given.

        Args:
            properties: The properties as a dict, or as a property list string.

        Returns:
            The entries, to be joined with commas.
        """
        if isinstance(properties, dict):
            return [self._get_property_specification(k, v) for k, v in properties.items()]
        return [properties]

    def _get_table_option(
        self, name: str, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> Any:
        """Return a table option: the table's ``awsathena_<name>``, else the connection's.

        A table option that is unset or empty, such as ``""`` or ``{}``, falls back
        to the connection option of the same name.

        Args:
            name: The option name without the ``awsathena_`` prefix.
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The connection options, used for unset dialect options.

        Returns:
            The option value, or ``None`` when neither gives one.
        """
        return dialect_opts[name] or connect_opts.get(name)

    def _get_positive_integer(self, name: str, value: Any) -> int:
        """Convert an integer DDL option to the number written into the statement.

        Args:
            name: The option name to report in the error.
            value: A positive integer of any integer type except ``bool``, or a
                string of ASCII decimal digits, the form that the connection URL
                gives.

        Returns:
            The positive integer, as an ``int``.

        Raises:
            exc.CompileError: If the value is anything else, including ``None``.
        """
        if isinstance(value, str):
            number = int(value) if value.isascii() and value.isdigit() else 0
        elif isinstance(value, bool):
            number = 0
        else:
            try:
                number = operator.index(value)
            except TypeError:
                number = 0
        if number <= 0:
            raise exc.CompileError(f"`{name}` must be a positive integer, not {value!r}")
        return number

    def _get_bucket_count(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> int | None:
        """Return the number of buckets of a clustered table.

        A table ``awsathena_bucket_count`` that is set is used, and validated,
        even when it is falsy such as ``0``; otherwise the connection's
        ``bucket_count`` is. ``None`` and ``""`` leave an option unset.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The connection options.

        Returns:
            The number of buckets, or ``None`` when neither option is set.

        Raises:
            exc.CompileError: If the option used is not a positive integer.
        """
        for name, value in (
            ("awsathena_bucket_count", dialect_opts["bucket_count"]),
            ("bucket_count", connect_opts.get("bucket_count")),
        ):
            if value is not None and not (isinstance(value, str) and not value):
                return self._get_positive_integer(name, value)
        return None

    def _get_file_format_specification(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        file_format = self._get_table_option("file_format", dialect_opts, connect_opts)
        text = []
        if file_format:
            text.append(f"STORED AS {file_format}")
        return "\n".join(text)

    def _get_row_format_specification(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        row_format = self._get_table_option("row_format", dialect_opts, connect_opts)
        text = []
        if row_format:
            text.append(f"ROW FORMAT {row_format}")
        return "\n".join(text)

    def _get_serde_properties_specification(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        """Build the WITH SERDEPROPERTIES clause.

        The properties are rendered as described in ``_get_property_entries()``.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The connection options, used for unset dialect options.

        Returns:
            The WITH SERDEPROPERTIES clause, or an empty string if there are no
            properties.
        """
        serde_properties = self._get_table_option("serdeproperties", dialect_opts, connect_opts)
        text = []
        if serde_properties:
            text.append("WITH SERDEPROPERTIES (")
            text.append(",\n".join(self._get_property_entries(serde_properties)))
            text.append(")")
        return "\n".join(text)

    def _is_s3_tables_catalog(self) -> bool:
        """Return whether the engine's connections target an Amazon S3 Tables catalog.

        S3 Tables are queried by setting the connection ``catalog_name`` to
        ``s3tablescatalog/<table-bucket>`` and using the namespace as the table
        ``schema`` (a two-part ``namespace.table`` identifier). Athena rejects a
        three-part ``catalog.namespace.table`` identifier in DDL, so the catalog
        must be selected at the connection level. Such tables use managed
        storage, so their CREATE TABLE statement must omit the LOCATION clause.

        Returns:
            True if the dialect's ``default_catalog_name`` names an S3 Tables
            catalog.
        """
        catalog = cast("AthenaDialect", self.dialect).default_catalog_name or ""
        # Athena resolves catalog names case-insensitively.
        return catalog.lower().startswith(S3_TABLES_CATALOG_PREFIX)

    def _is_iceberg_table(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> bool:
        """Return whether the table properties declare an Iceberg table.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Returns:
            True if the ``table_type`` property is ``ICEBERG``, compared
            case-insensitively. Other properties do not affect the result.
        """
        properties = self._get_table_option("tblproperties", dialect_opts, connect_opts)
        if not properties:
            return False
        if isinstance(properties, dict):
            pairs = [(str(key), str(value)) for key, value in properties.items()]
        else:
            pairs = [
                (key[1:-1], value[1:-1])
                for key, value in _TABLE_PROPERTY_PATTERN.findall(properties)
            ]
        return any(
            key.lower() == "table_type" and value.lower() == "iceberg" for key, value in pairs
        )

    def _validate_s3_tables_create_table(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> None:
        """Validate a CREATE TABLE compiled against an S3 Tables catalog.

        S3 Tables support only Iceberg tables on managed storage, so the table
        must declare ``table_type`` ICEBERG and must not specify a location.
        Raising here surfaces a clear client-side error instead of emitting DDL
        that Athena would reject.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Raises:
            exc.CompileError: If the table is not Iceberg or specifies a location.
        """
        if not self._is_iceberg_table(dialect_opts, connect_opts):
            raise exc.CompileError(
                "S3 Tables support only Iceberg tables; specify the dialect keyword "
                "argument `awsathena_tblproperties={'table_type': 'ICEBERG'}`"
            )
        if dialect_opts["location"]:
            raise exc.CompileError(
                "S3 Tables use managed storage and do not accept a table location; "
                "remove the dialect keyword argument `awsathena_location`"
            )

    def _get_table_location(
        self, table: Table, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str | None:
        """Return the location of a table, ending with a slash.

        The dialect keyword argument ``awsathena_location`` gives the location.
        Without it, the location is ``<base>/<schema>/<table>/``, where the base
        is the ``location`` connection option or the dialect's
        ``default_s3_staging_dir``, and the schema is the table's schema after
        the ``schema_translate_map``. For a table left without a schema, or
        mapped to ``None``, it is the dialect's default schema: the database
        that unqualified statements run in on the connection that initialized
        the dialect. Before the dialect is initialized, a table left without
        a schema uses the ``schema_name`` that the connection URL gives, or
        Athena's ``default`` database.

        Args:
            table: The table being created.
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Returns:
            The location, or ``None`` when no option gives one.
        """
        dialect = cast("AthenaDialect", self.dialect)
        if dialect_opts["location"]:
            location = cast(str, dialect_opts["location"])
            location += "/" if not location.endswith("/") else ""
        else:
            base_location = (
                cast(str | None, connect_opts.get("location")) or dialect.default_s3_staging_dir
            )
            if not base_location:
                return None
            base_location += "/" if not base_location.endswith("/") else ""
            schema = table.schema
            if self.schema_translate_map and schema in self.schema_translate_map:
                schema = self.schema_translate_map[schema]
            # The location of a table left without a schema, or mapped to None,
            # names the default schema; SQLAlchemy qualifies a None target with
            # the same name.
            schema = schema or dialect._ddl_schema_name
            location = f"{base_location}{schema}/{table.name}/"
        return location

    def _get_table_location_specification(
        self, table: Table, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        location = self._get_table_location(table, dialect_opts, connect_opts)
        text = []
        if location:
            text.append(f"LOCATION {self._escape_string_literal(location)}")
        else:
            if connect_opts:
                raise exc.CompileError(
                    "The table needs a location: specify `awsathena_location`, the "
                    "`location` connection option, or an S3 staging directory"
                )
            raise exc.CompileError(
                "The location of the table should be specified "
                "by the dialect keyword argument `awsathena_location`"
            )
        return "\n".join(text)

    def _get_compression_property(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str | None:
        """Return the name of the table property that holds the compression.

        The property is ``parquet.compression`` for Parquet, ``orc.compress`` for
        ORC, and ``write.compression`` for other formats. The format comes from
        the file format keyword, matched case-insensitively, and otherwise from
        the row format's SerDe, so a file format given as
        ``INPUTFORMAT '...' OUTPUTFORMAT '...'``, as reflection returns it, uses
        the SerDe.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The connection options, used for unset dialect options.

        Returns:
            The property name, or ``None`` if neither the file format nor the row
            format is set.
        """
        file_format = self._get_table_option("file_format", dialect_opts, connect_opts)
        row_format = self._get_table_option("row_format", dialect_opts, connect_opts)
        if not file_format and not row_format:
            return None
        if file_format and AthenaFileFormat.is_parquet(file_format):
            return "parquet.compression"
        if file_format and AthenaFileFormat.is_orc(file_format):
            return "orc.compress"
        if row_format and AthenaRowFormatSerde.is_parquet(row_format):
            return "parquet.compression"
        if row_format and AthenaRowFormatSerde.is_orc(row_format):
            return "orc.compress"
        return "write.compression"

    def _get_table_properties_specification(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        """Build the TBLPROPERTIES clause, including the compression property.

        The properties are rendered as described in ``_get_property_entries()``.
        The compression value is added last, quoted as a string literal, under the
        name from ``_get_compression_property()``, and replaces an entry of that
        name in a dict, such as the one that reflection returns. No compression
        property is added when neither the file format nor the row format is set.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The connection options, used for unset dialect options.

        Returns:
            The TBLPROPERTIES clause, or an empty string if there are no properties.
        """
        properties = self._get_table_option("tblproperties", dialect_opts, connect_opts)
        compression = self._get_table_option("compression", dialect_opts, connect_opts)
        key = self._get_compression_property(dialect_opts, connect_opts) if compression else None
        if key and isinstance(properties, dict):
            properties = {k: v for k, v in properties.items() if str(k) != key}
        table_properties = self._get_property_entries(properties) if properties else []
        if key:
            table_properties.append(self._get_property_specification(key, compression))

        text = []
        if table_properties:
            text.append("TBLPROPERTIES (")
            text.append(",\n".join(table_properties))
            text.append(")")
        return "\n".join(text)

    @override
    def get_column_specification(self, column: Column[Any], **kwargs) -> str:
        type_ = self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        text = [f"{self.preparer.format_column(column)} {type_}"]
        if column.comment:
            text.append(f"{self._get_comment_specification(column.comment)}")
        return " ".join(text)

    @override
    def visit_check_constraint(self, constraint: CheckConstraint, **kw: Any) -> str:
        return ""

    @override
    def visit_column_check_constraint(self, constraint: CheckConstraint, **kw: Any) -> str:
        return ""

    @override
    def visit_foreign_key_constraint(self, constraint: ForeignKeyConstraint, **kw: Any) -> str:
        return ""

    @override
    def visit_primary_key_constraint(self, constraint: PrimaryKeyConstraint, **kw: Any) -> str:
        return ""

    @override
    def visit_unique_constraint(self, constraint: UniqueConstraint, **kw: Any) -> str:
        return ""

    def _get_connect_option_partitions(self, connect_opts: Mapping[str, Any]) -> list[str]:
        if connect_opts:
            partition = cast(str, connect_opts.get("partition"))
            partitions = partition.split(",") if partition else []
        else:
            partitions = []
        return partitions

    def _get_connect_option_buckets(self, connect_opts: Mapping[str, Any]) -> list[str]:
        if connect_opts:
            bucket = cast(str, connect_opts.get("cluster"))
            buckets = bucket.split(",") if bucket else []
        else:
            buckets = []
        return buckets

    def _prepared_partitions(self, column: Column[Any]):
        # https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-creating-tables.html#querying-iceberg-partitioning
        column_dialect_opts = column.dialect_options["awsathena"]
        partition_transform = column_dialect_opts["partition_transform"]

        column_name = self.preparer.format_column(column)

        partitions = []

        if partition_transform:
            if not AthenaPartitionTransform.is_valid(partition_transform):
                raise exc.CompileError(
                    "`awsathena_partition_transform` is not a supported partition transform: "
                    f"{partition_transform!r}"
                )
            # is_valid() ignores case, so the transform is looked up in lower case.
            option = self._PARTITION_TRANSFORM_ARGUMENTS.get(partition_transform.lower())
            if option:
                argument = self._get_positive_integer(
                    f"awsathena_{option}", column_dialect_opts[option]
                )
                transform_column = f"{argument}, {column_name}"
            else:
                transform_column = column_name
            partitions.append(f"\t{partition_transform}({transform_column})")
        else:
            partitions.append(f"\t{column_name}")

        return partitions

    def _prepared_columns(
        self,
        table: Table,
        is_iceberg: bool,
        create_columns: list[CreateColumn],
        connect_opts: Mapping[str, Any],
    ) -> tuple[list[str], list[str], list[str]]:
        columns, partitions, buckets = [], [], []
        conn_partitions = self._get_connect_option_partitions(connect_opts)
        conn_buckets = self._get_connect_option_buckets(connect_opts)
        for create_column in create_columns:
            column = create_column.element
            column_dialect_opts = column.dialect_options["awsathena"]
            try:
                processed = self.process(create_column)
                if processed is not None:
                    if (
                        column_dialect_opts["partition"]
                        or column.name in conn_partitions
                        or f"{table.name}.{column.name}" in conn_partitions
                    ):
                        # https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-creating-tables.html#querying-iceberg-partitioning
                        if is_iceberg:
                            partitions.extend(self._prepared_partitions(column=column))
                            columns.append(f"\t{processed}")
                        else:
                            partitions.append(f"\t{processed}")
                    else:
                        columns.append(f"\t{processed}")
                    if (
                        column_dialect_opts["cluster"]
                        or column.name in conn_buckets
                        or f"{table.name}.{column.name}" in conn_buckets
                    ):
                        buckets.append(f"\t{self.preparer.format_column(column)}")
            except exc.CompileError as e:
                raise exc.CompileError(
                    f"(in table '{table.description}', column '{column.name}'): {e.args[0]}"
                ) from e
        return columns, partitions, buckets

    @override
    def visit_create_table(self, create: CreateTable, **kwargs) -> str:
        table = create.element
        dialect_opts = table.dialect_options["awsathena"]
        dialect = cast("AthenaDialect", self.dialect)
        connect_opts = dialect._connect_options

        is_iceberg = self._is_iceberg_table(dialect_opts, connect_opts)

        # https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-creating-tables.html
        text = ["\nCREATE TABLE"] if is_iceberg else ["\nCREATE EXTERNAL TABLE"]

        if create.if_not_exists:
            text.append("IF NOT EXISTS")
        text.append(self.preparer.format_table(table))
        text.append("(")
        text = [" ".join(text)]

        columns, partitions, buckets = self._prepared_columns(
            table, is_iceberg, create.columns, connect_opts
        )
        text.append(",\n".join(columns))
        text.append(")")

        if table.comment:
            text.append(self._get_comment_specification(table.comment))

        if partitions:
            text.append("PARTITIONED BY (")
            text.append(",\n".join(partitions))
            text.append(")")

        try:
            bucket_count = self._get_bucket_count(dialect_opts, connect_opts) if buckets else None
        except exc.CompileError as e:
            raise exc.CompileError(f"(in table '{table.description}'): {e.args[0]}") from e
        if bucket_count:
            text.append("CLUSTERED BY (")
            text.append(",\n".join(buckets))
            text.append(f") INTO {bucket_count} BUCKETS")

        text.append(f"{self.post_create_table(table)}\n")
        return "\n".join(text)

    @override
    def post_create_table(self, table: Table) -> str:
        dialect_opts: _DialectArgDict = table.dialect_options["awsathena"]
        dialect = cast("AthenaDialect", self.dialect)
        connect_opts = dialect._connect_options
        if self._is_s3_tables_catalog():
            # S3 Tables are managed Iceberg tables: ROW FORMAT, SERDEPROPERTIES,
            # STORED AS, and LOCATION are not accepted, so emit only TBLPROPERTIES.
            self._validate_s3_tables_create_table(dialect_opts, connect_opts)
            text = [
                self._get_table_properties_specification(dialect_opts, connect_opts),
            ]
        else:
            text = [
                self._get_row_format_specification(dialect_opts, connect_opts),
                self._get_serde_properties_specification(dialect_opts, connect_opts),
                self._get_file_format_specification(dialect_opts, connect_opts),
                self._get_table_location_specification(table, dialect_opts, connect_opts),
                self._get_table_properties_specification(dialect_opts, connect_opts),
            ]
        return "\n".join([t for t in text if t])


class AthenaDuckDBTypeCompiler(AthenaDMLTypeCompiler):
    """Type compiler for Athena DuckDB.

    DuckDB has one type syntax for DDL statements and queries, so this compiler
    renders both the column types of CREATE TABLE and the types of CAST
    expressions. It resolves types as ``AthenaDMLTypeCompiler`` does and spells
    them for DuckDB: binary types as BLOB, a DateTime or Time type with a time
    zone as TIMESTAMPTZ or TIMETZ, ``AthenaTimestamp`` as TIMESTAMP whatever its
    precision, ARRAY as ``item[]``, and ``AthenaStruct`` as
    ``STRUCT(name type, ...)``. A Numeric type without a precision renders as
    ``DECIMAL(38, 0)``, the DECIMAL of Athena engine version 3, rather than as
    DuckDB's default ``DECIMAL(18, 3)``, so that a cast keeps the same value on
    both engines.

    Whether a table can store a type is left to Athena; for example, DuckDB
    casts to INTERVAL, which neither Hive nor Iceberg tables store.

    See Also:
        DuckDB Data Types:
        https://duckdb.org/docs/stable/sql/data_types/overview
    """

    @override
    def process(self, type_: TypeEngine[Any], **kw: Any) -> str:
        resolved = self._type_inspector.dialect_type(type_)
        if isinstance(resolved, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return "BLOB"
        return super().process(type_, **kw)

    @override
    def visit_DECIMAL(self, type_: types.DECIMAL[Any], **kw: Any) -> str:
        if type_.precision is None:
            return "DECIMAL(38, 0)"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    @override
    def visit_TIMESTAMP(self, type_: types.TIMESTAMP, **kw: Any) -> str:
        if isinstance(type_, types.DateTime) and type_.timezone:
            return "TIMESTAMPTZ"
        return "TIMESTAMP"

    @override
    def visit_TIME(self, type_: types.Time, **kw: Any) -> str:
        return "TIMETZ" if type_.timezone else "TIME"

    @override
    def visit_INTERVAL(self, type_: TypeEngine[Any], **kw: Any) -> str:
        return "INTERVAL"

    @override
    def visit_struct(self, type_: Any, **kw: Any) -> str:
        """Render a STRUCT type as ``STRUCT(name type, ...)``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The STRUCT type clause.

        Raises:
            CompileError: If the type is not an ``AthenaStruct``, has no fields,
                or has a field of unknown type.
        """
        if not isinstance(type_, AthenaStruct):
            raise exc.CompileError(f"Cannot render `{type_!r}` as STRUCT")
        if not type_.fields:
            raise exc.CompileError("STRUCT requires at least one field")
        preparer = self.dialect.identifier_preparer
        fields = ", ".join(
            f"{preparer.quote(name)} {self.process_element(field_type, **kw)}"
            for name, field_type in type_.fields.items()
        )
        return f"STRUCT({fields})"

    @override
    def visit_array(self, type_: Any, **kw: Any) -> str:
        """Render an ARRAY type as ``item[]``.

        A multidimensional ARRAY nests, as ``item[][]``.

        Args:
            type_: The type to render.
            **kw: Type-compiler keyword arguments.

        Returns:
            The ARRAY type clause.

        Raises:
            CompileError: If the type is not an ARRAY or its item type is unknown.
        """
        if not isinstance(type_, types.ARRAY):
            raise exc.CompileError(f"Cannot render `{type_!r}` as ARRAY")
        return f"{self.process_element(_ArrayTypeInspector.item_type(type_), **kw)}[]"


class AthenaDuckDBStatementCompiler(AthenaStatementCompiler):
    """Statement compiler for Athena DuckDB.

    It renders the types of CAST expressions with ``AthenaDuckDBTypeCompiler``,
    and spells the operations that DuckDB names differently from Athena engine
    version 3:

    - ARRAY operations: ``list_extract()``, ``list_slice()`` with inclusive
      bounds, ``len()``, ``repeat()`` of a list, and ``error()`` to fail a
      query with a message.
    - ``any_()`` and ``all_()``: DuckDB's ``x = ANY (array)`` and ``ALL``, for
      the comparison operators ``=``, ``<>``, ``<``, ``<=``, ``>``, and ``>=``.
      A NULL array gives NULL, as on Athena engine version 3.
    - ARRAY result columns: a JSON envelope built with ``json_object()`` and
      ``to_json()``.
    - Division: ``//`` of two integers is DuckDB's integer division, which
      truncates toward zero. DuckDB divides decimals as DOUBLE, so a Numeric
      quotient is cast to ``DECIMAL(38, max(s1, s2))``, with the scale that
      Athena engine version 3 gives it from the scales with which the SQL
      writes both operands, which for a bound ``Decimal`` is the scale of its
      value when the statement is executed, and has the precision of a
      DOUBLE; a floor division of decimals rounds the quotient to that scale
      before FLOOR, or takes FLOOR first when the scale is 0, choosing between
      the two with a CASE when the scale of a bound value is read when the
      statement is executed. Float operands divide as DOUBLE.

    See Also:
        DuckDB List Functions:
        https://duckdb.org/docs/stable/sql/functions/list
    """

    # Comparisons that DuckDB accepts with ANY and ALL of a list.
    _QUANTIFIED_OPERATORS = frozenset(
        (operators.eq, operators.ne, operators.lt, operators.le, operators.gt, operators.ge)
    )

    @util.memoized_property
    @override
    def _dml_type_compiler(self) -> AthenaDMLTypeCompiler:
        return AthenaDuckDBTypeCompiler(self.dialect)

    @override
    def _array_element_sql(self, array: str, index: str) -> str:
        return f"list_extract({array}, {index})"

    @override
    def _array_length_sql(self, array: str) -> str:
        # cardinality() returns UBIGINT, whose subtraction overflows below zero.
        return f"len({array})"

    @override
    def _array_slice_sql(self, array: str, start: str, length: str) -> str:
        return f"list_slice({array}, {start}, ({start}) + ({length}) - 1)"

    @override
    def _array_range_sql(self, array: str, start: str | None, stop: str | None) -> str:
        # list_slice() counts negative bounds from the end, and greatest() and
        # least() skip NULL arguments, so CASE clips the bounds.
        first = "1" if start is None else f"CASE WHEN {start} < 1 THEN 1 ELSE {start} END"
        last = (
            self._array_length_sql(array)
            if stop is None
            else f"CASE WHEN {stop} < 0 THEN 0 ELSE {stop} END"
        )
        return f"list_slice({array}, {first}, {last})"

    @override
    def _array_repeat_sql(self, element: str, count: str) -> str:
        return f"repeat([{element}], {count})"

    @override
    def _failure_sql(self, message: str) -> str:
        return f"error({message})"

    @override
    def _array_failure_sql(self, message: str, empty: Callable[[], str]) -> str:
        return self._failure_sql(message)

    @override
    def _quantified_comparison_sql(
        self,
        binary,
        operand,
        aggregate,
        aggregate_on_left,
        item_type,
        element_comparison,
        override_operator,
        **kw,
    ):
        """Render a comparison with ``any_()`` or ``all_()`` as DuckDB's ``ANY`` or ``ALL``.

        Raises:
            CompileError: If the comparison operator is not ``=``, ``<>``,
                ``<``, ``<=``, ``>``, or ``>=``.
        """
        operator = operators.mirror(binary.operator) if aggregate_on_left else binary.operator
        if operator not in self._QUANTIFIED_OPERATORS:
            raise exc.CompileError(
                "Athena DuckDB compares ARRAY elements with any_() and all_() only with "
                "=, <>, <, <=, >, and >="
            )
        value = self.process(operand.self_group(against=operator), **kw)
        array = self.process(aggregate.element, **kw)
        quantifier = "ANY" if aggregate.operator is operators.any_op else "ALL"
        # DuckDB's ANY of a NULL list is false and its ALL is true.
        return (
            f"CASE WHEN {array} IS NULL THEN NULL "
            f"ELSE {value}{OPERATORS[operator]}{quantifier} ({array}) END"
        )

    @override
    def visit_athena_array_json_projection(self, expression, **kw):
        value = self.process(expression.element, **kw)
        encoded = self._array_json(value, expression.array_type)
        return f"CAST(json_object('_pyathena_array', {encoded}) AS VARCHAR)"

    @override
    def _array_json(self, value, type_, depth=0):
        type_ = self._array_type_inspector.dialect_type(type_)
        variable = f"_pyathena_array_{depth}"
        if isinstance(type_, types.ARRAY):
            child = self._array_json(variable, _ArrayTypeInspector.item_type(type_), depth + 1)
            return f"to_json(list_transform({value}, lambda {variable}: {child}))"
        if isinstance(type_, AthenaMap):
            key = self._array_json(f"{variable}.key", type_.key_type, depth + 1)
            item = self._array_json(f"{variable}.value", type_.value_type, depth + 1)
            return (
                f"to_json(list_transform(map_entries({value}), lambda {variable}: [{key}, {item}]))"
            )
        if isinstance(type_, AthenaStruct) and type_.fields:
            fields = ", ".join(
                f"{self.render_literal_value(name, types.String())}, "
                + self._array_json(f"({value}).{self.preparer.quote(name)}", field_type, depth + 1)
                for name, field_type in type_.fields.items()
            )
            return f"IF({value} IS NULL, CAST(NULL AS JSON), json_object({fields}))"
        if isinstance(type_, (types.JSON, types.NullType, AthenaStruct)):
            return f"to_json({value})"
        if isinstance(type_, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return f"to_json(to_hex({value}))"
        # CAST(varchar AS JSON) parses the text on DuckDB; to_json() keeps it a string.
        return f"to_json(CAST({value} AS VARCHAR))"

    def _exact_scale(self, type_: TypeEngine[Any]) -> int | None:
        """Return the scale of an integer or decimal type, or None for another type.

        Args:
            type_: The declared type, resolved for this dialect.

        Returns:
            0 for an integer type, the scale of a Numeric type that is not a
            Float (0 without one), or None.
        """
        resolved = self._array_type_inspector.dialect_type(type_)
        if resolved._type_affinity is types.Integer:
            return 0
        if isinstance(resolved, types.Float) or not isinstance(resolved, types.Numeric):
            return None
        return resolved.scale or 0

    @override
    def visit_truediv_binary(self, binary, operator, **kw):
        sql = super().visit_truediv_binary(binary, operator, **kw)
        # Classified as the base compiler classifies them, a TypeDecorator by its impl.
        left_type = self._division_operand_type(binary.left)
        right_type = self._division_operand_type(binary.right)
        if isinstance(left_type, types.Float) or isinstance(right_type, types.Float):
            return sql
        if isinstance(left_type, types.Numeric) or isinstance(right_type, types.Numeric):
            # Only a quotient that SQLAlchemy types as a decimal is cast; an
            # INTERVAL divided by a number keeps its type.
            result_type = self._array_type_inspector.dialect_type(binary.type)
            if not isinstance(result_type, types.Numeric) or self._exact_scale(result_type) is None:
                return sql
            # The quotient takes the scale that Athena engine version 3 gives it,
            # the larger scale of its operands, and the widest precision, which
            # keeps the cast from overflowing where SQLAlchemy's type of an
            # operand is narrower than Athena's, as for sum(). An operand of
            # another type, such as NullType, has no scale.
            scales: list[int] = []
            bound: list[tuple[str, int | None, Callable[[Any], Any] | None]] = []
            for operand, operand_type in ((binary.left, left_type), (binary.right, right_type)):
                # The scale of the operand as the SQL writes it: the cast that
                # AthenaStatementCompiler gives a typed literal_column(), or the
                # operand's type for this dialect.
                written = self._cast_decimal_literal_column(operand, operand_type)
                scale = self._operand_scale(operand, self._exact_scale(written.type), bound, **kw)
                if scale is not None:
                    scales.append(scale)
            if bound:
                return f"CAST({sql} AS DECIMAL(38, {self._quotient_scale(scales, bound, **kw)}))"
            if scales:
                return f"CAST({sql} AS DECIMAL(38, {max(scales)}))"
        return sql

    def _operand_scale(
        self,
        operand: Any,
        scale: int | None,
        bound: list[tuple[str, int | None, Callable[[Any], Any] | None]],
        **kw: Any,
    ) -> int | None:
        """Return the scale of a division operand, or add a bound operand to ``bound``.

        A bound ``Decimal`` is written with the scale of its value, as its bind
        processor returns it, such as a Decimal that a TypeDecorator quantizes.
        With ``literal_binds``, the value is known when the statement is
        compiled; otherwise, ``construct_params()`` reads it when the statement
        is executed.

        Args:
            operand: An operand of a division.
            scale: The scale of the operand's type, or None for a type without one.
            bound: The bound operands whose scales are read when the statement
                is executed, which this method extends.
            **kw: Compiler keyword arguments.

        Returns:
            The scale of the operand, or None for an operand added to ``bound``
            or of a type without a scale.
        """
        # type_coerce() writes the bound parameter that it types.
        bind = operand.typed_expression if isinstance(operand, TypeCoerce) else operand
        if not isinstance(bind, BindParameter):
            return scale
        processor = bind.type.dialect_impl(self.dialect).bind_processor(self.dialect)
        if kw.get("literal_binds"):
            return self._value_scale(bind.effective_value, scale, processor)
        bound.append((self.bind_names[bind], scale, processor))
        return None

    @staticmethod
    def _value_scale(
        value: Any, fallback: int | None, processor: Callable[[Any], Any] | None = None
    ) -> int | None:
        """Return the scale with which a bound value is written.

        Args:
            value: The bound value.
            fallback: The scale of the parameter's type.
            processor: The bind processor of the parameter, which gives the
                value that the DB API formatter writes.

        Returns:
            The scale of a finite ``Decimal``, 0 for an ``int``, or the fallback
            for another value.
        """
        if value is not None and processor is not None:
            value = processor(value)
        if isinstance(value, Decimal) and value.is_finite():
            exponent = value.as_tuple().exponent
            return max(0, -exponent) if isinstance(exponent, int) else fallback
        if isinstance(value, int) and not isinstance(value, bool):
            return 0
        return fallback

    def _quotient_scale(
        self,
        scales: list[int],
        bound: list[tuple[str, int | None, Callable[[Any], Any] | None]],
        **kw: Any,
    ) -> str:
        """Render the scale of a decimal quotient with bound operands as a parameter.

        ``construct_params()`` gives the parameter its value when the statement
        is executed, from the bound values, so that a compiled statement reused
        with values of other scales casts the quotient to their scale.

        Args:
            scales: The scales of the operands that are not bound parameters.
            bound: The name of each bound operand, the scale of its type, which
                applies when its value is not a ``Decimal`` or an ``int``, and
                its bind processor.
            **kw: Compiler keyword arguments.

        Returns:
            The SQL of the parameter.
        """
        parameter = BindParameter(
            "pyathena_quotient_scale", None, type_=types.Integer(), unique=True, required=False
        )
        sql = self.process(parameter, **kw)
        if "_quotient_scales" not in self.__dict__:
            self._quotient_scales: dict[
                str, tuple[list[int], list[tuple[str, int | None, Callable[[Any], Any] | None]]]
            ] = {}
        self._quotient_scales[self.bind_names[parameter]] = (scales, bound)
        return sql

    @override
    def construct_params(self, *args: Any, **kwargs: Any) -> Any:
        """Return the parameters, with the scales of the decimal quotients of bound values.

        Args:
            *args: Positional arguments of ``SQLCompiler.construct_params()``.
            **kwargs: Keyword arguments of ``SQLCompiler.construct_params()``.

        Returns:
            The parameters.
        """
        parameters = super().construct_params(*args, **kwargs)
        quotient_scales = self.__dict__.get("_quotient_scales")
        if quotient_scales and parameters is not None:
            escaped = self.escaped_bind_names
            for name, (scales, bound) in quotient_scales.items():
                key = name if name in parameters else escaped.get(name, name)
                values = list(scales)
                for operand, fallback, processor in bound:
                    operand_key = (
                        operand if operand in parameters else escaped.get(operand, operand)
                    )
                    if operand_key not in parameters:
                        # A literal_execute value that render_postcompile has
                        # already written into the SQL; its scale was computed
                        # when it was written.
                        if key in parameters:
                            break
                        value = None
                    else:
                        value = parameters[operand_key]
                    scale = self._value_scale(value, fallback, processor)
                    if scale is not None:
                        values.append(scale)
                else:
                    parameters[key] = max(values, default=0)
        return parameters

    @override
    def visit_floordiv_binary(self, binary, operator, **kw):
        left = self.process(binary.left, **kw)
        right = self.process(binary.right, **kw)
        resolve = self._array_type_inspector.dialect_type
        if (
            resolve(binary.left.type)._type_affinity is types.Integer
            and resolve(binary.right.type)._type_affinity is types.Integer
        ):
            return f"{left} // {right}"
        quotient = f"{left} / {right}"
        scales: list[int] = []
        bound: list[tuple[str, int | None, Callable[[Any], Any] | None]] = []
        for operand in (binary.left, binary.right):
            type_scale = self._exact_scale(operand.type)
            deferred = len(bound)
            # An untyped bound value, like one of an exact type, is read when the
            # statement is executed.
            if type_scale is not None or isinstance(operand.type, types.NullType):
                scale = self._operand_scale(operand, type_scale, bound, **kw)
            else:
                scale = None
            if scale is not None:
                scales.append(scale)
            elif len(bound) == deferred:
                # An operand without an exact scale, such as a DOUBLE, leaves the
                # quotient a DOUBLE.
                return f"FLOOR({quotient})"
        if bound:
            # The scale of a bound value is known when the statement is
            # executed, so both forms below are written and the scale selects one.
            scale_sql = self._quotient_scale(scales, bound, **kw)
            return (
                f"CASE WHEN {scale_sql} = 0 THEN CAST(FLOOR({quotient}) AS DECIMAL(38, 0)) "
                f"ELSE FLOOR(CAST({quotient} AS DECIMAL(38, {scale_sql}))) END"
            )
        scale = max(scales)
        if scale:
            # FLOOR of the DOUBLE quotient can be one too low (0.29 / 0.01 is
            # 28.999999999999996), so the quotient is first rounded to the
            # scale that Athena engine version 3 gives it, max(s1, s2).
            return f"FLOOR(CAST({quotient} AS DECIMAL(38, {scale})))"
        return f"CAST(FLOOR({quotient}) AS DECIMAL(38, 0))"


class AthenaDuckDBDDLCompiler(AthenaDDLCompiler):
    """DDL compiler for Athena DuckDB.

    CREATE TABLE takes the same dialect options as on Athena engine version 3
    and renders DuckDB's syntax::

        CREATE TABLE IF NOT EXISTS my_schema.my_table (
            id INTEGER,
            dt VARCHAR
        )
        PARTITIONED BY (
            dt
        )
        WITH (
            type = 'ICEBERG',
            location = 's3://my-bucket/my_schema/my_table/'
        )

    - ``type`` is ICEBERG when the ``table_type`` table property is ICEBERG,
      and HIVE otherwise. The other table properties follow as quoted options.
    - ``format`` is the file format and ``compression`` the compression.
    - ``location`` is the table location, or the default location of Athena
      engine version 3: the ``location`` connection option or the dialect's
      ``default_s3_staging_dir``, followed by the schema, after the
      ``schema_translate_map``, and the table name. One of them is required.
    - Partition columns, with their Iceberg transforms, are listed by name in
      PARTITIONED BY and keep their place among the columns.
    - The row format, SerDe properties, and bucketing have no DuckDB
      counterpart and raise ``CompileError``.

    Identifiers are quoted with the dialect's identifier preparer. Comments are
    not part of CREATE TABLE: SQLAlchemy sets them with separate statements,
    ``ALTER TABLE ... SET (comment = ...)`` for the table and
    ``COMMENT ON COLUMN`` for its columns.
    """

    # DuckDB parses every statement, so keep the preparer that SQLAlchemy
    # assigns: the dialect's, or its copy that applies a schema_translate_map,
    # which DDL on Athena engine version 3 applies too.
    @property  # type: ignore[explicit-override]  # python/mypy#15900
    @override
    def preparer(self) -> IdentifierPreparer:
        return self._preparer

    @preparer.setter
    def preparer(self, value: IdentifierPreparer) -> None:
        self._preparer = value

    @override
    def _get_ctas_property_name(self, name: str) -> str:
        # As a string literal, which a name such as format-version needs.
        return self._literal(name)

    @override
    def get_column_specification(self, column: Column[Any], **kwargs) -> str:
        type_ = self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        return f"{self.preparer.format_column(column)} {type_}"

    def _get_table_location_option(
        self, table: Table, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> str:
        """Return the table location, ending with a slash.

        Args:
            table: The table to create.
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Returns:
            The location.

        Raises:
            CompileError: If neither the table nor the connection gives a location.
        """
        # The same location as on Athena engine version 3.
        location = self._get_table_location(table, dialect_opts, connect_opts)
        if not location:
            raise exc.CompileError(
                "Athena DuckDB requires a table location; specify the dialect keyword "
                "argument `awsathena_location`, the `location` connection option, or an "
                "S3 staging directory"
            )
        return location

    def _get_table_property_options(
        self, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> list[tuple[str, str]]:
        """Return the table properties other than ``table_type`` as key and value pairs.

        Args:
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Returns:
            The properties, with the quotes and backslash escapes of a property
            string removed.
        """
        properties = self._get_table_option("tblproperties", dialect_opts, connect_opts)
        if not properties:
            return []
        if isinstance(properties, dict):
            pairs = [(str(key), str(value)) for key, value in properties.items()]
        else:
            pairs = [
                (re.sub(r"\\(.)", r"\1", key[1:-1]), re.sub(r"\\(.)", r"\1", value[1:-1]))
                for key, value in _TABLE_PROPERTY_PATTERN.findall(properties)
            ]
        return [(key, value) for key, value in pairs if key.lower() != "table_type"]

    def _check_unsupported_options(
        self, table: Table, dialect_opts: _DialectArgDict, connect_opts: Mapping[str, Any]
    ) -> None:
        """Reject the table options that Athena DuckDB has no counterpart for.

        Args:
            table: The table to create.
            dialect_opts: The table's ``awsathena_*`` dialect options.
            connect_opts: The dialect connection options.

        Raises:
            CompileError: If the table has a row format, SerDe properties, a
                bucket count, or bucketed columns.
        """
        options = {
            "row_format": self._get_table_option("row_format", dialect_opts, connect_opts),
            "serdeproperties": self._get_table_option(
                "serdeproperties", dialect_opts, connect_opts
            ),
            "bucket_count": self._get_bucket_count(dialect_opts, connect_opts),
        }
        unsupported = [f"`{name}`" for name, value in options.items() if value]
        conn_buckets = self._get_connect_option_buckets(connect_opts)
        if any(
            column.dialect_options["awsathena"]["cluster"]
            or column.name in conn_buckets
            or f"{table.name}.{column.name}" in conn_buckets
            for column in table.columns
        ):
            unsupported.append("`cluster`")
        if unsupported:
            raise exc.CompileError(
                f"Athena DuckDB does not support the table options {', '.join(unsupported)} "
                f"(in table '{table.description}')"
            )

    @override
    def visit_create_table(self, create: CreateTable, **kwargs) -> str:
        table = create.element
        dialect_opts = table.dialect_options["awsathena"]
        dialect = cast("AthenaDialect", self.dialect)
        connect_opts = dialect._connect_options
        self._check_unsupported_options(table, dialect_opts, connect_opts)

        text = ["\nCREATE TABLE"]
        if create.if_not_exists:
            text.append("IF NOT EXISTS")
        text.append(self.preparer.format_table(table))
        text.append("(")
        text = [" ".join(text)]

        columns, partitions = [], []
        conn_partitions = self._get_connect_option_partitions(connect_opts)
        for create_column in create.columns:
            column = create_column.element
            try:
                processed = self.process(create_column)
            except exc.CompileError as e:
                raise exc.CompileError(
                    f"(in table '{table.description}', column '{column.name}'): {e.args[0]}"
                ) from e
            if processed is not None:
                columns.append(f"\t{processed}")
                if (
                    column.dialect_options["awsathena"]["partition"]
                    or column.name in conn_partitions
                    or f"{table.name}.{column.name}" in conn_partitions
                ):
                    partitions.extend(self._prepared_partitions(column=column))
        text.append(",\n".join(columns))
        text.append(")")

        if partitions:
            text.append("PARTITIONED BY (")
            text.append(",\n".join(partitions))
            text.append(")")

        table_type = "ICEBERG" if self._is_iceberg_table(dialect_opts, connect_opts) else "HIVE"
        options = [f"\ttype = {self._literal(table_type)}"]
        file_format = self._get_table_option("file_format", dialect_opts, connect_opts)
        if file_format:
            options.append(f"\tformat = {self._literal(file_format)}")
        compression = self._get_table_option("compression", dialect_opts, connect_opts)
        if compression:
            options.append(f"\tcompression = {self._literal(compression)}")
        location = self._get_table_location_option(table, dialect_opts, connect_opts)
        options.append(f"\tlocation = {self._literal(location)}")
        options.extend(
            f"\t{self._literal(key)} = {self._literal(value)}"
            for key, value in self._get_table_property_options(dialect_opts, connect_opts)
        )
        text.append("WITH (")
        text.append(",\n".join(options))
        text.append(")\n")
        return "\n".join(text)

    def _column_name(self, column: Column[Any]) -> str:
        return f"{self.preparer.format_table(column.table)}.{self.preparer.format_column(column)}"

    @override
    def visit_set_table_comment(self, create, **kw: Any) -> str:
        table = self.preparer.format_table(create.element)
        return f"ALTER TABLE {table} SET (comment = {self._literal(create.element.comment)})"

    @override
    def visit_drop_table_comment(self, drop, **kw: Any) -> str:
        # Athena rejects a NULL comment; reflection reports an empty one as none.
        table = self.preparer.format_table(drop.element)
        return f"ALTER TABLE {table} SET (comment = '')"

    @override
    def visit_set_column_comment(self, create, **kw: Any) -> str:
        # Qualify the column with the table's schema, which SQLAlchemy leaves out.
        column = self._column_name(create.element)
        return f"COMMENT ON COLUMN {column} IS {self._literal(create.element.comment)}"

    @override
    def visit_drop_column_comment(self, drop, **kw: Any) -> str:
        return f"COMMENT ON COLUMN {self._column_name(drop.element)} IS NULL"
