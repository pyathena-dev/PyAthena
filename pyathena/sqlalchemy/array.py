"""Athena ARRAY types, expressions, JSON projection, and nested value processing."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy import cast, exc, types, util
from sqlalchemy.sql import operators, sqltypes
from sqlalchemy.sql.cache_key import NO_CACHE
from sqlalchemy.sql.elements import BinaryExpression, BindParameter, ColumnElement, Null, Slice
from sqlalchemy.sql.schema import Column
from sqlalchemy.sql.type_api import TypeEngine
from sqlalchemy.sql.visitors import InternalTraversal

from pyathena.formatter import _ComplexParameter, varbinary_literal
from pyathena.sqlalchemy.temporal import AthenaDate, AthenaInterval, AthenaTimestamp
from pyathena.util import override

# SQLAlchemy 2.0.0's ARRAY comparator is not generic at runtime.
if TYPE_CHECKING:
    from sqlalchemy.sql.type_api import _ResultProcessorType

    _ArrayComparatorBase = sqltypes.ARRAY.Comparator[Any]
    # Type-checked as the TypeEngine that each subclass also derives from.
    _CompositeValueTypeBase = TypeEngine[dict[str, Any]]
else:
    _ArrayComparatorBase = sqltypes.ARRAY.Comparator
    _CompositeValueTypeBase = object

_DecodeType = Callable[[Any, TypeEngine[Any], bool], Any]


class _CompositeValueType(_CompositeValueTypeBase):
    """Base of the MAP and ROW types, whose values the ARRAY value processor handles.

    The processor binds, renders, and decodes these values and ARRAY elements
    recursively. Each type supplies its constructor name, its element types,
    and how to split and decode a value.
    """

    _constructor: ClassVar[str]

    def _element_types(self) -> list[TypeEngine[Any]]:
        """Return the declared types of the elements, such as the key and value types.

        Returns:
            The element types; none for a ROW without fields.
        """
        raise NotImplementedError

    def _elements(self, value: Any) -> list[tuple[Any, TypeEngine[Any]]]:
        """Split a value into the arguments of its constructor, each with its type.

        Args:
            value: The Python value.

        Returns:
            The constructor arguments and their types.
        """
        raise NotImplementedError

    def _decode_value(self, value: Any, decode: _DecodeType, as_tuple: bool) -> Any:
        """Decode a fetched value, decoding each element with ``decode``.

        Args:
            value: The value as JSON decoded it.
            decode: The processor's decoder of an element with its type.
            as_tuple: Whether the ARRAY elements become tuples.

        Returns:
            The Python value.
        """
        raise NotImplementedError

    @override
    def bind_expression(self, bindvalue):
        """Cast a bound value to its declared Athena type."""
        return _ArrayTypeInspector.bind_cast(bindvalue, self)

    @override
    def bind_processor(self, dialect):
        """Return a processor that passes a value as an Athena constructor."""
        return _ArrayValueProcessor(self, dialect).bind

    @override
    def literal_processor(self, dialect):
        """Return a processor that renders an Athena constructor literal."""
        return _ArrayValueProcessor(self, dialect).literal


class AthenaArray(sqltypes.ARRAY[Any]):
    """SQLAlchemy type for Athena ARRAY complex type.

    ARRAY represents an ordered collection of elements of the same type.

    Args:
        item_type: SQLAlchemy type for array elements. Defaults to String.
        as_tuple: Return tuples instead of lists. Defaults to False.
        dimensions: Fixed number of array dimensions. Defaults to one dimension.
        zero_indexes: Translate zero-based SQLAlchemy indexes to one-based SQL indexes.

    Example:
        >>> from sqlalchemy import Column, Table, MetaData, types
        >>> from pyathena.sqlalchemy.types import AthenaArray
        >>> metadata = MetaData()
        >>> posts = Table('posts', metadata,
        ...     Column('tags', AthenaArray(types.String))
        ... )

    See Also:
        AWS Athena ARRAY Type:
        https://docs.aws.amazon.com/athena/latest/ug/arrays.html
    """

    __visit_name__ = "array"

    class Comparator(_ArrayComparatorBase):
        """Build array indexing expressions with inclusive SQL slice bounds."""

        @override
        def _setup_getitem(self, index):
            if isinstance(index, slice):
                if index.step is not None and (type(index.step) is not int or index.step != 1):
                    raise exc.CompileError("Athena ARRAY slices support only step=None or step=1")
                start, stop = index.start, index.stop
                if self.type.zero_indexes:
                    start = start + 1 if start is not None else None
                    stop = stop + 1 if stop is not None else None
                return operators.getitem, Slice(start, stop, None), self.type
            if self.type.zero_indexes:
                index = index + 1
            return operators.getitem, index, _ArrayTypeInspector.item_type(self.type)

    comparator_factory = Comparator

    def __init__(
        self,
        item_type: Any = None,
        as_tuple: bool = False,
        dimensions: int | None = None,
        zero_indexes: bool = False,
    ) -> None:
        """Initialize the ARRAY type.

        Args:
            item_type: SQLAlchemy type or type class of the array elements. A type
                class is instantiated. Defaults to ``String``.
            as_tuple: Return tuples instead of lists.
            dimensions: Fixed number of array dimensions, a positive integer.
            zero_indexes: Translate zero-based SQLAlchemy indexes to one-based SQL
                indexes.

        Raises:
            ValueError: If ``dimensions`` is not a positive integer, or if both a
                nested ARRAY ``item_type`` and ``dimensions`` are given.
        """
        if dimensions is not None and (
            isinstance(dimensions, bool) or not isinstance(dimensions, int) or dimensions < 1
        ):
            raise ValueError("ARRAY dimensions must be a positive integer.")
        item_type = item_type() if isinstance(item_type, type) else item_type
        if isinstance(item_type, sqltypes.ARRAY):
            if dimensions is not None:
                raise ValueError("Use either nested ARRAY types or dimensions, not both.")
            # Preserve the public nested AthenaArray constructor and item_type.
            super().__init__(sqltypes.String(), as_tuple, dimensions, zero_indexes)
            self.item_type = item_type
        else:
            super().__init__(item_type or sqltypes.String(), as_tuple, dimensions, zero_indexes)

    @property
    @override
    def _static_cache_key(self):
        return (
            super()._static_cache_key,
            _ArrayTypeInspector.element_keys([self.item_type]),
        )

    @override
    def bind_expression(self, bindvalue):
        """Cast a bound ARRAY value to its declared Athena element type."""
        return _ArrayTypeInspector.bind_cast(bindvalue, self)

    @override
    def bind_processor(self, dialect):
        """Return a processor that marks native ARRAY, MAP, and ROW parameters."""
        return _ArrayValueProcessor(self, dialect).bind

    @override
    def literal_processor(self, dialect):
        """Return a processor that renders typed Athena array literals."""
        return _ArrayValueProcessor(self, dialect).literal

    @override
    def column_expression(self, colexpr):
        """Project the outer ARRAY result as JSON while retaining its Python type."""
        return (
            colexpr
            if _ArrayTypeInspector.has_unknown_element(self)
            else _ArrayJSONProjection(colexpr, self)
        )

    @override
    def result_processor(self, dialect, coltype):
        """Return a processor that restores the declared Python element types."""
        return _ArrayValueProcessor(self, dialect).result


class _ArraySliceStepType(types.TypeDecorator[int]):
    """Validate step values when SQLAlchemy reuses a generic ARRAY slice statement."""

    impl = types.Integer
    cache_ok = True

    @override
    def process_bind_param(self, value, dialect):
        if type(value) is not int or value != 1:
            raise ValueError("Athena ARRAY slices support only step=None or step=1")
        return value

    @override
    def process_literal_param(self, value, dialect):
        return self.process_bind_param(value, dialect)


class ARRAY(AthenaArray):
    """Uppercase alias for AthenaArray type."""

    __visit_name__ = "ARRAY"


class _ArrayJSONProjection(ColumnElement[Any]):
    """SQL expression that serializes an outer SELECT's ARRAY column as JSON.

    SQLAlchemy calls ``AthenaArray.column_expression`` for result columns, so
    predicates and intermediate SELECTs keep using native ARRAY values. The
    Athena statement compiler renders this wrapper as a JSON envelope; the
    ARRAY result processor then restores its declared Python element types.

    ``type`` keeps the original column type, including an outer TypeDecorator's
    result processor. ``array_type`` describes the native ARRAY value that the
    compiler must serialize. This object represents SQL, not fetched row data.
    """

    __visit_name__ = "athena_array_json_projection"
    inherit_cache = True
    _traverse_internals = [  # noqa: RUF012
        ("element", InternalTraversal.dp_clauseelement),
        ("type", InternalTraversal.dp_type),
        ("array_type", InternalTraversal.dp_type),
    ]

    def __init__(self, element, type_):
        self.element = element
        self.type = element.type
        self.array_type = type_


class _TypeIdentityKey:
    """A cache key component that equals only the component of the same type object.

    It compares the type with ``is``, also when a type class defines its own
    equality. It holds a strong reference to the type, so a cache that keeps
    the key keeps the type alive, and its ``id()`` is not reused while the key
    exists.
    """

    __slots__ = ("type_",)

    def __init__(self, type_: TypeEngine[Any]) -> None:
        """Create the component for a type object.

        Args:
            type_: The type object.
        """
        self.type_ = type_

    @override
    def __eq__(self, other: object) -> bool:
        return isinstance(other, _TypeIdentityKey) and other.type_ is self.type_

    @override
    def __hash__(self) -> int:
        return id(self.type_)


class _ArrayTypeInspector:
    """Interpret nested ARRAY element types for SQL compilation and value conversion.

    Type inspection is shared by the compiler and value processors. Resolving
    a TypeDecorator uses the current dialect; dimensions and unknown elements
    can be inspected without one.
    """

    # The name of every PyAthena dialect, whose variants the cache keys include.
    dialect_name: ClassVar[str] = "awsathena"

    def __init__(self, dialect: Any) -> None:
        self.dialect = dialect
        # Keyed by id(), with the type kept alive, because a type need not be hashable.
        self._decorator_impls: dict[int, tuple[TypeEngine[Any], TypeEngine[Any]]] = {}
        self._native_implementations: dict[int, tuple[TypeEngine[Any], TypeEngine[Any] | None]] = {}

    def array_type(self, type_: TypeEngine[Any]) -> sqltypes.ARRAY[Any] | None:
        """Resolve the dialect's ARRAY implementation through variants and decorators."""
        implementation = type_.dialect_impl(self.dialect)
        while isinstance(implementation, types.TypeDecorator):
            implementation = self.decorator_impl(implementation)
        return implementation if isinstance(implementation, sqltypes.ARRAY) else None

    @staticmethod
    def item_type(type_: sqltypes.ARRAY[Any]) -> TypeEngine[Any]:
        if type_.dimensions is not None and type_.dimensions > 1:
            return AthenaArray(
                type_.item_type,
                as_tuple=type_.as_tuple,
                dimensions=type_.dimensions - 1,
                zero_indexes=type_.zero_indexes,
            )
        return type_.item_type

    def variant(self, type_: TypeEngine[Any]) -> TypeEngine[Any] | None:
        """Return the type that replaces a declared type for this dialect.

        That is the type's ``with_variant()`` type, or the native type that the
        dialect uses for an emulated ``Interval()``, ``AthenaInterval``.

        Args:
            type_: The declared type.

        Returns:
            The replacing type, or None when the dialect uses the declared type.
        """
        replacement = type_._variant_mapping.get(self.dialect.name)
        if replacement is not None or not isinstance(type_, types.Interval):
            return replacement
        # Declared types, and implementations resolved once per decorator, are
        # the same for every value, so each Interval is adapted once.
        entry = self._native_implementations.get(id(type_))
        if entry is None:
            implementation = self.dialect.type_descriptor(type_)
            native = None if isinstance(implementation, types.TypeDecorator) else implementation
            entry = self._native_implementations[id(type_)] = (type_, native)
        return entry[1]

    def decorator_impl(self, type_: types.TypeDecorator[Any]) -> TypeEngine[Any]:
        """Return the implementation of a TypeDecorator, resolved once per decorator.

        ``load_dialect_impl()`` may return a new type on each call, so resolving
        it once keeps the types of its elements, and their cached processors
        and native types, the same across values and executions.

        Args:
            type_: The declared TypeDecorator.

        Returns:
            Its implementation for this dialect.
        """
        entry = self._decorator_impls.get(id(type_))
        if entry is None:
            variant = self.variant(type_)
            implementation = (
                variant if variant is not None else type_.load_dialect_impl(self.dialect)
            )
            entry = self._decorator_impls[id(type_)] = (type_, implementation)
        return entry[1]

    def dialect_type(self, type_: TypeEngine[Any]) -> TypeEngine[Any]:
        """Resolve the type this dialect uses for a SQLAlchemy type.

        Takes the Athena variant from ``with_variant()`` and the implementation
        of a TypeDecorator until neither applies.

        Args:
            type_: The declared type.

        Returns:
            The resolved type.
        """
        while True:
            variant = self.variant(type_)
            if variant is not None:
                type_ = variant
            elif isinstance(type_, types.TypeDecorator):
                type_ = self.decorator_impl(type_)
            else:
                return type_

    @staticmethod
    def bind_cast(bindvalue: BindParameter[Any], type_: TypeEngine[Any]) -> ColumnElement[Any]:
        """Cast a bound ARRAY, MAP, or ROW value to its declared type.

        The cast also gives an empty or NULL-only value its declared types.

        Args:
            bindvalue: The bound parameter.
            type_: The declared type.

        Returns:
            The cast parameter.
        """
        return cast(bindvalue, type_)._annotate({"_pyathena_array_bind": True})

    def has_unknown_type(self, type_: TypeEngine[Any]) -> bool:
        """Return whether this dialect cannot name a type, so a value cannot be cast to it.

        The type is unknown when it, or one of its elements, resolves to
        ``NullType``, or when it is a ROW without fields.

        Args:
            type_: The declared type.

        Returns:
            True if the type or one of its elements is unknown.
        """
        type_ = self.dialect_type(type_)
        if isinstance(type_, sqltypes.ARRAY):
            return self.has_unknown_type(self.item_type(type_))
        if isinstance(type_, _CompositeValueType):
            element_types = type_._element_types()
            # A ROW without fields cannot be cast either.
            return not element_types or any(self.has_unknown_type(item) for item in element_types)
        return isinstance(type_, types.NullType)

    def has_imprecise_decimal(self, type_: TypeEngine[Any]) -> bool:
        """Return whether a type, or one of its elements, is a decimal type without a precision.

        A cast to Athena's ``DECIMAL`` without a precision rounds a value to
        scale zero. ``Float`` and its subclasses are not decimal types.

        Args:
            type_: The declared type.

        Returns:
            True if the type or one of its elements resolves to a ``Numeric``
            without a precision.
        """
        type_ = self.dialect_type(type_)
        if isinstance(type_, sqltypes.ARRAY):
            return self.has_imprecise_decimal(self.item_type(type_))
        if isinstance(type_, _CompositeValueType):
            return any(self.has_imprecise_decimal(item) for item in type_._element_types())
        if isinstance(type_, types.Float):
            return False
        return isinstance(type_, types.Numeric) and type_.precision is None

    @staticmethod
    def element_keys(element_types: list[TypeEngine[Any]]) -> tuple[Any, ...]:
        """Return what the cache keys of element types omit.

        SQLAlchemy's cache key of a type omits its variants, but the cast of an
        ARRAY, MAP, or ROW value names the element type of the Athena variant,
        and its value processors use that type, so the keys of these types add
        the keys of their elements' Athena variants. Variants for other
        dialects do not change the Athena SQL.

        The key of a type that cannot produce one, such as a TypeDecorator
        with ``cache_ok=False``, is ``NO_CACHE``, and SQLAlchemy does not detect
        it nested in another key, so two types with different elements of that
        kind would have equal keys, and a statement would use the compiled SQL
        and bind processors of the other one. The keys of these types therefore
        add the identity of such an element type, so a statement uses only the
        compiled statements of the same element objects. An element type with
        an Athena variant is not used for Athena, so only its variant is read.
        ``NO_CACHE`` is not used as the key of the whole type: a bound
        parameter includes its type's key without detecting ``NO_CACHE``, so
        values of different types would share a statement.

        The key of an ARRAY, MAP, or ROW element of PyAthena includes these
        keys of its own elements, and is never ``NO_CACHE``; the item type of
        SQLAlchemy's ARRAY, also as a variant, is read here.

        Args:
            element_types: The declared element types.

        Returns:
            For each element type, the key of its Athena variant with these
            keys of that variant, or else its identity if it cannot produce a
            key, and these keys of the item type of a SQLAlchemy ARRAY.
        """
        keys = []
        for element in element_types:
            variant = element._variant_mapping.get(_ArrayTypeInspector.dialect_name)
            if variant is not None:
                key: Any = (variant._static_cache_key, _ArrayTypeInspector.element_keys([variant]))
            elif (
                not isinstance(element, (AthenaArray, _CompositeValueType))
                and element._static_cache_key is NO_CACHE
            ):
                key = _TypeIdentityKey(element)
            else:
                key = ()
            keys.append(
                (
                    key,
                    _ArrayTypeInspector.element_keys([element.item_type])
                    if isinstance(element, sqltypes.ARRAY) and not isinstance(element, AthenaArray)
                    else (),
                )
            )
        return tuple(keys)

    @staticmethod
    def has_unknown_element(type_: TypeEngine[Any]) -> bool:
        if isinstance(type_, sqltypes.ARRAY):
            return _ArrayTypeInspector.has_unknown_element(type_.item_type)
        if isinstance(type_, _CompositeValueType):
            return any(
                _ArrayTypeInspector.has_unknown_element(item) for item in type_._element_types()
            )
        return isinstance(type_, types.NullType)


class _ArrayValueProcessor:
    """Convert ARRAY values and their typed elements to and from Athena transport.

    SQLAlchemy constructs processors per type and dialect. Keep that context
    here and share the recursive ARRAY/MAP/ROW traversal across bind parameters,
    SQL literals, and fetched JSON results.
    """

    def __init__(self, type_: TypeEngine[Any], dialect: Any) -> None:
        self.type_ = type_
        self.dialect = dialect
        self._type_inspector = _ArrayTypeInspector(dialect)
        # Keyed by id(), with the type kept alive, because a type need not be hashable.
        self._result_processors: dict[
            int, tuple[TypeEngine[Any], _ResultProcessorType[Any] | None]
        ] = {}

    def bind(self, value: Any) -> Any:
        return self._bind(value, self.type_)

    def literal(self, value: Any) -> str:
        return self._literal(value, self.type_)

    def result(self, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError:
                # Textual SQL does not receive column_expression. Preserve the
                # DBAPI's raw fallback when native nested data is ambiguous.
                return value
        if isinstance(value, dict) and "_pyathena_array" in value:
            value = value["_pyathena_array"]
        return self._decode(
            value,
            self.type_,
            self.type_.as_tuple if isinstance(self.type_, sqltypes.ARRAY) else False,
        )

    @staticmethod
    def _complex_values(value: Any, type_: TypeEngine[Any]):
        if isinstance(type_, sqltypes.ARRAY):
            if not isinstance(value, (list, tuple)):
                raise TypeError("ARRAY values must be lists or tuples.")
            item_type = _ArrayTypeInspector.item_type(type_)
            return "ARRAY", [(item, item_type) for item in value]
        if isinstance(type_, _CompositeValueType):
            return type_._constructor, type_._elements(value)
        return None

    def _bind(self, value: Any, type_: TypeEngine[Any]) -> Any:
        variant = self._type_inspector.variant(type_)
        if variant is not None:
            return self._bind(value, variant)
        if isinstance(type_, types.TypeDecorator):
            if type(type_).bind_processor is not types.TypeDecorator.bind_processor:
                # The dialect's copy of the decorator uses its native implementation.
                processor = type_.dialect_impl(self.dialect).bind_processor(self.dialect)
                return processor(value) if processor else value
            if type_._has_bind_processor:
                value = type_.process_bind_param(value, self.dialect)
            return self._bind(value, self._type_inspector.decorator_impl(type_))
        if value is None:
            return None
        if isinstance(type_, _CompositeValueType) and not type_._element_types():
            # A ROW without fields, such as a reflected one, passes its value
            # to the cursor as it is.
            return value
        complex_values = self._complex_values(value, type_)
        if complex_values is not None:
            constructor, items = complex_values
            return _ComplexParameter(
                constructor, tuple(self._bind(item, item_type) for item, item_type in items)
            )
        if isinstance(type_, types.JSON):
            serializer = self.dialect._json_serializer or json.dumps
            # Read when the value is processed: SQLAlchemy keeps processors
            # per dialect, and the first connection can change the engine.
            function = self.dialect._engine_syntax.json_parse_function
            return _ComplexParameter(function, (serializer(value),))
        if isinstance(value, (list, tuple, Mapping)):
            raise TypeError("ARRAY element shape does not match its declared type.")
        if isinstance(type_, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return bytes(value)
        if isinstance(type_, (types.Date, types.DateTime)):
            return value
        processor = type_.dialect_impl(self.dialect).bind_processor(self.dialect)
        return processor(value) if processor else value

    def _literal(self, value: Any, type_: TypeEngine[Any]) -> str:
        variant = self._type_inspector.variant(type_)
        if variant is not None:
            return self._literal(value, variant)
        if isinstance(type_, types.TypeDecorator):
            if type(type_).literal_processor is not types.TypeDecorator.literal_processor:
                literal_override = type_.dialect_impl(self.dialect).literal_processor(self.dialect)
                if literal_override is not None:
                    return literal_override(value)
            if type_._has_literal_processor:
                value = type_.process_literal_param(value, self.dialect)
            elif type_._has_bind_processor:
                value = type_.process_bind_param(value, self.dialect)
            elif isinstance(type_, types.Interval):
                # The emulated Interval converts a timedelta in bind_processor().
                interval_processor = type_.bind_processor(self.dialect)
                value = interval_processor(value) if interval_processor else value
            return self._literal(value, self._type_inspector.decorator_impl(type_))
        if value is None:
            return "NULL"
        complex_values = self._complex_values(value, type_)
        if complex_values is not None:
            constructor, items = complex_values
            opening, closing = ("[", "]") if constructor == "ARRAY" else ("(", ")")
            values = ", ".join(self._literal(item, item_type) for item, item_type in items)
            return f"{constructor}{opening}{values}{closing}"
        if isinstance(type_, types.JSON):
            serializer = self.dialect._json_serializer or json.dumps
            processor = types.String().literal_processor(self.dialect)
            function = self.dialect._engine_syntax.json_parse_function
            return f"{function}({processor(serializer(value))})"
        if isinstance(value, (list, tuple, Mapping)):
            raise TypeError("ARRAY element shape does not match its declared type.")
        if isinstance(type_, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return varbinary_literal(bytes(value))
        processor = type_.dialect_impl(self.dialect).literal_processor(self.dialect)
        if processor is None:
            raise exc.CompileError(f"No ARRAY element literal processor for {type_!r}.")
        return str(processor(value))

    def _is_float(self, type_: TypeEngine[Any]) -> bool:
        """Return whether a type resolves to a Float type through variants and decorators.

        Args:
            type_: The declared type.

        Returns:
            True if the dialect uses a Float type for it.
        """
        while True:
            variant = self._type_inspector.variant(type_)
            if variant is not None:
                type_ = variant
            elif isinstance(type_, types.TypeDecorator):
                type_ = self._type_inspector.decorator_impl(type_)
            else:
                return isinstance(type_, types.Float)

    def _result_processor(self, type_: TypeEngine[Any]) -> _ResultProcessorType[Any] | None:
        """Return the dialect's result processor of an element type, cached per type.

        Args:
            type_: The declared element type.

        Returns:
            The processor, or None if the type has none.
        """
        entry = self._result_processors.get(id(type_))
        if entry is None:
            entry = self._result_processors[id(type_)] = (
                type_,
                type_.dialect_impl(self.dialect).result_processor(self.dialect, None),
            )
        return entry[1]

    def _decode(self, value: Any, type_: TypeEngine[Any], as_tuple: bool = False) -> Any:
        variant = self._type_inspector.variant(type_)
        if (variant is None and isinstance(type_, types.Float)) or (
            (variant is not None or isinstance(type_, types.TypeDecorator))
            and self._is_float(type_)
        ):
            # Convert as a column of the declared type: its processor, including
            # a variant's or a TypeDecorator's, receives the float that the
            # cursor returns.
            processor = self._result_processor(type_)
            value = None if value is None else float(value)
            return processor(value) if processor else value
        if variant is not None:
            return self._decode(value, variant, as_tuple)
        if isinstance(type_, types.TypeDecorator):
            value = self._decode(value, self._type_inspector.decorator_impl(type_), as_tuple)
            if type(type_).result_processor is not types.TypeDecorator.result_processor:
                processor = type_.dialect_impl(self.dialect).result_processor(self.dialect, None)
                return processor(value) if processor else value
            if type_._has_result_processor:
                return type_.process_result_value(value, self.dialect)
            return value
        if value is None:
            return None
        if isinstance(type_, sqltypes.ARRAY):
            item_type = _ArrayTypeInspector.item_type(type_)
            items = [self._decode(item, item_type, as_tuple) for item in value]
            return tuple(items) if as_tuple else items
        if isinstance(type_, _CompositeValueType):
            return type_._decode_value(value, self._decode, as_tuple)
        if isinstance(type_, types.JSON):
            return value
        if isinstance(type_, types.Boolean):
            return value if isinstance(value, bool) else value.lower() == "true"
        if isinstance(type_, types.Integer):
            return int(value)
        if isinstance(type_, types.Numeric):
            return Decimal(value) if type_.asdecimal else float(value)
        if isinstance(type_, (types.DateTime, AthenaTimestamp)):
            return value if isinstance(value, datetime) else datetime.fromisoformat(value)
        if isinstance(type_, AthenaInterval):
            return type_.parse(value)
        if isinstance(type_, (types.Date, AthenaDate)):
            return value if isinstance(value, date) else date.fromisoformat(value)
        if isinstance(type_, (types.LargeBinary, types.BINARY, types.VARBINARY)):
            return value if isinstance(value, bytes) else bytes.fromhex(value)
        if isinstance(type_, types.String):
            value = str(value)
            processor = self._result_processor(type_)
            return processor(value) if processor else value
        return value


class _ArrayAssignmentType(types.TypeDecorator[Any]):
    """Preserve declared element processors for ARRAY assignment values."""

    impl = types.NullType
    cache_ok = True

    def __init__(self, item_type):
        super().__init__()
        self.item_type = item_type

    @override
    def bind_processor(self, dialect):
        processor = _ArrayValueProcessor(self.item_type, dialect)

        def process(value):
            value = processor.bind(value)
            if isinstance(value, (bytes, bytearray)):
                return _ComplexParameter("FROM_HEX", (value.hex(),))
            return value

        return process

    @override
    def literal_processor(self, dialect):
        return _ArrayValueProcessor(self.item_type, dialect).literal

    @override
    def bind_expression(self, bindvalue):
        expression = self.item_type.bind_expression(bindvalue)
        return bindvalue if expression is None else expression


class _ArrayWriteIndexType(types.TypeDecorator[int]):
    """Reject non-integer and NULL bound ARRAY write indices."""

    impl = types.Integer
    cache_ok = True

    @override
    def process_bind_param(self, value, dialect):
        if type(value) is not int:
            raise ValueError("ARRAY write indices must be non-NULL integers")
        return value

    @override
    def process_literal_param(self, value, dialect):
        return self.process_bind_param(value, dialect)


class _ArrayUpdate(ColumnElement[Any]):
    """Whole-column expression generated from one partial ARRAY assignment."""

    __visit_name__ = "athena_array_update"
    inherit_cache = True
    _traverse_internals = [  # noqa: RUF012
        ("column", InternalTraversal.dp_clauseelement),
        ("path", InternalTraversal.dp_clauseelement_list),
        ("value", InternalTraversal.dp_clauseelement),
        ("type", InternalTraversal.dp_type),
    ]

    def __init__(self, column, path, value, value_type):
        self.column = column
        self.path = path
        self.type = column.type
        self.value_type = value_type
        self.value = (
            value._with_binary_element_type(
                _ArrayAssignmentType(value_type if value.type._isnull else value.type)
            )
            if isinstance(value, BindParameter)
            else value
        )

    @property
    @override
    def _from_objects(self):
        return self.column._from_objects + self.value._from_objects

    @classmethod
    def rewrite(cls, statement, dialect):
        """Rewrite the partial ARRAY assignments of an UPDATE into whole-column ones.

        The values of ``ordered_values()`` keep their order: SQLAlchemy 2.0
        keeps them in ``_ordered_values``, and SQLAlchemy 2.1, which removed
        that attribute, keeps them in ``_values`` with ``_maintain_values_ordering``,
        which ``_clone()`` copies.

        Args:
            statement: The UPDATE statement.
            dialect: The dialect that compiles it.

        Returns:
            A copy of the statement with each partial ARRAY assignment replaced
            by an assignment of the whole column, or the statement itself when
            it assigns no ARRAY element or slice.

        Raises:
            CompileError: If a partial ARRAY assignment does not target a
                ``Column`` of the table being updated, uses a slice before its
                final index, or shares its column key with another assignment
                of the statement. SQLAlchemy 2.1 keeps only the last value of a
                key passed more than once to ``ordered_values()``, before this
                method runs.
        """
        inspector = _ArrayTypeInspector(dialect)
        ordered_values = getattr(statement, "_ordered_values", None)
        values = (
            ordered_values
            if ordered_values is not None
            else list((statement._values or {}).items())
        )
        rewritten = []
        seen = set()
        partial = set()
        for key, value in values:
            base = key
            path: list[Any] = []
            while isinstance(base, BinaryExpression) and base.operator is operators.getitem:
                if inspector.array_type(base.left.type) is None:
                    break
                path.insert(0, base.right)
                base = base.left
            name = base if isinstance(base, str) else getattr(base, "key", None)
            if path:
                if (
                    not isinstance(base, Column)
                    or base.table is None
                    or base.table._deannotate() is not statement.table._deannotate()
                ):
                    raise exc.CompileError("ARRAY updates require a column of the target table")
                if name in seen:
                    raise exc.CompileError("Only one assignment per ARRAY column is supported")
                if any(isinstance(index, Slice) for index in path[:-1]):
                    raise exc.CompileError("Only the final ARRAY update index can be a slice")
                partial.add(name)
                value_type = key.type
                value = cls(base, path, value, value_type)
                key = base
            elif name in partial:
                raise exc.CompileError("Only one assignment per ARRAY column is supported")
            seen.add(name)
            rewritten.append((key, value))
        if not partial:
            return statement
        result = statement._clone()
        if ordered_values is not None:
            result._ordered_values = rewritten
        else:
            result._values = util.immutabledict(rewritten)
        return result


class _ArrayUpdateCompiler:
    """Render an ARRAY assignment by rebuilding its affected nested arrays."""

    def __init__(self, compiler):
        self.compiler = compiler
        self._type_inspector = _ArrayTypeInspector(compiler.dialect)

    def process(self, expression, **kw):
        compiler = self.compiler
        value = expression.value
        final_slice = isinstance(expression.path[-1], Slice)
        if final_slice and (
            isinstance(value, Null)
            or (
                isinstance(value, BindParameter)
                and not value.required
                and value.callable is None
                and value.value is None
            )
        ):
            raise exc.CompileError("An ARRAY slice assignment requires a non-NULL array")
        rhs = compiler.process(value, **kw)
        rhs_type = compiler._dml_type_compiler.process_element(
            expression.value_type, require_precision=True
        )
        rhs = f"CAST({rhs} AS {rhs_type})"
        if final_slice:
            # Reject SQL expressions that evaluate to NULL without issuing a second statement.
            message = (
                "concat('NULL ARRAY slice assignment', "
                f"coalesce(CAST({compiler._array_length_sql(rhs)} AS VARCHAR), ''))"
            )
            failure = compiler._array_failure_sql(message, lambda: f"CAST(ARRAY[] AS {rhs_type})")
            rhs = f"IF({rhs} IS NULL, {failure}, {rhs})"
        return self._rebuild(
            compiler.process(expression.column, **kw), expression.type, expression.path, rhs, **kw
        )

    def _index_sql(self, index: ColumnElement[Any], **kw):
        compiler = self.compiler
        if isinstance(index, Null):
            raise exc.CompileError("ARRAY write indices must be non-NULL positive integers")
        if (
            isinstance(index, BindParameter)
            and not index.required
            and index.callable is None
            and (type(index.value) is not int or index.value <= 0)
        ):
            raise exc.CompileError(
                "ARRAY write indices must be positive integers after normalization"
            )
        if not isinstance(index.type, (types.Integer, types.NullType)) and not (
            isinstance(index, BindParameter)
            and self._type_inspector.array_type(index.type) is not None
        ):
            raise exc.CompileError("ARRAY write indices must be integers")

        if isinstance(index, BindParameter):
            index = index._with_binary_element_type(_ArrayWriteIndexType())
        sql = compiler.process(index, **kw)
        failure = compiler._failure_sql(
            f"concat('Invalid ARRAY index: ', coalesce(CAST({sql} AS VARCHAR), 'NULL'))"
        )
        return f"IF({sql} > 0, {sql}, {failure})"

    def _rebuild(self, array, array_type, path, rhs, **kw):
        compiler = self.compiler
        array_type = self._type_inspector.array_type(array_type)
        if array_type is None:
            raise exc.CompileError("Partial ARRAY updates require an ARRAY column type")
        array_sql_type = compiler._dml_type_compiler.process_element(array_type)
        array = f"coalesce({array}, CAST(ARRAY[] AS {array_sql_type}))"
        bound = path[0]
        if isinstance(bound, Slice):
            return self._rebuild_slice(array, array_type, bound, rhs, **kw)
        return self._rebuild_element(array, array_type, bound, path[1:], rhs, **kw)

    def _prefix_and_padding(self, array, start, array_type):
        compiler = self.compiler
        length = compiler._array_length_sql(array)
        prefix = compiler._array_slice_sql(array, "1", f"least({start} - 1, {length})")
        element_type = compiler._dml_type_compiler.process_element(
            _ArrayTypeInspector.item_type(array_type)
        )
        padding = compiler._array_repeat_sql(
            f"CAST(NULL AS {element_type})",
            f"CAST(greatest({start} - 1 - {length}, 0) AS INTEGER)",
        )
        return prefix, padding

    def _rebuild_slice(self, array, array_type, bound, rhs, **kw):
        if not isinstance(bound.step, Null) and not (
            isinstance(bound.step, BindParameter)
            and bound.step.unique
            and type(bound.step.value) is int
            and bound.step.value == 1
        ):
            raise exc.CompileError("Athena ARRAY slices support only step=None or step=1")
        compiler = self.compiler
        length = compiler._array_length_sql(array)
        start = "1" if isinstance(bound.start, Null) else self._index_sql(bound.start, **kw)
        stop = length if isinstance(bound.stop, Null) else self._index_sql(bound.stop, **kw)
        prefix, padding = self._prefix_and_padding(array, start, array_type)
        tail_start = f"greatest({start}, {stop} + 1)"
        suffix = compiler._array_slice_sql(
            array, tail_start, f"greatest({length} - {tail_start} + 1, 0)"
        )
        return compiler._array_slice_step(
            f"concat({prefix}, {padding}, {rhs}, {suffix})", bound.step, array_type, **kw
        )

    def _rebuild_element(self, array, array_type, bound, remaining_path, rhs, **kw):
        compiler = self.compiler
        index = self._index_sql(bound, **kw)
        previous = compiler._array_element_sql(array, index)
        replacement = (
            self._rebuild(
                previous, _ArrayTypeInspector.item_type(array_type), remaining_path, rhs, **kw
            )
            if remaining_path
            else rhs
        )
        prefix, padding = self._prefix_and_padding(array, index, array_type)
        length = compiler._array_length_sql(array)
        suffix = compiler._array_slice_sql(
            array, f"{index} + 1", f"greatest({length} - {index}, 0)"
        )
        return f"concat({prefix}, {padding}, ARRAY[{replacement}], {suffix})"
