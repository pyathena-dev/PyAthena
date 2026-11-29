..
   Copyright 2025 The PyAthena authors

   Licensed under the MIT License.
   See LICENSE or https://opensource.org/licenses/MIT.

   SPDX-License-Identifier: MIT

.. _api_converters:

Data Conversion
===============

This section covers data type converters and parameter formatters.

Type Converters
---------------

Result type names in ``cursor.description`` are lowercase base names, such as
``decimal`` for ``DECIMAL(10,2)`` and ``array`` for ``INTEGER[]`` on Athena DuckDB.

.. autoclass:: pyathena.converter.Converter
   :members:

.. autoclass:: pyathena.converter.DefaultTypeConverter
   :members:

Result Stream Converters
------------------------

When the rows are read from ``GetQueryResultStream``, which ``result_fetcher="auto"``
does for managed query results on Athena DuckDB, ``Cursor``, ``DictCursor``, and their
variants read typed Arrow values instead of text, and convert them with a stream
converter, given to ``connect()`` or ``cursor()`` as ``stream_converter``.

.. automodule:: pyathena.stream.converter
   :no-members:
   :no-special-members:

.. autoclass:: pyathena.stream.converter.StreamConverter
   :members:

.. autoclass:: pyathena.stream.converter.DefaultStreamTypeConverter
   :members:

.. _result_stream_frames:

Result Stream Frames
--------------------

When the rows are read from ``GetQueryResultStream``, the Arrow, pandas, and Polars
cursors read the record batches of the stream into their tables and DataFrames,
without a converter. Before the tables and DataFrames are built, these Arrow types
of the stream are replaced, in arrays, maps, and structs too; pandas and Polars
then convert the Arrow types as they do:

- ``BOOLEAN`` (``arrow.bool8``): ``bool``
- ``HUGEINT``, ``UHUGEINT``: ``decimal256(39, 0)``; ``Int128`` and ``UInt128`` in
  Polars, which holds no Decimal of 39 digits and does not convert these types to
  Arrow or pandas
- ``UUID``, ``JSON``, ``TIME WITH TIME ZONE``, ``BIT``, ``BIGNUM``: the text that
  DuckDB writes, as ``GetQueryResults`` gives it
- ``INTERVAL``: kept in Arrow; DuckDB's text in pandas and Polars. A time that
  DuckDB's writer wrapped around raises ``DataError`` when it is not whole
  microseconds, and otherwise goes unnoticed.
- ``TIME_NS``: kept in Arrow and Polars; DuckDB's text in pandas, whose times hold
  no nanoseconds
- ``GEOMETRY`` and other extension types: kept in Arrow; their storage type, such
  as ``binary``, in pandas and Polars

A dictionary-encoded column is decoded when its values are replaced, and in
Polars when its values are not text. Run-end-encoded columns are not decoded.

pandas converts the tables as ``pandas.read_parquet()`` converts an UNLOAD result,
so that, without ``dtype_backend``, integers with NULL become ``float64``.

The fetch methods of ``ArrowCursor`` return the values of its table, except those of
``TIMESTAMP_NS``, ``TIMESTAMPTZ_NS``, and ``TIME_NS``, which Python cannot hold: they
are DuckDB's text, as ``Cursor``, ``DictCursor``, and their variants return them by
default. The values of a
run-end-encoded column are those that pyarrow's ``to_pylist()`` reads.

Parameter Formatters
--------------------

In 4.0, the private ``pyathena.formatter._escape_presto`` helper is removed.
Callers of that helper can use ``pyathena.formatter._escape_trino`` instead.

.. autoclass:: pyathena.formatter.Formatter
   :members:

.. autoclass:: pyathena.formatter.DefaultParameterFormatter
   :members:

.. autoclass:: pyathena.formatter.DuckDBParameterFormatter
   :members:
