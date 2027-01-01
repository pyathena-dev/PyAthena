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

.. autoclass:: pyathena.formatter.Formatter
   :members:

.. autoclass:: pyathena.formatter.DefaultParameterFormatter
   :members:

.. autoclass:: pyathena.formatter.DuckDBParameterFormatter
   :members:

.. autoclass:: pyathena.formatter.HivePartitionValue

SQL Literals
------------

These functions render a Python value as an Athena SQL literal, or, for NaN and infinity in
``double_literal``, as an expression such as ``nan()`` or ``-infinity()``.
``duckdb_decimal_literal`` renders a ``Decimal`` for Athena DuckDB, which reads the literal of
``decimal_literal`` as ``DECIMAL(18,3)``, and ``duckdb_interval_literal`` a ``timedelta``, since
Athena DuckDB rejects the ``DAY TO SECOND`` qualifier of ``interval_literal``.
``hive_quoted_identifier`` renders a name as a quoted identifier, and ``hive_partition_value`` a
partition value of a partition spec of ``ALTER TABLE``, such as ``ADD PARTITION``,
``DROP PARTITION``, or ``PARTITION (...) SET LOCATION``.
The string literal, identifier, and partition value functions do not double ``%``.

.. autofunction:: pyathena.formatter.trino_string_literal

.. autofunction:: pyathena.formatter.hive_string_literal

.. autofunction:: pyathena.formatter.hive_quoted_identifier

.. autofunction:: pyathena.formatter.hive_partition_value

.. autofunction:: pyathena.formatter.date_literal

.. autofunction:: pyathena.formatter.timestamp_literal

.. autofunction:: pyathena.formatter.interval_literal

.. autofunction:: pyathena.formatter.duckdb_interval_literal

.. autofunction:: pyathena.formatter.double_literal

.. autofunction:: pyathena.formatter.decimal_literal

.. autofunction:: pyathena.formatter.duckdb_decimal_literal

.. autofunction:: pyathena.formatter.varbinary_literal

In 5.0, these functions replace the following private helpers of ``pyathena.formatter``, which are removed:

- ``_escape_trino`` (which replaced ``_escape_presto`` in 4.0): use ``trino_string_literal``.
- ``_escape_hive``: use ``hive_string_literal``.
- ``_date_literal``, ``_timestamp_literal``, and ``_float_literal``: use ``date_literal``,
  ``timestamp_literal``, and ``double_literal``.

SQL Identifiers
---------------

.. autofunction:: pyathena.formatter.trino_quoted_identifier
