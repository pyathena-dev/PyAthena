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

.. autoclass:: pyathena.converter.Converter
   :members:

.. autoclass:: pyathena.converter.DefaultTypeConverter
   :members:

Parameter Formatters
--------------------

.. autoclass:: pyathena.formatter.Formatter
   :members:

.. autoclass:: pyathena.formatter.DefaultParameterFormatter
   :members:

SQL Literals
------------

These functions render a Python value as an Athena SQL literal, or, for NaN and infinity in
``double_literal``, as an expression such as ``nan()`` or ``-infinity()``.
``hive_quoted_identifier`` renders a name as a quoted identifier, and ``hive_partition_value`` a
partition value of ``ALTER TABLE ... ADD PARTITION``.
The string literal, identifier, and partition value functions do not double ``%``.

.. autofunction:: pyathena.formatter.trino_string_literal

.. autofunction:: pyathena.formatter.hive_string_literal

.. autofunction:: pyathena.formatter.hive_quoted_identifier

.. autofunction:: pyathena.formatter.hive_partition_value

.. autofunction:: pyathena.formatter.date_literal

.. autofunction:: pyathena.formatter.timestamp_literal

.. autofunction:: pyathena.formatter.interval_literal

.. autofunction:: pyathena.formatter.double_literal

.. autofunction:: pyathena.formatter.decimal_literal

.. autofunction:: pyathena.formatter.varbinary_literal

In 5.0, these functions replace the following private helpers of ``pyathena.formatter``, which are removed:

- ``_escape_trino`` (which replaced ``_escape_presto`` in 4.0): use ``trino_string_literal``.
- ``_escape_hive``: use ``hive_string_literal``.
- ``_date_literal``, ``_timestamp_literal``, and ``_float_literal``: use ``date_literal``,
  ``timestamp_literal``, and ``double_literal``.

SQL Identifiers
---------------

.. autofunction:: pyathena.formatter.trino_quoted_identifier
