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

With ``result_fetcher="GetQueryResultStream"``, the row cursors read typed Arrow
values instead of text, and convert them with a stream converter, given to
``connect()`` or ``cursor()`` as ``stream_converter``.

.. automodule:: pyathena.stream.converter
   :no-members:
   :no-special-members:

.. autoclass:: pyathena.stream.converter.StreamConverter
   :members:

.. autoclass:: pyathena.stream.converter.DefaultStreamTypeConverter
   :members:

Result Stream Frames
--------------------

With ``result_fetcher="GetQueryResultStream"``, the Arrow, pandas, and Polars
cursors read the record batches of the stream into their frames, without a
converter. The types that pandas or Polars do not read are replaced:

.. automodule:: pyathena.stream.frame
   :no-members:
   :no-special-members:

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
