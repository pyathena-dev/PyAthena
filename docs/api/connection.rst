..
   Copyright 2025 The PyAthena authors

   Licensed under the MIT License.
   See LICENSE or https://opensource.org/licenses/MIT.

   SPDX-License-Identifier: MIT

.. _api_connection:

Connection and Cursors
======================

This section covers the core connection functionality and basic cursor operations.

Connection
----------

.. automodule:: pyathena
   :members:
   :exclude-members: aio_connect

.. autoclass:: pyathena.connection.Connection
   :members:
   :inherited-members:

Engines
-------

The engine of each query decides how PyAthena builds its request; see :ref:`duckdb`.

.. autoclass:: pyathena.engine.EngineProfile
   :no-members:
   :no-special-members:

.. py:data:: pyathena.engine.ENGINE_VERSION_3
   :type: EngineProfile

   The built-in profile of Athena engine version 3.

.. py:data:: pyathena.engine.ENGINE_DUCKDB
   :type: EngineProfile

   The built-in profile of Athena DuckDB.

.. autodata:: pyathena.engine.ATHENA_ENGINE_VERSION_3

   The name of Athena engine version 3, for ``connect(engine_version=...)``.

.. autodata:: pyathena.engine.ATHENA_DUCKDB

   The name of Athena DuckDB, for ``connect(engine_version=...)``.

Result Fetchers
---------------

.. autodata:: pyathena.result_fetcher.ResultFetcher

   The values of the ``result_fetcher`` option; see :ref:`result-fetchers`.

Execution Options
-----------------

.. autoclass:: pyathena.options.ExecuteOptions
   :members:

Standard Cursors
----------------

.. autoclass:: pyathena.cursor.Cursor
   :members:
   :inherited-members:

.. autoclass:: pyathena.cursor.DictCursor
   :members:
   :inherited-members:

Asynchronous Cursors
--------------------

.. autoclass:: pyathena.async_cursor.AsyncCursor
   :members:
   :inherited-members:

.. autoclass:: pyathena.async_cursor.AsyncDictCursor
   :members:
   :inherited-members:

Result Sets
-----------

.. autoclass:: pyathena.result_set.AthenaResultSet
   :members:
   :inherited-members:

.. autoclass:: pyathena.result_set.AthenaDictResultSet
   :members:
   :inherited-members:

.. autoclass:: pyathena.result_set.AthenaResultSetMetadataReader
   :members:

.. autoclass:: pyathena.result_set.AthenaUnloadResultSetMetadataReader
   :members:

.. autoclass:: pyathena.result_set.WithResultSet
   :members: