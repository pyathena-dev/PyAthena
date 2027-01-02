..
   Copyright 2025 The PyAthena authors

   Licensed under the MIT License.
   See LICENSE or https://opensource.org/licenses/MIT.

   SPDX-License-Identifier: MIT

.. _api_spark:

Spark Integration
=================

This section covers Apache Spark-specific sessions, cursors, and execution management.

Spark Connect Sessions
----------------------

.. autoclass:: pyathena.spark.session.SparkConnectSession
   :members:

Spark Cursors
-------------

.. autoclass:: pyathena.spark.cursor.SparkCursor
   :members:
   :inherited-members:

.. autoclass:: pyathena.spark.async_cursor.AsyncSparkCursor
   :members:
   :inherited-members:

Spark Base Classes
------------------

.. autoclass:: pyathena.spark.common.SparkBaseCursor
   :members:
   :inherited-members:

.. autoclass:: pyathena.spark.common.WithCalculationExecution
   :members:
   :inherited-members: