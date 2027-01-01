..
   Copyright 2025 The PyAthena authors

   Licensed under the MIT License.
   See LICENSE or https://opensource.org/licenses/MIT.

   SPDX-License-Identifier: MIT

.. _api_errors:

Exception Handling
==================

This section covers all PyAthena exception classes and error handling.

Exception Hierarchy
--------------------

.. automodule:: pyathena.error
   :no-members:

Base Exceptions
---------------

.. autoclass:: pyathena.error.Error
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.Warning
   :members:
   :show-inheritance:

Interface Errors
-----------------

.. autoclass:: pyathena.error.InterfaceError
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.DatabaseError
   :members:
   :show-inheritance:

Data Errors
-----------

.. autoclass:: pyathena.error.DataError
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.IntegrityError
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.InternalError
   :members:
   :show-inheritance:

Operational Errors
------------------

.. autoclass:: pyathena.error.OperationalError
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.ProgrammingError
   :members:
   :show-inheritance:

.. autoclass:: pyathena.error.NotSupportedError
   :members:
   :show-inheritance:
