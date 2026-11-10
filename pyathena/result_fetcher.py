# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Where a result set reads the rows of a query from.

The ``result_fetcher`` option of :func:`pyathena.connect`, ``Connection.cursor()``,
and ``execute()`` takes one of these values:

- ``"auto"``: the default. The result sets that read result files read them from S3
  when the query has an output location, and the rows from ``GetQueryResults``
  otherwise; the other result sets read ``GetQueryResults``.
- ``"GetQueryResults"``: the rows from ``GetQueryResults``.
- ``"S3"``: the result file of the query, or the Parquet files of its ``UNLOAD``,
  from S3.

A forced value that cannot be served raises ``ProgrammingError`` instead of falling
back. The values follow the ``ResultFetcher`` option of the Athena JDBC and ODBC
drivers.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Literal

from pyathena.error import ProgrammingError

if TYPE_CHECKING:
    from collections.abc import Collection

    from pyathena.model import AthenaQueryExecution

AUTO: Final = "auto"
GET_QUERY_RESULTS: Final = "GetQueryResults"
S3: Final = "S3"

ResultFetcher = Literal["auto", "GetQueryResults", "S3"]

RESULT_FETCHERS: frozenset[str] = frozenset({AUTO, GET_QUERY_RESULTS, S3})


def validate_result_fetcher(result_fetcher: str) -> None:
    """Reject a value that is not a result fetcher.

    Args:
        result_fetcher: The value given for the ``result_fetcher`` option.

    Raises:
        ProgrammingError: If the value is not one of :data:`RESULT_FETCHERS`.
    """
    if result_fetcher not in RESULT_FETCHERS:
        raise ProgrammingError(
            f"Unknown result_fetcher {result_fetcher!r}; "
            f"expected one of {', '.join(repr(v) for v in sorted(RESULT_FETCHERS))}."
        )


def check_result_fetcher(
    result_fetcher: str, supported: Collection[str], unload_query: bool
) -> None:
    """Reject a result fetcher that cannot serve a query, before the query starts.

    Args:
        result_fetcher: The requested result fetcher.
        supported: The result fetchers that the cursor's result set reads.
        unload_query: Whether the cursor wraps the query in ``UNLOAD``, whose result
            is read only from its Parquet files.

    Raises:
        ProgrammingError: If the value is unknown, the result set does not read it,
            or it is ``"GetQueryResults"`` for a query wrapped in ``UNLOAD``.
    """
    validate_result_fetcher(result_fetcher)
    if result_fetcher == AUTO:
        return
    if result_fetcher not in supported:
        raise ProgrammingError(f"This cursor does not support result_fetcher={result_fetcher!r}.")
    if result_fetcher == GET_QUERY_RESULTS and unload_query:
        raise ProgrammingError(
            "The result of a query wrapped in UNLOAD cannot be read with "
            "result_fetcher='GetQueryResults'."
        )


def select_result_fetcher(
    query_execution: AthenaQueryExecution, result_fetcher: str, supported: Collection[str]
) -> str:
    """Select where a result set reads the rows of a succeeded query from.

    Args:
        query_execution: The succeeded query execution.
        result_fetcher: The requested result fetcher.
        supported: The result fetchers that the result set reads.

    Returns:
        ``"GetQueryResults"`` or ``"S3"``.

    Raises:
        ProgrammingError: If a forced value cannot serve the query, such as ``"S3"``
            for a query without an output location.
    """
    output_location = query_execution.output_location
    if result_fetcher == AUTO:
        return S3 if output_location and S3 in supported else GET_QUERY_RESULTS
    validate_result_fetcher(result_fetcher)
    if result_fetcher not in supported:
        raise ProgrammingError(
            f"This result set does not support result_fetcher={result_fetcher!r}."
        )
    if result_fetcher == S3 and not output_location:
        raise ProgrammingError(
            "result_fetcher='S3' requires an output location, and query "
            f"{query_execution.query_id} has none, as with managed query results."
        )
    return result_fetcher
