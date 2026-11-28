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
- ``"GetQueryResultStream"``: the result as an Apache Arrow stream from
  ``GetQueryResultStream`` (see :mod:`pyathena.stream.transport`), which serves only
  queries with managed query results on an engine that supports it, such as Athena
  DuckDB, and requires pyarrow 22.0.0 or later. The row cursors convert the values
  with the ``stream_converter`` of the cursor (see :mod:`pyathena.stream.converter`),
  whose default gives the scalar values of ``GetQueryResults`` with the default
  converter, and keeps the types of the values in arrays, maps, and structs. The
  Arrow, pandas, and Polars cursors read the record batches into their frames with
  the Arrow types of the stream, except those that pandas or Polars do not read
  (see :mod:`pyathena.stream.frame`); pandas and Polars read them in chunks with
  ``chunksize``. The ``converter`` of ``GetQueryResults`` text and
  ``result_set_type_hints`` do not apply.
- ``"S3"``: the result file of the query, or the Parquet files of its ``UNLOAD``,
  from S3.

A forced value that cannot be served raises ``ProgrammingError`` instead of falling
back. The values follow the ``ResultFetcher`` option of the Athena JDBC and ODBC
drivers.
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Literal, cast, get_args

from pyathena.error import ProgrammingError

if TYPE_CHECKING:
    from collections.abc import Collection

    from pyathena.engine import EngineProfile
    from pyathena.model import AthenaQueryExecution

ResultFetcher = Literal["auto", "GetQueryResults", "GetQueryResultStream", "S3"]

# The oldest pyarrow that reads GetQueryResultStream: that of the Arrow extra in
# pyproject.toml.
_MIN_PYARROW_MAJOR = 22

# The values of ResultFetcher, for the checks of values that arrive at run time.
RESULT_FETCHERS: frozenset[str] = frozenset(get_args(ResultFetcher))


def validate_result_fetcher(result_fetcher: str) -> ResultFetcher:
    """Reject a value that is not a result fetcher.

    Args:
        result_fetcher: The value given for the ``result_fetcher`` option.

    Returns:
        The value, as a result fetcher.

    Raises:
        ProgrammingError: If the value is not one of :data:`RESULT_FETCHERS`.
    """
    if result_fetcher not in RESULT_FETCHERS:
        raise ProgrammingError(
            f"Unknown result_fetcher {result_fetcher!r}; "
            f"expected one of {', '.join(repr(v) for v in sorted(RESULT_FETCHERS))}."
        )
    return cast(ResultFetcher, result_fetcher)


def check_result_fetcher(
    result_fetcher: str, supported: Collection[ResultFetcher], unload_query: bool
) -> None:
    """Reject a result fetcher that cannot serve a query, before the query starts.

    Args:
        result_fetcher: The requested result fetcher.
        supported: The result fetchers that the cursor's result set reads.
        unload_query: Whether the cursor wraps the query in ``UNLOAD``, whose result
            is read only from its Parquet files.

    Raises:
        ProgrammingError: If the value is unknown, the result set does not read it,
            it is ``"GetQueryResults"`` or ``"GetQueryResultStream"`` for a query
            wrapped in ``UNLOAD``, or it is ``"GetQueryResultStream"`` without a
            supported pyarrow.
    """
    fetcher = validate_result_fetcher(result_fetcher)
    if fetcher == "auto":
        return
    if fetcher not in supported:
        raise ProgrammingError(f"This cursor does not support result_fetcher={fetcher!r}.")
    if fetcher in ("GetQueryResults", "GetQueryResultStream") and unload_query:
        raise ProgrammingError(
            "The result of a query wrapped in UNLOAD cannot be read with "
            f"result_fetcher={fetcher!r}."
        )
    if fetcher == "GetQueryResultStream":
        _check_pyarrow()


def select_result_fetcher(
    query_execution: AthenaQueryExecution,
    result_fetcher: str,
    supported: Collection[ResultFetcher],
    engine: EngineProfile | None = None,
) -> ResultFetcher:
    """Select where a result set reads the rows of a succeeded query from.

    Args:
        query_execution: The succeeded query execution.
        result_fetcher: The requested result fetcher.
        supported: The result fetchers that the result set reads.
        engine: The connection's profile of the engine that ran the query, which
            tells whether ``"GetQueryResultStream"`` serves it; None for an
            unknown engine.

    Returns:
        ``"GetQueryResults"``, ``"GetQueryResultStream"``, or ``"S3"``.

    Raises:
        ProgrammingError: If a forced value cannot serve the query, such as ``"S3"``
            for a query without an output location, or ``"GetQueryResultStream"``
            for a query with one, on an engine without the stream, or without a
            supported pyarrow.
    """
    output_location = query_execution.output_location
    fetcher = validate_result_fetcher(result_fetcher)
    if fetcher == "auto":
        return "S3" if output_location and "S3" in supported else "GetQueryResults"
    if fetcher not in supported:
        raise ProgrammingError(f"This result set does not support result_fetcher={fetcher!r}.")
    if fetcher == "S3" and not output_location:
        raise ProgrammingError(
            "result_fetcher='S3' requires an output location, and query "
            f"{query_execution.query_id} has none, as with managed query results."
        )
    if fetcher == "GetQueryResultStream":
        if output_location:
            raise ProgrammingError(
                "result_fetcher='GetQueryResultStream' requires managed query results, and "
                f"query {query_execution.query_id} has an output location."
            )
        if engine is None or not engine.supports_result_stream:
            raise ProgrammingError(
                "result_fetcher='GetQueryResultStream' does not serve the results of "
                f"{query_execution.effective_engine_version or 'an unknown engine'}, "
                f"which ran query {query_execution.query_id}."
            )
        _check_pyarrow()
    return fetcher


def _check_pyarrow() -> None:
    """Reject ``"GetQueryResultStream"`` without pyarrow, which decodes the stream.

    The version is read from the package metadata, without importing pyarrow.

    Raises:
        ProgrammingError: If pyarrow is not installed, or older than the Arrow extra
            requires.
    """
    try:
        installed = version("pyarrow")
    except PackageNotFoundError:
        installed = None
    if installed is None or int(installed.split(".")[0]) < _MIN_PYARROW_MAJOR:
        raise ProgrammingError(
            f"result_fetcher='GetQueryResultStream' requires pyarrow "
            f"{_MIN_PYARROW_MAJOR}.0.0 or later, and {installed or 'none'} is installed; "
            "install it with `pip install PyAthena[Arrow]`."
        )
