# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Read query results from ``GetQueryResultStream``.

- :mod:`pyathena.stream.transport`: the request and the Arrow IPC stream of the
  response, resumed after an interruption.
- :mod:`pyathena.stream.reader`: the reader of the stream as Arrow tables of a
  number of rows, for the Arrow, pandas, and Polars cursors; internal.
- :mod:`pyathena.stream.converter`: the conversion of the values, by Athena type
  name, as :class:`~pyathena.converter.Converter` converts the text of
  ``GetQueryResults``.
- :mod:`pyathena.stream.util`: the Arrow layout of the values that Athena DuckDB
  sends, which the converters and the tables of the Arrow, pandas, and Polars
  cursors build on; internal.
"""
