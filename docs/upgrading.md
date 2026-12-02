<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

(upgrading)=

# Upgrading from PyAthena 4.x

PyAthena 5.0 runs queries on Athena DuckDB as well as on Athena engine version 3 ({ref}`duckdb`).
To do so, it determines the engine of each query before sending it, and that changes some behavior on Athena engine version 3 too.
This page lists the changes that can affect code written for PyAthena 4.x.

(upgrading-botocore)=

## boto3 and botocore 1.44.17 or later

PyAthena 5.0 requires boto3 and botocore 1.44.17 or later, the first releases that support Athena DuckDB.
PyAthena 4.x requires 1.43.31 or later.

(upgrading-engine-lookup)=

## A GetWorkGroup request per workgroup

A connection without `engine_version` now sends a `GetWorkGroup` request for each workgroup that its queries target, at the first query on that workgroup, and needs the IAM action `athena:GetWorkGroup` for it.
When the request is denied, the connection logs a warning on the `pyathena.connection` logger and treats the queries on that workgroup as ones on Athena engine version 3, as PyAthena 4.x treats every query; the rows are then read as the engine that ran each query allows ({ref}`result-fetchers`).
Set `engine_version` to skip the request:

```python
from pyathena import connect

conn = connect(work_group="YOUR_WORK_GROUP",
               region_name="us-west-2",
               engine_version="Athena engine version 3")
```

A throttled or otherwise failed request, other than a denial or `InvalidRequestException`, also assumes Athena engine version 3 for that query, logs a warning, and is sent again at the next query on that workgroup; {ref}`duckdb-engine-selection` has the details.
An empty query still fails without a request, but other formatting errors, such as a missing parameter, now come after it.

(upgrading-sqlalchemy)=

## SQLAlchemy connections

The SQLAlchemy dialect compiles statements for the engine of its connections, so without `engine_version` in the URL or the connect arguments, each new DB API connection sends its `GetWorkGroup` request when it opens, rather than at its first query.
A pooled connection used only for reflection or a ping therefore sends it too.

A failed request now fails the connection instead of assuming an engine for the life of the SQLAlchemy engine:

- On the first connection of the SQLAlchemy engine, a throttled or failed request, other than a denial or `InvalidRequestException`, raises `OperationalError`, and the next connection tries again.
- On a later connection, the same failure raises `OperationalError`, and so does a workgroup that now reports another engine than the first connection did. After changing the engine of a workgroup, create a new SQLAlchemy engine.

`engine_version` in the URL query (`&engine_version=Athena%20engine%20version%203`) avoids the request and these failures ({ref}`sqlalchemy-duckdb-engine`).

Reflection on Athena engine version 3 now recognizes the column types `time`, `uuid`, `timestamptz`, `timestamp with time zone`, `time with time zone`, `varbyte`, and `blob`, which it used to reflect as `NullType` with a warning.

## Client-side result reuse

`cache_size` and `cache_expiration_time` now reuse an earlier execution only when its `EffectiveEngineVersion` equals the engine of the query.
An execution that an `engine_version` override ran on another engine is no longer reused, and neither is one that does not report its engine.
Queries on Athena DuckDB are not reused at all ({ref}`duckdb-limitations`).

(upgrading-formatter)=

## The formatter argument

The `formatter` argument of `connect()`, `Connection()`, `cursor()`, and `cursor_kwargs` is deprecated and issues a `DeprecationWarning`, which fails code that turns warnings into errors.
A formatter given there is still used, on every engine, so a formatter for Athena engine version 3 also formats the queries on Athena DuckDB.
`formatter=None` does not warn, and neither does a formatter given directly to a cursor class.

Without a formatter, the connection now passes `formatter=None` to the cursor class, which chooses the formatter of each query's engine; PyAthena 4.x passed a `DefaultParameterFormatter`.
A custom cursor class whose constructor uses the formatter before passing it to the base class must handle `None`.

Without it, each query uses the formatter of its engine's profile: `DefaultParameterFormatter` on Athena engine version 3 and `DuckDBParameterFormatter` on Athena DuckDB.
To change the formatter of one engine, pass a profile with another formatter ({ref}`duckdb-parameters`):

```python
from dataclasses import replace

from pyathena import connect
from pyathena.engine import ENGINE_VERSION_3
from pyathena.formatter import DefaultParameterFormatter


class MyFormatter(DefaultParameterFormatter):
    ...


conn = connect(work_group="YOUR_WORK_GROUP",
               region_name="us-west-2",
               engine_profiles=[replace(ENGINE_VERSION_3, formatter=MyFormatter())])
```

## Queries with the qmark paramstyle

An empty query, or one of only whitespace, with `paramstyle="qmark"` now raises `ProgrammingError` before any request, as with the default `pyformat` paramstyle.
Without `unload=True`, PyAthena 4.x raised `DatabaseError` from the `StartQueryExecution` request instead.

## Time values from GetQueryResults

`TIME WITH TIME ZONE` text with a UTC offset written in hours only, such as `+05`, or with seconds, such as `+15:59:59`, becomes an aware `time` with that offset instead of a naive `time`, and text without an offset stays text.
`TIME` and `TIME WITH TIME ZONE` text of `24:00:00` reads as midnight on every supported Python, and other `TIME` text in hour 24 raises `ValueError`.
Athena engine version 3 writes none of these forms, so its values are unchanged.
