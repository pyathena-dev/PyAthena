<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

(duckdb)=

# Athena DuckDB

Amazon Athena runs queries on Athena engine version 3, whose SQL is Trino's, and on Athena DuckDB, whose SQL is DuckDB's.
The SQL cursors of PyAthena run queries on both engines; the Spark cursors run calculations, not SQL queries.
Before a query starts, PyAthena determines the engine that it runs on, because Athena DuckDB rejects some request parameters that version 3 accepts and reads some parameter literals differently.
PyAthena does not translate SQL between the two dialects: each query must be written in the SQL of its engine.
The SQLAlchemy dialect is the exception, as it compiles statements for the engine of its connections ({ref}`sqlalchemy-duckdb`).
The Athena User Guide lists the [SQL differences from Athena engine version 3](https://docs.aws.amazon.com/athena/latest/ug/duckdb-functions-and-schemas.html) and the [table formats, file formats, and SerDes](https://docs.aws.amazon.com/athena/latest/ug/duckdb-data-formats.html) of Athena DuckDB.

PyAthena requires boto3 and botocore 1.44.17 or later, the first releases that support Athena DuckDB: their Athena model has the `EngineVersion` parameter of `StartQueryExecution`, which `engine_version` sends, and the `GetQueryResultStream` operation, from which the cursors other than the S3FS cursors can read the managed query results of Athena DuckDB ({ref}`duckdb-results`).

(duckdb-engine-selection)=

## Choosing the engine

[Workgroups and query controls](https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html) in the Athena User Guide shows how to set the engine version of a workgroup to DuckDB.
The engine of a query is the engine of its workgroup, unless the connection names another one with `engine_version`:

```python
from pyathena import connect

cursor = connect(work_group="YOUR_WORK_GROUP",
                 engine_version="DuckDB",
                 region_name="us-west-2").cursor()
cursor.execute("SELECT 1")
print(cursor.effective_engine_version)  # DuckDB
```

`engine_version` takes `"DuckDB"` or `"Athena engine version 3"`, which are case-sensitive; `pyathena.engine.ATHENA_DUCKDB` and `pyathena.engine.ATHENA_ENGINE_VERSION_3` hold them.
PyAthena sends it as the `EngineVersion` of each `StartQueryExecution` request, so Athena runs the query on that engine whatever the workgroup's engine is.
Another name, including `AUTO`, raises `ProgrammingError` at `connect()`.

Without `engine_version`, the connection asks Athena for the engine of the workgroup that a query targets: the workgroup given to `execute()`, else the cursor's, else `primary`.
It sends one `GetWorkGroup` request per workgroup and keeps its answer for the life of the connection.
When the answer does not name an engine that PyAthena knows, the connection assumes Athena engine version 3, logs a warning on the `pyathena.connection` logger, and keeps that assumption for the workgroup:

- the request is denied (`AccessDeniedException`);
- Athena rejects the request with `InvalidRequestException`, as for a workgroup that does not exist;
- the workgroup reports no engine, `AUTO`, or an engine name that PyAthena does not know.

Any other failure, such as throttling after the retries, a server or credential error, or a network failure, also assumes version 3 and logs a warning, but only for that query, so the next query on that workgroup asks again.
A query waits for the request and its retries, which follow the `retry_config` of the connection.
The queries of a connection on a workgroup whose engine is being looked up wait for that lookup; when it ends without an answer, each of them sends its own request in turn.

An assumed version 3 on a workgroup that runs Athena DuckDB sends the requests of version 3, which Athena DuckDB rejects or reads differently (see {ref}`duckdb-results` and {ref}`duckdb-parameters`).
They include the `s3_staging_dir` of the connection or the cursor, so the results go there if the workgroup has an output location and does not override client-side settings, and the query is rejected if the workgroup has managed query results.
Set `engine_version` where the identity cannot call `GetWorkGroup`; it also saves the request.

With `engine_version`, every query of the connection runs on that engine, so use one connection per engine to run queries on both.
Without it, a connection runs each query on the engine of its workgroup.
Choose the workgroup on the connection or the cursor rather than per query with `execute(work_group=...)`, so that the queries of a cursor run on one engine.

(duckdb-results)=

## Query results on Athena DuckDB

Athena DuckDB writes the results of a query to managed query results or to an output location in S3, as its workgroup is configured.
With the built-in profile of the engine, PyAthena handles the settings of a connection, cursor, or query as follows:

| Setting | Behavior |
|---|---|
| `s3_staging_dir` of the connection or the cursor, including `AWS_ATHENA_S3_STAGING_DIR` | Left out of the request |
| A non-empty `execute(s3_staging_dir=...)` | Sent as the output location of the query |
| `encryption_option`, with its `kms_key` | Sent with each query that PyAthena starts, whether or not the query has an output location |
| `kms_key` without `encryption_option` | Raises `ProgrammingError` at `execute()` |

How Athena uses the settings that are sent depends on the workgroup, as the [Athena User Guide](https://docs.aws.amazon.com/athena/latest/ug/duckdb-query-results-storage.html) describes:

- A workgroup with an output location uses the values of the request, unless the workgroup overrides client-side settings. Without an output location in the request, the results go to the workgroup's location with the encryption of the request.
- A workgroup with managed query results rejects the query, and `execute()` raises `DatabaseError` with the message `ManagedQueryResultsConfiguration and ResultConfiguration cannot be set together`. Remove `execute(s3_staging_dir=...)`, `encryption_option`, and `kms_key` there; managed query results are encrypted by the workgroup's configuration.

Athena DuckDB accepts `SSE_S3` and `SSE_KMS`, and rejects `CSE_KMS`.
When `cache_size` or `cache_expiration_time` finds a query to reuse, no new query starts, so its results keep their location and encryption.
The settings apply to the result files of a query, not to the files that `COPY ... TO` and `CREATE TABLE ... AS` write to the location in their SQL.

The `s3_staging_dir` of the connection and the cursor is left out so that one connection can run queries on both engines, and on workgroups with managed query results.
To send it to Athena DuckDB too, replace the engine's profile; the workgroups of the connection's Athena DuckDB queries then need an output location instead of managed query results:

```python
from dataclasses import replace

from pyathena import connect
from pyathena.engine import ENGINE_DUCKDB

conn = connect(work_group="YOUR_WORK_GROUP",
               s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
               region_name="us-west-2",
               engine_profiles=[replace(ENGINE_DUCKDB, accepts_result_configuration=True)])
```

Managed query results have no output location that the cursors could read a result file from.
With the default `result_fetcher="auto"`, the cursors that read the stream, all but the S3FS cursors, read them from `GetQueryResultStream` when the connection's profile of the engine has `supports_result_stream`, as the built-in profile does ({ref}`duckdb-custom-formatters` shows how `engine_profiles` replaces it), and PyArrow 22.0.0 or later is installed.
Otherwise the cursors read them from `GetQueryResults`, as for a version 3 workgroup with {ref}`managed query result storage <managed-query-result-storage>` ({ref}`result-fetchers`).
The stream rejects the cursor settings that apply only to `GetQueryResults`, such as a custom `converter` ({ref}`result-fetchers-stream-settings`).
When the workgroup has an output location, Athena DuckDB writes a CSV result file there or to the location of the request, and the cursors that read result files read it as on version 3.

(duckdb-iam)=

## IAM permissions

Athena DuckDB needs the permissions that version 3 needs, and these depending on the features used:

| Action | Needed when |
|---|---|
| `athena:GetWorkGroup` | The connection has no `engine_version`. A denied request assumes Athena engine version 3 ({ref}`duckdb-engine-selection`). |
| `athena:GetQueryResultStream` | A query reads its rows from the stream, which `"auto"` does for managed query results. Under `"auto"`, a denied first request of a query reads the rows from `GetQueryResults` with a warning for every query; a denied resumed request, and any denied request with `result_fetcher="GetQueryResultStream"`, raises `OperationalError`. `athena:GetQueryResults` is still needed, because the column metadata comes from it. |
| `glue:GetTable` | The SQLAlchemy dialect reads the definition of a view on Athena DuckDB ({ref}`sqlalchemy-duckdb-views`). |

(duckdb-limitations)=

## Limitations

The following Athena DuckDB behaviors differ from Athena engine version 3 for PyAthena users:

- **One statement per query.** Athena DuckDB rejects a request with more than one statement. PyAthena sends the query as given and does not split it on semicolons.
- **No UNLOAD.** The `unload=True` option of the Arrow, pandas, and Polars cursors raises `NotSupportedError` before the query starts, whatever the statement. Other configuration errors can raise `ProgrammingError` first, such as a cursor without the `s3_staging_dir` that the option requires.
- **ENUM results.** A query whose result has an `ENUM` column fails with managed query results.

The SQLAlchemy dialect has its own limitations on Athena DuckDB, such as views over Hive tables only ({ref}`sqlalchemy-duckdb`).

(duckdb-parameters)=

## Query parameters

PyAthena formats `pyformat` parameters as SQL literals on the client, with the formatter of the query's engine: `DefaultParameterFormatter` on Athena engine version 3 and `DuckDBParameterFormatter` on Athena DuckDB.
They differ as follows:

| Python value | Athena engine version 3 | Athena DuckDB |
|---|---|---|
| `str` | `'it''s'`; in statements that run on the Hive DDL engine, such as `SHOW` and `ALTER TABLE`, backslash escapes | `'it''s'` in every statement; a backslash is an ordinary character |
| `Decimal("1.2345")` | `DECIMAL '1.2345'` | `CAST('1.2345' AS DECIMAL(5,4))`; a NaN or an infinity raises `ProgrammingError` |
| `float` NaN or infinity | `nan()`, `infinity()`, `-infinity()` | `CAST('nan' AS DOUBLE)`, `CAST('inf' AS DOUBLE)`, `CAST('-inf' AS DOUBLE)` |
| naive `datetime` | `TIMESTAMP` with three or six fractional digits | `TIMESTAMP` with the digits of `isoformat()` |
| aware `datetime` | `TIMESTAMP` of its wall time; the offset is dropped | `TIMESTAMPTZ` with its offset |
| `time` | Not supported (`TypeError`) | `TIME`, or `TIMETZ` for an aware value |
| `timedelta(days=-1, hours=-2)` | `INTERVAL '-1 02:00:00.000' DAY TO SECOND`, with milliseconds | `INTERVAL '-1 day -02:00:00.000000'`, with microseconds |

Other values, such as `None`, `bool`, `int`, `date`, and `bytes`, are formatted the same way.
A `Decimal` keeps its precision on Athena DuckDB because a `DECIMAL '...'` literal there is a `DECIMAL(18,3)`, which would round `1.2345` to `1.235`.
A finite `float` in a `%(name)s` placeholder is written as its `repr()` on both engines; Athena DuckDB reads such a literal without an exponent as a `DECIMAL`, and with one as a `DOUBLE`.

With the `qmark` paramstyle, PyAthena sends the parameters as the query's execution parameters without formatting them, so each one is a string with the SQL text of a DuckDB constant, such as `"'a string'"`, `"10"`, or `"DATE '2026-10-01'"` ({ref}`parameterized-queries`).
Athena describes the accepted values and placeholders in [Use parameterized and saved queries](https://docs.aws.amazon.com/athena/latest/ug/duckdb-parameterized-queries.html).

When the connection assumes Athena engine version 3 ({ref}`duckdb-engine-selection`), the queries use the version 3 formatter even on an Athena DuckDB workgroup; `engine_version` avoids this.

(duckdb-custom-formatters)=

### Custom formatters per engine

`engine_profiles` replaces the built-in profile of an engine, and with it the formatter of the queries on that engine:

```python
from dataclasses import replace

from pyathena import connect
from pyathena.engine import ENGINE_DUCKDB
from pyathena.formatter import DuckDBParameterFormatter


class MyDuckDBFormatter(DuckDBParameterFormatter):
    ...


conn = connect(work_group="YOUR_WORK_GROUP",
               region_name="us-west-2",
               engine_profiles=[replace(ENGINE_DUCKDB, formatter=MyDuckDBFormatter())])
```

The connection uses a given profile wherever it would use the built-in profile of the same engine: with `engine_version`, after `GetWorkGroup`, and as the assumed version 3.
A profile of an unknown engine name, or two profiles of one engine, raise `ProgrammingError`.
The built-in profiles `ENGINE_VERSION_3` and `ENGINE_DUCKDB` and their formatters are shared by every connection, so pass a new formatter instance rather than changing the shared one.

The `formatter` argument of `connect()`, `cursor()`, and `cursor_kwargs` is deprecated and issues a `DeprecationWarning`.
A formatter given there is used on every engine ({ref}`upgrading-formatter`).

(duckdb-types)=

## Result types

Athena DuckDB reports DuckDB's type names in uppercase, with the details of parameterized types, such as `DECIMAL(10,2)`, `INTEGER[]`, and `STRUCT(a INTEGER)`.
PyAthena reduces them to lowercase base names in `cursor.description` and for the converters: `decimal`, `array`, `struct`, and `map`.
The DB API type objects `STRING`, `BINARY`, `NUMBER`, and `DATETIME` also compare equal to the DuckDB names: `struct`, `uuid`, `interval`, and `bit` are `STRING`; `blob` is `BINARY`; the unsigned and 128-bit integers are `NUMBER`; and `timestamp_s`, `timestamp_ms`, and `timestamp_ns` are `DATETIME`.

With `GetQueryResults`, the default cursor converts the DuckDB types as follows; the types that Athena engine version 3 also has convert as they do there.

| Athena DuckDB type | Python value |
|---|---|
| `HUGEINT`, `UHUGEINT` | `Decimal` |
| `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT` | `int` |
| `BLOB` | `bytes` |
| `TIMESTAMP_S`, `TIMESTAMP_MS` | `datetime` |
| `TIMESTAMPTZ` | `datetime` with its UTC offset |
| `TIMETZ` | `time` with its UTC offset, including seconds of the offset |
| `STRUCT` | `dict` with text values, as an untyped `ROW` on version 3 |
| `JSON` | Decoded JSON |
| `TIMESTAMP_NS`, `TIME_NS`, `TIMESTAMPTZ_NS`, `INTERVAL`, `UUID`, `BIT`, `BIGNUM`, `GEOMETRY` | `str`, DuckDB's text |

The scalar values in `MAP` and `STRUCT` values stay text, as on version 3; a `STRUCT` in a `STRUCT` field becomes a `dict`, and a NULL field `None`.
DuckDB's end of the day, `TIME` or `TIMETZ` `24:00:00`, reads as midnight.

The Arrow, pandas, and Polars cursors read the same text, from the result file or from `GetQueryResults`, and give the DuckDB types these Arrow types, pandas dtypes or values, and Polars types:

| Athena DuckDB type | Arrow | pandas | Polars |
|---|---|---|---|
| `UTINYINT` ... `UBIGINT` | `uint8` ... `uint64` | `UInt8` ... `UInt64` | `UInt8` ... `UInt64` |
| `HUGEINT`, `UHUGEINT` | `string`, as `DECIMAL`; `Decimal` in the fetch methods | `Decimal` objects | `String`; `Decimal` in the fetch methods |
| `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS` | `timestamp[s]`, `timestamp[ms]`, `timestamp[ns]` | `datetime`, `datetime`, `pandas.Timestamp` with nanoseconds | `Datetime("us")`, `Datetime("ms")`, `Datetime("ns")` |
| `BLOB` | As `VARBINARY` | As `VARBINARY` | As `VARBINARY` |
| `STRUCT`, `BIT` | Text | Text | Text |

An empty `BLOB` and a NULL `BLOB` stay distinct, as for `VARBINARY`.
The values read from `GetQueryResultStream` are described in {ref}`result-fetchers-stream`, and the types of the Arrow, pandas, and Polars cursors in {ref}`result_stream_frames`.

## SQLAlchemy

The SQLAlchemy dialect compiles statements for Athena DuckDB on a connection to it, including `CREATE TABLE`, reflection, views, and DML; see {ref}`sqlalchemy-duckdb`.
