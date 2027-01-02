(sqlalchemy)=

# SQLAlchemy

Install SQLAlchemy with `pip install "SQLAlchemy>=2.0.52"` or `pip install PyAthena[sqlalchemy]`.
Supported SQLAlchemy is 2.0.52 or higher.

For async support (`create_async_engine`), install with `pip install PyAthena[aiosqlalchemy]`.

## Basic usage

### Sync

```python
from sqlalchemy import func, select
from sqlalchemy.engine import create_engine
from sqlalchemy.sql.schema import Table, MetaData

conn_str = "awsathena+rest://{aws_access_key_id}:{aws_secret_access_key}@athena.{region_name}.amazonaws.com:443/"\
           "{schema_name}?s3_staging_dir={s3_staging_dir}"
engine = create_engine(conn_str.format(
    aws_access_key_id="YOUR_ACCESS_KEY_ID",
    aws_secret_access_key="YOUR_SECRET_ACCESS_KEY",
    region_name="us-west-2",
    schema_name="default",
    s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/"))
with engine.connect() as connection:
    many_rows = Table("many_rows", MetaData(), autoload_with=connection)
    result = connection.execute(select(func.count()).select_from(many_rows))
    print(result.scalar())
```

### Async

```python
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

conn_str = "awsathena+aiorest://{aws_access_key_id}:{aws_secret_access_key}@athena.{region_name}.amazonaws.com:443/"\
           "{schema_name}?s3_staging_dir={s3_staging_dir}"
engine = create_async_engine(conn_str.format(
    aws_access_key_id="YOUR_ACCESS_KEY_ID",
    aws_secret_access_key="YOUR_SECRET_ACCESS_KEY",
    region_name="us-west-2",
    schema_name="default",
    s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/"))

async def main():
    async with engine.connect() as connection:
        result = await connection.execute(text("SELECT * FROM many_rows"))
        print(result.fetchall())
    await engine.dispose()
```

SQLAlchemy's reflection API (`Table(..., autoload_with=)`, `inspect()`) is synchronous
internally, so it cannot be called directly on an async connection. Use `run_sync()` to
bridge the gap:

```python
from sqlalchemy.sql.schema import Table, MetaData

async with engine.connect() as connection:
    # Table reflection
    table = await connection.run_sync(
        lambda sync_conn: Table("my_table", MetaData(), autoload_with=sync_conn)
    )

    # Schema inspection
    import sqlalchemy
    schemas = await connection.run_sync(
        lambda sync_conn: sqlalchemy.inspect(sync_conn).get_schema_names()
    )
```

(reflection-and-identifiers)=

## Reflection and identifiers

The dialect reflects schemas, tables, views, columns, comments, and Athena table options.
Without an explicit schema, reflection reads the database that statements run in: the cursor's `schema_name` (which `cursor_kwargs` can override), or `default` when that is not set.
This database is also the dialect's default schema (`Inspector.default_schema_name`), which the dialect reads from the connection that initializes it, normally the engine's first connection.
Later connections that run in another database do not change it, and neither does a connection that fails to initialize the dialect.
A `schema_translate_map` value of `None` qualifies tables with this name.
Athena does not support primary key, foreign key, unique, or index constraints.
Its `CREATE TABLE` syntax does not enforce `nullable=False`, and reflected columns report `nullable=True` and `autoincrement=False`.
Iceberg strings do not preserve `CHAR` or `VARCHAR` length constraints; `CHAR` is not a supported Iceberg type.
See the [Iceberg data type documentation](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-supported-data-types.html).
Hive preserves explicit `CHAR(n)` and `VARCHAR(n)` lengths; SQLAlchemy's generic `String` compiles to unbounded `STRING`.
The dialect writes a carriage return, a line feed, and a tab in a table comment or in a property given in a dict as `\r`, `\n`, and `\t`, which Athena stores as given.
With a `catalog_name` other than `awsdatacatalog`, which PyAthena names in each query's execution context, Athena may store a run of spaces or of raw line breaks in a table comment or a table or SerDe property value as one space.
Glue rejects line breaks in Hive column comments.
On Athena engine version 3, Athena does not persist the table-level `COMMENT` when creating an Iceberg table, so its reflected table comment is `None`; column comments are preserved. On Athena DuckDB, the dialect sets the table comment with a separate statement, which Iceberg tables keep.

SQLAlchemy's Inspector caches reflection results, including both positive and negative `has_table()` results.
After creating or dropping a table, use a new Inspector or call `inspector.clear_cache()` before inspecting it again.
The dialect does not cache direct `has_table()` calls without an `info_cache`.

Table listings include column and table metadata.
The dialect reuses these positive results within the same Inspector, so subsequent column, comment, and table-option reflection does not fetch each listed table again.
Individual table lookups also share their metadata across these reflection methods.
Metadata cache keys use the effective cursor catalog and resolved schema, so omitting the default schema and passing its name explicitly reuse the same metadata and table listing.
Table-name case variants share metadata in `AwsDataCatalog`; other catalogs retain case-sensitive cache keys.
A later listing preserves metadata already fetched for a table.
`clear_cache()` also discards this metadata; an absent entry in a listing is not cached as proof that a table does not exist.

A throttling or permission error from a table-metadata lookup never by itself establishes that a table is missing.
`has_table()` propagates recognized permission failures, including access denied by Lake Formation, instead of returning or caching `False`.
For failed metadata requests, the error response establishes absence only when it is a recognized `EntityNotFoundException`; an unrecognized error is never guessed to mean a missing table.
The `information_schema` queries described below can still establish absence after a failed request, from the query's result rather than from the error.
Column reflection and `has_table()` do not retry a table-metadata request that `information_schema` can answer; they read `information_schema.columns` instead, executed without query result reuse, and log a warning.
That covers a throttled request in any catalog that the cursor's Glue fallback, described below, does not answer.
It also covers a `MetadataException` carrying no recognized Glue error envelope, but only outside `AwsDataCatalog`: a federated catalog reports a missing table in its connector's own words, so absence is decided by the query against that catalog rather than by an unrecognized message.
In `AwsDataCatalog` an unrecognized `MetadataException` still propagates, because Glue does state missing tables and permission failures in a recognized envelope, and `information_schema` filters by Lake Formation instead of failing, so reading it there would report a table the caller cannot see as absent.
Other error codes listed in the connection's `RetryConfig.exceptions` are still retried on that path, except those; list the wrapped Glue codes instead of `MetadataException`.
A `retry_config` in `cursor_kwargs` replaces that policy entirely, including those retries, which then run before the fallback.
The fallback maps unbounded `varchar` to SQLAlchemy `String`, matching Hive `STRING` reflection from the metadata API, and preserves explicit `VARCHAR(n)` and `CHAR(n)` lengths.
Partition columns are marked from the `extra_info` column.
This fallback does not populate the table-metadata cache.
Table comments and table options still come from the metadata API with the configured retries.
When that request fails, they raise `NoSuchTableError` for a recognized `EntityNotFoundException` and propagate any other error, except that for an unrecognized `MetadataException` outside `AwsDataCatalog` they query `information_schema.columns` and raise `NoSuchTableError` if it has no row for the table.
The query is skipped when column reflection in the same Inspector has already read the table's columns from `information_schema`.
The dialect runs its own queries — this fallback and `get_view_definition()` — through the API cursor, whatever `cursor_class` or `unload` setting the connection carries, because it parses those result rows itself. On Athena DuckDB, `get_view_definition()` calls AWS Glue directly instead ({ref}`sqlalchemy-duckdb-views`), whatever `glue_metadata_fallback` is.

In `AwsDataCatalog` and S3 Tables catalogs, the cursor answers a throttled metadata request from the AWS Glue Data Catalog, as described in {ref}`usage-table-metadata`.
Reflection of columns, `has_table()`, table comments, table options, and table, view, and schema names uses it, so these need the Glue permissions listed there.
A table that Glue reports as missing raises `NoSuchTableError`.
When the Glue request fails, the metadata request runs again with the configured retries, and the paths above apply to its result.
Set `glue_metadata_fallback=false` in the connection URL to turn the Glue fallback off.

Athena applies its metadata API rate limits per account, and they are not listed in Service Quotas.
PyAthena's API retries use exponential backoff with uniform jitter; `RetryConfig` documents the default attempt count and waits.
PyAthena recognizes Glue error codes in Athena's `MetadataException` service-error envelope and applies `RetryConfig.exceptions` to those codes.
`RetryConfig` accepts one exception-name string or an iterable and captures the names as a tuple at construction.
Changes to the original input list or iterator no longer change the stored policy; construct a new `RetryConfig` when changing the retry policy.
SDK retries and PyAthena retries are separate layers, so increasing both attempt limits can multiply requests and waiting time.
Adaptive SDK retries regulate the request rate of one client; they do not coordinate separate processes.
For highly concurrent reflection or `checkfirst` DDL, bound the concurrency of metadata requests and consider `botocore.config.Config(retries={"mode": "adaptive"})` on the connection.

Use SQLAlchemy's identifier quoting for reserved words or names beginning with an underscore.
On Athena engine version 3, the dialect quotes identifiers with double quotes in DML and in the statements that SQLAlchemy 2.1's `CreateView`, `DropView`, and `Select.into()` compile.
Other DDL, such as `CREATE TABLE` and `DROP TABLE`, uses backticks.
On Athena DuckDB, the dialect uses double quotes in both DDL and DML.
Quoted names still follow Athena's naming rules: Athena lowercases identifiers, and table names containing spaces or embedded quotes are not supported.
The dialect declares a maximum identifier length of 255 characters to SQLAlchemy.
For table names longer than 128 characters, reflection uses Athena's `ListTableMetadata` API because [`GetTableMetadata`](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetTableMetadata.html) rejects those names.
Both APIs limit database names to 128 characters, so reflection is limited to schemas within that length.
AWS also specifies a maximum of 255 UTF-8 bytes for database, table, and column names, so the character limit alone does not validate multibyte names.
See [Athena's naming rules](https://docs.aws.amazon.com/athena/latest/ug/tables-databases-columns-names.html) and [CREATE TABLE restrictions](https://docs.aws.amazon.com/athena/latest/ug/create-table.html).

## Connection string

The connection string has the following format:

```text
awsathena+rest://{aws_access_key_id}:{aws_secret_access_key}@athena.{region_name}.amazonaws.com:443/{schema_name}?s3_staging_dir={s3_staging_dir}&...
```

If you do not specify `aws_access_key_id` and `aws_secret_access_key` using instance profile or boto3 configuration file:

```text
awsathena+rest://:@athena.{region_name}.amazonaws.com:443/{schema_name}?s3_staging_dir={s3_staging_dir}&...
```

To choose the Athena engine instead of using the workgroup's, add `engine_version` to the query, such as `&engine_version=DuckDB` ({ref}`sqlalchemy-duckdb-engine`).

For async, replace the driver portion (e.g. `+rest` with `+aiorest`):

```text
awsathena+aiorest://:@athena.{region_name}.amazonaws.com:443/{schema_name}?s3_staging_dir={s3_staging_dir}&...
```

`Date` and `DateTime` values render as `DATE` and `TIMESTAMP` literals, both as bound parameters and as inline literals, and `TIMESTAMP` literals keep microseconds as described in {ref}`usage-query-with-parameters`.
A `cast()` to `DateTime`, and the casts that ARRAY, MAP and ROW values use, render `TIMESTAMP(6)`, because a bare `TIMESTAMP` is `timestamp(3)` in Athena.
Their results are `timestamp(6)` whatever the value, so `CREATE TABLE AS SELECT` into a Hive table and `UNLOAD`, including the `unload=True` option of the `arrow`, `pandas` and `polars` drivers, reject them as output columns.
`AthenaTimestamp(precision=p)`, with `p` from 0 to 6, casts to `TIMESTAMP(p)` and truncates its bound values and literals, including values compared with a column of that type, to `p` fractional digits:

```python
from sqlalchemy import cast, select

from pyathena.sqlalchemy.types import AthenaTimestamp

select(cast(events.c.created_at, AthenaTimestamp(precision=3)))
# SELECT CAST(events.created_at AS TIMESTAMP(3)) AS created_at FROM events
```

Column definitions in `CREATE TABLE` render `TIMESTAMP` for `DateTime` and for `AthenaTimestamp` whatever its precision.

The dialect reads `schema_name`, `s3_staging_dir`, `catalog_name`, and `cursor_kwargs` from the connection that initializes it, normally the engine's first connection.
A connection that `creator=`, `pool=`, or a `do_connect` event handler returns must expose them, as a PyAthena connection does; otherwise initializing the dialect with it raises `AttributeError`.

## Dialect & driver

### Sync

| Dialect     | Driver   | Schema             | Cursor               |
|-------------|----------|--------------------|----------------------|
| `awsathena` | `rest`   | `awsathena`        | DefaultCursor        |
| `awsathena` | `rest`   | `awsathena+rest`   | DefaultCursor        |
| `awsathena` | `pandas` | `awsathena+pandas` | {ref}`pandas-cursor` |
| `awsathena` | `arrow`  | `awsathena+arrow`  | {ref}`arrow-cursor`  |
| `awsathena` | `polars` | `awsathena+polars` | {ref}`polars-cursor` |
| `awsathena` | `s3fs`   | `awsathena+s3fs`   | {ref}`s3fs-cursor`   |

### Async

Requires `pip install PyAthena[aiosqlalchemy]`.

| Dialect     | Driver      | Schema                | Cursor                       |
|-------------|-------------|-----------------------|------------------------------|
| `awsathena` | `aiorest`   | `awsathena+aiorest`   | DefaultCursor (async)        |
| `awsathena` | `aiopandas` | `awsathena+aiopandas` | {ref}`pandas-cursor` (async) |
| `awsathena` | `aioarrow`  | `awsathena+aioarrow`  | {ref}`arrow-cursor` (async)  |
| `awsathena` | `aiopolars` | `awsathena+aiopolars` | {ref}`polars-cursor` (async) |
| `awsathena` | `aios3fs`   | `awsathena+aios3fs`   | {ref}`s3fs-cursor` (async)   |

### Parameter style

Every dialect compiles statements with `pyformat` placeholders and runs statements passed to a SQLAlchemy connection's `execute()` or `exec_driver_sql()` with the `pyformat` parameter style, whatever `pyathena.paramstyle` is.
Pass `exec_driver_sql()` parameters as a dict, or a list of dicts for several executions, for `%(name)s` placeholders.
The cursor renders the bound values into the statement; they are not sent as Athena execution parameters.

## Dialect options

### Table options

location
: Type: `str`

  Description: Specifies the location of the underlying data in the Amazon S3 from which the table is created.

  Without this option, the location is `<base>/<schema>/<table>/`.
  `<base>` is the `location` connection option or, when that option is not set, the dialect's `default_s3_staging_dir`.
  Once the dialect is initialized, `default_s3_staging_dir` is the S3 staging directory of the connection that initialized it, which the connection's `cursor_kwargs` override; a PyAthena connection created without `s3_staging_dir` read `AWS_ATHENA_S3_STAGING_DIR` when it was created.
  This includes a connection that `creator=`, `pool=`, or a `do_connect` event handler returns.
  Before the dialect is initialized, it comes from the `s3_staging_dir` option of the connection string, otherwise the `AWS_ATHENA_S3_STAGING_DIR` environment variable when the statement is compiled.
  `<schema>` is the table's schema after the connection's `schema_translate_map` execution option is applied; for a table left without one, or mapped to `None`, it is the default schema described in [Reflection and identifiers](#reflection-and-identifiers).
  Before the dialect is initialized, a table left without a schema uses the `schema_name` query parameter of the connection string, otherwise its database, or `default` when neither is set.
  Except for [Amazon S3 Tables](#amazon-s3-tables), which take no location, compiling `CREATE TABLE` raises `CompileError` when neither `location` nor an S3 staging directory is available.

  value: s3://bucket/path/to/

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_location="s3://bucket/path/to/")
  ```

compression
: Type: `str`

  Description: Specifies the compression format.

  When the file format or the row format is set, the value is stored in the `parquet.compression` table property for the `PARQUET` file format and in `orc.compress` for `ORC`, matched case-insensitively.
  For any other file format, the row format `SERDE '<class>'` with the Parquet or ORC SerDe class, as reflection returns it, chooses the same properties, and other tables use `write.compression`.
  It replaces a property of the same name given in a `tblproperties` dict.

  Value:

- BZIP2
- DEFLATE
- GZIP
- LZ4
- LZO
- SNAPPY
- ZLIB
- ZSTD
- NONE|UNCOMPRESSED

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_compression="SNAPPY")
  ```

row_format
: Type: `str`

  Description: Specifies the row format of the table and its underlying source data if applicable.

  Value:

- [DELIMITED FIELDS TERMINATED BY char [ESCAPED BY char]]
- [DELIMITED COLLECTION ITEMS TERMINATED BY char]
- [MAP KEYS TERMINATED BY char]
- [LINES TERMINATED BY char]
- [NULL DEFINED AS char]
- SERDE 'serde_name'

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_row_format="SERDE 'org.openx.data.jsonserde.JsonSerDe'")
  ```

file_format
: Type: `str`

  Description: Specifies the file format for table data.

  Value:

- SEQUENCEFILE
- TEXTFILE
- RCFILE
- ORC
- PARQUET
- AVRO
- ION
- INPUTFORMAT input_format_classname OUTPUTFORMAT output_format_classname

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_file_format="PARQUET")
  Table("some_table", metadata, ..., awsathena_file_format="INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'")
  ```

serdeproperties
: Type: `dict[str, str]`

  Description: Specifies one or more custom properties allowed in SerDe.

  Value:

  ```python
  { "property_name": "property_value", "property_name": "property_value", ... }
  ```

  Keys and values are the text to store.
  They are quoted as string literals, so pass them without escaping, in the form that reflection returns.

  Example:

  ```python
  Table(
      "some_table",
      metadata,
      ...,
      awsathena_row_format="SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'",
      awsathena_serdeproperties={
          "separatorChar": ",",
          "escapeChar": "\\",  # One backslash.
      },
  )
  ```

tblproperties
: Type: `dict[str, str]`

  Description: Specifies custom metadata key-value pairs for the table definition in addition to predefined table properties.

  Value:

  ```python
  { "property_name": "property_value", "property_name": "property_value", ... }
  ```

  Keys and values are the text to store, as for `serdeproperties`.

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_tblproperties={
      "projection.enabled": "true",
      "projection.dt.type": "date",
      "projection.dt.range": "NOW-1YEARS,NOW",
      "projection.dt.format": "yyyy-MM-dd",
  })
  ```

bucket_count
: Type: `int` or `str`

  Description: The number of buckets for bucketing your data.
  Used only when a column is clustered.

  Value: Positive integer, or a string of ASCII decimal digits that gives one, the form that the connection string uses.
  `None` or an empty string leaves it unset; another value, including zero, raises `CompileError`.

  Example:

  ```python
  Table("some_table", metadata, ..., awsathena_bucket_count=5)
  ```

All table options can also be configured with the connection string as follows:

```text
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2Fto%2F&location=s3%3A%2F%2Fbucket%2Fpath%2Fto%2F&file_format=PARQUET&compression=SNAPPY&...
```

`serdeproperties` and `tblproperties` must be converted to strings in the `'key'='value','key'='value'` format and url encoded.
These strings, and the `row_format` and `file_format` options, are inserted into the statement as given.
Within a string literal, escape a backslash or a single quote with a backslash.
Write `%` as `%%`, which is `%25%25` when url encoded.
Dicts given as `serdeproperties` or `tblproperties` in `connect_args` are quoted like the table options.

Table options given in `connect_args` apply once the dialect is initialized, which normally happens on the engine's first connection: DDL then uses the options that the dialect passed to the connection that initialized it, including changes that a `do_connect` event handler makes to them.
A statement compiled before that uses the options of the connection string, as does an engine whose initializing connection the dialect did not create, such as one that `creator=`, `pool=`, or a `do_connect` event handler returns.

With the `no_parameters` execution option, the cursor does not format the statement.
Write `%` once in these strings; a `%` in a dict key or value, a comment, or a location reaches Athena doubled.

For example, if you configure a projection setting `'projection.enabled'='true','projection.dt.type'='date','projection.dt.range'='NOW-1YEARS,NOW','projection.dt.format'= 'yyyy-MM-dd'` in tblproperties, it would look like this

```text
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3%3A%2F%2Fbucket%2Fpath%2Fto%2F&tblproperties=%27projection.enabled%27%3D%27true%27%2C%27projection.dt.type%27%3D%27date%27%2C%27projection.dt.range%27%3D%27NOW-1YEARS%2CNOW%27%2C%27projection.dt.format%27%3D+%27yyyy-MM-dd%27
```

### Column options

partition
: Type: `bool`

  Description: Specifies a key for partitioning data.

  Value: True / False

  Example:

  ```python
  Column("some_column", types.String, ..., awsathena_partition=True)
  ```

partition_transform
: Type: `str`

  Description: Specifies a partition transform function for partitioning data.
  Only has an effect for ICEBERG tables and when partition is set to true for the column.

  Value:

- year
- month
- day
- hour
- bucket
- truncate

  The name is matched case-insensitively; an empty value partitions by the column itself, and another name raises `CompileError`.

  Example:

  ```python
  Column("some_column", types.Date, ..., awsathena_partition=True, awsathena_partition_transform='year')
  ```

partition_transform_bucket_count
: Type: `int` or `str`

  Description: Used for N in the bucket partition transform function, partitions by hashed value mod N buckets.
  Only has an effect for ICEBERG tables and when partition is set to true and
  when the partition transform is set to 'bucket' for the column.

  Value: Positive integer, or a string of ASCII decimal digits that gives one.
  Required for the 'bucket' transform; a missing or other value raises `CompileError`.

  Example:

  ```python
  Column("some_column", types.String, ..., awsathena_partition=True, awsathena_partition_transform='bucket', awsathena_partition_transform_bucket_count=5)
  ```

partition_transform_truncate_length
: Type: `int` or `str`

  Description: Used for L in the truncate partition transform function, partitions by value truncated to L.
  Only has an effect for ICEBERG tables and when partition is set to true and
  when the partition transform is set to 'truncate' for the column.

  Value: Positive integer, or a string of ASCII decimal digits that gives one.
  Required for the 'truncate' transform; a missing or other value raises `CompileError`.

  Example:

  ```python
  Column("some_column", types.String, ..., awsathena_partition=True, awsathena_partition_transform='truncate', awsathena_partition_transform_truncate_length=5)
  ```

cluster
: Type: `bool`

  Description: Divides the data in the specified column into data subsets called buckets, with or without partitioning.

  Value: True / False

  Example:

  ```python
  Column("some_column", types.String, ..., awsathena_cluster=True)
  ```

To configure column options from the connection string, specify the column name as a comma-separated string.
The options partition_transform, partition_transform_bucket_count, partition_transform_truncate_length are not supported
to be configured from the connection string.

```text
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?partition=column1%2Ccolumn2&cluster=column1%2Ccolumn2&...
```

If you want to limit the column options to specific table names only, specify the table and column names connected by dots as a comma-separated string.

```text
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?partition=table1.column1%2Ctable1.column2&cluster=table2.column1%2Ctable2.column2&...
```

(create-table-as)=

### CREATE TABLE AS

SQLAlchemy 2.1 builds `CREATE TABLE ... AS SELECT` (CTAS) with `CreateTableAs`, which `Select.into()` returns.
The `awsathena_properties` option of `CreateTableAs` is a dict of the table properties in its `WITH (...)` clause:

```python
from sqlalchemy import CreateTableAs, select

ctas = CreateTableAs(
    select(events.c.id, events.c.name, events.c.dt),
    "events_copy",
    awsathena_properties={
        "format": "PARQUET",
        "external_location": "s3://YOUR_S3_BUCKET/path/to/events_copy/",
        "partitioned_by": ["dt"],
    },
)
conn.execute(ctas)
```

```sql
CREATE TABLE events_copy WITH (format = 'PARQUET', external_location = 's3://YOUR_S3_BUCKET/path/to/events_copy/', partitioned_by = ARRAY['dt']) AS SELECT events.id, events.name, events.dt
FROM events
```

`Select.into()` takes no dialect options, so set the option on the statement that it returns:

```python
ctas = select(events.c.id).into("events_copy")
ctas.dialect_kwargs["awsathena_properties"] = {"format": "PARQUET"}
```

SQLAlchemy checks the option name when it is passed to `CreateTableAs`, but not when it is set through `dialect_kwargs`.

- The property names are those of Athena's [CREATE TABLE AS](https://docs.aws.amazon.com/athena/latest/ug/create-table-as.html), not those of the [table options](#table-options).
- A string becomes a string literal, a boolean `true` or `false`, an integer a number, and a list or tuple of them an `ARRAY[...]`. A value of another type raises `CompileError`.
- The table options of the connection string, such as `location` and `tblproperties`, do not apply to CTAS.

With SQLAlchemy 2.0, issue a CTAS as raw SQL via `text()`.
For Athena DuckDB, see {ref}`sqlalchemy-duckdb-ctas`.

(amazon-s3-tables)=

## Amazon S3 Tables

[Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html) are Iceberg-backed
tables stored in a dedicated table bucket. Once the table bucket is integrated with the AWS analytics services,
Athena registers it as a catalog named `s3tablescatalog/<table-bucket>`, with the S3 Tables namespace as the
database.

Athena does not accept a three-part `catalog.namespace.table` identifier in DDL, so select the catalog on the
**connection** with `catalog_name` (or `cursor_kwargs`) and use the namespace as the table `schema`.
The dialect reads the catalog as `default_catalog_name`: from the connection that initialized the dialect once it is
initialized, and from the connection string before that. Because S3
Tables use managed storage, the dialect omits the `LOCATION`, `ROW FORMAT`, and `STORED AS` clauses automatically on Athena engine version 3.
Tables must declare `awsathena_tblproperties={"table_type": "ICEBERG"}` (S3 Tables support only Iceberg), and
`awsathena_location` must not be set — the dialect raises a compile-time error otherwise.

```python
engine = create_engine(
    "awsathena+rest://athena.us-west-2.amazonaws.com:443/my_namespace"
    "?s3_staging_dir=s3://my-bucket/athena-results/"
    "&catalog_name=s3tablescatalog/my-table-bucket"
)

table = Table(
    "some_table",
    MetaData(schema="my_namespace"),
    Column("id", types.Integer),
    Column("dt", types.Date, awsathena_partition=True, awsathena_partition_transform="day"),
    awsathena_tblproperties={"table_type": "ICEBERG"},
)
with engine.connect() as conn:
    table.create(bind=conn)
```

which builds the following statement:

```sql
CREATE TABLE my_namespace.some_table (
  id INT,
  dt DATE
)
PARTITIONED BY (
  day(dt)
)
TBLPROPERTIES (
  'table_type' = 'ICEBERG'
)
```

All Iceberg partition transforms (`year`, `month`, `day`, `hour`, `bucket`, `truncate`) are supported, the same as
for other Iceberg tables.

With SQLAlchemy 2.1, `Select.into()` builds a CTAS into an S3 table.
When its [table properties](#create-table-as) set `table_type` to `ICEBERG`, they also need `is_external` set to `False`:

```python
from sqlalchemy import literal, select

ctas = select(literal(1).label("id")).into("some_table", schema="my_namespace")
ctas.dialect_kwargs["awsathena_properties"] = {"table_type": "ICEBERG", "is_external": False}
conn.execute(ctas)
```

(sqlalchemy-duckdb)=

## Athena DuckDB

The dialect compiles statements for the engine that its connections run queries on: Trino and Hive syntax on Athena engine version 3, and DuckDB syntax on Athena DuckDB ({ref}`duckdb`).
The statements on this page are those of Athena engine version 3 unless they say otherwise.

(sqlalchemy-duckdb-engine)=

### Engine selection

The first connection of a SQLAlchemy engine decides the engine, as `pyathena.connect()` determines it ({ref}`duckdb-engine-selection`): `engine_version` in the URL query, else the effective engine that `GetWorkGroup` reports for the workgroup of the default cursor.
That workgroup is `cursor_kwargs["work_group"]` when the connect arguments have one, else the connection's, else `primary`.

```python
from sqlalchemy import create_engine

engine = create_engine(
    "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default"
    "?work_group=YOUR_WORK_GROUP&engine_version=DuckDB"
    "&location=s3%3A%2F%2FYOUR_S3_BUCKET%2Fpath%2Fto%2F"
)
```

`engine_version` in the URL is the recommended setting:

- It needs no `GetWorkGroup` request or `athena:GetWorkGroup` permission.
- A statement compiled before the first connection, such as `str(statement.compile(engine))`, uses that engine. Without it, such a statement compiles for Athena engine version 3, and so does every statement of `create_mock_engine()`, which never connects.
- The first connection still decides the engine from the connection itself, which `connect_args` or a `creator` can make differ from the URL.

Without `engine_version`, each new DB API connection sends one `GetWorkGroup` request when it opens.
A throttled, failed, or unreachable request fails that connection with `OperationalError`, and the next connection asks again; only a denied request, `InvalidRequestException`, or a workgroup without an engine that PyAthena knows assumes Athena engine version 3 with a warning.
A later connection that resolves another engine than the first one raises `OperationalError`, so after changing the engine of a workgroup, create a new SQLAlchemy engine.

### CREATE TABLE

On Athena DuckDB, the dialect options of a table map to `CREATE TABLE ... PARTITIONED BY (...) WITH (...)`:

```python
from sqlalchemy import Column, Integer, MetaData, String, Table

table = Table(
    "events",
    MetaData(),
    Column("id", Integer),
    Column("name", String, comment="Event name"),
    Column("dt", Integer, awsathena_partition=True),
    awsathena_tblproperties={"table_type": "ICEBERG"},
    comment="Events",
)
```

```sql
CREATE TABLE events (
    id INTEGER,
    name VARCHAR,
    dt INTEGER
)
PARTITIONED BY (
    dt
)
WITH (
    type = 'ICEBERG',
    location = 's3://YOUR_S3_BUCKET/path/to/default/events/'
)
```

- `type` is `ICEBERG` when the `table_type` table property is `ICEBERG` in any case, and `HIVE` otherwise. The table properties are those of `awsathena_tblproperties`, or those of the URL's `tblproperties` when the table has none. The other table properties follow as `'key' = 'value'`.
- `awsathena_file_format` and `awsathena_compression` become `format` and `compression`.
- A location is required: `awsathena_location`, or the default location that the `location` table option describes for Athena engine version 3, `<base>/<schema>/<table>/`. Without one, compiling the statement raises `CompileError`.
- Partition columns stay in the column list, and `PARTITIONED BY` names them, with their Iceberg transforms, such as `bucket(16, id)`.
- `awsathena_row_format`, `awsathena_serdeproperties`, `awsathena_bucket_count`, and `awsathena_cluster`, and the connection options with the same meaning, raise `CompileError`. So does re-creating a reflected Hive table, which carries its row format.
- The table comment is set after `CREATE TABLE` with `ALTER TABLE ... SET (comment = ...)`, because `COMMENT ON TABLE` fails on Iceberg tables, and column comments with `COMMENT ON COLUMN`.
- Identifiers that need quoting, such as DuckDB keywords, are quoted with double quotes in DDL as in DML, and the connection's `schema_translate_map` applies to DDL as to DML.

Column types and `CAST` types use DuckDB's type syntax:

| SQLAlchemy type | Athena DuckDB |
|---|---|
| `Integer` | `INTEGER` |
| `String`, `Text` | `VARCHAR` |
| `LargeBinary`, `BINARY`, `VARBINARY` | `BLOB` |
| `DateTime(timezone=True)`, `Time(timezone=True)` | `TIMESTAMPTZ`, `TIMETZ` |
| `AthenaTimestamp(precision=p)` | `TIMESTAMP` |
| `Numeric` without a precision | `DECIMAL(38, 0)`, as a `DECIMAL` on Athena engine version 3, rather than DuckDB's `DECIMAL(18, 3)` |
| `AthenaStruct` | `STRUCT(name type, ...)` |
| `AthenaMap` | `MAP(key, value)` |
| `AthenaArray`, `ARRAY` | `item[]` |
| `Interval` | `INTERVAL` |

Whether a table can store a type is left to Athena.

(sqlalchemy-duckdb-ctas)=

### CREATE TABLE AS on Athena DuckDB

On Athena DuckDB, the [`awsathena_properties`](#create-table-as) option takes the property names of its [CREATE TABLE](https://docs.aws.amazon.com/athena/latest/ug/duckdb-statement-create-table.html) statement.
Athena DuckDB requires `type` and, except in an S3 Tables catalog, `location`; PyAthena adds neither:

```python
ctas = CreateTableAs(
    select(events.c.id, events.c.name),
    "events_copy",
    awsathena_properties={
        "type": "ICEBERG",
        "location": "s3://YOUR_S3_BUCKET/path/to/events_copy/",
        "format-version": "2",
    },
)
```

```sql
CREATE TABLE events_copy WITH ('type' = 'ICEBERG', 'location' = 's3://YOUR_S3_BUCKET/path/to/events_copy/', 'format-version' = '2') AS SELECT events.id, events.name
FROM events
```

`PARTITIONED BY` is a clause of its own on Athena DuckDB, which the option does not render; issue a partitioned CTAS as raw SQL via `text()`.

### Reflection

On Athena DuckDB, reflected column types come from the table metadata, in which the AWS Glue Data Catalog stores some DuckDB types under other names:

- `VARCHAR(n)` and `CHAR(n)` lose their lengths.
- Iceberg `UUID` and `TIME` columns reflect as strings, and `TIMESTAMPTZ` as a timestamp without a time zone.
- `HUGEINT` reflects as `DECIMAL(38, 0)`, and `UTINYINT` as `SMALLINT` or `INTEGER`.

When reflection reads `information_schema.columns` instead of the table metadata, Athena DuckDB reports there no information on partitions, so no column is marked as a partition column.

(sqlalchemy-duckdb-views)=

### Views

Athena DuckDB creates views over Hive tables only.
It has no `SHOW CREATE VIEW`, so `get_view_definition()` reads the view's SQL from AWS Glue's `GetTable` (`ViewOriginalText`), in the normalized form that Athena DuckDB stores, such as `(id + 1)`.
This needs the IAM action `glue:GetTable`.
A catalog that Glue does not hold raises `NotImplementedError`, a table that is not a view raises `NoSuchTableError`, and another Glue failure raises `OperationalError`.

### DML

The dialect compiles the ARRAY operations, quantifiers, and division for DuckDB; SQL for Athena engine version 3 is unchanged.

- **`any_()` and `all_()`** accept only `=`, `<>`, `<`, `<=`, `>`, and `>=`; another operator, such as `LIKE`, raises `CompileError`. A NULL array gives NULL, and an empty one false for `ANY` and true for `ALL`, as on Athena engine version 3. The array expression appears twice in the SQL, for the NULL check, so use deterministic expressions, as for slices.
- **Inline `Decimal` values** of a fixed-point type are cast to their own precision and scale, such as `CAST('1.2345' AS DECIMAL(5,4))`, since Athena DuckDB reads `DECIMAL '1.2345'` as `DECIMAL(18,3)` ([Fixed-point types](#fixed-point-types)).
- **Division.** `//` of two integers truncates toward zero, as the integer `/` of Athena engine version 3 does. A `Numeric` quotient is a `Decimal` with the scale that version 3 gives it, the larger scale of its operands, cast to `DECIMAL(38, scale)`. The scale of an operand of `/` is the one with which the SQL writes it: the scale of the `DECIMAL(38, s)` cast of a typed `literal_column()` ({ref}`sqlalchemy-division`), the scale of a bound `Decimal` value, read when the statement is executed, as version 3 reads it, and otherwise the scale of the operand's type for this dialect, such as the Athena variant of a type made with `with_variant()`, with an integer as scale 0. The compiled SQL therefore has a parameter for the scale of a quotient with a bound operand, such as `DECIMAL(38, %(pyathena_quotient_scale_1)s)`. An expression that Athena widens keeps the scale of its SQLAlchemy type: `(a * a) / a` of `Numeric(4, 2)` values has scale 2 on Athena DuckDB and scale 4 on version 3. Athena DuckDB computes the quotient as a `DOUBLE`, so it can differ from version 3 beyond about 15 significant digits and in rounding: the quotient of the `Numeric(10, 2)` values 0.29 and 2 is 0.15 on version 3 and 0.14 on Athena DuckDB. A floor division of decimals rounds the quotient to the larger scale of its operands, the scale of a bound `Decimal` value or otherwise of the operand's type, before `FLOOR`, or takes `FLOOR` first when that scale is 0, so `3 // 2` in `DECIMAL(2, 0)` is 2 on version 3 and 1 on Athena DuckDB. `Float` and `Double` operands divide as `DOUBLE`.
- **Intervals.** A `timedelta` is written with `duckdb_interval_literal()` ({ref}`sqlalchemy-interval-values`). `Date` plus or minus a `timedelta` is a `TIMESTAMP` on Athena DuckDB, which keeps a time part, such as that of `timedelta(hours=2)`; use `cast(expression, Date())` for a `DATE`.
- **`filter()`** passes the lambda text through to the SQL, so write it in DuckDB's syntax, `lambda x: x > 1`; Athena DuckDB rejects `x -> x > 1`.
- **`func.cardinality()`** returns `UBIGINT` on Athena DuckDB, and subtracting from it fails when the result is negative, as in `cardinality([1]) - 3`. `func.len()` returns `BIGINT`.
- **Table names.** Athena DuckDB cannot create Iceberg tables with names such as `(2)`, `a b`, `[brackets]`, or `per % cent`; use letters, digits, and underscores.

Iceberg time travel has its own syntax on Athena DuckDB ({ref}`sqlalchemy-time-travel`).

(sqlalchemy-time-travel)=

## Temporal/Time-travel with Iceberg

Athena supports time-travel queries on Iceberg tables by either a version_id or a timestamp. The `FOR TIMESTAMP AS OF`
clause is used to query the table as it existed at the specified timestamp. To build a time travel query by timestamp,
use `with_hint(table_name, "FOR TIMESTAMP AS OF timestamp")` after the table name in the SELECT statement, as in the
following example.

```python
    select(table.c).with_hint(table_name, "FOR TIMESTAMP AS OF '2024-03-17 10:00:00'")
```

which will build a statement that outputs the following:

```sql
    SELECT * FROM table_name FOR TIMESTAMP AS OF '2024-03-17 10:00:00'
```

To build a time travel query by version_id, use `with_hint(table_name, "FOR VERSION AS OF version_id")` after the table
name. Note: the version_id is also know as a snapshot_id can be retrieved by querying the `table_name$snapshots`
or `table_name$history` metadata. Again the hint goes after the select statement as in the following example.

```python
    select(table.c).with_hint(table_name, "FOR VERSION AS OF 949530903748831860")
```

```sql
    SELECT * FROM table_name FOR VERSION AS OF 949530903748831860
```

To query an aliased table, pass the alias to `with_hint()`. The hint is rendered between the table name and the alias.
When a SELECT uses a table without a schema and an unaliased table of the same name with a schema, SQLAlchemy can give
the table without a schema an alias such as `events_1`. When the SELECT uses that table itself, pass the table to
`with_hint()`; when it uses an alias of the table, pass the alias.

```python
    snapshot = table.alias("snapshot")
    select(snapshot.c.id).with_hint(snapshot, "FOR VERSION AS OF 949530903748831860")
```

```sql
    SELECT snapshot.id FROM table_name FOR VERSION AS OF 949530903748831860 AS snapshot
```

For a statement with a time-travel hint on an alias, pass the parameters to `execute()`, not to `Select.params()` or
`Select.unique_params()`. Those methods can drop the hint without an error, for example when the alias itself is
given to the statement as in `select(snapshot)`, `select_from(snapshot)` or `join(snapshot, ...)`, and the query then
reads the current snapshot of the table instead of the requested version. On SQLAlchemy 2.0 both methods can drop the
hint; on SQLAlchemy 2.1, `Select.unique_params()` can.

```python
from sqlalchemy import bindparam, select

snapshot = table.alias("snapshot")
query = (
    select(snapshot)
    .where(snapshot.c.id == bindparam("id"))
    .with_hint(snapshot, "FOR VERSION AS OF 949530903748831860")
)
connection.execute(query, {"id": 1})
```

On Athena DuckDB, the `FOR ... AS OF` forms are syntax errors.
Pass DuckDB's `AT (VERSION => version_id)` as the hint instead; the dialect writes it after the table and its alias:

```python
select(table).with_hint(table, "AT (VERSION => 949530903748831860)")
```

```sql
SELECT ... FROM table_name AT (VERSION => 949530903748831860)
```

(sqlalchemy-query-execution-callback)=

## Query Execution Callback

PyAthena provides callback support for SQLAlchemy applications to get immediate access to query IDs
after the `start_query_execution` API call, enabling query monitoring and cancellation capabilities.

### Connection-level callback

You can set a default callback for all queries through an engine's connection parameters:

```python
from sqlalchemy import create_engine, text

def query_callback(query_id):
    print(f"SQLAlchemy query started: {query_id}")
    # Store query_id for monitoring or cancellation

conn_str = "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/"
engine = create_engine(
    conn_str,
    connect_args={"on_start_query_execution": query_callback}
)

with engine.connect() as connection:
    result = connection.execute(text("SELECT * FROM many_rows"))
    # query_callback was invoked when the query started, before execute() waited for it
```

### Execution options callback

SQLAlchemy applications can use `execution_options` to specify callbacks for individual queries:

```python
from sqlalchemy import create_engine, text

def specific_callback(query_id):
    print(f"Specific query callback: {query_id}")

conn_str = "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/"
engine = create_engine(conn_str)

with engine.connect() as connection:
    result = connection.execute(
        text("SELECT * FROM many_rows").execution_options(
            on_start_query_execution=specific_callback
        )
    )
```

### Query timeout management with SQLAlchemy

A practical example for managing long-running analytical queries with timeout:

```python
import threading
from sqlalchemy import create_engine, text

def run_analytics_with_timeout():
    """Run analytics query with automatic timeout and cancellation."""
    timeout_minutes = 15
    query_info = {'query_id': None}

    def track_query_start(query_id):
        query_info['query_id'] = query_id
        print(f"Analytics query started: {query_id}")

    def cancel_on_timeout(connection):
        """Cancel the query that is still running when the timer fires."""
        if query_info['query_id']:
            try:
                # Cancel through a new cursor on the same DB-API connection
                cursor = connection.connection.cursor()
                cursor.query_id = query_info['query_id']
                cursor.cancel()
                print(f"Query {query_info['query_id']} cancelled after {timeout_minutes}min timeout")
            except Exception as e:
                print(f"Cancellation attempt failed: {e}")

    conn_str = "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/"
    engine = create_engine(
        conn_str,
        connect_args={"on_start_query_execution": track_query_start}
    )

    # Complex data processing query
    analytics_query = text("""
    WITH monthly_cohorts AS (
        SELECT
            date_trunc('month', first_purchase_date) as cohort_month,
            user_id,
            date_trunc('month', purchase_date) as purchase_month,
            revenue
        FROM user_purchases
        WHERE first_purchase_date >= current_date - interval '2' year
    ),
    cohort_data AS (
        SELECT
            cohort_month,
            purchase_month,
            COUNT(DISTINCT user_id) as users,
            SUM(revenue) as total_revenue,
            date_diff('month', cohort_month, purchase_month) as month_number
        FROM monthly_cohorts
        GROUP BY cohort_month, purchase_month
    )
    SELECT
        cohort_month,
        month_number,
        users,
        total_revenue,
        ROUND(users * 100.0 / FIRST_VALUE(users) OVER (
            PARTITION BY cohort_month ORDER BY month_number
        ), 2) as retention_rate
    FROM cohort_data
    WHERE month_number <= 12
    ORDER BY cohort_month, month_number
    """)

    with engine.connect() as connection:
        # Cancel the query if it is still running after the timeout
        timer = threading.Timer(timeout_minutes * 60, cancel_on_timeout, args=(connection,))
        timer.start()
        try:
            print("Starting cohort analysis (15-minute timeout)...")
            result = connection.execute(analytics_query)

            # Process results
            rows = result.fetchall()
            print(f"Cohort analysis completed: {len(rows)} data points")

            # Show sample results
            for i, row in enumerate(rows[:5]):  # First 5 rows
                print(f"  Cohort {row.cohort_month}: Month {row.month_number}, "
                      f"{row.users} users, {row.retention_rate}% retention")

            if len(rows) > 5:
                print(f"  ... and {len(rows) - 5} more rows")

        except Exception as e:
            print(f"Analytics query failed or was cancelled: {e}")
        finally:
            # Stop the timer once the query has finished
            timer.cancel()

# Run the analytics example
run_analytics_with_timeout()
```

### Multiple callbacks

When both connection-level and execution_options callbacks are specified,
both callbacks will be invoked:

```python
from sqlalchemy import create_engine, text

def connection_callback(query_id):
    print(f"Connection callback: {query_id}")
    # Global monitoring for all queries

def execution_callback(query_id):
    print(f"Execution callback: {query_id}")
    # Specific handling for this query

conn_str = "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/"
engine = create_engine(
    conn_str,
    connect_args={"on_start_query_execution": connection_callback}
)

with engine.connect() as connection:
    # This will invoke both connection_callback and execution_callback
    result = connection.execute(
        text("SELECT 1").execution_options(
            on_start_query_execution=execution_callback
        )
    )
```

### Supported SQLAlchemy dialects

The `on_start_query_execution` callback is supported by all PyAthena SQLAlchemy dialects:

- `awsathena` and `awsathena+rest` (default cursor)
- `awsathena+pandas` (pandas cursor)
- `awsathena+arrow` (Arrow cursor)
- `awsathena+polars` (Polars cursor)
- `awsathena+s3fs` (S3FS cursor)
- `awsathena+aiorest`, `awsathena+aiopandas`, `awsathena+aioarrow`, `awsathena+aiopolars`, and `awsathena+aios3fs` (aio cursors)

Usage with different dialects:

```python
# With pandas dialect
engine_pandas = create_engine(
    "awsathena+pandas://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/",
    connect_args={"on_start_query_execution": query_callback}
)

# With arrow dialect
engine_arrow = create_engine(
    "awsathena+arrow://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/",
    connect_args={"on_start_query_execution": query_callback}
)
```

(ddl-and-cast-types)=

## DDL and CAST types

On Athena engine version 3, Athena parses DDL statements such as `CREATE TABLE` with Hive type syntax, and queries with Trino type syntax.
Athena DuckDB has one type syntax for both ({ref}`sqlalchemy-duckdb`).
`CREATE TABLE` column types, and types compiled with `TypeEngine.compile()`, use the Hive syntax.
`CAST` target types use the Trino syntax.

| SQLAlchemy type | Table DDL | CAST |
|---|---|---|
| `Integer`, `INTEGER` | `INT` | `INTEGER` |
| `String`, `Text`, `CLOB` | `STRING` | `VARCHAR` |
| `LargeBinary`, `BINARY`, `VARBINARY` | `BINARY` | `VARBINARY` |
| `JSON` | Raises `CompileError` | `JSON` |
| `AthenaStruct` | `STRUCT<name:type, ...>` | `ROW(name type, ...)` |
| `AthenaMap` | `MAP<key, value>` | `MAP(key, value)` |
| `AthenaArray`, `ARRAY` | `ARRAY<item>` | `ARRAY(item)` |
| `Interval` | Raises `CompileError` | `INTERVAL DAY TO SECOND` |
| `Interval(native=False)` | `TIMESTAMP` | `TIMESTAMP(6)` |

Complex types apply the same syntax to their nested types.
An `AthenaStruct` without fields raises `CompileError` in both.
`NullType`, including an unrecognized type that reflection reports as `NullType`, raises `CompileError` in DDL at any depth.

(sqlalchemy-interval-values)=

## Interval values

The dialect adapts `Interval` to `AthenaInterval`.
A `timedelta`, such as the operand of `column + timedelta(hours=2)` for a `DateTime` or `AthenaTimestamp` column, or of `column + timedelta(days=2)` for a `Date` or `AthenaDate` column, is rendered as an `INTERVAL ... DAY TO SECOND` literal with `interval_literal()`, bound or inline, and in an ARRAY.
On Athena DuckDB, which rejects `DAY TO SECOND`, it is rendered with `duckdb_interval_literal()` instead, as days and a time with microseconds, such as `INTERVAL '-1 day -02:00:00.000001'` for `-timedelta(days=1, hours=2, microseconds=1)`, and `cast(x, Interval())` compiles to `CAST(x AS INTERVAL)`.
An interval result, such as that of `DateTime - DateTime`, is returned as a `timedelta`.
Athena DuckDB returns an interval as DuckDB's text, such as `29 days 23:59:59`, or, through the Arrow cursor of `awsathena+arrow` with `GetQueryResultStream`, as a `pyarrow.MonthDayNano`, which are read the same way; an interval with months or years, such as the `2 months 14 days` of `age()`, has no `timedelta` equivalent and raises `ValueError`, so read it as text with `cast(expression, String())`.
Athena engine version 3 keeps milliseconds in a day-to-second interval, and adds only whole days to a `DATE`.
`AthenaTimestamp - AthenaTimestamp` is typed `AthenaTimestamp`; use `type_coerce(a - b, Interval())` to receive a `timedelta`.

Athena engine version 3 tables have no interval column type, so an `Interval()` column raises `CompileError` in its DDL; on Athena DuckDB, the column is `INTERVAL`, and whether a table can store it is left to Athena.
`Interval(native=False)` keeps SQLAlchemy's emulation, which stores a `timedelta` as a `TIMESTAMP` after 1970-01-01; an existing `Interval()` column that stores such values needs `Interval(native=False)`.
A `timedelta` compared with such a column is typed `Interval()` by SQLAlchemy and renders as an INTERVAL; bind `literal(value, column.type)` to compare it as a stored value.

## Floating-point types

| SQLAlchemy type | Table DDL | CAST |
|---|---|---|
| `Float`, `FLOAT`, `REAL` | `FLOAT` | `REAL` |
| `Double`, `DOUBLE`, `DOUBLE_PRECISION` | `DOUBLE` | `DOUBLE` |

Athena `FLOAT` and `REAL` are the same 32-bit floating-point type, which keeps about seven significant digits.
Use `Double` for 64-bit values.
`Float(precision)` does not change the Athena type.
A value of a floating-point type rendered inline, as with `literal_binds`, `literal_execute`, or in an ARRAY literal, is written with Python's `repr()` for a `float`, which Athena reads as the same `DOUBLE` value, and as `nan()`, `infinity()`, and `-infinity()` for NaN and infinity, also of a `Decimal` or a NumPy value.
A value that is not a real number, such as a string, is written by SQLAlchemy's `Float`, which writes a numeric string such as `"1.250"` as is and rejects a value for which `decimal.Decimal(value)` raises, such as `"1 OR 1=1"`.

(fixed-point-types)=

## Fixed-point types

The dialect adapts `Numeric`, `NUMERIC`, and `DECIMAL` to `AthenaNumeric`.
A `Decimal` of a fixed-point type rendered inline, as with `literal_binds`, `literal_execute`, or in an ARRAY literal, is written with `decimal_literal()`: a DECIMAL literal with the value's own scale and no exponent, such as `DECIMAL '5.520'` for `Decimal("5.520")` and `DECIMAL '1000'` for `Decimal("1E+3")`.
On Athena DuckDB, which reads `DECIMAL '...'` as `DECIMAL(18,3)` and so would round `1.2345` to `1.235`, it is written with `duckdb_decimal_literal()` instead, as a cast to the value's own precision and scale, such as `CAST('1.2345' AS DECIMAL(5,4))`, as a bound `Decimal` is, and the dialect rejects a NaN or infinite `Decimal`.
Athena rejects a DECIMAL literal whose precision or scale is above 38, such as the one for `Decimal("1E-39")`, with scale 39, and a NaN or infinity, such as `DECIMAL 'NaN'` or `DECIMAL '-Infinity'`.
A `float` is written as for a floating-point type, and other values, such as an `int` or a numeric string, as SQLAlchemy's `Numeric` writes them; it rejects a value for which `decimal.Decimal(value)` raises, such as `"1 OR 1=1"` or a NumPy integer.
SQLAlchemy raises a rejection of the dialect, also of a NaN or infinite `Decimal` on Athena DuckDB, as `CompileError` when the statement is compiled, and, for a `literal_execute` parameter, as a `StatementError` whose `orig` is the `CompileError` when the statement is executed.

A subclass of `Numeric` other than a floating-point type is adapted to `AthenaNumeric` too, so its own processors, such as `literal_processor()` and `result_processor()`, are not used.
To change how a value is processed, subclass `AthenaNumeric`, or use a `TypeDecorator` with a `Numeric` implementation.

(sqlalchemy-division)=

## Division

The `/` operator performs true division.

| Operand types | SQL |
|---|---|
| `Integer` and `Integer` | `a / CAST(b AS DOUBLE)` |
| A `Float` operand | `CAST(a AS DOUBLE) / CAST(b AS DOUBLE)` |
| Otherwise, a `Numeric` operand | `a / b`, with each `literal_column()` typed `Numeric(p, s)` or `DECIMAL(p, s)` cast to `DECIMAL(38, s)` |

An operand of a `TypeDecorator` divides as its declared `impl` type, and an operand of a type made with `with_variant()` as the type that `with_variant()` was called on.

In a `Numeric` division, Athena types the operands.
Columns, expressions, aggregates, and `cast()` keep their Athena types, and a bind parameter takes its type from its value, such as `DECIMAL '1.2345'` for a `Decimal`.
Athena reads a decimal literal such as `5.52` as `DOUBLE`, so a `literal_column()` with a precision is cast, and `literal_column("5.52", Numeric())`, without a precision, divides as `DOUBLE`.
The cast gives the DECIMAL type, not the digits of the text: Athena converts the `DOUBLE` value, which keeps about 15 to 17 significant digits.
For example, `literal_column("5.02797279921331664759", Numeric(22, 20)) / literal_column("0.71828182845904523537", Numeric(22, 20))` returns `7.00000000000000083533`, not `7`.
To keep every digit, bind a `Decimal`, which is written as a DECIMAL literal, or write a DECIMAL literal in the text, such as `literal_column("DECIMAL '5.02797279921331664759'", Numeric(22, 20))`.
A quotient of two DECIMAL operands has the larger scale of the two, and a quotient of two operands with scale 0, such as `DECIMAL '5' / DECIMAL '2'`, is rounded to an integer.
A `Numeric` type that is not in the SQL, such as one given by `type_coerce()` or a column type that differs from the table's Athena type, leaves the operands to Athena, so two integer operands divide as integers.
Use `cast()` on an operand to divide with its precision and scale, and on the quotient to get a given result type:

```python
from sqlalchemy import Numeric, cast, select

statement = select(cast(orders.c.quantity, Numeric(10, 2)) / orders.c.boxes)
statement = select(cast(orders.c.amount / orders.c.boxes, Numeric(10, 2)))
```

SQLAlchemy gives a quotient its own type when the expression is built, which can differ from the type that Athena computes.
For example, SQLAlchemy types `Integer / Integer` as `Numeric()`, and a `DECIMAL(10, 2)` column, such as a reflected decimal column, divided by a `Float` as `DECIMAL()`, while Athena computes both quotients as `DOUBLE`.
SQLAlchemy 2.1 also types `Numeric(10, 2) / Float()` as `Numeric(10, 2)`, where SQLAlchemy 2.0 types it as `Float()`.
The quotient type applies to an ARRAY built from the quotient, such as with `func.array_agg()`, and to a list concatenated to that ARRAY with `concat()`.
A `Numeric` type with the default `asdecimal` returns the elements as `Decimal` and casts the list to an ARRAY of its DECIMAL type, which rounds `0.255` to `0.26` for `Numeric(10, 2)`, or raises `CompileError` if the type has no precision.
Use `type_coerce()` with the type that Athena computes, such as `Double` for a `DOUBLE` quotient:

```python
from sqlalchemy import Double, func, select, type_coerce

quotient = type_coerce(orders.c.quantity / orders.c.boxes, Double())
statement = select(func.array_agg(quotient).concat([0.25]))
```

## Bulk inserts

An insert executed with a list of parameter sets runs as multi-row `INSERT INTO ... VALUES (...), (...)` statements of up to 100 rows each, instead of one query per row.
This applies to Core `insert()` with a list of parameters and to ORM flushes that insert several objects.
`CursorResult.rowcount` is the total number of inserted rows, or -1 if Athena does not report a count.
If a statement fails, the rows of the earlier statements remain inserted.

Athena limits a query to 262,144 bytes.
For wide rows, lower the number of rows per statement for the engine or for one execution.
To run one query per row, disable the batching:

```python
from sqlalchemy import create_engine

engine = create_engine(
    "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/",
    insertmanyvalues_page_size=20,
)

with engine.begin() as conn:
    conn.execution_options(insertmanyvalues_page_size=5).execute(table.insert(), rows)

engine_per_row = create_engine(
    "awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/",
    use_insertmanyvalues=False,
)
```

Both engine options can also be set in the connection string, or as string values for `engine_from_config`.
A value passed to `create_engine` takes precedence over the connection string.

```text
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/&insertmanyvalues_page_size=20
awsathena+rest://:@athena.us-west-2.amazonaws.com:443/default?s3_staging_dir=s3://YOUR_S3_BUCKET/path/to/&use_insertmanyvalues=false
```

## Complex data types

### STRUCT type support

PyAthena provides comprehensive support for Amazon Athena's STRUCT (also known as ROW) data types, enabling you to work with complex nested data structures in your Python applications.

#### Basic usage

```python
from sqlalchemy import Column, String, Integer, Table, MetaData
from pyathena.sqlalchemy.types import AthenaStruct

# Define a table with STRUCT columns
users = Table('users', metadata,
    Column('id', Integer),
    Column('profile', AthenaStruct(
        ('name', String),
        ('age', Integer),
        ('email', String)
    )),
    Column('settings', AthenaStruct(
        ('theme', String),
        ('notifications', AthenaStruct(
            ('email', String),
            ('push', String)
        ))
    ))
)
```

This generates the following SQL structure:

```sql
CREATE TABLE users (
    id INT,
    profile STRUCT<name:STRING, age:INT, email:STRING>,
    settings STRUCT<theme:STRING, notifications:STRUCT<email:STRING, push:STRING>>
)
```

`CREATE TABLE` renders `AthenaStruct` columns with Hive `STRUCT<name:type, ...>` syntax at every nesting depth, and `CAST` renders them as `ROW(name type, ...)`.
See [DDL and CAST types](#ddl-and-cast-types).

Reflected STRUCT and ROW columns use `AthenaStruct` with their field names and types.
A field type that the dialect does not recognize is reflected as `NullType` with a warning.
Selecting such a column returns the value from the cursor, as described under Data format support below; SQLAlchemy does not convert it to the reflected field types.

(struct-values-in-statements)=

#### STRUCT values in statements

A `dict` or a tuple compared with, or written to, an `AthenaStruct` or `STRUCT` column is rendered as a ROW constructor cast to the declared type, bound or inline.
A `dict` must have exactly the declared field names, and the values follow the declared field order; a tuple or list is matched by position.
The cast converts each field to its declared type, also in a comparison: compared with a `ROW(n DECIMAL(5, 2), tag VARCHAR)` column, `(Decimal("1.234"), "x")` is rounded to `(1.23, 'x')` and matches a stored `(1.23, 'x')`.
A MAP or ROW whose types are not known, such as a ROW without fields, binds its value without the cast.
A MAP or ROW with a `Numeric` key, value, or field without a precision at any depth within it is rendered without the cast, bound or inline: none of its fields or elements is cast to its declared type, so a `Decimal` for a `Numeric` key, value, or field renders as its own `DECIMAL` literal, and an empty value, or one whose elements are all NULL, does not take the declared types.
An ARRAY of such a MAP or ROW requires the precision, as ARRAY values do.
In an executed statement, `in_()` on an ARRAY, MAP, or ROW column whose values are cast renders invalid SQL when the list is empty; check for an empty list before calling `in_()`.
With `literal_execute=True`, SQLAlchemy splits the rendered values at `, `, which can render invalid SQL or silently change a value that contains `, `; use an ordinary bound parameter for these columns.

```python
from sqlalchemy import Integer, String, column, select
from pyathena.sqlalchemy.types import AthenaStruct

profile = column("profile", AthenaStruct(("name", String), ("age", Integer)))
select(profile).where(profile == {"age": 30, "name": "John"})
# ... WHERE profile = CAST(ROW('John', 30) AS ROW(name VARCHAR, age INTEGER))
```

#### Querying STRUCT data

PyAthena automatically converts STRUCT data between different formats:

```python
from sqlalchemy import text

# Query STRUCT data using ROW constructor
result = connection.execute(
    text("SELECT ROW('John Doe', 30, 'john@example.com') as profile")
).fetchone()

# Access STRUCT fields as dictionary; scalar values stay strings
profile = result.profile  # {"0": "John Doe", "1": "30", "2": "john@example.com"}
```

#### Named STRUCT fields

For better readability, cast the ROW to a named ROW type, and cast that to JSON to also get typed values:

```python
# Using CAST AS JSON for named field access
result = connection.execute(
    text(
        "SELECT CAST(CAST(ROW('John', 30) AS ROW(name VARCHAR, age INTEGER)) AS JSON)"
        " as user_data"
    )
).fetchone()

# The JSON result is already decoded
user_data = result.user_data  # {"name": "John", "age": 30}
```

#### Data format support

PyAthena supports multiple STRUCT data formats:

**Athena Native Format:**

```python
# Input: "{name=John, age=30}"
# Output: {"name": "John", "age": "30"}
```

**JSON Format (Recommended):**

```python
# Input: '{"name": "John", "age": 30}'
# Output: {"name": "John", "age": 30}
```

**Unnamed STRUCT Format:**

```python
# Input: "{Alice, 25}"
# Output: {"0": "Alice", "1": "25"}
```

#### Performance considerations

- **JSON Format**: Recommended for complex nested structures
- **Native Format**: Optimized for simple key-value pairs
- **Smart Detection**: PyAthena automatically detects the format to avoid unnecessary parsing overhead

#### Best practices

1. **Use JSON casting** for complex nested structures:

   ```sql
   SELECT CAST(complex_struct AS JSON) FROM table_name
   ```

2. **Define clear field types** in AthenaStruct definitions:

   ```python
   AthenaStruct(
       ('user_id', Integer),
       ('profile', AthenaStruct(
           ('name', String),
           ('preferences', AthenaStruct(
               ('theme', String),
               ('language', String)
           ))
       ))
   )
   ```

3. **Handle NULL values** appropriately in your application logic:

   ```python
   if result.struct_column is not None:
       # Process struct data
       field_value = result.struct_column.get('field_name')
   ```

#### Migration from RAW strings

**Before (raw string handling):**

```python
result = cursor.execute("SELECT struct_column FROM table").fetchone()
raw_data = result[0]  # "{name=John, age=30}" - Athena's native ROW text
```

**After (automatic conversion):**

```python
result = cursor.execute("SELECT struct_column FROM table").fetchone()
struct_data = result[0]  # {"name": "John", "age": "30"} - automatically converted
name = struct_data['name']  # Direct access
```

### MAP type support

PyAthena provides comprehensive support for Amazon Athena's MAP data types, enabling you to work with key-value data structures in your Python applications.

#### Basic usage

```python
from sqlalchemy import Column, String, Integer, Table, MetaData
from pyathena.sqlalchemy.types import AthenaMap

# Define a table with MAP columns
products = Table('products', metadata,
    Column('id', Integer),
    Column('attributes', AthenaMap(String, String)),
    Column('metrics', AthenaMap(String, Integer)),
    Column('categories', AthenaMap(Integer, String))
)
```

This generates the following SQL structure:

```sql
CREATE TABLE products (
    id INT,
    attributes MAP<STRING, STRING>,
    metrics MAP<STRING, INT>,
    categories MAP<INT, STRING>
)
```

`CREATE TABLE` renders integer MAP keys and values as `INT`.
`CAST` still spells those integers as `INTEGER`.

Reflected MAP columns use `AthenaMap` with their key and value types.
A key or value type that the dialect does not recognize is reflected as `NullType` with a warning.
Selecting such a column returns the value from the cursor, as described under Data format support below; SQLAlchemy does not convert it to the reflected key and value types.

#### MAP values in statements

A `dict` compared with, or written to, an `AthenaMap` or `MAP` column is rendered as `MAP(ARRAY[keys], ARRAY[values])` cast to the declared type, bound or inline; an empty `dict` keeps the declared key and value types.
A MAP with a `Numeric` key or value without a precision is rendered without the cast, bound or inline, so an empty `dict` does not keep the declared types, as described under [STRUCT values in statements](#struct-values-in-statements).

```python
from sqlalchemy import Integer, String, column, select
from pyathena.sqlalchemy.types import AthenaMap

settings = column("settings", AthenaMap(String, Integer))
select(settings).where(settings == {"retries": 3})
# ... WHERE settings = CAST(MAP(ARRAY['retries'], ARRAY[3]) AS MAP(VARCHAR, INTEGER))
```

#### Querying MAP data

PyAthena automatically converts MAP data between different formats:

```python
from sqlalchemy import text

# Query MAP data using MAP constructor
result = connection.execute(
    text("SELECT MAP(ARRAY['name', 'category'], ARRAY['Laptop', 'Electronics']) as product_info")
).fetchone()

# Access MAP data as dictionary
product_info = result.product_info  # {"name": "Laptop", "category": "Electronics"}
```

#### Advanced MAP operations

For complex MAP operations, use JSON casting:

```python
# Using CAST AS JSON for complex MAP operations
result = connection.execute(
    text("SELECT CAST(MAP(ARRAY['price', 'rating'], ARRAY['999', '4.5']) AS JSON) as data")
).fetchone()

# The JSON result is already decoded
data = result.data  # {"price": "999", "rating": "4.5"}
```

#### Data format support

PyAthena supports multiple MAP data formats:

**Athena Native Format:**

```python
# Input: "{name=Laptop, category=Electronics}"
# Output: {"name": "Laptop", "category": "Electronics"}
```

**JSON Format (Recommended):**

```python
# Input: '{"name": "Laptop", "category": "Electronics"}'
# Output: {"name": "Laptop", "category": "Electronics"}
```

#### Performance considerations

- **JSON Format**: Recommended for complex nested structures
- **Native Format**: Optimized for simple key-value pairs
- **Smart Detection**: PyAthena automatically detects the format to avoid unnecessary parsing overhead

#### Best practices

1. **Use JSON casting** for complex nested structures:

   ```sql
   SELECT CAST(complex_map AS JSON) FROM table_name
   ```

2. **Define clear key-value types** in AthenaMap definitions:

   ```python
   AthenaMap(String, Integer)  # String keys, Integer values
   AthenaMap(Integer, AthenaStruct(...))  # Integer keys, STRUCT values
   ```

3. **Handle NULL values** appropriately in your application logic:

   ```python
   if result.map_column is not None:
       # Process map data
       value = result.map_column.get('key_name')
   ```

#### Migration from RAW strings

**Before (raw string handling):**

```python
result = cursor.execute("SELECT map_column FROM table").fetchone()
raw_data = result[0]  # "{key1=value1, key2=value2}" - Athena's native MAP text
```

**After (automatic conversion):**

```python
result = cursor.execute("SELECT map_column FROM table").fetchone()
map_data = result[0]  # {"key1": "value1", "key2": "value2"} - automatically converted
value = map_data['key1']  # Direct access
```

### ARRAY type support

PyAthena supports SQLAlchemy's `ARRAY` type and the dialect-specific `AthenaArray` type.
Both store native Athena arrays and return typed Python collections.
Reflected ARRAY columns use `AthenaArray` and preserve their element types, including nested arrays, maps, rows, decimal precision, and string length where Athena retains it.

```python
from sqlalchemy import ARRAY, Column, Integer, MetaData, String, Table, select

metadata = MetaData()
events = Table(
    "events",
    metadata,
    Column("id", Integer),
    Column("numbers", ARRAY(Integer)),
    Column("labels", ARRAY(String, dimensions=2)),
)

connection.execute(
    events.insert(),
    {"id": 1, "numbers": [1, None, 3], "labels": [["one", "two"], ["a,b", "001"]]},
)
row = connection.execute(select(events.c.numbers, events.c.labels)).one()
assert row.numbers == [1, None, 3]
assert row.labels == [["one", "two"], ["a,b", "001"]]
```

Use `dimensions=N` for a fixed number of dimensions with the standard SQLAlchemy type.
Without it, the table column has one dimension.
The existing `AthenaArray(AthenaArray(Integer))` spelling also remains supported; do not combine nested ARRAY types with `dimensions`.
`AthenaArray()` still defaults to string elements, and the uppercase `pyathena.sqlalchemy.types.ARRAY` alias remains available.
Set `as_tuple=True` to return tuples at each array dimension instead of lists.

Bound parameters, multiple parameter sets, and SQLAlchemy literals use Athena's `ARRAY[...]` constructors.
An empty list represents an empty array, `None` represents SQL NULL, and individual elements can also be NULL.
Ordinary DB API list and tuple parameters retain their existing `IN (...)` formatting.
For decimal binds, specify `Numeric(precision, scale)`; a precision-free `Numeric()` raises a compilation error because Athena's bare DECIMAL cast would round fractional values to scale zero.
Athena `Float` uses 32-bit REAL values; use `Double` for 64-bit floating-point elements.

Typed SQLAlchemy SELECT expressions use a JSON transport projection to preserve nested values and strings containing commas, quotes, whitespace, or the word `null`.
Scalar leaves for supported Athena table types are decoded according to the declared type, preserving decimal precision, dates, timestamps, and binary values.
A floating-point leaf is passed as a Python `float` to the result processor of its declared type, including a variant's or a `TypeDecorator`'s.
SQLAlchemy's processor for a floating-point type with `asdecimal=True` returns a `Decimal` rounded to the type's `decimal_return_scale`, 10 digits by default for `Float` and `Double`.
SQL predicates and intermediate subqueries still operate on native arrays.
Arrays with unknown (`NullType`) elements keep the cursor's native conversion instead of using typed transport.
For ordered typed ARRAY results, use SQLAlchemy column expressions.
Textual ORDER BY clauses may name selected columns (including comma-separated names and direction/null placement); other textual expressions raise a compilation error to prevent ordering serialized values or referring to columns outside their scope.
String label references such as `.order_by("id")` also resolve FROM-table columns using SQLAlchemy's normal rules.
For DISTINCT and compound queries, ordering expressions must refer to selected columns.
Ordered, DISTINCT, and compound ARRAY queries require explicit SELECT columns: use SQLAlchemy column expressions or `literal_column()` instead of `text()` projections, and `select(table)` instead of a wildcard.
Literal SQL expressions need an explicit label, for example `literal_column("cardinality(items)").label("size")`.
This avoids dropping unnamed columns or exposing internal ordering columns when the result is wrapped.
An outer `TypeDecorator` retains its result processor as well as native ARRAY ordering.
Raw `text()` queries and direct DB API queries retain the cursor's existing conversion behavior described below; they do not receive this projection automatically.
With SQLAlchemy 2.1, `CreateView` and `Select.into()` also apply this projection to a SELECT built from SQLAlchemy column expressions, so the view or table gets a `varchar` column for each typed ARRAY column of that SELECT, holding PyAthena's JSON transport text (`{"_pyathena_array":[...]}`) instead of the array.
They store a textual SELECT, such as `text("SELECT items FROM events").columns(items=ARRAY(Integer))`, as written, which keeps a native ARRAY column; so does a `CREATE VIEW ... AS SELECT` or `CREATE TABLE ... AS SELECT` statement issued via `text()`.

Compared with earlier releases, reflected ARRAY columns are no longer reported as `String`.
ARRAY DDL now renders integer elements as `INT` and row elements as `STRUCT<...>`.
Code that inspects reflected types or compares compiled SQL strings should account for these changes.

#### Basic Usage

```python
from sqlalchemy import Column, String, Integer, Table, MetaData
from pyathena.sqlalchemy.types import AthenaArray

# Define a table with ARRAY columns
orders = Table('orders', metadata,
    Column('id', Integer),
    Column('item_ids', AthenaArray(Integer)),
    Column('tags', AthenaArray(String)),
    Column('categories', AthenaArray(String))
)
```

This creates a table definition equivalent to:

```sql
CREATE TABLE orders (
    id INT,
    item_ids ARRAY<INT>,
    tags ARRAY<STRING>,
    categories ARRAY<STRING>
)
```

#### ARRAY expressions

Use SQLAlchemy expressions to index, slice, concatenate, or compare array values in SELECT and WHERE clauses.
Indices are one-based by default.
`AthenaArray(Integer, zero_indexes=True)` translates explicit indices and slice boundaries by adding one.
Reads return NULL when the resulting SQL index is NULL, below one, or out of range; negative indices do not count from the end.

```python
from sqlalchemy import any_, select

item_ids = orders.c.item_ids
statement = select(item_ids[1], item_ids[2:4], item_ids.concat([5])).where(
    any_(item_ids) == 3
)
```

Slice stops are inclusive, following SQLAlchemy's SQL array convention.
Omitted boundaries mean the beginning or end of the array; explicit boundaries are clipped to the array.
A reversed slice returns an empty array, and slicing a NULL array returns NULL.
Only `step=None` and `step=1` are supported.
Slice SQL can evaluate the array and boundary expressions more than once; use deterministic expressions rather than volatile functions such as `random()` in slices.
Use `AthenaArray` for open-ended slices with `zero_indexes=True`; SQLAlchemy's generic `ARRAY` comparator requires explicit bounds in that mode.
Indexing a multidimensional array retains the remaining dimensions, while slicing retains its array type.

`any_(array)` and `all_(array)`, and the legacy `array.any(value)` and `array.all(value)` methods, compile to Athena's `any_match` and `all_match` functions on Athena engine version 3, and to `ANY` and `ALL` comparisons on Athena DuckDB ({ref}`sqlalchemy-duckdb`).
SQLAlchemy 2.1 deprecates the legacy methods; use `any_()` and `all_()`.
Comparisons use SQL three-valued logic: NULL elements can produce NULL when no decisive true or false result exists.
For an empty array, ANY is false and ALL is true.
A NULL array produces NULL for both.
SQLAlchemy comparison flipping is preserved.
SQLAlchemy can rewrite negation into an element-wise comparison before dialect compilation, depending on the version and operand types.
For example, SQLAlchemy 2.0 turns `~(any_(flags) == True)` into an element-wise `!= True` comparison, and older 2.0 releases also rewrite non-boolean comparisons this way; SQLAlchemy 2.1 negates the whole match instead.
To negate the whole match, always explicitly group the comparison first: `~(any_(flags) == True).self_group()`.
Quantifiers over subqueries retain their usual SQL compilation.
A bind parameter compared with the quantifier, including each bound of `between()`, gets the element type when its type is `Boolean`, when the array is multidimensional, or when its type is the declared type of a column that is an array only on Athena (`with_variant()`).
SQLAlchemy types an untyped bind parameter written after the quantifier, such as `any_(array) == bindparam("v")`, as `Boolean`, and a boolean value, such as `bindparam("v", True)`, also has the type `Boolean`.
The values of `in_()` and the arguments of a function used with `as_comparison()` do not get the element type for having the type `Boolean`.
Other bind parameters keep their type, including the type of another value, such as `bindparam("v", 3)`, and an untyped bind parameter written before the quantifier, such as `bindparam("v") == any_(array)`, is sent without processing.
When the other operand's expression contains a subquery or a function call, including an aggregate or a window function, it is evaluated once outside the lambda and passed in with `zip_with()`, in the form `zip_with(ARRAY[<operand>], ARRAY[<array>], (o, a) -> any_match(a, v -> o = v))[1]`.
For `any_(array).between(low, high)` and `all_(array).between(low, high)`, and their NOT BETWEEN forms, when either bound contains such an expression, both bounds are evaluated once outside the lambda and passed in one ROW: `zip_with(ARRAY[ROW(<low>, <high>)], ARRAY[<array>], (o, a) -> any_match(a, v -> v BETWEEN o[1] AND o[2]))[1]`.
SQL that `text()`, `literal_column()`, or a type's `bind_expression()` renders does not move an operand by itself, and the arguments of a function used with `as_comparison()` stay inside the lambda, where Athena rejects subqueries, aggregates, and window functions.
The lambda variable of `any_match` and `all_match` is named `_pyathena_element_<n>`, and PyAthena picks a name that does not occur, ignoring case, in the names and `text()` SQL it finds in the comparison and the statement.
PyAthena does not find every name, such as the columns that `select(table)` expands to, a string ORDER BY label, a `filter()` lambda given as a bind parameter, or a schema name from `schema_translate_map`, so do not start names in the statement with `_pyathena_element`.

`func.filter(array, lambda)` compiles to Athena's `filter()` function.
A string, or a bind parameter of type `String` or without a type, as the second argument is the text of the lambda expression, which is inserted into the SQL unquoted when the statement runs, so pass only trusted text.
`literal_column()` and `text()` also give the lambda expression.

```python
from sqlalchemy import bindparam, func, select, String

statement = select(func.filter(orders.c.item_ids, "x -> x > 1"))
statement = select(func.filter(orders.c.item_ids, bindparam("predicate", type_=String)))
result = conn.execute(statement, {"predicate": "x -> x > 1"})
```

A statement with such a lambda, including a plain string, can't run with more than one parameter set (`executemany()`); use `literal_column()` or `text()` for the lambda there.

`str()` of the compiled statement shows a bind parameter lambda as `__[POSTCOMPILE_<name>]`.
Compile with the Athena dialect and `compile_kwargs={"render_postcompile": True}`, such as `statement.compile(conn, compile_kwargs={"render_postcompile": True})`, to get the lambda text in the SQL; give a lambda that is only an execution parameter its value first, as in `statement.params(predicate="x -> x > 1")`.

#### Partial ARRAY updates

Use indexed or sliced columns as UPDATE assignment keys on Iceberg tables.
PyAthena compiles each assignment into a single server-side UPDATE of the whole array.
Other columns can be assigned in the same statement.

For an existing Iceberg table named `orders` with an ARRAY column `item_ids`:

```python
from sqlalchemy import MetaData, Table

orders = Table("orders", MetaData(), autoload_with=engine)
item_ids = orders.c.item_ids
with engine.begin() as conn:
    conn.execute(orders.update().values({item_ids[2]: 10}))
    conn.execute(orders.update().values({item_ids[2:3]: [20, 30, 40]}))
```

Element assignment beyond the end extends the array and fills intervening positions with NULL.
NULL padding uses Athena's `repeat()` function and follows its size limits.
A NULL destination array is treated as empty for partial updates.
Assigning `None` to an element stores NULL.
Nested indices rebuild the corresponding inner arrays, including missing inner arrays.
The same one-based default and `zero_indexes=True` translation apply to reads and writes.

Slice assignment replaces an inclusive range with any number of elements.
An empty replacement array deletes the range; a longer or shorter replacement resizes the array.
A reversed range inserts before its start position.
A start beyond the end pads with NULL before inserting, and a stop beyond the end only removes existing elements.
Omitted boundaries mean the beginning or end.
These resize rules are PyAthena-specific and do not promise full PostgreSQL array-assignment compatibility.

Write indices and explicit slice boundaries must be non-NULL positive integers after normalization.
A slice replacement must be a non-NULL array; use `[]` to delete elements.
Decimal partial updates require a declared `Numeric` precision, including SQL-expression assignments; specify a scale to retain fractional values.
Validation can raise `CompileError` during compilation, `StatementError` during binding, or `DBAPIError` from Athena; the exception class can differ when a compiled statement is reused.
Only `step=None` and `step=1` are supported, and only the final component of a nested update path may be a slice.
PyAthena rejects multiple partial assignments to the same array column, or a partial assignment combined with a whole-column assignment to that column.
When one element or slice expression object is passed more than once to `ordered_values()`, SQLAlchemy 2.1 keeps only the last value for that expression, and the rules above apply to the assignments that remain; with SQLAlchemy 2.0, PyAthena raises `CompileError`.
Use one whole-array expression when an update needs several changes to the same array.
Partial updates can evaluate indices, boundaries, and replacement SQL expressions more than once; use deterministic expressions.

#### Querying ARRAY data

Use `select()` with `ARRAY` or `AthenaArray` columns whose element types are known, either declared explicitly or reflected from Athena, to receive typed Python collections.
For example, the `events` table above returns `numbers` as a list of integers and `labels` as nested lists of strings.
PyAthena projects these result columns as JSON in the generated SQL and converts the returned values according to the column types.
You do not need to call `json.loads()` on these results.
This preserves strings such as `"a,b"`, `"001"`, and `"null"` as strings, including within nested arrays.

#### Direct cursor and textual SQL results

Direct `cursor.execute()` calls and untyped SQLAlchemy `text()` queries use the cursor's existing conversion behavior.
The examples in this section use a standard REST `cursor` created as in [Usage](usage.md), with its default converter and no result type hints or custom converters.
Other cursor implementations have their own conversion behavior.

The standard converter already converts simple ARRAY values to Python lists:

```python
result = cursor.execute("SELECT ARRAY[1, 2, 3] AS numbers").fetchone()
numbers = result[0]  # [1, 2, 3]
```

This conversion predates the typed SQLAlchemy ARRAY support described above.
Typed SQLAlchemy ARRAY support does not change the behavior of direct cursor queries or untyped `text()` queries.

The standard ARRAY converter first tries JSON parsing, then a limited parser for Athena's native text representation.
The following examples show its behavior for strings received as ARRAY values:

| ARRAY text | Python result |
|---|---|
| `[1, 2, 3]` | `[1, 2, 3]` (`list`) |
| `[one, two]` | `["one", "two"]` (`list`) |
| `[[1, 2], [3, 4]]` | `[[1, 2], [3, 4]]` (nested `list`) |
| `[[one, two], [three]]` | `"[[one, two], [three]]"` (`str`) |
| `[a, b=1]` | `"[a, b=1]"` (`str`) |

The numeric examples are valid JSON.
The unquoted nested string array is not valid JSON, and the native parser does not support nested arrays.
In the last example, `b=1` is outside a `{...}` ROW element, so the native parser rejects it.
For these unsupported representations, the converter returns the original string rather than dropping unparsed elements.
A string result therefore does not necessarily mean the stored ARRAY is invalid.
Calling `json.loads()` on that native text will not resolve these cases because it is not JSON.

A list result alone does not guarantee that the original elements were preserved.
For example, the native text `[a,b, null]` becomes `["a", "b", None]`, which would be incorrect for an original array of two strings, `["a,b", "null"]`.
The native representation does not distinguish commas within strings from element separators, or the string `"null"` from a NULL element.
Use typed SQLAlchemy SELECT expressions for string elements or nested arrays, or explicitly request JSON when writing SQL directly, as shown below.

#### Requesting JSON in direct SQL

Use `CAST(... AS JSON)` to have Athena return JSON instead of its native ARRAY text representation.
With the standard REST cursor and default converter, JSON results are already decoded into Python values:

```python
result = cursor.execute(
    "SELECT CAST(ARRAY[ARRAY['one', 'two'], ARRAY['three']] AS JSON) AS labels"
).fetchone()
labels = result[0]  # [["one", "two"], ["three"]]
```

The same applies to an untyped SQLAlchemy `text()` query using `awsathena+rest` with the default converter.
No additional `json.loads()` call is needed in these examples.
This path returns JSON-derived Python values; use typed SQLAlchemy ARRAY columns when you need conversion according to declared element types such as `Numeric` or `Date`.

#### Type definitions

AthenaArray supports various item types:

```python
from pyathena.sqlalchemy.types import AthenaArray, AthenaStruct, AthenaMap

# Simple arrays
AthenaArray(String)      # ARRAY<STRING>
AthenaArray(Integer)     # ARRAY<INT>

# Arrays of complex types
AthenaArray(AthenaStruct(...))  # ARRAY<STRUCT<...>>
AthenaArray(AthenaMap(...))     # ARRAY<MAP<...>>

# Nested arrays
AthenaArray(AthenaArray(Integer))  # ARRAY<ARRAY<INT>>
```

#### Best practices

1. Declare the ARRAY element type and use typed SQLAlchemy SELECT expressions to preserve nested values and scalar types.
2. For direct cursor or untyped `text()` queries, request `CAST(... AS JSON)` to preserve string elements and nested arrays.
3. Handle SQL NULL and empty arrays before accessing an element:

   ```python
   # A result from a typed ARRAY SELECT or the JSON query above
   first_label = labels[0] if labels else None
   ```

### JSON type support

PyAthena provides support for Amazon Athena's JSON data type, enabling you to work with JSON data in your SQLAlchemy applications. The JSON type is primarily used with Data Manipulation Language (DML) operations in Athena.

#### Basic usage

```python
from sqlalchemy import Column, Integer, Table, MetaData
from sqlalchemy.types import JSON

# Define a table with JSON column
events = Table('events', metadata,
    Column('id', Integer),
    Column('metadata', JSON),
    Column('config', JSON)
)
```

#### Querying JSON data

PyAthena's default converters decode results of Athena's `json` type, and the `JSON` type returns those values unchanged.
A JSON object becomes a `dict`, an array a `list`, and a string scalar a `str`.
If the cursor returns the text of a `json` result instead, for example through a custom converter that does not decode it, the `JSON` type returns that text unchanged.

```python
from sqlalchemy import select, literal_column
from sqlalchemy.sql import type_coerce
from sqlalchemy.types import JSON

result = connection.execute(
    select(
        type_coerce(
            literal_column('json_parse(\'{"name": "test", "items": [1, 2, 3]}\')'),
            JSON
        ).label("json_col")
    )
).fetchone()

print(result.json_col)  # {'items': [1, 2, 3], 'name': 'test'}
print(type(result.json_col))  # <class 'dict'>
```

`json_parse()` parses text into a JSON value, while `CAST('...' AS JSON)` returns the text as a JSON string scalar:

```python
result = connection.execute(
    select(
        type_coerce(literal_column("json_parse('[1, 2, 3]')"), JSON).label("parsed"),
        type_coerce(literal_column("CAST('[1, 2, 3]' AS JSON)"), JSON).label("cast"),
    )
).fetchone()

print(result.parsed)  # [1, 2, 3]
print(result.cast)  # '[1, 2, 3]'
```

The `JSON` type decodes JSON text in columns of other types, such as a `varchar` column, with `json.loads()` or the dialect's `json_deserializer`:

```python
result = connection.execute(
    select(type_coerce(literal_column("'{\"a\": 1}'"), JSON).label("json_col"))
).fetchone()

print(result.json_col)  # {'a': 1}
```

#### Important limitations

- **DML only** - JSON type is supported for SELECT queries but not in CREATE TABLE statements; compiling `CREATE TABLE` with a `JSON` column raises `CompileError`

#### Best practices

1. **Use with SELECT queries** - JSON type works best for querying existing data
2. **Handle nested structures** - Objects with nested arrays and objects are fully supported
3. **Explicit type coercion** - Use `type_coerce()` when working with literal JSON values
