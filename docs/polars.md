(polars)=

# Polars

(polars-cursor)=

## PolarsCursor

PolarsCursor directly handles the CSV file of the query execution result output to S3.
This cursor downloads the CSV file after executing the query and loads it into a [`polars.DataFrame` object](https://docs.pola.rs/api/python/stable/reference/dataframe/index.html).
Performance is better than fetching data with Cursor.

PolarsCursor uses [Polars](https://pola.rs/) native reading capabilities (`pl.read_csv`, `pl.read_parquet`) and
does not require PyArrow as a dependency; for UNLOAD results with timestamps read with Polars 1.x, see {ref}`polars-unload-options`.
CSV results read without the chunksize option, and UNLOAD results read with it when PyArrow is
installed and `execute()` is given no Polars read options, use PyAthena's own S3FileSystem (fsspec compatible), and other reads use
Polars' native S3 access, so s3fs is also not required.

Options passed to `execute()`, other than PolarsCursor's own options such as `chunksize`, are passed to the Polars read function.
A query whose rows are read from `GetQueryResultStream` raises `ProgrammingError` with any of them ({ref}`result-fetchers-stream-settings`).
`schema=None` is the same as no `schema`.
Column types for a CSV result are given as `schema_overrides`, which replaces PyAthena's column types.
Polars' deprecated alias `dtypes` is not supported: a CSV result read with it fails with an error.
`pl.read_csv()` reads the CSV result with PyArrow when `use_pyarrow=True` is given with `schema_overrides=None`, which replaces PyAthena's column types, and Polars' other conditions for it hold.
With Polars versions before 2.2.0, that read raises an error or returns wrong values when a quoted value containing a newline crosses one of PyArrow's read blocks.
The default Polars CSV reader reads such values.

You can use the PolarsCursor by specifying the `cursor_class`
with the connect method or connection object.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()
```

```python
from pyathena.connection import Connection
from pyathena.polars.cursor import PolarsCursor

cursor = Connection(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                    region_name="us-west-2",
                    cursor_class=PolarsCursor).cursor()
```

It can also be used by specifying the cursor class when calling the connection object's cursor method.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2").cursor(PolarsCursor)
```

```python
from pyathena.connection import Connection
from pyathena.polars.cursor import PolarsCursor

cursor = Connection(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                    region_name="us-west-2").cursor(PolarsCursor)
```

The as_polars method returns a [`polars.DataFrame` object](https://docs.pola.rs/api/python/stable/reference/dataframe/index.html).

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()

df = cursor.execute("SELECT * FROM many_rows").as_polars()
print(df.describe())
print(df.head())
print(df.height)  # Number of rows
print(df.width)   # Number of columns
print(df.columns) # Column names
```

Support fetch and iterate query results.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()

cursor.execute("SELECT * FROM many_rows")
print(cursor.fetchone())
print(cursor.fetchmany())
print(cursor.fetchall())
```

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()

cursor.execute("SELECT * FROM many_rows")
for row in cursor:
    print(row)
```

Execution information of the query can also be retrieved.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()

cursor.execute("SELECT * FROM many_rows")
print(cursor.state)
print(cursor.state_change_reason)
print(cursor.completion_date_time)
print(cursor.submission_date_time)
print(cursor.data_scanned_in_bytes)
print(cursor.engine_execution_time_in_millis)
print(cursor.query_queue_time_in_millis)
print(cursor.total_execution_time_in_millis)
print(cursor.query_planning_time_in_millis)
print(cursor.service_processing_time_in_millis)
print(cursor.output_location)
```

### Arrow Interoperability

PolarsCursor can convert results to Apache Arrow format if PyArrow is installed.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor()

# Convert to Arrow Table (requires pyarrow)
table = cursor.execute("SELECT * FROM many_rows").as_arrow()
print(table.num_rows)
print(table.num_columns)
print(table.schema)
```

If you want to customize the `polars.DataFrame` dtypes, create a converter class like this:

```python
import polars as pl
from pyathena.converter import Converter

class CustomPolarsTypeConverter(Converter):

    def __init__(self):
        super().__init__(
            mappings=None,
            types={
                "boolean": pl.Boolean,
                "tinyint": pl.Int8,
                "smallint": pl.Int16,
                "integer": pl.Int32,
                "bigint": pl.Int64,
                "float": pl.Float32,
                "real": pl.Float64,
                "double": pl.Float64,
                "decimal": pl.String,
                "char": pl.String,
                "varchar": pl.String,
                "string": pl.String,
                "timestamp": pl.Datetime,
                "date": pl.Date,
                "time": pl.Time,
                "varbinary": pl.String,
                "array": pl.String,
                "map": pl.String,
                "row": pl.String,
                "json": pl.String,
            }
        )

    def convert(self, type_, value):
        # Not used in PolarsCursor.
        pass
```

Then you simply specify an instance of this class in the converter argument when creating a connection or cursor.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2").cursor(PolarsCursor, converter=CustomPolarsTypeConverter())
```

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 converter=CustomPolarsTypeConverter()).cursor(PolarsCursor)
```

If the unload option is enabled, the Parquet file itself has a schema, so the conversion is done to the dtypes according to that schema,
and the `types` setting of the Converter class is not used.

(polars-unload-options)=

### Unload Options

PolarsCursor supports the unload option, as does {ref}`arrow-cursor`.
Athena DuckDB has no `UNLOAD`, so the option raises `NotSupportedError` there ({ref}`duckdb-limitations`).

See {ref}`arrow-unload-options` for more information.

Timestamps of UNLOAD results are read at microseconds, as `Datetime("us")`.
Polars 2.0 and later read them with Polars.
Polars 1.x reads them at nanoseconds ([`pola-rs/polars#29184`](https://github.com/pola-rs/polars/issues/29184)), which gives wrong values outside 1677-09-21 to 2262-04-11; they are cast to microseconds, and a warning is logged.
The exception is a read with the chunksize option, with PyArrow installed and without Polars read options given to `execute()`: the chunks are read with PyArrow at microseconds, without the cast or the warning.
A `schema` given to `execute()` is passed to Polars as given, and the timestamps that it reads are not converted.
With such a schema, Polars 2.0.0 reads the timestamps in a `Map` dtype at nanoseconds whatever its time unit ([`pola-rs/polars#30031`](https://github.com/pola-rs/polars/issues/30031)), and those in a map read as a `List` of `Struct`s of its key and value at the schema's time unit.

The unload option can be enabled by specifying it in the `cursor_kwargs` argument of the connect method or as an argument to the cursor method.
An argument to the cursor method takes precedence over the same key in `cursor_kwargs`.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor,
                 cursor_kwargs={
                     "unload": True
                 }).cursor()
```

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(unload=True)
```

SQLAlchemy allows this option to be specified in the connection string.

```text
awsathena+polars://:@athena.{region_name}.amazonaws.com:443/{schema_name}?s3_staging_dir={s3_staging_dir}&unload=true...
```

NOTE: PolarsCursor handles the CSV file on memory. Pay attention to the memory capacity.

### Chunksize Options

PolarsCursor supports memory-efficient chunked processing of large query results
using Polars' native lazy evaluation APIs. This allows processing datasets that
are too large to fit in memory.

The chunksize option can be enabled by specifying an integer value in the `cursor_kwargs`
argument of the connect method or as an argument to the cursor method.
An argument to the cursor method takes precedence over the same key in `cursor_kwargs`.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor,
                 cursor_kwargs={
                     "chunksize": 50_000
                 }).cursor()
```

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=50_000)
```

When the chunksize option is enabled, data is loaded lazily in chunks. This applies
to all data access methods:

**Standard DB-API fetch methods** - `fetchone()` and `fetchmany()` load data
chunk by chunk as needed, keeping memory usage bounded:

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=50_000)

cursor.execute("SELECT * FROM large_table")
# Data is loaded in 50,000 row chunks as you iterate
for row in cursor:
    process_row(row)
```

**iter_chunks() method** - Use this when you want to process data as Polars DataFrames
in chunks, which is more efficient for batch processing:

```python
import polars as pl
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=50_000)

cursor.execute("SELECT * FROM large_table")
for chunk in cursor.iter_chunks():
    # Process each chunk - chunk is a polars.DataFrame
    processed = chunk.group_by('category').agg(pl.sum('value'))
    print(f"Processed chunk with {chunk.height} rows")
```

For CSV results, this method uses Polars' `scan_csv()` with `collect_batches()`,
which reads the result from S3 without writing it to local storage.
Memory usage depends on the size of each chunk and on how far Polars reads ahead, which `chunksize` does not limit.
Polars limits the read-ahead by the number of CPU cores, so memory usage does not grow with the result size.
If reading a chunk fails, iteration raises `OperationalError` instead of ending early.

The chunked iteration also works with the unload option.
With PyArrow installed, the Parquet files of the result are read one at a time through PyAthena's S3 filesystem,
and each chunk is converted from PyArrow, so memory usage depends on the size of each chunk and of the row group being read, not on the size of the result.
With read options given to `execute()`, or without PyArrow, Polars' `scan_parquet()` reads the files with those options;
it decodes whole row groups and reads ahead, so `chunksize` does not limit memory usage:

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=100_000, unload=True)

cursor.execute("SELECT * FROM huge_table")
for chunk in cursor.iter_chunks():
    # Process Parquet data in chunks
    process_chunk(chunk)
```

With the chunksize option, the `as_polars` method still returns a single `polars.DataFrame`.
When the result is read in chunks, it concatenates the chunks that remain in the iterator that `iter_chunks()`, the fetch methods, `as_arrow()`, and `as_polars()` share, so calling it first on a result read in chunks loads the whole result into memory:

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=50_000)
df = cursor.execute("SELECT * FROM many_rows").as_polars()  # All chunks in a single DataFrame
```

Apart from returning an empty DataFrame when there are no chunks, this is equivalent to using
[`polars.concat`](https://docs.pola.rs/api/python/stable/reference/api/polars.concat.html) on the chunks from `iter_chunks()`:

```python
import polars as pl
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(chunksize=50_000)
cursor.execute("SELECT * FROM many_rows")
df = pl.concat(list(cursor.iter_chunks()))
```

(polars-s3-read-options)=

### S3 read options

The `block_size` and `cache_type` options set the default block size and {ref}`fsspec cache type <filesystem-read-caching>` of PyAthena's S3 filesystem, such as `"none"`, `"bytes"`, `"readahead"`, `"blockcache"`, or `"background"`.
They can be given to the cursor, in `cursor_kwargs`, or to `execute()` for one query.

```python
from pyathena import connect
from pyathena.polars.cursor import PolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=PolarsCursor).cursor(block_size=16 * 2**20,
                                                   cache_type="readahead")
df = cursor.execute("SELECT * FROM many_rows").as_polars()
```

They apply to the reads through PyAthena's filesystem: CSV results read without the chunksize option, which use `"bytes"` and 5 MiB blocks by default, and the Parquet files of UNLOAD results read with the chunksize option when PyArrow is installed and `execute()` is given no Polars read options.
Of the latter, a file of up to 32 MiB is read at once, and a larger one is read with the given `cache_type`, or without it with the `"none"` cache, which requests only the ranges that PyArrow reads.
With `storage_options` given to `execute()`, the given options replace PyAthena's S3 settings, and `block_size` and `cache_type` do not apply.
For a CSV result read without the chunksize option, the options are passed to `fsspec.open()`, which uses the filesystem registered for the `s3` protocol, PyAthena's S3FileSystem unless another one is registered (see {ref}`filesystem-fsspec-registration`); for the other reads, they are passed to the Polars read function, which uses its native S3 access by default and fsspec with `use_pyarrow=True`.

Polars' native S3 access does not use the connection's `verify`, `use_ssl`, or `s3_config`; it reads endpoint environment variables such as `AWS_ENDPOINT_URL_S3` and a profile's `endpoint_url` itself, but not botocore's `services` sections.
For the reads that use it, pass Polars' storage options, such as `aws_endpoint_url`, `allow_http`, `proxy_url`, or `allow_invalid_certificates`, and the region and credentials, which they replace; Polars has no option for a CA bundle.
The options apply to every result file read of the query, so a CSV result read without the chunksize option, which takes fsspec options instead, no longer uses the connection's S3 settings.
The HeadObject request for a CSV result file's size and the GetObject request for an UNLOAD data manifest use the connection's S3 client.

(async-polars-cursor)=

## AsyncPolarsCursor

AsyncPolarsCursor is an AsyncCursor that can handle [`polars.DataFrame` object](https://docs.pola.rs/api/python/stable/reference/dataframe/index.html).
This cursor directly handles the CSV of query results output to S3 in the same way as PolarsCursor.

You can use the AsyncPolarsCursor by specifying the `cursor_class`
with the connect method or connection object.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()
```

```python
from pyathena.connection import Connection
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = Connection(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                    region_name="us-west-2",
                    cursor_class=AsyncPolarsCursor).cursor()
```

It can also be used by specifying the cursor class when calling the connection object's cursor method.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2").cursor(AsyncPolarsCursor)
```

```python
from pyathena.connection import Connection
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = Connection(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                    region_name="us-west-2").cursor(AsyncPolarsCursor)
```

The default number of workers is 5 or cpu number * 5.
If you want to change the number of workers you can specify like the following.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor(max_workers=10)
```

The execute method of the AsyncPolarsCursor returns the tuple of the query ID and the [future object](https://docs.python.org/3/library/concurrent.futures.html#future-objects).

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()

query_id, future = cursor.execute("SELECT * FROM many_rows")
```

The return value of the [future object](https://docs.python.org/3/library/concurrent.futures.html#future-objects) is an `AthenaPolarsResultSet` object.
This object has an interface similar to `AthenaResultSet`.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()

query_id, future = cursor.execute("SELECT * FROM many_rows")
result_set = future.result()
print(result_set.state)
print(result_set.state_change_reason)
print(result_set.completion_date_time)
print(result_set.submission_date_time)
print(result_set.data_scanned_in_bytes)
print(result_set.engine_execution_time_in_millis)
print(result_set.query_queue_time_in_millis)
print(result_set.total_execution_time_in_millis)
print(result_set.query_planning_time_in_millis)
print(result_set.service_processing_time_in_millis)
print(result_set.output_location)
print(result_set.description)
for row in result_set:
    print(row)
```

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()

query_id, future = cursor.execute("SELECT * FROM many_rows")
result_set = future.result()
print(result_set.fetchall())
```

This object also has an as_polars method that returns a [`polars.DataFrame` object](https://docs.pola.rs/api/python/stable/reference/dataframe/index.html) similar to the PolarsCursor.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()

query_id, future = cursor.execute("SELECT * FROM many_rows")
result_set = future.result()
df = result_set.as_polars()
print(df.describe())
print(df.head())
```

As with AsyncCursor, you need a query ID to cancel a query.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor()

query_id, future = cursor.execute("SELECT * FROM many_rows")
cursor.cancel(query_id)
```

As with PolarsCursor, the unload option is also available.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor,
                 cursor_kwargs={
                     "unload": True
                 }).cursor()
```

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor(unload=True)
```

As with PolarsCursor, the chunksize option is also available for memory-efficient processing.
When chunksize is specified, data is loaded lazily in chunks for both standard fetch methods
and `iter_chunks()`.

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor(chunksize=50_000)

query_id, future = cursor.execute("SELECT * FROM large_table")
result_set = future.result()

# Standard iteration - data loaded in chunks
for row in result_set:
    process_row(row)
```

```python
from pyathena import connect
from pyathena.polars.async_cursor import AsyncPolarsCursor

cursor = connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                 region_name="us-west-2",
                 cursor_class=AsyncPolarsCursor).cursor(chunksize=50_000)

query_id, future = cursor.execute("SELECT * FROM large_table")
result_set = future.result()

# Process as DataFrame chunks
for chunk in result_set.iter_chunks():
    process_chunk(chunk)
```

(aio-polars-cursor)=

## AioPolarsCursor

AioPolarsCursor is a native asyncio cursor that returns results as Polars DataFrames.
Unlike AsyncPolarsCursor which uses `concurrent.futures`, this cursor runs
both result set creation and fetch operations in threads,
keeping the event loop free.

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor)
    await cursor.execute("SELECT * FROM many_rows")
    df = await cursor.as_polars()
    print(df.describe())
    print(df.head())
```

`as_polars()` and `as_arrow()` are coroutines that read the result in a thread.
`iter_chunks()` returns an async iterator of the chunks of `PolarsCursor.iter_chunks()`, read in threads:

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor, chunksize=50_000)
    await cursor.execute("SELECT * FROM many_rows")
    async for df in cursor.iter_chunks():
        print(df.describe())
```

Support fetch and iterate query results:

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor)
    await cursor.execute("SELECT * FROM many_rows")
    print(await cursor.fetchone())
    print(await cursor.fetchmany())
    print(await cursor.fetchall())
```

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor)
    await cursor.execute("SELECT * FROM many_rows")
    async for row in cursor:
        print(row)
```

The `as_arrow()` method returns the result as an Apache Arrow Table:

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor)
    await cursor.execute("SELECT * FROM many_rows")
    table = await cursor.as_arrow()
```

The unload option is also available:

```python
from pyathena import aio_connect
from pyathena.aio.polars.cursor import AioPolarsCursor

async with await aio_connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                          region_name="us-west-2") as conn:
    cursor = conn.cursor(AioPolarsCursor, unload=True)
    await cursor.execute("SELECT * FROM many_rows")
    df = await cursor.as_polars()
```
