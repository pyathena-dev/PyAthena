<!--
Copyright 2017 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

(spark)=

# Spark

(spark-engine-v3-end-of-life)=

## End of life of PySpark engine version 3

`SparkCursor`, `AsyncSparkCursor` and `AioSparkCursor` work only with workgroups that use PySpark engine version 3, which reaches end of life on April 1, 2027.
After that date, these workgroups can no longer run sessions or calculations, and new ones cannot be created.

The cursors do not work with Apache Spark version 3.5 workgroups, which do not support the Athena Calculation APIs.
A calculation started in such a workgroup can fail with the message `Not authorized to make this request.`, which does not name the engine version.
Use {ref}`SparkConnectSession <spark-connect-session>` with Apache Spark version 3.5 workgroups.

The cursors are deprecated: creating one issues a `DeprecationWarning`, and PyAthena 6.0.0 removes them.
{ref}`spark-cursor-migration` describes how to replace them.

To move your workgroups and code to Apache Spark version 3.5, see [Migrating to Amazon Athena Apache Spark version 3.5](https://docs.aws.amazon.com/athena/latest/ug/notebooks-spark-migration-v3-to-v35.html) in the Athena documentation.

(spark-connect-session)=

## SparkConnectSession

SparkConnectSession runs Spark code in an Athena workgroup that uses Apache Spark version 3.5.
It starts an Athena session and connects a PySpark `SparkSession` to it over [Spark Connect](https://docs.aws.amazon.com/athena/latest/ug/notebooks-spark-connect.html).
It is not a cursor and does not follow the [DB API 2.0 (PEP 249)](https://www.python.org/dev/peps/pep-0249/).

Install the `spark` extra, which includes PySpark 3.5:

```bash
pip install PyAthena[Spark]
```

```python
from pyathena import connect
from pyathena.spark.session import SparkConnectSession

conn = connect(region_name="us-west-2",
               work_group="YOUR_SPARK_35_WORKGROUP")
with SparkConnectSession(conn) as session:
    spark = session.spark
    spark.sql("SELECT * FROM your_database.your_table LIMIT 10").show()
    df = spark.range(10).toPandas()
```

The code runs in your Python process, and PySpark sends its DataFrame and SQL operations to Athena.
Spark Connect has no `SparkContext`, RDDs, broadcast variables, or access to the JVM.
Python UDFs run on the server with Python 3.11, and PySpark rejects them from another minor version of Python.

### Sessions

Creating a SparkConnectSession starts a new Athena session and waits until it is ready.
The `close` method, which the `with` block calls, disconnects and terminates that session.
If the creation fails or a `KeyboardInterrupt` interrupts it, the session that it started is terminated on a best-effort basis before the error propagates.
If terminating the session fails, the `close` method raises `OperationalError`, and calling it again retries the termination.

To use an existing session, specify its ID with `session_id`.
The `close` method disconnects from such a session and leaves it running.

```python
with SparkConnectSession(conn, session_id="YOUR_SESSION_ID") as session:
    ...
```

Each SparkConnectSession has its own PySpark session, also when several of them use one Athena session.

SparkConnectSession renews the authentication token of the connection when it sends a request and the token is about to expire or has expired, also during an operation that runs longer than the token is valid.

(spark-connect-engine-configuration)=

### Engine configuration

The `engine_configuration` argument is the [EngineConfiguration](https://docs.aws.amazon.com/athena/latest/APIReference/API_EngineConfiguration.html) of the `StartSession` API and is sent unchanged.
Apache Spark version 3.5 takes Spark properties in `Classifications`, and does not accept the DPU sizes and `SparkProperties` that the cursors use.

The number of executors, and with it the cost of a session, is limited by `spark.dynamicAllocation.maxExecutors`, whose default is 59:

```python
with SparkConnectSession(conn,
                         session_idle_timeout_minutes=10,
                         engine_configuration={
                             "Classifications": [
                                 {
                                     "Name": "spark-defaults",
                                     "Properties": {
                                         "spark.dynamicAllocation.maxExecutors": "4",
                                     },
                                 },
                             ],
                         }) as session:
    ...
```

### Limitations

- Creating a SparkConnectSession sets the `SPARK_CONNECT_MODE_ENABLED` environment variable, as PySpark does for remote sessions. PySpark then does not create a `SparkContext` in the same process.
- There is no asynchronous variant, because the Spark Connect client of PySpark is synchronous.

(spark-cursor-migration)=

### Migrating from the Spark cursors

A Spark cursor sends a block of code as a string, which runs on the driver in Athena, and reads the text that it prints.
With SparkConnectSession, the code is part of your program:

```python
# Before
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=SparkCursor)
with conn.cursor() as cursor:
    cursor.execute("""spark.sql("SELECT * FROM your_database.your_table").show()""")
    print(cursor.get_std_out())
```

```python
# After
from pyathena import connect
from pyathena.spark.session import SparkConnectSession

conn = connect(work_group="YOUR_SPARK_35_WORKGROUP")
with SparkConnectSession(conn) as session:
    session.spark.sql("SELECT * FROM your_database.your_table").show()
```

1. Create a workgroup with Apache Spark version 3.5, and allow your IAM identity the `athena:GetSessionEndpoint` action in it.
2. Install the `spark` extra.
3. Move the code from the strings into your program, and use `session.spark` in place of `spark`. Code outside DataFrame and SQL operations, such as `print()` or `open()`, now runs on your machine.
4. Replace code that uses `SparkContext` or RDDs, which Spark Connect does not have.

The arguments and methods of the cursors correspond to these of SparkConnectSession:

| Spark cursor | SparkConnectSession |
|--------------|---------------------|
| `session_id`, `description`, `session_idle_timeout_minutes` | The same arguments |
| `engine_configuration` | The same argument with other contents; see {ref}`spark-connect-engine-configuration` |
| `notebook_version` | None |
| `terminate_session_on_close` | None; `close()` terminates only a session that it started |
| `execute()` | PySpark operations on `session.spark` |
| `get_std_out()` and `get_std_error()` | None; `show()` and `print()` in your code write to the output of your program, and PySpark raises errors as exceptions |
| `execute()` of AsyncSparkCursor and AioSparkCursor | None; run the code that uses SparkConnectSession in a thread, for example with `asyncio.to_thread()` |

(spark-cursor)=

## SparkCursor

```{deprecated} 5.2.0
Use {ref}`SparkConnectSession <spark-cursor-migration>` instead.
```

SparkCursor can run Spark applications in Athena.
This cursor does not follow the [DB API 2.0 (PEP 249)](https://www.python.org/dev/peps/pep-0249/). It does not support result set iteration.

To use this cursor, you must [create a Spark enabled workgroup in Athena](https://docs.aws.amazon.com/athena/latest/ug/notebooks-spark-getting-started.html) with PySpark engine version 3 and use that workgroup.

You can use the SparkCursor by specifying the `cursor_class`
with the connect method or connection object.

```python
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

with connect(region_name="us-west-2",
             work_group="YOUR_SPARK_WORKGROUP",
             cursor_class=SparkCursor).cursor() as cursor:
    ...
```

```python
from pyathena.connection import Connection
from pyathena.spark.cursor import SparkCursor

with Connection(region_name="us-west-2",
                work_group="YOUR_SPARK_WORKGROUP",
                cursor_class=SparkCursor).cursor() as cursor:
    ...
```

It can also be used by specifying the cursor class when calling the connection object's cursor method.

```python
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

with connect(region_name="us-west-2",
             work_group="YOUR_SPARK_WORKGROUP").cursor(SparkCursor) as cursor:
    ...
```

```python
from pyathena.connection import Connection
from pyathena.spark.cursor import SparkCursor

with Connection(region_name="us-west-2",
                work_group="YOUR_SPARK_WORKGROUP").cursor(SparkCursor) as cursor:
    ...
```

This cursor allows you to send PySpark code blocks and use Spark DataFrame and SQL.

### Breaking changes in PyAthena 4.0

`SparkCursor.execute()`, `AsyncSparkCursor.execute()`, and `AioSparkCursor.execute()` raise
`NotSupportedError` when `parameters` is not `None`, including an empty dictionary or list.
Earlier versions silently ignored these parameters and executed the code block without them.
Omit `parameters` or pass `None` when executing Spark code.

These methods no longer accept `work_group`; passing it raises `TypeError`, even if its value is `None`.
Earlier versions silently ignored this argument.
Set the Spark workgroup when creating the connection or cursor instead.
The calculation runs in the Spark session selected by the cursor's `session_id` or the execution's `session_id` override.

(spark-session-lifecycle)=

### Session lifecycle

When a Spark cursor is created, it starts a new session and waits until the session is idle.
If `session_id` is specified, the cursor uses that existing session instead, after waiting until it is idle.
If starting the session or waiting for it fails, or a `KeyboardInterrupt` interrupts it, the cursor terminates the session it started on a best-effort basis before the error propagates, regardless of `kill_on_interrupt`.
If that termination fails too, the original error propagates, and the session can keep running until its idle timeout.
A second `KeyboardInterrupt` while the cursor waits for the start request to finish propagates at once and leaves the session running until its idle timeout.

The session idle timeout minutes can be specified with the `session_idle_timeout_minutes` argument when creating
the cursor and the engine DPU and Spark properties can also be specified with the `engine_configuration` argument.
These arguments apply only to a session started by the cursor.

```python
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP",
               cursor_class=SparkCursor)
with conn.cursor(session_idle_timeout_minutes=60,
                 engine_configuration={
                     "CoordinatorDpuSize": 1,
                     "MaxConcurrentDpus": 20,
                     "DefaultExecutorDpuSize": 1,
                     "AdditionalConfigs": {"string": "string"},
                     "SparkProperties": {"string": "string"},
                 }) as cursor:
    cursor.execute("...")
    ...
```

The close method of the cursor terminates the session that the cursor started.
A session specified with `session_id` is not terminated.
The `terminate_session_on_close` argument changes which sessions the close method terminates:

| `terminate_session_on_close` | Session started by the cursor | Session specified with `session_id` |
|------------------------------|-------------------------------|-------------------------------------|
| `None` (default)             | Terminated                    | Not terminated                      |
| `True`                       | Terminated                    | Terminated                          |
| `False`                      | Not terminated                | Not terminated                      |

Once the close method has terminated the session, calling it again does not terminate the session again.
If termination fails, the close method raises `OperationalError`, and calling it again retries the termination.
After the close method is called, the other methods of the cursor raise `ProgrammingError`, even if termination failed.

The following example keeps the session started by the first cursor, runs another calculation on it with a second cursor,
and terminates it when the second cursor is closed:

```python
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP",
               cursor_class=SparkCursor)
with conn.cursor(terminate_session_on_close=False) as cursor:
    cursor.execute("...")
    session_id = cursor.session_id

with conn.cursor(session_id=session_id, terminate_session_on_close=True) as cursor:
    cursor.execute("...")
```

Closing the connection does not close its cursors or terminate their sessions.
This applies to `Connection` and `AioConnection`, including their context managers.
Close each Spark cursor, for example with the context manager of the cursor.
A session that is left running is terminated by Athena after its idle timeout.

### Spark DataFrames

The Spark DataFrames code in the sample notebook that can be enabled
when creating a workgroup can be executed as follows:

```python
import textwrap
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=SparkCursor)
with conn.cursor() as cursor:
    cursor.execute(
        textwrap.dedent(
            """
            file_name = "s3://athena-examples-us-east-1/notebooks/yellow_tripdata_2016-01.parquet"

            taxi_df = (spark.read.format("parquet")
                 .option("header", "true")
                 .option("inferSchema", "true")
                 .load(file_name))
            """
        )
    )

    cursor.execute(
        textwrap.dedent(
            """
            taxi1_df=taxi_df.groupBy("VendorID", "passenger_count").count()
            taxi1_df.show()
            """
        )
    )
    print(cursor.get_std_out())

    cursor.execute(
        textwrap.dedent(
            """
            taxi1_df.coalesce(1).write.mode('overwrite').csv("s3://YOUR_S3_BUCKET/select_taxi")
            print("Write to s3 " + "complete")
            """
        )
    )
    print(cursor.get_std_out())
```

The standard output and standard error of a spark application can be retrieved
with the `get_std_out()` and `get_std_error()` methods in the cursor class.
They raise `OperationalError` if reading the file from S3 fails.

### Spark SQL

The Spark SQL code in the sample notebook can be executed as follows:

```python
import textwrap
from pyathena import connect
from pyathena.spark.cursor import SparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=SparkCursor)
with conn.cursor() as cursor:
    cursor.execute(
        textwrap.dedent(
            """
            file_name = "s3://athena-examples-us-east-1/notebooks/yellow_tripdata_2016-01.parquet"

            taxi_df = (spark.read.format("parquet")
                 .option("header", "true")
                 .option("inferSchema", "true")
                 .load(file_name))
            taxi_df.createOrReplaceTempView("taxis")

            sqlDF = spark.sql("SELECT DOLocationID, sum(total_amount) as sum_total_amount FROM taxis where DOLocationID < 25 GRoup by DOLocationID ORDER BY DOLocationID")
            sqlDF.show(50)
            """
        )
    )
    print(cursor.get_std_out())

    cursor.execute(
        textwrap.dedent(
            """
            spark.sql("create database if not exists spark_demo_database")
            spark.sql("show databases").show()
            """
        )
    )
    print(cursor.get_std_out())

    cursor.execute(
        textwrap.dedent(
            """
            spark.sql("use spark_demo_database")
            taxi1_df=taxi_df.groupBy("VendorID", "passenger_count").count()
            taxi1_df.write.mode("overwrite").format("parquet").option("path","s3://YOUR_S3_BUCKET/select_taxi").saveAsTable("select_taxi_table")
            print("Create new table" + " complete")
            """
        )
    )
    print(cursor.get_std_out())

    cursor.execute(
        textwrap.dedent(
            """
            spark.sql("show tables").show()
            """
        )
    )
    print(cursor.get_std_out())

    cursor.execute(
        textwrap.dedent(
            """
            spark.sql("select * from select_taxi_table").show()
            """
        )
    )
    print(cursor.get_std_out())
```

(spark-cancellation)=

### Cancellation

The `cancel()` method sends a [StopCalculationExecution](https://docs.aws.amazon.com/athena/latest/APIReference/API_StopCalculationExecution.html)
request for the calculation. It does not terminate the session.
Athena cancels the calculation on a best-effort basis:

- A running Spark job, such as a DataFrame action, usually stops within seconds.
  The calculation then ends in the `CANCELED` state, and the session remains usable for later calculations.
- A request sent right after the calculation starts can occasionally have no effect.
  The calculation then runs as if it had not been canceled.
- Python code that runs on the driver without a Spark job, such as `time.sleep()`, runs to completion.
  The calculation ends in the `COMPLETED` state, and the session rejects new calculations until then.
- Canceling a calculation that has already finished does not raise an error or change its state.

The `execute()` method raises `OperationalError` when the calculation ends in the `CANCELED` state.

As `pyathena.threadsafety = 2` declares, calling `cancel()` from another thread while `execute()` runs on the same cursor is not supported.
A long calculation can be stopped in the following ways:

- A `KeyboardInterrupt` while `execute()` runs, with `kill_on_interrupt` enabled, as described below.
- {ref}`async-spark-cursor`, whose `execute()` returns the calculation ID with a future, and whose `cancel()` takes that ID.
- {ref}`aio-spark-cursor` with `asyncio.wait_for()`, whose timeout cancels the calculation.

With `kill_on_interrupt` enabled, which is the default, a `KeyboardInterrupt` while `execute()` waits for the calculation
requests cancellation, waits until the calculation reaches a terminal state, and then propagates.
The `state` property returns that terminal state.
If the cancellation request or that wait fails, the `KeyboardInterrupt` propagates with the error as its cause,
and the `state` property returns `None`.

A `KeyboardInterrupt` while `execute()` is still starting the calculation first waits for the
[StartCalculationExecution](https://docs.aws.amazon.com/athena/latest/APIReference/API_StartCalculationExecution.html)
request to finish, and then cancels the calculation it started in the same way.
The `calculation_id` property returns that calculation's ID.
If `execute()` has not begun the request when the interrupt is handled, the request is never sent and `calculation_id` is `None`.
A second `KeyboardInterrupt` during this wait propagates at once without cancelling the calculation.
A cancellation request sent right after a calculation starts can occasionally have no effect, so the calculation can still end in the `COMPLETED` state.

Unless `client_request_token` is passed to `execute()`, the cursor sends a generated `ClientRequestToken` with each calculation.
A retried start request then returns the calculation that an earlier attempt started instead of starting another one.
A token passed to `execute()` must be unique for each calculation:
Athena returns the earlier calculation for a reused token, even when the code differs.

(async-spark-cursor)=

## AsyncSparkCursor

```{deprecated} 5.2.0
Use {ref}`SparkConnectSession <spark-cursor-migration>` instead.
```

AsyncSparkCursor is an asynchronous Spark cursor that, like AsyncCursor, returns [future objects](https://docs.python.org/3/library/concurrent.futures.html#future-objects).

You can use the AsyncSparkCursor by specifying the `cursor_class`
with the connect method or connection object.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

with connect(region_name="us-west-2",
             work_group="YOUR_SPARK_WORKGROUP",
             cursor_class=AsyncSparkCursor).cursor() as cursor:
    ...
```

```python
from pyathena.connection import Connection
from pyathena.spark.async_cursor import AsyncSparkCursor

with Connection(region_name="us-west-2",
                work_group="YOUR_SPARK_WORKGROUP",
                cursor_class=AsyncSparkCursor).cursor() as cursor:
    ...
```

It can also be used by specifying the cursor class when calling the connection object's cursor method.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

with connect(region_name="us-west-2",
             work_group="YOUR_SPARK_WORKGROUP").cursor(AsyncSparkCursor) as cursor:
    ...
```

```python
from pyathena.connection import Connection
from pyathena.spark.async_cursor import AsyncSparkCursor

with Connection(region_name="us-west-2",
                work_group="YOUR_SPARK_WORKGROUP").cursor(AsyncSparkCursor) as cursor:
    ...
```

The default number of workers is 5 or cpu number * 5.
If you want to change the number of workers you can specify like the following.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

with connect(region_name="us-west-2",
             work_group="YOUR_SPARK_WORKGROUP",
             cursor_class=AsyncSparkCursor).cursor(max_workers=10) as cursor:
    ...
```

The execute method of the AsyncSparkCursor returns the tuple of the calculation ID and the [future object](https://docs.python.org/3/library/concurrent.futures.html#future-objects).

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=AsyncSparkCursor)
with conn.cursor() as cursor:
    calculation_id, future = cursor.execute("""spark.sql("SELECT * FROM many_rows")""")
```

The return value of the [future object](https://docs.python.org/3/library/concurrent.futures.html#future-objects) is an `AthenaCalculationExecution` object.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=AsyncSparkCursor)
with conn.cursor() as cursor:
    calculation_id, future = cursor.execute("""spark.sql("SELECT * FROM many_rows")""")
    calculation_execution = future.result()
    print(calculation_execution.session_id)
    print(calculation_execution.calculation_id)
    print(calculation_execution.description)
    print(calculation_execution.working_directory)
    print(calculation_execution.state)
    print(calculation_execution.state_change_reason)
    print(calculation_execution.submission_date_time)
    print(calculation_execution.completion_date_time)
    print(calculation_execution.dpu_execution_in_millis)
    print(calculation_execution.progress)
    print(calculation_execution.std_out_s3_uri)
    print(calculation_execution.std_error_s3_uri)
    print(calculation_execution.result_s3_uri)
    print(calculation_execution.result_type)
```

Standard output and standard error can be retrieved by passing this object to the cursor class.
`get_std_out()` and `get_std_error()` return None instead of a future when the calculation has no standard output or standard error location.
The future raises `OperationalError` if reading the file from S3 fails.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=AsyncSparkCursor)
with conn.cursor() as cursor:
    calculation_id, future = cursor.execute("""spark.sql("SELECT * FROM many_rows")""")
    calculation_execution = future.result()
    std_out = cursor.get_std_out(calculation_execution)
    if std_out:
        print(std_out.result())
    std_error = cursor.get_std_error(calculation_execution)
    if std_error:
        print(std_error.result())
```

As with AsyncCursor, you need a calculation ID to cancel a calculation.
The cancel method returns a future object that returns nothing.

```python
from pyathena import connect
from pyathena.spark.async_cursor import AsyncSparkCursor

conn = connect(work_group="YOUR_SPARK_WORKGROUP", cursor_class=AsyncSparkCursor)
with conn.cursor() as cursor:
    calculation_id, future = cursor.execute("""spark.sql("SELECT * FROM many_rows").show()""")
    cursor.cancel(calculation_id).result()
    calculation_execution = future.result()
    print(calculation_execution.state)
```

Cancellation follows the rules described in {ref}`spark-cancellation`.
The future returned by `execute()` completes when the calculation reaches a terminal state,
which can be `COMPLETED` if the calculation was not canceled.

(aio-spark-cursor)=

## AioSparkCursor

```{deprecated} 5.2.0
Use {ref}`SparkConnectSession <spark-cursor-migration>` instead.
```

AioSparkCursor is a native asyncio cursor for executing PySpark code on Athena.
Unlike AsyncSparkCursor which uses `concurrent.futures`, this cursor uses
native `asyncio` for polling and API calls, keeping the event loop free.

Since `SparkBaseCursor.__init__` performs I/O (session management), create the cursor
with `AioSparkCursor.create()`, which runs `conn.cursor()` in a thread.
If the task is cancelled while the cursor is being created, the cursor terminates the
session it started, as `close()` does:

```python
from pyathena import aio_connect
from pyathena.aio.spark.cursor import AioSparkCursor

async with await aio_connect(work_group="YOUR_SPARK_WORKGROUP",
                          cursor_class=AioSparkCursor) as conn:
    cursor = await AioSparkCursor.create(conn)
    try:
        await cursor.execute("""spark.sql("SELECT 1").show()""")
        print(await cursor.get_std_out())
    finally:
        await cursor.close()
```

The close method follows the rules described in {ref}`spark-session-lifecycle`.
The cursor supports the async context manager, which calls the close method:

```python
import textwrap
from pyathena import aio_connect
from pyathena.aio.spark.cursor import AioSparkCursor

async with await aio_connect(work_group="YOUR_SPARK_WORKGROUP",
                          cursor_class=AioSparkCursor) as conn:
    cursor = await AioSparkCursor.create(conn)
    async with cursor:
        await cursor.execute(
            textwrap.dedent(
                """
                file_name = "s3://athena-examples-us-east-1/notebooks/yellow_tripdata_2016-01.parquet"

                taxi_df = (spark.read.format("parquet")
                     .option("header", "true")
                     .option("inferSchema", "true")
                     .load(file_name))
                taxi1_df=taxi_df.groupBy("VendorID", "passenger_count").count()
                taxi1_df.show()
                """
            )
        )
        print(await cursor.get_std_out())
        print(await cursor.get_std_error())
```

To cancel a running calculation, call `cancel()` while `execute()` is waiting for it.
Cancellation follows the rules described in {ref}`spark-cancellation`.

```python
import asyncio
from pyathena import aio_connect
from pyathena.aio.spark.cursor import AioSparkCursor
from pyathena.error import OperationalError

async with await aio_connect(work_group="YOUR_SPARK_WORKGROUP",
                          cursor_class=AioSparkCursor) as conn:
    cursor = await AioSparkCursor.create(conn)
    async with cursor:
        task = asyncio.create_task(cursor.execute("""spark.sql("SELECT * FROM many_rows").show()"""))
        await asyncio.sleep(60)
        await cursor.cancel()
        try:
            await task
        except OperationalError:
            print(cursor.state)
```

With `kill_on_interrupt` enabled, which is the default, cancelling the task while `execute()` waits for the calculation
requests cancellation of the calculation, waits until it reaches a terminal state, and then raises `asyncio.CancelledError`.
Cancelling the task while `execute()` is still starting the calculation first waits for the start request to finish,
and then cancels the calculation it started in the same way.
If the task is cancelled before `execute()` begins the request, the request is never sent.
Cancelling the task again during this wait raises `asyncio.CancelledError` at once without cancelling the calculation.

With `kill_on_interrupt` enabled, a timeout from `asyncio.wait_for()` while `execute()` starts or waits for the calculation therefore cancels it and raises `asyncio.TimeoutError`.

```python
import asyncio
from pyathena import aio_connect
from pyathena.aio.spark.cursor import AioSparkCursor

async with await aio_connect(work_group="YOUR_SPARK_WORKGROUP",
                          cursor_class=AioSparkCursor) as conn:
    cursor = await AioSparkCursor.create(conn)
    async with cursor:
        try:
            await asyncio.wait_for(
                cursor.execute("""print(spark.read.parquet("s3://YOUR_S3_BUCKET/large_dataset/").count())"""),
                timeout=60,
            )
        except asyncio.TimeoutError:
            print(f"Calculation timed out: {cursor.calculation_id} ({cursor.state})")
```
