# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Adapters measure public cursor paths without changing library behavior."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from typing import Any
from unittest.mock import patch

import awswrangler as wr
import pandas as pd
import polars as pl
import pyarrow as pa
from botocore.config import Config
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from pyathena import connect
from pyathena.aio.arrow.cursor import AioArrowCursor
from pyathena.aio.cursor import AioCursor, AioDictCursor
from pyathena.aio.pandas.cursor import AioPandasCursor
from pyathena.aio.polars.cursor import AioPolarsCursor
from pyathena.aio.s3fs.cursor import AioS3FSCursor
from pyathena.arrow.async_cursor import AsyncArrowCursor
from pyathena.arrow.cursor import ArrowCursor
from pyathena.arrow.result_set import AthenaArrowResultSet
from pyathena.async_cursor import AsyncCursor, AsyncDictCursor
from pyathena.cursor import Cursor, DictCursor
from pyathena.model import AthenaQueryExecution
from pyathena.pandas.async_cursor import AsyncPandasCursor
from pyathena.pandas.cursor import PandasCursor
from pyathena.pandas.result_set import AthenaPandasResultSet
from pyathena.polars.async_cursor import AsyncPolarsCursor
from pyathena.polars.cursor import PolarsCursor
from pyathena.polars.result_set import AthenaPolarsResultSet
from pyathena.result_set import AthenaDictResultSet, AthenaResultSet
from pyathena.s3fs.async_cursor import AsyncS3FSCursor
from pyathena.s3fs.cursor import S3FSCursor
from pyathena.s3fs.result_set import AthenaS3FSResultSet
from pyathena.stream.transport import ResultStream
from pyathena_bench.cases import ENGINES, SQLALCHEMY_FAMILIES, Case
from pyathena_bench.config import Settings
from pyathena_bench.sampling import heartbeat

BACKEND_VERSIONS = {
    "pandas": pd.__version__,
    "polars": pl.__version__,
    "pyarrow": pa.__version__,
    "awswrangler": wr.__version__,
}

CURSORS: dict[str, dict[str, Any]] = {
    "sync": dict(
        zip(
            ("cursor", "dict", "s3fs", "pandas", "arrow", "polars"),
            (Cursor, DictCursor, S3FSCursor, PandasCursor, ArrowCursor, PolarsCursor),
            strict=True,
        )
    ),
    "thread": dict(
        zip(
            ("cursor", "dict", "s3fs", "pandas", "arrow", "polars"),
            (
                AsyncCursor,
                AsyncDictCursor,
                AsyncS3FSCursor,
                AsyncPandasCursor,
                AsyncArrowCursor,
                AsyncPolarsCursor,
            ),
            strict=True,
        )
    ),
    "aio": dict(
        zip(
            ("cursor", "dict", "s3fs", "pandas", "arrow", "polars"),
            (
                AioCursor,
                AioDictCursor,
                AioS3FSCursor,
                AioPandasCursor,
                AioArrowCursor,
                AioPolarsCursor,
            ),
            strict=True,
        )
    ),
}
RESULT_SETS: dict[str, Any] = {
    "cursor": AthenaResultSet,
    "dict": AthenaDictResultSet,
    "s3fs": AthenaS3FSResultSet,
    "pandas": AthenaPandasResultSet,
    "arrow": AthenaArrowResultSet,
    "polars": AthenaPolarsResultSet,
}


def consume(result: Any, case: Case) -> int:
    """Drain a result while retaining at most one application batch."""
    if case.output == "rows":
        count = 0
        while True:
            batch = result.fetchmany(case.arraysize)
            if not batch:
                return count
            count += len(batch)
            del batch
    if case.family == "arrow":
        table = result.as_arrow()
        return int(table.num_rows)
    if case.family in {"pandas", "polars"}:
        count = 0
        iterator = result.iter_chunks()
        while True:
            try:
                chunk = next(iterator)
            except StopIteration:
                return count
            count += len(chunk)
            del chunk
    if isinstance(result, pd.DataFrame):
        return len(result)
    count = 0
    iterator = iter(result)
    while True:
        try:
            chunk = next(iterator)
        except StopIteration:
            return count
        count += len(chunk)
        del chunk


async def consume_aio(cursor: Any, case: Case) -> int:
    if case.output == "native":
        # These native accessors are synchronous even on Aio cursors.
        return await asyncio.to_thread(consume, cursor.result_set, case)
    count = 0
    while True:
        batch = await cursor.fetchmany(case.arraysize)
        if not batch:
            return count
        count += len(batch)
        del batch


@contextmanager
def record_batches() -> Iterator[dict[str, int]]:
    """Count the record batches that the result streams of this process decode.

    Yields:
        The number of batches and of their rows, and the most rows and bytes of
        one batch, updated as the batches are read.
    """
    sizes = {"count": 0, "rows": 0, "max_rows": 0, "max_bytes": 0}
    read_next_batch = ResultStream.read_next_batch

    def read(stream: ResultStream) -> pa.RecordBatch | None:
        batch = read_next_batch(stream)
        if batch is not None:
            sizes["count"] += 1
            sizes["rows"] += batch.num_rows
            sizes["max_rows"] = max(sizes["max_rows"], batch.num_rows)
            sizes["max_bytes"] = max(sizes["max_bytes"], batch.nbytes)
        return batch

    with patch.object(ResultStream, "read_next_batch", read):
        yield sizes


@dataclass
class Adapter:
    settings: Settings
    case: Case
    session: Any
    database: str
    output: str
    temp_table: str
    # The workgroup of the queries; the configured one if None.
    workgroup: str | None = None

    def connection_kwargs(self) -> dict[str, Any]:
        """Return the ``pyathena.connect()`` arguments shared by every PyAthena case.

        Returns:
            The connection arguments, with Athena result reuse disabled. The
            engine is always named, so that no case looks it up.
        """
        return {
            "session": self.session,
            "region_name": self.settings.region,
            "schema_name": self.database,
            "work_group": self.workgroup or self.settings.workgroup,
            "s3_staging_dir": self.output,
            "engine_version": ENGINES[self.case.engine],
            "poll_interval": self.settings.poll_interval,
            "result_reuse_enable": False,
            "config": Config(
                max_pool_connections=max(
                    10, 2 * self.settings.executor_workers, self.case.concurrency
                ),
                connect_timeout=10,
                read_timeout=60,
            ),
        }

    def connection(self) -> Any:
        return connect(**self.connection_kwargs())

    def cursor_kwargs(self, family: str) -> dict[str, Any]:
        """Return the cursor options of the case for a cursor family.

        Args:
            family: The cursor family, or the SQLAlchemy driver of a
                ``read_sql_query()`` case, whose cursor takes the options of the
                family of the same name.

        Returns:
            The keyword arguments that the family's cursor accepts.
        """
        case = self.case
        kwargs: dict[str, Any] = {
            "arraysize": case.arraysize,
            "result_fetcher": case.requested_fetcher,
        }
        if case.api == "thread":
            kwargs["max_workers"] = self.settings.executor_workers
        if family in {"pandas", "polars"}:
            kwargs["s3_max_workers"] = self.settings.executor_workers
        if family in {"pandas", "polars", "arrow"}:
            kwargs["unload"] = case.transport == "unload"
        if family in {"pandas", "polars"}:
            kwargs["chunksize"] = case.chunksize
        if family == "pandas" and case.transport == "unload":
            kwargs["engine"] = "pyarrow"
        return kwargs

    def cursor(self, connection: Any) -> Any:
        case = self.case
        cursor = connection.cursor(
            CURSORS[case.api][case.family], **self.cursor_kwargs(case.family)
        )
        # Some cursor bases reset arraysize during construction.
        cursor.arraysize = case.arraysize
        return cursor

    def engine(self) -> Any:
        """Create the SQLAlchemy engine of a ``read_sql_query()`` case.

        The engine connects with the same arguments as the cursor cases, and its
        connections create cursors with the cursor options of the driver's
        name, including ``chunksize`` for the pandas and Polars drivers, so a
        chunked read also streams the result file. ``NullPool`` opens one
        connection per query. Result reuse is disabled through the connection's
        ``result_reuse_enable``, and the client cache stays off because the
        dialect executes statements without ``cache_size``, which defaults to 0.

        Returns:
            The engine.
        """
        driver = SQLALCHEMY_FAMILIES[self.case.family]
        return create_engine(
            f"awsathena+{driver}://athena.{self.settings.region}.amazonaws.com:443/{self.database}",
            poolclass=NullPool,
            connect_args={
                **self.connection_kwargs(),
                "cursor_kwargs": self.cursor_kwargs(driver),
            },
        )

    def execute_kwargs(self) -> dict[str, Any]:
        """Return the ``execute()`` options of a cursor case.

        The client cache and Athena result reuse are disabled, and pandas cases
        that set ``dtype_backend`` pass it.

        Returns:
            The keyword arguments for the cursor's ``execute()``.
        """
        options: dict[str, Any] = {"cache_size": 0, "result_reuse_enable": False}
        if self.case.dtype_backend:
            options["dtype_backend"] = self.case.dtype_backend
        return options

    def wrangler(self, sql: str) -> Any:
        options: dict[str, Any] = {
            "boto3_session": self.session,
            "workgroup": self.settings.workgroup,
            "s3_output": self.output,
            "ctas_approach": self.case.transport == "ctas",
            "unload_approach": self.case.transport == "unload",
            "chunksize": self.case.chunksize,
            "ctas_parameters": {
                "database": self.database,
                "temp_table_name": self.temp_table,
                "compression": "snappy",
            },
            "unload_parameters": {"compression": "snappy"},
            "athena_cache_settings": {"max_cache_seconds": 0},
            "athena_query_wait_polling_delay": self.settings.poll_interval,
            "keep_files": True,
            "use_threads": self.settings.executor_workers,
        }
        # Wrangler rejects this option for CTAS/UNLOAD, which cannot reuse results.
        if self.case.transport == "csv":
            options["result_reuse_configuration"] = {
                "ResultReuseByAgeConfiguration": {"Enabled": False}
            }
        return wr.athena.read_sql_query(sql, database=self.database, **options)

    def construct(self, connection: Any, fixture: dict[str, Any]) -> Any:
        case = self.case
        kwargs: dict[str, Any] = {
            "connection": connection,
            "converter": CURSORS["sync"][case.family].get_default_converter(
                case.transport == "unload"
            ),
            "query_execution": AthenaQueryExecution(fixture["response"]),
            "arraysize": case.arraysize,
            "retry_config": connection.retry_config,
            "result_fetcher": case.requested_fetcher,
        }
        if case.family in {"pandas", "arrow", "polars"}:
            kwargs.update(
                unload=case.transport == "unload", unload_location=fixture["unload_location"]
            )
        if case.family == "pandas":
            kwargs["engine"] = "pyarrow" if case.transport == "unload" else "auto"
        if case.family in {"pandas", "polars"}:
            kwargs["max_workers"] = self.settings.executor_workers
        return RESULT_SETS[case.family](**kwargs)


async def measure_query(adapter: Adapter, cursor: Any, sql: str, expected: int) -> dict[str, Any]:
    start = time.perf_counter()
    case = adapter.case
    result = result_set = None
    try:
        if case.family == "wrangler" or case.family in SQLALCHEMY_FAMILIES:
            # The "cursor" of a SQLAlchemy case is its connection, opened during setup.
            result = (
                adapter.wrangler(sql)
                if case.family == "wrangler"
                else pd.read_sql_query(sql, cursor, chunksize=case.chunksize)
            )
            ready = time.perf_counter()
            count = consume(result, case)
            query_id = None  # The botocore observer captures IDs even for iterators.
        elif case.api == "thread":
            query_id, future = await asyncio.to_thread(
                cursor.execute, sql, **adapter.execute_kwargs()
            )
            result = result_set = await asyncio.wrap_future(future)
            ready = time.perf_counter()
            count = await asyncio.to_thread(consume, result, case)
        elif case.api == "aio":
            await cursor.execute(sql, **adapter.execute_kwargs())
            ready = time.perf_counter()
            query_id = cursor.query_id
            result_set = cursor.result_set
            count = await consume_aio(cursor, case)
        else:
            cursor.execute(sql, **adapter.execute_kwargs())
            ready = time.perf_counter()
            query_id = cursor.query_id
            result_set = cursor.result_set
            count = consume(result_set, case)
        end = time.perf_counter()
        # None for the results that libraries other than PyAthena's cursors return.
        fetcher = getattr(result_set, "_result_fetcher", None)
        if fetcher not in (None, case.result_fetcher):
            return {
                "status": "error",
                "error": f"Expected the result fetcher {case.result_fetcher}, got {fetcher}",
                "query_id": query_id,
                "total_seconds": end - start,
            }
        return {
            "status": "ok" if count == expected else "row_count_mismatch",
            "rows": count,
            "expected_rows": expected,
            "query_id": query_id,
            "result_fetcher": fetcher,
            "execute_seconds": ready - start,
            "consume_seconds": end - ready,
            "total_seconds": end - start,
            "ready_at": ready,
        }
    except Exception as exc:
        return {
            "status": "error",
            "error": f"{type(exc).__name__}: {exc}",
            "total_seconds": time.perf_counter() - start,
        }
    finally:
        if result is not None and hasattr(result, "close"):
            result.close()


async def run_adapter(
    adapter: Adapter, sql: str, expected: int, fixture: dict[str, Any] | None = None
) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=adapter.settings.executor_workers))
    setup_start = time.perf_counter()
    case = adapter.case
    sqlalchemy = case.family in SQLALCHEMY_FAMILIES
    connection = None if case.family == "wrangler" or sqlalchemy else adapter.connection()
    engine = adapter.engine() if sqlalchemy else None
    cursors: list[Any] = []
    monitor = None
    try:
        if engine is not None:
            # Like a cursor, the SQLAlchemy connection is set up outside the measurement.
            cursors = [engine.connect()]
        if case.suite != "init" and connection is not None:
            # AsyncCursor owns one shared pool; Aio cursors carry per-query state.
            cursors = [
                adapter.cursor(connection)
                for _ in range(case.concurrency if case.api == "aio" else 1)
            ]
        setup_seconds = time.perf_counter() - setup_start
        samples: list[float] = []
        stop = asyncio.Event()
        monitor = asyncio.create_task(heartbeat(adapter.settings.heartbeat_interval, stop, samples))
        await asyncio.sleep(0)
        batches: dict[str, int] | None = None
        # Only the cases that read the stream carry the recorder.
        recorder = (
            record_batches() if case.result_fetcher == "GetQueryResultStream" else nullcontext(None)
        )
        start = time.perf_counter()
        if case.suite == "init":
            if fixture is None:
                raise ValueError("Missing completed query fixture")
            result = (
                await asyncio.to_thread(adapter.construct, connection, fixture)
                if case.api == "to_thread"
                else adapter.construct(connection, fixture)
            )
            ready = time.perf_counter()
            # Validation is separate from the constructor measurement.
            count = await asyncio.to_thread(consume, result, case)
            result.close()
            queries = [
                {
                    "status": "ok" if count == expected else "row_count_mismatch",
                    "rows": count,
                    "expected_rows": expected,
                    "init_seconds": ready - start,
                    "total_seconds": time.perf_counter() - start,
                    "query_id": fixture["response"]["QueryExecution"]["QueryExecutionId"],
                }
            ]
        else:
            with recorder as batches:
                queries = await asyncio.gather(
                    *(
                        measure_query(
                            adapter,
                            cursors[i] if case.api == "aio" else (cursors[0] if cursors else None),
                            sql,
                            expected,
                        )
                        for i in range(case.concurrency)
                    )
                )
        elapsed = time.perf_counter() - start
        return {
            **({"stream_batches": batches} if batches is not None else {}),
            "status": "ok" if all(q["status"] == "ok" for q in queries) else "error",
            "setup_seconds": setup_seconds,
            "batch_seconds": elapsed,
            "queries": queries,
            "successful_queries_per_second": sum(q["status"] == "ok" for q in queries) / elapsed,
            "loop_lag_seconds": samples
            if case.api in {"thread", "aio", "direct", "to_thread"}
            else None,
        }
    finally:
        if monitor is not None:
            stop.set()
            await monitor
        for cursor in cursors:
            if case.api == "thread":
                cursor.close(wait=True)
            else:
                cursor.close()
        if connection is not None:
            connection.close()
        if engine is not None:
            engine.dispose()
