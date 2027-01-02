# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Explicit capability matrix, including unsupported combinations."""

from __future__ import annotations

from dataclasses import dataclass, replace

from pyathena.common import CursorIterator
from pyathena.engine import ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3
from pyathena.filesystem.s3_core import S3Core
from pyathena.result_fetcher import ResultFetcher
from pyathena_bench.config import Settings

FAMILIES = ("cursor", "dict", "s3fs", "pandas", "arrow", "polars")
# The cursor families that read result files as DataFrames or tables, also from UNLOAD.
RESULT_FILE_FAMILIES = ("pandas", "arrow", "polars")
# pandas.read_sql_query() through a SQLAlchemy engine, by the PyAthena driver it uses.
# A driver's cursor takes the options of the cursor family of the same name; the rest
# driver's Cursor takes those of no family in particular.
SQLALCHEMY_FAMILIES = {
    "sqla_rest": "rest",
    "sqla_pandas": "pandas",
    "sqla_arrow": "arrow",
    "sqla_polars": "polars",
    "sqla_s3fs": "s3fs",
}
# The filesystem suite transfers one S3 object with PyAthena's S3FileSystem (API "sync")
# or AioS3FileSystem (API "aio"), or with s3fs (API "s3fs"); its transport is the
# operation: whole reads and writes through an opened file, get_file() and put_file()
# through a local file, and a copy.
FILESYSTEM_FAMILY = "s3"
FILESYSTEM_APIS = ("sync", "aio", "s3fs")
FILESYSTEM_OPERATIONS = ("read", "get", "write", "put", "copy")
# s3fs copies objects above its ``s3fs.core.MANAGED_COPY_THRESHOLD`` as multipart
# copies, and PyAthena those above its largest part.
SINGLE_COPY_THRESHOLDS = {
    "sync": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE,
    "aio": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE,
    "s3fs": 150 * 2**20,
}
# The objects suite runs one batch operation of the same APIs over many objects; its
# transport is the operation and its scale the object count.
OBJECTS_OPERATIONS = ("cat", "get", "put", "pipe", "copy", "rm", "find", "info")
ALL_FAMILIES = (*FAMILIES, "wrangler", *SQLALCHEMY_FAMILIES, FILESYSTEM_FAMILY)
# The families whose rows come from GetQueryResults pages of ``arraysize`` rows on Athena
# engine version 3, whose request rate has an account-wide quota.
API_FAMILIES = ("cursor", "dict", "sqla_rest")
# The rows of each GetQueryResults page of the other families' cursors, which read every
# page before the first fetch.
API_PAGE_ROWS = CursorIterator.DEFAULT_FETCH_SIZE
# The engines by the name that the command line and the IDs use.
ENGINES = {"v3": ATHENA_ENGINE_VERSION_3, "duckdb": ATHENA_DUCKDB}
# The result fetcher that serves each transport on Athena DuckDB. "csv" runs in the
# workgroup with an S3 output location, and the others in the one with managed query
# results, where the cursors that read the stream choose it with "auto".
DUCKDB_FETCHERS: dict[str, ResultFetcher] = {
    "csv": "S3",
    "api": "GetQueryResults",
    "stream": "GetQueryResultStream",
    "auto": "GetQueryResultStream",
}
SUITES = ("single", "concurrent", "init", "filesystem", "objects")
SHAPES = ("flat", "nested", "json", "temporal")


@dataclass(frozen=True)
class Case:
    family: str
    api: str = "sync"
    transport: str = "csv"
    output: str = "rows"
    arraysize: int = 1000
    chunksize: int | None = None
    shape: str = "flat"
    concurrency: int = 1
    suite: str = "single"
    unsupported: str | None = None
    # The pandas.read_csv()/read_parquet() dtype_backend given to execute().
    dtype_backend: str | None = None
    # The filesystem's max_workers and the S3 client's max_pool_connections of the
    # filesystem suite.
    max_workers: int | None = None
    pool_connections: int | None = None
    # The named botocore Config options of the filesystem suite's S3 clients.
    client: str = "default"
    # A name in ENGINES.
    engine: str = "v3"

    @property
    def result_fetcher(self) -> ResultFetcher | None:
        """The result fetcher that the case's PyAthena cursors read the rows with.

        None for the cases that run no PyAthena query.
        """
        if self.family in {"wrangler", FILESYSTEM_FAMILY}:
            return None
        if self.engine == "duckdb":
            return DUCKDB_FETCHERS[self.transport]
        return "GetQueryResults" if self.family in API_FAMILIES else "S3"

    @property
    def requested_fetcher(self) -> ResultFetcher | None:
        """The ``result_fetcher`` option of the case's cursors, forced except for ``auto``."""
        return "auto" if self.transport == "auto" else self.result_fetcher

    @property
    def page_rows(self) -> int | None:
        """The rows per GetQueryResults page, or None if the case does not page through it."""
        if self.result_fetcher != "GetQueryResults":
            return None
        return self.arraysize if self.family in API_FAMILIES else API_PAGE_ROWS

    @property
    def id(self) -> str:
        if self.suite == "filesystem":
            client = "" if self.client == "default" else f"-{self.client}"
            return (
                f"{self.suite}-{self.family}-{self.api}-{self.transport}-"
                f"w{self.max_workers}-p{self.pool_connections}{client}"
            )
        if self.suite == "objects":
            return f"{self.suite}-{self.family}-{self.api}-{self.transport}-n{self.max_workers}"
        backend = f"-{self.dtype_backend}" if self.dtype_backend else ""
        engine = "" if self.engine == "v3" else f"{self.engine}-"
        return (
            f"{self.suite}-{engine}{self.family}-{self.api}-{self.transport}-{self.output}-"
            f"a{self.arraysize}-c{self.chunksize or 0}{backend}-{self.shape}-n{self.concurrency}"
        )

    def unsupported_reason(self, settings: Settings, scale: str) -> str | None:
        """Return why the case does not run at a scale.

        A copy of an object up to the API's threshold in
        ``SINGLE_COPY_THRESHOLDS`` is a single CopyObject request, which
        neither ``max_workers`` nor the connection pool affects.

        Args:
            settings: Configuration with the filesystem suite's object sizes.
            scale: Scale of the suite.

        Returns:
            The reason, or None if the case runs.
        """
        if (
            self.suite == "filesystem"
            and self.transport == "copy"
            and settings.filesystem_sizes[scale] <= SINGLE_COPY_THRESHOLDS[self.api]
        ):
            threshold = SINGLE_COPY_THRESHOLDS[self.api] // 2**20
            unit = f"{threshold // 1024} GiB" if threshold % 1024 == 0 else f"{threshold} MiB"
            return f"Objects up to {unit} are copied with a single CopyObject request"
        return self.unsupported


def duckdb_matrix(settings: Settings, suite: str, shape: str) -> list[Case]:
    """Return the cases of Athena DuckDB, the synchronous cursors by result fetcher.

    The cursors run in the single-query suite with the ``flat``, ``nested``, and
    ``temporal`` shapes. ``chunksize`` applies to the pandas and Polars reads of
    the result file and of the stream; their reads of GetQueryResults ignore it.
    One ``auto`` case per family checks that the default chooses the stream.

    Args:
        settings: Configuration with the arraysizes and chunk sizes.
        suite: Suite name.
        shape: Shape name.

    Returns:
        The cases in a stable order, none for the other suites and shapes.
    """
    if suite != "single" or shape == "json":
        return []
    cases: list[Case] = []
    for family in FAMILIES:
        frames = family in RESULT_FILE_FAMILIES
        # The S3FS cursor does not read the stream, and the row cursors no result file.
        transports = {
            "cursor": ("api", "stream"),
            "dict": ("api", "stream"),
            "s3fs": ("csv",),
        }.get(family, ("csv", "api", "stream"))
        for transport in transports:
            cases.extend(
                Case(family, transport=transport, arraysize=a, shape=shape, engine="duckdb")
                for a in settings.arraysizes
            )
            if not frames:
                continue
            chunks: list[int | None] = [None]
            if family != "arrow" and transport != "api":
                chunks += settings.chunksizes
            # As for the Parquet files of an UNLOAD, whose Arrow types the stream has too.
            backends: tuple[str | None, ...] = (
                (None, "pyarrow") if family == "pandas" and transport == "stream" else (None,)
            )
            cases.extend(
                Case(
                    family,
                    transport=transport,
                    output="native",
                    chunksize=chunk,
                    shape=shape,
                    dtype_backend=backend,
                    engine="duckdb",
                )
                for chunk in chunks
                for backend in backends
            )
        if family != "s3fs":
            output = "native" if frames else "rows"
            cases.append(
                Case(family, transport="auto", output=output, shape=shape, engine="duckdb")
            )
    return cases


def matrix(settings: Settings, suite: str, shape: str, engine: str = "v3") -> list[Case]:
    """Return every case of a suite and result shape, including unsupported ones.

    The ``json`` shape adds a ``json`` column to the flat projection and covers
    the native pandas and Wrangler reads in the single-query suite. Their UNLOAD
    and CTAS reads are marked unsupported, because Parquet cannot hold the
    ``json`` type; the initialization suite, which prepares UNLOAD fixtures too,
    has no json cases.

    The ``temporal`` shape adds temporal columns to the flat projection and
    covers every family in the single-query suite, UNLOAD and CTAS reads
    included (see ``select_sql()``). Like json, it has no cases in the other
    suites.

    The ``filesystem`` and ``objects`` suites do not query Athena and have no
    shape; their cases belong to the ``flat`` shape. The ``filesystem`` suite
    has a case for each named set of S3 client options in its ``clients``
    setting. A case of the ``objects``
    suite sets its concurrency as the filesystem's ``max_workers`` and
    connection pool, and as the batch size of its operation.

    Args:
        settings: Configuration with the arraysizes, chunk sizes, and concurrency,
            the filesystem suite's max_workers and connection pools, and the
            objects suite's concurrency.
        suite: ``single``, ``concurrent``, ``init``, ``filesystem``, or ``objects``.
        shape: ``flat``, ``nested``, ``json``, or ``temporal``.
        engine: ``v3``, or ``duckdb`` for the cases of :func:`duckdb_matrix`.

    Returns:
        The cases in a stable order.

    Raises:
        ValueError: If the suite, shape, or engine is unknown.
    """
    if suite not in SUITES or shape not in SHAPES or engine not in ENGINES:
        raise ValueError("Unknown suite, shape, or engine")
    if engine == "duckdb":
        return duckdb_matrix(settings, suite, shape)
    if suite == "filesystem":
        if shape != "flat":
            return []
        return [
            Case(
                FILESYSTEM_FAMILY,
                api,
                operation,
                "bytes",
                suite=suite,
                max_workers=workers,
                pool_connections=pool,
                client=client,
            )
            for operation in FILESYSTEM_OPERATIONS
            for api in FILESYSTEM_APIS
            for workers in settings.filesystem_max_workers
            for pool in settings.filesystem_pool_connections
            for client in settings.filesystem_clients
        ]
    if suite == "objects":
        if shape != "flat":
            return []
        return [
            Case(
                FILESYSTEM_FAMILY,
                api,
                operation,
                "objects",
                suite=suite,
                max_workers=concurrency,
                pool_connections=concurrency,
            )
            for operation in OBJECTS_OPERATIONS
            for api in FILESYSTEM_APIS
            for concurrency in settings.objects_concurrency
        ]
    if shape in {"json", "temporal"} and suite != "single":
        return []
    cases: list[Case] = []
    arraysizes = settings.arraysizes if suite == "single" else [1000]
    for family in FAMILIES:
        for api in ("sync", "thread", "aio"):
            cases.extend(Case(family, api, arraysize=a, shape=shape) for a in arraysizes)
            if family in RESULT_FILE_FAMILIES:
                for transport in ("csv", "unload"):
                    chunks: list[int | None] = (
                        [None] if family == "arrow" else [None, *settings.chunksizes]
                    )
                    # Single queries also measure pandas UNLOAD reads with pyarrow dtypes.
                    backends: tuple[str | None, ...] = (
                        (None, "pyarrow")
                        if suite == "single" and family == "pandas" and transport == "unload"
                        else (None,)
                    )
                    cases.extend(
                        Case(
                            family,
                            api,
                            transport,
                            "native",
                            chunksize=chunk,
                            shape=shape,
                            dtype_backend=backend,
                        )
                        for chunk in chunks
                        for backend in backends
                    )
                cases.extend(
                    Case(family, api, "unload", arraysize=a, shape=shape) for a in arraysizes
                )
    for transport in ("csv", "ctas", "unload"):
        for chunk in (None, *settings.chunksizes):
            reason = (
                "Wrangler CSV does not support nested types"
                if shape == "nested" and transport == "csv"
                else None
            )
            cases.append(
                Case(
                    "wrangler",
                    transport=transport,
                    output="native",
                    chunksize=chunk,
                    shape=shape,
                    unsupported=reason,
                )
            )
    if suite == "single":
        for family, driver in SQLALCHEMY_FAMILIES.items():
            transports = ["csv", "unload"] if driver in RESULT_FILE_FAMILIES else ["csv"]
            cases.extend(
                Case(family, transport=transport, output="native", chunksize=chunk, shape=shape)
                for transport in transports
                for chunk in (None, *settings.chunksizes)
            )
    if shape == "json":
        cases = [
            c
            if c.transport == "csv"
            else replace(c, unsupported="Athena cannot write the json type to Parquet")
            for c in cases
            if c.family in {"pandas", "wrangler"} and c.output == "native"
        ]
    if suite == "concurrent":
        # Keep the scaling suite bounded; chunk and arraysize sweeps belong to single.
        cases = [
            replace(c, suite=suite, concurrency=n)
            for c in cases
            if c.api in {"thread", "aio"}
            and c.arraysize == 1000
            and c.chunksize is None
            and c.transport == "csv"
            and (
                (c.family in {"cursor", "dict", "s3fs"} and c.output == "rows")
                or (c.family in RESULT_FILE_FAMILIES and c.output == "native")
            )
            for n in settings.concurrency
        ]
    elif suite == "init":
        cases = [
            replace(c, suite=suite, api=api)
            for c in cases
            if c.api == "sync"
            and c.arraysize == 1000
            and c.chunksize is None
            and c.family != "wrangler"
            and (
                (c.family in {"cursor", "dict", "s3fs"} and c.output == "rows")
                or (c.family in RESULT_FILE_FAMILIES and c.output == "native")
            )
            for api in ("direct", "to_thread")
        ]
    return cases
