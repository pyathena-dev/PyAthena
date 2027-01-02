# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Validated configuration and SQL shared by every adapter."""

from __future__ import annotations

import json
import math
import re
import tomllib
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from botocore.config import Config
from botocore.exceptions import BotoCoreError

FLAT_COLUMNS = (
    '"timestamp", country_code, url, project, file.filename AS filename, '
    "file.version AS version, file.type AS file_type, details.python AS python, "
    "details.installer.name AS installer, details.system.name AS system, "
    "details.cpu AS cpu, http.status_code AS status_code, "
    "http.bytes_served AS bytes_served, tls_protocol, tls_cipher"
)
NESTED_COLUMNS = (
    '"timestamp", country_code, url, project, file, details, http, tls_protocol, tls_cipher'
)
# The flat projection with one column of Athena's json type, NULL where details is NULL.
JSON_COLUMNS = f"{FLAT_COLUMNS}, CAST(details AS JSON) AS details_json"
# The flat projection with temporal columns derived from the epoch microseconds of
# "timestamp"; from_unixtime() returns timestamp(3). UNLOAD and CTAS write Parquet
# through Hive, which has no time or with time zone types, so their reads project
# the timestamp and date columns only. The zone has no daylight saving time, whose
# ambiguous local times PyAthena rejects.
_SECONDS = '"timestamp" / 1e6'
PARQUET_TEMPORAL_COLUMNS = (
    f"{FLAT_COLUMNS}, from_unixtime({_SECONDS}) AS event_time, "
    f"CAST(from_unixtime({_SECONDS}) AS date) AS event_date"
)
TEMPORAL_COLUMNS = (
    f"{PARQUET_TEMPORAL_COLUMNS}, "
    f"from_unixtime({_SECONDS}, 'UTC') AS event_time_utc, "
    f"from_unixtime({_SECONDS}, 'Asia/Tokyo') AS event_time_zone, "
    f"from_unixtime({_SECONDS}, '+09:00') AS event_time_offset, "
    f"CAST(from_unixtime({_SECONDS}) AS time(3)) AS event_clock"
)
# The same columns on Athena DuckDB, whose one type with a time zone holds instants
# without their zone, so its three columns read as the same TIMESTAMPTZ values.
DUCKDB_TEMPORAL_COLUMNS = (
    f'{FLAT_COLUMNS}, make_timestamp("timestamp") AS event_time, '
    'CAST(make_timestamp("timestamp") AS DATE) AS event_date, '
    'make_timestamptz("timestamp") AS event_time_utc, '
    'make_timestamptz("timestamp") AS event_time_zone, '
    'make_timestamptz("timestamp") AS event_time_offset, '
    'CAST(make_timestamp("timestamp") AS TIME) AS event_clock'
)


def identifier(value: str) -> str:
    """Accept simple identifiers before interpolating SQL or resource names."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Invalid identifier: {value!r}")
    return value


# The transports of each engine's results. On Athena engine version 3, "csv" stands for
# every read of a plain query, also for the cursors that page through GetQueryResults; on
# Athena DuckDB, a transport names the result fetcher (see cases.DUCKDB_FETCHERS).
ENGINE_TRANSPORTS = {
    "v3": ("csv", "unload", "ctas"),
    "duckdb": ("csv", "api", "stream", "auto"),
}

# The usage statistics of an Athena DuckDB query, which Athena publishes minutes after it completes.
DPU_STATISTICS = ("DpuCount", "DpuConsumedInMillis")

# The botocore checksum settings of an S3 client and their values.
CHECKSUM_SETTINGS = ("request_checksum_calculation", "response_checksum_validation")
CHECKSUM_VALUES = ("when_supported", "when_required")


@dataclass(frozen=True)
class Settings:
    region: str = "us-west-2"
    workgroup: str = "pyathena"
    profile: str | None = None
    database: str = "pyathena_benchmark"
    table: str = "pypi_file_downloads"
    download_date: str = "2026-09-17"
    scales: dict[str, int] = field(default_factory=lambda: {"small": 10000})
    warmups: int = 1
    repetitions: int = 5
    arraysizes: list[int] = field(default_factory=lambda: [100, 1000])
    chunksizes: list[int] = field(default_factory=lambda: [10000, 100000])
    concurrency: list[int] = field(default_factory=lambda: [1, 10, 50, 100])
    executor_workers: int = 32
    poll_interval: float = 1.0
    sample_interval: float = 0.05
    heartbeat_interval: float = 0.01
    timeout_seconds: float = 3600
    memory_fraction: float = 0.8
    # The filesystem suite: object sizes in bytes by scale name, the block size of
    # reads, writes, and copied parts, and the swept max_workers and S3 connection pools.
    filesystem_sizes: dict[str, int] = field(default_factory=lambda: {"small": 64 * 2**20})
    filesystem_block_size: int = 8 * 2**20
    filesystem_max_workers: list[int] = field(default_factory=lambda: [8, 40])
    filesystem_pool_connections: list[int] = field(default_factory=lambda: [10, 40])
    # Named sets of botocore Config options of the S3 clients of the filesystem suite,
    # such as its checksum settings; each is a case, and those other than "default"
    # add their names to the case IDs.
    filesystem_clients: dict[str, dict[str, Any]] = field(default_factory=lambda: {"default": {}})
    # The objects suite: object counts by scale name, the size of each object, the
    # keys of the listing set per object, and the swept concurrency, which is the
    # filesystem's max_workers and connection pool and the batch size of its operations.
    objects_counts: dict[str, int] = field(default_factory=lambda: {"small": 100})
    objects_size: int = 2**20
    objects_listing_keys_per_object: int = 100
    objects_concurrency: list[int] = field(default_factory=lambda: [8, 40])

    def __post_init__(self) -> None:
        identifier(self.database)
        identifier(self.table)
        date.fromisoformat(self.download_date)
        if not self.scales:
            raise ValueError("At least one scale is required")
        for name, size in self.scales.items():
            identifier(name)
            if type(size) is not int or size < 1:
                raise ValueError("Scale sizes must be positive integers")
        for name in ("warmups", "repetitions", "executor_workers"):
            value = getattr(self, name)
            if type(value) is not int or value < (0 if name == "warmups" else 1):
                raise ValueError(f"Invalid {name}")
        for name in ("arraysizes", "chunksizes", "concurrency"):
            values = getattr(self, name)
            if not values or any(type(v) is not int or v < 1 for v in values):
                raise ValueError(f"Invalid {name}")
        if any(v > 1000 for v in self.arraysizes):
            raise ValueError("arraysizes must not exceed Athena's 1000-row API limit")
        for name in ("poll_interval", "sample_interval", "heartbeat_interval", "timeout_seconds"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"Invalid {name}")
        if not 0 < self.memory_fraction < 1:
            raise ValueError("memory_fraction must be between zero and one")
        if not self.filesystem_sizes:
            raise ValueError("At least one filesystem size is required")
        for name, size in self.filesystem_sizes.items():
            identifier(name)
            if type(size) is not int or size < 1:
                raise ValueError("Filesystem sizes must be positive integers")
        # S3's minimum part size, below which a multipart upload cannot complete.
        if type(self.filesystem_block_size) is not int or self.filesystem_block_size < 5 * 2**20:
            raise ValueError("filesystem block_size must be at least 5 MiB")
        # A size up to block_size would be one request instead of parallel ranges or parts.
        if any(
            not self.filesystem_block_size < size <= 10_000 * self.filesystem_block_size
            for size in self.filesystem_sizes.values()
        ):
            raise ValueError("Filesystem sizes must take 2 to 10,000 parts of block_size")
        for name in (
            "filesystem_max_workers",
            "filesystem_pool_connections",
            "objects_concurrency",
        ):
            values = getattr(self, name)
            if not values or any(type(v) is not int or v < 1 for v in values):
                raise ValueError(f"Invalid {name}")
        if not self.filesystem_clients:
            raise ValueError("At least one filesystem client is required")
        for name, options in self.filesystem_clients.items():
            identifier(name)
            if not isinstance(options, dict):
                raise ValueError("Filesystem clients must be tables of botocore Config options")
            if "max_pool_connections" in options:
                raise ValueError("pool_connections sets the connection pool of the clients")
            try:
                # Checks the names of the options; creating a client, which also checks
                # values, would read the AWS configuration of the environment.
                Config(**options)
            except (TypeError, BotoCoreError) as e:
                raise ValueError(f"Invalid options of the filesystem client {name}: {e}") from e
            # botocore checks the values of the checksum settings only when it creates
            # a client, which a trial would fail at.
            for key in CHECKSUM_SETTINGS:
                value = options.get(key, CHECKSUM_VALUES[0])
                # botocore lowercases the value before it checks it.
                if not isinstance(value, str) or value.lower() not in CHECKSUM_VALUES:
                    raise ValueError(f"Invalid {key} of the filesystem client {name}")
        if not self.objects_counts:
            raise ValueError("Objects counts must name at least one scale")
        for name, count in self.objects_counts.items():
            identifier(name)
            if type(count) is not int or count < 1:
                raise ValueError("Objects counts must be positive integers")
        for name in ("objects_size", "objects_listing_keys_per_object"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"Invalid {name}")
        # The sets are prepared with CopyObject requests, which copy up to 5 GiB.
        if self.objects_size > 5 * 2**30:
            raise ValueError("objects size must be at most 5 GiB")

    def suite_scales(self, suite: str | None) -> dict[str, int]:
        """Return the scales of a suite by name.

        Args:
            suite: Suite name, or None for the snapshots that ``prepare`` creates.

        Returns:
            The object sizes in bytes of the ``filesystem`` suite, the object
            counts of the ``objects`` suite, and the row counts of the
            snapshots of the other suites.
        """
        if suite == "filesystem":
            return self.filesystem_sizes
        if suite == "objects":
            return self.objects_counts
        return self.scales

    @classmethod
    def load(cls, path: Path) -> Settings:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
        if set(data) - {"aws", "source", "scales", "measurement", "filesystem", "objects"}:
            raise ValueError("Unknown configuration section")
        return cls(
            **data.get("aws", {}),
            **data.get("source", {}),
            scales=data.get("scales", {"small": 10000}),
            **data.get("measurement", {}),
            **{f"filesystem_{k}": v for k, v in data.get("filesystem", {}).items()},
            **{f"objects_{k}": v for k, v in data.get("objects", {}).items()},
        )


def select_sql(database: str, table: str, shape: str, transport: str, engine: str = "v3") -> str:
    """Return the measured query of a shape over a snapshot table.

    Args:
        database: Database of the snapshot.
        table: Snapshot table.
        shape: ``flat``, ``nested``, ``json``, or ``temporal``.
        transport: ``csv``, ``unload``, or ``ctas`` on Athena engine version 3,
            and ``csv``, ``api``, ``stream``, or ``auto`` on Athena DuckDB. The
            ``temporal`` shape projects only the columns that Parquet can hold
            for ``unload`` and ``ctas``.
        engine: ``v3`` or ``duckdb``, whose SQL differs for the ``temporal``
            shape; Athena DuckDB has no ``json`` shape.

    Returns:
        The SELECT statement without a ``LIMIT``.

    Raises:
        ValueError: If the shape or transport is unknown for the engine.
    """
    columns = {
        "flat": FLAT_COLUMNS,
        "nested": NESTED_COLUMNS,
        "json": JSON_COLUMNS,
        "temporal": TEMPORAL_COLUMNS if engine == "v3" else DUCKDB_TEMPORAL_COLUMNS,
    }.get(shape)
    if columns is None or (engine == "duckdb" and shape == "json"):
        raise ValueError(f"Unknown shape: {shape}")
    if transport not in ENGINE_TRANSPORTS[engine]:
        raise ValueError(f"Unknown transport: {transport}")
    if shape == "temporal" and transport in {"unload", "ctas"}:
        columns = PARQUET_TEMPORAL_COLUMNS
    return f'SELECT {columns} FROM "{identifier(database)}"."{identifier(table)}"'


def read_json(path: Path) -> Any:
    return json.loads(path.read_text())


def write_json(path: Path, value: Any) -> None:
    """Replace a manifest atomically so interrupted writes remain readable."""
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)
