# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The Athena engines that PyAthena knows and what each one accepts."""

from __future__ import annotations

from dataclasses import dataclass

from pyathena.formatter import DefaultParameterFormatter, DuckDBParameterFormatter, Formatter

ATHENA_ENGINE_VERSION_3 = "Athena engine version 3"
ATHENA_DUCKDB = "DuckDB"


@dataclass(frozen=True)
class EngineProfile:
    """What an Athena engine accepts and serves.

    Attributes:
        name: The engine name as Athena reports it in ``EngineVersion``, which
            is case-sensitive.
        accepts_execution_parameters: Whether the engine accepts
            ``ExecutionParameters``, which the ``qmark`` paramstyle sends.
        accepts_result_configuration: Whether the ``s3_staging_dir`` of the
            connection or cursor is sent as the result location of the engine's
            queries. The ``s3_staging_dir`` of ``execute()`` and an
            ``encryption_option`` are sent whatever its value is.
        supports_unload: Whether the engine runs ``UNLOAD`` statements.
        supports_result_stream: Whether ``GetQueryResultStream`` serves the
            results of the engine's queries with managed query results.
        formatter: The formatter of the ``pyformat`` parameters of a query on
            the engine, unless the deprecated ``formatter`` argument of the
            connection or cursor is given. Every connection shares the
            formatter of a built-in profile; to change it for one connection,
            pass a copy with another formatter to ``connect(engine_profiles=...)``.
    """

    name: str
    accepts_execution_parameters: bool
    accepts_result_configuration: bool
    supports_unload: bool
    supports_result_stream: bool
    formatter: Formatter


ENGINE_VERSION_3 = EngineProfile(
    name=ATHENA_ENGINE_VERSION_3,
    accepts_execution_parameters=True,
    accepts_result_configuration=True,
    supports_unload=True,
    supports_result_stream=False,
    formatter=DefaultParameterFormatter(),
)
ENGINE_DUCKDB = EngineProfile(
    name=ATHENA_DUCKDB,
    accepts_execution_parameters=True,
    accepts_result_configuration=False,
    supports_unload=False,
    supports_result_stream=True,
    formatter=DuckDBParameterFormatter(),
)

_PROFILES: dict[str, EngineProfile] = {p.name: p for p in (ENGINE_VERSION_3, ENGINE_DUCKDB)}
# The engine names that ``connect(engine_version=...)`` accepts.
KNOWN_ENGINE_NAMES: tuple[str, ...] = tuple(_PROFILES)


def get_engine_profile(name: str | None) -> EngineProfile | None:
    """Return the profile of an engine name.

    Args:
        name: The engine name, matched exactly as Athena names are case-sensitive.

    Returns:
        The profile, or None for an unknown name, ``AUTO``, or None.
    """
    return _PROFILES.get(name) if name else None
