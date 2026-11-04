# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The Athena engines that PyAthena knows and what each one accepts."""

from __future__ import annotations

from dataclasses import dataclass

ATHENA_ENGINE_VERSION_3 = "Athena engine version 3"
ATHENA_DUCKDB = "Athena DuckDB"


@dataclass(frozen=True)
class EngineProfile:
    """What an Athena engine accepts in a ``StartQueryExecution`` request.

    Attributes:
        name: The engine name as Athena reports it in ``EngineVersion``, which
            is case-sensitive.
        accepts_execution_parameters: Whether the engine accepts
            ``ExecutionParameters``, which the ``qmark`` paramstyle sends.
        accepts_result_configuration: Whether the engine accepts a
            ``ResultConfiguration`` in the request.
        supports_unload: Whether the engine runs ``UNLOAD`` statements.
    """

    name: str
    accepts_execution_parameters: bool
    accepts_result_configuration: bool
    supports_unload: bool


ENGINE_VERSION_3 = EngineProfile(
    name=ATHENA_ENGINE_VERSION_3,
    accepts_execution_parameters=True,
    accepts_result_configuration=True,
    supports_unload=True,
)
ENGINE_DUCKDB = EngineProfile(
    name=ATHENA_DUCKDB,
    accepts_execution_parameters=False,
    accepts_result_configuration=False,
    supports_unload=False,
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
