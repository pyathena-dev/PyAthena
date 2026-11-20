# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

# DuckDB HUGEINT is a signed 128-bit integer.
DUCKDB_HUGEINT_MIN = -(1 << 127)
DUCKDB_HUGEINT_MAX = (1 << 127) - 1

# DuckDB UHUGEINT is an unsigned 128-bit integer.
DUCKDB_UHUGEINT_MIN = 0
DUCKDB_UHUGEINT_MAX = (1 << 128) - 1
