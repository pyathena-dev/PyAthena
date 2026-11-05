# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib

import pytest

from pyathena.arrow.cursor import ArrowCursor
from pyathena.cursor import Cursor
from pyathena.engine import ATHENA_DUCKDB, ENGINE_DUCKDB
from pyathena.error import NotSupportedError, ProgrammingError
from tests import ENV
from tests.pyathena.conftest import connect

pytestmark = pytest.mark.skipif(not ENV.duckdb_work_group, reason="No Athena DuckDB workgroup")


@contextlib.contextmanager
def _duckdb_cursor(work_group=None, cursor_class=Cursor, **kwargs):
    # The connection keeps the test environment's AWS_ATHENA_S3_STAGING_DIR, which
    # the requests to DuckDB leave out.
    with (
        contextlib.closing(connect(work_group=work_group or ENV.duckdb_work_group)) as conn,
        conn.cursor(cursor_class, **kwargs) as cursor,
    ):
        yield cursor


class TestAthenaDuckDB:
    def test_work_group_engine_profile(self, caplog):
        with _duckdb_cursor() as cursor:
            assert cursor.connection._resolve_engine_profile() is ENGINE_DUCKDB
        assert "engine_version" not in caplog.text

    def test_execute_with_managed_results(self):
        with _duckdb_cursor() as cursor:
            cursor.execute("SELECT 1 AS a")
            assert cursor.effective_engine_version == ATHENA_DUCKDB
            assert cursor.output_location is None
            assert [d[0] for d in cursor.description] == ["a"]
            assert len(cursor.fetchall()) == 1

    @pytest.mark.skipif(not ENV.duckdb_s3_work_group, reason="No Athena DuckDB S3 workgroup")
    def test_execute_with_s3_results(self):
        # The workgroup writes the results to its S3 location, which the request
        # does not override.
        with _duckdb_cursor(work_group=ENV.duckdb_s3_work_group) as cursor:
            cursor.execute("SELECT 1 AS a")
            assert cursor.effective_engine_version == ATHENA_DUCKDB
            assert cursor.output_location
            assert f"/workgroup={ENV.duckdb_s3_work_group}/" in cursor.output_location
            assert len(cursor.fetchall()) == 1

    def test_execute_pyformat_parameters(self):
        with _duckdb_cursor() as cursor:
            cursor.execute("SELECT %(s)s AS s", {"s": "it's"})
            assert cursor.fetchall() == [("it's",)]

    def test_execute_qmark_parameters_rejected(self):
        with _duckdb_cursor() as cursor, pytest.raises(NotSupportedError):
            cursor.execute("SELECT ?", ["'1'"], paramstyle="qmark")
        assert cursor.query_id is None

    def test_execute_result_location_rejected(self):
        with _duckdb_cursor() as cursor, pytest.raises(ProgrammingError, match="result location"):
            cursor.execute("SELECT 1", s3_staging_dir=ENV.s3_staging_dir)
        assert cursor.query_id is None

    def test_execute_unload_rejected(self):
        with (
            _duckdb_cursor(cursor_class=ArrowCursor, unload=True) as cursor,
            pytest.raises(NotSupportedError, match="unload"),
        ):
            cursor.execute("SELECT 1")
        assert cursor.query_id is None
