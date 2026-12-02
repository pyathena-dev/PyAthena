# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib
from urllib.parse import quote, quote_plus

from sqlalchemy.testing.plugin.pytestplugin import *  # noqa: F403
from sqlalchemy.testing.plugin.pytestplugin import (
    pytest_sessionstart as sqlalchemy_pytest_sessionstart,
)
from sqlalchemy.testing.provision import (
    configure_follower,
    create_db,
    drop_db,
    temp_table_keyword_args,
)

from pyathena.engine import ATHENA_ENGINE_VERSION_3
from tests import ASYNC_SQLALCHEMY_CONNECTION_STRING, ENV, SQLALCHEMY_CONNECTION_STRING


def pytest_sessionstart(session):
    # --dburi selects the target: "async" for the async dialect, "duckdb" for
    # the Athena DuckDB workgroup.
    target = session.config.getoption("--dburi", None)
    use_async = target == ["async"]
    base_conn_str = (
        ASYNC_SQLALCHEMY_CONNECTION_STRING if use_async else SQLALCHEMY_CONNECTION_STRING
    )
    conn_str = base_conn_str + "&tblproperties=" + quote_plus("'table_type'='ICEBERG'")
    if target == ["duckdb"]:
        assert ENV.duckdb_work_group, "AWS_ATHENA_DUCKDB_WORKGROUP is required for --dburi duckdb"
        # engine_version spares each engine of the suite a GetWorkGroup request.
        conn_str += f"&work_group={ENV.duckdb_work_group}&engine_version=DuckDB"
    elif session.config.option.collectonly:
        # The suite's engines connect while the tests are collected, and the
        # dialect asks GetWorkGroup for the engine. Collecting runs no query, so
        # name the engine instead, which keeps a collection without AWS working.
        conn_str += "&engine_version=" + quote(ATHENA_ENGINE_VERSION_3)
    session.config.option.dburi = [
        conn_str.format(
            region_name=ENV.region_name,
            schema_name=ENV.schema,
            s3_staging_dir=ENV.s3_staging_dir,
            location=ENV.s3_staging_dir,
        )
    ]
    sqlalchemy_pytest_sessionstart(session)


@create_db.for_db("awsathena")
def _awsathena_create_db(cfg, eng, ident):
    with eng.begin() as conn, contextlib.suppress(Exception):
        _awsathena_drop_db(cfg, conn, ident)

    with eng.begin() as conn:
        # Athena engine version 3 and Athena DuckDB both accept CREATE SCHEMA.
        conn.exec_driver_sql(f"CREATE SCHEMA {ident}")
        conn.exec_driver_sql(f"CREATE SCHEMA {ident}_test_schema")
        conn.exec_driver_sql(f"CREATE SCHEMA {ident}_test_schema_2")


@drop_db.for_db("awsathena")
def _awsathena_drop_db(cfg, eng, ident):
    with eng.begin() as conn:
        for name in (ident, f"{ident}_test_schema", f"{ident}_test_schema_2"):
            conn.exec_driver_sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")


@configure_follower.for_db("awsathena")
def _awsathena_configure_follower(config, ident):
    config.test_schema = f"{ident}_test_schema"
    config.test_schema_2 = f"{ident}_test_schema_2"


@temp_table_keyword_args.for_db("awsathena")
def _awsathena_temp_table_keyword_args(cfg, eng):
    return {"prefixes": ["TEMPORARY"]}
