# Copyright 2017 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib
import copy
import random
import string
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from pyathena.arrow.converter import DefaultArrowTypeConverter
from pyathena.arrow.cursor import ArrowCursor
from pyathena.error import DatabaseError, DataError, ProgrammingError
from pyathena.model import AthenaQueryExecution
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena import DUCKDB_HUGEINT_MAX, DUCKDB_UHUGEINT_MAX, temporal
from tests.pyathena.util import (
    AMBIGUOUS_TIME_ZONE_QUERY,
    CONVERTED_VALUES_QUERY,
    CONVERTED_VALUES_ROW,
    RESULT_FILE_VALUES_QUERY,
    RESULT_STREAM_FRAME_COLUMNS,
    RESULT_STREAM_FRAME_POINT,
    RESULT_STREAM_FRAME_QUERY,
    RESULT_STREAM_FRAME_T_NS,
    RESULT_STREAM_FRAME_TEXT,
    RESULT_STREAM_FRAME_TS_NS,
    connect,
    requires_duckdb,
)


class _UTCTimestampTextConverter(DefaultArrowTypeConverter):
    """Read varchar columns as UTC timestamps."""

    def get_dtype(self, type_, precision=0, scale=0):
        if type_ == "varchar":
            return pa.timestamp("us", tz="UTC")
        return super().get_dtype(type_, precision, scale)


class TestArrowCursor:
    def test_binary_null_vs_empty(self, arrow_cursor):
        # The text column has the name of the binary column, and keeps its own NULL.
        query = """SELECT id, value, label, text_value AS value FROM (VALUES
                    (1, CAST(NULL AS VARBINARY), 'null', CAST(NULL AS VARCHAR)),
                    (2, X'', 'empty', ''),
                    (3, X'00ff275c25', 'comma, quote" and' || chr(10) || 'newline', 'NULL')
                ) AS t(id, value, label, text_value) ORDER BY id"""
        arrow_cursor.execute(query)
        assert arrow_cursor.as_arrow().column(1).to_pylist() == [None, "", "00 ff 27 5c 25"]
        rows = arrow_cursor.fetchall()
        assert [row[:3] for row in rows] == [
            (1, None, "null"),
            (2, b"", "empty"),
            (3, b"\x00\xff'\\%", 'comma, quote" and\nnewline'),
        ]
        assert [row[3] for row in rows] == ["", "", "NULL"]

    def test_multiline_values_across_blocks(self, arrow_cursor):
        # The 50 two-line values of 301 bytes span several 1024-byte blocks.
        arrow_cursor.execute(
            """
            SELECT array_join(repeat('x', 150), '') || chr(10) || array_join(repeat('y', 150), '')
                AS v
            FROM UNNEST(sequence(1, 50)) AS t(i)
            """,
            block_size=1024,
        )
        assert arrow_cursor.fetchall() == [("x" * 150 + "\n" + "y" * 150,)] * 50

    def test_binary_single_null(self, arrow_cursor):
        arrow_cursor.execute("SELECT CAST(NULL AS VARBINARY) AS value")
        assert arrow_cursor.fetchall() == [(None,)]

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            (
                "SELECT x FROM (VALUES 1, NULL, 2) AS t(x) ORDER BY x NULLS FIRST",
                [(None,), (1,), (2,)],
            ),
            # Arrow reads a NULL string from a CSV result as an empty string.
            ("SELECT CAST(NULL AS VARCHAR) AS v", [("",)]),
        ],
    )
    def test_single_column_null(self, arrow_cursor, query, expected):
        arrow_cursor.execute(query)
        assert arrow_cursor.as_arrow().num_rows == len(expected)
        assert arrow_cursor.fetchall() == expected

    def test_temporal_text_null_with_binary(self, arrow_cursor):
        # With a varbinary column, the other text columns read NULL as null and then
        # fill it with an empty string, except the temporal ones.
        table = arrow_cursor.execute(
            """
            SELECT
              CAST(NULL AS TIME(3)) AS time_null
              ,CAST(NULL AS TIME(3) WITH TIME ZONE) AS time_tz_null
              ,CAST(NULL AS TIMESTAMP(3) WITH TIME ZONE) AS tstz_null
              ,CAST(NULL AS VARCHAR) AS varchar_null
              ,CAST(NULL AS VARBINARY) AS varbinary_null
            """
        ).as_arrow()
        assert table.to_pylist() == [
            {
                "time_null": None,
                "time_tz_null": None,
                "tstz_null": None,
                "varchar_null": "",
                "varbinary_null": None,
            }
        ]
        assert arrow_cursor.fetchall() == [(None, None, None, "", None)]

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_arraysize(self, arrow_cursor):
        arrow_cursor.arraysize = 5
        arrow_cursor.execute("SELECT * FROM many_rows LIMIT 20")
        assert len(arrow_cursor.fetchmany()) == 5

    @pytest.mark.parametrize(
        ("arrow_cursor", "unload"),
        [
            pytest.param({"cursor_kwargs": {"unload": False}}, False),
            ({"cursor_kwargs": {"unload": True}}, True),
        ],
        indirect=["arrow_cursor"],
        ids=["csv", "unload"],
    )
    def test_temporal_types(self, arrow_cursor, unload):
        """Temporal values convert as the contract of #1212 defines.

        Types that Arrow cannot represent stay Athena's text.
        """
        types = {"timestamp": pa.timestamp("us"), "date": pa.date32()}
        columns = temporal.columns(unload)
        table = arrow_cursor.execute(temporal.query(unload)).as_arrow()
        assert {field.name: field.type for field in table.schema} == {
            c.name: types.get(c.athena_type, pa.string()) for c in columns
        }
        assert [table.column(c.name)[0].as_py() for c in columns] == [
            c.value if c.athena_type in types else c.text for c in columns
        ]
        row = arrow_cursor.fetchone()
        assert row == temporal.fetched_row(unload)
        assert temporal.zones(row) == temporal.zones(temporal.fetched_row(unload))

    @pytest.mark.parametrize(
        "arrow_cursor", [{"cursor_kwargs": {"unload": True}}], indirect=["arrow_cursor"]
    )
    def test_unload_nested_timestamps(self, arrow_cursor):
        """UNLOAD timestamps, alone and inside arrays, rows, and maps, are microseconds."""
        table = arrow_cursor.execute(temporal.nested_query()).as_arrow().sort_by("id")
        us = pa.timestamp("us")
        assert table.column("ts").type == us
        assert table.column("arr").type.value_type == us
        assert table.column("st").type.field("t").type == us
        assert table.column("*").type.item_type == us
        assert table.column("deep").type.value_type.field("m").type.item_type == us
        assert table.drop_columns("id").to_pydict() == {
            "ts": temporal.NESTED_VALUES,
            "arr": [[v] for v in temporal.NESTED_VALUES],
            "st": [{"t": v} for v in temporal.NESTED_VALUES],
            "*": [[("k", v)] for v in temporal.NESTED_VALUES],
            "deep": [[{"m": [("k", v)]}] for v in temporal.NESTED_VALUES],
        }

    def test_complex(self, arrow_cursor):
        arrow_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,CAST(col_timestamp AS time) AS col_time
              ,col_date
              ,col_binary
              ,col_array
              ,CAST(col_array AS json) AS col_array_json
              ,col_map
              ,CAST(col_map AS json) AS col_map_json
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """
        )
        assert arrow_cursor.description == [
            ("col_boolean", "boolean", None, None, 0, 0, "UNKNOWN"),
            ("col_tinyint", "tinyint", None, None, 3, 0, "UNKNOWN"),
            ("col_smallint", "smallint", None, None, 5, 0, "UNKNOWN"),
            ("col_int", "integer", None, None, 10, 0, "UNKNOWN"),
            ("col_bigint", "bigint", None, None, 19, 0, "UNKNOWN"),
            ("col_float", "float", None, None, 17, 0, "UNKNOWN"),
            ("col_double", "double", None, None, 17, 0, "UNKNOWN"),
            ("col_string", "varchar", None, None, 2147483647, 0, "UNKNOWN"),
            ("col_varchar", "varchar", None, None, 10, 0, "UNKNOWN"),
            ("col_timestamp", "timestamp", None, None, 3, 0, "UNKNOWN"),
            ("col_time", "time", None, None, 3, 0, "UNKNOWN"),
            ("col_date", "date", None, None, 0, 0, "UNKNOWN"),
            ("col_binary", "varbinary", None, None, 1073741824, 0, "UNKNOWN"),
            ("col_array", "array", None, None, 0, 0, "UNKNOWN"),
            ("col_array_json", "json", None, None, 0, 0, "UNKNOWN"),
            ("col_map", "map", None, None, 0, 0, "UNKNOWN"),
            ("col_map_json", "json", None, None, 0, 0, "UNKNOWN"),
            ("col_struct", "row", None, None, 0, 0, "UNKNOWN"),
            ("col_decimal", "decimal", None, None, 10, 1, "UNKNOWN"),
        ]
        assert arrow_cursor.fetchall() == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                datetime(2017, 1, 1, 0, 0, 0),
                datetime(2017, 1, 1, 0, 0, 0).time(),
                datetime(2017, 1, 2).date(),
                b"123",
                "[1, 2]",
                [1, 2],
                "{1=2, 3=4}",
                {"1": 2, "3": 4},
                "{a=1, b=2}",
                Decimal("0.1"),
            )
        ]

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            {
                "cursor_kwargs": {"unload": True},
            },
        ],
        indirect=["arrow_cursor"],
    )
    def test_complex_unload(self, arrow_cursor):
        # NOT_SUPPORTED: Unsupported Hive type: time
        # NOT_SUPPORTED: Unsupported Hive type: json
        arrow_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,col_date
              ,col_binary
              ,col_array
              ,col_map
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """
        )
        assert arrow_cursor.description == [
            ("col_boolean", "boolean", None, None, 0, 0, "NULLABLE"),
            (
                "col_tinyint",
                "tinyint",
                None,
                None,
                3,
                0,
                "NULLABLE",
            ),
            (
                "col_smallint",
                "smallint",
                None,
                None,
                5,
                0,
                "NULLABLE",
            ),
            ("col_int", "integer", None, None, 10, 0, "NULLABLE"),
            ("col_bigint", "bigint", None, None, 19, 0, "NULLABLE"),
            ("col_float", "float", None, None, 17, 0, "NULLABLE"),
            ("col_double", "double", None, None, 17, 0, "NULLABLE"),
            ("col_string", "varchar", None, None, 2147483647, 0, "NULLABLE"),
            ("col_varchar", "varchar", None, None, 2147483647, 0, "NULLABLE"),
            ("col_timestamp", "timestamp", None, None, 3, 0, "NULLABLE"),
            ("col_date", "date", None, None, 0, 0, "NULLABLE"),
            ("col_binary", "varbinary", None, None, 1073741824, 0, "NULLABLE"),
            ("col_array", "array", None, None, 0, 0, "NULLABLE"),
            ("col_map", "map", None, None, 0, 0, "NULLABLE"),
            ("col_struct", "row", None, None, 0, 0, "NULLABLE"),
            ("col_decimal", "decimal", None, None, 10, 1, "NULLABLE"),
        ]
        assert arrow_cursor.fetchall() == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                pd.Timestamp(2017, 1, 1, 0, 0, 0),
                datetime(2017, 1, 2).date(),
                b"123",
                [1, 2],
                [(1, 2), (3, 4)],
                {"a": 1, "b": 2},
                Decimal("0.1"),
            )
        ]

    def test_fetch_no_data(self, offline_connection):
        with offline_connection.cursor(ArrowCursor) as arrow_cursor:
            pytest.raises(ProgrammingError, arrow_cursor.as_arrow)
            pytest.raises(ProgrammingError, arrow_cursor.as_polars)

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_as_arrow(self, arrow_cursor):
        table = arrow_cursor.execute("SELECT * FROM one_row").as_arrow()
        assert table.shape[0] == 1
        assert table.shape[1] == 1
        assert list(zip(*table.to_pydict().values(), strict=False)) == [(1,)]

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_many_as_arrow(self, arrow_cursor):
        table = arrow_cursor.execute("SELECT * FROM many_rows").as_arrow()
        assert table.shape[0] == 10000
        assert table.shape[1] == 1
        assert list(zip(*table.to_pydict().values(), strict=False)) == [(i,) for i in range(10000)]

    def test_complex_as_arrow(self, arrow_cursor):
        table = arrow_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,CAST(col_timestamp AS time) AS col_time
              ,col_date
              ,col_binary
              ,col_array
              ,CAST(col_array AS json) AS col_array_json
              ,col_map
              ,CAST(col_map AS json) AS col_map_json
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """
        ).as_arrow()
        assert table.shape[0] == 1
        assert table.shape[1] == 19
        assert table.schema == pa.schema(
            [
                pa.field("col_boolean", pa.bool_()),
                pa.field("col_tinyint", pa.int8()),
                pa.field("col_smallint", pa.int16()),
                pa.field("col_int", pa.int32()),
                pa.field("col_bigint", pa.int64()),
                pa.field("col_float", pa.float32()),
                pa.field("col_double", pa.float64()),
                pa.field("col_string", pa.string()),
                pa.field("col_varchar", pa.string()),
                pa.field("col_timestamp", pa.timestamp("us")),
                pa.field("col_time", pa.string()),
                pa.field("col_date", pa.date32()),
                pa.field("col_binary", pa.string()),
                pa.field("col_array", pa.string()),
                pa.field("col_array_json", pa.string()),
                pa.field("col_map", pa.string()),
                pa.field("col_map_json", pa.string()),
                pa.field("col_struct", pa.string()),
                pa.field("col_decimal", pa.string()),
            ]
        )
        assert list(zip(*table.to_pydict().values(), strict=False)) == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                datetime(2017, 1, 1, 0, 0, 0),
                "00:00:00.000",
                datetime(2017, 1, 2).date(),
                "31 32 33",
                "[1, 2]",
                "[1,2]",
                "{1=2, 3=4}",
                '{"1":2,"3":4}',
                "{a=1, b=2}",
                "0.1",
            )
        ]

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            {
                "cursor_kwargs": {"unload": True},
            },
        ],
        indirect=["arrow_cursor"],
    )
    def test_complex_unload_as_arrow(self, arrow_cursor):
        # NOT_SUPPORTED: Unsupported Hive type: time
        # NOT_SUPPORTED: Unsupported Hive type: json
        table = arrow_cursor.execute(
            """
            SELECT
              col_boolean
              ,col_tinyint
              ,col_smallint
              ,col_int
              ,col_bigint
              ,col_float
              ,col_double
              ,col_string
              ,col_varchar
              ,col_timestamp
              ,col_date
              ,col_binary
              ,col_array
              ,col_map
              ,col_struct
              ,col_decimal
            FROM one_row_complex
            """
        ).as_arrow()
        assert table.shape[0] == 1
        assert table.shape[1] == 16
        assert table.schema == pa.schema(
            [
                pa.field("col_boolean", pa.bool_()),
                pa.field("col_tinyint", pa.int8()),
                pa.field("col_smallint", pa.int16()),
                pa.field("col_int", pa.int32()),
                pa.field("col_bigint", pa.int64()),
                pa.field("col_float", pa.float32()),
                pa.field("col_double", pa.float64()),
                pa.field("col_string", pa.string()),
                pa.field("col_varchar", pa.string()),
                pa.field("col_timestamp", pa.timestamp("us")),
                pa.field("col_date", pa.date32()),
                pa.field("col_binary", pa.binary()),
                pa.field("col_array", pa.list_(pa.field("array_element", pa.int32()))),
                pa.field("col_map", pa.map_(pa.int32(), pa.field("entries", pa.int32()))),
                pa.field(
                    "col_struct",
                    pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.int32())]),
                ),
                pa.field("col_decimal", pa.decimal128(10, 1)),
            ]
        )
        assert list(zip(*table.to_pydict().values(), strict=False)) == [
            (
                True,
                127,
                32767,
                2147483647,
                9223372036854775807,
                0.5,
                0.25,
                "a string",
                "varchar",
                pd.Timestamp(2017, 1, 1, 0, 0, 0),
                datetime(2017, 1, 2).date(),
                b"123",
                [1, 2],
                [(1, 2), (3, 4)],
                {"a": 1, "b": 2},
                Decimal("0.1"),
            )
        ]

    def test_as_polars(self, arrow_cursor):
        df = arrow_cursor.execute(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(k, s) ORDER BY k"
        ).as_polars()
        assert df.to_dicts() == [{"k": 1, "s": "a"}, {"k": 2, "s": "b"}]

    def test_cancel(self, arrow_cursor):
        # GH-1687: cancel from another thread once the query has started, as a
        # start request can be retried for longer than any fixed delay.
        started = threading.Event()

        def cancel(c):
            started.wait()
            c.cancel()

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(cancel, arrow_cursor)
            try:
                pytest.raises(
                    DatabaseError,
                    lambda: arrow_cursor.execute(
                        """
                        SELECT a.a * rand(), b.a * rand()
                        FROM many_rows a
                        CROSS JOIN many_rows b
                        """,
                        on_start_query_execution=lambda _: started.set(),
                    ),
                )
            finally:
                # Release the thread if the query never started, and report what
                # the cancellation raised even when execute() did not raise.
                started.set()
                future.result()

    def test_closed(self, arrow_cursor):
        """GH-1207: a closed cursor rejects operations."""
        arrow_cursor.execute("SELECT * FROM one_row")
        arrow_cursor.close()

        with pytest.raises(ProgrammingError):
            arrow_cursor.execute("SELECT * FROM one_row")
        with pytest.raises(ProgrammingError):
            arrow_cursor.as_arrow()
        with pytest.raises(ProgrammingError):
            arrow_cursor.as_polars()

    def test_execute_interrupted_in_start_callback(self, arrow_cursor):
        """GH-1207: an interrupt in on_start_query_execution stops the query."""
        client = arrow_cursor.connection.client
        reported = []

        def on_start_query_execution(query_id):
            reported.append(query_id)
            raise KeyboardInterrupt

        with (
            patch.object(client, "stop_query_execution", wraps=client.stop_query_execution) as stop,
            pytest.raises(KeyboardInterrupt),
        ):
            arrow_cursor.execute(
                "SELECT * FROM one_row", on_start_query_execution=on_start_query_execution
            )

        stop.assert_called_once_with(QueryExecutionId=reported[0])

    def test_no_ops(self, offline_connection):
        conn = offline_connection
        cursor = conn.cursor(ArrowCursor)
        cursor.close()
        conn.close()

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_show_columns(self, arrow_cursor):
        arrow_cursor.execute("SHOW COLUMNS IN one_row")
        assert arrow_cursor.description == [("field", "string", None, None, 0, 0, "UNKNOWN")]
        assert arrow_cursor.fetchall() == [("number_of_rows      ",)]

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_empty_result(self, arrow_cursor):
        table = "test_arrow_cursor_empty_result_" + "".join(
            random.choices(string.ascii_lowercase + string.digits, k=10)
        )
        df = arrow_cursor.execute(
            f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS
            {ENV.schema}.{table} (number_of_rows INT)
            ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
            LINES TERMINATED BY '\n' STORED AS TEXTFILE
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{table}/'
            """
        ).as_arrow()
        assert df.shape[0] == 0
        assert df.shape[1] == 0

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            {
                "cursor_kwargs": {"unload": True},
            },
        ],
        indirect=["arrow_cursor"],
    )
    def test_empty_result_unload(self, arrow_cursor):
        table = arrow_cursor.execute(
            """
            SELECT * FROM one_row LIMIT 0
            """
        ).as_arrow()
        assert table.shape[0] == 0
        assert table.shape[1] == 0

    def test_ctas(self, arrow_cursor):
        table_name = f"test_ctas_arrow_{''.join(random.choices(string.ascii_lowercase, k=10))}"
        location = f"{ENV.s3_staging_dir}{ENV.schema}/{table_name}/"
        arrow_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{table_name}
            WITH (
                format='PARQUET',
                external_location='{location}'
            ) AS SELECT a FROM many_rows LIMIT 1
            """
        )
        assert arrow_cursor.description == [("rows", "bigint", None, None, 19, 0, "UNKNOWN")]
        # CTAS returns affected row count via rowcount, not via fetchone()
        assert arrow_cursor.rowcount == 1
        assert arrow_cursor.fetchone() is None

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_executemany(self, arrow_cursor, empty_table):
        rows = [(1, "foo"), (2, "bar"), (3, "jim o'rourke")]
        arrow_cursor.executemany(
            f"INSERT INTO {empty_table} (a, b) VALUES (%(a)d, %(b)s)",
            [{"a": a, "b": b} for a, b in rows],
        )
        arrow_cursor.execute(f"SELECT * FROM {empty_table}")
        assert sorted(arrow_cursor.fetchall()) == list(rows)

    @pytest.mark.parametrize(
        "arrow_cursor",
        [{"cursor_kwargs": {"unload": False}}, {"cursor_kwargs": {"unload": True}}],
        indirect=["arrow_cursor"],
    )
    def test_executemany_fetch(self, arrow_cursor):
        arrow_cursor.executemany("SELECT %(x)d AS x FROM one_row", [{"x": i} for i in range(1, 2)])
        # Operations that have result sets are not allowed with executemany.
        pytest.raises(ProgrammingError, arrow_cursor.fetchall)
        pytest.raises(ProgrammingError, arrow_cursor.fetchmany)
        pytest.raises(ProgrammingError, arrow_cursor.fetchone)
        pytest.raises(ProgrammingError, arrow_cursor.as_arrow)
        pytest.raises(ProgrammingError, arrow_cursor.as_polars)

    def test_iceberg_table(self, arrow_cursor):
        iceberg_table = "test_iceberg_table_arrow_cursor"
        arrow_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{iceberg_table} (
              id INT,
              col1 STRING
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{iceberg_table}/'
            tblproperties('table_type'='ICEBERG')
            """
        )
        arrow_cursor.execute(
            f"""
            INSERT INTO {ENV.schema}.{iceberg_table} (id, col1)
            VALUES (1, 'test1'), (2, 'test2')
            """
        )
        arrow_cursor.execute(
            f"""
            SELECT COUNT(*) FROM {ENV.schema}.{iceberg_table}
            """
        )
        assert arrow_cursor.fetchall() == [(2,)]

        arrow_cursor.execute(
            f"""
            UPDATE {ENV.schema}.{iceberg_table}
            SET col1 = 'test1_update'
            WHERE id = 1
            """
        )
        arrow_cursor.execute(
            f"""
            SELECT col1
            FROM {ENV.schema}.{iceberg_table}
            WHERE id = 1
            """
        )
        assert arrow_cursor.fetchall() == [("test1_update",)]

        arrow_cursor.execute(
            f"""
            CREATE TABLE {ENV.schema}.{iceberg_table}_merge (
              id INT,
              col1 STRING
            )
            LOCATION '{ENV.s3_staging_dir}{ENV.schema}/{iceberg_table}_merge/'
            tblproperties('table_type'='ICEBERG')
            """
        )
        arrow_cursor.execute(
            f"""
            INSERT INTO {ENV.schema}.{iceberg_table}_merge (id, col1)
            VALUES (1, 'foobar')
            """
        )
        arrow_cursor.execute(
            f"""
            MERGE INTO {ENV.schema}.{iceberg_table} AS t1
            USING {ENV.schema}.{iceberg_table}_merge AS t2
              ON t1.id = t2.id
            WHEN MATCHED
              THEN UPDATE SET col1 = t2.col1
            """
        )
        arrow_cursor.execute(
            f"""
            SELECT col1
            FROM {ENV.schema}.{iceberg_table}
            WHERE id = 1
            """
        )
        assert arrow_cursor.fetchall() == [("foobar",)]

        arrow_cursor.execute(
            f"""
            VACUUM {ENV.schema}.{iceberg_table}
            """
        )

        arrow_cursor.execute(
            f"""
            DELETE FROM {ENV.schema}.{iceberg_table}
            WHERE id = 2
            """
        )
        arrow_cursor.execute(
            f"""
            SELECT COUNT(*) FROM {ENV.schema}.{iceberg_table}
            """
        )
        assert arrow_cursor.fetchall() == [(1,)]

    def test_execute_with_callback(self, arrow_cursor):
        """Test that callback is invoked with query_id when on_start_query_execution is provided."""
        callback_results = []

        def test_callback(query_id: str):
            callback_results.append(query_id)

        arrow_cursor.execute("SELECT 1", on_start_query_execution=test_callback)

        assert len(callback_results) == 1
        assert callback_results[0] == arrow_cursor.query_id
        assert arrow_cursor.query_id is not None

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            {"cursor_kwargs": {"unload": False}},
            {"cursor_kwargs": {"unload": True}},
        ],
        indirect=["arrow_cursor"],
    )
    def test_null_vs_empty_string(self, arrow_cursor):
        """
        Test NULL vs empty string handling in ArrowCursor.

        Without unload (CSV): Cannot distinguish NULL from empty string (both become '').
        With unload (Parquet): Properly distinguishes NULL from empty string.

        See docs/null_handling.rst for details.
        """
        query = """
        SELECT * FROM (
            VALUES
                (1, '', 'empty_string'),
                (2, CAST(NULL AS VARCHAR), 'null_value'),
                (3, 'hello', 'normal_string'),
                (4, 'N/A', 'na_string'),
                (5, 'NULL', 'null_string_literal')
        ) AS t(id, value, description)
        ORDER BY id
        """
        table = arrow_cursor.execute(query).as_arrow()
        value_col = table.column("value")
        values = value_col.to_pylist()

        if arrow_cursor._unload:
            # With unload (Parquet): NULL and empty string are properly distinguished
            assert values[0] == ""  # Empty string
            assert values[1] is None  # NULL is None
            assert value_col.null_count == 1
        else:
            # Without unload (CSV): Both NULL and empty string become empty string
            assert values[0] == ""  # Empty string
            assert values[1] == ""  # NULL also becomes empty string
            assert value_col.null_count == 0

        # Normal strings are always preserved correctly
        assert values[2] == "hello"
        assert values[3] == "N/A"
        assert values[4] == "NULL"

    @pytest.mark.usefixtures("aws_test_schema")
    def test_fetch_converts_each_value_once(self):
        """The fetch methods call the converter once per value, after a set() too."""
        calls = []
        converter = DefaultArrowTypeConverter()
        with (
            contextlib.closing(connect()) as conn,
            conn.cursor(ArrowCursor, converter=converter) as cursor,
        ):
            cursor.execute("SELECT * FROM (VALUES 'a', 'b') AS t(v) ORDER BY v")
            converter.set("varchar", lambda value: calls.append(value) or value)
            assert cursor.fetchall() == [("a",), ("b",)]
        assert calls == ["a", "b"]

    @pytest.mark.usefixtures("aws_test_schema")
    def test_timestamp_dtype_of_text_column(self):
        # Only Athena timestamp columns are read as text and cut to their unit; a
        # varchar column that a converter reads as a timestamp keeps its offset.
        with (
            contextlib.closing(connect()) as conn,
            conn.cursor(ArrowCursor, converter=_UTCTimestampTextConverter()) as cursor,
        ):
            cursor.execute("SELECT '2024-01-02 03:04:05.123456+02:00' AS v")
            assert cursor.as_arrow().column("v").to_pylist() == [
                datetime(2024, 1, 2, 1, 4, 5, 123456, tzinfo=UTC)
            ]

    @requires_duckdb
    def test_duckdb_null_hugeint(self):
        # HUGEINT and UHUGEINT are read as text; NULL stays NULL in the Arrow table.
        with (
            contextlib.closing(connect(work_group=ENV.duckdb_work_group)) as conn,
            conn.cursor(ArrowCursor) as cursor,
        ):
            cursor.execute(
                "SELECT * FROM (VALUES (1::HUGEINT, 1::UHUGEINT), (NULL, NULL)) AS t(n, u) "
                "ORDER BY n NULLS LAST",
                # The CSV of the GetQueryResults text, which "auto" does not read.
                result_fetcher="GetQueryResults",
            )
            table = cursor.as_arrow()
            assert [table.column(c).to_pylist() for c in ("n", "u")] == [["1", None]] * 2

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            pytest.param({}, id="default"),
            pytest.param(
                {"work_group": ENV.managed_work_group, "s3_staging_dir": ""},
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["arrow_cursor"],
    )
    def test_fetch_all_rows(self, arrow_cursor):
        arrow_cursor.execute(
            """
            SELECT
              1 AS col
              ,CAST('12:34:56' AS TIME) AS col_time
              ,X'0102' AS col_varbinary
              ,json_parse('{"a": 1}') AS col_json
              ,CAST('{"a": 1}' AS JSON) AS col_json_string
              ,CAST(NULL AS JSON) AS col_json_null
              ,CAST(NULL AS TIME) AS col_time_null
            UNION ALL
            SELECT
              2, CAST('12:34:56' AS TIME), X'0102', json_parse('[1, "x"]'), json_parse('"s"'), NULL,
              NULL
            ORDER BY col
            """
        )
        assert arrow_cursor.fetchall() == [
            (
                1,
                datetime(2017, 1, 1, 12, 34, 56).time(),
                b"\x01\x02",
                {"a": 1},
                '{"a": 1}',
                None,
                None,
            ),
            (2, datetime(2017, 1, 1, 12, 34, 56).time(), b"\x01\x02", [1, "x"], "s", None, None),
        ]
        assert arrow_cursor.as_arrow().schema.field("col_json").type == pa.string()

        arrow_cursor.execute(CONVERTED_VALUES_QUERY)
        assert arrow_cursor.fetchall() == [CONVERTED_VALUES_ROW]
        # An Arrow time type has no time zone, so the table keeps the text.
        assert arrow_cursor.as_arrow().column("col_time_tz").to_pylist() == ["12:34:56.789+09:00"]
        assert arrow_cursor.as_arrow().column("col_timestamp_tz").to_pylist() == [
            "2024-02-29 23:59:58.123 +05:30"
        ]

    def test_ambiguous_time_zone_value(self, arrow_cursor):
        """Fetch methods raise DataError for a local time that its zone repeats.

        The table keeps the text, as for every TIMESTAMP WITH TIME ZONE value.
        """
        arrow_cursor.execute(AMBIGUOUS_TIME_ZONE_QUERY)
        with pytest.raises(DataError, match=r"^Column 'col_timestamp_tz': .* is ambiguous"):
            arrow_cursor.fetchall()

    @pytest.mark.skipif(not ENV.managed_work_group, reason="AWS_ATHENA_MANAGED_WORKGROUP not set")
    @pytest.mark.usefixtures("aws_test_schema")
    def test_managed_results_match_result_file(self):
        """Managed results have the types and values of the CSV result file.

        The cursor's converter applies to them, including a custom one.
        """
        results = []
        for kwargs in ({}, {"work_group": ENV.managed_work_group, "s3_staging_dir": ""}):
            converter = DefaultArrowTypeConverter()
            converter.set("varchar", lambda value: value.upper() if value else value)
            with (
                contextlib.closing(connect(**kwargs)) as conn,
                conn.cursor(ArrowCursor, converter=converter) as cursor,
            ):
                cursor.execute(RESULT_FILE_VALUES_QUERY)
                results.append((cursor.as_arrow(), cursor.fetchall()))
        (table, rows), (managed_table, managed_rows) = results
        assert managed_table.schema == table.schema
        assert managed_table.equals(table)
        assert managed_rows == rows
        assert rows[0][1] == 'A,"B"\nC'
        assert table.schema.field("col_timestamp_6").type == pa.timestamp("us")
        # Fractions finer than microseconds are truncated.
        assert (rows[0][5], rows[0][13]) == (datetime(2020, 1, 2, 3, 4, 5, 123456),) * 2

    @pytest.mark.parametrize(
        "arrow_cursor",
        [
            pytest.param({}, id="default"),
            pytest.param(
                {"work_group": ENV.managed_work_group, "s3_staging_dir": ""},
                id="managed",
                marks=pytest.mark.skipif(
                    not ENV.managed_work_group,
                    reason="AWS_ATHENA_MANAGED_WORKGROUP not set",
                ),
            ),
        ],
        indirect=["arrow_cursor"],
    )
    def test_duplicate_column_names(self, arrow_cursor):
        """Columns with the same name keep their own types, as do their timestamps and NULLs."""
        arrow_cursor.execute(
            "SELECT 1 AS x, 2 AS x, CAST('01:02:03' AS TIME) AS x, 'a' AS y, "
            "json_parse('[1]') AS j, 'b' AS j, CAST('12:34:56' AS TIME) AS t, "
            "CAST('01:02:03' AS TIME) AS t, "
            "CAST('2020-01-02 03:04:05.123456789' AS TIMESTAMP(9)) AS x, "
            "CAST(NULL AS TIMESTAMP) AS x"
        )
        assert arrow_cursor.fetchall() == [
            (
                1,
                2,
                datetime(2017, 1, 1, 1, 2, 3).time(),
                "a",
                [1],
                "b",
                datetime(2017, 1, 1, 12, 34, 56).time(),
                datetime(2017, 1, 1, 1, 2, 3).time(),
                datetime(2020, 1, 2, 3, 4, 5, 123456),
                None,
            )
        ]
        assert arrow_cursor.as_arrow().column_names == [
            "x",
            "x",
            "x",
            "y",
            "j",
            "j",
            "t",
            "t",
            "x",
            "x",
        ]

    def test_duplicate_column_names_with_newline(self, arrow_cursor):
        """Columns with the same name keep their own types, with a newline in the name."""
        arrow_cursor.execute('SELECT 1 AS "a\nb", CAST(\'01:02:03\' AS TIME) AS "a\nb"')
        assert arrow_cursor.fetchall() == [(1, datetime(2017, 1, 1, 1, 2, 3).time())]
        assert arrow_cursor.as_arrow().column_names == ["a\nb", "a\nb"]

    @pytest.mark.parametrize(
        "execute_kwargs",
        [
            {},
            {
                "connect_timeout": 3.0,
                "request_timeout": 4.0,
                "s3_filesystem_kwargs": {"endpoint_override": "s3.internal:443"},
            },
        ],
    )
    def test_read_options(self, execute_kwargs):
        """The cursor's read options reach the result set, and execute() overrides them.

        No AWS calls; the query and its result set are mocked.
        """
        cursor_kwargs = {
            "connect_timeout": 1.0,
            "request_timeout": 2.0,
            "s3_filesystem_kwargs": {"scheme": "http"},
        }
        expected = copy.deepcopy({**cursor_kwargs, **execute_kwargs})
        query_execution = MagicMock(state=AthenaQueryExecution.STATE_SUCCEEDED)
        cursor = ArrowCursor(
            connection=MagicMock(),
            converter=MagicMock(),
            formatter=MagicMock(),
            retry_config=RetryConfig(),
            **cursor_kwargs,
        )
        with (
            patch.object(ArrowCursor, "_execute_query", return_value="query_id"),
            patch.object(ArrowCursor, "_poll", return_value=query_execution),
            patch("pyathena.arrow.cursor.AthenaArrowResultSet") as result_set_class,
        ):
            # The cursor keeps a copy of the caller's options.
            cursor_kwargs["s3_filesystem_kwargs"]["scheme"] = "https"
            cursor.execute("SELECT 1", **execute_kwargs)
        kwargs = result_set_class.call_args.kwargs
        assert {key: kwargs[key] for key in expected} == expected


class TestArrowCursorAthenaDuckDB:
    @requires_duckdb
    def test_get_query_result_stream(self):
        with (
            contextlib.closing(connect(work_group=ENV.duckdb_work_group)) as conn,
            conn.cursor(ArrowCursor) as cursor,
        ):
            cursor.execute(RESULT_STREAM_FRAME_QUERY, result_fetcher="GetQueryResultStream")
            table = cursor.as_arrow()
            df = cursor.as_polars()
            row = dict(zip(RESULT_STREAM_FRAME_COLUMNS, cursor.fetchone(), strict=True))
        assert table.column_names == RESULT_STREAM_FRAME_COLUMNS
        types = dict(zip(table.column_names, table.schema.types, strict=True))
        assert types["l"].value_type == pa.decimal256(39, 0)
        assert types["st"].field("u").type == pa.string()
        assert types["m"].item_type == pa.decimal256(39, 0)
        assert {k: v for k, v in types.items() if k not in ("l", "st", "m")} == {
            "bo": pa.bool_(),
            "n": pa.int32(),
            "hi": pa.decimal256(39, 0),
            "uhi": pa.decimal256(39, 0),
            "dec": pa.decimal128(10, 2),
            "dt": pa.date32(),
            "ts": pa.timestamp("us"),
            "tstz": pa.timestamp("us", tz="UTC"),
            **dict.fromkeys(RESULT_STREAM_FRAME_TEXT, pa.string()),
            "iv": pa.month_day_nano_interval(),
            "g": pa.binary(),
            "ts_ns": pa.timestamp("ns"),
            "t_ns": pa.time64("ns"),
        }
        assert table.column("ts_ns").cast(pa.int64()).to_pylist() == [RESULT_STREAM_FRAME_TS_NS]
        assert table.column("t_ns").cast(pa.int64()).to_pylist() == [RESULT_STREAM_FRAME_T_NS]
        # The fetch methods return the nanosecond values as DuckDB's text.
        assert (row["ts_ns"], row["t_ns"]) == (
            "2024-01-02 03:04:05.123456789",
            "00:00:00.000000001",
        )
        nanosecond_columns = ("ts_ns", "t_ns")
        assert [
            {k: v for k, v in r.items() if k not in nanosecond_columns} for r in table.to_pylist()
        ] == [
            {
                "bo": True,
                "n": None,
                "hi": Decimal(DUCKDB_HUGEINT_MAX),
                "uhi": Decimal(DUCKDB_UHUGEINT_MAX),
                "dec": Decimal("12.34"),
                "dt": date(2024, 1, 2),
                "ts": datetime(2024, 1, 2, 3, 4, 5, 123456),
                "tstz": datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
                **RESULT_STREAM_FRAME_TEXT,
                "iv": pa.MonthDayNano([14, 3, 14706789000000]),
                "g": RESULT_STREAM_FRAME_POINT,
                "l": [Decimal(1), None],
                "st": {"u": RESULT_STREAM_FRAME_TEXT["u"], "b": True},
                "m": [("k", Decimal(1))],
            }
        ]
        # The DataFrame of as_polars() has the types of PolarsCursor.
        assert (df.schema["hi"], df.schema["uhi"], df.schema["iv"], df.schema["l"]) == (
            pl.Int128,
            pl.UInt128,
            pl.String,
            pl.List(pl.Int128),
        )
        assert df.row(0, named=True)["iv"] == "1 year 2 months 3 days 04:05:06.789"
