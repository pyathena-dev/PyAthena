# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT
import io
import sys
from decimal import Decimal
from unittest.mock import MagicMock, patch

import polars as pl
import pyarrow as pa
import pytest

from pyathena.arrow.converter import DefaultArrowTypeConverter
from pyathena.arrow.cursor import ArrowCursor
from pyathena.arrow.result_set import AthenaArrowResultSet, AthenaArrowResultSetMetadataReader
from pyathena.connection import Connection
from pyathena.error import OperationalError, ProgrammingError
from pyathena.model import AthenaQueryExecution
from pyathena.util import RetryConfig
from tests.pyathena.util import (
    STSResponder,
    answered_result_stream,
    placeholder_connection,
    query_results_response,
    result_stream_data,
)


def _csv_result_connection():
    """Return a mocked connection whose query has a 4-byte CSV result file of one column.

    Returns:
        The connection.
    """
    connection = MagicMock()
    connection.client.get_query_results.return_value = query_results_response([("a", "integer")])
    connection.s3_client.head_object.return_value = {"ContentLength": 4}
    return connection


class TestAthenaArrowResultSet:
    def test_fetch_after_close(self):
        """GH-1207: the fetches and table methods of a closed result set raise.

        No AWS calls; the metadata read and the result table are mocked.
        """
        with (
            patch.object(AthenaArrowResultSet, "_load_metadata"),
            patch.object(AthenaArrowResultSetMetadataReader, "_create_s3_file_system"),
            patch.object(
                AthenaArrowResultSet, "_as_arrow", return_value=pa.table({"a": [1, 2, 3]})
            ),
        ):
            result_set = AthenaArrowResultSet(
                connection=MagicMock(),
                converter=DefaultArrowTypeConverter(),
                query_execution=MagicMock(
                    state=AthenaQueryExecution.STATE_SUCCEEDED,
                    output_location="s3://bucket/query.csv",
                ),
                arraysize=1,
                retry_config=RetryConfig(),
            )
        assert result_set.fetchone() == (1,)
        result_set.close()
        for fetch in (
            result_set.fetchone,
            result_set.fetchmany,
            result_set.fetchall,
            result_set.as_arrow,
            result_set.as_polars,
        ):
            with pytest.raises(ProgrammingError):
                fetch()

    def test_csv_file_closed_when_stream_fails(self):
        """The CSV result file is closed when reading it cannot start, as when HEAD fails.

        No AWS calls; the Athena and S3 clients and pyarrow's S3 filesystem are mocked.
        """
        connection = _csv_result_connection()
        with patch("pyarrow.fs.S3FileSystem") as file_system:
            file = file_system.return_value.open_input_file.return_value
            file.size.side_effect = OSError("HEAD failed")
            with pytest.raises(OperationalError):
                AthenaArrowResultSet(
                    connection=connection,
                    converter=DefaultArrowTypeConverter(),
                    query_execution=MagicMock(
                        state=AthenaQueryExecution.STATE_SUCCEEDED,
                        output_location="s3://bucket/query.csv",
                        substatement_type="SELECT",
                    ),
                    arraysize=1,
                    retry_config=RetryConfig(),
                )
        assert file.close.called

    @pytest.mark.parametrize("method", ["fetchone", "fetchmany", "fetchall", "iter", "mixed"])
    @pytest.mark.parametrize(
        ("chunks", "expected"),
        [
            ([[1, 2, 3], [], [4]], [1, 2, 3, 4]),
            ([[], [1, 2]], [1, 2]),
            ([[1], [], [], [2]], [1, 2]),
        ],
        ids=["middle", "leading", "consecutive"],
    )
    def test_fetch_across_empty_batches(self, method, chunks, expected):
        """Empty record batches before or between others do not end the fetches.

        A table read from result files that include an empty one has such
        batches; the fetches used to stop at the first one. to_batches() yields
        no empty batch after the last rows. The fetch methods can be mixed, and
        return nothing after the last row. No AWS calls; the metadata read
        and the result table are mocked.
        """
        table = pa.concat_tables([pa.table({"a": pa.array(chunk, pa.int64())}) for chunk in chunks])
        with (
            patch.object(AthenaArrowResultSet, "_load_metadata"),
            patch.object(AthenaArrowResultSetMetadataReader, "_create_s3_file_system"),
            patch.object(AthenaArrowResultSet, "_as_arrow", return_value=table),
        ):
            result_set = AthenaArrowResultSet(
                connection=MagicMock(),
                converter=DefaultArrowTypeConverter(),
                query_execution=MagicMock(
                    state=AthenaQueryExecution.STATE_SUCCEEDED,
                    output_location="s3://bucket/query.csv",
                ),
                arraysize=2,
                retry_config=RetryConfig(),
            )
        assert 0 in [batch.num_rows for batch in table.to_batches(2)]
        if method == "fetchone":
            rows = list(iter(result_set.fetchone, None))
        elif method == "fetchmany":
            rows = result_set.fetchmany(10)
        elif method == "fetchall":
            rows = result_set.fetchall()
        elif method == "iter":
            rows = list(result_set)
        else:
            rows = result_set.fetchmany(2)
            row = result_set.fetchone()
            assert row == ((expected[2],) if len(expected) > 2 else None)
            if row is not None:
                rows.append(row)
            rows += result_set.fetchall()
        assert rows == [(value,) for value in expected]
        assert result_set.rownumber == len(expected)
        assert result_set.fetchmany() == []
        assert result_set.fetchall() == []
        assert result_set.fetchone() is None

    def test_s3_filesystem_kwargs_reach_the_filesystem(self):
        """The result set's S3 filesystem takes the given keyword arguments.

        No AWS calls; the Athena and S3 clients and pyarrow's S3 filesystem are mocked.
        """
        with patch("pyarrow.fs.S3FileSystem") as file_system:
            file = file_system.return_value.open_input_file.return_value
            file.size.side_effect = OSError("HEAD failed")
            with pytest.raises(OperationalError):
                AthenaArrowResultSet(
                    connection=_csv_result_connection(),
                    converter=DefaultArrowTypeConverter(),
                    query_execution=MagicMock(
                        state=AthenaQueryExecution.STATE_SUCCEEDED,
                        output_location="s3://bucket/query.csv",
                        substatement_type="SELECT",
                    ),
                    arraysize=1,
                    retry_config=RetryConfig(),
                    s3_filesystem_kwargs={"endpoint_override": "s3.internal:443"},
                )
        assert file_system.call_args.kwargs["endpoint_override"] == "s3.internal:443"

    @pytest.mark.parametrize("error_type", [TypeError, ValueError])
    def test_csv_read_raises_filesystem_error_as_is(self, error_type):
        """An error creating the S3 filesystem of a CSV read is raised as it is.

        No AWS calls; the Athena and S3 clients are mocked, and pyarrow's
        ``S3FileSystem`` raises one of the errors it raises for invalid arguments.
        """
        error = error_type("invalid S3 filesystem argument")
        with (
            patch("pyarrow.fs.S3FileSystem", side_effect=error),
            pytest.raises(error_type) as raised,
        ):
            AthenaArrowResultSet(
                connection=_csv_result_connection(),
                converter=DefaultArrowTypeConverter(),
                query_execution=MagicMock(
                    state=AthenaQueryExecution.STATE_SUCCEEDED,
                    output_location="s3://bucket/query.csv",
                    substatement_type="SELECT",
                ),
                arraysize=1,
                retry_config=RetryConfig(),
            )
        assert raised.value is error

    @pytest.mark.parametrize(
        ("state", "output_location", "rows"),
        [
            (AthenaQueryExecution.STATE_FAILED, "s3://bucket/query.csv", []),
            (AthenaQueryExecution.STATE_SUCCEEDED, None, [(1,)]),
        ],
        ids=["failed", "managed_results"],
    )
    def test_result_without_file_creates_no_filesystem(self, state, output_location, rows):
        """A result without a result file creates no S3 filesystem, which could fail it.

        Neither a failed query nor managed query result storage, read from the
        ``GetQueryResults`` rows, reads a file. No AWS calls; the Athena client is
        mocked.
        """
        response = query_results_response([("a", "integer")])
        # The header row and one row of the GetQueryResults rows.
        response["ResultSet"]["Rows"] = [
            {"Data": [{"VarCharValue": "a"}]},
            {"Data": [{"VarCharValue": "1"}]},
        ]
        connection = MagicMock()
        connection.client.get_query_results.return_value = response
        with patch.object(
            AthenaArrowResultSetMetadataReader, "_create_s3_file_system"
        ) as create_s3_file_system:
            result_set = AthenaArrowResultSet(
                connection=connection,
                converter=DefaultArrowTypeConverter(),
                query_execution=MagicMock(
                    state=state, output_location=output_location, substatement_type="SELECT"
                ),
                arraysize=1,
                retry_config=RetryConfig(),
            )
            fetched = result_set.fetchall()
        create_s3_file_system.assert_not_called()
        assert result_set.state == state
        assert fetched == rows


class TestAthenaArrowResultSetMetadataReader:
    @pytest.mark.parametrize(
        ("connection_kwargs", "expected_access_key"),
        [
            ({}, "DEFAULTKEY"),
            ({"profile_name": "static"}, "STATICKEY"),
            ({"profile_name": "process"}, "PROCESSKEY"),
            (
                {"profile_name": "process", "role_arn": "arn:aws:iam::123456789012:role/r"},
                "ASIAROLE",
            ),
        ],
        ids=["default", "static", "credential_process", "role_arn"],
    )
    @pytest.mark.usefixtures("offline_aws_config")
    def test_create_s3_file_system_uses_session_credentials(
        self, monkeypatch, tmp_path, connection_kwargs, expected_access_key
    ):
        """The pyarrow filesystem reads with the credentials of the connection's session.

        No AWS calls; the profiles come from temporary config files, and the
        role's STS request is answered locally.
        """
        process = tmp_path / "credential_process.py"
        process.write_text(
            'print(\'{"Version": 1, "AccessKeyId": "PROCESSKEY", "SecretAccessKey": "secret"}\')\n'
        )
        config = tmp_path / "config"
        config.write_text(
            "[default]\naws_access_key_id = DEFAULTKEY\naws_secret_access_key = secret\n"
            "[profile static]\naws_access_key_id = STATICKEY\naws_secret_access_key = secret\n"
            f'[profile process]\ncredential_process = "{sys.executable}" "{process}"\n'
        )
        monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
        sts = None
        if "role_arn" in connection_kwargs:
            sts = STSResponder()
            connection_kwargs = {**connection_kwargs, "botocore_session": sts.botocore_session}
        with Connection(
            region_name="us-east-1", s3_staging_dir="s3://bucket/path/", **connection_kwargs
        ) as connection:
            fs = AthenaArrowResultSetMetadataReader(
                connection, MagicMock(), RetryConfig()
            ).filesystem

        # pyarrow exposes the filesystem options only through its pickle support.
        options = fs.__reduce__()[1][0]
        assert options["access_key"] == expected_access_key
        assert options["secret_key"] == ("secret" if sts is None else "secret_key")
        assert options["role_arn"] == ""
        if sts is not None:
            # The profile's credentials sign the AssumeRole request, and the
            # role's session token reaches the filesystem.
            assert sts.signed_with == ["PROCESSKEY"]
            assert options["session_token"] == "session_token"

    @pytest.mark.parametrize(
        "timeouts",
        [
            {"connect_timeout": 7.0},
            {"request_timeout": 8.0},
            {"connect_timeout": 7.0, "request_timeout": 8.0},
        ],
        ids=["connect_timeout", "request_timeout", "both"],
    )
    @pytest.mark.usefixtures("offline_aws_config")
    def test_s3_filesystem_kwargs(self, timeouts):
        """The S3 filesystem takes the given keyword arguments, over the reader's timeouts.

        A timeout the options leave out is the reader's. No AWS calls; the
        filesystem is only created.
        """
        with placeholder_connection(region_name="us-west-2") as connection:
            fs = AthenaArrowResultSetMetadataReader(
                connection,
                MagicMock(),
                RetryConfig(),
                connect_timeout=3.0,
                request_timeout=4.0,
                s3_filesystem_kwargs={
                    "endpoint_override": "s3.internal:443",
                    "scheme": "http",
                    "proxy_options": "http://proxy:3128",
                    "tls_ca_file_path": "/etc/ssl/ca.pem",
                    **timeouts,
                },
            ).filesystem

        options = fs.__reduce__()[1][0]
        assert {
            key: options[key]
            for key in (
                "endpoint_override",
                "scheme",
                "proxy_options",
                "tls_ca_file_path",
                "connect_timeout",
                "request_timeout",
                "region",
                "access_key",
            )
        } == {
            "endpoint_override": "s3.internal:443",
            "scheme": "http",
            "proxy_options": {
                "scheme": "http",
                "host": "proxy",
                "port": 3128,
                "username": "",
                "password": "",
            },
            "tls_ca_file_path": "/etc/ssl/ca.pem",
            "connect_timeout": 3.0,
            "request_timeout": 4.0,
            **timeouts,
            "region": "us-west-2",
            "access_key": "access_key",
        }

    @pytest.mark.parametrize("key", ["region", "access_key", "secret_key", "session_token"])
    @pytest.mark.usefixtures("offline_aws_config")
    def test_s3_filesystem_kwargs_keep_connection_region_and_credentials(self, key):
        """The region and the credentials of the S3 filesystem come from the connection."""
        with placeholder_connection() as connection:
            reader = AthenaArrowResultSetMetadataReader(
                connection, MagicMock(), RetryConfig(), s3_filesystem_kwargs={key: "other"}
            )
            with pytest.raises(TypeError):
                _ = reader.filesystem

    @pytest.mark.usefixtures("offline_aws_config")
    @pytest.mark.parametrize("error_type", [TypeError, ValueError])
    def test_unload_read_raises_filesystem_error_as_is(self, error_type):
        """An error creating the S3 filesystem of an UNLOAD read is raised as it is.

        No AWS calls; the data manifest is mocked, and pyarrow's ``S3FileSystem``
        raises one of the errors it raises for invalid arguments.
        """
        error = error_type("invalid S3 filesystem argument")
        with (
            placeholder_connection() as connection,
            patch("pyarrow.fs.S3FileSystem", side_effect=error),
        ):
            reader = AthenaArrowResultSetMetadataReader(
                connection,
                MagicMock(
                    output_location="s3://bucket/path/",
                    data_manifest_location="s3://bucket/path/manifest.csv",
                ),
                RetryConfig(),
                unload=True,
            )
            with (
                patch.object(
                    connection.s3_client,
                    "get_object",
                    return_value={"Body": io.BytesIO(b"s3://bucket/path/part-0.parquet")},
                ),
                pytest.raises(error_type) as raised,
            ):
                reader.read()
        assert raised.value is error


def _opaque_hugeint(*values):
    return pa.ExtensionArray.from_storage(
        pa.opaque(pa.binary(16), "hugeint", "DuckDB"), pa.array(list(values), pa.binary(16))
    )


class TestAthenaArrowResultSetResultStream:
    _COLUMNS = [("i", "integer"), ("j", "json"), ("h", "hugeint"), ("iv", "interval")]
    _SCHEMA = pa.schema(
        [
            ("i", pa.int32()),
            ("j", pa.json_()),
            ("h", pa.opaque(pa.binary(16), "hugeint", "DuckDB")),
            ("iv", pa.month_day_nano_interval()),
        ]
    )

    def _data(self):
        def batch(i, j, h, iv):
            return [
                pa.array(i, pa.int32()),
                pa.ExtensionArray.from_storage(pa.json_(), pa.array(j, pa.string())),
                _opaque_hugeint(*h),
                pa.array(iv, pa.month_day_nano_interval()),
            ]

        return result_stream_data(
            self._SCHEMA,
            batch([1], ['{"a": 1}'], [b"\xff" * 15 + b"\x7f"], [pa.MonthDayNano([0, 1, 0])]),
            batch([], [], [], []),
            batch([None], [None], [None], [None]),
        )

    def test_reads_the_stream_into_a_table(self):
        conn = placeholder_connection()
        cursor = conn.cursor(ArrowCursor)
        with answered_result_stream(conn, self._COLUMNS, self._data()) as requests:
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
            table = cursor.as_arrow()
            rows = cursor.fetchall()
        assert [f.type for f in table.schema] == [
            pa.int32(),
            pa.string(),
            pa.decimal256(39, 0),
            pa.month_day_nano_interval(),
        ]
        expected = [
            (1, '{"a": 1}', Decimal(2**127 - 1), pa.MonthDayNano([0, 1, 0])),
            (None, None, None, None),
        ]
        assert [tuple(row.values()) for row in table.to_pylist()] == expected
        # The rows are the values of the table: JSON stays text, without the converter.
        assert rows == expected
        assert [body.closed for body in requests.bodies] == [True]

    def test_as_polars_reads_128_bit_integers(self):
        conn = placeholder_connection()
        cursor = conn.cursor(ArrowCursor)
        with answered_result_stream(conn, self._COLUMNS, self._data()):
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
        df = cursor.as_polars()
        assert df.schema == pl.Schema(
            {"i": pl.Int32, "j": pl.String, "h": pl.Int128, "iv": pl.String}
        )
        assert df.rows() == [(1, '{"a": 1}', 2**127 - 1, "1 day"), (None, None, None, None)]

    def test_fetches_nanosecond_values_as_text(self):
        # As Cursor, DictCursor, and their variants fetch them, since Python holds no
        # nanoseconds; maps stay
        # key-value pairs.
        conn = placeholder_connection()
        cursor = conn.cursor(ArrowCursor)
        ns_map = pa.map_(pa.string(), pa.timestamp("ns"))
        schema = pa.schema(
            [
                ("ts", pa.timestamp("ns")),
                ("tz", pa.timestamp("ns", tz="UTC")),
                ("t", pa.list_(pa.time64("ns"))),
                ("m", ns_map),
                ("p", pa.map_(pa.string(), pa.int64())),
            ]
        )
        data = result_stream_data(
            schema,
            [
                pa.array([1_704_164_645_123_456_789, None], pa.timestamp("ns")),
                pa.array([1_704_164_645_500_000_000, None], pa.timestamp("ns", tz="UTC")),
                pa.array([[1], None], pa.list_(pa.time64("ns"))),
                pa.array([[("k", 1)], None], ns_map),
                pa.array([[("k", 1)], []], pa.map_(pa.string(), pa.int64())),
            ],
        )
        columns = [
            ("ts", "timestamp_ns"),
            ("tz", "timestamptz_ns"),
            ("t", "array"),
            ("m", "map"),
            ("p", "map"),
        ]
        with answered_result_stream(conn, columns, data):
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
            table = cursor.as_arrow()
            rows = cursor.fetchall()
        assert table.schema == schema
        assert rows == [
            (
                "2024-01-02 03:04:05.123456789",
                "2024-01-02 03:04:05.5+00",
                ["00:00:00.000000001"],
                [("k", "1970-01-01 00:00:00.000000001")],
                [("k", 1)],
            ),
            (None, None, None, None, []),
        ]

    def test_fetches_run_end_encoded_values_as_pyarrow_reads_them(self):
        conn = placeholder_connection()
        cursor = conn.cursor(ArrowCursor)
        map_type = pa.map_(pa.string(), pa.int64())
        column = pa.RunEndEncodedArray.from_arrays(
            pa.array([2], pa.int32()), pa.array([[("k", 1)]], map_type)
        )
        schema = pa.schema([("r", column.type)])
        data = result_stream_data(schema, [column])
        with answered_result_stream(conn, [("r", "map")], data):
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
            table = cursor.as_arrow()
            rows = cursor.fetchall()
        assert table.schema == schema
        assert rows == [([("k", 1)],), ([("k", 1)],)]

    def test_fetches_rows_without_columns(self):
        conn = placeholder_connection()
        cursor = conn.cursor(ArrowCursor)
        # A record batch of two rows and no columns.
        sink = io.BytesIO()
        batch = pa.RecordBatch.from_pydict({"a": [1, 2]}).drop_columns(["a"])
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        with answered_result_stream(conn, [], sink.getvalue()):
            cursor.execute("SELECT 1", result_fetcher="GetQueryResultStream")
            rows = cursor.fetchall()
        assert rows == [(), ()]
