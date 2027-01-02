# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib
import tempfile
import threading
import time
from concurrent import futures
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from pyathena.error import OperationalError
from pyathena.util import RetryConfig
from tests import ENV
from tests.pyathena.util import connect

pytest.importorskip("pyspark", reason="needs the spark extra")

import grpc
import pyspark.sql.connect.proto as pb2
import pyspark.sql.connect.proto.base_pb2_grpc as pb2_grpc
from pyspark.sql import functions as F  # noqa: N812

from pyathena.spark.session import SparkConnectSession, _AthenaChannelBuilder


def _error(operation, code="InvalidRequestException"):
    return ClientError({"Error": {"Code": code, "Message": "message"}}, operation)


def _endpoint(token, lifetime):
    return {
        "EndpointUrl": "https://session.example.com",
        "AuthToken": token,
        "AuthTokenExpirationTime": datetime.now(UTC) + lifetime,
    }


class _SparkConnectServer(pb2_grpc.SparkConnectServiceServicer):
    """Answers ``SparkSession.version`` and records the token of each request."""

    def __init__(self):
        self.tokens = []

    def AnalyzePlan(self, request, context):  # noqa: N802
        metadata = dict(context.invocation_metadata())
        self.tokens.append(metadata.get("x-aws-proxy-auth"))
        response = pb2.AnalyzePlanResponse(session_id=request.session_id)
        response.spark_version.version = "3.5.6-amzn-1"
        return response


@pytest.fixture
def server(monkeypatch):
    """A Spark Connect server in this process, which every channel connects to.

    The channels use a Unix socket with local credentials instead of TLS, and keep
    the call credentials of the code under test.
    """
    # pytest's temporary paths can exceed the length limit of a socket path on macOS.
    directory = tempfile.TemporaryDirectory(dir="/tmp")
    address = f"unix:{directory.name}/s"
    local = grpc.LocalConnectionType.UDS
    secure_channel = grpc.secure_channel
    targets = []
    channels = []

    def connect_locally(target, credentials, options=None):
        targets.append(target)
        channels.append(secure_channel(address, credentials, options))
        return channels[-1]

    monkeypatch.setattr(grpc, "secure_channel", connect_locally)
    monkeypatch.setattr(
        grpc, "ssl_channel_credentials", lambda: grpc.local_channel_credentials(local)
    )
    # Restored after the test; SparkConnectSession sets it.
    monkeypatch.setenv("SPARK_CONNECT_MODE_ENABLED", "")
    monkeypatch.delenv("SPARK_CONNECT_MODE_ENABLED")

    servicer = _SparkConnectServer()
    servicer.targets = targets
    servicer.channels = channels
    grpc_server = grpc.server(futures.ThreadPoolExecutor(2))
    pb2_grpc.add_SparkConnectServiceServicer_to_server(servicer, grpc_server)
    grpc_server.add_secure_port(address, grpc.local_server_credentials(local))
    grpc_server.start()
    yield servicer
    grpc_server.stop(None).wait()
    directory.cleanup()


@pytest.fixture
def connection():
    """A connection whose Athena client is a mock that starts an idle session."""
    connection = MagicMock(work_group="spark35", poll_interval=0)
    connection.retry_config = RetryConfig(attempt=2, multiplier=0)
    client = connection.client
    client.start_session.return_value = {"SessionId": "new"}
    client.get_session_status.return_value = {"Status": {"State": "IDLE"}}
    client.get_session_endpoint.return_value = _endpoint("token", timedelta(minutes=29))
    return connection


class TestSparkConnectSession:
    def test_start_connect_and_close(self, connection, server):
        client = connection.client
        client.get_session_status.side_effect = [
            {"Status": {"State": state}} for state in ("CREATING", "CREATED", "IDLE")
        ]
        configuration = {"Classifications": [{"Name": "spark-defaults", "Properties": {"a": "b"}}]}

        with SparkConnectSession(
            connection,
            description="description",
            engine_configuration=configuration,
            session_idle_timeout_minutes=5,
        ) as session:
            assert session.session_id == "new"
            assert session.spark.version == "3.5.6-amzn-1"
            # Without the Connect mode of PySpark, this needs a SparkContext.
            session.spark.range(1).select(F.col("id") + F.lit(1))

        request = client.start_session.call_args.kwargs
        assert request.pop("ClientRequestToken")
        assert request == {
            "WorkGroup": "spark35",
            "EngineConfiguration": configuration,
            "Description": "description",
            "SessionIdleTimeoutInMinutes": 5,
        }
        assert server.targets == ["session.example.com:443"]
        assert server.tokens == ["token"]
        assert session.spark.is_stopped
        session.close()
        client.terminate_session.assert_called_once_with(SessionId="new")

    def test_defaults(self, connection, server):
        with SparkConnectSession(connection, work_group="other"):
            pass
        request = connection.client.start_session.call_args.kwargs
        assert request.pop("ClientRequestToken")
        assert request == {"WorkGroup": "other", "EngineConfiguration": {}}

    @pytest.mark.parametrize("state", ["IDLE", "BUSY"])
    def test_supplied_session_is_left_running(self, connection, server, state):
        client = connection.client
        client.get_session_status.return_value = {"Status": {"State": state}}
        with SparkConnectSession(connection, session_id="supplied") as session:
            assert session.session_id == "supplied"
            assert session.spark.version == "3.5.6-amzn-1"
        assert session.spark.is_stopped
        client.start_session.assert_not_called()
        client.terminate_session.assert_not_called()

    def test_start_retries_use_one_token(self, connection, server):
        client = connection.client
        client.start_session.side_effect = [
            _error("StartSession", "ThrottlingException"),
            {"SessionId": "new"},
        ]
        with SparkConnectSession(connection):
            pass
        first, second = (c.kwargs["ClientRequestToken"] for c in client.start_session.mock_calls)
        assert first == second

    def test_interrupted_start_terminates_the_session(self, connection):
        client = connection.client
        client.start_session.side_effect = [KeyboardInterrupt, {"SessionId": "new"}]
        with pytest.raises(KeyboardInterrupt):
            SparkConnectSession(connection)
        first, second = (c.kwargs["ClientRequestToken"] for c in client.start_session.mock_calls)
        assert first == second
        client.terminate_session.assert_called_once_with(SessionId="new")

    @pytest.mark.parametrize(
        ("method", "failure", "expected"),
        [
            ("get_session_status", KeyboardInterrupt, KeyboardInterrupt),
            (
                "get_session_status",
                [{"Status": {"State": "FAILED", "StateChangeReason": "reason"}}],
                OperationalError,
            ),
            ("get_session_endpoint", _error("GetSessionEndpoint"), OperationalError),
        ],
        ids=["interrupted", "failed", "no-endpoint"],
    )
    @pytest.mark.parametrize("session_id", [None, "supplied"])
    def test_failed_startup(self, connection, method, failure, expected, session_id):
        client = connection.client
        getattr(client, method).side_effect = failure
        # A failure to terminate does not replace the original error.
        client.terminate_session.side_effect = _error("TerminateSession")
        with pytest.raises(expected) as e:
            SparkConnectSession(connection, session_id=session_id)
        operation = getattr(e.value.__cause__, "operation_name", None)
        assert operation != "TerminateSession"
        assert client.terminate_session.call_count == (0 if session_id else 1)

    def test_failed_termination_can_be_retried(self, connection, server):
        client = connection.client
        client.terminate_session.side_effect = [_error("TerminateSession"), {}]
        session = SparkConnectSession(connection)
        with pytest.raises(OperationalError):
            session.close()
        session.close()
        session.close()
        assert client.terminate_session.call_count == 2

    def test_token_is_renewed_before_it_expires(self, connection, server):
        client = connection.client
        client.get_session_endpoint.side_effect = [
            _endpoint("first", timedelta(minutes=1)),
            _endpoint("second", timedelta(minutes=29)),
        ]
        with SparkConnectSession(connection) as session:
            _ = session.spark.version
            _ = session.spark.version
        assert server.tokens == ["second", "second"]

    def test_requests_during_a_renewal_send_the_current_token(self, connection, server):
        renewing = threading.Event()
        renew = threading.Event()

        def renewal():
            renewing.set()
            assert renew.wait(10)
            return _endpoint("second", timedelta(minutes=29))

        endpoints = iter([lambda: _endpoint("first", timedelta(minutes=1)), renewal])
        connection.client.get_session_endpoint.side_effect = lambda **_: next(endpoints)()
        with SparkConnectSession(connection) as session, futures.ThreadPoolExecutor(1) as pool:
            renewing_request = pool.submit(lambda: session.spark.version)
            try:
                assert renewing.wait(10)
                _ = session.spark.version
            finally:
                renew.set()
            renewing_request.result(10)
        assert server.tokens == ["first", "second"]
        assert connection.client.get_session_endpoint.call_count == 2

    def test_expired_token_is_renewed_once(self, connection, server):
        def renewal():
            time.sleep(0.3)  # The other requests arrive during the renewal.
            return _endpoint("second", timedelta(minutes=29))

        get_session_endpoint = connection.client.get_session_endpoint
        endpoints = iter([lambda: _endpoint("first", timedelta(0)), renewal])
        get_session_endpoint.side_effect = lambda **_: next(endpoints)()
        with SparkConnectSession(connection) as session, futures.ThreadPoolExecutor(4) as pool:
            requests = [pool.submit(lambda: session.spark.version) for _ in range(4)]
            for request in requests:
                request.result(10)
        assert server.tokens == ["second"] * 4
        assert get_session_endpoint.call_count == 2

    def test_failed_renewal_keeps_the_token(self, connection, server):
        client = connection.client
        client.get_session_endpoint.side_effect = [
            _endpoint("first", timedelta(minutes=1)),
            _error("GetSessionEndpoint"),
            _endpoint("second", timedelta(minutes=29)),
        ]
        with SparkConnectSession(connection) as session:
            _ = session.spark.version
            _ = session.spark.version
        assert server.tokens == ["first", "second"]

    def test_unused_connection_is_closed(self, connection, server, monkeypatch):
        """A request after a pause opens a new connection, as the network may drop the old one."""
        monkeypatch.setattr(_AthenaChannelBuilder, "IDLE_TIMEOUT", timedelta(seconds=1))
        idle = threading.Event()
        states = []

        def on_state(state):
            states.append(state)
            if state is grpc.ChannelConnectivity.IDLE and grpc.ChannelConnectivity.READY in states:
                idle.set()

        with SparkConnectSession(connection) as session:
            server.channels[0].subscribe(on_state)
            _ = session.spark.version
            assert idle.wait(10)
            assert session.spark.version == "3.5.6-amzn-1"

    @pytest.mark.skipif(not ENV.spark35_work_group, reason="No spark35_work_group configured")
    def test_athena(self, aws_test_schema, monkeypatch):
        """The only test that starts a session on AWS, which takes about 35 seconds."""
        # Restored after the test; SparkConnectSession sets it.
        monkeypatch.setenv("SPARK_CONNECT_MODE_ENABLED", "1")
        with contextlib.closing(connect(work_group=ENV.spark35_work_group)) as conn:
            with SparkConnectSession(conn, session_idle_timeout_minutes=5) as session:
                spark = session.spark
                assert spark.version.startswith("3.5.")
                table = spark.sql(f"SELECT number_of_rows FROM {aws_test_schema}.one_row")
                assert [tuple(row) for row in table.collect()] == [(1,)]
                df = (
                    spark.range(4).groupBy((F.col("id") % 2).alias("k")).agg(F.sum("id").alias("s"))
                )
                assert df.orderBy("k").toPandas().to_dict("list") == {"k": [0, 1], "s": [2, 4]}
            status = conn.client.get_session_status(SessionId=session.session_id)
            assert status["Status"]["State"] in ("TERMINATING", "TERMINATED")
