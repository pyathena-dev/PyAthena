# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Apache Spark version 3.5 sessions of Athena over Spark Connect.

This module needs the packages of the ``spark`` extra.
"""

from __future__ import annotations

import contextlib
import logging
import os
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

import grpc
from pyspark.sql.connect.client import ChannelBuilder
from pyspark.sql.connect.session import SparkSession

from pyathena.error import OperationalError
from pyathena.model import AthenaSessionStatus
from pyathena.util import override, retry_api_call, unstoppable_retries

if TYPE_CHECKING:
    from types import TracebackType

    from pyathena.connection import Connection

_logger = logging.getLogger(__name__)


class SparkConnectSession:
    """An Athena for Apache Spark version 3.5 session and its Spark Connect client.

    Creating the object starts an Athena session, or uses the one given with
    ``session_id``, waits until it is ready, and connects a PySpark
    ``SparkSession`` to it, available as :attr:`spark`. :meth:`close`, or leaving
    the ``with`` block, disconnects and terminates a session that this object
    started; a session given with ``session_id`` is left running.

    The authentication token of the connection is renewed while the object is in
    use. An operation that Athena ends because its token expired fails.

    Creating the object sets the ``SPARK_CONNECT_MODE_ENABLED`` environment
    variable, as PySpark does for a remote session, so that
    ``pyspark.sql.functions`` works with Spark Connect. The variable stays set,
    and PySpark then refuses to create a ``SparkContext`` in the process.

    Example:
        >>> from pyathena import connect
        >>> from pyathena.spark.session import SparkConnectSession
        >>> conn = connect(work_group="YOUR_SPARK_35_WORKGROUP")
        >>> with SparkConnectSession(conn) as session:
        ...     session.spark.sql("SELECT 1").show()
    """

    def __init__(
        self,
        connection: Connection[Any],
        *,
        session_id: str | None = None,
        work_group: str | None = None,
        description: str | None = None,
        engine_configuration: dict[str, Any] | None = None,
        session_idle_timeout_minutes: int | None = None,
    ) -> None:
        """Start or use an Athena session, and connect to it.

        If connecting to a newly started session fails or is interrupted, that
        session is terminated on a best-effort basis before the error propagates.

        Args:
            connection: The connection whose Athena client, retry configuration and
                polling interval are used.
            session_id: ID of an existing session to use. If omitted, a new session
                is started, and the remaining arguments apply to it.
            work_group: Workgroup of a new session. Defaults to the workgroup of
                the connection.
            description: Description of a new session.
            engine_configuration: The ``EngineConfiguration`` of a new session, sent
                to Athena unchanged. Defaults to an empty one.
            session_idle_timeout_minutes: Idle timeout of a new session in minutes.

        Raises:
            OperationalError: If the session cannot be started, does not become
                ready, or has no endpoint to connect to.
        """
        self._connection = connection
        self._terminate_on_close = not session_id
        self._spark: SparkSession | None = None
        self._session_id = session_id or self._start_session(
            work_group=work_group or connection.work_group,
            description=description,
            engine_configuration=engine_configuration,
            session_idle_timeout_minutes=session_idle_timeout_minutes,
        )
        try:
            self._wait_until_ready()
            self._spark = self._connect()
        except BaseException:
            # The caller receives no object to close.
            with contextlib.suppress(OperationalError):
                # Already logged with the session ID; the original error takes precedence.
                self.close()
            raise

    @property
    def session_id(self) -> str:
        """The ID of the Athena session."""
        return self._session_id

    @property
    def spark(self) -> SparkSession:
        """The PySpark session connected to the Athena session."""
        return cast(SparkSession, self._spark)

    def close(self) -> None:
        """Disconnect, and terminate the Athena session if this object started it.

        After a successful termination, further calls do not terminate the session
        again; after a failed one, calling this method again retries it.

        Raises:
            OperationalError: If terminating the session fails.
        """
        try:
            if self._spark is not None and not self._spark.is_stopped:
                self._spark.stop()
        finally:
            if self._terminate_on_close:
                self._terminate_session(self._session_id)
                self._terminate_on_close = False

    def __enter__(self) -> SparkConnectSession:
        """Return this object."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Call :meth:`close`.

        Args:
            exc_type: The type of the exception raised in the ``with`` block.
            exc_value: The exception raised in the ``with`` block.
            traceback: The traceback of that exception.
        """
        self.close()

    def _call(self, method: Callable[..., Any], message: str, **request: Any) -> dict[str, Any]:
        """Send an Athena request with the retries of the connection.

        Args:
            method: The method of the Athena client.
            message: The log message of a failure.
            **request: The request parameters.

        Returns:
            The response.

        Raises:
            OperationalError: If the request fails.
        """
        try:
            response: dict[str, Any] = retry_api_call(
                method, config=self._connection.retry_config, logger=_logger, **request
            )
        except Exception as e:
            _logger.exception(message)
            raise OperationalError(*e.args) from e
        return response

    def _start_session(
        self,
        *,
        work_group: str | None,
        description: str | None,
        engine_configuration: dict[str, Any] | None,
        session_idle_timeout_minutes: int | None,
    ) -> str:
        """Start a session with ``StartSession``.

        Every attempt sends the same ``ClientRequestToken``, with which Athena
        starts one session. After a ``KeyboardInterrupt``, the request is sent
        again to learn the ID of the session that the interrupted one may have
        started, and that session is terminated on a best-effort basis. Another
        ``KeyboardInterrupt`` during this propagates at once.

        Args:
            work_group: The workgroup.
            description: The description, or None.
            engine_configuration: The engine configuration, or None for an empty one.
            session_idle_timeout_minutes: The idle timeout, or None.

        Returns:
            The ID of the new session.

        Raises:
            OperationalError: If the request fails.
        """
        request: dict[str, Any] = {
            "WorkGroup": work_group,
            # Required by the API, also when it is empty.
            "EngineConfiguration": engine_configuration or {},
            "ClientRequestToken": str(uuid.uuid4()),
        }
        if description:
            request["Description"] = description
        if session_idle_timeout_minutes:
            request["SessionIdleTimeoutInMinutes"] = session_idle_timeout_minutes

        def start() -> str:
            response = self._call(
                self._connection.client.start_session, "Failed to start session.", **request
            )
            return cast(str, response["SessionId"])

        try:
            return start()
        except KeyboardInterrupt:
            with contextlib.suppress(OperationalError), unstoppable_retries():
                self._terminate_session(start())
            raise

    def _wait_until_ready(self) -> None:
        """Poll the session with ``GetSessionStatus`` until it accepts connections.

        Raises:
            OperationalError: If the session has ended or failed, or if the request
                fails.
        """
        while True:
            status = AthenaSessionStatus(
                self._call(
                    self._connection.client.get_session_status,
                    f"Failed to get status of session: {self._session_id}.",
                    SessionId=self._session_id,
                )
            )
            if status.state in (AthenaSessionStatus.STATE_IDLE, AthenaSessionStatus.STATE_BUSY):
                return
            if status.state not in (
                AthenaSessionStatus.STATE_CREATING,
                AthenaSessionStatus.STATE_CREATED,
            ):
                message = f"Session: {self._session_id} is {status.state}."
                if status.state_change_reason:
                    message += f" {status.state_change_reason}"
                raise OperationalError(message)
            time.sleep(self._connection.poll_interval)

    def _connect(self) -> SparkSession:
        """Connect a new PySpark session to the endpoint of the Athena session.

        Returns:
            The PySpark session.

        Raises:
            OperationalError: If Athena returns no endpoint.
        """
        endpoint = self._get_session_endpoint()
        builder = _AthenaChannelBuilder(
            endpoint["EndpointUrl"], _AuthTokenPlugin(endpoint, self._get_session_endpoint)
        )
        # PySpark sets this only when its own builder creates the remote session;
        # without it, pyspark.sql.functions looks for a SparkContext.
        os.environ["SPARK_CONNECT_MODE_ENABLED"] = "1"
        # getOrCreate() could return a session connected to another Athena session.
        spark: SparkSession = SparkSession.Builder().channelBuilder(builder).create()
        return spark

    def _get_session_endpoint(self) -> dict[str, Any]:
        """Get the endpoint and a new authentication token with ``GetSessionEndpoint``.

        Returns:
            The response.

        Raises:
            OperationalError: If the request fails.
        """
        return self._call(
            self._connection.client.get_session_endpoint,
            f"Failed to get endpoint of session: {self._session_id}.",
            SessionId=self._session_id,
        )

    def _terminate_session(self, session_id: str) -> None:
        """Terminate a session with ``TerminateSession``.

        The request cleans up, so a stop scope does not stop its retries (see
        :func:`~pyathena.util.unstoppable_retries`).

        Args:
            session_id: The session ID.

        Raises:
            OperationalError: If the request fails.
        """
        with unstoppable_retries():
            self._call(
                self._connection.client.terminate_session,
                f"Failed to terminate session: {session_id}.",
                SessionId=session_id,
            )


class _AuthTokenPlugin(grpc.AuthMetadataPlugin):
    """Adds the authentication token of an Athena session to every Spark Connect request.

    Attributes:
        HEADER: The metadata key that the endpoint reads the token from.
        RENEWAL_MARGIN: How long before its expiration a token is renewed.
    """

    HEADER = "x-aws-proxy-auth"
    RENEWAL_MARGIN = timedelta(minutes=5)

    def __init__(
        self, endpoint: dict[str, Any], get_session_endpoint: Callable[[], dict[str, Any]]
    ) -> None:
        """Initialize the plugin.

        Args:
            endpoint: A ``GetSessionEndpoint`` response with the first token.
            get_session_endpoint: Returns a new response.
        """
        self._endpoint = endpoint
        self._get_session_endpoint = get_session_endpoint
        self._renewal_lock = threading.Lock()

    def __call__(
        self, context: grpc.AuthMetadataContext, callback: grpc.AuthMetadataPluginCallback
    ) -> None:
        """Pass the token to gRPC, after renewing it if it is about to expire.

        Args:
            context: The request to authenticate.
            callback: Receives the metadata.
        """
        # gRPC calls this on a thread of its own for each request, and PySpark sends
        # several requests at once. One of them renews the token; the others send the
        # current one, and wait for the renewal only if it has expired.
        remaining = self._remaining()
        if remaining < self.RENEWAL_MARGIN and self._renewal_lock.acquire(
            blocking=remaining <= timedelta(0)
        ):
            try:
                if self._remaining() < self.RENEWAL_MARGIN:
                    self._endpoint = self._get_session_endpoint()
            except OperationalError:
                # Already logged. The current token may still be valid, and the endpoint
                # rejects it otherwise. PySpark would retry an error raised here for minutes.
                pass
            finally:
                self._renewal_lock.release()
        callback(((self.HEADER, self._endpoint["AuthToken"]),), None)

    def _remaining(self) -> timedelta:
        """Return how long the current token is still valid.

        Returns:
            The time until its expiration, negative after it.
        """
        return cast(datetime, self._endpoint["AuthTokenExpirationTime"]) - datetime.now(UTC)


class _AthenaChannelBuilder(ChannelBuilder):  # type: ignore[misc, unused-ignore]
    """Builds the gRPC channel to the endpoint of an Athena session.

    Attributes:
        IDLE_TIMEOUT: How long a connection without requests is kept. The network can
            drop an idle connection without notice, and a request sent on it then
            waits for the TCP timeout, about 16 minutes on Linux. AWS Network Load
            Balancers and NAT gateways drop one after 350 seconds by default.
    """

    IDLE_TIMEOUT = timedelta(minutes=4)

    def __init__(self, endpoint_url: str, auth_plugin: grpc.AuthMetadataPlugin) -> None:
        """Initialize the builder.

        Args:
            endpoint_url: The ``EndpointUrl`` of the session, an ``https`` URL.
            auth_plugin: Authenticates each request.
        """
        url = urlsplit(endpoint_url)
        super().__init__(
            f"sc://{url.hostname}:{url.port or 443}/;use_ssl=true",
            channelOptions=[
                ("grpc.client_idle_timeout_ms", self.IDLE_TIMEOUT // timedelta(milliseconds=1))
            ],
        )
        self._auth_plugin = auth_plugin

    @override  # type: ignore[misc, unused-ignore]
    def toChannel(self) -> grpc.Channel:  # noqa: N802
        # Call credentials, unlike ChannelBuilder.metadata(), are evaluated again for
        # the requests with which PySpark resumes an operation after a broken stream.
        return grpc.secure_channel(
            self.endpoint,
            grpc.composite_channel_credentials(
                grpc.ssl_channel_credentials(),
                grpc.metadata_call_credentials(self._auth_plugin),
            ),
            options=self._channel_options,
        )
