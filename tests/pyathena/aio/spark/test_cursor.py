# Copyright 2024 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import asyncio
import textwrap
import threading
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from pyathena.aio.connection import AioConnection
from pyathena.aio.spark.cursor import AioSparkCursor
from pyathena.error import DatabaseError, NotSupportedError, OperationalError, ProgrammingError
from pyathena.model import AthenaCalculationExecutionStatus, AthenaSessionStatus
from pyathena.spark.common import SparkBaseCursor
from pyathena.util import RetryConfig
from tests.pyathena.util import (
    CANCELABLE_SPARK_JOB,
    COMPLETED_CALCULATION_RESPONSES,
    answered_requests,
    cancel_when_started,
    offline_spark_cursor,
    placeholder_connection,
    wait_for_spark_job,
)


def _offline_cursor(kill_on_interrupt, final_state):
    """An AioSparkCursor whose first status request blocks until the task is cancelled.

    Args:
        kill_on_interrupt: Whether the cursor cancels the calculation on cancellation.
        final_state: The state of the calculation after cancellation.

    Returns:
        The cursor, the mock of its cancellation request, and an event set when the
        first status request starts.
    """
    polling = asyncio.Event()

    async def get_status(query_id):
        if not polling.is_set():
            polling.set()
            await asyncio.Event().wait()
        return MagicMock(state=final_state)

    cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
    cursor._closed = False
    cursor._session_id = "session_id"
    cursor._poll_interval = 0
    cursor._kill_on_interrupt = kill_on_interrupt
    cursor._on_poll = None
    cursor._calculation_execution = None
    cursor._calculate = AsyncMock(return_value="calculation_id")
    cursor._get_calculation_execution_status = get_status
    cursor._get_calculation_execution = AsyncMock(return_value=MagicMock(state=final_state))
    cancel = cursor._cancel = AsyncMock()
    return cursor, cancel, polling


_TIMEOUT = 10


def _starting_cursor(kill_on_interrupt=True, response=None):
    """An AioSparkCursor whose start request blocks in a thread until released.

    Args:
        kill_on_interrupt: Whether the cursor cancels the calculation on cancellation.
        response: The exception the start request raises once released; the
            default returns ``calculation_id``.

    Returns:
        The cursor, the mock of its cancellation request, an event set when the
        start request starts, and an event that releases it.
    """
    started = threading.Event()
    release = threading.Event()

    def start_calculation_execution(**kwargs):
        started.set()
        assert release.wait(_TIMEOUT)
        if response:
            raise response
        return {"CalculationExecutionId": "calculation_id"}

    cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
    cursor._closed = False
    cursor._session_id = "session_id"
    cursor._connection = MagicMock()
    cursor._connection.client.start_calculation_execution.side_effect = start_calculation_execution
    cursor._retry_config = RetryConfig(attempt=2, multiplier=0)
    cursor._poll_interval = 0
    cursor._kill_on_interrupt = kill_on_interrupt
    cursor._on_poll = None
    cursor._calculation_id = None
    cursor._calculation_execution = None
    cursor._get_calculation_execution_status = AsyncMock(
        return_value=MagicMock(state=AthenaCalculationExecutionStatus.STATE_CANCELED)
    )
    cursor._get_calculation_execution = AsyncMock(
        return_value=MagicMock(state=AthenaCalculationExecutionStatus.STATE_CANCELED)
    )
    cancel = cursor._cancel = AsyncMock()
    return cursor, cancel, started, release


class TestAioSparkCursor:
    async def test_get_std_out_read_failure(self):
        """GH-1235: the output file is read in a thread, and a failed read raises OperationalError.

        No AWS calls; the S3 client is mocked.
        """
        threads = []

        def read():
            threads.append(threading.current_thread())
            raise ReadTimeoutError(endpoint_url="s3")

        cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
        cursor._closed = False
        cursor._client = MagicMock()
        cursor._client.get_object.return_value = {
            "Body": MagicMock(read=MagicMock(side_effect=read))
        }
        cursor._retry_config = RetryConfig()
        cursor._calculation_execution = MagicMock(std_out_s3_uri="s3://bucket/path/stdout.txt")
        with pytest.raises(OperationalError):
            await cursor.get_std_out()
        assert threads
        assert threads[0] is not threading.current_thread()

    async def test_spark_dataframe(self, aio_spark_cursor):
        # A Spark job, so that the calculation reports its DPU time and progress.
        await aio_spark_cursor.execute(
            "print(spark.range(3).count())", description="test description"
        )
        assert aio_spark_cursor.calculation_execution
        assert aio_spark_cursor.session_id
        assert aio_spark_cursor.calculation_id
        assert aio_spark_cursor.description == "test description"
        assert aio_spark_cursor.working_directory
        assert aio_spark_cursor.state == AthenaCalculationExecutionStatus.STATE_COMPLETED
        assert aio_spark_cursor.state_change_reason is None
        assert aio_spark_cursor.submission_date_time
        assert aio_spark_cursor.completion_date_time
        assert aio_spark_cursor.dpu_execution_in_millis
        assert aio_spark_cursor.progress
        assert aio_spark_cursor.std_out_s3_uri
        assert aio_spark_cursor.std_error_s3_uri
        assert aio_spark_cursor.result_s3_uri
        assert aio_spark_cursor.result_type
        assert await aio_spark_cursor.get_std_out() == "3"

    async def test_failed(self, aio_spark_cursor):
        with pytest.raises(OperationalError):
            await aio_spark_cursor.execute(
                textwrap.dedent(
                    """
                    foobar
                    """
                )
            )
        assert aio_spark_cursor.state == AthenaCalculationExecutionStatus.STATE_FAILED
        assert (
            await aio_spark_cursor.get_std_error()
            == textwrap.dedent(
                """
                File "<stdin>", line 2, in <module>
                NameError: name 'foobar' is not defined
                """
            ).strip()
        )

    async def test_cancel(self, aio_spark_cursor):
        async def wait_for_job(previous_calculation_id=None):
            for _ in range(60):
                if aio_spark_cursor.calculation_id not in (None, previous_calculation_id):
                    break
                await asyncio.sleep(1)
            await asyncio.to_thread(
                wait_for_spark_job,
                aio_spark_cursor.connection.client,
                aio_spark_cursor.calculation_id,
            )

        task = asyncio.create_task(aio_spark_cursor.execute(CANCELABLE_SPARK_JOB))
        await wait_for_job()
        await aio_spark_cursor.cancel()
        with pytest.raises(OperationalError):
            await task
        assert aio_spark_cursor.state == AthenaCalculationExecutionStatus.STATE_CANCELED

        # Cancelling the task cancels the calculation and re-raises the cancellation.
        canceled_calculation_id = aio_spark_cursor.calculation_id
        task = asyncio.create_task(aio_spark_cursor.execute(CANCELABLE_SPARK_JOB))
        await wait_for_job(canceled_calculation_id)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert aio_spark_cursor.state == AthenaCalculationExecutionStatus.STATE_CANCELED

        # Canceling a calculation leaves the session usable.
        await aio_spark_cursor.execute("print(1)")
        assert await aio_spark_cursor.get_std_out() == "1"
        # Canceling a completed calculation does not change its state.
        await aio_spark_cursor.cancel()
        assert aio_spark_cursor.state == AthenaCalculationExecutionStatus.STATE_COMPLETED

    @pytest.mark.parametrize(
        "final_state",
        [
            AthenaCalculationExecutionStatus.STATE_CANCELED,
            AthenaCalculationExecutionStatus.STATE_COMPLETED,
        ],
    )
    async def test_execute_kill_on_interrupt(self, final_state):
        """Task cancellation cancels the calculation, waits for it, and is re-raised (no AWS)."""
        cursor, cancel, polling = _offline_cursor(kill_on_interrupt=True, final_state=final_state)
        task = asyncio.create_task(cursor.execute("code"))
        await polling.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()
        cancel.assert_awaited_once_with("calculation_id")
        assert cursor.state == final_state

    @pytest.mark.parametrize("failing", ["cancel", "wait"])
    async def test_execute_kill_on_interrupt_failure(self, failing):
        """A failure to cancel or wait becomes the cause of the cancellation (no AWS)."""
        error = OperationalError("failed")
        cursor, cancel, _ = _offline_cursor(
            kill_on_interrupt=True,
            final_state=AthenaCalculationExecutionStatus.STATE_COMPLETED,
        )
        # Left by a previous calculation on the same cursor.
        cursor._calculation_id = "previous_calculation_id"
        cursor._calculation_execution = MagicMock(
            state=AthenaCalculationExecutionStatus.STATE_COMPLETED
        )
        # Raise the cancellation from the first status request directly, so that the
        # test receives the re-raised exception itself rather than one made by a task.
        cursor._get_calculation_execution_status = AsyncMock(
            side_effect=[asyncio.CancelledError(), error]
        )
        if failing == "cancel":
            cancel.side_effect = error
        with pytest.raises(asyncio.CancelledError) as exc_info:
            await cursor.execute("code")

        assert exc_info.value.__cause__ is error
        cancel.assert_awaited_once_with("calculation_id")
        assert cursor.calculation_id == "calculation_id"
        assert cursor.calculation_execution is None

    async def test_execute_cancellation_without_kill_on_interrupt(self):
        """Without kill_on_interrupt, task cancellation propagates without cancel (no AWS)."""
        cursor, cancel, polling = _offline_cursor(
            kill_on_interrupt=False,
            final_state=AthenaCalculationExecutionStatus.STATE_COMPLETED,
        )
        task = asyncio.create_task(cursor.execute("code"))
        await polling.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()
        cancel.assert_not_awaited()
        assert cursor.calculation_execution is None

    @pytest.mark.parametrize("kill_on_interrupt", [True, False])
    async def test_calculate_reuses_generated_token_on_retry(self, kill_on_interrupt):
        cursor, _, _, release = _starting_cursor(kill_on_interrupt=kill_on_interrupt)
        release.set()
        client = cursor._connection.client
        client.start_calculation_execution.side_effect = [
            ClientError(
                {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}},
                "StartCalculationExecution",
            ),
            {"CalculationExecutionId": "calculation_id"},
        ]

        assert await cursor._calculate(session_id="session_id", code_block="code") == (
            "calculation_id"
        )

        tokens = [
            c.kwargs["ClientRequestToken"]
            for c in client.start_calculation_execution.call_args_list
        ]
        assert len(tokens) == 2
        assert tokens[0] == tokens[1]
        uuid.UUID(tokens[0])

    async def test_calculate_keeps_caller_token(self):
        cursor, _, _, release = _starting_cursor()
        release.set()

        await cursor._calculate(
            session_id="session_id", code_block="code", client_request_token="token"
        )

        cursor._connection.client.start_calculation_execution.assert_called_once_with(
            SessionId="session_id", CodeBlock="code", ClientRequestToken="token"
        )

    async def test_execute_cancelled_while_starting(self):
        cursor, cancel, started, release = _starting_cursor()
        task = asyncio.create_task(cursor.execute("code"))
        assert await asyncio.to_thread(started.wait, _TIMEOUT)
        task.cancel()
        # Let the task handle the cancellation before the start request finishes.
        for _ in range(5):
            await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()
        cursor._connection.client.start_calculation_execution.assert_called_once()
        cancel.assert_awaited_once_with("calculation_id")
        assert cursor.calculation_id == "calculation_id"
        assert cursor.state == AthenaCalculationExecutionStatus.STATE_CANCELED

    async def test_execute_cancelled_before_request_is_sent(self):
        """Cancellation before the start task begins sends no request (no AWS)."""
        cursor, cancel, started, release = _starting_cursor()
        release.set()
        task = asyncio.create_task(cursor.execute("code"))
        # The task runs until it awaits the start task, which has not begun yet.
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()
        assert not started.is_set()
        cursor._connection.client.start_calculation_execution.assert_not_called()
        cancel.assert_not_awaited()
        assert cursor.calculation_id is None

    @pytest.mark.parametrize("failing", ["start", "cancel", "wait"])
    async def test_execute_cancelled_while_starting_failure(self, failing):
        error = OperationalError("failed")
        cursor, cancel, started, release = _starting_cursor(
            response=ClientError(
                {"Error": {"Code": "InvalidRequestException", "Message": "failed"}},
                "StartCalculationExecution",
            )
            if failing == "start"
            else None
        )
        if failing == "cancel":
            cancel.side_effect = error
        if failing == "wait":
            cursor._get_calculation_execution_status.side_effect = error
        raised = []

        async def execute():
            try:
                await cursor.execute("code")
            except asyncio.CancelledError as e:
                raised.append(e)
                raise

        task = asyncio.create_task(execute())
        assert await asyncio.to_thread(started.wait, _TIMEOUT)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()
        assert cursor.calculation_execution is None
        if failing == "start":
            assert isinstance(raised[0].__cause__, DatabaseError)
            cancel.assert_not_awaited()
            assert cursor.calculation_id is None
        else:
            assert raised[0].__cause__ is error
            cancel.assert_awaited_once_with("calculation_id")
            assert cursor.calculation_id == "calculation_id"

    async def test_execute_second_cancellation_while_starting(self):
        cursor, cancel, started, release = _starting_cursor()
        task = asyncio.create_task(cursor.execute("code"))
        assert await asyncio.to_thread(started.wait, _TIMEOUT)
        try:
            task.cancel()
            for _ in range(5):
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            release.set()

        assert task.cancelled()
        cancel.assert_not_awaited()

    async def test_execute_cancelled_while_starting_without_kill_on_interrupt(self):
        cursor, cancel, started, release = _starting_cursor(kill_on_interrupt=False)
        task = asyncio.create_task(cursor.execute("code"))
        assert await asyncio.to_thread(started.wait, _TIMEOUT)
        try:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            release.set()

        assert task.cancelled()
        cancel.assert_not_awaited()
        assert cursor.calculation_id is None

    @pytest.mark.parametrize("parameters", [{}, [], {"value": 1}])
    async def test_execute_rejects_parameters(self, parameters):
        """Any parameters other than None raise before a calculation starts (no AWS)."""
        cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
        cursor._closed = False
        cursor._calculation_id = "previous"
        cursor._calculate = AsyncMock()

        with pytest.raises(NotSupportedError, match="do not support parameters"):
            await cursor.execute("code", parameters)

        cursor._calculate.assert_not_awaited()
        assert cursor.calculation_id == "previous"

    async def test_execute_rejects_work_group(self):
        """work_group is not an execute() argument, even when None (no AWS)."""
        cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
        cursor._closed = False
        cursor._calculation_id = "previous"
        cursor._calculate = AsyncMock()

        with pytest.raises(TypeError, match="unexpected keyword argument 'work_group'"):
            await cursor.execute("code", work_group=None)

        cursor._calculate.assert_not_awaited()
        assert cursor.calculation_id == "previous"

    @pytest.mark.parametrize(
        ("args", "kwargs"), [((), {}), ((None,), {}), ((), {"parameters": None})]
    )
    async def test_execute_accepts_none_parameters(self, args, kwargs):
        """Omitted or None parameters run the calculation (no AWS)."""
        cursor = offline_spark_cursor(AioSparkCursor)
        with answered_requests(
            cursor.connection.client, COMPLETED_CALCULATION_RESPONSES
        ) as requests:
            await cursor.execute("code", *args, **kwargs)

        start = dict(requests)["StartCalculationExecution"]
        assert (start["SessionId"], start["CodeBlock"]) == ("session", "code")
        assert cursor.calculation_id == "calculation-id"
        assert cursor.state == AthenaCalculationExecutionStatus.STATE_COMPLETED

    async def test_create_deprecated(self):
        # Python shows the warning only when it is attributed to the caller, not to the
        # thread that creates the cursor.
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()
        with pytest.warns(DeprecationWarning, match="SparkConnectSession") as record:
            await AioSparkCursor.create(conn)
        assert [w.filename for w in record] == [__file__]

    async def test_create(self):
        """GH-1208: create() builds the cursor with the connection's cursor() (no AWS)."""
        conn = placeholder_connection(AioConnection)
        conn.cursor_kwargs = {"description": "from connection"}
        responses = {
            "StartSession": {"SessionId": "session"},
            "GetSessionStatus": {"Status": {"State": AthenaSessionStatus.STATE_IDLE}},
        }
        with answered_requests(conn.client, responses) as requests:
            cursor = await AioSparkCursor.create(conn, notebook_version="Athena notebook version 1")

        assert isinstance(cursor, AioSparkCursor)
        assert cursor.session_id == "session"
        start = dict(requests)["StartSession"]
        assert start["Description"] == "from connection"
        assert start["NotebookVersion"] == "Athena notebook version 1"

    @pytest.mark.parametrize(
        ("kwargs", "terminated"),
        [({}, ["session"]), ({"session_id": "supplied"}, [])],
        ids=["started", "supplied"],
    )
    async def test_create_cancelled(self, kwargs, terminated):
        """GH-1208: a cursor built after create() is cancelled closes as close() would (no AWS)."""
        conn = placeholder_connection(AioConnection)
        client = conn.client
        started = threading.Event()
        release = threading.Event()
        requests = []

        def session_request(**request):
            started.set()
            assert release.wait(_TIMEOUT)
            return {"SessionId": "supplied", "Status": {"State": AthenaSessionStatus.STATE_IDLE}}

        released = threading.Event()
        close_blocking = SparkBaseCursor.close

        def terminate_session(**request):
            requests.append(request["SessionId"])
            return {}

        def release_cursor(cursor):
            close_blocking(cursor)
            released.set()

        with (
            patch.object(SparkBaseCursor, "close", release_cursor),
            patch.object(client, "start_session", return_value={"SessionId": "session"}),
            patch.object(client, "get_session_status", side_effect=session_request),
            patch.object(client, "get_session", side_effect=session_request),
            patch.object(client, "terminate_session", side_effect=terminate_session),
        ):
            task = asyncio.create_task(AioSparkCursor.create(conn, **kwargs))
            await cancel_when_started(task, started, release)
            assert await asyncio.to_thread(released.wait, _TIMEOUT)

        assert requests == terminated

    async def test_executemany(self):
        cursor = AioSparkCursor.__new__(AioSparkCursor)  # bypass __init__ to avoid AWS calls
        cursor._closed = False
        with pytest.raises(NotSupportedError):
            await cursor.executemany("SELECT 1", [])

    async def test_closed(self):
        """GH-1207: a closed cursor rejects operations without requests (no AWS)."""
        cursor = offline_spark_cursor(AioSparkCursor)
        client = cursor.connection.client
        with answered_requests(client, COMPLETED_CALCULATION_RESPONSES):
            await cursor.execute("code")
        await cursor.close()

        with answered_requests(client) as requests:
            with pytest.raises(ProgrammingError):
                await cursor.execute("code")
            with pytest.raises(ProgrammingError):
                await cursor.executemany("code", [])
            with pytest.raises(ProgrammingError):
                await cursor.cancel()
            with pytest.raises(ProgrammingError):
                await cursor.get_std_out()
            with pytest.raises(ProgrammingError):
                await cursor.get_std_error()
            with pytest.raises(ProgrammingError):
                await anext(cursor)
        assert requests == []
