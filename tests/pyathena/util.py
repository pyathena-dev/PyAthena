# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import asyncio
import copy
import dis
import gc
import inspect
import io
import itertools
import os
import re
import signal
import sys
import threading
import time
import traceback
from collections.abc import Iterator
from concurrent.futures import Future, wait
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock, patch
from urllib.parse import parse_qsl
from zoneinfo import ZoneInfo

import boto3.session
import botocore.session
import pyarrow as pa
import pytest
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from fsspec.callbacks import Callback
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
from jinja2 import Environment, FileSystemLoader
from sqlalchemy import (
    Column,
    MetaData,
    Table,
    cast,
    create_engine,
    engine_from_config,
    literal,
    literal_column,
    select,
    text,
    types,
)
from sqlalchemy.engine import URL, Engine, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import pyathena
from pyathena.aio.connection import AioConnection
from pyathena.connection import Connection
from pyathena.engine import ATHENA_DUCKDB, ATHENA_ENGINE_VERSION_3, ENGINE_VERSION_3
from pyathena.error import ProgrammingError
from pyathena.filesystem import s3_retry
from pyathena.filesystem.s3 import S3FileSystem
from pyathena.filesystem.s3_async import AioS3FileSystem
from pyathena.filesystem.s3_core import S3Core
from pyathena.filesystem.s3_errors import S3ClientError
from pyathena.filesystem.s3_path import S3Path
from pyathena.formatter import DefaultParameterFormatter
from pyathena.glue import GlueMetadataClient
from pyathena.model import AthenaCalculationExecutionStatus, AthenaQueryExecution
from pyathena.spark.common import SparkBaseCursor
from pyathena.util import RetryConfig, override
from tests import ENV, SQLALCHEMY_CONNECTION_STRING

_queries = Environment(
    loader=FileSystemLoader(Path(__file__).parents[1].resolve() / "resources" / "queries")
)


class RawBody:
    """The raw body of a botocore HTTP response."""

    def __init__(self, body: bytes) -> None:
        """Initialize the body.

        Args:
            body: The bytes of the response body.
        """
        self._body = body

    def stream(self, **_: Any) -> Iterator[bytes]:
        """Yield the body.

        Args:
            **_: The streaming options, which are ignored.

        Yields:
            The bytes of the body.
        """
        yield self._body


# Seconds a test waits for an event from a helper thread before failing.
EVENT_TIMEOUT = 10

# The Athena DuckDB tests run on a workgroup of the test environment, named by
# the ENV attribute; conftest.py marks them aws and skips them without it.
requires_duckdb = pytest.mark.duckdb_work_group("duckdb_work_group")
requires_duckdb_s3 = pytest.mark.duckdb_work_group("duckdb_s3_work_group")


def get_query_results_responses(*pages):
    """Build stubbed ``GetQueryResults`` responses of an integer column ``a``.

    Args:
        *pages: The values of the column, one sequence per page, or an exception,
            including a ``BaseException`` such as ``KeyboardInterrupt``, that the
            request for the page raises.

    Returns:
        The responses, the first with the result set metadata and each but the last
        with a ``NextToken``.
    """
    responses = []
    for i, page in enumerate(pages):
        if isinstance(page, BaseException):
            responses.append(page)
            continue
        response = {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": v}]} for v in page]}}
        if i == 0:
            response["ResultSet"]["ResultSetMetadata"] = {
                "ColumnInfo": [{"Name": "a", "Type": "integer"}]
            }
        if i + 1 < len(pages):
            response["NextToken"] = f"token{i + 1}"
        responses.append(response)
    return responses


def assert_fetches_fail(result_set):
    """Assert that each fetch of a result set raises for an earlier failed fetch.

    Args:
        result_set: The synchronous result set.
    """
    for fetch in (result_set.fetchone, result_set.fetchmany, result_set.fetchall):
        with pytest.raises(ProgrammingError, match=r"cannot be fetched after a failed fetch\."):
            fetch()


def throttling_error(operation_name="GetQueryResults"):
    """Build the ``ThrottlingException`` error of an AWS API operation.

    Args:
        operation_name: The name of the operation.

    Returns:
        The error.
    """
    return ClientError(
        {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}}, operation_name
    )


class ThrottledOperation:
    """A stubbed AWS API operation that throttles, signalling its first attempt.

    The first attempt waits for ``release`` if ``block`` is set, so that a test
    can stop the retries during the request.
    """

    def __init__(self, block=False, failures=None, operation_name="GetQueryResults"):
        """Initialize the operation.

        Args:
            block: Whether the first attempt waits for ``release``.
            failures: The number of attempts that throttle before one succeeds;
                all of them if None.
            operation_name: The name of the operation in its error.
        """
        self.block = block
        self.failures = failures
        self.operation_name = operation_name
        self.started = threading.Event()
        self.release = threading.Event()
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls == 1:
            self.started.set()
            if self.block:
                assert self.release.wait(EVENT_TIMEOUT)
        if self.failures is None or self.calls <= self.failures:
            raise throttling_error(self.operation_name)
        return "success"


def retried(operation, config, retry=s3_retry.retry_api_call):
    """Return a stub of a request method that retries an operation.

    The stub sends the operation with ``retry`` in the thread that calls it,
    so that the stop scopes of that thread reach its retries. The default,
    :func:`~pyathena.filesystem.s3_retry.retry_api_call`, retries as
    ``S3Core.call()`` does; pass :func:`pyathena.util.retry_api_call` for a
    request of PyAthena's own, such as one of a result set.

    Args:
        operation: The stubbed AWS API operation, such as a
            :class:`ThrottledOperation`.
        config: The retry policy.
        retry: The retry function.

    Returns:
        The stub, which accepts and ignores any arguments.
    """

    def request(*args, **kwargs):
        return retry(operation, config)

    return request


class WatchedLookupLock:
    """The lock of a workgroup's engine lookup, which tells when a later lookup waits.

    Replaces the lock of the workgroup's lookup, which an earlier lookup holds.

    Attributes:
        waiting: Set when a later lookup starts waiting for the lock.
    """

    def __init__(self, connection, work_group):
        """Replace the lock of a workgroup's lookup.

        Args:
            connection: The connection, whose lookup of the workgroup has started.
            work_group: The workgroup name.
        """
        self._lock = connection._engine_lookup_locks[work_group]
        self.waiting = threading.Event()
        connection._engine_lookup_locks[work_group] = self

    def acquire(self, blocking=True, timeout=-1):
        self.waiting.set()
        return self._lock.acquire(blocking, timeout)

    def release(self):
        self._lock.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc_info):
        self.release()


class StoppingOperation:
    """A stubbed AWS API operation that always throttles and stops its retries.

    The retries are stopped during the first request, or from another thread
    during the backoff wait after it.
    """

    def __init__(self, stop, stop_in, operation_name="GetQueryResults"):
        """Initialize the operation.

        Args:
            stop: Stops the retries; called once.
            stop_in: "request" to stop during the first request, "backoff" to
                stop from another thread 0.1 seconds into the backoff wait.
            operation_name: The name of the operation in its error.
        """
        self.stop = stop
        self.stop_in = stop_in
        self.error = throttling_error(operation_name)
        self.calls = 0
        self._stopper = threading.Timer(0.1, stop)

    def __call__(self, *args, **kwargs):
        if self.calls == 0:
            if self.stop_in == "request":
                self.stop()
            else:
                self._stopper.start()
        self.calls += 1
        raise self.error

    def join(self):
        """Wait for the thread that stops the retries during the backoff wait, if any."""
        if self._stopper.ident is not None:
            self._stopper.join()


async def cancel_when_started(task, started, release):
    """Cancel a task once the blocking call that it waits for has started.

    The call is released after the cancellation has reached the task.

    Args:
        task: The task.
        started: The event that the call sets when it starts.
        release: The event that the call waits for before it returns.
    """
    # Polled, since the default executor may have no free thread.
    await wait_until(started.is_set)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()


def poll_until(predicate, message, timeout=EVENT_TIMEOUT, collect=False):
    """Wait, in the calling thread, until a condition holds.

    Args:
        predicate: The condition, a callable without arguments.
        message: The message of the assertion that fails on the timeout.
        timeout: The longest wait, in seconds.
        collect: Whether to run the cyclic garbage collector before each check.
    """
    deadline = time.monotonic() + timeout
    while True:
        if collect:
            gc.collect()
        if predicate():
            return
        assert time.monotonic() < deadline, message
        time.sleep(0.001)


async def wait_until(predicate, timeout=EVENT_TIMEOUT):
    """Wait, without blocking the event loop, until a condition holds.

    Args:
        predicate: The condition.
        timeout: The longest wait, in seconds.
    """
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)


async def await_bounded(awaitable, timeout=EVENT_TIMEOUT):
    """Await an awaitable, failing if it is not done within the timeout.

    Unlike ``asyncio.wait_for``, it does not wait for the cancellation of an
    awaitable that the timeout interrupts, which a regression could also
    hold, so that the test fails instead of hanging.

    Args:
        awaitable: The coroutine or future to await.
        timeout: The longest wait, in seconds.

    Returns:
        The result of the awaitable.
    """
    task = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=timeout)
    assert done, f"not done within {timeout} s"
    return task.result()


class OpcodeInterrupter:
    """Calls a function with a ``KeyboardInterrupt`` raised at the n-th interrupt point of a target.

    The interrupt is raised in the calling thread, at the n-th point where
    the target's code executes an instruction at which a signal can raise
    it:
    - the entry of the function;
    - the instruction after a call returns;
    - the target of a backward jump;
    - a ``with`` statement, which models an interrupt of its blocking
      ``acquire()``.

    CPython checks for signals only there, not between the instructions of a
    ``with`` statement that has acquired its lock. Other code and other
    threads are not interrupted. Python 3.12 and later use ``sys.monitoring``, since a trace
    function gets no opcode events on the first call of a code object
    there; Python 3.11 uses ``sys.settrace``.

    Args:
        code: The code object of the target.
        n: The interrupt point to raise the interrupt at, counted from 1.
        action: A callable to run at that point instead of raising the
            interrupt, in whichever thread reaches it, to interleave another
            thread's call there. Only Python 3.12 and later support it.
    """

    def __init__(self, code, n, action=None):
        self.code = code
        self.n = n
        self.action = action
        self.count = 0
        self.fired = False
        # The injected interrupt, kept with its traceback as a caller that
        # handles it would keep it.
        self.error = None
        self._thread = threading.get_ident()
        self._points = self._interrupt_points(code)

    def __call__(self, fn, *args, **kwargs):
        """Call a function with the interrupt armed.

        Args:
            fn: The function, which runs the target.
            *args: Positional arguments of the function.
            **kwargs: Keyword arguments of the function.

        Returns:
            The return value of the function, or None if the interrupt fired.

        Raises:
            KeyboardInterrupt: If the function raises one that was not injected.
        """
        with self._armed():
            try:
                return fn(*args, **kwargs)
            except KeyboardInterrupt as e:
                if not self.fired:
                    raise
                self.error = e
                return None

    @staticmethod
    def _interrupt_points(code):
        """Find the offsets of the instructions at which a signal can raise an interrupt.

        Args:
            code: The code object.

        Returns:
            The set of offsets.
        """
        instructions = list(dis.get_instructions(code))
        entries = dis.Bytecode(code).exception_entries

        def handler(offset):
            # The innermost exception handler that covers the offset.
            covering = [e for e in entries if e.start <= offset < e.end]
            return min(covering, key=lambda e: e.end - e.start).target if covering else None

        points = set()
        for i, instruction in enumerate(instructions):
            name = instruction.opname
            if name == "RESUME" or name.startswith("BEFORE_WITH"):
                points.add(instruction.offset)
            elif name in ("CALL", "CALL_KW", "CALL_FUNCTION_EX") and i + 1 < len(instructions):
                after = instructions[i + 1].offset
                # A signal checked after the call is raised at the call, so
                # the interrupt goes to the next instruction only when the
                # same handler covers it; otherwise, as at a `return` that
                # ends a `try`, it is raised before the call.
                same = handler(after) == handler(instruction.offset)
                points.add(after if same else instruction.offset)
            elif name == "JUMP_BACKWARD":
                # The target offset; Instruction.jump_target is new in 3.13.
                points.add(instruction.argval)
        return points

    def _instruction(self, offset):
        """Count an interrupt point of the target in the calling thread, interrupting at the n-th.

        Args:
            offset: The offset of the instruction about to run.

        Raises:
            KeyboardInterrupt: At the n-th interrupt point.
        """
        if self.fired or offset not in self._points:
            return
        if self.action is None and threading.get_ident() != self._thread:
            return
        self.count += 1
        if self.count == self.n:
            self.fired = True
            if self.action is not None:
                self.action()
                return
            raise KeyboardInterrupt

    @contextmanager
    def _armed(self):
        monitoring = getattr(sys, "monitoring", None)
        if monitoring is None:
            previous = sys.gettrace()
            sys.settrace(self._trace_call)
            try:
                yield
            finally:
                sys.settrace(previous)
            return
        tool = monitoring.DEBUGGER_ID
        monitoring.use_tool_id(tool, "pyathena-tests")
        try:
            monitoring.register_callback(
                tool, monitoring.events.INSTRUCTION, lambda code, offset: self._instruction(offset)
            )
            monitoring.set_local_events(tool, self.code, monitoring.events.INSTRUCTION)
            yield
        finally:
            monitoring.set_local_events(tool, self.code, 0)
            monitoring.register_callback(tool, monitoring.events.INSTRUCTION, None)
            monitoring.free_tool_id(tool)

    def _trace_call(self, frame, event, arg):
        if frame.f_code is not self.code:
            return None
        frame.f_trace_opcodes = True
        return self._trace_opcode

    def _trace_opcode(self, frame, event, arg):
        if event == "opcode":
            self._instruction(frame.f_lasti)
        return self._trace_opcode


@contextmanager
def sigint_when(ready, timeout=EVENT_TIMEOUT):
    """Deliver a real SIGINT to the main thread once a condition holds.

    The signal interrupts a blocking call of the main thread, such as the
    acquisition of a lock or a wait for a future, as a user's Ctrl-C does.
    Only the first one is raised as ``KeyboardInterrupt``; it is repeated
    until handled, since a signal that arrives just before the main thread
    blocks can miss waking it. A late signal is ignored after the block.

    Args:
        ready: The condition, a callable without arguments, checked in a
            thread of the helper.
        timeout: The longest wait for the condition, in seconds.

    Yields:
        A list that holds the handled signal once it was raised.
    """
    handled = []
    stop = threading.Event()

    def handle_interrupt(signum, frame):
        # The list is checked instead of an event, whose set() takes a lock
        # that a nested call of this handler would wait for forever.
        if not handled:
            handled.append(signum)
            raise KeyboardInterrupt

    def interrupt():
        deadline = time.monotonic() + timeout
        while not ready():
            if stop.is_set() or time.monotonic() > deadline:
                return
            time.sleep(0.001)
        while not handled and not stop.is_set():
            signal.pthread_kill(threading.main_thread().ident, signal.SIGINT)
            time.sleep(0.05)

    thread = threading.Thread(target=interrupt, daemon=True)
    previous_handler = signal.signal(signal.SIGINT, handle_interrupt)
    try:
        thread.start()
        yield handled
    finally:
        signal.signal(signal.SIGINT, lambda signum, frame: None)
        stop.set()
        thread.join()
        signal.signal(signal.SIGINT, previous_handler)


def interrupt_each_opcode(target, case, limit=2000):
    """Run a case once for each opcode of a target, interrupting the target there.

    For n = 1, 2, and so on, ``case`` is called with an
    :class:`OpcodeInterrupter` for the n-th instruction, which it uses to call the
    code under test, and then checks the invariants that must hold after the
    interrupt. The loop ends with the first n that the target never reaches.

    Args:
        target: The function whose instructions are interrupted, or a method of it.
        case: The callable that sets up, runs, and checks one attempt.
        limit: The largest number of attempts, which a target that never
            returns would exceed.

    Returns:
        The number of opcodes that were interrupted.
    """
    code = getattr(target, "__func__", target).__code__
    n = 0
    while True:
        n += 1
        assert n <= limit, f"the target ran more than {limit} opcodes"
        interrupter = OpcodeInterrupter(code, n)
        case(interrupter)
        if not interrupter.fired:
            return n - 1


def s3_client_error(code, status, condition=None, bucket_name=None, operation="operation"):
    """Return the error that ``S3Core.call`` raises for an S3 error response.

    Args:
        code: The S3 error code, such as ``NoSuchKey``.
        status: The HTTP status code of the response.
        condition: The ``Condition`` of the error, such as ``If-None-Match``
            for a write that must not replace an object, if any.
        bucket_name: The ``BucketName`` of the error, such as the missing
            bucket of ``NoSuchBucket``, if any.
        operation: The name of the operation that failed, such as
            ``HeadObject``.

    Returns:
        The translated ``OSError``, raised from the botocore ``ClientError``,
        whose code ``S3ClientError.code_of`` reads.
    """
    error_info = {"Code": code, "Message": "The message of the error."}
    if condition:
        error_info["Condition"] = condition
    if bucket_name:
        error_info["BucketName"] = bucket_name
    error = ClientError(
        {"Error": error_info, "ResponseMetadata": {"HTTPStatusCode": status}}, operation
    )
    os_error = S3ClientError(error).os_error
    os_error.__cause__ = error
    return os_error


def mock_client(max_pool_connections=10):
    """Return a mock S3 client with a connection pool of the given size.

    The filesystems size their request pool from the ``max_pool_connections``
    of the S3 client when ``max_workers`` is not given.

    Args:
        max_pool_connections: The connection pool size of the S3 client.

    Returns:
        The mock S3 client.
    """
    client = MagicMock()
    client.meta.config.max_pool_connections = max_pool_connections
    return client


def mock_connection(max_pool_connections=10):
    """Return a mock connection whose S3 client has a connection pool of the given size.

    Args:
        max_pool_connections: The connection pool size of the S3 client.

    Returns:
        The mock connection.
    """
    connection = MagicMock()
    connection.s3_client = mock_client(max_pool_connections)
    return connection


def call_bounded(fn, *args, timeout=EVENT_TIMEOUT, **kwargs):
    """Call a function in a daemon thread, failing if it does not return within the timeout.

    A regression that blocks the call fails the test instead of hanging it.

    Args:
        fn: The function.
        *args: Positional arguments passed to the function.
        timeout: The longest call, in seconds.
        **kwargs: Keyword arguments passed to the function.

    Returns:
        The return value of the function.

    Raises:
        BaseException: The error that the function raised.
    """
    outcome = {}

    def run():
        try:
            outcome["result"] = fn(*args, **kwargs)
        except BaseException as e:
            outcome["error"] = e

    runner = threading.Thread(target=run, daemon=True)
    runner.start()
    runner.join(timeout)
    assert not runner.is_alive(), f"{fn!r} did not return within {timeout} s"
    if "error" in outcome:
        raise outcome.pop("error")
    return outcome.get("result")


def run_bounded(main, timeout=EVENT_TIMEOUT):
    """Run a coroutine with ``asyncio.run()``, failing if it does not end within the timeout.

    The event loop runs in a daemon thread, so that a shutdown of the loop
    that waits for a task that a regression blocks fails the test instead of
    hanging it, and does not keep the interpreter from exiting.

    Args:
        main: The coroutine function to run.
        timeout: The longest run, in seconds.

    Returns:
        The result of the coroutine.

    Raises:
        BaseException: The error that the run raised.
    """
    outcome = {}

    def run():
        try:
            outcome["result"] = asyncio.run(main())
        except BaseException as e:
            outcome["error"] = e

    runner = threading.Thread(target=run, daemon=True)
    runner.start()
    runner.join(timeout)
    assert not runner.is_alive(), f"asyncio.run() did not end within {timeout} s"
    if "error" in outcome:
        raise outcome["error"]
    return outcome.get("result")


def forking(test):
    """Mark a test that forks a child process.

    The test is skipped where ``os.fork()`` is not available, and the warning
    of Python 3.12 and later about forking a multi-threaded process is
    ignored.

    Args:
        test: The test function.

    Returns:
        The marked test function.
    """
    test = pytest.mark.filterwarnings(
        "ignore:.*fork\\(\\) may lead to deadlocks:DeprecationWarning"
    )(test)
    return pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork() is not available.")(test)


def run_in_forked_child(child, timeout=2 * EVENT_TIMEOUT):
    """Run a check in a forked child process, failing if the child does not exit in time.

    The child exits with the status 0 if the check returns a true value, and
    1 otherwise or if it raises, after printing the traceback, instead of
    returning to pytest. A child that
    a regression blocks is killed, so that the test fails instead of hanging.

    Args:
        child: The check, called without arguments in the child.
        timeout: The longest run of the child, in seconds.

    Returns:
        The exit code of the child.
    """
    pid = os.fork()
    if pid == 0:
        code = 1
        try:
            if child():
                code = 0
        except BaseException:
            # Shown in the captured output of the failed test.
            traceback.print_exc()
        finally:
            os._exit(code)
    status = (0, 0)
    try:
        deadline = time.monotonic() + timeout
        while (status := os.waitpid(pid, os.WNOHANG)) == (0, 0):
            assert time.monotonic() < deadline, f"the child did not exit within {timeout} s"
            time.sleep(0.05)
    finally:
        if status == (0, 0):
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
    return os.waitstatus_to_exitcode(status[1])


def shutdown_bounded(pool, timeout=EVENT_TIMEOUT):
    """Shut down an executor and wait for its calls, failing if they run past the timeout.

    The wait runs in a daemon thread, so that a call that a regression blocks
    fails the test instead of hanging it, and does not keep the interpreter
    from exiting through this wait.

    Args:
        pool: The executor, such as an ``S3ThreadPool``.
        timeout: The longest wait, in seconds.

    Raises:
        BaseException: The error that the shutdown raised.
    """
    errors = []

    def shutdown():
        try:
            pool.shutdown(wait=True)
        except BaseException as e:
            errors.append(e)

    waiter = threading.Thread(target=shutdown, daemon=True)
    waiter.start()
    waiter.join(timeout)
    assert not waiter.is_alive(), f"the calls of the executor did not end within {timeout} s"
    if errors:
        raise errors[0]


def overlapping_calls(calls, timeout=5, grace=0.5):
    """Return a callable that records the peak number of its overlapping calls.

    Until ``calls`` calls have overlapped, each call waits for that, or until
    the timeout. The calls of that first overlap then wait up to ``grace``
    seconds for another overlapping call, which only a caller that runs more
    than ``calls`` at once makes, so that the peak also shows an exceeded
    bound. Later calls do not wait.

    Args:
        calls: The number of calls to wait for.
        timeout: The longest wait of a call for the overlap, in seconds.
        grace: The longest wait of a call of the first overlap for one more,
            in seconds.

    Returns:
        The callable, which accepts and ignores any arguments, and a
        dictionary whose ``peak`` item is the peak number.
    """
    condition = threading.Condition()
    state = {"active": 0, "peak": 0, "released": False}

    def call(*args, **kwargs):
        with condition:
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
            condition.notify_all()
            # The peak, unlike the active calls, stays reached when the last
            # call returns before the others wake up.
            if not state["released"] and condition.wait_for(
                lambda: state["peak"] >= calls, timeout=timeout
            ):
                condition.wait_for(lambda: state["peak"] > calls, timeout=grace)
                state["released"] = True
        with condition:
            state["active"] -= 1

    return call, state


def read_query(name, **kwargs):
    template = _queries.get_template(name)
    return [q.strip() for q in template.render(**kwargs).split(";") if q and q.strip()]


def cached_file_systems(connection):
    """Return the filesystems in the fsspec instance cache that hold the connection's client."""
    return [
        fs
        for cls in (S3FileSystem, AioS3FileSystem)
        for fs in cls._cache.values()
        if fs.storage_options.get("client") is connection.s3_client
    ]


METADATA_OPERATIONS = ("get_table_metadata", "list_table_metadata", "list_databases")


def throttle_metadata_api(
    client,
    monkeypatch,
    code="ThrottlingException",
    message="Rate exceeded",
    operations=METADATA_OPERATIONS,
):
    """Make the Athena client's metadata requests fail with ``code``; return the call list."""
    calls = []

    def failing(operation):
        def fail(**kwargs):
            calls.append(operation)
            raise ClientError({"Error": {"Code": code, "Message": message}}, operation)

        return fail

    for operation in operations:
        monkeypatch.setattr(client, operation, failing(operation))
    return calls


def succeeded_query_execution_data(
    query_id,
    query,
    completion_date_time,
    schema="this_schema",
    catalog=None,
    statement_type=AthenaQueryExecution.STATEMENT_TYPE_DML,
    substatement_type="SELECT",
):
    """Build a succeeded query execution as ``BatchGetQueryExecution`` returns it.

    Args:
        query_id: The query execution ID.
        query: The query string.
        completion_date_time: The completion time.
        schema: The database the query ran against.
        catalog: The catalog named in the execution context, or None for none.
        statement_type: The ``StatementType``, or None to leave it out.
        substatement_type: The ``SubstatementType``, or None to leave it out.

    Returns:
        The ``QueryExecution`` dictionary.
    """
    context = {"Database": schema}
    if catalog is not None:
        context["Catalog"] = catalog
    execution = {
        "QueryExecutionId": query_id,
        "Query": query,
        "QueryExecutionContext": context,
        "EngineVersion": {"EffectiveEngineVersion": "Athena engine version 3"},
        "Status": {
            "State": AthenaQueryExecution.STATE_SUCCEEDED,
            "CompletionDateTime": completion_date_time,
        },
    }
    if statement_type is not None:
        execution["StatementType"] = statement_type
    if substatement_type is not None:
        execution["SubstatementType"] = substatement_type
    return execution


def succeeded_query_execution(
    query_id, query, completion_date_time, schema="this_schema", catalog=None
):
    """Build a succeeded SELECT query execution, as the result cache search lists it.

    Args:
        query_id: The query execution ID.
        query: The query string.
        completion_date_time: The completion time.
        schema: The database the query ran against.
        catalog: The catalog named in the execution context, or None for none.

    Returns:
        The query execution.
    """
    return AthenaQueryExecution(
        {
            "QueryExecution": succeeded_query_execution_data(
                query_id, query, completion_date_time, schema, catalog
            )
        }
    )


def cache_search_cursor(cursor_class, client):
    """Build a cursor whose result cache search sends its requests to a client stand-in.

    Args:
        cursor_class: The cursor class, such as ``Cursor`` or ``AioCursor``.
        client: The Athena client stand-in, such as ``QueryExecutionHistory``.

    Returns:
        The cursor, for the schema ``this_schema``.
    """
    cursor = cursor_class.__new__(cursor_class)  # bypass __init__ to avoid AWS calls
    # The search compares engines with the default of its engine argument,
    # Athena engine version 3, which succeeded_query_execution_data() reports.
    cursor._connection = MagicMock(_client=client, engine_version=None)
    cursor._retry_config = RetryConfig(attempt=1)
    cursor._work_group = None
    cursor._schema_name = "this_schema"
    cursor._catalog_name = None
    return cursor


# Athena's answers to a query or calculation that fails at its first status request,
# after a search that finds no earlier executions.
FAILED_EXECUTION_RESPONSES = {
    # The workgroup runs on Athena engine version 3.
    "GetWorkGroup": {
        "WorkGroup": {
            "Name": "primary",
            "Configuration": {
                "EngineVersion": {"EffectiveEngineVersion": "Athena engine version 3"}
            },
        }
    },
    "ListQueryExecutions": {"QueryExecutionIds": []},
    "StartQueryExecution": {"QueryExecutionId": "query-id"},
    "GetQueryExecution": {
        "QueryExecution": {
            "QueryExecutionId": "query-id",
            "Query": "SELECT 1",
            "StatementType": "DML",
            "Status": {"State": "FAILED", "StateChangeReason": "failed"},
        }
    },
    "StartCalculationExecution": {"CalculationExecutionId": "calculation-id", "State": "CREATING"},
    "GetCalculationExecutionStatus": {
        "Status": {"State": "FAILED"},
        "Statistics": {"DpuExecutionInMillis": 0},
    },
    "GetCalculationExecution": {
        "CalculationExecutionId": "calculation-id",
        "SessionId": "session",
        "Status": {"State": "FAILED", "StateChangeReason": "failed"},
        "Statistics": {"DpuExecutionInMillis": 0},
        "Result": {},
    },
}


# Athena's answers to a calculation that completes at its first status request.
COMPLETED_CALCULATION_RESPONSES = {
    **FAILED_EXECUTION_RESPONSES,
    "GetCalculationExecutionStatus": {
        "Status": {"State": "COMPLETED"},
        "Statistics": {"DpuExecutionInMillis": 0},
    },
    "GetCalculationExecution": {
        "CalculationExecutionId": "calculation-id",
        "SessionId": "session",
        "Status": {"State": "COMPLETED"},
        "Statistics": {"DpuExecutionInMillis": 0},
        "Result": {},
    },
}


def connect(schema_name: str = "default", **kwargs: Any) -> Connection[Any]:
    """Connect to Athena with the settings of the test environment.

    Args:
        schema_name: The schema name.
        **kwargs: More connection arguments. Without ``work_group``, the
            connection uses ``ENV.default_work_group`` and, unless
            ``engine_version`` is given, Athena engine version 3 for all of its
            queries, so that it sends no ``GetWorkGroup`` request. Parallel CI
            jobs exceed the rate limit of that request. A test of the engine
            lookup gives ``work_group``.

    Returns:
        The connection.
    """
    if "work_group" not in kwargs:
        kwargs["work_group"] = ENV.default_work_group
        kwargs.setdefault("engine_version", ATHENA_ENGINE_VERSION_3)
    return pyathena.connect(schema_name=schema_name, **kwargs)


async def connect_aio(schema_name: str = "default", **kwargs: Any) -> AioConnection:
    """Connect to Athena with an ``AioConnection`` and the settings of the test environment.

    Args:
        schema_name: The schema name.
        **kwargs: More connection arguments. Without ``work_group``, the
            connection uses ``ENV.default_work_group`` and, unless
            ``engine_version`` is given, Athena engine version 3 for all of its
            queries, so that it sends no ``GetWorkGroup`` request. Parallel CI
            jobs exceed the rate limit of that request. A test of the engine
            lookup gives ``work_group``.

    Returns:
        The connection.
    """
    if "work_group" not in kwargs:
        kwargs["work_group"] = ENV.default_work_group
        kwargs.setdefault("engine_version", ATHENA_ENGINE_VERSION_3)
    return await pyathena.aio_connect(schema_name=schema_name, **kwargs)


# The connection options that the engine helpers accept and add to the URL query.
ENGINE_OPTIONS = frozenset(
    {
        "bucket_count",
        "catalog_name",
        "cluster",
        "compression",
        "duration_seconds",
        "engine_version",
        "file_format",
        "glue_metadata_fallback",
        "kill_on_interrupt",
        "partition",
        "poll_interval",
        "result_reuse_enable",
        "result_reuse_minutes",
        "row_format",
        "serdeproperties",
        "tblproperties",
        "unload",
        "verify",
        "work_group",
    }
)


def _engine_url(driver: str, options: dict[str, Any]) -> URL:
    """Build the URL of an engine helper from ``SQLALCHEMY_CONNECTION_STRING``.

    Args:
        driver: The driver, such as ``rest`` or ``aiopandas``.
        options: Connection options from ``ENGINE_OPTIONS``, with plain values
            that the URL query encodes, such as ``"col_1,col_2"``.

    Returns:
        The URL of ``ENV.schema``, with the options added to its query. Without
        ``work_group`` and ``engine_version``, it gives Athena engine version 3,
        as ``connect()`` does.

    Raises:
        TypeError: If an option is not in ``ENGINE_OPTIONS``.
    """
    if unknown := sorted(options.keys() - ENGINE_OPTIONS):
        raise TypeError(f"Unknown engine options: {', '.join(unknown)}")
    if "work_group" not in options:
        options = {"engine_version": ATHENA_ENGINE_VERSION_3, **options}
    url = make_url(
        SQLALCHEMY_CONNECTION_STRING.format(
            region_name=ENV.region_name,
            schema_name=ENV.schema,
            s3_staging_dir=ENV.s3_staging_dir,
            location=ENV.s3_staging_dir,
        )
    )
    return url.set(drivername=f"awsathena+{driver}").update_query_dict(
        {key: str(value) for key, value in options.items()}
    )


def create_test_engine(driver: str = "rest", **options: Any) -> Engine:
    """Create an engine for ``ENV.schema`` with the settings of the test environment.

    Args:
        driver: The driver, such as ``rest`` or ``pandas``.
        **options: Connection options from ``ENGINE_OPTIONS``.

    Returns:
        The engine.

    Raises:
        TypeError: If an option is not in ``ENGINE_OPTIONS``.
    """
    return create_engine(_engine_url(driver, options))


def create_async_test_engine(driver: str = "aiorest", **options: Any) -> AsyncEngine:
    """Create an async engine for ``ENV.schema`` with the settings of the test environment.

    Args:
        driver: The driver, such as ``aiorest`` or ``aiopandas``.
        **options: Connection options from ``ENGINE_OPTIONS``.

    Returns:
        The engine.

    Raises:
        TypeError: If an option is not in ``ENGINE_OPTIONS``.
    """
    return create_async_engine(_engine_url(driver, options))


def signing_access_key(request: Any) -> str:
    """Return the access key ID that signed a prepared AWS request.

    Args:
        request: The prepared request, as a ``before-send`` handler receives it.

    Returns:
        The access key ID of the request's ``Authorization`` header.
    """
    authorization = request.headers["Authorization"].decode()
    return re.search(r"Credential=([^/]+)/", authorization).group(1)


class STSResponder:
    """Answer the STS requests of a botocore session with the given credentials, in order."""

    def __init__(self, credentials: list[tuple[str, datetime]] | None = None) -> None:
        """Register the responder on a new botocore session.

        Each response carries the secret key ``secret_key`` and the session
        token ``session_token``.

        Args:
            credentials: The access key ID and expiration of each response;
                by default, one response with the key ID ``ASIAROLE`` valid for
                an hour.
        """
        if credentials is None:
            credentials = [("ASIAROLE", datetime.now(UTC) + timedelta(hours=1))]
        self._credentials = iter(credentials)
        #: The parameters of each request, by name.
        self.requests: list[dict[str, str]] = []
        #: The access key ID that signed each request.
        self.signed_with: list[str] = []
        self.botocore_session = botocore.session.Session()
        self.botocore_session.register("before-send.sts", self._send)

    def _send(self, request: Any, **_: Any) -> AWSResponse:
        """Record the request and answer it with the next credentials.

        Args:
            request: The prepared STS request.
            **_: The other event arguments.

        Returns:
            The STS response.
        """
        body = request.body.decode() if isinstance(request.body, bytes) else request.body
        params = dict(parse_qsl(body))
        self.requests.append(params)
        self.signed_with.append(signing_access_key(request))
        action = params["Action"]
        credentials = next(self._credentials, None)
        if credentials is None:
            raise AssertionError(f"unexpected STS request: {action}")
        access_key_id, expiration = credentials
        xml = (
            f'<{action}Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
            f"<{action}Result><Credentials>"
            f"<AccessKeyId>{access_key_id}</AccessKeyId>"
            "<SecretAccessKey>secret_key</SecretAccessKey>"
            "<SessionToken>session_token</SessionToken>"
            f"<Expiration>{expiration.strftime('%Y-%m-%dT%H:%M:%SZ')}</Expiration>"
            f"</Credentials></{action}Result></{action}Response>"
        )
        return AWSResponse(request.url, 200, {}, RawBody(xml.encode()))


def record_client_arguments(
    monkeypatch: pytest.MonkeyPatch, *names: str
) -> dict[str, list[dict[str, Any]]]:
    """Record arguments of the clients that boto3 sessions create.

    ``boto3.session.Session.client()`` keeps working; only the named
    arguments of each call are recorded, whether passed by keyword or by
    position.

    Args:
        monkeypatch: The pytest monkeypatch fixture.
        *names: The keyword arguments to record, such as ``verify``.

    Returns:
        The recorded arguments of each client, in order, by service name,
        filled in as clients are created. An argument that a call leaves out
        is not recorded.
    """
    recorded: dict[str, list[dict[str, Any]]] = {}
    client = boto3.session.Session.client
    signature = inspect.signature(client)

    def recording_client(self: boto3.session.Session, *args: Any, **kwargs: Any) -> Any:
        arguments = signature.bind(self, *args, **kwargs).arguments
        recorded.setdefault(arguments["service_name"], []).append(
            {name: arguments[name] for name in names if name in arguments}
        )
        return client(self, *args, **kwargs)

    monkeypatch.setattr(boto3.session.Session, "client", recording_client)
    return recorded


def placeholder_connection(connection_class=Connection, **kwargs):
    """Build a connection with placeholder settings and credentials.

    Building it sends no request to AWS, unless ``kwargs`` ask for one, as
    ``role_arn`` does.

    Args:
        connection_class: The connection class, such as ``AioConnection``.
        **kwargs: Connection arguments that replace or add to the placeholders.

    Returns:
        The connection.
    """
    return connection_class(
        **{
            "region_name": "us-east-1",
            "s3_staging_dir": "s3://bucket/path/",
            "aws_access_key_id": "access_key",
            "aws_secret_access_key": "secret_key",
            **kwargs,
        }
    )


def assert_closes_result_sets_after_close(cursor_class):
    """Check that an AsyncCursor closes only the result sets created after it closes.

    The cursor sends no request to AWS: its queries start without one, and
    its result sets are created, one at a time, when the test releases them.

    Args:
        cursor_class: The AsyncCursor class.
    """
    cursor = placeholder_connection().cursor(cursor_class, max_workers=1)
    release = threading.Event()
    result_sets = []

    def collect(*args, **kwargs):
        assert release.wait(EVENT_TIMEOUT)
        result_sets.append(MagicMock())
        return result_sets[-1]

    with (
        patch.object(cursor, "_execute_query", return_value="query_id"),
        patch.object(cursor, "_collect_result_set", side_effect=collect),
    ):
        try:
            _, before = cursor.execute("SELECT 1")
            release.set()
            taken = before.result(EVENT_TIMEOUT)
            release.clear()
            _, after = cursor.execute("SELECT 1")
            cursor.close()
            release.set()
            assert after.result(EVENT_TIMEOUT) is result_sets[1]
        finally:
            release.set()
            cursor.close(wait=True)
    result_sets[1].close.assert_called_once_with()
    taken.close.assert_not_called()


def assert_close_stops_waiting_futures(cursor_class):
    """Check that closing an AsyncCursor stops the futures that wait for a query.

    The cursor sends no request to AWS. First, its query stays running, and it
    waits a minute between status requests, so that the futures of
    ``execute()``, ``description()``, and ``poll()`` end within
    ``EVENT_TIMEOUT`` only because the close ends their wait; a ``cancel()``
    queued behind them still runs. Then the cursor closes during the status
    request that reports the query finished, and each future still raises
    instead of building a result set from the placeholder execution.

    Args:
        cursor_class: The AsyncCursor class.
    """
    submitters = (
        lambda cursor: cursor.execute("SELECT 1")[1],
        lambda cursor: cursor.description("query_id"),
        lambda cursor: cursor.poll("query_id"),
    )
    cursor = placeholder_connection().cursor(cursor_class, poll_interval=60, max_workers=3)
    # The three futures and the test; a second status request would time out here.
    polled = threading.Barrier(4)

    def running(query_id):
        polled.wait(EVENT_TIMEOUT)
        return SimpleNamespace(state=AthenaQueryExecution.STATE_RUNNING)

    with (
        patch.object(cursor, "_execute_query", return_value="query_id"),
        patch.object(cursor, "_get_query_execution", side_effect=running) as status,
        patch.object(cursor, "_cancel") as cancel,
    ):
        try:
            futures = [submit(cursor) for submit in submitters]
            polled.wait(EVENT_TIMEOUT)
            cancelled = cursor.cancel("query_id")
            cursor.close()
            for future in futures:
                with pytest.raises(ProgrammingError, match=r"Cursor is closed\."):
                    future.result(EVENT_TIMEOUT)
            cancelled.result(EVENT_TIMEOUT)
        finally:
            polled.abort()
            cursor.close(wait=True)
    assert status.call_count == 3
    cancel.assert_called_once_with("query_id")

    for submit in submitters:
        cursor = placeholder_connection().cursor(cursor_class)

        def finished(query_id, cursor=cursor):
            cursor.close()
            return SimpleNamespace(state=AthenaQueryExecution.STATE_SUCCEEDED)

        with (
            patch.object(cursor, "_execute_query", return_value="query_id"),
            patch.object(cursor, "_get_query_execution", side_effect=finished),
        ):
            future = submit(cursor)
            with pytest.raises(ProgrammingError, match=r"Cursor is closed\."):
                future.result(EVENT_TIMEOUT)


def csv_result_responses():
    """Build the responses of a query that succeeds with a CSV result file, without AWS.

    The result has one integer column, ``a``; ``GetQueryResults`` returns no rows.

    Returns:
        The response to each operation name, for :func:`answered_requests`.
    """
    return {
        **FAILED_EXECUTION_RESPONSES,
        "GetQueryExecution": {
            "QueryExecution": {
                **succeeded_query_execution_data("query-id", "SELECT 1", datetime.now(UTC)),
                "ResultConfiguration": {"OutputLocation": "s3://bucket/path/query-id.csv"},
            }
        },
        "GetQueryResults": query_results_response([("a", "integer")]),
    }


def assert_description_reads_only_metadata(cursor_class):
    """Check that ``description()`` of an AsyncCursor reads only the result metadata.

    For a CSV result, the future requests one row of ``GetQueryResults`` and
    reads no result file: the connection sends no other request. A request
    to S3, which a read of the result file starts with (``HeadObject``),
    fails without leaving the process.

    Args:
        cursor_class: The AsyncCursor class.
    """
    cursor = placeholder_connection().cursor(cursor_class)
    s3_client = cursor.connection.s3_client
    try:
        with (
            answered_requests(cursor.connection.client, csv_result_responses()) as requests,
            patch.object(s3_client, "_make_api_call", side_effect=AssertionError("S3 request")),
        ):
            description = cursor.description("query-id").result(EVENT_TIMEOUT)
    finally:
        cursor.close(wait=True)
    assert description == [("a", "integer", None, None, 3, 0, "UNKNOWN")]
    assert [operation for operation, _ in requests] == ["GetQueryExecution", "GetQueryResults"]
    assert requests[1][1]["MaxResults"] == 1


def offline_spark_cursor(cursor_class):
    """Build a Spark cursor on a connection that sends no request to AWS on its own.

    The cursor reports a started session, ``session``, which closing it leaves
    alone.

    Args:
        cursor_class: The Spark cursor class.

    Returns:
        The cursor.
    """
    conn = placeholder_connection()
    with patch.object(SparkBaseCursor, "_start_session", return_value="session"):
        return conn.cursor(cursor_class, terminate_session_on_close=False)


@contextmanager
def answered_requests(client, responses=FAILED_EXECUTION_RESPONSES):
    """Answer each request of a boto3 client once, without AWS, and record them.

    A repeated request raises ``AssertionError``, so that a cursor that keeps
    polling stops instead of waiting for ever, and the block then raises it too,
    also when the cursor caught it.

    Args:
        client: The boto3 client.
        responses: The response to each operation name.

    Yields:
        The operation name and parameters of each request, in order.
    """
    requests = []
    repeated = []

    def answer(operation, parameters):
        if any(operation == requested for requested, _ in requests):
            repeated.append(operation)
            raise AssertionError(f"repeated {operation} request")
        requests.append((operation, parameters))
        return responses[operation]

    with patch.object(client, "_make_api_call", side_effect=answer):
        yield requests
    assert not repeated, f"repeated requests: {repeated}"


class QueryExecutionHistory:
    """An Athena client stand-in that lists the query executions of a work group.

    ``ListQueryExecutions`` returns up to ``MaxResults`` IDs per page in the given
    order, latest first as Athena lists them, and ``BatchGetQueryExecution``
    returns their executions.

    Attributes:
        executions: The ``QueryExecution`` dictionaries, latest first.
        list_requests: The parameters of each ``ListQueryExecutions`` request.
    """

    def __init__(self, executions):
        """Initialize the history.

        Args:
            executions: The ``QueryExecution`` dictionaries, latest first.
        """
        self.executions = executions
        self.list_requests = []

    def list_query_executions(self, **request):
        """List a page of query execution IDs.

        Args:
            **request: The request parameters: ``MaxResults``, the ``NextToken``
                of a later page, and others such as ``WorkGroup``.

        Returns:
            The response, with a ``NextToken`` unless the page is the last.
        """
        self.list_requests.append(request)
        # ListQueryExecutions rejects a MaxResults above 50.
        if request["MaxResults"] > 50:
            raise ClientError(
                {"Error": {"Code": "InvalidRequestException", "Message": "MaxResults"}},
                "ListQueryExecutions",
            )
        start = int(request.get("NextToken", 0))
        end = start + request["MaxResults"]
        response = {
            "QueryExecutionIds": [e["QueryExecutionId"] for e in self.executions[start:end]]
        }
        if end < len(self.executions):
            response["NextToken"] = str(end)
        return response

    def batch_get_query_execution(self, **request):
        """Get the executions of query execution IDs.

        Args:
            **request: The request parameters, with ``QueryExecutionIds``.

        Returns:
            The response.
        """
        executions = {e["QueryExecutionId"]: e for e in self.executions}
        return {"QueryExecutions": [executions[i] for i in request["QueryExecutionIds"]]}


def unreachable_glue(connection):
    """A Glue client for the connection that sends requests to a closed proxy port."""
    return GlueMetadataClient(
        connection.session,
        connection.region_name,
        Config(
            proxies={"https": "http://127.0.0.1:9"},
            connect_timeout=1,
            retries={"mode": "standard", "max_attempts": 1},
        ),
        {},
    )


# TIME values of several precisions, with and without a time zone, TIMESTAMP WITH TIME
# ZONE values with UTC offsets and a zone name, NULL JSON and TIME values, and the row
# that every cursor should fetch for them.
CONVERTED_VALUES_QUERY = """
SELECT
  1 AS col
  ,CAST('12:34:56' AS TIME(0)) AS col_time_0
  ,CAST('12:34:56.123456789' AS TIME(9)) AS col_time_9
  ,CAST('12:34:56.789 +09:00' AS TIME WITH TIME ZONE) AS col_time_tz
  ,CAST('12:34:56 -05:30' AS TIME(0) WITH TIME ZONE) AS col_time_tz_0
  ,CAST(NULL AS TIME WITH TIME ZONE) AS col_time_tz_null
  ,CAST(NULL AS JSON) AS col_json_null
  ,TIMESTAMP '2024-02-29 23:59:58.123 +05:30' AS col_timestamp_tz
  ,TIMESTAMP '2024-02-29 23:59:58.123 -08:00' AS col_timestamp_tz_negative
  ,TIMESTAMP '2024-02-29 23:59:58.123 America/New_York' AS col_timestamp_tz_name
  ,CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS col_timestamp_tz_null
  ,CAST(NULL AS TIME) AS col_time_null
"""
CONVERTED_VALUES_ROW = (
    1,
    datetime(2000, 1, 1, 12, 34, 56).time(),
    datetime(2000, 1, 1, 12, 34, 56, 123456).time(),
    datetime(2000, 1, 1, 12, 34, 56, 789000, tzinfo=timezone(timedelta(hours=9))).timetz(),
    datetime(2000, 1, 1, 12, 34, 56, tzinfo=timezone(-timedelta(hours=5, minutes=30))).timetz(),
    None,
    None,
    datetime(2024, 2, 29, 23, 59, 58, 123000, tzinfo=timezone(timedelta(hours=5, minutes=30))),
    datetime(2024, 2, 29, 23, 59, 58, 123000, tzinfo=timezone(-timedelta(hours=8))),
    datetime(2024, 2, 29, 23, 59, 58, 123000, tzinfo=ZoneInfo("America/New_York")),
    None,
    None,
)

# A TIMESTAMP WITH TIME ZONE value in the hour that a DST transition repeats. Athena
# writes 05:30 and 06:30 UTC both as 2020-11-01 01:30:00.000 America/New_York.
AMBIGUOUS_TIME_ZONE_QUERY = """
SELECT at_timezone(TIMESTAMP '2020-11-01 06:30:00 UTC', 'America/New_York') AS col_timestamp_tz
"""

# Values that the cursors reading CSV result files must read the same way from the
# GetQueryResults rows of managed query result storage.
RESULT_FILE_VALUES_QUERY = """
SELECT * FROM (VALUES
  (1, 'a,"b"' || chr(10) || 'c', '', DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05.123',
   CAST('2020-01-02 03:04:05.123456' AS TIMESTAMP(6)), CAST('12.30' AS DECIMAL(10, 2)), X'0102',
   ARRAY[1, 2], MAP(ARRAY['k'], ARRAY[1]), CAST(ROW(1, 'x') AS ROW(a INTEGER, b VARCHAR)),
   json_parse('{"a": [1, 2]}'), BIGINT '9007199254740993',
   CAST('2020-01-02 03:04:05.123456789012' AS TIMESTAMP(12))),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
) AS t(col_int, col_varchar, col_empty, col_date, col_timestamp, col_timestamp_6, col_decimal,
       col_varbinary, col_array, col_map, col_row, col_json, col_bigint, col_timestamp_12)
ORDER BY col_int
"""


# Athena DuckDB values of the types that ArrowCursor, PandasCursor, and PolarsCursor read from
# GetQueryResultStream into types other than those of the stream, and of some that
# they keep, in the columns of the query. The columns are listed in
# RESULT_STREAM_FRAME_COLUMNS.
RESULT_STREAM_FRAME_QUERY = """
SELECT
  true AS bo, NULL::INTEGER AS n,
  CAST('170141183460469231731687303715884105727' AS HUGEINT) AS hi,
  CAST('340282366920938463463374607431768211455' AS UHUGEINT) AS uhi,
  12.34::DECIMAL(10, 2) AS dec, DATE '2024-01-02' AS dt,
  TIMESTAMP '2024-01-02 03:04:05.123456' AS ts, TIMESTAMPTZ '2024-01-02 03:04:05+00' AS tstz,
  TIMETZ '03:04:05.123456+05:30' AS tz, '6fa459ea-ee8a-3ca4-894e-db77e160355e'::UUID AS u,
  '{"a": 1}'::JSON AS j, INTERVAL '1 year 2 months 3 days 04:05:06.789' AS iv,
  '101'::BIT AS bit, (-256)::BIGNUM AS bn, 'POINT(1 2)'::GEOMETRY AS g,
  [1::HUGEINT, NULL] AS l, {'u': '6fa459ea-ee8a-3ca4-894e-db77e160355e'::UUID, 'b': true} AS st,
  MAP {'k': 1::HUGEINT} AS m,
  TIMESTAMP_NS '2024-01-02 03:04:05.123456789' AS ts_ns, TIME_NS '00:00:00.000000001' AS t_ns
"""
RESULT_STREAM_FRAME_COLUMNS = [
    "bo",
    "n",
    "hi",
    "uhi",
    "dec",
    "dt",
    "ts",
    "tstz",
    "tz",
    "u",
    "j",
    "iv",
    "bit",
    "bn",
    "g",
    "l",
    "st",
    "m",
    "ts_ns",
    "t_ns",
]
# The nanoseconds of the TIMESTAMP_NS and TIME_NS values of RESULT_STREAM_FRAME_QUERY.
RESULT_STREAM_FRAME_TS_NS = 1_704_164_645_123_456_789
RESULT_STREAM_FRAME_T_NS = 1
# The text values of RESULT_STREAM_FRAME_QUERY, as DuckDB writes them.
RESULT_STREAM_FRAME_TEXT = {
    "tz": "03:04:05.123456+05:30",
    "u": "6fa459ea-ee8a-3ca4-894e-db77e160355e",
    "j": '{"a": 1}',
    "bit": "101",
    "bn": "-256",
}
# The WKB of POINT(1 2), as the GEOMETRY value of RESULT_STREAM_FRAME_QUERY.
RESULT_STREAM_FRAME_POINT = bytes.fromhex("0101000000000000000000f03f0000000000000040")
# The rows of a query of 5,000 rows, which span three record batches of the stream,
# since DuckDB writes them with 2,048 rows each.
RESULT_STREAM_CHUNKS_QUERY = "SELECT i FROM range(0, 5000) t(i) ORDER BY i"


# A Spark job whose executor tasks sleep, so that StopCalculationExecution can cancel it.
CANCELABLE_SPARK_JOB = """
import time
from pyspark.sql.functions import udf

slow = udf(lambda x: (time.sleep(90), x)[1], "long")
spark.range(0, 2, 1, 2).select(slow("id")).collect()
"""


def wait_for_spark_job(client, calculation_id, timeout=120, job_start_delay=10):
    """Wait until a calculation runs, then give its Spark job time to reach the executors.

    Args:
        client: The Athena client.
        calculation_id: The calculation execution ID.
        timeout: Seconds to wait for the RUNNING state.
        job_start_delay: Seconds to wait after the RUNNING state.

    Raises:
        AssertionError: If the calculation does not reach the RUNNING state in time.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get_calculation_execution_status(CalculationExecutionId=calculation_id)
        state = response["Status"]["State"]
        if state == AthenaCalculationExecutionStatus.STATE_RUNNING:
            time.sleep(job_start_delay)
            return
        assert state not in (
            AthenaCalculationExecutionStatus.STATE_COMPLETED,
            AthenaCalculationExecutionStatus.STATE_FAILED,
            AthenaCalculationExecutionStatus.STATE_CANCELED,
        ), f"Calculation {calculation_id} ended as {state} before it was canceled."
        time.sleep(1)
    raise AssertionError(f"Calculation {calculation_id} did not start in {timeout} seconds.")


def decorated(impl):
    """Wrap a SQLAlchemy type in a TypeDecorator.

    Args:
        impl: The type the decorator delegates to.

    Returns:
        A TypeDecorator instance whose implementation is ``impl``.
    """
    return type("Decorated", (types.TypeDecorator,), {"impl": impl, "cache_ok": True})()


_EVENTS = Table("events", MetaData(), Column("id", types.Integer), Column("name", types.String))

# Statements for each ``do_execute*`` method of the SQLAlchemy dialect, as
# (statement, parameters, execution options, the first QueryString sent under
# ``pyathena.paramstyle = "qmark"``). The engine renders bound values and sends
# no execution parameters.
DIALECT_EXECUTE_STATEMENTS = [
    pytest.param(
        select(literal_column("'a%b'"))
        .select_from(_EVENTS)
        .where(_EVENTS.c.id == 1, _EVENTS.c.name == "O'Brien"),
        None,
        {},
        "SELECT 'a%b' \nFROM events \nWHERE events.id = 1 AND events.name = 'O''Brien'",
        id="bind-and-percent",
    ),
    pytest.param(
        text("INSERT INTO events (id) VALUES (:id)"),
        [{"id": 1}, {"id": 2}],
        {},
        "INSERT INTO events (id) VALUES (1)",
        id="executemany",
    ),
    pytest.param(
        text(" SELECT '%' "),
        None,
        {"no_parameters": True},
        # The cursor does not format the statement, so its compiled %% stays.
        "SELECT '%%'",
        id="no-parameters",
    ),
]


def started_queries(requests):
    """Select the ``StartQueryExecution`` requests that ``answered_requests`` recorded.

    Args:
        requests: The recorded ``(operation, parameters)`` pairs.

    Returns:
        The ``(QueryString, ExecutionParameters)`` pair of each such request, with
        ``None`` for a request without execution parameters.
    """
    return [
        (parameters["QueryString"], parameters.get("ExecutionParameters"))
        for operation, parameters in requests
        if operation == "StartQueryExecution"
    ]


def recording_engine(
    rowcounts=None,
    query="",
    config=None,
    rows=None,
    cursor_kwargs=None,
    engine_profile=ENGINE_VERSION_3,
    **kwargs,
):
    """Create an engine whose DB API connection records statements offline.

    Args:
        rowcounts: Row counts reported by successive cursor calls. By default,
            a call reports the number of rows it inserted.
        query: The query string of the connection URL, without ``?``.
        config: String engine options to pass through ``engine_from_config``
            instead of calling ``create_engine`` directly.
        rows: Result rows that each ``execute()`` returns, as tuples of the
            values Athena returns. By default, a statement returns no rows.
        cursor_kwargs: The connection's ``cursor_kwargs``. The connection's
            ``schema_name`` is ``default``, the URL database, and its
            ``s3_staging_dir`` and ``catalog_name`` are those of the URL query
            (the environment variable is not read), else ``None`` and
            ``awsdatacatalog``.
        engine_profile: The engine that the connection reports for its queries.
        **kwargs: Additional keyword arguments for ``create_engine``.

    Returns:
        A tuple of the engine and the list of recorded
        ``(method, operation, parameters)`` calls.
    """
    calls = []
    counts = iter(rowcounts or ())
    query_options = dict(parse_qsl(query))

    class RecordingCursor:
        description = None
        rowcount = -1

        def execute(self, operation, parameters=None, **_):
            calls.append(("execute", operation, parameters))
            inserted = sum(1 for key in parameters if key.startswith("id"))
            self.rowcount = next(counts, inserted)
            if rows is not None:
                self.description = [
                    (f"col_{i}", "varchar", None, None, None, None, True)
                    for i in range(len(rows[0]))
                ]
                self._rows = iter(rows)

        def executemany(self, operation, seq_of_parameters, **_):
            calls.append(("executemany", operation, seq_of_parameters))
            self.rowcount = next(counts, len(seq_of_parameters))

        def fetchone(self):
            return next(self._rows, None)

        def close(self):
            pass

    connection = SimpleNamespace(
        cursor=RecordingCursor,
        close=lambda: None,
        commit=lambda: None,
        rollback=lambda: None,
        schema_name="default",
        s3_staging_dir=query_options.get("s3_staging_dir"),
        catalog_name=query_options.get("catalog_name", "awsdatacatalog"),
        cursor_kwargs=cursor_kwargs or {},
        work_group=None,
        _lookup_engine_profile=lambda work_group: (engine_profile, True),
    )
    url = f"awsathena+rest://athena.us-west-2.amazonaws.com/default?{query}"
    if config is not None:
        configuration = {"sqlalchemy.url": url}
        configuration.update({f"sqlalchemy.{key}": value for key, value in config.items()})
        engine = engine_from_config(configuration, creator=lambda: connection, **kwargs)
    else:
        engine = create_engine(url, creator=lambda: connection, **kwargs)
    return engine, calls


def executed_sql(statement, parameters=None):
    """Execute a statement through ``recording_engine`` and format what the cursor receives.

    Bind processors and SQLAlchemy's bind name escaping apply as in a real
    execution, and ``DefaultParameterFormatter`` renders the parameters as
    ``Cursor.execute()`` would.

    Args:
        statement: SQLAlchemy statement to execute.
        parameters: Execution parameters for the statement.

    Returns:
        The formatted SQL of the single recorded call.
    """
    engine, calls = recording_engine()
    with engine.connect() as conn:
        conn.execute(statement, parameters)
    ((_, operation, formatted_parameters),) = calls
    return DefaultParameterFormatter().format(operation, formatted_parameters)


def fetched_scalar(statement, value):
    """Execute a statement through ``recording_engine`` and return its processed result.

    Args:
        statement: SQLAlchemy statement that selects one column.
        value: The value that the cursor returns for that column, as Athena returns it.

    Returns:
        The value after SQLAlchemy's result processing.
    """
    engine, _ = recording_engine(rows=[(value,)])
    with engine.connect() as conn:
        return conn.execute(statement).scalar_one()


BINARY_VALUES = (
    None,
    b"",
    b"\x00\xff'\\%",
    bytes(range(256)),
    bytearray(b"\x00\xff"),
    memoryview(b"\x00\xff"),
)


def binary_columns():
    """Cast each binary value to each binary type, as a bound and as a literal-execute parameter.

    Returns:
        A tuple of the column expressions to select and the row that Athena returns for them.
    """
    cases = [
        (type_, value, literal_execute)
        for type_ in (types.LargeBinary, types.BINARY, types.VARBINARY)
        for value in BINARY_VALUES
        for literal_execute in (False, True)
    ]
    columns = [
        cast(literal(value, type_=type_, literal_execute=literal_execute), type_)
        for type_, value, literal_execute in cases
    ]
    expected = tuple(None if value is None else bytes(value) for _, value, _ in cases)
    return columns, expected


def wait_for_spark_session_state(client, session_id, state, timeout=120):
    """Wait until a Spark session reaches a state.

    Args:
        client: The Athena client.
        session_id: The session ID.
        state: The session state to wait for.
        timeout: Seconds to wait.

    Raises:
        AssertionError: If the session does not reach the state in time.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if client.get_session_status(SessionId=session_id)["Status"]["State"] == state:
            return
        time.sleep(1)
    raise AssertionError(f"Session {session_id} did not become {state} in {timeout} seconds.")


class ImmediateExecutor:
    """An executor that runs each call when it is submitted."""

    def __init__(self, max_workers=None):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def shutdown(self, wait=True, cancel_futures=False):
        pass

    def submit(self, fn, *args, **kwargs):
        future = self._new_future()
        try:
            future.set_result(fn(*args, **kwargs))
        except Exception as e:
            future.set_exception(e)
        return future

    def _new_future(self):
        return Future()


def interrupt_start_waits(started, release, interrupts=1):
    """Patch the wait for a start request on a helper thread to raise KeyboardInterrupt.

    The first ``interrupts`` waits raise ``KeyboardInterrupt`` once the request
    has started; later waits release the request and wait for it.

    Args:
        started: Set when the start request starts.
        release: Releases the start request.
        interrupts: How many waits raise.

    Returns:
        The patcher, and the list of raised interrupts.
    """
    raised = []

    def interrupting_wait(futures, timeout=None):
        if len(raised) < interrupts:
            assert started.wait(EVENT_TIMEOUT)
            raised.append(KeyboardInterrupt())
            raise raised[-1]
        release.set()
        return wait(futures, timeout)

    return patch("pyathena.common.wait", side_effect=interrupting_wait), raised


# A source object larger than a single CopyObject request allows, copied
# from bucket/src to bucket/dst by a multipart copy of two parts with the
# maximum block size (GH-973).
MULTIPART_COPY_BLOCK_SIZE = S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
MULTIPART_COPY_SIZE = MULTIPART_COPY_BLOCK_SIZE + S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
MULTIPART_COPY_EXPIRES = datetime(2030, 1, 1, tzinfo=UTC)
MULTIPART_COPY_KWARGS = {
    # Ignored with the default COPY directives, as CopyObject ignores them.
    "ContentType": "text/plain",
    "Tagging": "ignored=1",
    # Not metadata: sent to CreateMultipartUpload.
    "StorageClass": "STANDARD_IA",
    "RequestPayer": "requester",
    "ExpectedBucketOwner": "111111111111",
    "ExpectedSourceBucketOwner": "222222222222",
    # A source condition: sent to the part copies only.
    "CopySourceIfMatch": '"src"',
}


# The CopyObject parameters of a move from an SSE-C, requester-pays source
# with an expected owner (GH-1333).
MOVE_SOURCE_PARAMS = {
    "CopySourceSSECustomerAlgorithm": "AES256",
    "CopySourceSSECustomerKey": "k" * 32,
    "RequestPayer": "requester",
    "ExpectedSourceBucketOwner": "111111111111",
}


def stub_move_with_source_params(stubber):
    """Queue the requests of a move of bucket/a and bucket/a/x onto bucket/c.

    The move is made with MOVE_SOURCE_PARAMS, and no object exists at
    bucket/a. Because both sources have the same destination, the move
    depends on whether they are objects, so both are looked up. The copy of
    bucket/a looks it up again and skips it as a directory, and the copy of
    bucket/a/x uses its cached lookup. The lookups of the sources receive
    the parameters that authorize the access to the source, and the deletion
    of the copied source those that DeleteObjects accepts.

    Args:
        stubber: The Stubber of the S3 client.
    """
    lookup = {
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": "k" * 32,
        "RequestPayer": "requester",
        "ExpectedBucketOwner": "111111111111",
    }
    # A lookup of bucket/a, which finds no object.
    missing_a = {
        "service_error_code": "404",
        "http_status_code": 404,
        "expected_params": {"Bucket": "bucket", "Key": "a", **lookup},
    }
    stubber.add_client_error("head_object", **missing_a)
    stubber.add_response(
        "head_object", {"ContentLength": 1}, {"Bucket": "bucket", "Key": "a/x", **lookup}
    )
    stubber.add_client_error("head_object", **missing_a)
    stubber.add_response(
        "list_objects_v2",
        # As the lookup of bucket/a/x found it (GH-1525: a probe that lists it
        # otherwise evicts that lookup).
        {"KeyCount": 1, "Contents": [{"Key": "a/x", "Size": 1}]},
        {
            "Bucket": "bucket",
            "Prefix": "a/",
            "Delimiter": "/",
            "MaxKeys": 1,
            "RequestPayer": "requester",
            "ExpectedBucketOwner": "111111111111",
        },
    )
    stubber.add_response(
        "copy_object",
        {},
        {
            "CopySource": {"Bucket": "bucket", "Key": "a/x"},
            "Bucket": "bucket",
            "Key": "c",
            **MOVE_SOURCE_PARAMS,
        },
    )
    stubber.add_response(
        "delete_objects",
        {},
        {
            "Bucket": "bucket",
            "Delete": {"Objects": [{"Key": "a/x"}], "Quiet": True},
            "RequestPayer": "requester",
            "ExpectedBucketOwner": "111111111111",
        },
    )


def _annotation(name):
    return {"AnnotationName": name, "LastModified": MULTIPART_COPY_EXPIRES, "Size": 1}


def stub_multipart_copy(
    stubber, fail_list=False, fail_part=False, fail_abort=False, fail_annotation=False
):
    """Queue the requests of a multipart copy with MULTIPART_COPY_KWARGS.

    The source, in a versioned bucket, has user-defined metadata, a tag and
    two annotations listed on two pages, which are copied with the default
    COPY directives from the version that HeadObject reports.

    Args:
        stubber: The Stubber of the S3 client.
        fail_list: Deny the listing of the annotations; nothing is written
            then.
        fail_part: Fail the second part copy with an error that is not
            retried; the upload is then aborted.
        fail_abort: Deny that abort, with fail_part.
        fail_annotation: Fail the write of the first annotation; the other
            annotation is still copied.
    """
    source = {
        "Bucket": "bucket",
        "Key": "src",
        "RequestPayer": "requester",
        "ExpectedBucketOwner": "222222222222",
    }
    destination = {
        "Bucket": "bucket",
        "Key": "dst",
        "RequestPayer": "requester",
        "ExpectedBucketOwner": "111111111111",
    }
    stubber.add_response(
        "head_object",
        {
            "ContentLength": MULTIPART_COPY_SIZE,
            "ContentType": "text/csv",
            "CacheControl": "max-age=60",
            "Expires": MULTIPART_COPY_EXPIRES,
            "StorageClass": "GLACIER_IR",
            "Metadata": {"owner": "etl"},
            "VersionId": "v-src",
        },
        # The source condition reaches HeadObject too (GH-1521).
        {**source, "IfMatch": '"src"'},
    )
    # The version that HeadObject reports is read from then on.
    source = {**source, "VersionId": "v-src"}
    stubber.add_response("get_object_tagging", {"TagSet": [{"Key": "t 1", "Value": "v1"}]}, source)
    # The annotations are listed before anything is written.
    if fail_list:
        stubber.add_client_error(
            "list_object_annotations", "AccessDenied", 403, expected_params=source
        )
        return
    stubber.add_response(
        "list_object_annotations",
        {"Annotations": [_annotation("a1")], "NextContinuationToken": "next"},
        source,
    )
    stubber.add_response(
        "list_object_annotations",
        {"Annotations": [_annotation("a2")]},
        {**source, "ContinuationToken": "next"},
    )
    stubber.add_response(
        "create_multipart_upload",
        {"Bucket": "bucket", "Key": "dst", "UploadId": "u"},
        {
            **destination,
            "CacheControl": "max-age=60",
            "ContentType": "text/csv",
            "Expires": MULTIPART_COPY_EXPIRES,
            "Metadata": {"owner": "etl"},
            "Tagging": "t+1=v1",
            "StorageClass": "STANDARD_IA",
        },
    )
    ranges = {
        1: (0, MULTIPART_COPY_BLOCK_SIZE - 1),
        2: (MULTIPART_COPY_BLOCK_SIZE, MULTIPART_COPY_SIZE - 1),
    }
    for part_number in (1, 2):
        part = {
            **destination,
            "CopySource": {"Bucket": "bucket", "Key": "src", "VersionId": "v-src"},
            "UploadId": "u",
            "PartNumber": part_number,
            "CopySourceRange": "bytes={}-{}".format(*ranges[part_number]),
            "CopySourceIfMatch": '"src"',
            "ExpectedSourceBucketOwner": "222222222222",
        }
        if fail_part and part_number == 2:
            stubber.add_client_error(
                "upload_part_copy", "InvalidRequest", "part failed", 400, expected_params=part
            )
            abort = {**destination, "UploadId": "u"}
            if fail_abort:
                stubber.add_client_error(
                    "abort_multipart_upload",
                    "AccessDenied",
                    "abort denied",
                    403,
                    expected_params=abort,
                )
            else:
                stubber.add_response("abort_multipart_upload", {}, abort)
            return
        stubber.add_response(
            "upload_part_copy", {"CopyPartResult": {"ETag": f'"p{part_number}"'}}, part
        )
    stubber.add_response(
        "complete_multipart_upload",
        {"ETag": '"dst"', "VersionId": "v-dst"},
        {
            **destination,
            "UploadId": "u",
            "MultipartUpload": {
                "Parts": [{"ETag": '"p1"', "PartNumber": 1}, {"ETag": '"p2"', "PartNumber": 2}]
            },
        },
    )
    for name in ("a1", "a2"):
        payload = f"payload of {name}".encode()
        stubber.add_response(
            "get_object_annotation",
            {"AnnotationPayload": StreamingBody(io.BytesIO(payload), len(payload))},
            {**source, "AnnotationName": name},
        )
        put = {
            **destination,
            "AnnotationName": name,
            "AnnotationPayload": payload,
            "VersionId": "v-dst",
            "ObjectIfMatch": '"dst"',
        }
        if fail_annotation and name == "a1":
            stubber.add_client_error(
                "put_object_annotation", "AccessDenied", 403, expected_params=put
            )
            continue
        stubber.add_response("put_object_annotation", {}, put)


def query_results_response(columns):
    """Build a ``GetQueryResults`` response with the metadata of the given columns.

    Args:
        columns: The (name, Athena type) pairs of the result columns.

    Returns:
        The response, without rows, as for a result that is read from its result file.
    """
    return {
        "ResultSet": {
            "ResultSetMetadata": {
                "ColumnInfo": [
                    {"Name": name, "Type": type_, "Precision": 3, "Scale": 0, "Nullable": "UNKNOWN"}
                    for name, type_ in columns
                ]
            },
            "Rows": [],
        }
    }


class LocalBucketFileSystem(DirFileSystem):
    """The local files under a directory, addressed by S3 paths, with the files it opened.

    ``s3://bucket/key`` is the file ``bucket/key`` under the directory.
    """

    def __init__(self, root):
        """Initialize the filesystem.

        Args:
            root: The directory that holds the files.
        """
        super().__init__(path=str(root), fs=LocalFileSystem(), skip_instance_cache=True)
        # The keyword arguments of each open() and the file that it returned.
        self.opened = []

    @override
    def _join(self, path):
        if isinstance(path, str):
            path = path.removeprefix("s3://")
        elif isinstance(path, list):
            path = [p.removeprefix("s3://") for p in path]
        return super()._join(path)

    @override
    def open(self, path, *args, **kwargs):
        file = super().open(path, *args, **kwargs)
        self.opened.append((kwargs, file))
        return file

    def close(self):
        """Do nothing, as PyAthena's filesystems release their idle threads here."""


def result_stream_data(schema, *batches):
    """Serialize an Arrow IPC stream, as ``GetQueryResultStream`` returns it.

    Args:
        schema: The schema of the stream.
        *batches: The columns of each record batch, as arrays.

    Returns:
        The stream.
    """
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, schema) as writer:
        for columns in batches:
            writer.write_batch(pa.record_batch(columns, schema=schema))
    return sink.getvalue()


class ResultStreamRequests(list):
    """The requests of a query read from a result stream, and the bodies of its responses."""

    def __init__(self):
        super().__init__()
        self.bodies = []


@contextmanager
def answered_result_stream(connection, columns, data):
    """Answer the requests of an Athena DuckDB query with managed query results.

    The query succeeds without an output location; ``GetQueryResults`` returns the
    metadata of the columns, and ``GetQueryResultStream`` the stream.

    Args:
        connection: The connection.
        columns: The (name, Athena type) pairs of the result columns.
        data: The body of the ``GetQueryResultStream`` responses; see
            :func:`result_stream_data`.

    Yields:
        The operation name and parameters of each request, in order, with the bodies
        of the ``GetQueryResultStream`` responses in ``bodies``.
    """
    query_execution = succeeded_query_execution_data("query-id", "SELECT 1", datetime.now(UTC))
    query_execution["EngineVersion"] = {"EffectiveEngineVersion": ATHENA_DUCKDB}
    responses = {
        **FAILED_EXECUTION_RESPONSES,
        "GetQueryExecution": {"QueryExecution": query_execution},
        "GetQueryResults": query_results_response(columns),
    }
    requests = ResultStreamRequests()

    def answer(operation, parameters):
        requests.append((operation, parameters))
        if operation == "GetQueryResultStream":
            body = io.BytesIO(data)
            requests.bodies.append(body)
            return {
                "Body": StreamingBody(body, len(data)),
                "ResponseMetadata": {"HTTPHeaders": {"content-length": str(len(data))}},
            }
        return responses[operation]

    with patch.object(connection.client, "_make_api_call", side_effect=answer):
        yield requests


# DuckDB values in the storage of their arrow.opaque layouts, as GetQueryResultStream
# sends them: HUGEINT as 16 bytes, little-endian.
DUCKDB_HUGEINT_MAX_BYTES = b"\xff" * 15 + b"\x7f"
DUCKDB_HUGEINT_MIN_BYTES = b"\x00" * 15 + b"\x80"
DUCKDB_MINUS_ONE_BYTES = b"\xff" * 16
DUCKDB_TWO_BYTES = b"\x02" + b"\x00" * 15


def duckdb_opaque(type_name, storage_type, values):
    """An ``arrow.opaque`` array of DuckDB values, as GetQueryResultStream sends it."""
    return pa.ExtensionArray.from_storage(
        pa.opaque(storage_type, type_name, "DuckDB"), pa.array(list(values), storage_type)
    )


def duckdb_uuid(*values):
    """An ``arrow.uuid`` array of the UUIDs in hexadecimal, or None."""
    return pa.ExtensionArray.from_storage(
        pa.uuid(), pa.array([v and bytes.fromhex(v) for v in values], pa.binary(16))
    )


def duckdb_bool8(*values):
    """An ``arrow.bool8`` array of the int8 values, or None."""
    return pa.ExtensionArray.from_storage(pa.bool8(), pa.array(list(values), pa.int8()))


def nested_stream_table():
    """A table of DuckDB types in nested types, sliced from its second row, with NULLs.

    Its columns ``l`` (a list), ``s`` (a struct), ``m`` (a map), and ``f`` (a
    fixed-size list) hold HUGEINT values, and ``s`` UUID and BOOLEAN values too.
    """
    hugeint = duckdb_opaque(
        "hugeint",
        pa.binary(16),
        [
            DUCKDB_MINUS_ONE_BYTES,
            DUCKDB_HUGEINT_MAX_BYTES,
            None,
            DUCKDB_TWO_BYTES,
            DUCKDB_TWO_BYTES,
            DUCKDB_TWO_BYTES,
        ],
    )
    columns = {
        "l": pa.ListArray.from_arrays(
            pa.array([0, 1, 3, 3, 4], pa.int32()),
            hugeint.slice(0, 4),
            mask=pa.array([False, False, True, False]),
        ),
        "s": pa.StructArray.from_arrays(
            [
                duckdb_uuid("00" * 16, "b07395cd80b543ec9f4f41a5b7f06d25", None, None),
                duckdb_bool8(1, 0, 1, None),
                duckdb_opaque(
                    "hugeint",
                    pa.binary(16),
                    [DUCKDB_TWO_BYTES, DUCKDB_MINUS_ONE_BYTES, DUCKDB_TWO_BYTES, None],
                ),
            ],
            names=["u", "b", "h"],
            mask=pa.array([False, False, True, False]),
        ),
        "m": pa.MapArray.from_arrays(
            pa.array([0, 1, 3, 3, 4], pa.int32()),
            pa.array(["a", "b", "c", "d"]),
            hugeint.slice(0, 4),
            mask=pa.array([False, False, True, False]),
        ),
        "f": pa.FixedSizeListArray.from_arrays(
            duckdb_opaque(
                "hugeint", pa.binary(16), [*[DUCKDB_TWO_BYTES] * 6, DUCKDB_HUGEINT_MAX_BYTES, None]
            ),
            2,
        ),
    }
    return pa.table(columns).slice(1)


class PathTuple(tuple):
    """A tuple of paths that is also ``os.PathLike``, as its first path.

    It also has the attributes by which fsspec's ``isfilelike()`` recognizes
    a file-like object, which it is not.
    """

    read = close = tell = None

    def __fspath__(self):
        """Return the first path.

        Returns:
            The first path of the tuple.
        """
        return self[0]


class OpaquePath:
    """An ``os.PathLike`` path whose ``str()`` is not the path.

    A method that uses ``str()`` of a path instead of converting it as an
    ``os.PathLike`` fails with it, as with any ``os.PathLike`` class that
    does not define ``__str__``.
    """

    def __init__(self, path):
        """Initialize the path.

        Args:
            path: The path string.
        """
        self._path = path

    def __fspath__(self):
        """Return the path string.

        Returns:
            The path string.
        """
        return self._path


def s3_uri(path):
    """Write an S3 path of a path test with the ``s3://`` protocol, and a local path as it is.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The path string.
    """
    return f"s3://{path}" if path.startswith("bucket") else path


def chained_s3_uri(path):
    """Write an S3 path of a path test with the ``s3::`` protocol of fsspec's chained URLs.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The path string.
    """
    return f"s3::{path}" if path.startswith("bucket") else path


def doubled_s3_uri(path):
    """Write an S3 path of a path test with two protocols, ``s3://s3://``.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The path string.
    """
    return f"s3://s3://{path}" if path.startswith("bucket") else path


def typed_s3_path(path):
    """Write an S3 path of a path test as an ``S3Path``, and a local path as it is.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The ``S3Path``, or the local path string.
    """
    return S3Path.parse(path) if path.startswith("bucket") else path


def other_uri(path):
    """Write an S3 path of a path test with the ``other://`` protocol of a subclass.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The path string.
    """
    return f"other://{path}" if path.startswith("bucket") else path


def other_doubled_uri(path):
    """Write an S3 path of a path test with ``other://`` followed by ``s3://``.

    Args:
        path: The path, an S3 path such as ``bucket/key`` or a local path.

    Returns:
        The path string.
    """
    return f"other://s3://{path}" if path.startswith("bucket") else path


class BranchRecordingCallback(Callback):
    """A progress callback that records the source and destination paths of its branches."""

    def __init__(self):
        super().__init__()
        self.sources = []
        self.destinations = []

    def branched(self, path_1, path_2, **kwargs):
        self.sources.append(path_1)
        self.destinations.append(path_2)
        return super().branched(path_1, path_2, **kwargs)


def s3_copy_targets(requests):
    """Return the sources and destinations of recorded CopyObject requests.

    Args:
        requests: The requests that :func:`serve_s3_keys` records.

    Returns:
        The sorted tuples of the source key, the source version ID, and the
        destination key.
    """
    return sorted(
        (
            request["CopySource"]["Key"],
            request["CopySource"].get("VersionId"),
            request["Key"],
        )
        for name, request in requests
        if name == "copy_object"
    )


def s3_request_targets(requests):
    """Return the operations, keys and version IDs of recorded S3 requests.

    The listings are left out, and a DeleteObjects request counts once per
    object.

    Args:
        requests: The requests that :func:`serve_s3_keys` records.

    Returns:
        The sorted tuples of the operation, the key, and the version ID.
    """
    targets = []
    for name, request in requests:
        if name == "delete_objects":
            targets.extend(
                (name, o["Key"], o.get("VersionId")) for o in request["Delete"]["Objects"]
            )
        elif name != "list_objects_v2":
            targets.append((name, request.get("Key"), request.get("VersionId")))
    # A request without a version ID sorts before those with one.
    return sorted(targets, key=lambda target: (target[0], target[1] or "", target[2] or ""))


def answer_s3_requests(fs, answer):
    """Answer the S3 requests of a filesystem's core with a function.

    The core sends each request itself, with the request_kwargs of the core
    that sends it, to a client whose methods are named as botocore names
    them, so that the function sees the request as S3 would.

    Args:
        fs: The ``S3FileSystem``, or an object with a ``core``.
        answer: Called with the operation name, such as ``"put_object"``, and
            the parameters of each request; returns the response or raises.
    """

    class AnsweringClient:
        meta = fs.core.client.meta

        def __getattr__(self, name):
            def method(**request):
                return answer(name, request)

            method.__name__ = name
            return method

    # A mock that replaced the core's call(), if any.
    vars(fs.core).pop("call", None)
    fs.core._client = AnsweringClient()


def record_core_requests(core):
    """Record the requests that copies of a core with mocked methods send.

    ``core.with_request_kwargs()`` returns a copy of the core, as the real
    one does, whose mocked methods record their name and the copy's
    ``request_kwargs``, then call the mock; a method that is not mocked runs
    on the copy, so its requests through ``call`` are recorded when ``call``
    is mocked. A method called on the core itself is not recorded, so a
    request that should carry inherited parameters and is sent without them
    is missing from the record.

    Args:
        core: The ``S3Core`` whose request methods are mocks.

    Returns:
        The list of the method name and the ``request_kwargs`` of each
        request, in the order they are sent.
    """
    requests = []
    lock = threading.Lock()

    def recording(name, mocked, derived):
        def send(*args, **kwargs):
            with lock:
                # A copy, which later changes to the mapping do not reach.
                requests.append((name, copy.deepcopy(derived.request_kwargs)))
            return mocked(*args, **kwargs)

        send.mocked = mocked
        return send

    def deriving(base):
        def with_request_kwargs(request_kwargs):
            derived = type(base).with_request_kwargs(base, request_kwargs)
            for name, attr in list(vars(derived).items()):
                if name.startswith("_"):
                    # Not a request method, such as a mocked client.
                    continue
                # A mock of the core, or one that a copy already records.
                mocked = attr if isinstance(attr, Mock) else getattr(attr, "mocked", None)
                if mocked is not None:
                    setattr(derived, name, recording(name, mocked, derived))
            derived.with_request_kwargs = deriving(derived)
            return derived

        return with_request_kwargs

    core.with_request_kwargs = deriving(core)
    return requests


def serve_s3_objects(fs, objects, after_copy=None, size=2):
    """Answer the requests of a move from objects of "bucket" with ETags.

    HeadObject and ListObjectsV2 report the ETag of each object; CopyObject,
    UploadPartCopy and HeadObject evaluate ``CopySourceIfMatch`` and
    ``IfMatch`` against it, as S3 does (the 412 of HeadObject has no body),
    CopyObject ``IfNoneMatch="*"`` against its destination, and
    DeleteObjects the ``ETag`` of each object: an object whose ETag differs
    is kept and reported as ``PreconditionFailed``, and a key that does not
    exist as ``NoSuchKey``. An object with a version ID is deleted by its
    key. A copy gets an ETag of its own, ``'"copied"'``.

    Args:
        fs: The ``S3FileSystem``.
        objects: The ETag of each key of "bucket".
        after_copy: What another client does to the source after each
            single-request copy (CopyObject):
            ``"replace"`` it with an object whose ETag is ``'"new"'``, or
            ``"delete"`` it.
        size: The size of every object; above 5 GiB, a copy is a multipart
            copy, whose requests are answered too.

    Returns:
        The objects, which the requests change, and the list of the
        operation name and the parameters of each request.
    """
    requests = []

    def answer(name, request):
        requests.append((name, request))
        key = request.get("Key")
        if name == "head_object":
            if key not in objects:
                raise FileNotFoundError(key)
            if request.get("IfMatch", objects[key]) != objects[key]:
                # The 412 of a HEAD request has no body.
                raise s3_client_error("412", 412, operation="HeadObject")
            return {"ContentLength": size, "ETag": objects[key]}
        if name == "list_objects_v2":
            prefix = request.get("Prefix", "")
            files = sorted(
                k for k in objects if k.startswith(prefix) and "/" not in k[len(prefix) :]
            )
            return {
                "Contents": [{"Key": k, "Size": size, "ETag": objects[k]} for k in files],
                "KeyCount": len(files),
            }
        if name == "copy_object":
            source = request["CopySource"]["Key"]
            if source not in objects:
                raise FileNotFoundError(source)
            if request.get("CopySourceIfMatch", objects[source]) != objects[source]:
                raise s3_client_error("PreconditionFailed", 412, "x-amz-copy-source-If-Match")
            if request.get("IfNoneMatch") == "*" and key in objects:
                raise s3_client_error("PreconditionFailed", 412, "If-None-Match")
            # A copy has an ETag of its own, as one of a multipart-uploaded
            # or encrypted source has.
            objects[key] = '"copied"'
            if after_copy == "replace":
                objects[source] = '"new"'
            elif after_copy == "delete":
                del objects[source]
            return {"CopyObjectResult": {"ETag": objects[key]}}
        if name == "create_multipart_upload":
            return {"Bucket": request["Bucket"], "Key": key, "UploadId": "u"}
        if name == "upload_part_copy":
            source = request["CopySource"]["Key"]
            if request.get("CopySourceIfMatch", objects.get(source)) != objects.get(source):
                raise s3_client_error("PreconditionFailed", 412, "x-amz-copy-source-If-Match")
            return {"CopyPartResult": {"ETag": f'"p{request["PartNumber"]}"'}}
        if name == "complete_multipart_upload":
            objects[key] = '"copied"'
            return {"Bucket": request["Bucket"], "Key": key, "ETag": objects[key]}
        if name == "abort_multipart_upload":
            return {}
        if name == "delete_objects":
            errors = []
            for object_ in request["Delete"]["Objects"]:
                key = object_["Key"]
                if "ETag" in object_ and key not in objects:
                    errors.append({"Key": key, "Code": "NoSuchKey"})
                elif object_.get("ETag", objects.get(key)) != objects.get(key):
                    errors.append({"Key": key, "Code": "PreconditionFailed"})
                else:
                    objects.pop(key, None)
            return {"Errors": errors}
        raise AssertionError(f"Unexpected request: {name}")

    answer_s3_requests(fs, answer)
    return objects, requests


def serve_s3_keys(fs, keys):
    """Answer the S3 requests of a filesystem from a set of keys of "bucket".

    The requests may come from several threads at once. They are recorded
    as the core sends them to the client, with the request_kwargs of the core
    that sends them. Signing sends no request, so the arguments of a
    presigned URL are recorded as one.

    Args:
        fs: The ``S3FileSystem``.
        keys: The keys of the objects in "bucket".

    Returns:
        The set of the keys, which the writes and deletions change, and the
        list of the operation name and the parameters of each request.
    """
    store = set(keys)
    requests = []
    lock = threading.Lock()

    def answer(name, request):
        requests.append((name, request))
        key = request.get("Key")
        if name == "head_bucket" and request["Bucket"] != "bucket":
            raise FileNotFoundError(request["Bucket"])
        if name == "head_object":
            if key not in store:
                raise FileNotFoundError(key)
            return {
                "ContentLength": 2,
                "ETag": '"e"',
                "LastModified": datetime(2026, 1, 1, tzinfo=UTC),
                "Metadata": {"m": "1"},
            }
        if name == "get_object":
            return {"Body": io.BytesIO(b"aa"), "ContentLength": 2, "ETag": '"e"'}
        if name == "list_objects_v2":
            prefix, delimiter = request.get("Prefix", ""), request.get("Delimiter")
            listed = sorted(k for k in list(store) if k.startswith(prefix))
            directories = sorted(
                {
                    prefix + k[len(prefix) :].split(delimiter)[0] + delimiter
                    for k in listed
                    if delimiter and delimiter in k[len(prefix) :]
                }
            )
            files = [k for k in listed if not delimiter or delimiter not in k[len(prefix) :]]
            return {
                "Contents": [{"Key": k, "Size": 2, "ETag": '"e"'} for k in files],
                "CommonPrefixes": [{"Prefix": d} for d in directories],
                "KeyCount": len(files) + len(directories),
            }
        if name == "copy_object" and request["CopySource"]["Key"] not in store:
            raise FileNotFoundError(request["CopySource"]["Key"])
        if name in {"put_object", "copy_object", "complete_multipart_upload"}:
            store.add(key)
            return {"ETag": '"e"'}
        if name == "create_multipart_upload":
            return {"Bucket": request["Bucket"], "Key": key, "UploadId": "u"}
        if name == "upload_part":
            return {"ETag": f'"p{request["PartNumber"]}"'}
        if name == "delete_object":
            store.discard(key)
        if name == "delete_objects":
            deleted = [o["Key"] for o in request["Delete"]["Objects"]]
            store.difference_update(deleted)
            return {"Deleted": [{"Key": k} for k in deleted]}
        if name == "get_object_tagging":
            return {"TagSet": [{"Key": "a", "Value": "1"}]}
        if name == "list_object_versions":
            return {
                "Versions": [{"Key": "key", "VersionId": "v1", "IsLatest": False}],
                "DeleteMarkers": [{"Key": "key", "VersionId": "m1", "IsLatest": True}],
            }
        if name == "list_multipart_uploads":
            return {"Uploads": [{"Key": "dir/a", "UploadId": "u1"}]}
        return {}

    def generate_presigned_url(*args, **kwargs):
        with lock:
            requests.append(("generate_presigned_url", {"args": args, **kwargs}))
        return "https://signed"

    def locked_answer(name, request):
        with lock:
            return answer(name, request)

    answer_s3_requests(fs, locked_answer)
    fs.core.generate_presigned_url = generate_presigned_url
    return store, requests


def store_s3_objects(fs, objects=None):
    """Store the objects of "bucket" that a filesystem writes, and serve their reads.

    A PutObject stores its body; a multipart upload stores its parts, also
    those that a part copy copies from an object of the bucket, in the order
    that its completion lists them. Each upload has an ID of its own; an
    aborted upload drops its parts, and a request of an aborted, completed,
    or unknown upload, or of another key, raises ``NoSuchUpload``, as S3
    does. A
    write with ``IfNoneMatch`` of a key that exists raises
    ``FileExistsError``. The requests may come
    from several threads at once. They are answered as the core sends them
    to the client, with the request_kwargs of the core that sends them (see
    :func:`answer_s3_requests`).

    Args:
        fs: The ``S3FileSystem``.
        objects: The objects that exist, by key.

    Returns:
        The objects by key, which the writes change, and the operation names
        of the requests.
    """
    objects = dict(objects or {})
    # The key of each upload ID, the parts by upload ID and part number, and
    # the aborted or completed upload IDs.
    upload_keys: dict[str, str] = {}
    parts: dict[tuple[str, int], bytes] = {}
    ended: set[str] = set()
    uploads = itertools.count(1)
    requests: list[str] = []
    lock = threading.Lock()

    def answer(name, request):
        key = request.get("Key")
        upload_id = request.get("UploadId")
        with lock:
            requests.append(name)
            if upload_id is not None and (upload_id in ended or upload_keys.get(upload_id) != key):
                raise ClientError({"Error": {"Code": "NoSuchUpload", "Message": key}}, name)
            if name in {"put_object", "complete_multipart_upload"} and (
                request.get("IfNoneMatch") == "*" and key in objects
            ):
                # S3 rejects the conditional write with 412.
                raise FileExistsError(key)
            if name == "put_object":
                objects[key] = bytes(request.get("Body") or b"")
            elif name == "create_multipart_upload":
                upload_id = f"uploadid{next(uploads)}"
                upload_keys[upload_id] = key
                return {"Bucket": "bucket", "Key": key, "UploadId": upload_id}
            elif name == "abort_multipart_upload":
                ended.add(upload_id)
                for part in [part for part in parts if part[0] == upload_id]:
                    del parts[part]
                return {}
            elif name == "upload_part":
                parts[(upload_id, request["PartNumber"])] = bytes(request["Body"])
                return {"ETag": f'"{request["PartNumber"]}"'}
            elif name == "upload_part_copy":
                data = objects[request["CopySource"]["Key"]]
                if "CopySourceRange" in request:
                    start, _, end = request["CopySourceRange"].removeprefix("bytes=").partition("-")
                    data = data[int(start) : int(end) + 1]
                parts[(upload_id, request["PartNumber"])] = data
                return {"CopyPartResult": {"ETag": f'"{request["PartNumber"]}"'}}
            elif name == "complete_multipart_upload":
                numbers = [p["PartNumber"] for p in request["MultipartUpload"]["Parts"]]
                objects[key] = b"".join(parts[(upload_id, number)] for number in numbers)
                ended.add(upload_id)
                return {"Bucket": "bucket", "Key": key, "ETag": '"e"'}
            elif name in {"head_object", "get_object"}:
                if key not in objects:
                    raise FileNotFoundError(key)
                data = objects[key]
                if name == "head_object":
                    return {"ContentLength": len(data), "ETag": '"e"'}
                start, _, end = (
                    request.get("Range", "bytes=0-").removeprefix("bytes=").partition("-")
                )
                data = data[int(start) : int(end) + 1 if end else None]
                return {"Body": io.BytesIO(data), "ContentLength": len(data), "ETag": '"e"'}
            elif name == "list_objects_v2":
                return {"KeyCount": 0}
            return {"ETag": '"e"'}

    answer_s3_requests(fs, answer)
    return objects, requests
