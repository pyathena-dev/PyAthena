# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import contextlib
import functools
import gc
import io
import logging
import threading
import weakref
from concurrent.futures import CancelledError, wait
from types import SimpleNamespace
from unittest import mock

import boto3
import botocore.exceptions
import pytest
from botocore.stub import Stubber

from pyathena.filesystem.s3_core import S3Core
from pyathena.filesystem.s3_errors import S3ClientError
from pyathena.filesystem.s3_executor import S3ThreadPool
from pyathena.filesystem.s3_object import (
    S3CompleteMultipartUpload,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3PutObject,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_writer import (
    S3MultipartStateError,
    S3MultipartWriter,
    S3WriteSession,
    S3WriteState,
    S3WriteStateError,
)
from pyathena.util import RetryConfig, stop_retries_on
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    ThrottledOperation,
    call_bounded,
    forking,
    interrupt_each_opcode,
    poll_until,
    retried,
    run_in_forked_child,
)


def _make_writer(block_size=4, **kwargs):
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
    )
    core = S3Core(client, retry_config=RetryConfig(attempt=1))
    core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
    core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
    core.MULTIPART_UPLOAD_MAX_PARTS = 3
    return S3MultipartWriter(
        core, S3Path("bucket", "key"), block_size=block_size, **kwargs
    ), Stubber(client)


class TestS3MultipartWriter:
    def test_inherited_parameters_yield_to_request_fields(self):
        # GH-1436: a parameter of the writer that a request also sets, such
        # as a PartNumber, yields to the request's field instead of raising
        # TypeError; the others are sent where the operation accepts them.
        writer, stubber = _make_writer(
            request_kwargs={"PartNumber": 9, "RequestPayer": "requester"}
        )
        stubber.add_response(
            "create_multipart_upload",
            {"Bucket": "bucket", "Key": "key", "UploadId": "u"},
            {"Bucket": "bucket", "Key": "key", "RequestPayer": "requester"},
        )
        stubber.add_response(
            "upload_part",
            {"ETag": '"e1"'},
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "PartNumber": 1,
                "Body": b"abcd",
                "RequestPayer": "requester",
            },
        )
        with stubber:
            writer.initiate()
            writer.upload_part(1, b"abcd")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("data", "block_size", "sizes"),
        [
            (b"", 4, []),
            (b"abc", 4, [3]),
            (b"abcdefghij", 4, [4, 6]),
            (b"abcdefghijkl", 4, [4, 4, 4]),
            # GH-1526: a merged tail of the maximum part size is one part.
            (b"abcdefgh", 6, [8]),
            (b"abcdefghi", 6, [4, 5]),
        ],
    )
    def test_writer_parts(self, data, block_size, sizes):
        writer, stubber = _make_writer(block_size)
        stream = io.BytesIO(b"skip" + data)
        stream.seek(4)
        with stubber:
            parts = list(writer.iter_parts(stream))
        assert [number for number, _ in parts] == list(range(1, len(sizes) + 1))
        assert [len(body) for _, body in parts] == sizes
        assert b"".join(body for _, body in parts) == data
        assert stream.tell() == len(data) + 4

    def test_writer_short_reads(self):
        class ShortReads(io.BytesIO):
            def read(self, size=-1):
                return super().read(min(size, 2))

        writer, _ = _make_writer()
        assert list(writer.iter_parts(ShortReads(b"abcdefghij"))) == [(1, b"abcd"), (2, b"efghij")]

    @pytest.mark.parametrize(
        ("size", "ranges"),
        [(0, []), (8, [(0, 8)]), (10, [(0, 5), (5, 10)]), (17, [(0, 8), (8, 12), (12, 17)])],
    )
    def test_writer_copy_parts(self, size, ranges):
        writer, stubber = _make_writer()
        with stubber:
            parts = list(writer.iter_copy_parts(size))
        assert parts == list(enumerate(ranges, 1))

    def test_writer_part_limit_includes_copies(self):
        writer, _ = _make_writer()
        copies = list(writer.iter_copy_parts(10))
        parts = writer.iter_parts(io.BytesIO(b"abcdefgh"), first_part_number=len(copies) + 1)
        assert next(parts) == (3, b"abcd")
        with pytest.raises(ValueError, match="including parts copied"):
            next(parts)

    @pytest.mark.parametrize("method", ["iter_parts", "iter_copy_parts"])
    @pytest.mark.parametrize("number", [0, 4])
    def test_writer_invalid_first_number(self, method, number):
        writer, _ = _make_writer()
        data = io.BytesIO(b"abc") if method == "iter_parts" else 4
        with pytest.raises(ValueError, match=r"part_number|Cannot upload more"):
            list(getattr(writer, method)(data, first_part_number=number))

    @pytest.mark.parametrize("block_size", [0, 3, 9])
    def test_writer_invalid_block_size(self, block_size):
        writer, stubber = _make_writer()
        # The stubber raises another error for any request.
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            S3MultipartWriter(writer._core, S3Path("bucket", "key"), block_size=block_size)

    @pytest.mark.parametrize("path", [S3Path("bucket"), S3Path("bucket", "key", "version")])
    def test_writer_invalid_destination(self, path):
        writer, _ = _make_writer()
        with pytest.raises(ValueError, match=r"has no key|Cannot write to a version"):
            S3MultipartWriter(writer._core, path, block_size=4)

    def test_writer_requests(self):
        params = {
            "ContentType": "text/plain",
            "RequestPayer": "requester",
            # Inherited as the upload has them, which the parts and the
            # completion also send.
            "ChecksumAlgorithm": "SHA256",
            "ChecksumType": "COMPOSITE",
        }
        writer, stubber = _make_writer(request_kwargs=params)
        # The writer keeps a copy of the inherited parameters.
        params["RequestPayer"] = "changed"
        identity = {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
        stubber.add_response(
            "create_multipart_upload",
            {**identity, "ChecksumAlgorithm": "SHA256", "ChecksumType": "COMPOSITE"},
            {
                "Bucket": "bucket",
                "Key": "key",
                # A per-request parameter overrides the inherited one.
                "ContentType": "text/csv",
                "RequestPayer": "requester",
                "ChecksumAlgorithm": "SHA256",
                "ChecksumType": "COMPOSITE",
            },
        )
        stubber.add_response(
            "upload_part",
            {"ETag": '"one"', "ChecksumSHA256": "first"},
            {
                **identity,
                "PartNumber": 1,
                "Body": b"abcd",
                "ChecksumAlgorithm": "SHA256",
                "RequestPayer": "requester",
            },
        )
        stubber.add_response(
            "upload_part_copy",
            {"CopyPartResult": {"ETag": '"two"', "ChecksumSHA256": "second"}},
            {
                **identity,
                "PartNumber": 2,
                "CopySource": {"Bucket": "source", "Key": "old", "VersionId": "version"},
                "CopySourceRange": "bytes=0-3",
                "RequestPayer": "requester",
            },
        )
        stubber.add_response(
            "complete_multipart_upload",
            {"ETag": '"done"'},
            {
                **identity,
                "ChecksumType": "COMPOSITE",
                "RequestPayer": "requester",
                "MultipartUpload": {
                    "Parts": [
                        {"PartNumber": 1, "ETag": '"one"', "ChecksumSHA256": "first"},
                        {"PartNumber": 2, "ETag": '"two"', "ChecksumSHA256": "second"},
                    ]
                },
            },
        )
        with stubber:
            upload = writer.initiate(ContentType="text/csv")
            assert writer.initiate() is upload
            first = writer.upload_part(1, b"abcd", ContentType="filtered")
            second = writer.upload_part_copy(2, S3Path("source", "old", "version"), (0, 4))
            result = writer.complete([first, second])
            assert isinstance(first, S3MultipartUploadPart)
            assert isinstance(second, S3MultipartUploadPart)
            assert isinstance(result, S3CompleteMultipartUpload)
            assert result.etag == '"done"'
            assert writer.upload is upload
            stubber.assert_no_pending_responses()

    def test_writer_failed_abort_is_retryable(self):
        writer, stubber = _make_writer(
            request_kwargs={"ContentType": "text/plain", "RequestPayer": "requester"}
        )
        identity = {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
        stubber.add_response(
            "create_multipart_upload",
            identity,
            {
                "Bucket": "bucket",
                "Key": "key",
                "ContentType": "text/plain",
                "RequestPayer": "requester",
            },
        )
        request = {**identity, "RequestPayer": "requester"}
        stubber.add_client_error(
            "abort_multipart_upload",
            service_error_code="AccessDenied",
            http_status_code=403,
            expected_params=request,
        )
        stubber.add_response("abort_multipart_upload", {}, request)
        with stubber:
            upload = writer.initiate()
            with pytest.raises(PermissionError):
                writer.abort()
            assert writer.upload is upload
            writer.abort()
            assert writer.upload is None
            writer.abort()
            stubber.assert_no_pending_responses()

    def test_writer_requires_upload(self):
        writer, stubber = _make_writer()
        with stubber:
            for request in (
                lambda: writer.upload_part(1, b"abcd"),
                lambda: writer.upload_part_copy(1, S3Path("bucket", "old")),
                lambda: writer.complete([]),
            ):
                with pytest.raises(RuntimeError, match="not initialized"):
                    request()
            writer.abort()


class _DroppingExecutor(S3ThreadPool):
    """Drops requests unrun, as an executor that cancels its queued calls at shutdown does."""

    def __init__(self, drop) -> None:
        super().__init__(max_workers=1)
        self._drop = drop

    def submit_to(self, future, fn, *args, **kwargs):
        if self._drop(kwargs):
            # As _S3WorkItem.settle() does for a cancelled dispatch.
            future.cancel()
            future.set_running_or_notify_cancel()
        else:
            super().submit_to(future, fn, *args, **kwargs)


def _make_session(
    executor,
    *,
    max_workers=1,
    part_errors=None,
    gate=None,
    creation_gate=None,
    complete_error=None,
    complete=None,
    abort_errors=(),
    on_abort=None,
):
    """Build a session whose requests are stubbed and recorded.

    Args:
        executor: The executor of the session.
        max_workers: The part requests in flight after which ready() waits.
        part_errors: The error that each numbered part request raises.
        gate: An event that each part request waits for, if any.
        creation_gate: An event that the creation waits for, if any.
        complete_error: The error that the completion raises, if any.
        complete: Sends the completion in place of the recording stub, if
            given.
        abort_errors: The errors that the first abort requests raise, in order.
        on_abort: A callable that each abort request calls first, if any.

    Returns:
        The session and its recorded requests: ``created``, ``parts`` (the
        numbers of the part requests sent), ``completed`` (the part numbers
        of each completion), ``puts`` (the body of each PutObject), and
        ``aborts``.
    """
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
    )
    core = S3Core(client, retry_config=RetryConfig(attempt=1))
    core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
    core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
    errors = dict(part_errors or {})
    abort_errors = list(abort_errors)
    requests = SimpleNamespace(created=0, parts=[], completed=[], puts=[], aborts=0)

    def create(path, **params):
        requests.created += 1
        if creation_gate is not None:
            assert creation_gate.wait(5)
        return S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"})

    def upload_part(upload, part_number, body, **params):
        requests.parts.append(part_number)
        if gate is not None:
            assert gate.wait(5)
        if part_number in errors:
            raise errors.pop(part_number)
        return SimpleNamespace(part_number=part_number)

    def complete_stub(upload, parts, **params):
        requests.completed.append([part.part_number for part in parts])
        if complete_error is not None:
            raise complete_error
        return complete() if complete is not None else None

    def put_object(path, body=None, **params):
        requests.puts.append(body)
        return S3PutObject({"ETag": '"e"'})

    def abort(upload, **params):
        if on_abort is not None:
            on_abort()
        requests.aborts += 1
        if abort_errors:
            raise abort_errors.pop(0)

    core.create_multipart_upload = create  # type: ignore[method-assign]
    core.upload_part = upload_part  # type: ignore[method-assign]
    core.complete_multipart_upload = complete_stub  # type: ignore[method-assign]
    core.abort_multipart_upload = abort  # type: ignore[method-assign]
    core.put_object = put_object  # type: ignore[method-assign]
    session = S3WriteSession(
        core, S3Path("bucket", "key"), executor, block_size=4, max_workers=max_workers
    )
    return session, requests


def _start(session):
    session.start()
    session.wait_ready()
    session.check()


def _s3_error(code, status):
    """Build the error that S3Core raises for an S3 error response.

    Args:
        code: The S3 error code.
        status: The HTTP status code.

    Returns:
        The translated error, raised from the botocore ``ClientError``.
    """
    cause = botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "AbortMultipartUpload",
    )
    error = S3ClientError(cause).os_error
    error.__cause__ = cause
    return error


class TestS3WriteSession:
    @pytest.mark.parametrize(
        "stopped", ["start", "queued_creation", "submit", "queued", "completion"]
    )
    def test_stopped_write_sends_nothing_more(self, stopped):
        # GH-1322 (B2): once an enclosing stop scope is stopped, such as that
        # of a batch operation after another object failed, the write sends
        # no creation, part, or completion: not when it is asked to, not for
        # a creation (GH-1526) or a part that waited behind another request,
        # and not after the wait for the parts. The stop of the retries does
        # not cover these first attempts. The write fails, and the abort
        # aborts the upload, if any.
        stop = threading.Event()
        gate = threading.Event()
        with S3ThreadPool(max_workers=1) as executor, stop_retries_on(stop):
            session, requests = _make_session(executor, max_workers=2, gate=gate)
            if stopped == "start":
                stop.set()
                with pytest.raises(CancelledError):
                    session.start()
            elif stopped == "queued_creation":
                # Waits behind another request in the only thread.
                executor.submit(gate.wait, 5)
                session.start()
                stop.set()
                gate.set()
                assert session.ready().result(5) is None
                with pytest.raises(CancelledError):
                    session.check()
            else:
                _start(session)
                if stopped == "submit":
                    stop.set()
                    with pytest.raises(CancelledError):
                        session.submit_part(1, b"abcd")
                else:
                    session.submit_part(1, b"abcd")
                    poll_until(lambda: requests.parts == [1], "part 1 did not start")
                    if stopped == "queued":
                        # Waits behind part 1 in the only thread.
                        session.submit_part(2, b"efgh")
                        stop.set()
                        gate.set()
                    else:
                        threading.Timer(0.2, lambda: (stop.set(), gate.set())).start()
                    with pytest.raises(CancelledError):
                        session.commit()
            session.abort()
        expected_parts = [1] if stopped in ("queued", "completion") else []
        assert (requests.parts, requests.completed) == (expected_parts, [])
        assert (requests.created, requests.aborts) == (
            (0, 0) if stopped in ("start", "queued_creation") else (1, 1)
        )

    def test_stopped_completion_does_not_wait_for_queued_parts(self):
        # GH-1520: a stop while the completion waits for its parts raises
        # within the second in which the stop scopes are checked, also while
        # a part waits for a thread that another part holds. The wait used
        # to last until the queued part started and refused to send.
        stop = threading.Event()
        gate = threading.Event()
        with S3ThreadPool(max_workers=1) as executor, stop_retries_on(stop):
            session, requests = _make_session(executor, max_workers=2, gate=gate)
            _start(session)
            session.submit_part(1, b"abcd")
            poll_until(lambda: requests.parts == [1], "part 1 did not start")
            # Waits for the thread that part 1 holds.
            session.submit_part(2, b"efgh")
            waiting = threading.Event()
            wait = session._changed.wait

            def wait_for_parts(timeout=None):
                waiting.set()
                return wait(timeout)

            session._changed.wait = wait_for_parts
            # Stops once the completion waits for the parts.
            threading.Thread(target=lambda: (waiting.wait(5), stop.set()), daemon=True).start()
            try:
                with pytest.raises(CancelledError):
                    session.commit()
                assert not gate.is_set()
            finally:
                gate.set()
            session.abort()
        assert (requests.parts, requests.completed, requests.aborts) == ([1], [], 1)

    def test_sent_completion_keeps_its_retries(self):
        # GH-1520: a completion that has been sent keeps its retries once an
        # enclosing stop scope stops, since a completion that fails leaves
        # the upload to be aborted with all of its parts; a stop before it
        # is sent still refuses it (test_stopped_write_sends_nothing_more).
        # Its retries used to stop.
        stop = threading.Event()
        operation = ThrottledOperation(
            block=True, failures=1, operation_name="CompleteMultipartUpload"
        )

        def stop_during_completion():
            assert operation.started.wait(5)
            stop.set()
            operation.release.set()

        with S3ThreadPool(max_workers=1) as executor, stop_retries_on(stop):
            session, requests = _make_session(
                executor, complete=retried(operation, RetryConfig(attempt=2, multiplier=0))
            )
            _start(session)
            session.submit_part(1, b"abcd")
            threading.Thread(target=stop_during_completion, daemon=True).start()
            assert session.commit() == "success"
        assert operation.calls == 2
        assert requests.completed == [[1]]

    def test_failed_part_is_released(self):
        # GH-1211: the session drops the request of a failed part, whose body
        # the executor frees, and keeps no reference to its error once it is
        # raised, so that neither waits for the garbage collector. The
        # operations that the failure prohibits raise a state error.
        class Body:
            pass

        class AccessDeniedError(PermissionError):
            pass

        error = AccessDeniedError("Access Denied")
        error_ref = weakref.ref(error)
        gc.disable()
        try:
            with S3ThreadPool(max_workers=1) as executor:
                session, requests = _make_session(executor, part_errors={1: error})
                del error
                _start(session)
                body = Body()
                body_ref = weakref.ref(body)
                session.submit_part(1, body)  # type: ignore[arg-type]
                del body
                # Returns once the part has failed, with max_workers=1.
                session.wait_ready()
            # The worker has returned from the request and its callbacks.
            assert body_ref() is None
            with pytest.raises(PermissionError) as info:
                session.check()
            del info
            assert error_ref() is None
            for operation in (
                session.check,
                lambda: session.submit_part(2, b"abcd"),
                session.commit,
            ):
                with pytest.raises(S3WriteStateError, match="The first failure: AccessDeniedError"):
                    operation()
            session.abort()
        finally:
            gc.enable()
        assert (requests.completed, requests.aborts) == ([], 1)

    @pytest.mark.parametrize("dropped", ["creation", "part"])
    def test_dropped_request_fails_the_write(self, dropped):
        # A request that the executor drops without running it, as an
        # executor that cancels its queued calls at shutdown does, fails the
        # write, so that the upload is never completed without it.
        executor = _DroppingExecutor(
            lambda kwargs: dropped == "creation" or "part_number" in kwargs
        )
        with executor:
            session, requests = _make_session(executor)
            session.start()
            if dropped == "part":
                session.wait_ready()
                session.check()
                session.submit_part(1, b"abcd")
            with pytest.raises(CancelledError):
                session.commit()
            session.abort()
        assert requests.completed == []

    @pytest.mark.parametrize("operation", ["creation", "ready", "complete", "abort"])
    def test_outcomes_before_callbacks(self, operation):
        # A future is done before its done callbacks run, and an interrupt may
        # stop a callback, so the operations that depend on an outcome consume
        # the finished requests themselves: the wait for the creation and for
        # a part in flight returns, the completion includes every part, and a
        # callback that runs after the abort neither restores a part nor
        # records a failure.
        gate = threading.Event()
        deferred = []
        called = threading.Semaphore(0)

        def defer(future):
            deferred.append(future)
            called.release()

        with S3ThreadPool(max_workers=2) as executor:
            session, requests = _make_session(
                executor,
                max_workers=2 if operation == "abort" else 1,
                part_errors={2: PermissionError("Access Denied")} if operation == "abort" else None,
                gate=gate,
            )
            on_created = session._on_created
            on_part_done = session._on_part_done
            if operation == "creation":
                with mock.patch.object(session, "_on_created", side_effect=defer):
                    session.start()
                    assert called.acquire(timeout=5)
                    # Resolves only once the creation is consumed.
                    assert session.ready().result(5) is None
                    session.check()
            else:
                _start(session)
            with mock.patch.object(session, "_on_part_done", side_effect=defer):
                if operation == "ready":
                    gate.set()
                    session.submit_part(1, b"abcd")
                    assert called.acquire(timeout=5)
                    # With max_workers=1, resolves only once part 1 is consumed.
                    assert session.ready().result(5) is None
                    session.submit_part(2, b"efgh")
                    assert called.acquire(timeout=5)
                    session.commit()
                elif operation == "complete":
                    gate.set()
                    session.submit_part(1, b"abcd")
                    assert called.acquire(timeout=5)
                    session.commit()
                elif operation == "abort":
                    session.submit_part(1, b"abcd")
                    session.submit_part(2, b"efgh")
                    gate.set()
                    assert called.acquire(timeout=5)
                    assert called.acquire(timeout=5)
                    session.abort()
                else:
                    session.commit()
        # Every deferred callback runs after the operation.
        for future in deferred:
            (on_created if operation == "creation" else on_part_done)(future)
        if operation == "abort":
            assert requests.completed == []
            assert session.completed_parts == ()
            with pytest.raises(S3WriteStateError, match="has been discarded"):
                session.commit()
        else:
            expected = {"creation": [], "ready": [1, 2], "complete": [1]}[operation]
            assert requests.completed == [expected]
            assert [part.part_number for part in session.completed_parts] == expected

    @pytest.mark.parametrize("dropped_by", ["notification", "ready"])
    def test_cancelled_waiter(self, dropped_by):
        # A waiter that its caller cancels, as asyncio.wrap_future() does,
        # does not keep the others from resolving, and is marked as notified,
        # whether the notification or a later ready() drops it, so that
        # concurrent.futures.wait() returns for it.
        gate = threading.Event()
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor, gate=gate)
            _start(session)
            session.submit_part(1, b"abcd")
            first, second = session.ready(), session.ready()
            assert not first.done()
            assert not second.done()
            assert first.cancel()
            waiters = [second]
            if dropped_by == "ready":
                waiters.append(session.ready())
                assert wait([first], timeout=5).done == {first}
            gate.set()
            for waiter in waiters:
                assert waiter.result(5) is None
            assert wait([first], timeout=5).done == {first}
            session.commit()
        assert requests.completed == [[1]]

    @pytest.mark.parametrize(
        ("error", "aborted"),
        [(("NoSuchUpload", 404), True), (("NoSuchBucket", 404), False)],
    )
    def test_abort_finds_upload_gone(self, error, aborted):
        # GH-1526: an abort answered with NoSuchUpload, such as after a
        # completion that took effect although it failed, finds nothing to
        # abort: the write is discarded, and a later abort sends nothing.
        # Another error keeps the upload for a retry.
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(
                executor,
                complete_error=_s3_error("PreconditionFailed", 412),
                abort_errors=[_s3_error(*error)],
            )
            _start(session)
            with pytest.raises(OSError, match="PreconditionFailed"):
                session.commit()
            if aborted:
                session.abort()
            else:
                with pytest.raises(FileNotFoundError, match="NoSuchBucket"):
                    session.abort()
                assert session.state is S3WriteState.ABORT_FAILED
                assert session.upload is not None
            session.abort()
        assert session.state is S3WriteState.ABORTED
        assert session.upload is None
        assert requests.aborts == (1 if aborted else 2)

    @pytest.mark.parametrize(
        ("interrupted_at", "abort_fails"), [("wait", False), ("wait", True), ("check", False)]
    )
    def test_interrupt_while_creation_is_waited_for(self, interrupted_at, abort_fails):
        # GH-1526: an interrupt while the abort waits for a running creation,
        # also as it checks whether the creation is done, does not stop the
        # wait, so that the upload is recovered and aborted, and it is raised
        # once the upload is aborted. A failed abort raises its failure
        # instead, which the callers log with the upload ID.
        creation_gate = threading.Event()
        interrupted = []

        def interrupt_once():
            if not interrupted:
                interrupted.append(True)
                raise KeyboardInterrupt("interrupt")

        def interrupted_wait(futures):
            if interrupted_at == "wait":
                interrupt_once()
            # The creation finishes only if the wait goes on after the
            # interrupt.
            creation_gate.set()
            return wait(futures)

        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(
                executor,
                creation_gate=creation_gate,
                abort_errors=[PermissionError("Access Denied")] if abort_fails else (),
            )
            session.start()
            poll_until(lambda: requests.created == 1, "the creation did not start")
            if interrupted_at == "check":
                # The future of the running creation, which only the session
                # holds.
                creation = session._creation
                done = creation.done

                def interrupted_done():
                    # Interrupted as the check returns that it is running.
                    result = done()
                    if not result and session.state is S3WriteState.ABORTING:
                        interrupt_once()
                    return result

                creation.done = interrupted_done
            # The wait of the abort for the creation; no public seam observes it.
            with (
                mock.patch("pyathena.filesystem.s3_writer.wait", side_effect=interrupted_wait),
                pytest.raises(PermissionError if abort_fails else KeyboardInterrupt) as info,
            ):
                call_bounded(session.abort)
        assert interrupted == [True]
        assert requests.aborts == 1
        if abort_fails:
            assert session.state is S3WriteState.ABORT_FAILED
            assert session.upload is not None
        else:
            assert str(info.value) == "interrupt"
            assert session.state is S3WriteState.ABORTED
            assert session.upload is None

    def test_part_interrupted_before_it_is_scheduled_frees_its_slot(self):
        # GH-1638: an interrupt after submit_part() tracked a part and before
        # it scheduled the part left a request that never runs in a slot of
        # max_workers. Unless the write was aborted, which a second interrupt
        # can stop, ready() never resolved. The interrupt is recorded as the
        # failure of the write instead, so that ready() resolves, and the
        # next operation, such as the commit, raises it, also when the part
        # settled before the interrupt reached the caller.
        class InlineExecutor:
            # Runs each request in the submitting thread, so that a part has
            # settled before the interrupt after its scheduling.
            def submit_to(self, future, fn, *args, **kwargs):
                if future.set_running_or_notify_cancel():
                    try:
                        future.set_result(fn(*args, **kwargs))
                    except BaseException as e:
                        future.set_exception(e)

        def case(executor, interrupter):
            session, requests = _make_session(executor)
            _start(session)
            interrupter(session.submit_part, 1, b"abcd")
            assert session.ready().result(EVENT_TIMEOUT) is None
            if interrupter.fired and requests.parts:
                # The part was sent although submit_part() raised.
                with pytest.raises(S3WriteStateError):
                    session.commit()
                assert requests.completed == []

        with S3ThreadPool(max_workers=1) as executor:
            assert (
                interrupt_each_opcode(S3WriteSession._submit, functools.partial(case, executor)) > 0
            )
        assert (
            interrupt_each_opcode(S3WriteSession._submit, functools.partial(case, InlineExecutor()))
            > 0
        )

    # The code whose interrupt points take the second interrupt.
    @forking
    @pytest.mark.parametrize("target", ["abort", "_end_abort"])
    @pytest.mark.parametrize("retried_in", ["same thread", "another thread"])
    def test_abort_after_two_interrupts(self, retried_in, target):
        # GH-1526: an interrupt of the abort's wait for the parts, and a
        # second one at any point of the abort, such as one that stops the
        # handling of the first before it records the outcome, leave a
        # session that a later abort() in the same thread aborts instead of
        # waiting for the interrupted call forever. A call in another thread
        # first, such as a close handed over by a garbage collection, while
        # the interrupted main thread lives on, does not wait forever either.
        attempts = []
        code = getattr(S3WriteSession, target)

        def case(interrupter):
            gate = threading.Event()
            with S3ThreadPool(max_workers=1) as executor:
                session, requests = _make_session(executor, gate=gate)
                _start(session)
                session.submit_part(1, b"abcd")
                # Running, so that the abort waits for it.
                poll_until(lambda: requests.parts == [1], "part 1 did not start")
                first_call = [True]

                class InterruptedCondition(threading.Condition):
                    def wait(self, timeout=None):
                        if session.state is S3WriteState.ABORTING and first_call[0]:
                            first_call[0] = False
                            raise KeyboardInterrupt
                        return super().wait(timeout)

                # The wait of the abort for the running part; no public seam
                # observes it.
                session._changed = InterruptedCondition(session._lock)
                with contextlib.suppress(KeyboardInterrupt):
                    interrupter(session.abort)
                # Both fired only if the interrupter fired after the first
                # interrupt, which ends the call otherwise.
                interrupted_twice = not first_call[0] and interrupter.fired
                first_call[0] = False
                gate.set()
                if retried_in == "another thread":
                    call_bounded(session.abort)
                session.abort()
            attempts.append(interrupted_twice)
            assert session.state is S3WriteState.ABORTED
            assert session.upload is None
            assert requests.aborts == 1

        def run():
            # Some attempts interrupted the handling of the first interrupt.
            return interrupt_each_opcode(code, case) > 0 and any(attempts)

        # The interrupted calls run in the main thread, which interrupts
        # reach; a forked child, whose main thread is the forking one, bounds
        # the run, as the retries run in that thread.
        assert threading.current_thread() is threading.main_thread()
        assert run_in_forked_child(run, timeout=120) == 0

    def test_abort_in_another_thread_during_main_thread_abort(self):
        # GH-1526: a call in another thread, such as a close that a garbage
        # collection handed over, while the main thread aborts the upload,
        # returns without waiting for that abort or sending another one.
        nested = []

        def abort_in_another_thread():
            if not nested:
                nested.append(None)
                call_bounded(session.abort)

        assert threading.current_thread() is threading.main_thread()
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor, on_abort=abort_in_another_thread)
            _start(session)
            session.abort()
        assert nested == [None]
        assert requests.aborts == 1
        assert session.state is S3WriteState.ABORTED

    @pytest.mark.parametrize(
        ("multipart", "body", "puts", "completed"),
        [
            (False, None, [None], []),
            (False, b"", [None], []),
            (False, b"data", [b"data"], []),
            (True, None, [], [[1]]),
            (True, b"", [], [[1]]),
        ],
    )
    def test_commit_follows_the_state(self, multipart, body, puts, completed):
        # GH-1455: commit() sends PutObject for a write that started no
        # multipart upload, also with an empty body, and completes the upload
        # of one that did. A repeated commit returns the recorded result
        # without another request.
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(
                executor, complete=lambda: S3CompleteMultipartUpload({"ETag": '"c"'})
            )
            if multipart:
                _start(session)
                session.submit_part(1, b"abcd")
            result = session.commit(body)
            assert session.commit(body) is result
        assert isinstance(result, S3CompleteMultipartUpload if multipart else S3PutObject)
        assert session.state is S3WriteState.COMMITTED
        assert session.commit_attempts == 1
        # Empty bytes and None send the same request.
        assert ([body or None for body in requests.puts], requests.completed) == (puts, completed)

    def test_commit_rejects_a_body_of_a_multipart_upload(self):
        # GH-1455: the data of a multipart upload is in its parts; a body
        # given to its commit is rejected before any request, and the write
        # can still be committed. Once committed, a commit with the body
        # returns the recorded result, and a discarded write refuses it with
        # its state rather than the body.
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(
                executor, complete=lambda: S3CompleteMultipartUpload({"ETag": '"c"'})
            )
            _start(session)
            session.submit_part(1, b"abcd")
            with pytest.raises(ValueError, match="body"):
                session.commit(b"efgh")
            assert (session.state, session.commit_attempts) == (S3WriteState.ACTIVE, 0)
            result = session.commit()
            assert session.commit(b"efgh") is result
            discarded, _ = _make_session(executor)
            _start(discarded)
            discarded.abort()
            with pytest.raises(S3WriteStateError, match="has been discarded"):
                discarded.commit(b"efgh")
        assert (requests.puts, requests.completed) == ([], [[1]])

    @pytest.mark.parametrize("multipart", [False, True])
    @pytest.mark.parametrize("withdrawn", [False, True])
    def test_reserved_commit(self, multipart, withdrawn):
        # GH-1455: a reserved commit leaves the write to the commit, which
        # the next commit() sends; abort() meanwhile does nothing. A
        # withdrawn reservation fails the write: commit() refuses it, and
        # abort() discards it.
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor)
            if multipart:
                _start(session)
                session.submit_part(1, b"abcd")
            session.reserve_commit()
            assert session.state is S3WriteState.COMMITTING
            session.abort()
            assert session.state is S3WriteState.COMMITTING
            if withdrawn:
                session.withdraw_commit()
                assert session.state is S3WriteState.FAILED
                with pytest.raises(S3WriteStateError, match="was withdrawn"):
                    session.commit()
                session.abort()
                assert session.state is S3WriteState.ABORTED
            else:
                session.commit()
                # Taken by the commit, so the withdrawal does nothing.
                session.withdraw_commit()
                assert session.state is S3WriteState.COMMITTED
        sent = [] if withdrawn else ([[1]] if multipart else [None])
        assert (requests.completed if multipart else requests.puts) == sent
        assert requests.aborts == (1 if multipart and withdrawn else 0)

    @pytest.mark.parametrize("interrupted", [False, True])
    def test_abort_or_log(self, interrupted, caplog):
        # GH-1455: abort_or_log() logs a failed abort with the upload ID
        # instead of raising it, and raises an interrupt after logging it;
        # the upload is kept, so that a later abort retries.
        error = KeyboardInterrupt() if interrupted else PermissionError("denied")
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor, abort_errors=[error])
            _start(session)
            with caplog.at_level("WARNING", logger="pyathena.filesystem.s3_writer"):
                with pytest.raises(KeyboardInterrupt) if interrupted else contextlib.nullcontext():
                    session.abort_or_log()
                assert session.state is S3WriteState.ABORT_FAILED
                assert session.upload is not None
                session.abort_or_log()
        level = logging.WARNING if interrupted else logging.ERROR
        assert [
            r.levelno
            for r in caplog.records
            if r.name == "pyathena.filesystem.s3_writer" and "uploadid" in r.getMessage()
        ] == [level]
        assert session.state is S3WriteState.ABORTED
        assert requests.aborts == 2

    def test_prepared_params_replace_request_kwargs(self):
        # GH-1455: the prepared parameters of an operation are sent as given
        # in place of the session's request_kwargs, which the requests of the
        # other operations receive where the operation accepts them.
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
        )
        core = S3Core(client, retry_config=RetryConfig(attempt=1))
        core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        target = {"Bucket": "bucket", "Key": "key"}
        upload = {**target, "UploadId": "u", "RequestPayer": "requester"}
        with Stubber(client) as stubber, S3ThreadPool(max_workers=1) as executor:
            stubber.add_response(
                "create_multipart_upload",
                {**target, "UploadId": "u"},
                {**target, "ContentType": "image/png"},
            )
            stubber.add_response(
                "upload_part", {"ETag": '"e"'}, {**upload, "PartNumber": 1, "Body": b"abcd"}
            )
            stubber.add_response(
                "complete_multipart_upload",
                {**target, "ETag": '"c"'},
                {**upload, "MultipartUpload": {"Parts": [{"ETag": '"e"', "PartNumber": 1}]}},
            )
            session = S3WriteSession(
                core,
                S3Path("bucket", "key"),
                executor,
                block_size=4,
                max_workers=1,
                request_kwargs={"ContentType": "text/plain", "RequestPayer": "requester"},
                prepared_params={"create_multipart_upload": {"ContentType": "image/png"}},
            )
            _start(session)
            session.submit_part(1, b"abcd")
            session.commit()
            stubber.assert_no_pending_responses()

    def test_rejected_body_of_a_reserved_commit_fails_the_write(self):
        # GH-1455: a body rejected by the commit that takes a reservation
        # fails the write, so that abort() aborts the upload instead of
        # leaving it to a commit that nothing sends.
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor)
            _start(session)
            session.submit_part(1, b"abcd")
            session.reserve_commit()
            with pytest.raises(ValueError, match="body"):
                session.commit(b"efgh")
            assert session.state is S3WriteState.FAILED
            session.abort()
        assert session.state is S3WriteState.ABORTED
        assert (requests.completed, requests.aborts) == ([], 1)

    @pytest.mark.parametrize("reserved", [False, True])
    def test_rejected_body_raises_a_failed_part(self, reserved):
        # GH-1455: a failed part is raised by a commit, also one that takes a
        # reservation, before the rejection of its body, as the completion
        # would raise it, also before the callback of the part has recorded
        # the failure.
        gate = threading.Event()
        called = threading.Semaphore(0)
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(
                executor, gate=gate, part_errors={1: PermissionError("denied")}
            )
            _start(session)
            # The callback of the part is deferred, so that only the commit
            # can find the failure.
            with mock.patch.object(
                session, "_on_part_done", side_effect=lambda request: called.release()
            ):
                session.submit_part(1, b"abcd")
                if reserved:
                    session.reserve_commit()
                gate.set()
                assert called.acquire(timeout=5)
                with pytest.raises(PermissionError, match="denied"):
                    session.commit(b"efgh")
            assert session.state is S3WriteState.FAILED
            session.abort()
        assert (requests.completed, requests.aborts) == ([], 1)

    @pytest.mark.parametrize("reserved", [False, True])
    def test_commit_ends_the_waits_of_ready(self, reserved):
        # GH-1455: once the write is being committed, no part can be
        # submitted, so a pending ready() resolves without waiting for the
        # parts in flight, whether the commit is reserved or sent directly.
        gate = threading.Event()
        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor, gate=gate)
            _start(session)
            session.submit_part(1, b"abcd")
            poll_until(lambda: requests.parts == [1], "part 1 did not start")
            waiter = session.ready()
            assert not waiter.done()
            committer = threading.Thread(target=session.commit, daemon=True)
            try:
                if reserved:
                    session.reserve_commit()
                else:
                    # Waits for part 1, which the gate holds.
                    committer.start()
                assert waiter.result(5) is None
            finally:
                gate.set()
            if reserved:
                session.commit()
            else:
                committer.join(5)
        assert session.state is S3WriteState.COMMITTED
        assert requests.completed == [[1]]

    def test_withdrawal_leaves_a_running_commit(self):
        # GH-1455: a withdrawal after the commit has taken its reservation,
        # such as one of a commit call that is already sending its request,
        # leaves that commit to run on and succeed.
        started, release = threading.Event(), threading.Event()
        results = []

        def complete():
            started.set()
            assert release.wait(5)
            return S3CompleteMultipartUpload({"ETag": '"c"'})

        with S3ThreadPool(max_workers=1) as executor:
            session, requests = _make_session(executor, complete=complete)
            _start(session)
            session.submit_part(1, b"abcd")
            session.reserve_commit()
            committer = threading.Thread(
                target=lambda: results.append(session.commit()), daemon=True
            )
            committer.start()
            try:
                assert started.wait(5)
                session.withdraw_commit()
                assert session.state is S3WriteState.COMMITTING
            finally:
                release.set()
            committer.join(5)
        assert session.state is S3WriteState.COMMITTED
        assert [type(result) for result in results] == [S3CompleteMultipartUpload]
        assert requests.aborts == 0


def test_multipart_state_error_is_the_write_state_error():
    # GH-1455: the former name refers to the same class, so that code that
    # catches it keeps catching the errors of a write.
    assert S3MultipartStateError is S3WriteStateError
