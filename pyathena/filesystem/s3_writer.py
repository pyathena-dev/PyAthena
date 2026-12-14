# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Synchronous multipart writing and part planning without fsspec."""

from __future__ import annotations

import contextlib
import enum
import logging
import threading
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import CancelledError, Future, wait
from typing import Any, BinaryIO, cast

from pyathena.filesystem.s3_core import S3Core
from pyathena.filesystem.s3_errors import S3ClientError
from pyathena.filesystem.s3_executor import S3Executor
from pyathena.filesystem.s3_object import (
    S3CompleteMultipartUpload,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3PutObject,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_retry import raise_if_stopped, stop_retries_on, unstoppable_retries

_logger = logging.getLogger(__name__)


class S3MultipartWriter:
    """Plan parts and send the requests of a multipart write.

    The caller owns the buffer, schedules requests, collects part results in
    number order, and waits for running requests before completing or aborting.
    Initiation and finalization must be serialized; part requests may run in
    parallel after initiation. No request is sent by the constructor or planners.

    Attributes:
        upload: The identity returned by creation, retained after completion
            and after an abort failure. A successful abort clears it.
    """

    def __init__(
        self,
        core: S3Core,
        path: S3Path,
        *,
        block_size: int,
        request_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Initialize a writer without starting its upload.

        Args:
            core: The synchronous S3 operations to use.
            path: The destination, with a key and without a version ID.
            block_size: The nominal part size, between the core's minimum
                and maximum multipart part sizes, inclusive.
            request_kwargs: Parameters inherited by each request that accepts
                them. A copy is kept; parameters given to a request override it.

        Raises:
            ValueError: If the destination or block size is invalid.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        if path.version_id:
            raise ValueError(f"Cannot write to a version: {path.uri}.")
        core.check_block_size(block_size)
        # The inherited parameters are the request_kwargs of the core that
        # sends the requests, so that they yield to the fields of a request.
        self._core = (
            core.with_request_kwargs({**core.request_kwargs, **request_kwargs})
            if request_kwargs
            else core
        )
        self._path = path
        self._block_size = block_size
        self.upload: S3MultipartUpload | None = None

    def _params(self, method: str, params: Mapping[str, Any]) -> dict[str, Any]:
        return self._core.operation_params(method, params)

    def _require_upload(self) -> S3MultipartUpload:
        if self.upload is None:
            raise RuntimeError("Multipart upload is not initialized.")
        return self.upload

    def _check_part_number(self, part_number: int) -> None:
        if part_number < 1:
            raise ValueError("part_number must be at least 1.")
        if part_number > self._core.MULTIPART_UPLOAD_MAX_PARTS:
            raise ValueError(
                f"Cannot upload more than {self._core.MULTIPART_UPLOAD_MAX_PARTS} "
                f"parts to {self._path.uri} with a block size of {self._block_size} bytes. "
                "Use a block_size large enough for all parts, including parts "
                "copied from the existing object in an append."
            )

    def _read_block(self, stream: BinaryIO) -> bytes:
        data = stream.read(self._block_size)
        if not data or len(data) == self._block_size:
            return data
        chunks = [data]
        size = len(data)
        while size < self._block_size:
            data = stream.read(self._block_size - size)
            if not data:
                break
            chunks.append(data)
            size += len(data)
        return chunks[0] if len(chunks) == 1 else b"".join(chunks)

    def iter_parts(
        self, stream: BinaryIO, first_part_number: int = 1
    ) -> Iterator[tuple[int, bytes]]:
        """Plan numbered parts from the stream's current position to EOF.

        A short trailing block is merged into the preceding block, splitting
        the result in half if it exceeds the maximum part size. This keeps
        every part large enough for later writes, unless the entire stream
        is shorter than the minimum part size and must be the final part.
        Reads are bounded by the block size; the stream is not rewound.

        Args:
            stream: A blocking binary stream of buffered data.
            first_part_number: The first number, including any earlier copied
                or uploaded parts in the caller's count.

        Yields:
            The part number and bytes, in order, without sending requests.

        Raises:
            ValueError: If a generated part number is outside the S3 limit.
        """
        if first_part_number < 1:
            raise ValueError("part_number must be at least 1.")
        part_number = first_part_number
        data = self._read_block(stream)
        while data:
            next_data = self._read_block(stream)
            if 0 < len(next_data) < self._core.MULTIPART_UPLOAD_MIN_PART_SIZE:
                merged = data + next_data
                if len(merged) <= self._core.MULTIPART_UPLOAD_MAX_PART_SIZE:
                    bodies = [merged]
                else:
                    split = len(merged) // 2
                    bodies = [merged[:split], merged[split:]]
                next_data = b""
            else:
                bodies = [data]
            for body in bodies:
                self._check_part_number(part_number)
                yield part_number, body
                part_number += 1
            data = next_data

    def iter_copy_parts(
        self, size: int, first_part_number: int = 1
    ) -> Iterator[tuple[int, tuple[int, int]]]:
        """Plan numbered copy ranges, with an exclusive end, without requests.

        Args:
            size: The nonnegative size of the existing object in bytes.
            first_part_number: The first part number to use.

        Yields:
            The part number and source range, in order. The ranges use the
            core's maximum part size and keep a short tail within S3 limits
            so that appended parts may follow, unless the whole source is
            smaller than the minimum part size and must be the final part.

        Raises:
            ValueError: If the size is negative or a part number exceeds the limit.
        """
        if size < 0:
            raise ValueError("size must be nonnegative.")
        if first_part_number < 1:
            raise ValueError("part_number must be at least 1.")
        ranges = self._core.part_ranges(size, self._core.MULTIPART_UPLOAD_MAX_PART_SIZE)
        for part_number, range_ in enumerate(ranges, first_part_number):
            self._check_part_number(part_number)
            yield part_number, range_

    def initiate(self, **params: Any) -> S3MultipartUpload:
        """Create the upload, or return its already known identity.

        Args:
            **params: Parameters accepted by CreateMultipartUpload.

        Returns:
            The upload, stored before this method returns so that a caller
            can recover it after an interrupted wait for a scheduled request.
        """
        if self.upload is None:
            self.upload = self._core.create_multipart_upload(
                self._path, **self._params("create_multipart_upload", params)
            )
        return self.upload

    def upload_part(self, part_number: int, body: bytes, **params: Any) -> S3MultipartUploadPart:
        """Send an UploadPart request for the initialized upload.

        Args:
            part_number: The part number, between 1 and the core's maximum.
            body: The bytes to upload, with the size selected by the caller.
            **params: Parameters accepted by UploadPart.

        Returns:
            The uploaded part, retaining its number and checksums.

        Raises:
            RuntimeError: If no upload is initialized.
            ValueError: If the part number is outside the S3 limit.
        """
        self._check_part_number(part_number)
        return self._core.upload_part(
            upload=self._require_upload(),
            part_number=part_number,
            body=body,
            **self._params("upload_part", params),
        )

    def upload_part_copy(
        self,
        part_number: int,
        source: S3Path,
        range_: tuple[int, int] | None = None,
        **params: Any,
    ) -> S3MultipartUploadPart:
        """Send an UploadPartCopy request for the initialized upload.

        Args:
            part_number: The part number, between 1 and the core's maximum.
            source: The source object, with an optional version ID.
            range_: The source range with an exclusive end, or None to send
                no range of its own, as in ``S3Core.upload_part_copy()``.
            **params: Parameters accepted by UploadPartCopy.

        Returns:
            The copied part, retaining its number and checksums.

        Raises:
            RuntimeError: If no upload is initialized.
            ValueError: If the part number is outside the S3 limit.
        """
        self._check_part_number(part_number)
        return self._core.upload_part_copy(
            upload=self._require_upload(),
            part_number=part_number,
            source=source,
            range_=range_,
            **self._params("upload_part_copy", params),
        )

    def complete(
        self, parts: Sequence[S3MultipartUploadPart], **params: Any
    ) -> S3CompleteMultipartUpload:
        """Complete the upload after the caller has collected all its parts.

        Args:
            parts: Successfully uploaded parts in part-number order.
            **params: Parameters accepted by CompleteMultipartUpload.

        Returns:
            The completion result. The upload identity is retained.

        Raises:
            RuntimeError: If no upload is initialized. Request failures
                propagate; the caller must settle running work before aborting.
        """
        return self._core.complete_multipart_upload(
            self._require_upload(),
            parts,
            **self._params("complete_multipart_upload", params),
        )

    def abort(self, **params: Any) -> None:
        """Abort a known upload after the caller has settled running requests.

        Does nothing if no upload is known. A successful abort clears the
        identity; a failed or interrupted abort retains it for a later retry.

        Args:
            **params: Parameters accepted by AbortMultipartUpload.
        """
        if self.upload is not None:
            self._core.abort_multipart_upload(
                self.upload, **self._params("abort_multipart_upload", params)
            )
            self.upload = None


class S3WriteStateError(RuntimeError):
    """An operation that the state of a write no longer allows.

    For example, committing a file whose upload was discarded, or whose
    write failed, or uploading a part after a part failed.
    """


#: The former name of :class:`S3WriteStateError`, which refers to the same class.
S3MultipartStateError = S3WriteStateError


class S3WriteState(enum.Enum):
    """The states of an :class:`S3WriteSession`."""

    #: No request has been sent.
    IDLE = "IDLE"
    #: The multipart upload is being created.
    CREATING = "CREATING"
    #: Parts may be submitted.
    ACTIVE = "ACTIVE"
    #: The write is being committed, with PutObject or by completing its
    #: multipart upload, or its commit has been reserved
    #: (see :meth:`S3WriteSession.reserve_commit`).
    COMMITTING = "COMMITTING"
    #: The write has been committed.
    COMMITTED = "COMMITTED"
    #: A request has failed; the write cannot be committed.
    FAILED = "FAILED"
    #: The multipart upload is being aborted.
    ABORTING = "ABORTING"
    #: The write has been discarded, and its multipart upload, if any, aborted.
    ABORTED = "ABORTED"
    #: The abort failed or was interrupted; the upload is kept for a retry.
    ABORT_FAILED = "ABORT_FAILED"


#: How the messages of :class:`S3WriteStateError` describe each state.
_STATE_DESCRIPTIONS = {
    S3WriteState.IDLE: "has not started a multipart upload",
    S3WriteState.CREATING: "is creating its multipart upload",
    S3WriteState.ACTIVE: "is uploading parts",
    S3WriteState.COMMITTING: "is being committed",
    S3WriteState.COMMITTED: "has been committed",
    S3WriteState.FAILED: "has failed",
    S3WriteState.ABORTING: "is being aborted",
    S3WriteState.ABORTED: "has been discarded",
    S3WriteState.ABORT_FAILED: "failed to abort its multipart upload",
}


#: The seconds after which a wait of the session checks the requests again,
#: in case the done callback of one was stopped, such as by an interrupt,
#: before it recorded the outcome and notified the wait.
_RECHECK_INTERVAL = 1.0

#: The states in which the caller may still write data.
_WRITABLE_STATES = frozenset({S3WriteState.IDLE, S3WriteState.CREATING, S3WriteState.ACTIVE})


class S3WriteSession:
    """Own the requests of one write of an object, and its state.

    A write is committed either with a single PutObject request, or as a
    multipart upload whose parts are uploaded from the written data or copied
    from an existing object. The session sends the requests, on the executor
    for the creation and the parts, and in the calling thread for the
    completion and the abort, so that those also work after the executor is
    shut down. It owns its upload, and plans the parts with an
    :class:`S3MultipartWriter`.

    The caller buffers the data, plans the parts with :meth:`iter_parts` and
    :meth:`iter_copy_parts`, and submits them from one thread, after the
    future of :meth:`ready` resolves. The session keeps the parts in flight
    and consumes each request future when it finishes: a part becomes its
    metadata, and a failure is recorded, and the future is dropped. The first
    failure is raised once, by the next operation that the caller performs;
    afterwards, the operations that the failure prohibits raise
    :class:`S3WriteStateError`. A failed write is never committed; the
    caller aborts it with :meth:`abort`, or with :meth:`abort_or_log` while
    it handles the error that ended the write.

    The write is committed with :meth:`commit`, which sends PutObject if no
    multipart upload was started, and otherwise completes the upload. A
    driver that cannot block, such as one in an event loop, reserves the
    commit with :meth:`reserve_commit` before it queues the call that
    commits, and begins an abort with :meth:`begin_abort`; the blocking
    :meth:`commit` and :meth:`abort` then run in another thread.

    Example:
        A blocking write of the data of a stream::

            session = S3WriteSession(core, path, executor, block_size=block_size, max_workers=4)
            try:
                if size >= block_size:
                    session.start()
                    for part_number, body in session.iter_parts(stream):
                        session.wait_ready()
                        session.submit_part(part_number, body)
                    session.commit()
                else:
                    session.commit(stream.read())
            except BaseException:
                session.abort_or_log()
                raise
    """

    def __init__(
        self,
        core: S3Core,
        path: S3Path,
        executor: S3Executor,
        *,
        block_size: int,
        max_workers: int,
        request_kwargs: Mapping[str, Any] | None = None,
        prepared_params: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        """Initialize a session without sending any request.

        Args:
            core: The synchronous S3 operations to use.
            path: The destination, with a key and without a version ID.
            executor: The executor of the creation and part requests.
            block_size: The nominal part size, as for :class:`S3MultipartWriter`.
            max_workers: The number of part requests in flight after which
                :meth:`ready` waits for one of them to finish.
            request_kwargs: Parameters inherited by each request that accepts
                them, which the core adds under the fields of the request
                (see :meth:`S3Core.with_request_kwargs`), except those that
                describe the payload of the object, such as ``ContentMD5``,
                which it sends with PutObject only, and, for the checksums of
                a ``FULL_OBJECT`` upload, with its completion (see
                :meth:`S3Core.call`).
                The mapping is read
                when each request is sent, so later changes to it apply to
                the requests that follow.
            prepared_params: The parameters of the requests of some
                operations, by client method name, such as
                ``create_multipart_upload``, which are sent as given for that
                operation, so that botocore rejects one that the operation
                does not accept. They must not give the fields that the core
                sets from the path, the upload and the part, such as
                ``Bucket``, ``Key``, ``UploadId`` or ``PartNumber``, and
                yield to those that it sets from the upload, such as its
                checksum algorithm. They replace
                ``request_kwargs`` for that operation, whose requests still
                receive the ``request_kwargs`` of the core that the operation
                accepts.

        Raises:
            ValueError: If the destination, the block size, or
                ``max_workers`` is invalid.
        """
        if max_workers < 1:
            raise ValueError("max_workers must be greater than 0")
        self._core = core
        self._path = path
        self._executor = executor
        self._max_workers = max_workers
        self._request_kwargs: Mapping[str, Any] = (
            request_kwargs if request_kwargs is not None else {}
        )
        self._prepared_params = dict(prepared_params or {})
        # Plans the parts; the session sends the requests itself.
        self._writer = S3MultipartWriter(core, path, block_size=block_size)
        self._upload: S3MultipartUpload | None = None
        self._lock = threading.Lock()
        # Notified whenever a request settles or the state changes.
        self._changed = threading.Condition(self._lock)
        self._state = S3WriteState.IDLE
        self._multipart = False
        self._creation: Future[S3MultipartUpload] | None = None
        # The part requests that have not settled, which may not have been
        # scheduled yet.
        self._requests: set[Future[S3MultipartUploadPart]] = set()
        self._next_part_number = 1
        self._parts: dict[int, S3MultipartUploadPart] = {}
        # The waiters of ready().
        self._waiters: list[Future[None]] = []
        # Set by abort(), so that the creation and the running part requests
        # make no further attempt before the upload is aborted.
        self._stop = threading.Event()
        # The first failure, until it is raised.
        self._failure: BaseException | None = None
        # A description of the first failure, kept after it is raised.
        self._failure_summary: str | None = None
        self._result: S3PutObject | S3CompleteMultipartUpload | None = None
        # The state that reserve_commit() reserved the commit from, IDLE for
        # PutObject or ACTIVE for the completion, until commit() takes the
        # reservation.
        self._reservation: S3WriteState | None = None
        # Set by begin_abort() until abort() takes over the abort that it began.
        self._abort_pending = False
        # The commit requests that have started to be sent.
        self._commit_attempts = 0
        # The thread of the abort() call that is aborting the upload, until
        # that call records its outcome.
        self._abort_owner: threading.Thread | None = None

    @property
    def state(self) -> S3WriteState:
        """The current state."""
        return self._state

    @property
    def multipart(self) -> bool:
        """Whether the write started a multipart upload."""
        return self._multipart

    @property
    def upload(self) -> S3MultipartUpload | None:
        """The multipart upload, from its creation until it is aborted."""
        return self._upload

    @property
    def commit_attempts(self) -> int:
        """The number of the commit requests that have started to be sent.

        A request is the PutObject or the CompleteMultipartUpload of
        :meth:`commit`, counted once right before the call that sends it,
        whatever its outcome and however many times it is retried: a failed
        or interrupted request may still have committed the write, and one
        that botocore rejects before sending it is counted too. A commit that
        is refused, stopped, or ended by a failed part before its request is
        not counted, nor one that returns the result of an earlier successful
        commit. A driver that caches what it writes compares the count before
        and after a commit, also a failed one, to tell whether the object may
        have changed.
        """
        return self._commit_attempts

    @property
    def completed_parts(self) -> tuple[S3MultipartUploadPart, ...]:
        """The uploaded or copied parts in part-number order; empty after an abort."""
        with self._lock:
            return tuple(self._parts[number] for number in sorted(self._parts))

    def iter_parts(self, stream: BinaryIO) -> Iterator[tuple[int, bytes]]:
        """Plan the parts of the stream, numbered after the parts submitted so far.

        See :meth:`S3MultipartWriter.iter_parts`.

        Args:
            stream: A blocking binary stream of buffered data.

        Returns:
            An iterator of the part numbers and bytes.
        """
        return self._writer.iter_parts(stream, first_part_number=self._next_part_number)

    def iter_copy_parts(self, size: int) -> Iterator[tuple[int, tuple[int, int]]]:
        """Plan the copy ranges of an object, numbered after the parts submitted so far.

        See :meth:`S3MultipartWriter.iter_copy_parts`.

        Args:
            size: The size of the copied object in bytes.

        Returns:
            An iterator of the part numbers and source ranges.
        """
        return self._writer.iter_copy_parts(size, first_part_number=self._next_part_number)

    def start(self) -> None:
        """Schedule the creation of the multipart upload.

        The creation is tracked before it is scheduled, so that an interrupt
        while it is being scheduled still lets :meth:`abort` cancel it or wait
        for it.

        Raises:
            S3WriteStateError: If a request has already been sent.
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped (see :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`).
        """
        raise_if_stopped(f"create a multipart upload to {self._path.uri}")
        creation: Future[S3MultipartUpload] = Future()
        creation.add_done_callback(self._on_created)
        with self._lock:
            self._refuse_unless(S3WriteState.IDLE, operation="start a multipart upload")
            self._state = S3WriteState.CREATING
            self._multipart = True
            self._creation = creation
        try:
            with stop_retries_on(self._stop):
                self._executor.submit_to(
                    creation, self._initiate, self._params("create_multipart_upload")
                )
        except BaseException as e:
            # Recorded before the cancellation, which would record its own.
            with self._lock:
                self._fail(e, raised=True)
                waiters = self._publish()
            self._notify(waiters)
            # A creation that was not scheduled never runs.
            creation.cancel()
            raise

    def ready(self) -> Future[None]:
        """Return a future that resolves when another part may be submitted.

        It resolves once the upload is created and fewer than ``max_workers``
        part requests are in flight, or when the write can no longer submit
        parts, such as after a failure, which the next operation raises. Each
        call returns a new future, which the caller may cancel, for example
        through ``asyncio.wrap_future()``, without affecting the session. An
        interrupt in the thread that changes the session can leave the
        future unresolved, so a caller waits for it with a timeout and calls
        this again, as :meth:`wait_ready` does.

        Returns:
            A future whose result is None.
        """
        waiter: Future[None] = Future()
        with self._lock:
            self._consume_finished()
            self._drop_cancelled_waiters()
            ready = self._is_ready()
            if not ready:
                self._waiters.append(waiter)
            waiters = self._publish()
        self._notify(waiters)
        if ready:
            waiter.set_result(None)
        return waiter

    def wait_ready(self) -> None:
        """Block until another part may be submitted; see :meth:`ready`.

        The requests are checked again every second, in case the done callback
        of one was stopped before it resolved the wait, and so are the
        enclosing stop scopes, so that a stopped write does not wait for a
        queued request to start only to refuse it.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped (see
                :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`).
        """
        while True:
            raise_if_stopped(f"wait for the requests of the multipart upload to {self._path.uri}")
            waiter = self.ready()
            try:
                waiter.result(_RECHECK_INTERVAL)
                return
            except TimeoutError:
                waiter.cancel()

    def check(self) -> None:
        """Raise the error that keeps the write from continuing, if any.

        Raises:
            BaseException: The first failure of a request, if it has not been
                raised yet.
            S3WriteStateError: If the write failed earlier, or has been
                committed or discarded.
        """
        if self._failure_summary is None and self._state in _WRITABLE_STATES:
            # Checked without the lock, as each write calls this. A failure
            # recorded meanwhile is raised by the next operation.
            return
        with self._lock:
            self._refuse_unless(*_WRITABLE_STATES, operation="write")

    def first_failure(self) -> BaseException | None:
        """Return the error of the first failure of a request, if any, instead of raising it.

        For a caller that reports the outcome of the write without continuing
        it. Like :meth:`check`, it is the first failure itself if it has not
        been raised yet, which the session then no longer keeps, and
        otherwise an :class:`S3WriteStateError` that describes it, here as a
        write that cannot be committed.

        Returns:
            The error, or None if no request of the write has failed.
        """
        with self._lock:
            if self._failure_summary is None:
                return None
            try:
                self._refuse_unless(operation="commit")
            except BaseException as e:
                return e
        return None

    def submit_part(self, part_number: int, body: bytes) -> None:
        """Schedule the upload of a part.

        Args:
            part_number: The number planned by :meth:`iter_parts`.
            body: The bytes of the part.

        Raises:
            BaseException: The first failure of a request, if it has not been
                raised yet.
            S3WriteStateError: If the upload is not active.
            RuntimeError: If ``max_workers`` part requests are in flight;
                :meth:`ready` waits for one of them.
            ValueError: If the part number is not the next one.
        """
        self._submit(
            "upload_part",
            part_number=part_number,
            body=body,
            **self._params("upload_part"),
        )

    def submit_copy(self, part_number: int, source: S3Path, range_: tuple[int, int] | None) -> None:
        """Schedule the copy of a range of an object as a part.

        Args:
            part_number: The number planned by :meth:`iter_copy_parts`.
            source: The source object.
            range_: The source range with an exclusive end, or None to copy
                the whole object.

        Raises:
            BaseException: The first failure of a request, if it has not been
                raised yet.
            S3WriteStateError: If the upload is not active.
            RuntimeError: If ``max_workers`` part requests are in flight;
                :meth:`ready` waits for one of them.
            ValueError: If the part number is not the next one.
        """
        self._submit(
            "upload_part_copy",
            part_number=part_number,
            source=source,
            range_=range_,
            **self._params("upload_part_copy"),
        )

    def commit(self, body: bytes | None = None) -> S3PutObject | S3CompleteMultipartUpload:
        """Commit the write.

        A write that started no multipart upload is committed with a single
        PutObject request of ``body``; None or empty bytes send no body of
        their own, as with :meth:`S3Core.put_object`, which writes an empty
        object unless the parameters of the PutObject request give ``Body``:
        the prepared parameters of ``put_object``, which, if the session has
        them, also as an empty mapping, replace ``request_kwargs``, and the
        ``request_kwargs`` of the core.
        A write that started one is committed by completing it, once its
        part requests have settled: the first failure among them is raised
        without waiting for the others. A failed or interrupted commit leaves
        the write failed, and the caller aborts it. Committing again after a
        successful commit returns its result without another request.

        Args:
            body: The data of the object, for a write that started no
                multipart upload. A write that started one has uploaded its
                data as parts.

        Returns:
            The result of the PutObject request
            (:class:`~pyathena.filesystem.s3_object.S3PutObject`), or of the
            completion
            (:class:`~pyathena.filesystem.s3_object.S3CompleteMultipartUpload`).

        Raises:
            BaseException: The first failure of a request, if it has not been
                raised yet, or the failure of the commit request.
            S3WriteStateError: If the multipart upload is being created, the
                write is being committed by another call or aborted, or the
                write failed earlier or has been discarded.
            ValueError: If ``body`` is not empty for a write that started a
                multipart upload.
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped before the request (see
                :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`); the write fails then.
        """
        reserved = False
        try:
            with self._lock:
                if self._state is S3WriteState.COMMITTED:
                    return cast(S3PutObject | S3CompleteMultipartUpload, self._result)
                # IDLE for PutObject, or ACTIVE for the completion.
                state = S3WriteState.ACTIVE if self._multipart else S3WriteState.IDLE
                waiters: list[Future[None]] = []
                if self._state is S3WriteState.COMMITTING and self._reservation is state:
                    # Reserved by reserve_commit(), and taken before the body
                    # is checked, so that a rejected body fails the write,
                    # which abort() then discards.
                    reserved = True
                    self._reservation = None
                else:
                    self._refuse_unless(state, operation="commit")
                if body and self._multipart:
                    # The first failure of a request, if any, also of one
                    # whose callback has not run yet, before the error of the
                    # caller.
                    self._consume_finished()
                    self._refuse_unless(
                        S3WriteState.COMMITTING if reserved else state, operation="commit"
                    )
                    raise ValueError(
                        f"Cannot commit a body to {self._path.uri}: the write uploads its "
                        "data as parts of a multipart upload."
                    )
                if not reserved:
                    # Set first, so that an interrupt right after the state
                    # changes leaves the write failed, for the caller to
                    # abort, rather than being committed.
                    reserved = True
                    self._state = S3WriteState.COMMITTING
                    # The waits of ready() end, as no part can be submitted.
                    waiters = self._publish()
            self._notify(waiters)
            result = self._complete_parts() if self._multipart else self._put_object(body)
            with self._lock:
                # The result first, as the state publishes it.
                self._result = result
                self._state = S3WriteState.COMMITTED
                waiters = self._publish()
            self._notify(waiters)
        except BaseException as e:
            if reserved and self._state is not S3WriteState.COMMITTED:
                with self._lock:
                    self._fail(e, raised=True)
                    waiters = self._publish()
                self._notify(waiters)
            raise
        return result

    def reserve_commit(self) -> None:
        """Reserve the commit before the call that sends it is queued.

        Does not block. Afterwards, :meth:`abort` leaves the write to the
        commit, and the next :meth:`commit` sends it, unless
        :meth:`withdraw_commit` withdraws the reservation first, before the
        call that commits is dispatched. Does nothing for a committed write.

        Raises:
            BaseException: The first failure of a request, if it has not been
                raised yet.
            S3WriteStateError: If the write failed earlier, or has been
                discarded.
        """
        with self._lock:
            if self._state is S3WriteState.COMMITTED:
                return
            state = S3WriteState.ACTIVE if self._multipart else S3WriteState.IDLE
            self._refuse_unless(state, operation="commit")
            # Set first, so that a COMMITTING state that this sets always has
            # its reservation for the commit to take.
            self._reservation = state
            self._state = S3WriteState.COMMITTING
            # The waits of ready() end, as no part can be submitted.
            waiters = self._publish()
        self._notify(waiters)

    def withdraw_commit(self) -> None:
        """Withdraw the commit reserved by :meth:`reserve_commit`, unless it has been taken.

        Does not block. For a caller whose call that sends the commit does
        not run, such as one that an interrupt kept from being queued, or one
        cancelled before it started. The write then fails: :meth:`commit`
        refuses it, and :meth:`abort` discards it. Does nothing if no commit
        is reserved, or once :meth:`commit` has taken the reservation, whose
        commit runs on.
        """
        with self._lock:
            if self._state is S3WriteState.COMMITTING and self._reservation is not None:
                # Failed first, so that an interrupt in between never leaves
                # a COMMITTING state without its reservation, which abort()
                # leaves to a commit that nothing sends.
                self._fail(
                    S3WriteStateError(
                        f"The commit of the write to {self._path.uri} was withdrawn."
                    ),
                    raised=True,
                )
                self._reservation = None
            # Also without a reservation, for a call that an interrupt kept
            # from notifying the waits of the withdrawal.
            waiters = self._publish()
        self._notify(waiters)

    def begin_abort(self) -> bool:
        """Begin discarding the write without blocking.

        Seals the write, cancels the creation and the part requests that have
        not started, and stops the retries of the running ones, so that they
        stop even while the call to :meth:`abort`, which waits for them, waits
        for a thread that they hold.

        Returns:
            Whether :meth:`abort` has to run to finish the abort, or to wait
            for one that is running. False if the write is being or has been
            committed, has been discarded, or never sent a request.
        """
        with self._lock:
            if self._state is S3WriteState.IDLE:
                self._state = S3WriteState.ABORTED
            if self._state in (
                S3WriteState.COMMITTING,
                S3WriteState.COMMITTED,
                S3WriteState.ABORTED,
            ):
                return False
            if self._state is S3WriteState.ABORTING:
                return True
            # Set first, so that an ABORTING state that this sets is always
            # left for abort() to take over, even after an interrupt.
            self._abort_pending = True
            self._state = S3WriteState.ABORTING
            waiters = self._take_waiters()
        self._notify(waiters)
        self._stop_requests()
        return True

    def abort(self) -> None:
        """Discard the write, and abort its multipart upload, if any.

        The creation and the part requests that have not started are
        cancelled, and the running ones make no further attempt and are
        waited for first, since a part that is still uploading when the
        upload is aborted may be stored after it. The retries of the abort
        request itself are not stopped. An abort answered with
        ``NoSuchUpload`` finds the upload gone, such as after a completion
        that took effect although it failed, and discards the write. An
        interrupt while a running creation is waited for does not stop the
        wait, so that the upload is recovered and aborted; it is raised once
        the upload is aborted. Does nothing if the write is being or has been
        committed, or has been discarded. Another call that is aborting the
        upload is waited for, unless a second interrupt may have ended that
        call before it recorded its outcome; interrupts reach the main thread
        only. This call takes the abort over from a call in the calling
        thread or in a thread that has ended. In another thread, it returns
        without waiting for a call in the main thread, which finishes the
        abort, or, if an interrupt ended it, leaves the upload to a later
        call there. Finishes an abort begun by :meth:`begin_abort`.

        Raises:
            BaseException: The failure of the abort request, or an interrupt
                of the wait for the parts. The upload is then kept, and a later
                call retries the abort.
            KeyboardInterrupt: The first interrupt of the wait for the
                creation, once the upload is aborted.
        """
        owned = False
        interrupt: KeyboardInterrupt | None = None
        try:
            with self._lock:
                while self._state is S3WriteState.ABORTING and not self._abort_pending:
                    owner = self._abort_owner
                    if owner is None or owner is threading.current_thread() or not owner.is_alive():
                        # Not inside the call, which has ended.
                        break
                    if owner is threading.main_thread():
                        return
                    self._changed.wait(_RECHECK_INTERVAL)
                if self._state in (
                    S3WriteState.COMMITTING,
                    S3WriteState.COMMITTED,
                    S3WriteState.ABORTED,
                ):
                    return
                if self._state is S3WriteState.IDLE:
                    self._state = S3WriteState.ABORTED
                    return
                # Set first, so that an interrupt anywhere after the state
                # changes leaves the write ABORT_FAILED, not ABORTING, which
                # a later abort() would wait for.
                owned = True
                self._abort_pending = False
                self._abort_owner = threading.current_thread()
                self._state = S3WriteState.ABORTING
                waiters = self._take_waiters()
            self._notify(waiters)
            # Again after begin_abort(), which an interrupt may have stopped.
            self._stop_requests()
            interrupt = self._settle_creation()
            with self._lock:
                self._consume_finished()
                while self._requests:
                    self._changed.wait(_RECHECK_INTERVAL)
                    self._consume_finished()
            try:
                if self._upload is not None:
                    self._request_core("abort_multipart_upload").abort_multipart_upload(
                        self._upload, **self._params("abort_multipart_upload")
                    )
            except FileNotFoundError as e:
                if not S3ClientError.is_no_such_upload(e):
                    raise
            # Cleared after a successful abort, or after S3 reported that the
            # upload no longer exists; a failed abort retains it to retry.
            self._upload = None
            self._end_abort(S3WriteState.ABORTED)
        except BaseException:
            if owned:
                self._end_abort(S3WriteState.ABORT_FAILED)
            # A failed abort raises its failure, which stops the caller as
            # the interrupt would; abort_or_log() logs it with the upload.
            raise
        if interrupt is not None:
            raise interrupt

    def abort_or_log(self) -> None:
        """Abort the write as :meth:`abort` does, logging a failure instead of raising it.

        For a caller that handles the error that ended the write, which it
        raises itself: a failed abort does not replace that error. The
        failure is logged with the ID of the upload, which is kept so that a
        later :meth:`abort` can retry. An interrupt, such as
        ``KeyboardInterrupt``, is raised, and logged with the ID of the upload
        if the interrupted abort keeps it; an interrupt of the wait for the
        creation is raised once the upload is aborted (see :meth:`abort`).

        Raises:
            KeyboardInterrupt: An interrupt of the abort.
        """
        with self._logging_abort_failure():
            self.abort()

    @contextlib.contextmanager
    def _logging_abort_failure(self) -> Iterator[None]:
        """Log a failure of the abort in the block instead of raising it; see :meth:`abort_or_log`.

        Also for a caller whose abort runs inside another context manager
        that the failure has to reach first.

        Yields:
            None.

        Raises:
            KeyboardInterrupt: An interrupt of the block.
        """
        try:
            yield
        except KeyboardInterrupt:
            if (upload := self._upload) is not None:
                _logger.warning(
                    f"Interrupted the abort of multipart upload {upload.upload_id} "
                    f"to {self._path.uri}."
                )
            raise
        except Exception:
            if (upload := self._upload) is not None:
                _logger.exception(
                    f"Failed to abort multipart upload {upload.upload_id} to {self._path.uri}."
                )
            else:
                _logger.exception(f"Failed to abort the write to {self._path.uri}.")

    def _params(self, method: str) -> dict[str, Any]:
        """Return the explicit parameters of a request of an S3 operation.

        Args:
            method: The name of the client method, such as ``upload_part``.

        Returns:
            The prepared parameters of the operation, sent as given, or none.
        """
        return dict(self._prepared_params.get(method) or {})

    def _request_core(self, method: str) -> S3Core:
        """Return the core that sends a request with the inherited parameters as they are now.

        Args:
            method: The name of the client method of the request, such as
                ``upload_part``.

        Returns:
            The core, with the inherited parameters added to its
            ``request_kwargs``, so that the core filters them by the
            operation and they yield to the fields of the request; the core
            itself if there are none, or if the operation has prepared
            parameters, which replace them.
        """
        if not self._request_kwargs or method in self._prepared_params:
            return self._core
        return self._core.with_request_kwargs({**self._core.request_kwargs, **self._request_kwargs})

    def _initiate(self, params: Mapping[str, Any]) -> S3MultipartUpload:
        """Create the multipart upload unless the write has been stopped meanwhile.

        A creation that waited behind other requests of the executor checks
        the stop scopes of its context, as :meth:`_send_part` does.

        Args:
            params: The explicit parameters of the request, sent as given.

        Returns:
            The upload, stored in the session before this method returns, so
            that a caller can recover it after an interrupted wait.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        raise_if_stopped(f"create a multipart upload to {self._path.uri}")
        self._upload = self._request_core("create_multipart_upload").create_multipart_upload(
            self._path, **params
        )
        return self._upload

    def _submit(self, method: str, **kwargs: Any) -> None:
        """Track a part request and schedule it.

        Args:
            method: The name of the core method that sends the request (see
                :meth:`_send_part`).
            **kwargs: The arguments of the method, whose ``part_number`` must
                be the next one.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped, before the request is tracked, so that nothing
                waits for a request that never runs.
        """
        raise_if_stopped(f"upload part {kwargs['part_number']} to {self._path.uri}")
        request: Future[S3MultipartUploadPart] = Future()
        # Added first, so that a cancellation of the tracked request always
        # stops tracking it.
        request.add_done_callback(self._on_part_done)
        try:
            with self._lock:
                self._consume_finished()
                self._refuse_unless(S3WriteState.ACTIVE, operation="upload a part")
                if len(self._requests) >= self._max_workers:
                    raise RuntimeError(
                        f"{self._max_workers} part requests are in flight; wait for ready() first."
                    )
                if kwargs["part_number"] != self._next_part_number:
                    raise ValueError(
                        f"Expected part number {self._next_part_number}, "
                        f"got {kwargs['part_number']}."
                    )
                # Tracked before it is scheduled, so that an interrupt while it
                # is being scheduled still lets abort() cancel it or wait for it.
                self._requests.add(request)
                self._next_part_number += 1
            with stop_retries_on(self._stop):
                self._executor.submit_to(request, self._send_part, method, **kwargs)
        except BaseException as e:
            with self._lock:
                if request not in self._requests and not request.done():
                    # Refused before it was tracked: a tracked request stays
                    # tracked until it settles.
                    raise
                # Recorded before the cancellation, which would record its
                # own. Also for an interrupt after the request was tracked
                # and before it was scheduled, which would otherwise hold a
                # slot of max_workers that ready() waits for forever.
                self._fail(e, raised=True)
                waiters = self._publish()
            self._notify(waiters)
            # A request that was not scheduled never runs. A started one is
            # tracked until it settles.
            request.cancel()
            raise

    def _send_part(self, method: str, **kwargs: Any) -> S3MultipartUploadPart:
        """Send a part request unless the write has been stopped meanwhile.

        A part that waited behind other requests of the executor checks the
        stop scopes of its context, which :meth:`_submit` copied, when it
        starts: the retry stop does not cover the first attempt.

        Args:
            method: The name of the core method that sends the request, such
                as ``upload_part``, which is given the upload. It is sent
                through :meth:`_request_core` as it is when the request runs.
            **kwargs: The arguments of the method.

        Returns:
            The uploaded part.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        raise_if_stopped(f"upload part {kwargs['part_number']} to {self._path.uri}")
        self._writer._check_part_number(kwargs["part_number"])
        # The upload is read when the request runs, after the creation set it.
        send = getattr(self._request_core(method), method)
        return cast(S3MultipartUploadPart, send(upload=self._upload, **kwargs))

    def _put_object(self, body: bytes | None) -> S3PutObject:
        """Send the PutObject request of :meth:`commit` unless the write has been stopped.

        Args:
            body: The data of the object, or None for an empty object.

        Returns:
            The result of the request.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        raise_if_stopped(f"put {self._path.uri}")
        self._commit_attempts += 1
        return self._request_core("put_object").put_object(
            self._path, body, **self._params("put_object")
        )

    def _complete_parts(self) -> S3CompleteMultipartUpload:
        """Complete the upload once its part requests have settled.

        A stop of an enclosing stop scope before the request raises instead
        of sending it; once it has been sent, the request keeps its retries,
        since a completion that fails would leave the upload to be aborted
        with all of its parts.

        Returns:
            The result of the completion.

        Raises:
            BaseException: The first failure of a request, without waiting
                for the others.
            RuntimeError: If the outcome of a part was not recorded.
        """
        with self._lock:
            self._consume_finished()
            while self._requests and self._failure_summary is None:
                # Also every second, so that a stopped write does not wait
                # for a queued request to start only to refuse it.
                raise_if_stopped(f"complete the multipart upload to {self._path.uri}")
                self._changed.wait(_RECHECK_INTERVAL)
                self._consume_finished()
            self._refuse_unless(S3WriteState.COMMITTING, operation="commit")
            parts = [self._parts[number] for number in sorted(self._parts)]
        if len(parts) != self._next_part_number - 1:
            # Every finished request has been consumed, so this guards the
            # invariant that no part is completed without its data.
            missing = sorted(set(range(1, self._next_part_number)) - set(self._parts))
            raise RuntimeError(f"The parts {missing} of {self._path.uri} have not been uploaded.")
        # After the wait for the parts, which a stop may end, and inside the
        # commit, so that a stopped completion leaves the write failed for
        # the caller to abort.
        raise_if_stopped(f"complete the multipart upload to {self._path.uri}")
        self._commit_attempts += 1
        with unstoppable_retries():
            return self._request_core("complete_multipart_upload").complete_multipart_upload(
                cast(S3MultipartUpload, self._upload),
                parts,
                **self._params("complete_multipart_upload"),
            )

    def _on_created(self, creation: Future[S3MultipartUpload]) -> None:
        """Consume the finished creation; the done callback of its future.

        Args:
            creation: The finished future of the creation.
        """
        with self._lock:
            self._consume_creation(creation)
            waiters = self._publish()
        self._notify(waiters)

    def _on_part_done(self, request: Future[S3MultipartUploadPart]) -> None:
        """Consume a finished part request; the done callback of its future.

        Args:
            request: The finished future of the part request.
        """
        with self._lock:
            self._consume(request)
            waiters = self._publish()
        self._notify(waiters)

    def _consume_finished(self) -> None:
        """Consume the requests that have finished; called with the lock held.

        A future is done before its done callbacks run, and an interrupt may
        stop a callback, so the operations that depend on the outcomes
        consume them here too. Whichever comes first records an outcome.
        """
        if self._creation is not None and self._creation.done():
            self._consume_creation(self._creation)
        for request in [request for request in self._requests if request.done()]:
            self._consume(request)

    def _consume_creation(self, creation: Future[S3MultipartUpload]) -> None:
        """Record the outcome of the creation once; called with the lock held.

        Args:
            creation: The finished future of the creation.
        """
        if self._creation is not creation:
            return
        if self._state is S3WriteState.CREATING:
            if creation.cancelled():
                # Such as by an executor passed to the file that cancels its
                # queued calls as it shuts down.
                self._fail(CancelledError("The creation of the multipart upload was cancelled."))
            elif (error := creation.exception()) is not None:
                self._fail(error)
            else:
                self._state = S3WriteState.ACTIVE
        # Cleared after the outcome is recorded, so that a callback stopped
        # in between leaves the creation for the next consumption.
        self._creation = None

    def _consume(self, request: Future[S3MultipartUploadPart]) -> None:
        """Record the outcome of a part request once and stop tracking it.

        Called with the lock held. The outcome is recorded before the request
        is untracked, so that nothing completes the upload without it. A
        request finished during or after an abort records no failure.

        Args:
            request: The finished future of the part request.
        """
        if request not in self._requests:
            return
        if request.cancelled():
            # Not by abort(), but such as by an executor passed to the file
            # that cancels its queued calls as it shuts down, the upload
            # lacks the part.
            error: BaseException | None = CancelledError(
                "A part request was cancelled before it ran."
            )
        else:
            error = request.exception()
        if error is None:
            part = request.result()
            self._parts[part.part_number] = part
        elif self._state not in (S3WriteState.ABORTING, S3WriteState.ABORT_FAILED):
            self._fail(error)
        self._requests.discard(request)

    def _fail(self, error: BaseException, *, raised: bool = False) -> None:
        """Record a failure; called with the lock held.

        The first failure that a request reports is kept until it is raised.
        A request failure leaves a write that is being committed in that
        state, as its commit raises the failure.

        Args:
            error: The error of the failure.
            raised: Whether the caller raises the error itself, such as the
                failure of a commit or of the scheduling of a request. Only
                its description is kept.
        """
        if self._failure_summary is None:
            # The error first, as the summary marks the failure as recorded.
            if not raised:
                self._failure = error
            self._failure_summary = f"{type(error).__name__}: {error}"
        if self._state in _WRITABLE_STATES or (raised and self._state is S3WriteState.COMMITTING):
            self._state = S3WriteState.FAILED

    def _publish(self) -> list[Future[None]]:
        """Notify the waits of a change; called with the lock held.

        Every change takes the lock with a ``with`` statement of the lock
        itself, which CPython releases whatever interrupts it, and calls this
        before it releases the lock. A context manager whose generator held
        the lock across its ``yield`` would keep the lock held, by the
        suspended generator, after an interrupt as it handed the lock over.

        Returns:
            The waiters of :meth:`ready` to resolve with :meth:`_notify` once
            the lock is released, as their callbacks run in this thread.
        """
        self._changed.notify_all()
        return self._take_waiters()

    def _refuse_unless(self, *states: S3WriteState, operation: str) -> None:
        """Raise unless the write is in one of the states without a failure.

        Called with the lock held. The first failure is raised only once, and
        is no longer referenced by the session, whose frames its traceback
        keeps.

        Args:
            *states: The states that allow the operation.
            operation: The operation, for the message of a state error.

        Raises:
            BaseException: The first failure, if it has not been raised yet.
            S3WriteStateError: Otherwise, if the write is not in one of
                the states or has failed.
        """
        if self._state in states and self._failure_summary is None:
            return
        error, self._failure = self._failure, None
        if error is None:
            message = (
                f"Cannot {operation}: the write to {self._path.uri} "
                f"{_STATE_DESCRIPTIONS[self._state]}."
            )
            if self._failure_summary is not None:
                message += f" The first failure: {self._failure_summary}"
            error = S3WriteStateError(message)
        try:
            raise error
        finally:
            error = None

    def _settle_creation(self) -> KeyboardInterrupt | None:
        """Cancel the creation, or wait for a running one to finish.

        An interrupt does not stop the wait, so that an upload that the
        creation still creates is recovered for the abort.

        Returns:
            The first interrupt of the wait, if any, for the caller to raise
            once the abort has ended.
        """
        with self._lock:
            creation = self._creation
        if creation is None or creation.cancel():
            return None
        interrupt: KeyboardInterrupt | None = None
        while True:
            try:
                # Checked inside the handler, so that an interrupt as the
                # check returns does not end the wait.
                if creation.done():
                    return interrupt
                wait([creation])
            except KeyboardInterrupt as e:
                if interrupt is None:
                    interrupt = e

    def _end_abort(self, state: S3WriteState) -> None:
        """Record the outcome of the abort that this call owns, and notify the waits.

        Args:
            state: ABORTED, or ABORT_FAILED for an abort that failed or was
                interrupted.
        """
        with self._lock:
            self._state = state
            self._abort_owner = None
            if state is S3WriteState.ABORTED:
                # A discarded write reports its state, not a failure that it
                # was discarded after.
                self._failure = None
                self._parts.clear()
            waiters = self._publish()
        self._notify(waiters)

    def _stop_requests(self) -> None:
        """Cancel the requests that have not started, and stop the retries of the others.

        The requests that have not started are cancelled before the stop,
        which would let a thread that it frees take one of them. Their done
        callbacks, which stop tracking them, run in this thread, so they are
        cancelled without the lock held.
        """
        with self._lock:
            creation = self._creation
            requests = list(self._requests)
        if creation is not None:
            creation.cancel()
        for request in requests:
            request.cancel()
        self._stop.set()

    def _is_ready(self) -> bool:
        """Whether a waiter of :meth:`ready` resolves; called with the lock held.

        Returns:
            Whether the waiter resolves.
        """
        if self._state is S3WriteState.CREATING:
            return False
        if self._state is S3WriteState.ACTIVE and self._failure_summary is None:
            return len(self._requests) < self._max_workers
        return True

    def _take_waiters(self) -> list[Future[None]]:
        """Remove the waiters to resolve; called with the lock held.

        Returns:
            The waiters that resolve in the current state.
        """
        # Taken, so that each waiter is resolved by one thread only.
        if not self._waiters or not self._is_ready():
            return []
        taken, self._waiters = self._waiters, []
        return taken

    def _drop_cancelled_waiters(self) -> None:
        """Remove the waiters that their callers cancelled; called with the lock held.

        They are marked as notified, as an executor does with a cancelled
        future, so that ``concurrent.futures.wait()`` counts them as done.
        """
        waiting = []
        for waiter in self._waiters:
            if waiter.cancelled():
                waiter.set_running_or_notify_cancel()
            else:
                waiting.append(waiter)
        self._waiters = waiting

    @staticmethod
    def _notify(waiters: list[Future[None]]) -> None:
        """Resolve the waiters without the lock held, as their callbacks run here.

        Args:
            waiters: The waiters taken by :meth:`_take_waiters`.
        """
        for waiter in waiters:
            if waiter.set_running_or_notify_cancel():
                waiter.set_result(None)
