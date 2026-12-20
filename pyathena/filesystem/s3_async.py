# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Asynchronous fsspec filesystem for Amazon S3 built on ``S3FileSystem``."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import logging
import os
import sys
import threading
import warnings
from collections.abc import Awaitable, Callable, Iterable
from concurrent.futures import CancelledError, Future, wait
from io import BytesIO, UnsupportedOperation
from typing import IO, TYPE_CHECKING, Any, ClassVar, NoReturn, cast

from fsspec.asyn import (
    AbstractAsyncStreamedFile,
    AsyncFileSystem,
    _get_batch_size,
    _run_coros_in_chunks,
    is_exception,
    sync,
)
from fsspec.callbacks import _DEFAULT_CALLBACK
from fsspec.utils import isfilelike, stringify_path

from pyathena.filesystem.s3 import (
    _UNPICKLABLE_CLIENT_MESSAGE,
    S3File,
    S3FileSystem,
    S3FileTarget,
)
from pyathena.filesystem.s3_core import S3Core
from pyathena.filesystem.s3_executor import ItemT, S3Executor, S3MapResult, S3ThreadPool, T
from pyathena.filesystem.s3_object import (
    S3CompleteMultipartUpload,
    S3DeleteResult,
    S3Metadata,
    S3MultipartUpload,
    S3Object,
    S3ObjectType,
    S3ObjectVersion,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_retry import retries_stopped, unstoppable_retries
from pyathena.filesystem.s3_writer import _RECHECK_INTERVAL, _S3WriteSession, _S3WriteState
from pyathena.filesystem.util import create_in_thread, override

if TYPE_CHECKING:
    from datetime import datetime

    from botocore.client import BaseClient
    from fsspec.dircache import DirCache

    from pyathena.filesystem.s3 import _Connection
    from pyathena.filesystem.s3_retry import RetryPolicy

_logger = logging.getLogger(__name__)


class _S3BatchTasks:
    """The tasks of the per-object calls of a batch coroutine of fsspec.

    fsspec runs the per-object coroutines of its batch coroutines, such as
    ``_cat()`` and ``_put()``, as tasks, and a cancellation of the batch
    coroutine leaves them running. Each per-object coroutine of
    ``AioS3FileSystem`` adds its task with :meth:`track` to the batch that
    runs in its context, which cancels them and waits for them when the
    batch coroutine fails or is cancelled.
    """

    _current: ClassVar[contextvars.ContextVar[_S3BatchTasks | None]] = contextvars.ContextVar(
        "_S3BatchTasks", default=None
    )

    def __init__(self) -> None:
        """Initialize the batch with no task."""
        self._tasks: set[asyncio.Task[Any]] = set()
        self._owner: asyncio.Task[Any] | None = None

    @classmethod
    def track(cls) -> None:
        """Add the current task to the batch that runs in its context, if any.

        A task that the batch coroutine itself runs in is not added.
        """
        batch = cls._current.get()
        task = asyncio.current_task()
        if batch is not None and task is not None and task is not batch._owner:
            batch._tasks.add(task)
            task.add_done_callback(batch._tasks.discard)

    async def run(self, batch: Awaitable[T]) -> T:
        """Await a batch coroutine, and on its failure or cancellation wait for its tasks.

        A task that is already being cancelled, as the shutdown of the event
        loop with ``asyncio.run()`` cancels every task, is not cancelled
        again, so that the wait for its own calls is not stopped. A repeated
        cancellation stops the wait for the tasks.

        Args:
            batch: The batch coroutine, created and not yet started.

        Returns:
            The return value of the batch coroutine.
        """
        self._owner = asyncio.current_task()
        token = self._current.set(self)
        try:
            return await batch
        except BaseException:
            tasks = [task for task in self._tasks if not task.done()]
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            if tasks:
                await asyncio.wait(tasks)
            raise
        finally:
            self._current.reset(token)


class _S3TransactionWrite:
    """A write of a file of an ``AioS3FileSystem`` transaction, which a cancellation discards.

    The write runs with :meth:`run` in a thread of the filesystem, through
    :meth:`S3Executor.run() <pyathena.filesystem.s3_executor.S3Executor.run>`,
    whose cancellation stops the stop scope of the write, and opens its file
    with :meth:`open`, which adds the file to the transaction unless the
    write has been stopped. A write that ends stopped drops its file from
    the transaction and discards it, so that the wait of the cancelled
    coroutine for the write includes the discard. The coroutine calls
    :meth:`cancel` once the cancellation has been raised, which drops the
    file from the transaction also when the write had ended before it was
    stopped, and then discards it.

    Args:
        fs: The filesystem, which is in a transaction.
        write: The write, which opens its file with the callable that it
            receives, which takes the arguments of ``open()``.
    """

    def __init__(self, fs: AioS3FileSystem, write: Callable[[Callable[..., S3File]], None]) -> None:
        """Initialize the write.

        Args:
            fs: The filesystem, which is in a transaction.
            write: The write, which opens its file with the callable that it
                receives, which takes the arguments of ``open()``.
        """
        self._fs = fs
        self._transaction = fs.transaction
        self._write = write
        self._lock = threading.Lock()
        self._files: list[S3File] = []
        self._cancelled = False
        self._ended = False

    def run(self) -> None:
        """Run the write, and drop and discard its file if it ends stopped.

        Raises:
            concurrent.futures.CancelledError: If the write was stopped, also
                when the write itself succeeded, since its file is discarded.
        """
        try:
            self._write(self.open)
        finally:
            with self._lock:
                self._ended = True
                stopped = self._cancelled or retries_stopped()
                if stopped:
                    self._cancelled = True
                    # Also here, for a write that a scope other than the
                    # cancellation of the coroutine has stopped.
                    self._detach_all()
            if stopped:
                self.discard()
        if stopped:
            raise CancelledError("Stopped before the transaction could commit the write.")

    def open(self, path: str | S3Path, mode: str, **kwargs) -> S3File:
        """Open the file of the write, which joins the transaction unless the write is stopped.

        Args:
            path: S3 path (s3://bucket/key) of the file, or an ``S3Path``,
                which is opened by its bucket and key.
            mode: The binary write mode of the file.
            **kwargs: The other arguments of ``open()``, except
                ``compression``. With ``autocommit=True``, as with
                ``open()``, the file commits when it is closed and does not
                join the transaction.

        Returns:
            The file.
        """
        autocommit = kwargs.pop("autocommit", False)
        file = self._fs._open(
            path if isinstance(path, S3Path) else self._fs._strip_protocol(path),
            mode,
            autocommit=autocommit,
            **kwargs,
        )
        with self._lock:
            self._files.append(file)
            # Under the lock, so that a cancellation either finds the file
            # in the transaction or keeps it out.
            if not autocommit and not self._cancelled and not retries_stopped():
                self._transaction.files.append(file)
        return file

    def cancel(self) -> bool:
        """Drop the file of the write from the transaction.

        Returns:
            Whether the write ended before it was stopped, in which case
            the caller discards the file with :meth:`discard`; otherwise the
            thread of the write discards it when the write ends, or has.
        """
        with self._lock:
            ended_unstopped = self._ended and not self._cancelled
            self._cancelled = True
            self._detach_all()
            return ended_unstopped

    def discard(self) -> None:
        """Discard the file of the write.

        A failed discard is logged instead of raised, so that the
        cancellation is raised.
        """
        with self._lock:
            files = list(self._files)
        for file in files:
            try:
                file.discard()
            except Exception:
                _logger.exception(f"Failed to discard the cancelled write to s3://{file.path}.")

    def _detach_all(self) -> None:
        """Drop the files of the write from the transaction; called under the lock."""
        for file in self._files:
            while True:
                try:
                    self._transaction.files.remove(file)
                except ValueError:
                    break
                except (IndexError, RuntimeError):
                    # Another write changed the transaction during the search,
                    # which compares the files with their __eq__().
                    continue
                break


class AioS3FileSystem(AsyncFileSystem):
    """An async filesystem interface for Amazon S3 using fsspec's AsyncFileSystem.

    This class wraps ``S3FileSystem`` to provide native asyncio support. Its
    coroutines run the blocking boto3 calls in an ``S3ThreadPool`` with
    ``max_workers`` threads that the filesystem owns, instead of the default
    executor of the event loop, and run parallel per-object calls, such as
    the copies of ``_mv()``, ``batch_size`` at a time as tasks. The single requests
    that these calls run in parallel, such as the parts of a file or a copy,
    and the DeleteObjects batches of ``_rm()``, run in the request pool of
    the wrapped ``S3FileSystem``, which its files share, through
    :meth:`~pyathena.filesystem.s3_executor.S3Executor.map_async` or a write
    session.

    The implementation uses composition: an internal ``S3FileSystem`` instance handles
    all boto3 calls, while this class delegates to it in the threads of its pool.
    This avoids diamond inheritance issues and keeps all boto3 logic in one place.
    Some synchronous methods, such as :meth:`metadata`, :meth:`get_tags`
    and :meth:`tree`, call it on the caller's thread instead of through
    fsspec's event loop, so that they also work inside a running event loop;
    their coroutine forms, such as :meth:`_metadata`, run in the threads of
    the pool. The s3fs attributes of ``S3FileSystem``, such as
    ``max_workers`` and ``version_aware``, are read-only properties that
    return those of the internal filesystem.

    File handles created by ``_open`` run their parallel operations (range
    reads, multipart uploads) in that request pool, as ``S3File`` does.
    :meth:`open_async` returns an ``AioS3StreamedFile``, whose reads and
    writes are coroutines. :meth:`close`, or the end of a ``with`` or
    ``async with`` block, releases the threads of the filesystem, which
    stays usable.

    Attributes:
        _sync_fs: The internal synchronous S3FileSystem instance.

    Example:
        >>> from pyathena.filesystem.s3_async import AioS3FileSystem
        >>> fs = AioS3FileSystem(asynchronous=True)
        >>>
        >>> # Use in async context
        >>> files = await fs._ls('s3://my-bucket/data/')
        >>>
        >>> # Sync wrappers (auto-generated by fsspec) need an instance created
        >>> # without asynchronous=True; they block the caller until done
        >>> files = AioS3FileSystem().ls('s3://my-bucket/data/')
    """

    protocol = ("s3", "s3a")
    mirror_sync_methods = True
    async_impl = True

    def __init__(
        self,
        connection: _Connection | None = None,
        default_block_size: int | None = None,
        default_cache_type: str | None = None,
        max_workers: int | None = None,
        s3_additional_kwargs: dict[str, Any] | None = None,
        allow_bucket_creation: bool = False,
        allow_bucket_deletion: bool = False,
        version_aware: bool = False,
        asynchronous: bool = False,
        loop: Any | None = None,
        batch_size: int | None = None,
        *,
        client: BaseClient | None = None,
        retry_config: RetryPolicy | None = None,
        **kwargs,
    ) -> None:
        """Initialize the filesystem and its internal ``S3FileSystem``.

        Args:
            connection: Deprecated; use ``client`` and ``retry_config``, or
                :func:`pyathena.fs.s3_filesystem` with
                ``AioS3FileSystem``. A PyAthena connection whose S3 client and
                retry policy the filesystem uses, with a ``DeprecationWarning``.
            default_block_size: Passed to the internal ``S3FileSystem``.
            default_cache_type: Passed to the internal ``S3FileSystem``.
            max_workers: The number of threads that run the blocking calls of
                the filesystem, and, passed to the internal ``S3FileSystem``,
                the size of its request pool and the default number of
                parallel requests of its files and copies. If None, the
                ``max_pool_connections`` of the S3 client (10 unless
                configured), as for ``S3FileSystem``.
            s3_additional_kwargs: Passed to the internal ``S3FileSystem``.
            allow_bucket_creation: Passed to the internal ``S3FileSystem``.
            allow_bucket_deletion: Passed to the internal ``S3FileSystem``.
            version_aware: Passed to the internal ``S3FileSystem``.
            asynchronous: Passed to ``fsspec.asyn.AsyncFileSystem``.
            loop: Passed to ``fsspec.asyn.AsyncFileSystem``.
            batch_size: Passed to ``fsspec.asyn.AsyncFileSystem``: the
                default batch size of fsspec's batch coroutines, such as
                ``_get()``, ``_put()``, ``_copy()`` and ``_mv()``. It is not
                passed to the internal ``S3FileSystem``, whose ``batch_size``
                ``_rm()`` follows: ``max_workers`` unless fsspec's
                configuration for the protocol sets one.
            client: Passed to the internal ``S3FileSystem``. A filesystem with
                a given client cannot be pickled.
            retry_config: Passed to the internal ``S3FileSystem``.
            **kwargs: Passed to both ``fsspec.asyn.AsyncFileSystem`` and the
                internal ``S3FileSystem``.

        Raises:
            TypeError: If ``connection`` is given with ``client`` or
                ``retry_config``, or the internal ``S3FileSystem`` rejects
                the arguments.
        """
        super().__init__(
            asynchronous=asynchronous,
            loop=loop,
            batch_size=batch_size,
            **kwargs,
        )
        # Checked before the client of the connection is used.
        client, retry_config = S3FileSystem._resolve_injected_client(
            type(self), connection, client, retry_config, kwargs
        )
        self._sync_fs = S3FileSystem(
            client=client,
            retry_config=retry_config,
            default_block_size=default_block_size,
            default_cache_type=default_cache_type,
            max_workers=max_workers,
            s3_additional_kwargs=s3_additional_kwargs,
            allow_bucket_creation=allow_bucket_creation,
            allow_bucket_deletion=allow_bucket_deletion,
            version_aware=version_aware,
            # fsspec caches the AioS3FileSystem itself when caching is wanted.
            skip_instance_cache=True,
            **kwargs,
        )
        # The blocking calls of the coroutines run in threads of this pool,
        # not in the default executor of the event loop, and wait for the
        # requests that they run in parallel in the request pool of the
        # internal S3FileSystem, which runs no call that waits.
        self._thread_pool = S3ThreadPool(self._sync_fs.max_workers)

    @override
    def __reduce__(self) -> tuple[Any, ...]:
        """Reduce the filesystem for pickling, as fsspec does.

        Returns:
            The reduction of ``fsspec.AbstractFileSystem``, which creates the
            filesystem again from its arguments.

        Raises:
            TypeError: If the filesystem was built with ``client`` or
                ``connection``, whose boto3 client cannot be pickled.
        """
        if self._sync_fs._client_injected:
            raise TypeError(_UNPICKLABLE_CLIENT_MESSAGE.format(cls=type(self).__name__))
        return cast(tuple[Any, ...], super().__reduce__())

    @property
    def core(self) -> S3Core:
        """The typed S3 operations of the wrapped ``S3FileSystem``."""
        return self._sync_fs.core

    @property
    def dircache(self) -> DirCache:
        """The ``dircache`` of the wrapped ``S3FileSystem``, which both filesystems use."""
        return self._sync_fs.dircache

    @dircache.setter
    def dircache(self, value: DirCache) -> None:
        """Replace the ``dircache`` of the wrapped ``S3FileSystem``.

        Args:
            value: The new ``dircache``.
        """
        sync_fs = getattr(self, "_sync_fs", None)
        if sync_fs is None:
            # fsspec's __init__ assigns a dircache before the wrapped
            # S3FileSystem, which creates the one that both use, exists.
            return
        sync_fs.dircache = value

    @property
    def default_block_size(self) -> int:
        """The default block size of the files of the wrapped ``S3FileSystem``."""
        return self._sync_fs.default_block_size

    @property
    def default_cache_type(self) -> str:
        """The default cache type of the files of the wrapped ``S3FileSystem``."""
        return self._sync_fs.default_cache_type

    @property
    def max_workers(self) -> int:
        """The ``max_workers`` of the wrapped ``S3FileSystem``.

        The size of its request pool and of the thread pool of this
        filesystem, and the default number of parallel requests of the files
        and copies.
        """
        return self._sync_fs.max_workers

    @property
    def s3_additional_kwargs(self) -> dict[str, Any]:
        """The ``s3_additional_kwargs`` of the wrapped ``S3FileSystem``, the same dictionary."""
        return self._sync_fs.s3_additional_kwargs

    @property
    def allow_bucket_creation(self) -> bool:
        """Whether ``mkdir()`` and ``makedirs()`` may create a bucket."""
        return self._sync_fs.allow_bucket_creation

    @property
    def allow_bucket_deletion(self) -> bool:
        """Whether ``rmdir()`` may delete a bucket."""
        return self._sync_fs.allow_bucket_deletion

    @property
    def version_aware(self) -> bool:
        """Whether reads pin the version observed at open time and ``ls()`` may list versions."""
        return self._sync_fs.version_aware

    @property
    def request_kwargs(self) -> dict[str, Any]:
        """A copy of the ``request_kwargs`` of the wrapped ``S3FileSystem``."""
        return self._sync_fs.request_kwargs

    def close(self) -> None:
        """Release the threads of the filesystem, which stays usable, once they are idle.

        Releases the threads of the blocking calls and those of the request
        pool of the internal ``S3FileSystem`` (see
        :meth:`S3FileSystem.close() <pyathena.filesystem.s3.S3FileSystem.close>`
        and :meth:`S3ThreadPool.release()
        <pyathena.filesystem.s3_executor.S3ThreadPool.release>`). The calls in
        progress, including the requests of open files, run to their end.
        """
        self._thread_pool.release()
        self._sync_fs.close()

    def __enter__(self) -> AioS3FileSystem:
        """Return the filesystem, whose threads the end of the block releases."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Release the threads with :meth:`close`."""
        self.close()

    async def __aenter__(self) -> AioS3FileSystem:
        """Return the filesystem, whose threads the end of the block releases."""
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Release the threads with :meth:`close`."""
        self.close()

    async def _info(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Object:
        return await self._thread_pool.run(self._sync_fs.info, path, **kwargs)

    async def _ls(
        self, path: str | os.PathLike[str], detail: bool = False, **kwargs
    ) -> list[S3Object] | list[str]:
        return await self._thread_pool.run(self._sync_fs.ls, path, detail=detail, **kwargs)

    async def _cat_file(
        self,
        path: str | os.PathLike[str] | S3Path,
        start: int | None = None,
        end: int | None = None,
        **kwargs,
    ) -> bytes:
        _S3BatchTasks.track()
        return await self._thread_pool.run(
            self._sync_fs.cat_file, path, start=start, end=end, **kwargs
        )

    async def _exists(self, path: str | os.PathLike[str], **kwargs) -> bool:
        return await self._thread_pool.run(self._sync_fs.exists, path, **kwargs)

    async def _rm_file(self, path: str | os.PathLike[str], **kwargs) -> None:
        await self._thread_pool.run(self._sync_fs.rm_file, path, **kwargs)

    async def _pipe_file(
        self,
        path: str | os.PathLike[str],
        value: bytes | bytearray | memoryview,
        mode: str = "overwrite",
        **kwargs,
    ) -> None:
        _S3BatchTasks.track()
        if self._intrans:
            # The transaction belongs to this filesystem, not to the internal
            # S3FileSystem, so write through open() to defer the commit to it.
            await self._write_in_transaction(
                functools.partial(self._sync_fs._pipe_file_with_opener, path, value, mode, **kwargs)
            )
            return
        await self._thread_pool.run(self._sync_fs.pipe_file, path, value, mode=mode, **kwargs)

    async def _write_in_transaction(self, write: Callable[[Callable[..., S3File]], None]) -> None:
        """Run a write of a file of this filesystem's transaction in a thread of the filesystem.

        A cancellation keeps the file out of the transaction, which would
        otherwise commit it, and discards it: a write whose last part was
        running when it was cancelled has nothing left that its stop would
        skip. A write that the cancellation stops discards its file before
        it ends, which the cancellation waits for; the file of a write that
        ended before is discarded in a thread of the filesystem without
        being waited for. See :class:`_S3TransactionWrite`.

        Args:
            write: The write, which opens its file with the callable that it
                receives, which takes the arguments of ``open()``.
        """
        transaction_write = _S3TransactionWrite(self, write)
        try:
            await self._thread_pool.run(transaction_write.run)
        except asyncio.CancelledError:
            if transaction_write.cancel():
                self._thread_pool.submit(transaction_write.discard)
            raise

    async def _put_file(
        self,
        lpath: str | os.PathLike[str],
        rpath: str | os.PathLike[str] | S3Path,
        callback=_DEFAULT_CALLBACK,
        mode: str = "overwrite",
        **kwargs,
    ) -> None:
        _S3BatchTasks.track()
        if self._intrans:
            # See _pipe_file.
            await self._write_in_transaction(
                functools.partial(
                    self._sync_fs._put_file_with_opener, lpath, rpath, callback, mode, **kwargs
                )
            )
            return
        await self._thread_pool.run(
            self._sync_fs.put_file, lpath, rpath, callback=callback, mode=mode, **kwargs
        )

    async def _get_file(
        self,
        rpath: str | os.PathLike[str] | S3Path,
        lpath: str | os.PathLike[str] | IO[bytes] | None,
        callback=_DEFAULT_CALLBACK,
        **kwargs,
    ) -> None:
        """Download an S3 file to a local path or a file-like object.

        See :meth:`S3FileSystem.get_file`, which runs in the threads of the
        filesystem.

        Args:
            rpath: S3 source path, or an ``S3Path``.
            lpath: Local destination path, or a file-like object to write to;
                ignored, and may be None, with ``outfile``.
            callback: Progress callback.
            **kwargs: Passed to :meth:`S3FileSystem.get_file`, such as
                ``outfile``.
        """
        _S3BatchTasks.track()
        await self._thread_pool.run(
            self._sync_fs.get_file, rpath, lpath, callback=callback, **kwargs
        )

    async def _mkdir(
        self, path: str | os.PathLike[str], create_parents: bool = True, **kwargs
    ) -> None:
        await self._thread_pool.run(
            self._sync_fs.mkdir, path, create_parents=create_parents, **kwargs
        )

    async def _makedirs(self, path: str | os.PathLike[str], exist_ok: bool = False) -> None:
        await self._thread_pool.run(self._sync_fs.makedirs, path, exist_ok=exist_ok)

    async def _rm(
        self,
        path: str
        | os.PathLike[str]
        | list[str | os.PathLike[str]]
        | tuple[str | os.PathLike[str], ...],
        recursive: bool = False,
        batch_size: int | None = None,
        maxdepth: int | None = None,
        **kwargs,
    ) -> None:
        """Delete objects with DeleteObjects requests.

        See :meth:`S3FileSystem.rm`. The DeleteObjects requests run in
        parallel, at most ``batch_size`` at once, in the request pool of the
        internal ``S3FileSystem``. A cancellation cancels the requests that
        have not started and waits for the others.

        Args:
            path: S3 path (s3://bucket/key), or list or tuple of paths to
                delete.
            recursive: Whether to delete all objects below the paths.
            batch_size: Number of DeleteObjects requests to send at the same
                time. None takes the ``batch_size`` of the internal
                ``S3FileSystem``, which only fsspec's configuration for the
                protocol sets; None or -1 there is ``max_workers``. The
                ``batch_size`` argument of this filesystem, that of fsspec's
                other batch coroutines, does not apply. ``max_workers`` is a
                deprecated alias.
            maxdepth: Maximum depth to expand when ``recursive`` is True.
            **kwargs: Additional parameters passed to the DeleteObjects API.
                ``Quiet`` (default True) sets the quiet mode of the requests.

        Raises:
            ValueError: If a path is a bucket, or ``batch_size`` is neither
                positive, -1, nor None.
            TypeError: If both ``batch_size`` and ``max_workers`` are given.
            OSError: If S3 could not delete some of the objects.
        """
        path = self._sync_fs._stringify_paths(path)
        max_workers = self._sync_fs._delete_batch_limit(batch_size, kwargs)
        paths = await self._thread_pool.run(
            self._sync_fs._delete_paths, path, recursive=recursive, maxdepth=maxdepth
        )
        await self._delete_objects(paths, max_workers=max_workers, **kwargs)

    async def _delete_objects(
        self, paths: list[str | S3Path], max_workers: int | None = None, **kwargs
    ) -> None:
        """Delete objects with parallel DeleteObjects requests.

        See :meth:`S3FileSystem._delete_objects`.

        Args:
            paths: Paths of the objects to delete. Bucket paths are skipped.
            max_workers: Maximum number of parallel requests. Defaults to the
                ``max_workers`` of the internal ``S3FileSystem``.
            **kwargs: Additional parameters passed to the DeleteObjects API.
                ``Quiet`` (default True) sets the quiet mode of the requests.

        Raises:
            TypeError: If kwargs has ``Bucket`` or ``Delete``.
            OSError: If S3 could not delete some of the objects.
        """
        batches, params = self._sync_fs._delete_batches(paths, **kwargs)
        if not batches:
            return
        # At most max_workers requests at once, as S3FileSystem.rm() sends,
        # so that a large deletion does not queue ahead of the requests of
        # the files that share the request pool.
        results = await self._map_async(
            functools.partial(self._sync_fs._delete_batch, **params),
            batches,
            max_workers=max_workers,
            stop_on_failure=False,
        )
        S3DeleteResult.raise_for_outcomes(results.outcomes)

    async def _map_async(
        self,
        fn: Callable[[ItemT], T],
        items: Iterable[ItemT],
        max_workers: int | None = None,
        **kwargs: Any,
    ) -> S3MapResult[T]:
        """Run the parallel requests of an operation in a scope of their own.

        As :meth:`S3FileSystem._map`, with
        :meth:`S3Executor.map_async() <pyathena.filesystem.s3_executor.S3Executor.map_async>`.

        Args:
            fn: The request to run for each item.
            items: The items.
            max_workers: Maximum number of parallel requests. Defaults to the
                ``max_workers`` of the internal ``S3FileSystem``.
            **kwargs: The options of ``S3Executor.map_async()``.

        Returns:
            The outcomes of the requests.
        """
        executor = self._sync_fs._create_executor(
            max_workers=max_workers or self._sync_fs.max_workers
        )
        try:
            return await executor.map_async(fn, items, **kwargs)
        finally:
            executor.shutdown(wait=False)

    async def _mv(
        self, path1, path2, recursive=False, maxdepth=None, batch_size=None, **kwargs
    ) -> None:
        """Move files from one S3 location to another.

        See :meth:`S3FileSystem.mv`. The copies run as in :meth:`_copy`,
        ``batch_size`` of them at once as tasks, which a cancellation cancels
        and waits for, and the deletions in the request pool. Each multipart
        copy gets its share of ``max_workers`` (see :meth:`_transfer_kwargs`).

        Args:
            path1: Source S3 path, glob pattern, or list of paths.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to move the directories with their contents.
            maxdepth: Maximum depth of a recursive move.
            batch_size: Number of copies to run at the same time.
            **kwargs: Additional S3 copy parameters, as for ``_cp_file()``.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, including one left in place,
                which is checked before anything is copied. A source without
                an object at its key, such as a directory, writes no
                destination and does not conflict.
            FileNotFoundError: If a source does not exist, once the other
                copies have ended; nothing is deleted.
            OSError: If bucket versioning cannot be read.
        """
        path1, path2 = self._sync_fs._stringify_paths(path1), self._sync_fs._stringify_paths(path2)
        if path1 == path2:
            return
        source_params = self.core.copy_source_params(kwargs)
        pairs = await self._thread_pool.run(
            self._sync_fs._move_pairs,
            path1,
            path2,
            recursive=recursive,
            maxdepth=maxdepth,
            source_params=source_params,
        )
        # As fsspec's _copy() resolves the batch size.
        batch_size = batch_size or self.batch_size
        batch_size, copy_kwargs = self._transfer_kwargs(
            len(pairs), batch_size, kwargs, nofiles=True
        )

        async def copy_pair(pair: tuple[str | S3Path, str | S3Path]) -> bool:
            """Copy a pair of the move as a task of the batch.

            Args:
                pair: The source and its destination.

            Returns:
                Whether the source was copied, as ``_copy_file()`` returns it.
            """
            _S3BatchTasks.track()
            return await self._copy_file(*pair, **copy_kwargs)

        # Every copy finishes before a failure is raised, as in fsspec's
        # _copy(), and nothing is deleted after a failure.
        results = await _S3BatchTasks().run(
            _run_coros_in_chunks(
                [copy_pair(pair) for pair in pairs],
                batch_size=batch_size,
                return_exceptions=True,
                nofiles=True,
            )
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result
        await self._delete_objects(
            [p1 for (p1, _), copied in zip(pairs, results, strict=True) if copied],
            **self.core.operation_params("delete_objects", source_params),
        )

    def mv(self, path1, path2, recursive=False, maxdepth=None, batch_size=None, **kwargs) -> None:
        """Move files from one S3 location to another.

        Runs :meth:`_mv`; fsspec does not provide the synchronous wrapper of
        ``_mv``.

        Args:
            path1: Source S3 path, glob pattern, or list of paths.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to move the directories with their contents.
            maxdepth: Maximum depth of a recursive move.
            batch_size: Number of copies to run at the same time.
            **kwargs: Additional S3 copy parameters.

        Raises:
            ValueError: If the move has conflicting paths.
            OSError: If bucket versioning cannot be read.
        """
        sync(
            self.loop,
            self._mv,
            path1,
            path2,
            recursive=recursive,
            maxdepth=maxdepth,
            batch_size=batch_size,
            **kwargs,
        )

    async def _copy(
        self,
        path1,
        path2,
        recursive=False,
        on_error=None,
        maxdepth=None,
        batch_size=None,
        **kwargs,
    ) -> None:
        """Copy files within S3.

        See :meth:`S3FileSystem.copy`. The paths are paired and checked as
        there before anything is copied, and the copies run as in fsspec's
        ``_copy()``, ``batch_size`` of them at once as tasks. A cancellation
        cancels the copies and waits for them; a copy that is already being
        cancelled, such as by the shutdown of the event loop, is not
        cancelled again. Each multipart copy gets its share of
        ``max_workers`` (see :meth:`_transfer_kwargs`).

        Args:
            path1: Source S3 path, glob pattern, or list of them.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to copy the directories with their contents.
            on_error: ``"raise"`` or ``"ignore"`` for a missing source.
            maxdepth: Maximum depth of a recursive copy.
            batch_size: Number of copies to run at the same time.
            **kwargs: Additional S3 copy parameters passed to ``_cp_file()``.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, except for a directory with no
                object at its key, which is not copied.
            OSError: If bucket versioning cannot be read for the checks.
        """
        path1, path2 = self._sync_fs._stringify_paths(path1), self._sync_fs._stringify_paths(path2)
        if on_error is None:
            on_error = "ignore" if recursive else "raise"
        pairs = await self._thread_pool.run(
            self._sync_fs._checked_copy_pairs,
            path1,
            path2,
            recursive=recursive,
            maxdepth=maxdepth,
            source_params=self.core.copy_source_params(kwargs),
        )
        if not pairs:
            return
        # As fsspec's _copy() resolves the batch size.
        batch_size = batch_size or self.batch_size
        batch_size, copy_kwargs = self._transfer_kwargs(
            len(pairs), batch_size, kwargs, nofiles=True
        )
        await _S3BatchTasks().run(
            super()._copy(
                [p1 for p1, _ in pairs],
                [p2 for _, p2 in pairs],
                on_error=on_error,
                batch_size=batch_size,
                **copy_kwargs,
            )
        )

    async def _get(
        self, rpath, lpath, recursive=False, callback=_DEFAULT_CALLBACK, maxdepth=None, **kwargs
    ) -> list[Any] | None:
        """Copy files from S3 to the local filesystem.

        See :meth:`S3FileSystem.get`. The paths are paired and checked as
        there before anything is downloaded, and the downloads run as in
        fsspec's ``_get()``; a cancellation cancels them and waits for them,
        as in :meth:`_copy`. As in :meth:`S3FileSystem.get`, each download
        gets ``max(1, max_workers // n)`` parallel range reads, or the
        caller's smaller ``max_workers``, where ``n`` is the number of paired
        sources, directories included, or the batch size when it is smaller
        (see :meth:`_transfer_kwargs`). With ``outfile``, the files are written to it one after
        another, in order, and ``n`` is 1.
        A source that the check finds to name a directory, such as a listed
        folder marker, or to be one creates its local directory without a
        call of ``_get_file()``, as in :meth:`S3FileSystem.get`.

        Args:
            rpath: Source S3 path, glob pattern, or list of them.
            lpath: Local destination path, or sequence of paths or file-like
                objects, as in :meth:`S3FileSystem.get`.
            recursive: Whether to copy the directories with their contents.
            callback: Progress callback.
            maxdepth: Maximum depth of a recursive copy.
            **kwargs: Additional parameters passed to ``_get_file()`` and to
                the expansion of the sources, such as ``prefix``, as in
                :meth:`S3FileSystem.get`, and ``batch_size``, the number of
                downloads that fsspec runs at once.

        Returns:
            The results of the downloads in the order of the pairs, as in
            fsspec: those of the ``_get_file()`` calls as the callback's
            ``branch_coro()`` returns them. None, without a use of the
            callback, when ``rpath`` is one path, a string or an object
            that fsspec's ``stringify_path`` converts to one, such as an
            ``os.PathLike`` object, copied without ``recursive``, or with
            ``maxdepth``, and names only directories; fsspec returns None
            there only for a string.

        Raises:
            ValueError: If a destination named after a source lies outside
                ``lpath``, two downloads write the same local file, or a
                download writes a file at a local path that another
                destination lies below.
        """
        rpath = self._sync_fs._stringify_paths(rpath)
        # A source converted to a string, such as a path-like one, is paired
        # as its string, as in the other methods, so it returns what its
        # string returns.
        source_is_str = isinstance(rpath, str)
        # The lookups of the check run at most as many at once as the
        # downloads of a positive batch size, fsspec's default one included,
        # and as the thread pool, which runs the downloads. The batch size is
        # checked with the downloads.
        batch_size = kwargs.get("batch_size", self.batch_size)
        if batch_size is None:
            batch_size = _get_batch_size(nofiles=False)
        limit = self._sync_fs.max_workers
        if isinstance(batch_size, int) and batch_size > 0:
            limit = min(limit, batch_size)
        pairs, directories = await self._thread_pool.run(
            self._sync_fs._checked_get_pairs,
            rpath,
            lpath,
            kwargs,
            limit,
            recursive=recursive,
            maxdepth=maxdepth,
            **kwargs,
        )
        if not pairs and source_is_str and (not recursive or maxdepth is not None):
            # As fsspec's _get() returns when it leaves out every source, all
            # of them directories.
            return None
        if kwargs.get("outfile") is not None:
            # _get_file() writes to the outfile instead of the local paths,
            # so the files are downloaded one after another, in order.
            kwargs = {**kwargs, "batch_size": 1}
        else:
            # As fsspec's _get() for lists of paths, before any download;
            # the local paths are absolute. _get_file() writes into a
            # file-like destination instead, as into an outfile, so no
            # directory is created for them.
            for _, lp in pairs:
                if not isfilelike(lp):
                    os.makedirs(os.path.dirname(cast(str, lp)), exist_ok=True)

        async def get_file(rp: str | S3Path, lp: Any, **file_kwargs: Any) -> Any:
            """Download a pair, or create the directory that the check found.

            Args:
                rp: The S3 source.
                lp: The local destination.
                **file_kwargs: Passed to :meth:`_get_file`.

            Returns:
                The result of :meth:`_get_file`, or None for a directory, as
                :meth:`_get_file` returns for it.
            """
            # A file-like or ignored destination may not be hashable.
            if directories and not isfilelike(lp) and (rp, lp) in directories:
                # In the thread pool and as a task of the batch, as
                # _get_file() creates it, without looking it up again.
                _S3BatchTasks.track()
                await self._thread_pool.run(os.makedirs, lp, exist_ok=True)
                return None
            return await self._get_file(rp, lp, **file_kwargs)

        return await _S3BatchTasks().run(self._transfer_pairs(get_file, pairs, callback, **kwargs))

    async def _put(
        self,
        lpath,
        rpath,
        recursive=False,
        callback=_DEFAULT_CALLBACK,
        batch_size=None,
        maxdepth=None,
        **kwargs,
    ) -> list[Any] | None:
        """Copy files from the local filesystem to S3.

        See :meth:`S3FileSystem.put`. The paths are paired and checked as
        there before anything is uploaded, and the uploads run as in fsspec's
        ``_put()``; a cancellation cancels them and waits for them, as in
        :meth:`_copy`. Unlike fsspec's ``_put()``, which creates a directory
        for each local directory, it makes no other request: S3 has no
        directories, and creating one checks or creates the bucket. As in
        :meth:`S3FileSystem.put`, each upload sends ``max(1, max_workers //
        n)`` parts at once, or the caller's smaller ``max_workers``, where
        ``n`` is the number of local files, or the batch size when it is
        smaller (see :meth:`_transfer_kwargs`).

        Args:
            lpath: Local source path, glob pattern, or list of them, as
                strings or ``os.PathLike`` objects.
            rpath: S3 destination path, or list of paths when ``lpath`` is a
                list, as strings or ``os.PathLike`` objects.
            recursive: Whether to copy the directories with their contents.
            callback: Progress callback.
            batch_size: Number of uploads to run at the same time.
            maxdepth: Maximum depth of a recursive copy.
            **kwargs: Additional parameters passed to ``_put_file()``.

        Returns:
            The results of the uploads in the order of the local files, as in
            fsspec: those of the ``_put_file()`` calls as the callback's
            ``branch_coro()`` returns them. None, without a use of the
            callback, when ``lpath`` is one path, a string or an object
            that fsspec's ``stringify_path`` converts to one, such as an
            ``os.PathLike`` object, copied without ``recursive``, or with
            ``maxdepth``, and names only directories; fsspec returns None
            there only for a string.

        Raises:
            ValueError: If two files have the same destination, or the
                destination of a local file is not an S3 path or names a
                version, also when ``rpath`` names one and the file is named
                below it, as in :meth:`S3FileSystem.put`. A destination
                without a key, to which ``_put_file()`` writes nothing, is not
                checked.
        """
        lpath, rpath = self._sync_fs._stringify_paths(lpath), self._sync_fs._stringify_paths(rpath)
        # As in _get(), a converted source returns what its string returns.
        source_is_str = isinstance(lpath, str)
        # The local directories, which upload nothing, are left out in the
        # thread, as fsspec's _put() leaves them out.
        pairs, files = await self._thread_pool.run(
            self._sync_fs._put_pairs, lpath, rpath, recursive=recursive, maxdepth=maxdepth, **kwargs
        )
        if not pairs and source_is_str and (not recursive or maxdepth is not None):
            # As fsspec's _put() returns when it leaves out every source, all
            # of them directories.
            return None
        return await _S3BatchTasks().run(
            # As fsspec's _put() resolves the batch size.
            self._transfer_pairs(
                self._put_file, files, callback, batch_size=batch_size or self.batch_size, **kwargs
            )
        )

    def _transfer_kwargs(
        self,
        count: int,
        batch_size: int | None,
        kwargs: dict[str, Any],
        nofiles: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        """Return the batch size of a batch and the arguments of its per-object calls.

        As in the batch operations of ``S3FileSystem``, each call gets
        ``max(1, max_workers // n)`` parallel requests, or the caller's
        smaller ``max_workers`` (see :meth:`S3FileSystem._batch_kwargs`).
        ``n`` is the number of calls that fsspec's ``_run_coros_in_chunks()``
        runs at once: the number of calls, or the batch size when it is
        positive and smaller, fsspec's default batch size when it is None;
        -1 runs every call at once.

        Args:
            count: The number of calls.
            batch_size: The batch size that the operation passes to
                ``_run_coros_in_chunks()``.
            kwargs: The arguments that the caller gave the operation.
            nofiles: The ``nofiles`` argument of ``_run_coros_in_chunks()``,
                which selects its default batch size.

        Returns:
            The batch size, resolved once, which the operation passes to
            ``_run_coros_in_chunks()`` instead of the given one, and the
            arguments of each call.

        Raises:
            ValueError: If the batch size is neither positive, -1, nor None,
                which ``_run_coros_in_chunks()`` rejects, before any call is
                created.
        """
        if batch_size is None:
            batch_size = _get_batch_size(nofiles=nofiles)
        if batch_size == -1:
            concurrency = count
        elif batch_size > 0:
            concurrency = min(count, batch_size)
        else:
            raise ValueError("batch_size must be positive, -1, or None.")
        return batch_size, self._sync_fs._batch_kwargs(concurrency, kwargs)

    async def _transfer_pairs(
        self,
        transfer: Callable[..., Awaitable[Any]],
        pairs: list[tuple[Any, Any]],
        callback: Any,
        **kwargs,
    ) -> list[Any]:
        """Run the transfers of lists of paths as fsspec's ``_get()`` and ``_put()`` do.

        Each transfer receives its paths as they are, so that a listed key or
        a destination named after a local file is transferred by its bucket
        and key, and runs through the callback's ``branch_coro()``, as in
        fsspec, with the paths as the names of its branch, an ``S3Path`` as
        its string. Each transfer gets its share of ``max_workers`` (see
        :meth:`_transfer_kwargs`).

        Args:
            transfer: ``_get_file()`` or ``_put_file()``.
            pairs: The sources and destinations.
            callback: Progress callback.
            **kwargs: Passed to the transfers, and ``batch_size``, the
                number of transfers to run at once.

        Returns:
            The results of the transfers, as fsspec's ``_get()`` and ``_put()``
            return them.
        """
        # As fsspec's _get() resolves the batch size.
        batch_size = kwargs.pop("batch_size", self.batch_size)
        batch_size, kwargs = self._transfer_kwargs(len(pairs), batch_size, kwargs)
        callback.set_size(len(pairs))

        def run(path1: Any, path2: Any) -> Awaitable[Any]:
            """Return the transfer of a pair, run through the callback's ``branch_coro()``.

            The callback wraps the transfer when the coroutine is created,
            before any transfer is scheduled, as in fsspec. The task of the
            transfer joins the batch before the wrapper runs, so that a
            cancellation of the batch also stops a transfer whose wrapper is
            still waiting to start it.

            Args:
                path1: The source.
                path2: The destination.

            Returns:
                The coroutine of the transfer.
            """

            async def transfer_pair(label1: Any, label2: Any, **transfer_kwargs: Any) -> Any:
                """Transfer the pair, whose branch the labels name.

                Args:
                    label1: The name of the source in the branch.
                    label2: The name of the destination in the branch.
                    **transfer_kwargs: The arguments of the transfer, with the
                        branch of the callback.

                Returns:
                    The result of the transfer.
                """
                return await transfer(path1, path2, **transfer_kwargs)

            branched = callback.branch_coro(transfer_pair)

            async def tracked() -> Any:
                """Run the wrapped transfer as a task of the batch.

                Returns:
                    The result of the transfer.
                """
                _S3BatchTasks.track()
                return await branched(
                    str(path1) if isinstance(path1, S3Path) else path1,
                    str(path2) if isinstance(path2, S3Path) else path2,
                    **kwargs,
                )

            return tracked()

        return cast(
            list[Any],
            await _run_coros_in_chunks(
                [run(p1, p2) for p1, p2 in pairs], batch_size=batch_size, callback=callback
            ),
        )

    async def _pipe(self, path, value=None, batch_size=None, **kwargs) -> list[Any]:
        """Write bytes into one or more paths.

        See :meth:`S3FileSystem.pipe`. The paths of a dictionary are checked
        as there before anything is written, and the writes run as in
        fsspec's ``_pipe()``; a cancellation cancels them and waits for them,
        as in :meth:`_copy`. Each multipart write gets its share of
        ``max_workers`` (see :meth:`_transfer_kwargs`).

        Args:
            path: S3 path, or a dictionary of paths and their bytes.
            value: The bytes to write when ``path`` is a path.
            batch_size: Number of writes to run at the same time.
            **kwargs: Additional parameters passed to ``_pipe_file()``.

        Returns:
            The return values of the ``_pipe_file()`` calls, as in fsspec.

        Raises:
            ValueError: If two paths of a dictionary name the same object.
        """
        if not isinstance(path, str) and callable(getattr(path, "items", None)):
            # Any other object with items(), such as a mapping, whose items
            # fsspec writes.
            path = dict(self._sync_fs._pipe_items(path))
            count = len(path)
        else:
            path = stringify_path(path)
            count = 1
        # As fsspec's _pipe() resolves the batch size.
        batch_size = batch_size or self.batch_size
        batch_size, pipe_kwargs = self._transfer_kwargs(count, batch_size, kwargs, nofiles=True)
        return await _S3BatchTasks().run(
            super()._pipe(path, value, batch_size=batch_size, **pipe_kwargs)
        )

    async def _cat(self, path, recursive=False, on_error="raise", batch_size=None, **kwargs):
        """Read the contents of one or more paths.

        See :meth:`S3FileSystem.cat`. The reads run as in fsspec's
        ``_cat()``, and a cancellation cancels them and waits for them, as
        in :meth:`_copy`.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to read the files below the directories.
            on_error: ``"raise"``, ``"omit"``, or ``"return"``.
            batch_size: Number of reads to run at the same time.
            **kwargs: Additional parameters passed to the expansion of the
                paths, such as ``prefix``, and to ``_cat_file()``, except
                those of the expansion, as in :meth:`S3FileSystem.cat`.

        Returns:
            The bytes of a single path, or a dictionary of the paths and
            their bytes, which holds the error of a failed read with
            ``on_error="return"`` and leaves out its path with ``"omit"``.
            As in fsspec, the error of the read of a single path is returned
            unless ``on_error`` is ``"raise"``.
        """
        return await _S3BatchTasks().run(
            self._cat_paths(
                path, recursive=recursive, on_error=on_error, batch_size=batch_size, **kwargs
            )
        )

    async def _cat_paths(
        self, path, recursive=False, on_error="raise", batch_size=None, **kwargs
    ) -> Any:
        """Read the contents of one or more paths as fsspec's ``_cat()`` does.

        Unlike fsspec, each path that a listing returns is read by its
        bucket and key (see :meth:`S3FileSystem._expand_paths`), never by
        parsing its name, and the keyword arguments of the expansion, such as
        ``prefix``, select the paths, as in :meth:`S3FileSystem.cat`.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to read the files below the directories.
            on_error: ``"raise"``, ``"omit"``, or ``"return"``.
            batch_size: Number of reads to run at the same time.
            **kwargs: Additional parameters passed to the expansion and the
                reads, as in :meth:`_cat`.

        Returns:
            The bytes of a single path, or a dictionary of the paths and
            their bytes, which holds the error of a failed read with
            ``on_error="return"`` and leaves out its path with ``"omit"``.
            As in fsspec, the error of the read of a single path is returned
            unless ``on_error`` is ``"raise"``.
        """
        targets = self._sync_fs._first_targets(
            await self._thread_pool.run(
                self._sync_fs._expand_paths, path, recursive=recursive, **kwargs
            )
        )
        kwargs = self._sync_fs._get_read_kwargs(kwargs)
        paths = list(targets)
        out = await _run_coros_in_chunks(
            [self._cat_file(target, **kwargs) for target in targets.values()],
            batch_size=batch_size or self.batch_size,
            nofiles=True,
            return_exceptions=True,
        )
        if on_error == "raise":
            error = next(filter(is_exception, out), None)
            if error is not None:
                raise error
        if len(paths) > 1 or isinstance(path, list) or paths[0] != self._strip_protocol(path):
            return {
                k: v
                for k, v in zip(paths, out, strict=True)
                if on_error != "omit" or not is_exception(v)
            }
        return out[0]

    async def _du(self, path, total=True, maxdepth=None, **kwargs):
        """Return the sizes of the objects below a path, as fsspec's ``_du()`` does.

        Unlike fsspec, which looks up each path that ``find()`` returns, the
        sizes are those of the entries that ``find()`` lists in a thread of
        the filesystem, named as in :meth:`S3FileSystem.du`, with no further
        request.

        Args:
            path: The path to search under.
            total: Whether to return the sum of the sizes instead of the
                sizes by name.
            maxdepth: Maximum number of levels to descend, at least 1 (None
                for unlimited).
            **kwargs: Additional arguments passed to ``find()``.

        Returns:
            The total size, or the sizes by name.
        """
        found = await self._thread_pool.run(self._sync_fs._find, path, maxdepth=maxdepth, **kwargs)
        sizes: dict[str, int] = {}
        for entry in found:
            name = entry.to_path().name
            sizes[name] = sizes.get(name, 0) + entry["size"]
        return sum(sizes.values()) if total else sizes

    async def _cat_ranges(
        self,
        paths,
        starts,
        ends,
        max_gap=None,
        batch_size=None,
        on_error="return",
        **kwargs,
    ):
        """Read byte ranges of one or more paths.

        See :meth:`S3FileSystem.cat_ranges`. The reads run as in fsspec's
        ``_cat_ranges()``, and a cancellation cancels them and waits for
        them, as in :meth:`_copy`.

        Args:
            paths: List of S3 paths.
            starts: Start offset of each range, or one for all of them.
            ends: End offset of each range, or one for all of them.
            max_gap: Not supported; must be None.
            batch_size: Number of reads to run at the same time.
            on_error: ``"return"`` to return the error of a read in place of
                its bytes; otherwise the first error is raised.
            **kwargs: Additional parameters passed to ``_cat_file()``.

        Returns:
            The bytes or the error of each range, in order.
        """
        return await _S3BatchTasks().run(
            super()._cat_ranges(
                paths,
                starts,
                ends,
                max_gap=max_gap,
                batch_size=batch_size,
                on_error=on_error,
                **kwargs,
            )
        )

    async def _cp_file(
        self,
        path1: str | os.PathLike[str] | S3Path,
        path2: str | os.PathLike[str] | S3Path,
        recursive=False,
        maxdepth=None,
        on_error=None,
        **kwargs,
    ) -> None:
        """Copy an S3 object, using async parallel multipart upload for large files.

        A directory ``path1``, which recursive ``copy()`` passes along with
        the files under it, is skipped.

        Args:
            path1: Source S3 path (s3://bucket/key), or an ``S3Path``, as
                for :meth:`S3FileSystem.cp_file`.
            path2: Destination S3 path (s3://bucket/key), or an ``S3Path``.
            recursive: Unused parameter for fsspec compatibility.
            maxdepth: Unused parameter for fsspec compatibility.
            on_error: Unused parameter for fsspec compatibility.
            **kwargs: Additional S3 copy parameters, as for
                :meth:`S3FileSystem.cp_file`.

        Raises:
            ValueError: If trying to copy to a versioned file or copy buckets.
        """
        _S3BatchTasks.track()
        await self._copy_file(
            path1 if isinstance(path1, S3Path) else stringify_path(path1),
            path2 if isinstance(path2, S3Path) else stringify_path(path2),
            **kwargs,
        )

    async def _copy_file(self, path1: str | S3Path, path2: str | S3Path, **kwargs) -> bool:
        """Copy an S3 object as :meth:`_cp_file` does.

        Args:
            path1: Source S3 path (s3://bucket/key), or an ``S3Path``.
            path2: Destination S3 path (s3://bucket/key), or an ``S3Path``.
            **kwargs: Additional S3 copy parameters, as for :meth:`_cp_file`.

        Returns:
            False if ``path1`` is a directory, which is skipped; True if the
            object was copied.

        Raises:
            ValueError: If trying to copy to a versioned file or copy buckets.
        """
        # Parameters of the multipart copy, not of the S3 requests.
        block_size = kwargs.pop("block_size", None)
        max_workers = kwargs.pop("max_workers", None)
        source = S3Path.of(path1)
        destination = S3Path.of(path2)
        if destination.version_id:
            raise ValueError("Cannot copy to a versioned file.")
        if not source.key or not destination.key:
            raise ValueError("Cannot copy buckets.")

        # See S3FileSystem._copy_file.
        source_kwargs = self.core.copy_source_params(kwargs)
        info1 = await self._thread_pool.run(self._sync_fs._info_entry, source, **source_kwargs)
        if info1.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
            # Recursive copy() passes the directories too; see
            # S3FileSystem.cp_file.
            return False
        size1 = info1.get("size", 0)
        try:
            # See S3FileSystem._copy_file.
            with self._evicting_stale(source, other_bucket=destination.bucket):
                if size1 <= self.core.MULTIPART_UPLOAD_MAX_PART_SIZE:
                    try:
                        await self._thread_pool.run(
                            self.core.copy_object, source, destination, **kwargs
                        )
                        return True
                    except OSError as e:
                        if not await self._thread_pool.run(
                            self._sync_fs._copy_source_outgrown, e, source, source_kwargs
                        ):
                            raise
                await self._copy_object_with_multipart_upload(
                    source,
                    destination,
                    max_workers=max_workers,
                    block_size=block_size,
                    **kwargs,
                )
        finally:
            # See S3FileSystem._copy_file.
            self._sync_fs._invalidate(destination)
        return True

    async def _copy_object_with_multipart_upload(
        self,
        source: S3Path,
        destination: S3Path,
        max_workers: int | None = None,
        block_size: int | None = None,
        **kwargs,
    ) -> None:
        """Copy an object with a multipart upload of its byte ranges.

        See :meth:`S3FileSystem._copy_object_with_multipart_upload`. The part
        copies run in the request pool of the internal ``S3FileSystem``, which
        bounds the requests of all its copies and files together, with at most
        ``max_workers`` of them in flight; each one is sent once an earlier
        one has finished, and the upload is completed once all of them have.
        The annotation copies then run in parallel, at most ``max_workers``
        at once, in the same pool, and a failure or a cancellation stops them
        as :meth:`~pyathena.filesystem.s3_executor.S3Executor.map_async` does.
        On a cancellation, the requests that have not started, including the
        completion, are cancelled, the running ones are waited for in a thread
        of the filesystem, the upload is aborted if it was created and has not
        completed, and the cancellation is re-raised. On a failure or
        cancellation, the running part copies make no further attempt. This
        also holds when the shutdown of the event loop, such as at the end of
        ``asyncio.run()``, cancels the copy, also after its cleanup has
        started. A repeated cancellation returns without stopping
        this cleanup. A failed abort is logged with the upload ID.

        Args:
            source: Source S3 path, with the version ID to copy, if any.
            destination: Destination S3 path.
            max_workers: Maximum number of parallel requests.
            block_size: Size in bytes of the copied ranges.
            **kwargs: The CopyObject parameters of the copy; each request
                receives those that it accepts.

        Raises:
            ValueError: If ``block_size`` is out of the part size limits, a
                directive has an invalid value, or HeadObject reports no
                size.
        """
        max_workers = max_workers if max_workers else self._sync_fs.max_workers
        plan = await self._thread_pool.run(
            self.core.plan_multipart_copy, source, destination, block_size, **kwargs
        )
        if plan.fits_single_request:
            # See S3FileSystem._copy_object_with_multipart_upload.
            await self._thread_pool.run(
                self.core.copy_object, plan.source, plan.destination, **kwargs
            )
            return

        # The requests run in the request pool, not as tasks, which the
        # shutdown of the event loop would cancel while the requests keep
        # running. The completion and the abort, which wait for them, run in
        # the threads of the filesystem.
        session = _S3WriteSession(
            self.core,
            plan.destination,
            self._sync_fs._create_executor(max_workers=max_workers),
            block_size=block_size if block_size else self.core.MULTIPART_UPLOAD_MAX_PART_SIZE,
            max_workers=max_workers,
            prepared_params={
                "create_multipart_upload": plan.create_params,
                "upload_part_copy": plan.part_params,
                "complete_multipart_upload": plan.complete_params,
                "abort_multipart_upload": plan.abort_params,
            },
        )
        # Created before it is scheduled, so that an interrupt while it is
        # being scheduled still lets the cleanup cancel it or wait for it.
        completion: Future[S3CompleteMultipartUpload] = Future()

        def _abort() -> None:
            """Abort the upload, if any, once its requests have ended.

            Runs in a thread of the filesystem, so that neither a repeated
            cancellation nor the shutdown of the event loop stops it. See
            :meth:`_S3WriteSession.abort`. A failure is logged instead of
            raised, so that the error that made the copy fail is raised.
            """
            if not completion.cancelled():
                # A completion that has started runs to its end, and the
                # upload is aborted only if it failed.
                wait([completion])
            try:
                session.abort()
            except Exception:
                upload = cast(S3MultipartUpload, session.upload)
                _logger.exception(
                    f"Failed to abort multipart upload {upload.upload_id} "
                    f"to s3://{upload.bucket}/{upload.key}."
                )

        try:
            session.start()
            for part_number, range_ in enumerate(plan.ranges, 1):
                # A cancellation of this task cancels only its wait.
                await asyncio.wrap_future(session.ready())
                session.submit_copy(part_number, plan.source, range_)
            # Here, not in the thread of the completion, so that a failed
            # part stops the others at once.
            await asyncio.wrap_future(session.settled())
            # Reserved before it is queued, so that a cancellation of this
            # task can still cancel a completion that has not started.
            session.begin_complete()
            self._thread_pool.submit_to(completion, session.complete)
            # A cancellation of this task leaves the completion to the
            # cleanup, which waits for a started completion.
            completed = await self._thread_pool.wait_shielded(completion)
        except BaseException:
            # Also on cancellation, as S3FileSystem._copy_object_with_multipart_upload
            # does on an interrupt. A completion that never runs, as it has
            # not started or was never scheduled, gives back its reservation.
            if completion.cancel():
                session.withdraw_complete()
            # Here, so that the creation and the running parts stop even
            # while they hold every thread that the cleanup waits for.
            session.begin_abort()
            # A repeated cancellation of this task returns without stopping
            # the cleanup.
            await self._thread_pool.run_shielded(_abort)
            raise

        # At most max_workers copies at once in the request pool. The
        # destination is committed, so, as in S3FileSystem, an enclosing stop
        # scope does not stop its annotation copies.
        with unstoppable_retries():
            await self._map_async(
                lambda name: self.core.copy_object_annotation(
                    name,
                    plan.source,
                    plan.destination,
                    completed.version_id,
                    completed.etag,
                    **kwargs,
                ),
                plan.annotations,
                max_workers=max_workers,
            )

    async def _find(
        self,
        path: str | os.PathLike[str],
        maxdepth: int | None = None,
        withdirs: bool = False,
        **kwargs,
    ) -> dict[str, S3Object] | list[str]:
        return await self._thread_pool.run(
            self._sync_fs.find, path, maxdepth=maxdepth, withdirs=withdirs, **kwargs
        )

    async def _glob(self, path, maxdepth=None, **kwargs):
        """Find the paths that a glob pattern matches, as fsspec's ``_glob()`` does.

        Args:
            path: The glob pattern, as a string or an ``os.PathLike``.
            maxdepth: Maximum depth of a ``**`` pattern.
            **kwargs: Additional arguments passed to ``_find()``.

        Returns:
            The matching paths, or a dict of their info with ``detail=True``.
        """
        stripped = self._strip_protocol(path)
        if stripped.endswith("/"):
            # As in S3FileSystem.glob(): the slashes that _strip_protocol()
            # keeps end a pattern that matches directories.
            detail = kwargs.pop("detail", False)
            found = await super()._glob(
                stripped.rstrip("/"), maxdepth=maxdepth, detail=True, **kwargs
            )
            return S3FileSystem._glob_directories(found, detail)
        return await super()._glob(stringify_path(path), maxdepth=maxdepth, **kwargs)

    def walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        """Walk the directories below a path, as fsspec's ``walk()`` does.

        Runs the walk of :meth:`S3FileSystem.walk`, which lists a listed
        directory by its key prefix rather than by its name. As fsspec's
        ``walk()`` of an asynchronous filesystem, which runs ``_walk()``, it
        yields a directory whose listing fails with no entries.

        Args:
            path: The path to walk.
            maxdepth: Maximum number of levels to walk, at least 1 (None for
                unlimited).
            topdown: Whether to yield a directory before the directories
                below it.
            on_error: ``"omit"``, ``"raise"``, or a callable that receives the
                error of the listing of the path, as in
                :meth:`S3FileSystem.walk`.
            **kwargs: As in :meth:`S3FileSystem.walk`.

        Yields:
            Tuples of a directory path, its directories, and its files.
        """
        yield from self._sync_fs._walk_tree(
            self._strip_protocol(path), maxdepth, topdown, on_error, True, kwargs
        )

    async def _walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        """Walk the directories below a path, as fsspec's ``_walk()`` does.

        Walks as :meth:`S3FileSystem.walk` does, listing a listed directory
        by its key prefix rather than by its name. Each listing runs in the
        threads of the filesystem and is awaited on its own, and ``on_error``
        runs in the event loop, as in fsspec. As in fsspec's ``_walk()``, a
        directory whose listing fails with ``on_error`` other than
        ``"raise"`` is yielded with no entries.

        Args:
            path: The path to walk.
            maxdepth: Maximum number of levels to walk, at least 1 (None for
                unlimited).
            topdown: Whether to yield a directory before the directories
                below it.
            on_error: ``"omit"``, ``"raise"``, or a callable that receives the
                error of the listing of the path, as in
                :meth:`S3FileSystem.walk`.
            **kwargs: As in :meth:`S3FileSystem.walk`.

        Yields:
            Tuples of a directory path, its directories, and its files.

        Raises:
            ValueError: If ``maxdepth`` is less than 1.
        """
        steps = self._sync_fs._walk_steps(
            self._strip_protocol(path),
            None,
            maxdepth,
            topdown,
            on_error,
            True,
            kwargs.get("detail", False),
        )
        reply: list[S3Object] | OSError | None = None
        while True:
            try:
                step = steps.send(reply)
            except StopIteration:
                return
            if isinstance(step, tuple):
                reply = None
                yield step
                continue
            try:
                reply = await self._thread_pool.run(
                    self._sync_fs._walk_listing,
                    step,
                    kwargs.get("refresh", False),
                    kwargs.get("versions", False),
                )
            except OSError as e:
                reply = e

    async def _tree(
        self,
        path: str | os.PathLike[str] = "/",
        recursion_limit: int = 2,
        max_display: int = 25,
        display_size: bool = False,
        prefix: str = "",
        is_last: bool = True,
        first: bool = True,
        indent_size: int = 4,
    ) -> str:
        """Return a tree of the paths below a path, in the threads of the filesystem.

        See :meth:`tree`.

        Args:
            path: The root path, as a string or an ``os.PathLike``.
            recursion_limit: Maximum depth of the tree.
            max_display: Maximum number of entries shown per directory.
            display_size: Whether to show the sizes of the files.
            prefix: The prefix of each line.
            is_last: Whether the path is the last entry of its directory.
            first: Whether the path is the root of the tree.
            indent_size: Number of spaces per level.

        Returns:
            The tree as a string.
        """
        return cast(
            str,
            await self._thread_pool.run(
                functools.partial(
                    self._sync_fs.tree,
                    path,
                    recursion_limit=recursion_limit,
                    max_display=max_display,
                    display_size=display_size,
                    prefix=prefix,
                    is_last=is_last,
                    first=first,
                    indent_size=indent_size,
                )
            ),
        )

    def tree(
        self,
        path: str | os.PathLike[str] = "/",
        recursion_limit: int = 2,
        max_display: int = 25,
        display_size: bool = False,
        prefix: str = "",
        is_last: bool = True,
        first: bool = True,
        indent_size: int = 4,
    ) -> str:
        """Return a tree of the paths below a path, as fsspec's ``tree()`` does.

        Runs :meth:`S3FileSystem.tree`, which lists a listed directory by its
        key prefix rather than by its name.

        Args:
            path: The root path, as a string or an ``os.PathLike``.
            recursion_limit: Maximum depth of the tree.
            max_display: Maximum number of entries shown per directory.
            display_size: Whether to show the sizes of the files.
            prefix: The prefix of each line.
            is_last: Whether the path is the last entry of its directory.
            first: Whether the path is the root of the tree.
            indent_size: Number of spaces per level.

        Returns:
            The tree as a string.
        """
        return self._sync_fs.tree(
            path,
            recursion_limit=recursion_limit,
            max_display=max_display,
            display_size=display_size,
            prefix=prefix,
            is_last=is_last,
            first=first,
            indent_size=indent_size,
        )

    def get_mapper(
        self,
        root: str | os.PathLike[str] = "",
        check: bool = False,
        create: bool = False,
        missing_exceptions=None,
    ):
        """Return a key/value store at a path, as fsspec's ``get_mapper()`` does.

        Args:
            root: The root path of the store, as a string or an ``os.PathLike``.
            check: Whether to check that the root is writable.
            create: Whether to create the root if it does not exist.
            missing_exceptions: The exceptions that mean a missing key.

        Returns:
            The ``fsspec.mapping.FSMap`` of the root.
        """
        return super().get_mapper(
            stringify_path(root),
            check=check,
            create=create,
            missing_exceptions=missing_exceptions,
        )

    @classmethod
    def _strip_protocol(cls, path):
        """Remove the protocol and the trailing slashes from a path.

        As :meth:`S3FileSystem._strip_protocol`, which keeps the slashes that
        end a version ID.

        Args:
            path: The path, an ``os.PathLike``, or a list of them.

        Returns:
            The path without the protocol, or a list of them.
        """
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        # fsspec strips the slashes of a version ID too.
        return super()._strip_protocol(path) + S3Path.version_separators(stringify_path(path))

    @classmethod
    def _parent(cls, path):
        """Return the parent of a path, as :meth:`S3FileSystem._parent` does.

        Args:
            path: The path.

        Returns:
            The parent path, without the protocol.
        """
        stripped = cls._strip_protocol(path)
        name, version_id = S3Path.split_version_id(stripped)
        if version_id is None:
            return super()._parent(path)
        if "/" not in name:
            return cls.root_marker
        # As fsspec joins the parent to the root marker.
        return cls.root_marker + name.rsplit("/", 1)[0].lstrip(cls.root_marker)

    def unstrip_protocol(self, name: str | os.PathLike[str]) -> str:
        """Add the protocol to a path, as fsspec's ``unstrip_protocol()`` does.

        Args:
            name: The path, as a string or an ``os.PathLike``.

        Returns:
            The path with the ``s3://`` protocol.
        """
        return cast(str, super().unstrip_protocol(stringify_path(name)))

    async def _expand_path(self, path, recursive=False, maxdepth=None, **kwargs) -> list[str]:
        """Expand glob patterns and directories into the paths they match.

        Runs :meth:`S3FileSystem.expand_path`, as :meth:`_find` runs
        ``find()``.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to include the paths below the directories.
            maxdepth: Maximum depth of the expansion, at least 1.
            **kwargs: Additional arguments passed to ``glob`` and ``find``,
                and ``assume_literal``.

        Returns:
            The sorted matching paths.

        Raises:
            ValueError: If ``maxdepth`` is less than 1, or a path with a
                version ID is not an S3 path, such as a bucket path with a
                version.
            FileNotFoundError: If nothing matches.
        """
        return await self._thread_pool.run(
            self._sync_fs.expand_path, path, recursive=recursive, maxdepth=maxdepth, **kwargs
        )

    def _open(
        self,
        path: str | S3Path,
        mode: str = "rb",
        block_size: int | None = None,
        cache_type: str | None = None,
        autocommit: bool = True,
        cache_options: dict[Any, Any] | None = None,
        **kwargs,
    ) -> AioS3File:
        if block_size is None:
            block_size = self._sync_fs.default_block_size
        if cache_type is None:
            cache_type = self._sync_fs.default_cache_type
        max_workers = kwargs.pop("max_workers", None)
        if max_workers is None:
            # None takes the default of the filesystem.
            max_workers = self._sync_fs.max_workers
        # The parameters of the call take precedence over those of the
        # filesystem; the caller's dictionary is not modified.
        s3_additional_kwargs = {
            **self._sync_fs.s3_additional_kwargs,
            **(kwargs.pop("s3_additional_kwargs", None) or {}),
        }

        return AioS3File(
            self._sync_fs,
            path,
            mode,
            max_workers=max_workers,
            executor=self._sync_fs._create_executor(max_workers=max_workers),
            block_size=block_size,
            cache_type=cache_type,
            autocommit=autocommit,
            cache_options=cache_options,
            s3_additional_kwargs=s3_additional_kwargs,
            **kwargs,
        )

    async def open_async(
        self,
        path: str | os.PathLike[str],
        mode: str = "rb",
        block_size: int | None = None,
        max_workers: int | None = None,
        version_id: str | None = None,
        s3_additional_kwargs: dict[str, Any] | None = None,
        cache_type: str | None = None,
        cache_options: dict[Any, Any] | None = None,
        **kwargs,
    ) -> AioS3StreamedFile:
        """Open a file whose reads and writes are coroutines.

        The lookups of the mode, as in ``open()``, run in the threads of the
        filesystem. If the caller is cancelled, a file opened after the
        cancellation is closed without committing anything (see
        :func:`~pyathena.filesystem.util.create_in_thread`). See
        :class:`AioS3StreamedFile` for how the file reads, writes, and commits.

        Args:
            path: S3 path (s3://bucket/key) of the file.
            mode: The file mode: ``rb``, ``wb``, ``ab``, or ``xb``.
            block_size: The block size for reads and writes. Defaults to the
                default block size of the filesystem.
            max_workers: The number of parallel requests of the file, in the
                request pool of the filesystem. Defaults to the
                ``max_workers`` of the filesystem.
            version_id: The version ID to read.
            s3_additional_kwargs: Additional parameters for the S3 requests of
                the file, which take precedence over those of the filesystem.
            cache_type: Not used: the file has no read cache. Accepted as
                with ``open()``, as s3fs accepts it.
            cache_options: Not used, as ``cache_type``.
            **kwargs: Additional parameters for the S3 requests of the file,
                which take precedence over ``s3_additional_kwargs``.

        Returns:
            The opened file.

        Raises:
            ValueError: If the mode is not binary, compression is requested,
                or the arguments are invalid, as in ``open()``.
            NotImplementedError: If the mode is not supported, or the file is
                opened for writing in a transaction or with
                ``autocommit=False``, as the file commits when it is closed.
            FileExistsError: If an object exists at the path in
                exclusive-create mode.
            FileNotFoundError: If no object exists at the path when reading.
        """
        if "b" not in mode or kwargs.pop("compression", None):
            raise ValueError("open_async() supports only binary modes without compression.")
        if not kwargs.pop("autocommit", True):
            raise NotImplementedError("The file of open_async() commits when it is closed.")
        if mode != "rb" and self._intrans:
            raise NotImplementedError("open_async() cannot write in a transaction.")
        path = self._strip_protocol(path)
        if block_size is None:
            block_size = self._sync_fs.default_block_size
        if max_workers is None:
            max_workers = self._sync_fs.max_workers
        s3_additional_kwargs = {
            **self._sync_fs.s3_additional_kwargs,
            **(s3_additional_kwargs or {}),
        }
        return await create_in_thread(
            functools.partial(
                AioS3StreamedFile,
                self,
                path,
                mode,
                version_id=version_id,
                max_workers=max_workers,
                block_size=block_size,
                s3_additional_kwargs=s3_additional_kwargs,
                **kwargs,
            ),
            release=AioS3StreamedFile._close_without_commit_blocking,
            executor=self._thread_pool,
        )

    async def _rmdir(self, path: str | os.PathLike[str]) -> None:
        await self._thread_pool.run(self._sync_fs.rmdir, path)

    def rmdir(self, path: str | os.PathLike[str]) -> None:
        """Remove an S3 bucket, which must be empty.

        See :meth:`S3FileSystem.rmdir`.

        Args:
            path: S3 bucket path (e.g., "s3://bucket").
        """
        self._sync_fs.rmdir(path)

    def sign(self, path: str | os.PathLike[str] | S3Path, expiration: int = 3600, **kwargs) -> str:
        """Generate a presigned URL for S3 object access.

        See :meth:`S3FileSystem.sign`.

        Args:
            path: S3 path (s3://bucket/key) to generate the URL for, or an
                ``S3Path``, as for :meth:`S3FileSystem.sign`.
            expiration: URL expiration time in seconds.
            **kwargs: Additional parameters passed to :meth:`S3FileSystem.sign`.

        Returns:
            The presigned URL.
        """
        return cast(str, self._sync_fs.sign(path, expiration=expiration, **kwargs))

    async def _metadata(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Metadata:
        """Return the metadata of the path, in the threads of the filesystem.

        See :meth:`metadata`.

        Args:
            path: S3 path (s3://bucket/key) to get metadata for, or an
                ``S3Path``, as for :meth:`S3FileSystem.metadata`.
            **kwargs: Additional parameters passed to the HeadObject API.

        Returns:
            S3Metadata of the object.
        """
        return await self._thread_pool.run(
            functools.partial(self._sync_fs.metadata, path, **kwargs)
        )

    def metadata(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Metadata:
        """Return the metadata of the path.

        See :meth:`S3FileSystem.metadata`.

        Args:
            path: S3 path (s3://bucket/key) to get metadata for, or an
                ``S3Path``, as for :meth:`S3FileSystem.metadata`.
            **kwargs: Additional parameters passed to the HeadObject API.

        Returns:
            S3Metadata of the object.
        """
        return self._sync_fs.metadata(path, **kwargs)

    async def _getxattr(
        self, path: str | os.PathLike[str] | S3Path, attr_name: str, **kwargs
    ) -> str | None:
        """Get a user-defined metadata attribute of the path, in the threads of the filesystem.

        See :meth:`getxattr`.

        Args:
            path: S3 path (s3://bucket/key) to get the attribute for, or an
                ``S3Path``.
            attr_name: The name of the attribute.
            **kwargs: Additional parameters passed to the HeadObject API.

        Returns:
            The value of the attribute, or None if the attribute is not set.
        """
        return await self._thread_pool.run(
            functools.partial(self._sync_fs.getxattr, path, attr_name, **kwargs)
        )

    def getxattr(
        self, path: str | os.PathLike[str] | S3Path, attr_name: str, **kwargs
    ) -> str | None:
        """Get an attribute from the user-defined metadata of the path.

        See :meth:`S3FileSystem.getxattr`.

        Args:
            path: S3 path (s3://bucket/key) to get the attribute for, or an
                ``S3Path``.
            attr_name: The name of the attribute.
            **kwargs: Additional parameters passed to the HeadObject API.

        Returns:
            The value of the attribute, or None if the attribute is not set.
        """
        return self._sync_fs.getxattr(path, attr_name, **kwargs)

    async def _setxattr(
        self,
        path: str | os.PathLike[str] | S3Path,
        copy_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """Set the user-defined metadata of the path, in the threads of the filesystem.

        See :meth:`setxattr`.

        Args:
            path: S3 path (s3://bucket/key) to set metadata for, or an
                ``S3Path``.
            copy_kwargs: Additional parameters to use for the underlying
                CopyObject API call.
            **kwargs: Key-value pairs of metadata to set; a None value deletes the
                key.
        """
        await self._thread_pool.run(
            functools.partial(self._sync_fs.setxattr, path, copy_kwargs=copy_kwargs, **kwargs)
        )

    def setxattr(
        self,
        path: str | os.PathLike[str] | S3Path,
        copy_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """Set the user-defined metadata of the path.

        See :meth:`S3FileSystem.setxattr`.

        Args:
            path: S3 path (s3://bucket/key) to set metadata for, or an
                ``S3Path``.
            copy_kwargs: Additional parameters to use for the underlying
                CopyObject API call.
            **kwargs: Key-value pairs of metadata to set; a None value deletes the
                key.
        """
        self._sync_fs.setxattr(path, copy_kwargs=copy_kwargs, **kwargs)

    async def _get_tags(self, path: str | os.PathLike[str]) -> dict[str, str]:
        """Retrieve the tag key/values for the given path, in the threads of the filesystem.

        See :meth:`get_tags`.

        Args:
            path: S3 path (s3://bucket/key) to get tags for.

        Returns:
            Dictionary mapping tag keys to tag values.
        """
        return await self._thread_pool.run(self._sync_fs.get_tags, path)

    def get_tags(self, path: str | os.PathLike[str]) -> dict[str, str]:
        """Retrieve the tag key/values for the given path.

        See :meth:`S3FileSystem.get_tags`.

        Args:
            path: S3 path (s3://bucket/key) to get tags for.

        Returns:
            Dictionary mapping tag keys to tag values.
        """
        return self._sync_fs.get_tags(path)

    async def _put_tags(
        self, path: str | os.PathLike[str], tags: dict[str, str], mode: str = "o"
    ) -> None:
        """Set the tags for the given existing key, in the threads of the filesystem.

        See :meth:`put_tags`.

        Args:
            path: S3 path (s3://bucket/key) of the existing key.
            tags: Tags to apply.
            mode: ``o`` to overwrite the existing tags or ``m`` to merge with them.
        """
        await self._thread_pool.run(
            functools.partial(self._sync_fs.put_tags, path, tags, mode=mode)
        )

    def put_tags(self, path: str | os.PathLike[str], tags: dict[str, str], mode: str = "o") -> None:
        """Set the tags for the given existing key.

        See :meth:`S3FileSystem.put_tags`.

        Args:
            path: S3 path (s3://bucket/key) of the existing key.
            tags: Tags to apply.
            mode: ``o`` to overwrite the existing tags or ``m`` to merge with them.
        """
        self._sync_fs.put_tags(path, tags, mode=mode)

    async def _chmod(
        self, path: str | os.PathLike[str], acl: str, recursive: bool = False, **kwargs
    ) -> None:
        """Set the canned ACL of a bucket or key, in the threads of the filesystem.

        See :meth:`chmod`.

        Args:
            path: S3 path (s3://bucket or s3://bucket/key) to set the ACL on.
            acl: The canned ACL to apply.
            recursive: Whether to apply the ACL to all keys below the path too.
            **kwargs: Additional parameters passed to the PutObjectAcl or
                PutBucketAcl API.
        """
        await self._thread_pool.run(
            functools.partial(self._sync_fs.chmod, path, acl, recursive=recursive, **kwargs)
        )

    def chmod(
        self, path: str | os.PathLike[str], acl: str, recursive: bool = False, **kwargs
    ) -> None:
        """Set the canned ACL of a bucket or key.

        See :meth:`S3FileSystem.chmod`.

        Args:
            path: S3 path (s3://bucket or s3://bucket/key) to set the ACL on.
            acl: The canned ACL to apply.
            recursive: Whether to apply the ACL to all keys below the path too.
            **kwargs: Additional parameters passed to the PutObjectAcl or
                PutBucketAcl API.
        """
        self._sync_fs.chmod(path, acl, recursive=recursive, **kwargs)

    async def _object_version_info(
        self, path: str | os.PathLike[str], delete_markers: bool = False, **kwargs
    ) -> list[S3ObjectVersion]:
        """List the versions of the objects of the path, in the threads of the filesystem.

        See :meth:`object_version_info`.

        Args:
            path: S3 path (s3://bucket/key or a key prefix) to list the versions for.
            delete_markers: Whether to include delete markers in the result.
            **kwargs: Additional parameters passed to the ListObjectVersions API.

        Returns:
            List of S3ObjectVersion instances describing the versions.
        """
        return await self._thread_pool.run(
            functools.partial(
                self._sync_fs.object_version_info, path, delete_markers=delete_markers, **kwargs
            )
        )

    def object_version_info(
        self, path: str | os.PathLike[str], delete_markers: bool = False, **kwargs
    ) -> list[S3ObjectVersion]:
        """List the versions of the object or of the objects under the path.

        See :meth:`S3FileSystem.object_version_info`.

        Args:
            path: S3 path (s3://bucket/key or a key prefix) to list the versions for.
            delete_markers: Whether to include delete markers in the result.
            **kwargs: Additional parameters passed to the ListObjectVersions API.

        Returns:
            List of S3ObjectVersion instances describing the versions.
        """
        return self._sync_fs.object_version_info(path, delete_markers=delete_markers, **kwargs)

    async def _list_multipart_uploads(
        self, path: str | os.PathLike[str]
    ) -> list[S3MultipartUpload]:
        """List in-progress (incomplete) multipart uploads, in the threads of the filesystem.

        See :meth:`list_multipart_uploads`.

        Args:
            path: S3 bucket or key path (e.g., "s3://bucket" or "s3://bucket/prefix").

        Returns:
            List of S3MultipartUpload instances describing the uploads.
        """
        return await self._thread_pool.run(self._sync_fs.list_multipart_uploads, path)

    def list_multipart_uploads(self, path: str | os.PathLike[str]) -> list[S3MultipartUpload]:
        """List in-progress (incomplete) multipart uploads in a bucket.

        See :meth:`S3FileSystem.list_multipart_uploads`.

        Args:
            path: S3 bucket or key path (e.g., "s3://bucket" or "s3://bucket/prefix").

        Returns:
            List of S3MultipartUpload instances describing the uploads.
        """
        return self._sync_fs.list_multipart_uploads(path)

    async def _clear_multipart_uploads(self, path: str | os.PathLike[str]) -> None:
        """Abort any incomplete multipart uploads, in the threads of the filesystem.

        See :meth:`clear_multipart_uploads`.

        Args:
            path: S3 bucket or key path (e.g., "s3://bucket" or "s3://bucket/prefix").
        """
        await self._thread_pool.run(self._sync_fs.clear_multipart_uploads, path)

    def clear_multipart_uploads(self, path: str | os.PathLike[str]) -> None:
        """Abort any incomplete multipart uploads in the bucket.

        See :meth:`S3FileSystem.clear_multipart_uploads`.

        Args:
            path: S3 bucket or key path (e.g., "s3://bucket" or "s3://bucket/prefix").
        """
        self._sync_fs.clear_multipart_uploads(path)

    async def _checksum(self, path: str | os.PathLike[str], **kwargs) -> int:
        """Get the checksum of an S3 object or directory, in the threads of the filesystem.

        See :meth:`checksum`.

        Args:
            path: S3 path (s3://bucket/key) to get the checksum for.
            **kwargs: Additional arguments passed to :meth:`S3FileSystem.checksum`.

        Returns:
            Integer checksum derived from the ETag or the directory token.
        """
        return cast(
            int,
            await self._thread_pool.run(functools.partial(self._sync_fs.checksum, path, **kwargs)),
        )

    def checksum(self, path: str | os.PathLike[str], **kwargs) -> int:
        """Get the checksum of an S3 object or directory.

        See :meth:`S3FileSystem.checksum`.

        Args:
            path: S3 path (s3://bucket/key) to get the checksum for.
            **kwargs: Additional arguments passed to :meth:`S3FileSystem.checksum`.

        Returns:
            Integer checksum derived from the ETag or the directory token.
        """
        return cast(int, self._sync_fs.checksum(path, **kwargs))

    async def _created(self, path: str | os.PathLike[str]) -> datetime | None:
        """Return the creation time of the path, in the threads of the filesystem.

        See :meth:`created`.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The last-modified time of the object, or None for a bucket or a
            directory, which have none.
        """
        return await self._thread_pool.run(self._sync_fs.created, path)

    def created(self, path: str | os.PathLike[str]) -> datetime | None:
        """Return the creation time of the path.

        See :meth:`S3FileSystem.created`.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The last-modified time of the object, or None for a bucket or a
            directory, which have none.
        """
        return self._sync_fs.created(path)

    async def _modified(self, path: str | os.PathLike[str]) -> datetime | None:
        """Return the last-modified time of the path, in the threads of the filesystem.

        See :meth:`modified`.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The last-modified time of the object, or None for a bucket or a
            directory, which have none.
        """
        return await self._thread_pool.run(self._sync_fs.modified, path)

    def modified(self, path: str | os.PathLike[str]) -> datetime | None:
        """Return the last-modified time of the path.

        See :meth:`S3FileSystem.modified`.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The last-modified time of the object, or None for a bucket or a
            directory, which have none.
        """
        return self._sync_fs.modified(path)

    def invalidate_cache(self, path: str | os.PathLike[str] | None = None) -> None:
        """Remove the cached entries of the path and its parent paths.

        See :meth:`S3FileSystem.invalidate_cache`.

        Args:
            path: The path to invalidate. If None, clear the whole cache.
        """
        self._sync_fs.invalidate_cache(path)

    def _invalidate(self, path: S3Path) -> None:
        """Remove the cached entries of a path and of the directories above it.

        See :meth:`S3FileSystem._invalidate`.

        Args:
            path: The path of the bucket or the object.
        """
        self._sync_fs._invalidate(path)

    def _evicting_stale(
        self, path: S3Path, if_match_from_lookup: bool = False, other_bucket: str | None = None
    ) -> contextlib.AbstractContextManager[None]:
        """Evict the cached entries of a path that the requests in the block show to be stale.

        See :meth:`S3FileSystem._evicting_stale`.

        Args:
            path: The path of the bucket or the object that the requests
                address.
            if_match_from_lookup: Whether the requests are conditioned with
                ``IfMatch`` on the ETag of the entry looked up for them.
            other_bucket: The other bucket that the requests address, such as
                the bucket of the destination of a copy.

        Returns:
            The context manager.
        """
        return self._sync_fs._evicting_stale(path, if_match_from_lookup, other_bucket)

    def _invalidate_upload_listings(self, path: S3Path) -> None:
        """Invalidate the cached listings that the creation or abort of a multipart upload changes.

        See :meth:`S3FileSystem._invalidate_upload_listings`.

        Args:
            path: The path of an upload that has been created, or whose abort
                has been sent.
        """
        self._sync_fs._invalidate_upload_listings(path)

    async def _touch(
        self, path: str | os.PathLike[str], truncate: bool = True, **kwargs
    ) -> dict[str, Any]:
        return await self._thread_pool.run(self._sync_fs.touch, path, truncate=truncate, **kwargs)

    def touch(
        self, path: str | os.PathLike[str], truncate: bool = True, **kwargs
    ) -> dict[str, Any]:
        """Create an empty object with PutObject.

        See :meth:`S3FileSystem.touch`.

        Args:
            path: S3 path (s3://bucket/key) of the object.
            truncate: If True, replace an existing object with an empty one;
                if False, raise if the object exists.
            **kwargs: Additional parameters passed to the PutObject API.

        Returns:
            The PutObject response as a dictionary.
        """
        return self._sync_fs.touch(path, truncate=truncate, **kwargs)


class AioS3File(S3File):
    """The file handle that ``AioS3FileSystem.open()`` returns.

    Functionally identical to ``S3File``, whose parallel operations (range
    reads, multipart uploads) it runs in the request pool of the filesystem,
    at most ``max_workers`` of them at once; it exists as a distinct type for
    ``isinstance`` checks. Its ``fs`` is the internal ``S3FileSystem`` of the
    ``AioS3FileSystem``, on which an unpickled file is reopened as an
    ``AioS3File``. For
    reads and writes that are coroutines, see ``AioS3StreamedFile``.
    """


class AioS3StreamedFile(AbstractAsyncStreamedFile):
    """An S3 file whose reads and writes are coroutines.

    Returned by :meth:`AioS3FileSystem.open_async`. The requests of the file
    run in the request pool of the filesystem, at most ``max_workers`` of
    them at once, and the coroutines wait for them without blocking the
    event loop:

    - A read splits the requested range into ranges of the block size, read
      in parallel. Nothing is cached. As with ``S3File``, the reads are
      conditional on the ETag of the object, and on its version when the
      filesystem is version-aware. Only ``read()`` reads: ``readline()``,
      ``readinto()``, the other line and buffer reads, and iteration raise
      ``io.UnsupportedOperation``.
    - A write buffers the data, and uploads each full block as a part of a
      multipart upload, with at most ``max_workers`` parts, including the
      part copies of an append, in flight. A write that would submit another
      part waits for one of them to finish first. A request found failed by
      the next write, or before a part is submitted, stops the write with its
      error.
      An append copies an existing object with ``UploadPartCopy``, or
      rewrites one smaller than a part from the buffer, as ``S3File`` does.
      Only ``write()`` writes: ``writelines()`` raises
      ``io.UnsupportedOperation``.
    - Closing the file commits the written data, as ``S3File.close()`` does:
      with PutObject if no part was uploaded, otherwise by completing the
      multipart upload, which is aborted if the completion fails.
    - Leaving an ``async with`` block with an exception, a failed write, and
      a cancelled write close the file without committing it: the requests
      that have started are waited for and the multipart upload is aborted,
      so that the existing object is left unchanged.
    - Closing the file, its final ``flush(force=True)``, and closing it
      without committing it run once; a close, or a close without commit,
      that another task starts meanwhile waits for it (see :meth:`close`).
      A close or a final flush
      waits for a write in progress in another task. Writes from several
      tasks at once are not supported.

    The commit and the abort, which wait for the requests, run to their end
    in the threads of the filesystem, also if the task that waits for them is
    cancelled, including a commit that still waits for a thread; once the
    commit has been submitted, nothing else aborts the upload. In a forked
    child process, a file that the parent opened raises ``RuntimeError``
    from its reads, writes, and flushes, and closing it only marks it closed.
    A file opened for
    writing must be closed with ``await close()`` or an ``async with`` block;
    garbage collection cannot await it, so the data of a file that is
    collected before it is closed or its commit has been submitted is never
    committed; its multipart upload, if any, is aborted, with a
    ``ResourceWarning``.
    """

    #: See :attr:`S3File._invalidated_commit_attempts`.
    _invalidated_commit_attempts = 0
    #: Whether a close waits for the final phase in progress, which then
    #: closes the file before it ends; see :meth:`_close_once`.
    _close_requested = False
    #: The end of the flush in progress that uploads the buffer, if any,
    #: which the final flush waits for, and the task of that flush; see
    #: :meth:`flush`.
    _walk: tuple[asyncio.Future[None], asyncio.Task[Any] | None] | None = None

    fs: AioS3FileSystem
    buffer: BytesIO | None
    closed: bool
    forced: bool
    offset: int | None

    def __init__(
        self,
        fs: AioS3FileSystem,
        path: str,
        mode: str = "rb",
        version_id: str | None = None,
        max_workers: int | None = None,
        block_size: int = S3FileSystem.DEFAULT_BLOCK_SIZE,
        size: int | None = None,
        s3_additional_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """Initialize the file for the path and mode.

        Sends the lookup requests of the mode (see :class:`S3FileTarget`),
        which block; :meth:`AioS3FileSystem.open_async` runs this in a thread.

        Args:
            fs: The filesystem that the file belongs to.
            path: S3 path (s3://bucket/key) of the file.
            mode: The file mode: ``rb``, ``wb``, ``ab``, or ``xb``.
            version_id: The version ID to read.
            max_workers: The number of parallel requests of the file, in the
                request pool of the filesystem. If None, the ``max_workers``
                of the filesystem.
            block_size: The block size for reads and writes. Must be between
                ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE``, inclusive, unless
                reading. A read with a block size that is not positive reads
                each requested range in one request.
            size: The size of the object to read, if known.
            s3_additional_kwargs: Additional parameters for the S3 requests of
                the file. Each request receives those that its operation
                accepts.
            **kwargs: Additional parameters for the S3 requests of the file,
                which take precedence over ``s3_additional_kwargs``.

        Raises:
            FileExistsError: If an object exists at the path in
                exclusive-create mode.
            FileNotFoundError: If no object exists at the path when reading.
            NotImplementedError: If the mode is not supported.
            ValueError: If ``max_workers`` is not positive, or the arguments
                are invalid as for ``S3FileTarget.resolve()``.
        """
        # The requests of the file, at most max_workers at once in the
        # request pool of the filesystem. Created first, so that an invalid
        # max_workers raises before the lookups.
        if max_workers is None:
            max_workers = fs._sync_fs.max_workers
        self._requests = fs._sync_fs._create_executor(max_workers=max_workers)
        # The scheduled commit and abort, which close() waits for, and those of
        # them whose queuing has returned.
        self._commit_future: Future[None] | None = None
        self._discard_future: Future[None] | None = None
        self._queued: set[Future[None]] = set()
        # The end of the close in progress, with its error, if any, which a
        # concurrent close waits for (created in the event loop, unlike this
        # initializer).
        self._closing: asyncio.Future[Exception | None] | None = None
        # The task of the close in progress.
        self._closing_task: asyncio.Task[Any] | None = None
        # The failure of the write that a cancellation of the owner of the
        # close in progress masks: that of a step whose cleanup the
        # cancellation interrupted, or of a request that no step raised; see
        # _close_without_commit_after.
        self._masked_failure: Exception | None = None
        # Whether a final flush was cancelled after it submitted the commit,
        # with no close waiting for it, so that the first close afterwards
        # raises the failure of the commit; see _close_once.
        self._is_commit_unreported = False
        self.max_workers = max_workers
        # The process that opened the file; a forked child rejects it.
        self._pid = os.getpid()
        target = S3FileTarget.resolve(
            fs._sync_fs,
            path,
            mode,
            block_size=block_size,
            version_id=version_id,
            size=size,
            request_kwargs={**(s3_additional_kwargs or {}), **kwargs},
        )
        self.bucket = target.bucket
        self.key = target.key
        self.version_id = target.version_id
        self.s3_additional_kwargs: dict[str, Any] = target.request_kwargs
        self._details: S3Object | dict[str, Any] = target.details
        # The object that is read, which splits and sends the range reads;
        # None when writing.
        self._target: S3FileTarget | None = target if mode == "rb" else None
        super().__init__(
            fs=fs,
            path=target.path,
            mode=mode,
            block_size=block_size,
            cache_type="none",
            size=target.size,
            # Kept as ``self.kwargs``, which fsspec passes to open() when it
            # reopens the file (e.g., when it is unpickled), as for S3File.
            **(target.request_kwargs if mode == "rb" else {}),
        )

        self.append_block = False
        # The size of the appended object, as looked up when opening.
        self._append_size = 0
        # The requests and the state of the write; None when reading.
        self._session: _S3WriteSession | None = None
        if mode != "rb":
            self._session = _S3WriteSession(
                fs.core,
                S3Path(self.bucket, self.key),
                self._requests,
                block_size=block_size,
                max_workers=self.max_workers,
                request_kwargs=self.s3_additional_kwargs,
            )
        if target.appended is not None:
            if target.append_data is not None:
                cast(BytesIO, self.buffer).write(target.append_data)
            else:
                # Copied with UploadPartCopy as the leading part(s).
                self.append_block = True
            self._append_size = self.loc = target.appended.get("size", 0)

    def __del__(self) -> None:
        # close() is a coroutine, which garbage collection cannot await, so
        # an unclosed file whose commit was not submitted is not committed: its
        # multipart upload, if any, is aborted.
        requests = getattr(self, "_requests", None)
        if requests is None or self._inherited():
            # The upload of a file inherited across a fork is the parent's.
            return
        session = getattr(self, "_session", None)
        if (
            not getattr(self, "closed", True)
            and session is not None
            and session.state not in (_S3WriteState.COMPLETING, _S3WriteState.COMPLETED)
            # A submitted commit aborts the upload itself if it fails.
            and not self._commit_submitted()
        ):
            warnings.warn(
                f"s3://{self.bucket}/{self.key} was not closed, and the written data "
                "was not committed.",
                ResourceWarning,
                stacklevel=2,
            )
            with contextlib.suppress(RuntimeError):
                self.fs._thread_pool.submit(self._discard)
        requests.shutdown(wait=False)

    def _inherited(self) -> bool:
        """Whether this process is a forked child of the process that opened the file.

        Returns:
            True in a forked child process of the process that opened the
            file.
        """
        return getattr(self, "_pid", os.getpid()) != os.getpid()

    def _check_process(self) -> None:
        """Reject the use of a file that the parent of a forked process opened.

        Raises:
            RuntimeError: In a forked child process of the process that
                opened the file.
        """
        if self._inherited():
            raise RuntimeError(
                f"s3://{self.bucket}/{self.key} was opened by the parent of this forked "
                "process and cannot be used here; open it again in this process."
            )

    def __enter__(self) -> AioS3StreamedFile:
        """Reject a synchronous ``with`` block, whose exit cannot close the file.

        Raises:
            TypeError: Always; use ``async with``.
        """
        raise TypeError("AioS3StreamedFile is asynchronous; use 'async with'.")

    def _get_request_kwargs(self, method: str) -> dict[str, Any]:
        """Select the parameters of the file that an S3 operation accepts.

        Args:
            method: The name of the client method, such as ``upload_part``.

        Returns:
            The parameters in ``s3_additional_kwargs`` that the operation
            accepts.
        """
        return self.fs.core.operation_params(method, self.s3_additional_kwargs)

    async def read(self, length: int = -1) -> bytes:
        """Read bytes from the file.

        Args:
            length: The number of bytes to read; -1 reads to the end.

        Returns:
            The bytes read.

        Raises:
            RuntimeError: In a forked child process of the process that
                opened the file.
            ValueError: If the file is closed or not open for reading.
        """
        self._check_process()
        data: bytes = await super().read(length)
        return data

    async def write(self, data: bytes) -> int:
        """Write data to the buffer, uploading each full block as a part.

        If the write is interrupted after it added data to the buffer and
        before it counted the data, the written data is not committed: the
        next write or close closes the file without committing it.

        Args:
            data: The bytes to write.

        Returns:
            The number of bytes written.

        Raises:
            RuntimeError: In a forked child process of the process that
                opened the file.
            ValueError: If the file is not open for writing, is closed, or
                has been force-flushed.
            BaseException: The error of a request of the write that failed
                since the last write, or before a part is submitted, after
                which the file is closed without committing it.
        """
        self._check_process()
        if self.mode not in {"wb", "ab", "xb"}:
            raise ValueError("File not in write mode")
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        if self.forced:
            raise ValueError("This file has been force-flushed, can only close")
        try:
            # See S3File.write.
            with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                cast(_S3WriteSession, self._session).check()
        except BaseException as e:
            await self._close_without_commit_after(e)
            raise
        buffer = cast(BytesIO, self.buffer)
        position = buffer.tell()
        try:
            out = buffer.write(data)
            self.loc += out
        except BaseException:
            if buffer.tell() != position:
                # An interrupt after the data was added to the buffer and
                # before it was counted, which the choice of an upload reads,
                # as tell().
                self._seal()
            raise
        if buffer.tell() >= self.blocksize:
            await self.flush()
        return out

    async def flush(self, force: bool = False) -> None:
        """Upload the buffered data if it fills a block, or all of it if forced.

        A forced flush is the final flush of the file, which commits the
        written data. It runs once, as the close of the file does (see
        :meth:`close`): a close in another task meanwhile waits for it, and
        it waits for a flush in progress in another task, such as that of a
        write, before it uploads the buffer. Unless a close waits for it, it
        leaves the file open. A final flush that is cancelled after it
        submitted the commit, with no close waiting for it, leaves the
        commit running, and the next close raises its failure (see
        :meth:`close`). A flush that is not forced does nothing while
        the final flush or another flush is in progress, which uploads the
        buffer. If a flush fails or is interrupted before the commit has been
        submitted, the written data is not committed: the file is closed
        without committing it, then or by the next write or close.

        Args:
            force: Whether this is the final flush of the file, after which
                the written data is committed.

        Raises:
            BaseException: The error that stopped the flush.
            RuntimeError: In a forked child process of the process that
                opened the file.
            ValueError: If the file is closed, or force-flushed twice.
        """
        self._check_process()
        if self.closed:
            raise ValueError("Flush on closed file")
        if force and self.forced:
            raise ValueError("Force flush cannot be called more than once")
        if self.mode not in {"wb", "ab", "xb"}:
            if force:
                self.forced = True
            return
        if force:
            await self._close_once(self._final_flush)
            return
        if self.forced or self._flush_in_progress() is not None:
            # The flush in progress, or the final flush, uploads the buffer.
            return
        if cast(BytesIO, self.buffer).tell() < self.blocksize:
            return
        # Recorded before the first wait, so that a final flush waits for
        # this walk of the buffer instead of walking it too.
        walk: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._walk = (walk, asyncio.current_task())
        try:
            if self.offset is None:
                self.offset = 0
                await self._initiate_upload()
            if await self._upload_chunk() is not False:
                self.offset += cast(BytesIO, self.buffer).seek(0, 2)
                self.buffer = BytesIO()
        except BaseException:
            # Also for an interrupt outside the cleanup of the steps, such as
            # after a part was submitted and before the buffer was reset,
            # which the next flush would upload again.
            self._seal()
            raise
        finally:
            if self._walk is not None and self._walk[0] is walk:
                # Released before the call below, which an interrupt can stop
                # on entry, so that a close that waits for this flush checks
                # it again and goes on, also while this task runs on.
                self._walk = None
            self._end_walk(walk)

    async def _final_flush(self) -> None:
        """Upload the buffered data, and commit the written data; see :meth:`flush`.

        Runs as the final phase of the file (see :meth:`_close_once`), which
        marks the file force-flushed before its first wait, so that writes
        raise from then on.
        """
        self.forced = True
        try:
            while (walk := self._flush_in_progress()) is not None:
                # Unlike awaiting it, wait() does not cancel the flush in
                # progress when this task is cancelled. Checked again every
                # second, in case an interrupt ended that flush before it
                # released its record.
                await asyncio.wait([walk], timeout=1.0)
            if self.offset is None:
                self.offset = 0
                await self._initiate_upload()
            await self._upload_chunk(final=True)
        except BaseException as e:
            if not self._commit_submitted():
                # Also for an interrupt outside the cleanup of the steps.
                await self._close_without_commit_after(e)
            raise

    def _flush_in_progress(self) -> asyncio.Future[None] | None:
        """Return the end of the flush in progress that uploads the buffer, if any.

        A record whose flush no longer runs is released here: one of the
        calling task, whose flush has failed or which an interrupt has ended,
        after the write is sealed (see :meth:`_seal`), as its buffer may have
        been partly submitted; and one whose task an interrupt has ended.

        Returns:
            The future that the flush resolves when it ends, or None.
        """
        if self._walk is None:
            return None
        walk, task = self._walk
        if task is asyncio.current_task():
            # Sealed first, so that an interrupt of the release cannot let a
            # final flush upload the buffer again.
            self._seal()
            self._end_walk(walk)
            return None
        if task is not None and task.done():
            self._end_walk(walk)
            return None
        return walk

    def _end_walk(self, walk: asyncio.Future[None]) -> None:
        """Release the record of a flush that uploads the buffer, which a final flush waits for.

        Args:
            walk: The future of the record that the flush set.
        """
        if self._walk is not None and self._walk[0] is walk:
            self._walk = None
        if not walk.done():
            walk.set_result(None)

    async def close(self) -> None:
        """Close the file, committing the written data.

        Returns once the requests of the file and its scheduled commit have
        ended, also when the close or an earlier read or flush was
        cancelled; the event loop runs meanwhile. The first of a close, a
        final ``flush(force=True)``, and a close without commit, such as an
        exit of an ``async with`` block with an exception, runs. A close or a
        close without commit that another task starts meanwhile waits for it
        to end, also if its task is cancelled, which it raises afterwards; a
        final flush raises ``ValueError``. A close that waits raises the error
        of the one that it waited for, if any, unless its task was cancelled;
        if the task of a close or a final flush that it waited for was
        cancelled, it raises the failure of the write that the cancellation
        masked, such as that of the commit or of a part, or an
        ``S3MultipartStateError`` that describes a failed part, and returns if the
        write had not failed, also when the write was not committed.
        The file is closed when a close that waits returns, also after a final
        flush, which then closes the file before it ends. An exit with an
        exception that waits begins the abort of the write first, unless its
        commit has been submitted, and raises its own exception. After a final
        flush that was cancelled once it had submitted the commit, with no
        close waiting for it, the first close waits for the commit and raises
        its failure, if any, as do the closes that wait for it; a close does
        not while its task handles its own cancellation, which propagates
        instead, such as a close in a ``finally`` block of that flush's
        cancelled task. A close after a close has ended returns. In a forked
        child process, a file that the parent opened is only marked closed,
        without committing or aborting anything.
        """
        await self._close_once(self._commit_and_close)

    async def _commit_and_close(self) -> None:
        """Commit the written data, and wait for the requests of the file; see :meth:`close`."""
        cancellation: asyncio.CancelledError | None = None
        try:
            if self.mode != "rb" and not self.forced:
                # Runs _final_flush() in this close, which owns the final phase.
                await self.flush(force=True)
        except BaseException as e:
            if isinstance(e, asyncio.CancelledError):
                cancellation = e
            if self.mode != "rb" and not self._commit_submitted():
                # A final flush that ended before it began, such as one that an
                # override of flush() or an interrupt ended.
                await self._close_without_commit_after(e)
            raise
        finally:
            self.closed = True
            await self._drain(cancellation)

    async def _close_once(self, close: Callable[[], Awaitable[None]]) -> None:
        """Run the final phase of the file once, or wait for the one in progress.

        The final phase is the final flush (:meth:`_final_flush`), the close
        (:meth:`_commit_and_close`), or the close without commit
        (:meth:`_discard_and_drain`), and the first of them, including one
        that a failed write starts, owns it. The owner records its end, with
        its error, if any, before its first wait, so that the others wait for
        it instead of running alongside.

        One that waits asks the owner to close the file, which a final flush
        then does before its end, so that the file is closed and its requests
        have ended when the waiting ends. A close without commit that waits
        first seals the write unless its commit has been submitted (see
        :meth:`_seal`): the owner fails at its next step and closes the file
        without committing it, which sends the only abort. The waiting is not
        cancelled by a cancellation of the waiting task, which is re-raised
        once the owner has ended, instead of the error of the owner, as
        :meth:`_drain` does. A close raises the error of the owner; a close
        without commit does not, as its caller raises its own. A cancellation
        of the owner is not passed to those that wait for it; when the owner
        commits the write, a close that waits raises the failure of the write
        that the cancellation masked instead, if any (see
        :meth:`_failure_masked_by_cancellation`). A close that owns the phase
        after a final flush that was cancelled once it had submitted the
        commit, with no close waiting for it, raises the failure of that
        commit, and a close that waits for it raises it too, unless the task
        of the close handles its own cancellation, which takes precedence;
        the owner publishes the failure also then. The owner
        itself, such as a final flush that fails and closes the file without
        committing it, runs ``close`` without waiting for itself.

        Args:
            close: The coroutine function of the phase:
                :meth:`_final_flush`, :meth:`_commit_and_close`, or
                :meth:`_discard_and_drain`.

        Raises:
            Exception: The error of the owner, also in the closes that waited
                for it; in those, also the failure of the write that a
                cancellation of the owner masked; and the failure of a commit
                that a cancelled final flush left unreported.
        """
        if self._inherited():
            # The close of the parent, if any, is not this process's.
            self.closed = True
            return
        # Whether this close leaves the failure of a commit that a cancelled
        # final flush left unreported to the closes that wait for it, instead
        # of raising it: while its task handles its own cancellation, such as
        # in a finally block of the cancelled task, which takes precedence.
        is_handling_cancellation = (
            self._is_commit_unreported
            and close == self._commit_and_close
            and cast(asyncio.Task[Any], asyncio.current_task()).cancelling() > 0
            and isinstance(sys.exception(), asyncio.CancelledError)
        )
        closing = self._closing
        if closing is not None and self._closing_task is asyncio.current_task():
            if not self.closed:
                await close()
            return
        if closing is not None:
            discard = close == self._discard_and_drain
            # Releases a flush of this task, which has failed or which an
            # interrupt has ended, so that the owner, which waits for it, does
            # not wait for this close.
            self._flush_in_progress()
            if discard:
                self._seal()
            self._close_requested = True
            cancellation: asyncio.CancelledError | None = None
            while not closing.done():
                try:
                    # Unlike awaiting it, wait() does not cancel the owner
                    # when this task is cancelled.
                    await asyncio.wait([closing])
                except asyncio.CancelledError as e:
                    cancellation = cancellation or e
            if cancellation is not None:
                raise cancellation
            if (
                not discard
                and (failure := closing.result()) is not None
                # With a commit left unreported, the owner, a close, publishes
                # only the failure of that commit.
                and not is_handling_cancellation
            ):
                raise failure
            return
        if self.closed:
            return
        error: Exception | None = None
        cancelled: asyncio.CancelledError | None = None
        closing = asyncio.get_running_loop().create_future()
        try:
            # Published within the try block, so that an interrupt cannot
            # leave it unresolved.
            self._closing, self._closing_task = closing, asyncio.current_task()
            try:
                try:
                    await close()
                except asyncio.CancelledError as e:
                    cancelled = e
                    raise
                finally:
                    if self._close_requested and not self.closed:
                        # A final flush that a close waits for.
                        self.closed = True
                        await self._drain(cancelled)
                if close == self._commit_and_close and self._is_commit_unreported:
                    # The commit of a cancelled final flush, which has ended in
                    # the drain of the close; published also when this close
                    # does not raise it.
                    error = self._failure_masked_by_cancellation()
                    if error is not None and not is_handling_cancellation:
                        raise error
            except Exception as e:
                error = e
                raise
            except asyncio.CancelledError:
                if close != self._discard_and_drain:
                    error = self._failure_masked_by_cancellation()
                if close == self._final_flush and not self.closed and self._commit_submitted():
                    # No close waited for the commit, which runs on.
                    self._is_commit_unreported = True
                raise
        finally:
            closing.set_result(error)
            # Not kept with the error once the waiting closes have it, by the
            # file or by this frame, which the traceback of the error keeps.
            self._closing = self._closing_task = None
            self._masked_failure = None
            del closing, error, cancelled

    def _failure_masked_by_cancellation(self) -> Exception | None:
        """Return the failure of the write that a cancellation of the final phase's owner masks.

        For an owner that commits the write, a close or a final flush: it
        raises its cancellation instead, and the closes that wait for it
        raise this failure (see :meth:`_close_once`). It is also the failure
        of a commit that a cancelled final flush left unreported, which the
        next close raises. Once the commit has
        been submitted, it is the failure of the commit, which owns the
        outcome of the write, once the commit has ended, and none while the
        commit runs, as for a final flush that no close waits for.
        Otherwise it is the failure that the cleanup of the step that the
        cancellation stopped kept (see :meth:`_close_without_commit_after`).

        Returns:
            The failure, or None if the write has not failed.
        """
        commit = self._commit_future
        if commit is not None and self._commit_submitted():
            # The session's failure is left to a commit that still runs.
            failure = commit.exception() if commit.done() else None
            return failure if isinstance(failure, Exception) else None
        return self._masked_failure

    async def _drain(self, cancelled: asyncio.CancelledError | None = None) -> None:
        """Wait, without blocking the event loop, for the requests, commit, and abort of the file.

        A cancellation of the waiting task, also a repeated one, does not stop
        the wait; the first one is re-raised once they have ended, so that
        nothing of the file runs after its close returns (I1). A commit or
        abort whose queuing did not return, as when interrupts stopped it and
        its cleanup, is cancelled unless it has started, so that the wait does
        not last forever for one that was never queued.

        Args:
            cancelled: The cancellation that the caller handles, if any,
                which is re-raised instead of one caught here, so that the
                first cancellation, with its message, reaches the caller.
        """
        self._requests.shutdown(wait=False)
        pending = self._requests.pending()
        for future in (self._commit_future, self._discard_future):
            if future is not None and (future in self._queued or not future.cancel()):
                pending.append(future)
        if not pending:
            return
        # The outcomes belong to the reads, the commit, and the abort that
        # awaited them; retrieved, so that asyncio does not log them.
        waiters = [S3Executor.waiter(future) for future in pending]
        caught: asyncio.CancelledError | None = None
        # The states are also checked every second, since an interrupt of a
        # cancellation can skip the callbacks that the waiters rely on.
        while not all(future.done() for future in pending):
            try:
                # Unlike gather(), wait() neither raises their outcomes nor
                # cancels them when this task is cancelled.
                await asyncio.wait(waiters, timeout=1.0)
            except asyncio.CancelledError as e:
                caught = caught or e
        if caught is not None:
            raise cancelled or caught

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None and self.mode != "rb":
            await self._close_without_commit_after(exc_val)
        else:
            await self.close()

    async def _close_without_commit(self) -> None:
        """Close the file without uploading the written data.

        Drops the buffered data, and discards the write (see
        :meth:`_discard`), unless its commit has been submitted, which runs
        on. While another task closes or force-flushes the file, it seals the
        write instead, unless the commit has been submitted, and waits for
        that task, which discards the write (see :meth:`_close_once`).
        """
        await self._close_once(self._discard_and_drain)

    async def _close_without_commit_after(self, error: BaseException) -> None:
        """Close the file without committing it after a step failed with ``error``.

        A cancellation of the cleanup while ``error`` is itself a
        cancellation raises ``error``, so that the first cancellation, with
        its message, reaches the caller; otherwise the caller re-raises
        ``error``. A cancellation of the cleanup while ``error`` is another
        error raises the cancellation.

        In the owner of the final phase, it keeps the failure that the
        cancellation masks for the closes that wait for it (see
        :meth:`_failure_masked_by_cancellation`): ``error`` if the cleanup
        is cancelled, or, if ``error`` is a cancellation, the failure of a
        request of the write that no step raised, which the discard would
        drop. That is the failure itself if it has not been raised yet, and
        otherwise an :class:`~pyathena.filesystem.s3_writer.S3MultipartStateError`
        that describes it.

        Args:
            error: The error that stopped the step.

        Raises:
            asyncio.CancelledError: ``error``, or a cancellation of the
                cleanup while ``error`` is another error.
        """
        # Only a step of the owner, whose phase publishes it; the phase of a
        # close without commit that this call starts ends within it.
        owner = self._closing_task is asyncio.current_task()
        session = self._session
        if (
            owner
            and isinstance(error, asyncio.CancelledError)
            and session is not None
            and session.state is _S3WriteState.FAILED
        ):
            try:
                # Raises the recorded failure, as a write does.
                with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                    session.check()
            except Exception as e:
                self._masked_failure = e
        try:
            await self._close_without_commit()
        except asyncio.CancelledError:
            if isinstance(error, asyncio.CancelledError):
                raise error from None
            if owner and isinstance(error, Exception):
                self._masked_failure = error
            raise

    async def _discard_and_drain(self) -> None:
        """Discard the write and wait for the requests; see :meth:`_close_without_commit`."""
        cancellation: asyncio.CancelledError | None = None
        try:
            if self._begin_close_without_commit():
                # Tracked before it is queued, so that the drain below waits
                # for it also after a cancellation of this task.
                discard: Future[None] = Future()
                self._discard_future = discard
                self.fs._thread_pool.submit_to(discard, self._discard)
                self._queued.add(discard)
                await self.fs._thread_pool.wait_shielded(discard)
        except asyncio.CancelledError as e:
            cancellation = e
            raise
        finally:
            # A commit that was scheduled before runs on, and is waited for.
            await self._drain(cancellation)

    def _close_without_commit_blocking(self) -> None:
        """Close the file without committing it; blocks.

        The blocking counterpart of :meth:`_close_without_commit`, for a file
        that nobody awaits, such as one opened for a cancelled
        :meth:`AioS3FileSystem.open_async`.
        """
        if self.closed:
            return
        try:
            if self._begin_close_without_commit():
                self._discard()
        finally:
            self._requests.shutdown(wait=False)

    def _begin_close_without_commit(self) -> bool:
        """Mark the file closed, drop the buffered data, and begin the abort.

        The part of :meth:`_close_without_commit` and
        :meth:`_close_without_commit_blocking` that runs before the discard.
        The abort begins here, so that the creation and the running parts stop
        even while they hold every thread of the request pool, ahead of
        :meth:`_discard`.

        Returns:
            Whether the caller has to discard the write; see
            :meth:`_S3WriteSession.begin_abort`. False for a file without a
            write session, and once the commit has been submitted (see
            :meth:`_commit_submitted`).
        """
        self.closed = True
        self.buffer = None
        return (
            self._session is not None
            and not self._commit_submitted()
            and self._session.begin_abort()
        )

    def _commit_submitted(self) -> bool:
        """Whether the commit of the write has been handed to a thread.

        Such a commit owns the outcome of the write: it completes the write,
        or aborts its multipart upload itself if the completion fails (see
        :meth:`_complete_upload`), so nothing else aborts it, also when that
        abort fails. A commit that was cancelled before it started does not
        count.

        Returns:
            Whether the commit has been queued, has started, or has ended.
        """
        commit = self._commit_future
        return (
            commit is not None
            and not commit.cancelled()
            and (commit in self._queued or commit.running() or commit.done())
        )

    def _seal(self) -> None:
        """Begin the abort of a write that may still submit parts, without blocking.

        For a close without commit, or a failed flush, while another task
        owns the final phase of the file: the owner finds the write sealed at
        its next step, which raises, and closes the file without committing
        it, which finishes the abort (see :meth:`_close_once`). Does nothing
        once the commit has been submitted, or once the write can no longer
        submit parts, such as after a failure or while it is being aborted,
        so that an abort is begun by one owner only.
        """
        session = self._session
        if (
            session is not None
            and not self._commit_submitted()
            and session.state in (_S3WriteState.IDLE, _S3WriteState.CREATING, _S3WriteState.ACTIVE)
        ):
            session.begin_abort()

    async def _initiate_upload(self) -> None:
        if not self.append_block and self.tell() < self.blocksize:
            return
        session = cast(_S3WriteSession, self._session)
        path = S3Path(self.bucket, self.key)
        try:
            # See S3File._initiate_upload.
            with self.fs._evicting_stale(path):
                session.start()
                await self._wait_ready()
                # Raises the failure of the creation.
                session.check()
                self.fs._invalidate_upload_listings(path)
                if self.append_block:
                    size = self._append_size
                    whole_source = size <= self.fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE
                    for part_number, range_ in session.iter_copy_parts(size):
                        # The part copies count toward max_workers, as the
                        # parts do.
                        await self._wait_ready()
                        session.submit_copy(part_number, path, None if whole_source else range_)
        except BaseException as e:
            # A creation that has started may still create an upload, which
            # the abort waits for.
            await self._close_without_commit_after(e)
            raise

    async def _upload_chunk(self, final: bool = False) -> bool:
        """Upload the buffered data as parts of the multipart upload.

        See :meth:`S3File._upload_chunk`; a write waits for a part in flight
        without blocking the event loop.

        Args:
            final: Whether this is the last flush of the file, after which
                the upload is committed.

        Returns:
            Whether the buffer is reset afterwards.

        Raises:
            BaseException: The error of a request of the write that failed
                before a part is submitted.
            ValueError: If the data needs more parts than a multipart upload
                allows.
        """
        if not self.append_block and self.tell() < self.blocksize:
            # Smaller than a block: uploaded with PutObject by the commit.
            if final:
                await self._commit()
            return not final
        session = cast(_S3WriteSession, self._session)
        buffer = cast(BytesIO, self.buffer)
        buffer.seek(0)
        try:
            # See S3File._upload_chunk.
            with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                for part_number, data in session.iter_parts(buffer):
                    # Otherwise the parts waiting for a thread pile up in memory.
                    await self._wait_ready()
                    session.submit_part(part_number, data)
        except BaseException as e:
            await self._close_without_commit_after(e)
            raise
        if final:
            await self._commit()
        return not final

    async def _wait_ready(self) -> None:
        """Wait until another part may be submitted, without blocking the event loop.

        A cancellation of the waiting task cancels only its own wait. The
        write is checked again every second, as
        :meth:`_S3WriteSession.wait_ready` does, in case an interrupt stopped
        the change that would have resolved the wait before it resolved it.
        See :meth:`_S3WriteSession.ready`.
        """
        session = cast(_S3WriteSession, self._session)
        while True:
            waiter = session.ready()
            if waiter.done():
                return
            wait = asyncio.wrap_future(waiter)
            try:
                done, _ = await asyncio.wait([wait], timeout=_RECHECK_INTERVAL)
            finally:
                # Cancels the waiter unless it has resolved, also when this
                # task is cancelled.
                wait.cancel()
            if done:
                return

    async def _commit(self) -> None:
        """Commit the written data in a thread of the file.

        The commit is reserved before it is queued, so that a cancellation
        of the waiting task, also while the commit waits for a thread, does
        not abort it. If an interrupt stops the queuing, the reservation is
        withdrawn unless the commit has taken it, and the file is closed
        without committing it, so that the multipart upload is aborted
        instead of left incomplete. See :meth:`_complete_upload`.

        Raises:
            BaseException: The error of a request of the write that failed
                before the commit is reserved, or an error that stopped the
                queuing of the commit, after which the file is closed without
                committing it.
        """
        session = cast(_S3WriteSession, self._session)
        # Tracked before it is queued, so that close() also waits for a
        # commit that an interrupt of the queuing has let start.
        commit: Future[None] = Future()
        self._commit_future = commit
        try:
            # The failure of a part that begin_complete() raises.
            with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                session.begin_complete()
            # Passed, as closing the file without committing it drops the buffer.
            self.fs._thread_pool.submit_to(
                commit, self._complete_upload, cast(BytesIO, self.buffer)
            )
            self._queued.add(commit)
        except BaseException as e:
            if commit.cancel():
                # Not started, and now never: a commit that was queued by a
                # submission that an interrupt stopped finds itself cancelled.
                session.withdraw_complete()
            await self._close_without_commit_after(e)
            raise
        await self.fs._thread_pool.wait_shielded(commit)

    def _complete_upload(self, buffer: BytesIO) -> None:
        """Upload or complete the written data; blocks, and runs in a thread.

        Creates an empty object if nothing was written, uploads the buffered
        data with PutObject if no multipart upload was started, and otherwise
        completes the multipart upload once its parts have been uploaded,
        aborting it if a part or the completion fails (see :meth:`_discard`).
        A failed part is raised as soon as it fails, without waiting for the
        parts before it. Invalidates the cache of the path once the commit
        request has started to be sent, as :meth:`S3File.commit` does.

        Args:
            buffer: The buffered data that no part has uploaded.

        Raises:
            FileExistsError: If an object was created at the path after the
                file was opened in exclusive-create mode.
        """
        session = cast(_S3WriteSession, self._session)
        path = S3Path(self.bucket, self.key)
        # See S3File.commit.
        try:
            with self.fs._evicting_stale(path):
                if not session.multipart:
                    body = None
                    if self.tell():
                        buffer.seek(0)
                        body = buffer.read()
                    # None writes an empty object.
                    session.put(body)
                else:
                    try:
                        session.complete()
                    except BaseException:
                        self._discard()
                        raise
        finally:
            if session.commit_attempts != self._invalidated_commit_attempts:
                # See S3File._commit.
                self.fs._invalidate(path)
                self._invalidated_commit_attempts = session.commit_attempts

    def _discard(self) -> None:
        """Discard the write, and abort its multipart upload, if any; blocks.

        Runs in a thread. See :meth:`_S3WriteSession.abort`. A failure is
        logged instead of raised, so that it does not mask the error that the
        caller is handling, also when no task waits for the abort any more.
        """
        session = cast(_S3WriteSession, self._session)
        discarded = session.state is _S3WriteState.ABORTED
        try:
            session.abort()
        except Exception:
            upload_id = cast(S3MultipartUpload, session.upload).upload_id
            _logger.exception(
                f"Failed to abort multipart upload {upload_id} to s3://{self.bucket}/{self.key}."
            )
        finally:
            # Unless the write was already discarded, or is committed
            # instead, as the abort then sends nothing.
            if (
                session.multipart
                and not discarded
                and session.state not in (_S3WriteState.COMPLETING, _S3WriteState.COMPLETED)
            ):
                self.fs._invalidate_upload_listings(S3Path(self.bucket, self.key))

    async def _fetch_range(self, start: int, end: int) -> bytes:
        """Read a byte range of the object with parallel range requests.

        The range is clamped to the size of the object, and split into ranges
        of the block size (see :meth:`S3FileTarget.read_ranges`), read at most
        ``max_workers`` at once in the request pool of the filesystem. When a
        read fails, the reads that have not started are cancelled, the
        running ones make no further attempt, and its error is raised once
        they have ended, as :meth:`S3File._fetch_range` does; a cancellation
        does the same. Once an enclosing stop scope is stopped, no further
        request is sent, as with ``S3File`` (see
        :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`).

        Args:
            start: The offset of the first byte to read.
            end: The offset to stop reading at (exclusive).

        Returns:
            The bytes read, empty if the clamped range is empty.

        Raises:
            RuntimeError: In a forked child process of the process that
                opened the file.
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        self._check_process()
        target = cast(S3FileTarget, self._target)
        ranges = target.read_ranges(start, end, self.blocksize, self.max_workers)
        if not ranges:
            return b""
        read = functools.partial(
            target._read_range, self.fs._sync_fs, **self._get_request_kwargs("get_object")
        )
        # Not kept by a variable of this frame, which the traceback of a
        # cancellation keeps (F5).
        return b"".join(cast(list[bytes], (await self._requests.map_async(read, ranges)).outcomes))

    @override
    def __reduce__(self) -> tuple[Any, ...]:
        """Reopen the file, when it is unpickled, as a file of the same class.

        As :meth:`S3File.__reduce__`: the reopened file reads the same object
        from the same position, with the same filesystem, block size,
        ``max_workers``, and parameters. Unpickling it looks up the object,
        which can send a request and block; in a coroutine, unpickle it in a
        thread, such as with ``asyncio.to_thread()``.

        Returns:
            The reopening function and its arguments.

        Raises:
            RuntimeError: If the file is open for writing.
        """
        if self.mode != "rb":
            raise RuntimeError("Pickling a writeable file is not supported")
        options = {"block_size": self.blocksize, "size": self.size, "max_workers": self.max_workers}
        return type(self)._reopen, (self.fs, self.path, self.loc, options, self.kwargs)

    @classmethod
    def _reopen(
        cls,
        fs: AioS3FileSystem,
        path: str,
        loc: int,
        options: dict[str, Any],
        kwargs: dict[str, Any],
    ) -> AioS3StreamedFile:
        """Open a file for reading again, as :meth:`__reduce__` returns it.

        Args:
            fs: The filesystem of the file.
            path: The path of the file.
            loc: The position of the file.
            options: The block size, size, and ``max_workers`` of the file.
            kwargs: The parameters of the requests of the file.

        Returns:
            The file, at the position.
        """
        file = cls(fs, path, "rb", **options, **kwargs)
        if loc > 0:
            file.seek(loc)
        return file

    def _unsupported(self, *args: Any, **kwargs: Any) -> NoReturn:
        """Not supported, since a read and a write are coroutines.

        Raises:
            io.UnsupportedOperation: Always; use ``await read()`` or
                ``await write()``.
        """
        raise UnsupportedOperation(
            "AioS3StreamedFile reads and writes only with 'await read()' and "
            "'await write()': its line and buffer reads, writelines(), and "
            "iteration are not supported."
        )

    readinto = readinto1 = readuntil = readline = readlines = __next__ = writelines = _unsupported
