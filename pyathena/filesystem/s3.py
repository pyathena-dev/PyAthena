"""fsspec filesystem and file implementations for Amazon S3."""

from __future__ import annotations

import _thread
import atexit
import contextlib
import contextvars
import functools
import gc
import logging
import mimetypes
import os.path
import sys
import threading
import warnings
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping
from concurrent.futures import CancelledError
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import datetime
from glob import has_magic
from io import (
    BufferedIOBase,
    BufferedRandom,
    BufferedReader,
    BufferedWriter,
    BytesIO,
    FileIO,
    TextIOWrapper,
)
from stat import S_ISDIR, S_ISREG
from typing import TYPE_CHECKING, Any, BinaryIO, ClassVar, cast

from boto3 import Session
from botocore import UNSIGNED
from botocore.client import BaseClient, Config
from fsspec import AbstractFileSystem
from fsspec.callbacks import _DEFAULT_CALLBACK, Callback
from fsspec.compression import compr
from fsspec.config import apply_config
from fsspec.core import get_compression
from fsspec.implementations.local import LocalFileSystem, make_path_posix, trailing_sep
from fsspec.spec import AbstractBufferedFile
from fsspec.utils import check_contained, isfilelike, other_paths, stringify_path, tokenize

from pyathena.filesystem.s3_cache import S3ListingCache
from pyathena.filesystem.s3_core import S3Core, S3MultipartCopyPlan
from pyathena.filesystem.s3_errors import S3ClientError
from pyathena.filesystem.s3_executor import (
    ItemT,
    S3Executor,
    S3MapResult,
    S3ThreadPool,
    T,
    _S3PoolScope,
)
from pyathena.filesystem.s3_object import (
    S3CompleteMultipartUpload,
    S3DeleteBatch,
    S3DeleteResult,
    S3Metadata,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3Object,
    S3ObjectType,
    S3ObjectVersion,
)

# Importable from here, as it was before the directory entries moved to S3Object.
from pyathena.filesystem.s3_object import S3StorageClass as S3StorageClass
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_path_pairing import S3PathPairing
from pyathena.filesystem.s3_retry import (
    RetryPolicy,
    S3RetryConfig,
    raise_if_stopped,
    unstoppable_retries,
)
from pyathena.filesystem.s3_writer import (
    _RECHECK_INTERVAL,
    S3WriteSession,
    S3WriteState,
    S3WriteStateError,
)
from pyathena.filesystem.util import override, user_agent_extra

if TYPE_CHECKING:
    from fsspec.dircache import DirCache

_logger = logging.getLogger(__name__)


# The message of the TypeError that a filesystem with an injected client, and
# the files that it opens for reading, raise when they are pickled.
_UNPICKLABLE_CLIENT_MESSAGE = (
    "{cls} built with client= cannot be pickled, as its boto3 client "
    "cannot be. To pickle it, for example to send it to Dask, Ray, or multiprocessing "
    "workers, build it from s3fs-style arguments such as profile=, region_name=, or "
    "key=, secret=, and token=."
)
# The TypeError of the connection argument, which the filesystems no longer take.
_CONNECTION_REMOVED_MESSAGE = (
    "{cls} no longer takes the connection argument. Use "
    "pyathena.fs.s3_filesystem(connection, {cls}), or pass client=connection.s3_client "
    "and retry_config=connection.retry_config."
)

# Whether the cyclic garbage collector runs in a thread, and the closes of
# files that it handed over (S3File._track_collection).
_collecting = threading.local()

# The ends of the closes that run in threads of the _thread module, with the
# files that they close, which an exit waits for
# (S3File._wait_for_handed_over_closes), and whether it has.
_handed_over_closes: dict[threading.Event, S3File] = {}
_handed_over_closes_waited = False

# The keyword arguments of the expansion of paths, which are not request
# parameters: those that _expand_unversioned(), glob() (also fsspec's) and
# _find_paths() take or pop. A new one belongs here, or cat() sends it with
# GetObject.
_EXPANSION_KWARGS = frozenset(
    {"assume_literal", "detail", "maxdepth", "prefix", "refresh", "withdirs"}
)


class CompressedBuffer(BytesIO):
    """An in-memory buffer of data compressed with a codec of fsspec.

    The buffer keeps its data when it is closed, as some codecs, such as
    the ``zstandard`` stream writer, close the file that they write to.
    """

    @override
    def close(self) -> None:
        """Do nothing, so that the data can still be read after a codec closes the buffer."""

    @classmethod
    def compress(cls, value: bytes | bytearray | memoryview, compression: str) -> bytes:
        """Compress a value with a codec of fsspec.

        Args:
            value: The bytes to compress.
            compression: Name of a codec in ``fsspec.compression.compr``.

        Returns:
            The compressed bytes.

        Raises:
            ValueError: If the codec is not supported.
        """
        if compression not in compr:
            raise ValueError(f"Compression type {compression} not supported")
        if isinstance(value, memoryview) and not value.c_contiguous:
            # Codecs cannot compress a non-contiguous memoryview.
            value = value.tobytes()
        buffer = cls()
        with compr[compression](buffer, mode="w") as f:
            f.write(value)
        return buffer.getvalue()


class S3CompressedFile(BufferedIOBase):
    """A file of ``open()`` that reads or writes its object through a codec of fsspec.

    The stream of a codec does not close the file that it reads from or
    writes to. Closing this closes the stream and then the file, which
    commits a written file, unless the file belongs to a transaction, which
    commits it afterwards. If closing the stream of a written file fails,
    the file is discarded instead, so that no object is committed without
    the end of its compressed data. Other attributes are those of the
    stream.

    Args:
        stream: The stream of the codec, which reads from or writes to the
            file. The streams of the codecs share no common base class.
        file: The file of the object.
    """

    def __init__(self, stream: Any, file: S3File) -> None:
        """Initialize the file.

        Args:
            stream: The stream of the codec, which reads from or writes to
                the file.
            file: The file of the object.
        """
        super().__init__()
        self._stream = stream
        self._file = file
        self._closed = False

    @classmethod
    def open(cls, file: S3File, compression: str) -> S3CompressedFile:
        """Read or write a file through a codec of fsspec.

        Args:
            file: The file of the object, opened in a binary mode.
            compression: Name of a codec in ``fsspec.compression.compr``.

        Returns:
            The file that reads or writes through the codec.
        """
        try:
            stream = compr[compression](file, mode=file.mode[0])
        except BaseException:
            cls._release(file)
            raise
        return cls(stream, file)

    @property
    def file(self) -> S3File:
        """The file of the object, which the codec reads from or writes to."""
        return self._file

    @property
    @override
    def closed(self) -> bool:
        return self._closed

    @override
    def close(self) -> None:
        if self._closed:
            # Waits for a close of the file that was handed over to another
            # thread (see S3File.close()).
            self._file.close()
            return
        self._closed = True
        try:
            self._stream.close()
        except BaseException:
            self._release(self._file)
            raise
        self._file.close()

    @override
    def __del__(self) -> None:
        """Close nothing when the file is finalized without having been closed.

        The stream of the codec and the file of the object are finalized
        themselves, as without this file: the stream writes the end of the
        compressed data, and the file, which commits the data then, hands
        its close over to another thread where a wait could last forever,
        such as during a garbage collection or in a thread of an
        :class:`S3ThreadPool` (see :meth:`S3File.__del__`). Closing them
        here, as ``IOBase`` does, would close the file in this thread.
        """

    @staticmethod
    def _release(file: S3File) -> None:
        """Release a file whose codec failed: close it, or discard it if it is written.

        A failure is logged instead of raised, so that it does not mask the
        error of the codec.

        Args:
            file: The file of the object.
        """
        try:
            if "r" in file.mode:
                file.close()
            else:
                file.discard()
        except Exception:
            _logger.exception(f"Failed to release s3://{file.path}.")

    @override
    def readable(self) -> bool:
        return bool(self._stream.readable())

    @override
    def writable(self) -> bool:
        return bool(self._stream.writable())

    @override
    def seekable(self) -> bool:
        return bool(self._stream.seekable())

    @override
    def read(self, *args: Any, **kwargs: Any) -> bytes:
        # Passes the arguments of a codec, whose names differ, such as `n` of
        # zipfile.ZipExtFile.read().
        return cast(bytes, self._stream.read(*args, **kwargs))

    @override
    def read1(self, *args: Any, **kwargs: Any) -> bytes:
        read1 = getattr(self._stream, "read1", None) or self._stream.read
        return cast(bytes, read1(*args, **kwargs))

    @override
    def readline(self, *args: Any, **kwargs: Any) -> bytes:
        return cast(bytes, self._stream.readline(*args, **kwargs))

    @override
    def readinto(self, buffer: Any) -> int:
        return cast(int, self._stream.readinto(buffer))

    @override
    def write(self, data: Any) -> int:
        return cast(int, self._stream.write(data))

    @override
    def flush(self, *args: Any, **kwargs: Any) -> None:
        # Passes the arguments of a codec, such as the mode of GzipFile.flush().
        self._stream.flush(*args, **kwargs)

    @override
    def seek(self, offset: int, whence: int = 0) -> int:
        return cast(int, self._stream.seek(offset, whence))

    @override
    def tell(self) -> int:
        return cast(int, self._stream.tell())

    def __getattr__(self, name: str) -> Any:
        """Look up the other attributes on the stream of the codec.

        Args:
            name: The name of the attribute.

        Returns:
            The attribute of the stream.

        Raises:
            AttributeError: If the stream has no such attribute.
        """
        if name in {"_stream", "_file", "_closed"}:
            # Not set yet, such as during initialization.
            raise AttributeError(name)
        return getattr(self._stream, name)


class _S3LockedCallback(Callback):
    """A progress callback whose uses, and those of its branches, are serialized.

    The per-object calls of a batch operation run in parallel threads and
    update the callback of the operation and the branches that it creates.
    fsspec does not require a callback to be thread-safe, nor its branches to
    be independent of it, so every use goes through one lock.

    Args:
        callback: The callback of the operation, or a branch of it.
        lock: The lock of the operation.
    """

    def __init__(self, callback: Callback, lock: threading.Lock) -> None:
        super().__init__()
        self._callback = callback
        self._lock = lock

    def __enter__(self) -> _S3LockedCallback:
        """Enter the callback.

        Returns:
            This callback, or a proxy of the callback that the wrapped one
            returned from ``__enter__()``, if that is another one.
        """
        with self._lock:
            entered = self._callback.__enter__()
        if entered is self._callback:
            return self
        return _S3LockedCallback(entered, self._lock)

    def __exit__(self, *exc_args: Any) -> Any:
        """Exit the callback.

        Args:
            *exc_args: The exception of the block, if any.

        Returns:
            What the callback's ``__exit__()`` returns.
        """
        with self._lock:
            return self._callback.__exit__(*exc_args)

    def close(self) -> None:
        """Close the callback."""
        with self._lock:
            self._callback.close()

    def branched(self, path_1, path_2, **kwargs) -> Callback:
        """Return a branch of the callback for the transfer of one file.

        Args:
            path_1: The source of the transfer.
            path_2: The destination of the transfer.
            **kwargs: Passed to the callback's ``branched()``.

        Returns:
            The branch, whose uses take the lock of this callback.
        """
        with self._lock:
            return _S3LockedCallback(self._callback.branched(path_1, path_2, **kwargs), self._lock)

    def set_size(self, size) -> None:
        """Set the size of the callback.

        Args:
            size: The total.
        """
        with self._lock:
            self._callback.set_size(size)

    def absolute_update(self, value) -> None:
        """Set the progress of the callback.

        Args:
            value: The progress.
        """
        with self._lock:
            self._callback.absolute_update(value)

    def relative_update(self, inc=1) -> None:
        """Advance the progress of the callback.

        Args:
            inc: The increment.
        """
        with self._lock:
            self._callback.relative_update(inc)

    def call(self, hook_name=None, **kwargs) -> Any:
        """Run the hooks of the callback.

        Args:
            hook_name: The hook to run, or None for all of them.
            **kwargs: Passed to the hooks.

        Returns:
            What the callback's ``call()`` returns.
        """
        with self._lock:
            return self._callback.call(hook_name, **kwargs)


class _S3TreeListing:
    """The listings of one ``tree()`` of an ``S3FileSystem``.

    fsspec's ``tree()`` lists each directory with ``ls()`` of its name, which
    a version ID query or an empty segment at the end of the name changes.
    This object runs fsspec's ``tree()`` in place of the filesystem: a
    directory that a listing of the same ``tree()`` returned is listed by
    its key prefix (see :meth:`S3Object.listing_prefix`), and any
    other path with ``ls()``.
    """

    def __init__(self, fs: S3FileSystem, root: str, path: S3Path | None) -> None:
        """Initialize the listings with no listed directory.

        Args:
            fs: The filesystem to list.
            root: The name of the root of the tree, as its first line prints it.
            path: The root, as the entry of the filesystem converted it, or
                None for the root of the filesystem.
        """
        self._fs = fs
        self._root = root
        self._path = path
        self._directories: dict[str, S3Object] = {}

    def ls(self, path: str, detail: bool = True) -> list[S3Object]:
        """List a path as ``S3FileSystem.ls(detail=True)`` does.

        Args:
            path: The path, or the name of a directory listed before.
            detail: Unused; the entries are always returned, as fsspec's
                ``tree()`` asks for them.

        Returns:
            A new list of the entries, which fsspec's ``tree()`` sorts in place.
        """
        target: S3Object | S3Path | None = self._directories.get(path)
        if target is None:
            # The root by its converted path; any other path is the name of a
            # file, which fsspec's tree() does not list.
            target = self._path if path == self._root else self._fs._lookup_path_or_root(path)
        files = list(self._fs._walk_listing(target))
        for f in files:
            if f.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
                self._directories[f.name] = f
        return files

    def tree(self, **kwargs: Any) -> str:
        """Run fsspec's ``tree()`` with these listings.

        Args:
            **kwargs: The arguments of ``tree()``.

        Returns:
            The tree as a string.
        """
        return cast(str, AbstractFileSystem.tree(self, **kwargs))


class S3FileSystem(AbstractFileSystem):
    """A filesystem interface for Amazon S3 that implements the fsspec protocol.

    This class provides a file-system like interface to Amazon S3, allowing you to
    use familiar file operations (ls, open, cp, rm, etc.) with S3 objects. It's
    designed to be compatible with s3fs while offering PyAthena-specific optimizations.

    The filesystem supports standard S3 operations including:

    - Listing objects and directories
    - Reading and writing files
    - Copying and moving objects
    - Reading and writing object metadata, tags, and canned ACLs
    - Multipart uploads for large files, including management of
      incomplete uploads
    - Version-aware reads and object version listing (see ``version_aware``)
    - Creating and removing buckets (disabled by default; see
      ``allow_bucket_creation`` / ``allow_bucket_deletion``)
    - Various S3 storage classes and encryption options
    - Translating S3 error responses into standard Python exceptions
      (e.g., ``404`` -> ``FileNotFoundError``, ``403`` -> ``PermissionError``)

    Attributes:
        allow_bucket_creation: Whether mkdir/makedirs may create buckets.
            Defaults to False.
        allow_bucket_deletion: Whether rmdir may delete buckets.
            Defaults to False.
        version_aware: Whether reads pin the object version observed at
            open time and ls may list all versions. Requires the
            s3:GetObjectVersion / s3:ListBucketVersions permissions.
            Defaults to False.

    Example:
        >>> from pyathena.filesystem.s3 import S3FileSystem
        >>> fs = S3FileSystem()
        >>>
        >>> # List objects in a bucket
        >>> files = fs.ls('s3://my-bucket/data/')
        >>>
        >>> # Read a file
        >>> with fs.open('s3://my-bucket/data/file.csv', 'r') as f:
        ...     content = f.read()
        >>>
        >>> # Write a file
        >>> with fs.open('s3://my-bucket/output/result.txt', 'w') as f:
        ...     f.write('Hello, S3!')
        >>>
        >>> # Copy files
        >>> fs.cp('s3://source-bucket/file.txt', 's3://dest-bucket/file.txt')

    Note:
        This filesystem is used internally by PyAthena for handling query results
        stored in S3, but can also be used independently for S3 file operations.
    """

    DEFAULT_BLOCK_SIZE: int = 5 * 2**20  # 5MiB

    protocol = ("s3", "s3a")
    # The boto3 session arguments of the client that the filesystem builds.
    _SESSION_PASSING_ARGS: ClassVar[frozenset[str]] = frozenset(
        {
            "aws_access_key_id",
            "aws_secret_access_key",
            "aws_session_token",
            "region_name",
            "botocore_session",
            "profile_name",
        }
    )
    # The arguments of ``Session.client()`` taken from ``client_kwargs``.
    _CLIENT_PASSING_ARGS: ClassVar[frozenset[str]] = frozenset(
        {
            "aws_access_key_id",
            "aws_secret_access_key",
            "aws_session_token",
            "api_version",
            "use_ssl",
            "verify",
            "endpoint_url",
            "region_name",
            "config",
        }
    )
    # The arguments from which the filesystem builds its client, which an
    # injected client (``client``) does not take.
    _CLIENT_BUILDING_ARGS: ClassVar[frozenset[str]] = _SESSION_PASSING_ARGS | {
        "key",
        "username",
        "secret",
        "password",
        "token",
        "profile",
        "anon",
        "use_ssl",
        "endpoint_url",
        "connect_timeout",
        "read_timeout",
        "client_kwargs",
        "config_kwargs",
    }

    def __init__(
        self,
        *,
        default_block_size: int | None = None,
        default_cache_type: str | None = None,
        max_workers: int | None = None,
        s3_additional_kwargs=None,
        allow_bucket_creation: bool = False,
        allow_bucket_deletion: bool = False,
        version_aware: bool = False,
        batch_size: int | None = None,
        client: BaseClient | None = None,
        retry_config: RetryPolicy | None = None,
        **kwargs,
    ) -> None:
        """Create a filesystem for Amazon S3.

        The filesystem sends its requests with the boto3 S3 client given as
        ``client``, or with a client that it builds from s3fs-compatible
        arguments in ``kwargs``. :func:`pyathena.fs.s3_filesystem`
        creates one with the S3 client and retry policy of a PyAthena
        connection. All arguments are keyword arguments.

        Args:
            default_block_size: The block size for reads and writes; defaults to
                ``DEFAULT_BLOCK_SIZE``.
            default_cache_type: The fsspec cache type for reads, the name of a
                cache in ``fsspec.caching.caches``; defaults to ``"bytes"``. The
                available names depend on the installed fsspec version. Common
                ones are ``"none"``, which keeps nothing and requests the bytes
                of each read; ``"bytes"``, which reads one block beyond each
                read and keeps one contiguous range; ``"readahead"``, which
                reads one block beyond each read and keeps only the last range
                read; ``"blockcache"``, which requests whole blocks and keeps
                the most recently used ones; and ``"background"``, which is like
                ``"blockcache"`` and also reads the next block in a thread.
            max_workers: The number of threads of the request pool of the
                filesystem, which its files and parallel operations share,
                and the default number of parallel requests of a file. If
                None, the ``max_pool_connections`` of the S3 client (10
                unless configured). A client that the filesystem builds gets
                ``max_pool_connections`` from ``max_workers`` unless
                ``config_kwargs`` sets it; the connection pool of a given
                ``client`` keeps its size.
            s3_additional_kwargs: Extra arguments for the object requests of
                ``open()``, ``pipe_file()`` and ``put_file()``. Their
                authorization parameters (``RequestPayer``,
                ``ExpectedBucketOwner`` and ``SSECustomer*``) are sent with
                every request, listings and copies included; a copy also
                sends them for its source (``ExpectedSourceBucketOwner`` and
                ``CopySourceSSECustomer*``). Each request receives those that
                its operation accepts, and the parameters of a call take
                precedence.
            allow_bucket_creation: Whether ``mkdir``/``makedirs`` may create a
                bucket.
            allow_bucket_deletion: Whether ``rmdir`` may delete a bucket.
            version_aware: Whether reads pin the object version observed at open
                time.
            batch_size: The number of per-object calls of a batch operation
                (``cat``, ``get``, ``put``, ``copy``, and the like) that run at
                once, and of DeleteObjects requests of ``rm``, unless the call
                gives its own. None or -1 is ``max_workers``.
            client: The boto3 S3 client that the filesystem sends its requests
                with. The filesystem does not close it. A filesystem with a
                given client cannot be pickled.
            retry_config: The retry policy of the requests, such as an
                :class:`~pyathena.filesystem.s3_retry.S3RetryConfig` or a
                :class:`pyathena.util.RetryConfig`; defaults to
                ``S3RetryConfig()``. A policy with the default ``exceptions``
                also retries the transient S3 error codes
                (:attr:`~pyathena.filesystem.s3_core.S3Core.RETRY_ERROR_CODES`).
            **kwargs: Passed to ``fsspec.AbstractFileSystem``; without
                ``client``, also s3fs-compatible client arguments.
                ``requester_pays=True`` sends requester-pays requests with the
                operations that accept ``RequestPayer``.

        Raises:
            ValueError: If ``batch_size`` is neither positive, -1, nor None.
            TypeError: If ``connection`` is given, or ``client`` with an
                argument from which the filesystem builds a client, such as
                ``key``, ``profile``, ``anon``, ``endpoint_url``,
                ``client_kwargs``, or ``region_name``, other than one that
                fsspec's configuration supplies.
        """
        self._reject_connection(type(self), kwargs)
        super().__init__(**kwargs)
        self.batch_size = self._check_batch_size(batch_size)
        self._check_injected_client(type(self), client, kwargs)
        self._client_injected = client is not None
        if client is None:
            client = self._get_client_compatible_with_s3fs(max_workers=max_workers, **kwargs)
        self.default_block_size = (
            default_block_size if default_block_size else self.DEFAULT_BLOCK_SIZE
        )
        self.default_cache_type = default_cache_type if default_cache_type else "bytes"
        # The requests of the files and parallel operations of the
        # filesystem run in this pool, at most max_workers at once.
        self._request_pool = S3ThreadPool(
            max_workers if max_workers is not None else client.meta.config.max_pool_connections
        )
        self.max_workers: int = self._request_pool.max_workers
        self.s3_additional_kwargs = s3_additional_kwargs if s3_additional_kwargs else {}
        self.allow_bucket_creation = allow_bucket_creation
        self.allow_bucket_deletion = allow_bucket_deletion
        self.version_aware = version_aware

        requester_pays = kwargs.pop("requester_pays", False)
        # The parameters that authorize the access to the objects, sent with
        # every request that accepts them, and with a copy for its source.
        request_kwargs = S3Core.authorization_params(self.s3_additional_kwargs)
        if requester_pays:
            request_kwargs.setdefault("RequestPayer", "requester")
        self._core = S3Core(
            client,
            retry_config=retry_config if retry_config is not None else S3RetryConfig(),
            request_kwargs={**request_kwargs, **S3Core.copy_from_source_params(request_kwargs)},
        )

    @staticmethod
    def _reject_connection(
        filesystem_class: type[AbstractFileSystem], kwargs: Mapping[str, Any]
    ) -> None:
        """Reject the removed ``connection`` argument before anything else is checked.

        Unknown arguments are passed to fsspec without an error, so without this
        the filesystem would build its own client in place of the connection's.
        ``AioS3FileSystem`` checks its arguments with it too.

        Args:
            filesystem_class: The class of the filesystem being created, whose
                name and factory call the error shows.
            kwargs: The keyword arguments of the filesystem.

        Raises:
            TypeError: If ``connection`` is given, even as None.
        """
        if "connection" in kwargs:
            raise TypeError(_CONNECTION_REMOVED_MESSAGE.format(cls=filesystem_class.__name__))

    @classmethod
    def _check_injected_client(
        cls,
        filesystem_class: type[AbstractFileSystem],
        client: BaseClient | None,
        kwargs: Mapping[str, Any],
    ) -> None:
        """Reject the arguments that conflict with an injected client.

        ``AioS3FileSystem`` checks its arguments with it too.

        Args:
            filesystem_class: The class of the filesystem being created, whose
                fsspec configuration applies.
            client: The ``client`` argument.
            kwargs: The other keyword arguments of the filesystem, merged with
                fsspec's configuration for the protocol.

        Raises:
            TypeError: If ``client`` is given with an argument from which the
                filesystem builds a client, other than one that fsspec's
                configuration supplies.
        """
        if client is not None:
            # The settings of fsspec's configuration for the protocol, such as
            # the FSSPEC_S3_* environment variables, apply to every filesystem
            # and are ignored instead.
            configured = apply_config(filesystem_class, {})
            building_args = sorted(
                k
                for k in cls._CLIENT_BUILDING_ARGS
                if kwargs.get(k) is not None and (k not in configured or kwargs[k] != configured[k])
            )
            if building_args:
                raise TypeError(
                    f"{', '.join(building_args)} cannot be combined with client, which the "
                    "filesystem uses as it is."
                )

    @override
    def __reduce__(self) -> tuple[Any, ...]:
        """Reduce the filesystem for pickling, as fsspec does.

        Returns:
            The reduction of ``fsspec.AbstractFileSystem``, which creates the
            filesystem again from its arguments.

        Raises:
            TypeError: If the filesystem was built with ``client``, whose
                boto3 client cannot be pickled.
        """
        if self._client_injected:
            raise TypeError(_UNPICKLABLE_CLIENT_MESSAGE.format(cls=type(self).__name__))
        return cast(tuple[Any, ...], super().__reduce__())

    @property
    def core(self) -> S3Core:
        """The typed S3 operations that the filesystem sends its requests with."""
        return self._core

    @property
    def dircache(self) -> DirCache:
        """The fsspec ``DirCache`` that holds the cached lookups and listings."""
        return self._listing_cache.dircache

    @dircache.setter
    def dircache(self, value: DirCache) -> None:
        """Replace the ``DirCache`` that holds the cached lookups and listings.

        Args:
            value: The new ``DirCache``.
        """
        listing_cache = getattr(self, "_listing_cache", None)
        if listing_cache is None:
            # fsspec's __init__ assigns the first one.
            self._listing_cache = S3ListingCache(value)
        else:
            listing_cache.dircache = value

    @property
    def request_kwargs(self) -> dict[str, Any]:
        """The parameters sent with every operation that accepts them.

        ``{"RequestPayer": "requester"}`` with ``requester_pays=True``, and
        the authorization parameters of ``s3_additional_kwargs``, also under
        the names of a copy source; see ``core.request_kwargs``.
        """
        return self._core.request_kwargs

    def close(self) -> None:
        """Release the threads of the request pool, which stays usable, once they are idle.

        See :meth:`S3ThreadPool.release()
        <pyathena.filesystem.s3_executor.S3ThreadPool.release>`. The calls in
        progress, including the requests of open files, run to their end, and
        a call after the release creates new threads.
        """
        self._request_pool.release()

    def __enter__(self) -> S3FileSystem:
        """Return the filesystem, whose threads the end of the block releases."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _get_client_compatible_with_s3fs(
        self, max_workers: int | None = None, **kwargs
    ) -> BaseClient:
        """Build a boto3 S3 client from s3fs-compatible constructor arguments.

        Accepts the constructor arguments that s3fs users pass through fsspec
        storage options — ``key``/``username``, ``secret``/``password``,
        ``token``, ``profile``, ``anon``, ``use_ssl``, ``endpoint_url``,
        ``connect_timeout``/``read_timeout``, and the ``client_kwargs`` /
        ``config_kwargs`` dictionaries — in addition to boto3 session
        arguments such as ``region_name`` and ``profile_name``. ``profile``
        is used as ``profile_name`` when ``profile_name`` is not given.

        Args:
            max_workers: The size of the request pool of the filesystem, which
                becomes the ``max_pool_connections`` of the client unless
                ``config_kwargs`` sets it; None keeps botocore's default.
            **kwargs: The filesystem constructor arguments.

        Returns:
            A boto3 S3 client configured from the arguments.
        """
        config_kwargs = deepcopy(kwargs.pop("config_kwargs", {}))
        client_kwargs = deepcopy(kwargs.pop("client_kwargs", {}))
        if max_workers is not None:
            config_kwargs.setdefault("max_pool_connections", max_workers)

        extra = config_kwargs.pop("user_agent_extra", None)
        if extra and user_agent_extra not in extra:
            extra = f"{user_agent_extra} {extra}"
        config_kwargs.update({"user_agent_extra": extra or user_agent_extra})
        if connect_timeout := kwargs.pop("connect_timeout", None):
            config_kwargs.update({"connect_timeout": connect_timeout})
        if read_timeout := kwargs.pop("read_timeout", None):
            config_kwargs.update({"read_timeout": read_timeout})

        use_ssl = kwargs.pop("use_ssl", None)
        if use_ssl is not None:
            client_kwargs.update({"use_ssl": use_ssl})
        if endpoint_url := kwargs.pop("endpoint_url", None):
            client_kwargs.update({"endpoint_url": endpoint_url})
        if kwargs.pop("anon", False):
            config_kwargs.update({"signature_version": UNSIGNED})
        else:
            creds = {
                key: value
                for key, value in {
                    "aws_access_key_id": kwargs.pop("key", kwargs.pop("username", None)),
                    "aws_secret_access_key": kwargs.pop("secret", kwargs.pop("password", None)),
                    "aws_session_token": kwargs.pop("token", None),
                }.items()
                if value is not None
            }
            kwargs.update(creds)
            client_kwargs.update(creds)
        if profile := kwargs.pop("profile", None):
            kwargs.setdefault("profile_name", profile)

        session = Session(**{k: v for k, v in kwargs.items() if k in self._SESSION_PASSING_ARGS})
        return session.client(
            "s3",
            config=Config(**config_kwargs),
            **{k: v for k, v in client_kwargs.items() if k in self._CLIENT_PASSING_ARGS},
        )

    def _lookup_params(self, params: Mapping[str, Any], path: S3Path) -> dict[str, Any]:
        """Select the lookup parameters by which a lookup is sent and cached.

        A request carries the authorization parameters of the call over
        those of the filesystem (``request_kwargs``), as far as its
        operation accepts them. A lookup whose parameters, merged so, are
        the filesystem's own is sent and cached as a lookup without
        parameters; whether the cached listings may also answer it is told
        by :meth:`_listings_check`.

        Args:
            params: The parameters of the call; those that are not
                authorization parameters are ignored.
            path: The path that is looked up: a key path with HeadObject,
                and a bucket path with HeadBucket, which sends only
                ``ExpectedBucketOwner``.

        Returns:
            An empty dictionary if the merged parameters are the
            filesystem's own, and otherwise all of them.
        """
        core = self.core
        method = "head_object" if path.key else "head_bucket"
        own = core.operation_params(method, core.authorization_params(core.request_kwargs))
        merged = {**own, **core.operation_params(method, core.authorization_params(params))}
        return {} if merged == own else merged

    def _listings_check(self, params: Mapping[str, Any], path: S3Path) -> bool:
        """Tell whether the cached listings check what a lookup asks to be checked.

        A listing of objects (ListObjectsV2) does not check a customer-provided
        key, and the bucket listing (ListBuckets) does not check
        ``ExpectedBucketOwner``, so a lookup that gives one of these answers
        only from the lookups of the path, also when the value is the
        filesystem's own.

        Args:
            params: The parameters of the call; those that are not
                authorization parameters are ignored.
            path: The path that is looked up.

        Returns:
            True unless the lookup gives parameters that its request sends
            and the listings do not check; the listings answer only a lookup
            whose merged parameters are also the filesystem's own (see
            :meth:`_lookup_params`).
        """
        params = self.core.authorization_params(params)
        if path.key:
            return not any(k.startswith("SSECustomer") for k in params)
        return "ExpectedBucketOwner" not in params

    def _head_bucket(
        self,
        bucket,
        refresh: bool = False,
        lookup_kwargs: Mapping[str, Any] | None = None,
    ) -> S3Object | None:
        """Get the bucket as a directory object with HeadBucket.

        The result is cached apart for each set of lookup parameters (see
        :meth:`S3ListingCache.get_lookup`). A missing bucket evicts its
        entries, every entry cached below it, and the cached bucket listing
        that still lists it.

        Args:
            bucket: The bucket name.
            refresh: If True, bypass the cache and call HeadBucket.
            lookup_kwargs: The lookup parameters (see :meth:`S3Core.authorization_params`)
                to send with the request.

        Returns:
            The bucket object, or None if the bucket does not exist.
        """
        path = S3Path(bucket)
        lookup_kwargs = self._lookup_params(lookup_kwargs or {}, path)
        file = None if refresh else self._listing_cache.get_lookup(path, lookup_kwargs)
        if file is None:
            since = self._listing_cache.generation(bucket)
            try:
                # Signing for a directory bucket or access point can create an
                # S3 Express session, which names the bucket that is missing.
                with self._evicting_stale(path):
                    bucket_entry = self.core.head_bucket(
                        bucket, **self.core.operation_params("head_bucket", lookup_kwargs)
                    )
            except FileNotFoundError as e:
                if S3ClientError.code_of(e) is None:
                    # An error that S3 returned has been evicted above.
                    self._listing_cache.evict_missing_bucket(bucket)
                return None
            file = S3Object.from_bucket(bucket_entry)
            self._listing_cache.put_lookup(path, lookup_kwargs, file, since)
        return file

    def _head_object(
        self,
        path: S3Path,
        refresh: bool = False,
        lookup_kwargs: Mapping[str, Any] | None = None,
    ) -> S3Object | None:
        """Get the object with HeadObject.

        The result is cached apart for an explicit version and for each set
        of lookup parameters, except for an explicitly requested ``"null"``
        version (see :meth:`S3ListingCache.put_lookup`). A missing object
        evicts its entries and, unless a version was requested, the cached
        listing of its parent that still lists it.

        The entry records the ``VersionId`` that HeadObject returns, or else
        the requested version, and is named after the request (see
        :meth:`S3Object.from_metadata`). Only a ``version_aware`` filesystem
        pins its reads to the recorded version.

        Args:
            path: The path of the object, optionally with a version ID.
            refresh: If True, bypass the cache and call HeadObject.
            lookup_kwargs: The lookup parameters (see :meth:`S3Core.authorization_params`)
                to send with the request.

        Returns:
            The object, or None if it does not exist.
        """
        lookup_kwargs = self._lookup_params(lookup_kwargs or {}, path)
        file = None if refresh else self._listing_cache.get_lookup(path, lookup_kwargs)
        if file is None:
            since = self._listing_cache.generation(path.bucket)
            try:
                # Signing for a directory bucket can create an S3 Express
                # session, which reports a missing bucket.
                with self._evicting_stale(path):
                    metadata = self.core.head_object(
                        path, **self.core.operation_params("head_object", lookup_kwargs)
                    )
            except FileNotFoundError as e:
                if S3ClientError.code_of(e) is None:
                    # An error that S3 returned has been evicted above.
                    self._listing_cache.evict_missing_object(path)
                return None
            file = S3Object.from_metadata(metadata)
            # Cached under the path as looked up, apart from the lookups of
            # the key and of its other versions.
            self._listing_cache.put_lookup(path, lookup_kwargs, file, since)
        return file

    def _ls_buckets(self, refresh: bool = False) -> list[S3Object]:
        """List the buckets with ListBuckets, following its pages.

        The listing is cached.

        Args:
            refresh: If True, bypass the cache and call ListBuckets.

        Returns:
            The buckets as directory objects.
        """
        buckets = None if refresh else self._listing_cache.get_buckets()
        if buckets is None:
            since = self._listing_cache.generation("")
            buckets = [
                S3Object.from_bucket(b) for page in self.core.list_buckets() for b in page.buckets
            ]
            self._listing_cache.put_buckets(buckets, since)
        return buckets

    def _ls_dirs(
        self,
        path: S3Path,
        prefix: str = "",
        delimiter: str = "/",
        refresh: bool = False,
    ) -> list[S3Object]:
        """List the objects and common prefixes under a bucket or key path.

        Lists the directory that the path names (see
        :meth:`S3Object.directory_of`), as :meth:`_ls_prefix` describes.

        Args:
            path: The bucket or key path to list.
            prefix: Key prefix to filter by, relative to the path, as in
                :meth:`_ls_prefix`.
            delimiter: Delimiter to group keys by; ``""`` lists recursively.
            refresh: If True, bypass the cache and list from S3.

        Returns:
            The listed directories and files.
        """
        return self._ls_prefix(
            S3Object.directory_of(path),
            prefix=prefix,
            delimiter=delimiter,
            refresh=refresh,
        )

    def _ls_prefix(
        self,
        directory: S3Object,
        prefix: str = "",
        delimiter: str = "/",
        refresh: bool = False,
    ) -> list[S3Object]:
        """List the objects and common prefixes under the key prefix of a directory.

        A complete, non-empty listing of a directory is cached with the
        name of the directory and the delimiter, and an empty one evicts it.
        A prefix that ends in the delimiter ``/`` lists one directory
        completely, such as ``sub/`` the directory ``sub`` below the given
        one, and its listing is cached as that of the directory it lists.
        A listing that finds the bucket missing evicts every entry cached
        of the bucket (see :meth:`_evicting_stale`). ``invalidate_cache``
        drops it when the path or a path under it is invalidated.

        A common prefix is named after its prefix without the final
        delimiter, so the common prefix ``dir//`` of a key with an empty
        segment, such as ``dir//x``, is the directory ``bucket/dir/``, and
        ``/`` at the top of the bucket is ``bucket/``. Its key is the prefix
        without the final delimiter (see :meth:`S3Object.listing_prefix`).

        Args:
            directory: The bucket or directory to list, as a listing or
                :meth:`S3Object.directory` returns it.
            prefix: Key prefix to filter by, relative to the directory. A
                prefixed listing is never answered from the cache, and one
                whose prefix does not end in ``/`` lists a range of keys and
                is not cached.
            delimiter: Delimiter to group keys by; ``""`` lists recursively.
            refresh: If True, bypass the cache and list from S3.

        Returns:
            The listed directories and files.
        """
        bucket = directory.bucket
        listed_prefix = directory.listing_prefix() + prefix
        lists_directory = not prefix or prefix.endswith("/")
        if prefix and lists_directory:
            # The directory that the request lists completely.
            directory = S3Object.directory(bucket, listed_prefix[:-1])
        elif not prefix and not refresh:
            cached = self._listing_cache.get_listing(directory.name, delimiter)
            if cached is not None:
                return cached

        files: list[S3Object] = []
        since = self._listing_cache.generation(bucket)
        with self._evicting_stale(S3Path(bucket)):
            for page in self.core.list_objects(
                bucket,
                prefix=listed_prefix,
                delimiter=delimiter,
            ):
                files.extend(
                    S3Object.directory(bucket, c.prefix[:-1]) for c in page.common_prefixes
                )
                files.extend(S3Object.from_summary(o) for o in page.objects)
        if lists_directory:
            self._listing_cache.put_listing(directory.name, delimiter, files, since)
        return files

    def ls(
        self,
        path: str | os.PathLike[str] | S3Path,
        detail: bool = False,
        refresh: bool = False,
        **kwargs,
    ) -> list[S3Object] | list[str]:
        """List contents of an S3 path.

        Lists buckets (when path is root) or objects within a bucket/prefix.
        Compatible with fsspec interface for filesystem operations.

        Args:
            path: S3 path to list (e.g., "s3://bucket" or "s3://bucket/prefix"),
                or an ``S3Path``, whose directory is that of its key without
                the trailing slashes, and whose object, looked up when nothing
                is listed in the directory, is its key as written.
            detail: If True, return S3Object instances; if False, return paths as strings.
            refresh: If True, bypass cache and fetch fresh results from S3.
            **kwargs: Additional arguments including:

                - ``versions``: If True, list all versions of the objects,
                  named ``bucket/key?versionId=<id>`` except for the ``null``
                  version. Requires the filesystem to be constructed with
                  ``version_aware=True``.

        Returns:
            Copies of the entries (if detail=True; see :meth:`S3Object.copy`),
            or their paths as strings (if detail=False).

        Raises:
            FileNotFoundError: If the bucket does not exist, or if a key path
                is neither an object nor a directory, a path that some key
                starts with followed by ``/``, or if HeadObject reports the
                version that a key path with a version ID names missing.

        Example:
            >>> fs = S3FileSystem()
            >>> fs.ls("s3://my-bucket")  # List objects in bucket
            >>> fs.ls("s3://my-bucket/", detail=True)  # Get detailed object info
        """
        files = self._ls_entries(path, refresh=refresh, versions=kwargs.pop("versions", False))
        return [f.copy() for f in files] if detail else [f["name"] for f in files]

    def _ls_entries(
        self,
        path: str | os.PathLike[str] | S3Path | None,
        refresh: bool = False,
        versions: bool = False,
    ) -> list[S3Object]:
        """List the entries of an S3 path as :meth:`ls` does, without copying them.

        For the internal callers that only read the entries, which may be the
        cached ones.

        Args:
            path: The path, as in :meth:`ls`, or None for the root.
            refresh: If True, bypass the cache and fetch fresh results from S3.
            versions: Whether to list all versions of the objects, as in
                :meth:`ls`.

        Returns:
            The entries, in a list that the caller must not change.

        Raises:
            ValueError: If ``versions`` is True and the filesystem is not
                version aware.
            FileNotFoundError: As in :meth:`ls`.
        """
        if versions and not self.version_aware:
            raise ValueError(
                "Cannot list the object versions unless the filesystem is version aware."
            )
        s3_path = None if path is None else self._lookup_path_or_root(path)
        if s3_path is None:
            return self._ls_buckets(refresh)
        key = s3_path.key
        if s3_path.version_id:
            files = self._ls_version(s3_path, refresh=refresh)
        elif versions:
            files = self._ls_object_versions(s3_path)
        else:
            files = self._ls_dirs(s3_path, refresh=refresh)
            if not files and key:
                file = self._head_object(s3_path, refresh=refresh)
                if file:
                    files = [file]
        # An empty bucket lists nothing, while a missing bucket raises from
        # the listing.
        if not files and key:
            raise FileNotFoundError(str(s3_path))
        return files

    def _ls_version(self, s3_path: S3Path, refresh: bool = False) -> list[S3Object]:
        """List the object version that a key path with a version ID names.

        A version names one object, which has nothing below it, so no
        directory is listed. The entry is named as ``ls(versions=True)``
        names a version (see :meth:`_head_object`).

        Args:
            s3_path: The key path with a version ID.
            refresh: If True, bypass the cache and call HeadObject.

        Returns:
            The entry of the version, or an empty list if it does not exist.
        """
        file = self._head_object(s3_path, refresh=refresh)
        return [file] if file else []

    def _ls_object_versions(self, s3_path: S3Path) -> list[S3Object]:
        """List a prefix including all versions of the objects.

        The listing is always fetched from S3 and is not cached, because the
        dircache stores the current view of a path. A key path with nothing
        under it lists the versions of its object, by its key as written.

        Args:
            s3_path: The bucket or key path.

        Returns:
            The listed directories and versions.
        """
        files = self._ls_prefix_versions(S3Object.directory_of(s3_path))
        if not files and s3_path.key:
            # The path may point at an object rather than a key prefix.
            with self._evicting_stale(S3Path(s3_path.bucket)):
                files = [
                    S3Object.from_version(v)
                    for page in self.core.list_object_versions(
                        s3_path.bucket, prefix=s3_path.key, delimiter="/"
                    )
                    for v in page.versions
                    if v.key == s3_path.key
                ]
        return files

    def _ls_prefix_versions(self, directory: S3Object) -> list[S3Object]:
        """List the common prefixes and the versions of the objects under a directory.

        Args:
            directory: The bucket or directory to list (see
                :meth:`S3Object.listing_prefix`).

        Returns:
            The listed directories and versions, not cached.
        """
        bucket = directory.bucket
        files: list[S3Object] = []
        with self._evicting_stale(S3Path(bucket)):
            for page in self.core.list_object_versions(
                bucket, prefix=directory.listing_prefix(), delimiter="/"
            ):
                files.extend(
                    S3Object.directory(bucket, c.prefix[:-1]) for c in page.common_prefixes
                )
                files.extend(S3Object.from_version(v) for v in page.versions)
        return files

    def _ls_directory(
        self, directory: S3Object, refresh: bool = False, versions: bool = False
    ) -> list[S3Object]:
        """List a listed directory or bucket by its key prefix, as ``ls()`` lists a path.

        Args:
            directory: A directory or bucket entry of a listing (see
                :meth:`S3Object.listing_prefix`).
            refresh: If True, bypass the cache and list from S3.
            versions: Whether to list all versions of the objects, as
                ``ls(versions=True)`` does.

        Returns:
            A new list of the listed directories and files.

        Raises:
            FileNotFoundError: If nothing is listed under a directory, such as
                one whose keys have been deleted since it was listed.
        """
        if versions:
            files = self._ls_prefix_versions(directory)
        else:
            files = self._ls_prefix(directory, refresh=refresh)
        if not files and directory.key is not None:
            raise FileNotFoundError(directory.name)
        return list(files)

    def info(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Object:
        """Return information about an S3 path.

        Uses the directory cache first: a cached entry for the path is
        returned, the entry of the path in a cached listing of its parent is
        returned, preferring an object to a key prefix of the same name as
        HeadObject does, and a cached listing of its parent without it means
        it does not exist, except for an ``S3Path`` whose key ends in a slash,
        such as the folder marker ``dir/``, which is listed in the listing of
        ``dir`` and is looked up when it is missing from it.
        The cached bucket listing holds only the buckets that the caller owns,
        so a bucket missing from it is looked up with HeadBucket.
        Otherwise, a key path is looked up with HeadObject and, if no object
        exists, with a ListObjectsV2 request (``Delimiter="/"``,
        ``MaxKeys=1``) that checks whether it is a key prefix; a bucket path
        is looked up with HeadBucket. A result removes the cached entries
        that it contradicts (see :class:`S3ListingCache`): an object found
        missing removes the cached listings that list it as a file, an
        object found removes those that do not list it as it is, and a key
        prefix found removes the cached listings above it that do not show
        it. With
        ``version_aware``, a cached file entry without a version ID is looked
        up again. With an explicit
        version, the cached entries of the path are skipped, the
        HeadObject result is cached under the name and the version ID, apart
        from the key and other versions, except for the ``null`` version, which an
        overwrite replaces, and a missing version is not looked up as a key
        prefix, since a version names an object. With request parameters on which the
        authorization of the requests depends (``ExpectedBucketOwner``,
        ``RequestPayer``, and the ``SSECustomer*`` parameters of an object
        encrypted with a customer-provided key), each request receives those
        that its operation accepts, over those of the filesystem
        (``request_kwargs``). A lookup whose parameters are then the
        filesystem's own uses the cached results of lookups without them,
        and the cached listings unless it gives the ``SSECustomer*``
        parameters of a key or the ``ExpectedBucketOwner`` of a bucket, which
        the listings do not check; one with other values uses only
        the cached HeadObject or HeadBucket results of lookups with the same
        values. HeadBucket sends, and is cached by, only
        ``ExpectedBucketOwner``.

        Args:
            path: S3 path (e.g., "s3://bucket" or "s3://bucket/key"), or an
                ``S3Path``, whose bucket, key and version are looked up as
                they are, such as a key that a listing returns.
            **kwargs: Additional arguments including:
                refresh: If True, bypass the cache and query S3.
                version_id: The version ID to look up when the path has none.
                ExpectedBucketOwner, RequestPayer, SSECustomerAlgorithm,
                SSECustomerKey, SSECustomerKeyMD5: The request parameters
                described above. Other request parameters are ignored.

        Returns:
            A copy of the S3Object describing the bucket, directory, or file
            (see :meth:`S3Object.copy`). The root path (``""``, ``"/"`` or
            ``"s3://"``) is a directory.

        Raises:
            FileNotFoundError: If the path does not exist.
            ValueError: If the path is not an S3 path, or a version ID is
                given with a bucket path.
        """
        return self._info_entry(path, **kwargs).copy()

    def _info_entry(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Object:
        """Return the entry of an S3 path as :meth:`info` does, without copying it.

        For the internal callers that only read the entry, which may be the
        cached one.

        Args:
            path: The path, as in :meth:`info`.
            **kwargs: The arguments of :meth:`info`.

        Returns:
            The entry, which the caller must not change.

        Raises:
            FileNotFoundError: If the path does not exist.
        """
        refresh = kwargs.pop("refresh", False)
        version_id = kwargs.pop("version_id", None)
        s3_path = self._lookup_path_or_root(path)
        if s3_path is None:
            return S3Object.root()
        if version_id and not s3_path.version_id:
            s3_path = s3_path.with_version_id(version_id)
        # A lookup sends only the parameters that authorize it, which also
        # select its cached result. Others that HeadObject accepts, such as
        # IfMatch, PartNumber or ResponseContentType, would change the result.
        return self._path_info(
            s3_path, refresh=refresh, lookup_kwargs=self.core.authorization_params(kwargs)
        )

    def _path_info(
        self,
        path: S3Path,
        refresh: bool = False,
        lookup_kwargs: Mapping[str, Any] | None = None,
    ) -> S3Object:
        """Return information about the bucket, object or directory of a path.

        As :meth:`info` describes, for a path whose bucket, key and version
        are given as they are, such as a key listed with a version ID query
        in its name.

        Args:
            path: The path, with the version to look up, if any.
            refresh: If True, bypass the cache and query S3.
            lookup_kwargs: The lookup parameters (see :meth:`S3Core.authorization_params`).

        Returns:
            S3Object describing the bucket, directory, or file.

        Raises:
            FileNotFoundError: If the path does not exist.
        """
        version_id = path.version_id
        lookup_kwargs = lookup_kwargs or {}
        use_listings = self._listings_check(lookup_kwargs, path)
        lookup_kwargs = self._lookup_params(lookup_kwargs, path)
        # Cached entries describe the current version of a path as looked up
        # without lookup parameters, so an explicit version or lookup
        # parameters use only the HeadObject cache of that version and those
        # parameters.
        if not refresh and not version_id and not lookup_kwargs and use_listings:
            entry = self._listing_cache.get_entry(path)
            # A version-aware lookup needs the version to pin, so a file
            # cached without one, such as a listed one, is looked up again.
            if entry is not None and not (
                self.version_aware
                and entry.get("type") == S3ObjectType.S3_OBJECT_TYPE_FILE
                and not entry.get("version_id")
            ):
                return entry
        return self._request_info(path, refresh, lookup_kwargs)

    def _request_info(
        self, path: S3Path, refresh: bool, lookup_kwargs: Mapping[str, Any]
    ) -> S3Object:
        """Return information about a path that no cached listing describes.

        The part of :meth:`_path_info` after the cached entry of the path
        (see :meth:`S3ListingCache.get_entry`): the lookup of the path, which
        uses the cached lookup made with the same parameters, and then the
        probe for keys below it.

        Args:
            path: The path, with the version to look up, if any.
            refresh: If True, bypass the cache and query S3.
            lookup_kwargs: The lookup parameters, as :meth:`_lookup_params`
                selects them.

        Returns:
            S3Object describing the bucket, directory, or file.

        Raises:
            FileNotFoundError: If the path does not exist.
        """
        version_id = path.version_id
        if path.key:
            object_info = None
            if self.version_aware and not version_id and not refresh:
                # A version-aware lookup uses a cached lookup, as with other
                # parameters, only if it has the version to pin.
                cached = self._listing_cache.get_lookup(path, lookup_kwargs)
                object_info = cached if cached is not None and cached.version_id else None
                refresh = True
            if object_info is None:
                object_info = self._head_object(path, refresh=refresh, lookup_kwargs=lookup_kwargs)
            if object_info:
                return object_info
            if version_id:
                raise FileNotFoundError(str(path))
        else:
            bucket_info = self._head_bucket(
                path.bucket, refresh=refresh, lookup_kwargs=lookup_kwargs
            )
            if bucket_info:
                return bucket_info
            raise FileNotFoundError(str(path))

        # A stopped lookup does not list the keys below the path either.
        raise_if_stopped(f"look up {path.uri}")
        with self._evicting_stale(S3Path(path.bucket)):
            page = self.core.list_objects_page(
                path.bucket,
                prefix=path.subtree_prefix,
                delimiter="/",
                max_keys=1,
                **self.core.operation_params("list_objects_v2", lookup_kwargs),
            )
        directory = S3Object.directory_of(path)
        # The page lists the directory as _ls_prefix() does, and lists all
        # of it unless it is truncated.
        listed = [
            *(S3Object.directory(path.bucket, c.prefix[:-1]) for c in page.common_prefixes),
            *(S3Object.from_summary(o) for o in page.objects),
        ]
        # A page that counts keys without naming them lists nothing whole.
        complete = not (page.is_truncated or page.next_continuation_token) and (
            bool(listed) or not page.key_count
        )
        if (page.key_count or 0) > 0 or listed:
            # Nothing caches the key prefix, and the cached listing of the
            # parent may predate it.
            self._listing_cache.evict_contradicted_by_directory(directory.name, listed, complete)
            return directory
        if complete:
            # The probe lists the prefix of the directory, which has no keys.
            self._listing_cache.evict_empty_prefix(directory.name)
        raise FileNotFoundError(str(path))

    def _find(
        self,
        path: str | os.PathLike[str] | S3Path,
        maxdepth: int | None = None,
        withdirs: bool | None = None,
        **kwargs,
    ) -> list[S3Object]:
        """List the objects below a path, as described in ``find``.

        Args:
            path: S3 path to search under.
            maxdepth: Maximum number of levels to descend, at least 1
                (None for unlimited).
            withdirs: Whether to include directories in the result.
            **kwargs: Additional arguments including ``prefix`` and
                ``refresh``, as described in ``find``.

        Returns:
            The objects found, and the directories if ``withdirs`` is True.

        Raises:
            ValueError: If ``maxdepth`` is less than 1 or the path is the root.
        """
        return [f for f, _ in self._find_paths(path, maxdepth, withdirs, **kwargs)]

    def _find_paths(
        self,
        path: str | os.PathLike[str] | S3Path,
        maxdepth: int | None = None,
        withdirs: bool | None = None,
        **kwargs,
    ) -> list[tuple[S3Object, str | S3Path]]:
        """List the objects below a path as :meth:`_find` does, with the paths they name.

        A listed entry names its bucket and key (see :meth:`S3Object.to_path`),
        and the path itself, also a version that its entry names after its
        key alone, is named by the path as converted (see
        :meth:`_find_under`).

        Args:
            path: S3 path to search under.
            maxdepth: Maximum number of levels to descend, at least 1
                (None for unlimited).
            withdirs: Whether to include directories in the result.
            **kwargs: Additional arguments including ``prefix`` and
                ``refresh``, as described in ``find``.

        Returns:
            The objects found, and the directories if ``withdirs`` is True,
            with the paths that they name.

        Raises:
            ValueError: If ``maxdepth`` is less than 1 or the path is the root.
        """
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        s3_path = self._lookup_path_or_root(path)
        if s3_path is None:
            raise ValueError("Cannot traverse all files in S3.")
        prefix = kwargs.pop("prefix", "")
        refresh = kwargs.pop("refresh", False)

        if s3_path.version_id:
            return [(f, s3_path) for f in self._ls_version(s3_path, refresh=refresh)]
        return self._find_under(
            S3Object.directory_of(s3_path),
            maxdepth=maxdepth,
            withdirs=withdirs,
            prefix=prefix,
            refresh=refresh,
            path=s3_path,
        )

    def _find_under(
        self,
        directory: S3Object,
        maxdepth: int | None = None,
        withdirs: bool | None = None,
        prefix: str = "",
        refresh: bool = False,
        path: S3Path | None = None,
    ) -> list[tuple[S3Object, str | S3Path]]:
        """List the objects below a directory, as described in ``find``, with the paths they name.

        The directory is listed by its key prefix (see
        :meth:`S3Object.listing_prefix`), never by parsing its name. A listed entry
        names its bucket and key (see :meth:`S3Object.to_path`).

        Args:
            directory: The bucket, the directory or the object to search
                under, as a listing or :meth:`S3Object.directory` returns it.
            maxdepth: Maximum number of levels to descend, at least 1
                (None for unlimited).
            withdirs: Whether to include directories in the result.
            prefix: Key prefix, relative to the directory, to filter the
                listed keys by.
            refresh: If True, bypass the cache and list from S3.
            path: The path that the caller passed, as converted, which
                ``info()`` looks up when nothing is listed below the
                directory: the object of its key as written. None for a
                listed directory, which names its bucket and key.

        Returns:
            The objects found, and the directories if ``withdirs`` is True,
            with the paths that they name.
        """
        bucket, key = directory.bucket, directory.key
        if maxdepth is not None:
            # The entries listed with the prefix lie as many levels further
            # below the path as the prefix has slashes.
            files = self._find_levels(
                directory, maxdepth - prefix.count("/"), prefix=prefix, refresh=refresh
            )
        else:
            files = self._ls_prefix(directory, prefix=prefix, delimiter="", refresh=refresh)
            # S3 doesn't return directory entries without a delimiter, so the
            # directories are derived from the listed keys, below the last
            # slash of the listed key prefix, as with maxdepth.
            if withdirs:
                listed = directory.listing_prefix() + prefix
                # Build a new list; files may be the cached listing.
                files = files + S3Object.parent_directories(
                    files, bucket, listed[: listed.rfind("/") + 1]
                )

        found: list[tuple[S3Object, str | S3Path]] = [(f, f.to_path()) for f in files]
        if found:
            # Something is listed below the path, so the path is a directory,
            # which fsspec includes with the directories. A bucket is not
            # included, since cp_file() cannot copy it in a recursive copy.
            # An S3Path whose key ends in a slash names the object of that
            # key, not the directory, whose name would be read as the key
            # without the slashes.
            if withdirs and key and (path is None or path.key == key):
                found = [(S3Object.directory(bucket, key), directory.to_path()), *found]
        elif key:
            # As in fsspec, the path itself is returned if it is an object,
            # or with withdirs if it is a directory.
            own = path if path is not None else directory.to_path()
            try:
                found = [(self._path_info(own, refresh=refresh), own)]
            except FileNotFoundError:
                found = []

        if not withdirs:
            found = [(f, t) for f, t in found if f.type != S3ObjectType.S3_OBJECT_TYPE_DIRECTORY]
        return found

    def _find_levels(
        self, directory: S3Object, maxdepth: int, prefix: str = "", refresh: bool = False
    ) -> list[S3Object]:
        """List the entries below a directory level by level with ``Delimiter="/"``.

        Each listed directory is listed by its key prefix, never by parsing
        its name (see :meth:`S3Object.listing_prefix`).

        Args:
            directory: The bucket or directory to search under.
            maxdepth: Number of levels to list.
            prefix: Key prefix, relative to the directory, to filter the
                first level by.
            refresh: If True, bypass the cache and list from S3.

        Returns:
            The objects and directories found.
        """
        if maxdepth < 1:
            return []
        result: list[S3Object] = []
        for item in self._ls_prefix(directory, prefix=prefix, delimiter="/", refresh=refresh):
            result.append(item)
            if item.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
                result.extend(self._find_levels(item, maxdepth - 1, refresh=refresh))
        return result

    def find(
        self,
        path: str | os.PathLike[str] | S3Path,
        maxdepth: int | None = None,
        withdirs: bool | None = None,
        detail: bool = False,
        **kwargs,
    ) -> dict[str, S3Object] | list[str]:
        """Find all files below a given S3 path.

        Recursively searches for files under the specified path, with optional
        depth limiting and directory inclusion. Uses efficient S3 list operations
        with delimiter handling for performance. As in fsspec, the result
        includes the path itself if withdirs is True and objects exist below
        it, unless it is a bucket, or if it is an object and nothing is listed
        below it. A key path with a version ID names that version of the
        object: the result is the version, named as ``ls(versions=True)``
        names it, or empty if HeadObject reports it missing.

        Args:
            path: S3 path to search under (e.g., "s3://bucket/prefix").
            maxdepth: Maximum number of levels to descend, at least 1
                (None for unlimited). With 1, only the entries directly under
                the path are listed.
            withdirs: Whether to include directories in results (None = default behavior).
            detail: If True, return dict of {path: S3Object}; if False, return list of paths.
            **kwargs: Additional arguments including:

                - ``prefix``: Key prefix, relative to the path, to filter the
                  listed keys by. Each slash in the prefix counts as one level
                  of maxdepth. With withdirs, the directories above the prefix,
                  such as ``sub`` for ``sub/deep/``, are not included.
                - ``refresh``: If True, bypass the cache and list from S3.

        Returns:
            Dictionary mapping paths to copies of their entries (if
            detail=True; see :meth:`S3Object.copy`) or list of paths (if
            detail=False).

        Raises:
            ValueError: If ``maxdepth`` is less than 1 or the path is the root.

        Example:
            >>> fs = S3FileSystem()
            >>> fs.find("s3://bucket/data/", maxdepth=2)  # Limit depth
            >>> fs.find("s3://bucket/", withdirs=True)    # Include directories
        """
        files = self._find(path=path, maxdepth=maxdepth, withdirs=withdirs, **kwargs)
        if detail:
            return {f["name"]: f.copy() for f in files}
        return [f["name"] for f in files]

    def walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        """Walk the directories below a path, as fsspec's ``walk()`` does.

        Unlike fsspec, a listed directory is listed by its key prefix rather
        than by its name (see :meth:`S3Object.listing_prefix`), so a directory whose
        name ends in a version ID query or in an empty segment is walked as
        it was listed. Its name in the listing of its parent is the part of
        its name after the parent's name, such as ``""`` for the directory
        ``bucket/dir/`` of the keys ``dir//x`` in ``bucket/dir``, and it is
        walked under its name as listed.

        Args:
            path: The path to walk.
            maxdepth: Maximum number of levels to walk, at least 1 (None for
                unlimited).
            topdown: Whether to yield a directory before the directories
                below it. When True, removing names from the yielded
                directory names skips their directories.
            on_error: For the listing of the path, ``"omit"`` to yield
                nothing if it fails, ``"raise"`` to raise its error, or a
                callable that receives the error. As in fsspec, a directory
                below the path whose listing fails is skipped.
            **kwargs: ``refresh`` and ``versions``, as in ``ls()``, and
                ``detail=True`` to yield copies of the entries by name
                instead of the names. Other arguments are ignored.

        Yields:
            Tuples of a directory path, its directories, and its files.

        Raises:
            ValueError: If ``maxdepth`` is less than 1.
        """
        yield from self._walk_tree(
            self._lookup_path_or_root(path),
            self._walk_name(path),
            maxdepth,
            topdown,
            on_error,
            False,
            kwargs,
        )

    @classmethod
    def _walk_name(cls, path: str | os.PathLike[str] | S3Path) -> str:
        """Return the name under which a walk yields the path that the caller passed.

        Args:
            path: The path, as the caller passed it.

        Returns:
            For a path string, the string without the protocol and the
            trailing slashes, as :meth:`_strip_protocol` returns it. For an
            ``S3Path``, the path with its version for a version, and otherwise
            the name of its directory (see :meth:`S3Object.directory_of`),
            such as ``bucket/dir`` for the key ``dir/``.
        """
        if not isinstance(path, S3Path):
            return cast(str, cls._strip_protocol(path))
        if path.version_id:
            return str(path)
        return str(S3Object.directory_of(path).name)

    def _walk_tree(
        self,
        path: S3Path | None,
        name: str,
        maxdepth: int | None,
        topdown: bool,
        on_error: Any,
        yield_failed: bool,
        options: dict[str, Any],
    ) -> Generator[tuple[str, Any, Any], None, None]:
        """Walk a path as :meth:`walk` describes, listing in the calling thread.

        Runs :meth:`_walk_steps` and lists what it asks for.

        Args:
            path: The path to walk, as converted, or None for the root.
            name: The name under which the path is yielded (see
                :meth:`_walk_name`).
            maxdepth: Maximum number of levels to walk, at least 1.
            topdown: Whether to yield a directory before those below it.
            on_error: What to do with an error of the listing of the path,
                as in :meth:`walk`.
            yield_failed: Whether to yield a directory whose listing failed
                with no entries, as fsspec's ``_walk()`` does.
            options: The keyword arguments of :meth:`walk`, of which
                ``detail``, ``refresh`` and ``versions`` are used.

        Yields:
            Tuples of a directory path, its directories, and its files.

        Raises:
            ValueError: If ``maxdepth`` is less than 1.
        """
        steps = self._walk_steps(
            name,
            path,
            maxdepth,
            topdown,
            on_error,
            yield_failed,
            options.get("detail", False),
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
                reply = self._walk_listing(
                    step, options.get("refresh", False), options.get("versions", False)
                )
            except OSError as e:
                reply = e

    def _walk_steps(
        self,
        path: str,
        directory: S3Object | S3Path | None,
        maxdepth: int | None,
        topdown: bool,
        on_error: Any,
        yield_failed: bool,
        detail: bool,
    ) -> Generator[
        tuple[str, Any, Any] | S3Object | S3Path | None, list[S3Object] | OSError | None, None
    ]:
        """Walk a path, or a listed directory, as :meth:`walk` describes, without listing.

        The walk of :meth:`walk` and of ``AioS3FileSystem._walk()``. Before
        it yields the tuples of a directory, the generator yields what to
        list, the path or the listed directory (see :meth:`_walk_listing`),
        and is sent the entries, or the ``OSError`` of the listing. A tuple
        is sent None, and the directories that the caller removes from the
        names of a tuple yielded before those below it are not walked.

        Args:
            path: The name under which the directory is yielded: that of
                :meth:`_walk_name` for the path of the walk, or the name of a
                listed directory.
            directory: The listed directory to walk, the path of the walk as
                converted, which is listed as ``ls()`` lists it, or None for
                the root.
            maxdepth: Maximum number of levels to walk, at least 1.
            topdown: Whether to yield a directory before those below it.
            on_error: What to do with an error of the listing of the path,
                as in :meth:`walk`.
            yield_failed: Whether to yield a directory whose listing failed
                with no entries, as fsspec's ``_walk()`` does.
            detail: Whether to yield copies of the entries by name instead of
                the names.

        Yields:
            What to list, and the tuples of a directory path, its
            directories, and its files.

        Raises:
            ValueError: If ``maxdepth`` is less than 1.
        """
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        listing = yield directory
        if isinstance(listing, OSError):
            # As in fsspec, on_error runs while the error is handled, so that
            # a bare raise in it raises the error again. Raising it here
            # would replace the context that it was raised in.
            context = listing.__context__
            try:
                raise listing
            except OSError:
                listing.__context__ = context
                if on_error == "raise":
                    raise
                if callable(on_error):
                    on_error(listing)
            if yield_failed:
                yield path, {} if detail else [], {} if detail else []
            return
        dirs, files = self._walk_entries(path, cast(list[S3Object], listing))
        # The copies are yielded, and the listed entries are walked.
        names: Any = {k: v.copy() for k, v in dirs.items()} if detail else list(dirs)
        listed: Any = {k: v.copy() for k, v in files.items()} if detail else list(files)

        if topdown:
            yield path, names, listed
        if maxdepth is not None:
            maxdepth -= 1
            if maxdepth < 1:
                if not topdown:
                    yield path, names, listed
                return
        for d in names:
            # As in fsspec, on_error applies to the path itself, and the
            # failed listings of the directories below it are omitted.
            yield from self._walk_steps(
                dirs[d].name, dirs[d], maxdepth, topdown, "omit", yield_failed, detail
            )
        if not topdown:
            yield path, names, listed

    def _walk_listing(
        self, target: S3Object | S3Path | None, refresh: bool = False, versions: bool = False
    ) -> list[S3Object]:
        """List a directory of a walk or of a tree.

        Args:
            target: The path to list as ``ls()`` lists it, as converted, None
                for the root, or a directory that a listing returned, which
                is listed by its key prefix (see
                :meth:`S3Object.listing_prefix`).
            refresh: If True, bypass the cache and list from S3.
            versions: Whether to list the versions of the objects.

        Returns:
            The entries of the directory.

        Raises:
            FileNotFoundError: If nothing exists at the path, or nothing is
                listed under the key prefix of a directory.
        """
        if isinstance(target, S3Object):
            return self._ls_directory(target, refresh=refresh, versions=versions)
        return self._ls_entries(target, refresh=refresh, versions=versions)

    @staticmethod
    def _walk_entries(
        path: str, listing: list[S3Object]
    ) -> tuple[dict[str, S3Object], dict[str, S3Object]]:
        """Name the directories and files of a walked directory.

        An entry named below the path is named by the rest of its name, which
        an empty segment, or the folder marker of the path (its key followed
        by ``/``), leaves empty. Another entry, such as the object that
        ``ls()`` returns for the path itself, is named as fsspec's ``walk()``
        names it.

        Args:
            path: The path of the walked directory.
            listing: The entries of the directory.

        Returns:
            The directories and the files, by name.
        """
        dirs: dict[str, S3Object] = {}
        files: dict[str, S3Object] = {}
        for info in listing:
            name = info["name"]
            is_directory = info["type"] == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
            if name.startswith(path + "/"):
                (dirs if is_directory else files)[name[len(path) + 1 :]] = info
                continue
            pathname = S3Path._split_trailing_separators(name)[0]
            if is_directory and pathname != path:
                dirs[pathname.rsplit("/", 1)[-1]] = info
            elif pathname == path:
                files[""] = info
            else:
                files[pathname.rsplit("/", 1)[-1]] = info
        return dirs, files

    def du(self, path, total=True, maxdepth=None, withdirs=False, **kwargs):
        """Return the sizes of the objects below a path, as fsspec's ``du()`` does.

        Unlike fsspec, which looks up each path that ``find()`` returns, the
        sizes are those of the entries that ``find()`` lists, as a cached
        listing holds them, with no further request. An object is named as
        ``info()`` names it: by its bucket and key, or, for a version other
        than ``"null"`` that the path names, as ``bucket/key?versionId=<id>``.
        A directory is named as the listing names it, by its bucket and key
        (see :meth:`S3Object.to_path`), such as ``bucket/d/`` of the keys
        ``d//x``, or by its bucket if its key is empty. The sizes of the
        entries of one name, such as an object and the key prefix of the same
        name, are added.

        Args:
            path: The path to search under.
            total: Whether to return the sum of the sizes instead of the
                sizes by name.
            maxdepth: Maximum number of levels to descend, at least 1 (None
                for unlimited).
            withdirs: Whether to include the directories, and the path itself
                if it is a directory.
            **kwargs: Additional arguments passed to ``find()``.

        Returns:
            The total size, or the sizes by name.
        """
        sizes: dict[str, int] = {}
        # The root, which find() rejects, is passed on as it is.
        s3_path: S3Path | str = self._lookup_path_or_root(path) or ""
        if withdirs and self.isdir(s3_path):
            info = self._info_entry(s3_path)
            sizes[info["name"]] = info["size"]
        for entry in self._find(s3_path, maxdepth=maxdepth, withdirs=withdirs, **kwargs):
            if entry["type"] == S3ObjectType.S3_OBJECT_TYPE_FILE:
                name = entry["name"]
            else:
                name = entry.to_path().name
            sizes[name] = sizes.get(name, 0) + entry["size"]
        return sum(sizes.values()) if total else sizes

    def glob(self, path, maxdepth=None, **kwargs):
        """Find the paths that match a glob pattern.

        As fsspec's ``glob()``, except that only the keys that start with the
        part of the last path component before the first wildcard are listed,
        as with fsspec's asynchronous ``_glob()``.

        Args:
            path: S3 glob pattern, as a string or an ``os.PathLike``.
            maxdepth: Maximum depth of the paths below the literal part of the
                pattern, at least 1.
            **kwargs: Additional arguments passed to ``find``, such as
                ``detail``.

        Returns:
            The matching paths, or a dictionary of them and their objects with
            ``detail=True``.
        """
        pattern = self._batch_path(path, pattern=True)
        if isinstance(pattern, S3Path):
            return self._glob_path(pattern, maxdepth, **kwargs)
        stripped = self._strip_protocol(pattern)
        wildcards = [i for i in (stripped.find(c) for c in "*?[") if i >= 0]
        stem = stripped[: min(wildcards)].rpartition("/")[2] if wildcards else ""
        if stem and "prefix" not in kwargs:
            kwargs["prefix"] = stem
        if stripped.endswith("/"):
            # The slashes that _strip_protocol() keeps after what looks like a
            # version ID query end a pattern, which matches directories, as
            # fsspec matches a pattern that ends in a slash.
            detail = kwargs.pop("detail", False)
            found = super().glob(stripped.rstrip("/"), maxdepth=maxdepth, detail=True, **kwargs)
            return self._glob_directories(found, detail)
        return super().glob(pattern, maxdepth=maxdepth, **kwargs)

    def _glob_path(
        self, path: S3Path, maxdepth: int | None = None, **kwargs: Any
    ) -> dict[str, S3Object] | list[str]:
        """Return the ``S3Path`` of ``glob()`` if it exists, as fsspec returns a literal path.

        An ``S3Path`` is no pattern: its bucket, key and version are looked
        up as they are, and it is named by ``str()`` of it.

        Args:
            path: The path.
            maxdepth: As in ``glob()``, at least 1; it limits nothing here.
            **kwargs: The arguments of ``glob()``: ``detail``, to return a copy
                of its entry by name, ``refresh``, and the parameters of the
                lookup, as in :meth:`info`.

        Returns:
            The path and its entry, or its name, or nothing if it does not
            exist.

        Raises:
            ValueError: If ``maxdepth`` is less than 1.
        """
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        detail = kwargs.get("detail", False)
        try:
            info = self._info_entry(
                path,
                refresh=kwargs.get("refresh", False),
                **self.core.authorization_params(kwargs),
            )
        except FileNotFoundError:
            return {} if detail else []
        return {str(path): info.copy()} if detail else [str(path)]

    @staticmethod
    def _glob_directories(found: dict[str, Any], detail: bool) -> dict[str, Any] | list[str]:
        """Return the directories among the paths that a glob found.

        As fsspec's ``glob()`` returns them for a pattern that ends in a slash.

        Args:
            found: The paths that the glob found and their objects.
            detail: Whether to return the objects too.

        Returns:
            The directories and their objects with ``detail``, or their paths.
        """
        directories = {
            name: info
            for name, info in found.items()
            if info["type"] == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        }
        return directories if detail else list(directories)

    def tree(
        self,
        path: str | os.PathLike[str] | S3Path = "/",
        recursion_limit: int = 2,
        max_display: int = 25,
        display_size: bool = False,
        prefix: str = "",
        is_last: bool = True,
        first: bool = True,
        indent_size: int = 4,
    ) -> str:
        """Return a tree of the paths below a path, as fsspec's ``tree()`` does.

        Unlike fsspec, a listed directory is listed by its key prefix rather
        than by its name, as in :meth:`walk`.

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
        # The first line names the path as given, or an S3Path by str().
        root = str(path) if isinstance(path, S3Path) else stringify_path(path)
        return self._tree_of(
            root,
            self._lookup_path_or_root(path),
            recursion_limit=recursion_limit,
            max_display=max_display,
            display_size=display_size,
            prefix=prefix,
            is_last=is_last,
            first=first,
            indent_size=indent_size,
        )

    def _tree_of(self, root: str, path: S3Path | None, **kwargs: Any) -> str:
        """Return the tree of a converted path, as :meth:`tree` does.

        Args:
            root: The name of the root, as the first line prints it.
            path: The root, as converted, or None for the root of the
                filesystem.
            **kwargs: The other arguments of :meth:`tree`.

        Returns:
            The tree as a string.
        """
        return _S3TreeListing(self, root, path).tree(path=root, **kwargs)

    def get_mapper(
        self,
        root: str | os.PathLike[str] | S3Path = "",
        check: bool = False,
        create: bool = False,
        missing_exceptions=None,
    ):
        """Return a key/value store at a path, as fsspec's ``get_mapper()`` does.

        Args:
            root: The root path of the store, as a string or an ``os.PathLike``,
                or an ``S3Path``, which is written by ``str()`` of it.
                A root that starts with a protocol of the class written as
                ``s3::`` is written with ``s3://``, which fsspec joins with
                the keys of the store; any other root is passed as it is.
            check: Whether to check that the root is writable.
            create: Whether to create the root if it does not exist.
            missing_exceptions: The exceptions that mean a missing key.

        Returns:
            The ``fsspec.mapping.FSMap`` of the root.
        """
        root = str(root) if isinstance(root, S3Path) else stringify_path(root)
        protocols = (self.protocol,) if isinstance(self.protocol, str) else self.protocol
        if root.startswith(tuple(f"{p}::" for p in protocols)):
            # fsspec joins the root with the keys before it removes the
            # protocol, which would leave a slash after "s3::".
            root = self.unstrip_protocol(root)
        return super().get_mapper(
            root,
            check=check,
            create=create,
            missing_exceptions=missing_exceptions,
        )

    @classmethod
    def _strip_protocol(cls, path):
        """Remove the protocol and the trailing slashes from a path.

        As :meth:`S3Path.strip_protocol` with the protocols of the class.

        Args:
            path: The path, an ``os.PathLike``, or a list of them.

        Returns:
            The path without the protocol, or a list of them.

        Raises:
            ValueError: If a path starts with two protocols.
        """
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        return S3Path.strip_protocol(stringify_path(path), cls.protocol) or cls.root_marker

    @classmethod
    def _parent(cls, path):
        """Return the parent of a path, as :meth:`S3Path.parent_name` does.

        Args:
            path: The path.

        Returns:
            The parent path, without the protocol.
        """
        # As fsspec joins the parent to the root marker.
        parent = S3Path.parent_name(cls._strip_protocol(path))
        return cls.root_marker + parent.lstrip(cls.root_marker)

    @classmethod
    def _written_path(cls, path: str | os.PathLike[str] | S3Path) -> S3Path:
        """Convert the path of a single-object method, which addresses the key as written.

        The entry of the methods that read or write one object, such as
        ``cat_file()``, ``pipe_file()`` or ``rm_file()``: one protocol of the
        class is removed, as :meth:`_strip_protocol` removes it, but the
        trailing slashes are kept: ``s3://bucket/dir/`` is the key ``dir/``,
        and ``s3://bucket//`` the key ``/``.

        Args:
            path: The path, an ``os.PathLike``, or an ``S3Path``, which is
                returned as it is.

        Returns:
            The path.

        Raises:
            ValueError: If the path is not a valid S3 path, such as the root
                path or a path that starts with two protocols.
        """
        if isinstance(path, S3Path):
            return path
        return S3Path.parse(stringify_path(path), cls.protocol)

    @classmethod
    def _lookup_path(cls, path: str | os.PathLike[str] | S3Path) -> S3Path:
        """Convert the path of a lookup, a listing or ``open()``, as fsspec normalizes it.

        The entry of the methods that look a path up or list it: the path
        string without the protocol and the trailing slashes, as
        :meth:`_strip_protocol` returns it, is parsed without a protocol, so
        that a path such as ``myfs://s3://bucket/key`` of a class whose
        protocol is ``myfs`` names no bucket. An ``S3Path`` names its object
        by its key as written and its directory by the key without the
        trailing slashes (see :meth:`S3Object.directory_of`).

        Args:
            path: The path, an ``os.PathLike``, or an ``S3Path``, which is
                returned as it is.

        Returns:
            The path.

        Raises:
            ValueError: If the path is not a valid S3 path, such as the root
                path or a path that starts with two protocols.
        """
        if isinstance(path, S3Path):
            return path
        return S3Path.parse(cls._strip_protocol(path), ())

    @classmethod
    def _lookup_path_or_root(cls, path: str | os.PathLike[str] | S3Path) -> S3Path | None:
        """Convert the path of a lookup or a listing that accepts the root, as :meth:`_lookup_path`.

        Args:
            path: The path, an ``os.PathLike``, or an ``S3Path``.

        Returns:
            The path, or None for the root (``""``, ``"/"`` or ``"s3://"``, or
            the ``S3Path`` without a bucket that :meth:`S3Object.to_path`
            returns for the entry of the root).

        Raises:
            ValueError: If the path is not a valid S3 path.
        """
        if isinstance(path, S3Path):
            return path if path.bucket else None
        name = cls._strip_protocol(path)
        # The root marker of a subclass, such as "/", is the root too.
        return S3Path.parse(name, ()) if name not in ("", "/") else None

    @classmethod
    def _batch_path(cls, path: Any, pattern: bool = False, literal: bool = False) -> Any:
        """Convert a path of a batch method, whose glob patterns and trailing slashes fsspec reads.

        The entry of the methods that expand or pair paths, such as
        ``rm()``, ``cat()``, ``copy()``, ``get()`` or ``put()``: one protocol
        of the class is removed, and the rest of the string is kept for the
        expansion and the pairing, which read its glob characters and
        trailing slashes as fsspec does. The string is checked before any
        request: a literal path must be an S3 path, and the bucket of a glob
        pattern, unless it has glob characters itself, a bucket name. The
        root path is returned for the methods that decide what it means: as
        given, or as ``""`` if it has a protocol that only the class reads. An
        ``S3Path`` is returned as it is, and names its bucket, key and version
        as they are (see :meth:`_lookup_path`).

        Args:
            path: The path, an ``os.PathLike``, or an ``S3Path``.
            pattern: Whether the string is a pattern of ``glob()``, which
                reads glob characters also before what looks like a version
                ID query (see :meth:`S3Path.is_glob`).
            literal: Whether the string is a path of a list paired with
                another list, which is used as written, also with glob
                characters, and must be an S3 path, not the root.

        Returns:
            The path string without the protocol, or the ``S3Path``. Other
            objects are returned as ``stringify_path`` returns them.

        Raises:
            ValueError: If the path is not a valid S3 path or glob pattern,
                such as a path that starts with two protocols.
        """
        if isinstance(path, S3Path):
            return path
        raw = stringify_path(path)
        if not isinstance(raw, str):
            return raw
        name = S3Path.remove_protocol(raw, cls.protocol)
        if literal:
            # Parsed as given, so that an error names the path as given.
            S3Path.parse(raw, cls.protocol)
            return name
        stripped = cls._strip_protocol(name)
        if stripped in ("", "/"):
            # The root as given, which the method names in its errors, where
            # the default protocols, those of the internal S3FileSystem of
            # AioS3FileSystem, read it as the root too.
            return raw if not S3Path.strip_protocol(raw) else name
        if has_magic(stripped) if pattern else S3Path.is_glob(stripped):
            bucket = stripped.partition("/")[0]
            if bucket and not has_magic(bucket):
                S3Path.parse(bucket, ())
        else:
            S3Path.parse(stripped, ())
        return name

    @classmethod
    def _batch_paths(cls, path: Any, literal: bool = False) -> Any:
        """Convert the paths of a batch method, as :meth:`_batch_path` converts each.

        A tuple becomes a list, so that the methods pair and expand it as a
        list.

        Args:
            path: A path, or a list or tuple of paths.
            literal: Whether a list is paired with another list, as for
                :meth:`_batch_path`.

        Returns:
            The converted path, or a new list of the converted paths.

        Raises:
            ValueError: If a path is not a valid S3 path or glob pattern.
        """
        if isinstance(path, (list, tuple)):
            return [cls._batch_path(p, literal=literal) for p in path]
        return cls._batch_path(path)

    def unstrip_protocol(self, name: str | os.PathLike[str] | S3Path) -> str:
        """Add the protocol to a path, as :meth:`S3Path.unstrip_protocol` does.

        Args:
            name: The path, as a string or an ``os.PathLike``, or an
                ``S3Path``, which is written by ``str()`` of it.

        Returns:
            The path with a protocol of the class, written with ``://``.
        """
        return S3Path.unstrip_protocol(str(stringify_path(name)), self.protocol)

    @staticmethod
    def _stringify_paths(path: Any) -> Any:
        """Convert an ``os.PathLike`` local path, or those of a list or tuple, to strings.

        The local sources of ``put()`` are converted with fsspec's
        ``stringify_path``; the S3 paths are converted by
        :meth:`_batch_paths`. A tuple becomes a list, so that the methods
        pair and expand it as a list.

        Args:
            path: A path, or a list or tuple of paths.

        Returns:
            The converted path, or a new list of the converted paths.
            Strings are returned unchanged.
        """
        if isinstance(path, (list, tuple)):
            return [stringify_path(p) for p in path]
        return stringify_path(path)

    def expand_path(self, path, recursive=False, maxdepth=None, **kwargs) -> list[str]:
        """Expand glob patterns and directories into the paths they match.

        As in fsspec, except that a path with a version ID names that version
        of an object: it is not a glob pattern, although its ``?`` is one in
        fsspec, nor is anything expanded below it. With ``recursive``, it is
        included only if the version exists, as fsspec includes a path that
        exists. ``assume_literal`` takes a single path string as a path too,
        which fsspec expands as a glob pattern.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to include the paths below the directories.
            maxdepth: Maximum depth of the expansion, at least 1.
            **kwargs: Additional arguments passed to ``glob`` and ``find``,
                and ``assume_literal``, with which the path strings are paths,
                not glob patterns.

        Returns:
            The sorted matching paths.

        Raises:
            ValueError: If ``maxdepth`` is less than 1, or a path with a
                version ID is not an S3 path, such as a bucket path with a
                version.
            FileNotFoundError: If nothing matches.
        """
        # The expansion is sorted by name; a name of two paths is returned once.
        return list(
            dict.fromkeys(
                name
                for name, _ in self._expand_paths(
                    self._batch_paths(path), recursive, maxdepth, **kwargs
                )
            )
        )

    def _expand_paths(
        self, path, recursive: bool = False, maxdepth: int | None = None, **kwargs
    ) -> list[tuple[str, str | S3Path]]:
        """Expand glob patterns and directories as :meth:`expand_path`, with the paths they name.

        A path that the caller passes names itself, as the string that
        :meth:`expand_path` returns. A path that a listing returns names the
        bucket and key of its entry (see :meth:`S3Object.to_path`), also when its
        name ends in what looks like a version ID query, and the expansion
        below a matched directory lists it by its key prefix. As in fsspec,
        the directories are expanded below the matches of a recursive glob
        pattern.

        Args:
            path: S3 path, glob pattern, or list of them, as
                :meth:`_batch_paths` converts them.
            recursive: Whether to include the paths below the directories.
            maxdepth: Maximum depth of the expansion, at least 1.
            **kwargs: Additional arguments passed to ``glob`` and ``find``,
                and ``assume_literal``, as in fsspec.

        Returns:
            The names, as :meth:`expand_path` returns them, and the paths
            that they name, sorted by name: the name itself for a path that
            the caller passed, which the caller parses as a path string, and
            an ``S3Path`` for a listed entry. A path that the caller passed
            and a listed entry that name the same object are returned once,
            as the first of them.

        Raises:
            ValueError: If ``maxdepth`` is less than 1, or a path with a
                version ID is not an S3 path, such as a bucket path with a
                version.
            FileNotFoundError: If nothing matches.
        """
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        versions, others = self._split_version_paths(path)
        # Insertion-ordered set of the names and the paths that they name.
        out: dict[tuple[str, str | S3Path], None] = {
            (str(p), p): None for p in versions if not recursive or self.exists(p)
        }
        if others:
            try:
                out.update(self._expand_unversioned(others, recursive, maxdepth, **kwargs))
            except FileNotFoundError:
                if not out:
                    raise
        if not out:
            raise FileNotFoundError(path)
        # The first name and path of each object, by what the path names.
        expanded: dict[S3Path | str, tuple[str, str | S3Path]] = {}
        for name, target in out:
            try:
                identity: S3Path | str = S3Path.of(target)
            except ValueError:
                # Such as the root path, which names no bucket.
                identity = target
            expanded.setdefault(identity, (name, target))
        return sorted(expanded.values(), key=lambda item: item[0])

    def _expand_unversioned(
        self, paths: list[str | S3Path], recursive: bool, maxdepth: int | None, **kwargs
    ) -> dict[tuple[str, str | S3Path], None]:
        """Expand paths without a version ID as fsspec's ``expand_path()`` does.

        As :meth:`_expand_paths` describes: a path that the caller passes
        names itself, and a listed entry names its bucket and key. As in
        fsspec, a recursive glob pattern that matches nothing raises
        ``FileNotFoundError`` when the matches are expanded below. An
        ``S3Path`` is no glob pattern; it is named by ``str()`` of it, and a
        recursive expansion includes it only if its entry has that name,
        such as an object of its key, and not the directory ``bucket/dir`` of
        the key ``dir/`` (see :meth:`S3Object.directory_of`), with the
        entries listed under that directory.

        Args:
            paths: The paths and glob patterns, without the protocol, and the
                ``S3Path`` objects.
            recursive: Whether to include the paths below the directories.
            maxdepth: Maximum depth of the expansion.
            **kwargs: Additional arguments passed to ``glob`` and ``find``,
                and ``assume_literal``, as in fsspec.

        Returns:
            The insertion-ordered names and the paths that they name.

        Raises:
            FileNotFoundError: If nothing matches, or a recursive glob pattern
                matches nothing.
        """
        assume_literal = kwargs.pop("assume_literal", False)
        # The expansion asks glob() for the entries.
        kwargs.pop("detail", None)
        out: dict[tuple[str, str | S3Path], None] = {}
        names: set[str] = set()

        def add(name: str, target: str | S3Path) -> None:
            """Add a name and the path that it names.

            Args:
                name: The name.
                target: The path.
            """
            out[(name, target)] = None
            names.add(name)

        for p in paths:
            if isinstance(p, S3Path):
                if recursive:
                    # With the directories, as for a path string.
                    for f, target in self._find_paths(
                        p, maxdepth=maxdepth, **{**kwargs, "withdirs": True}
                    ):
                        add(f.name, target)
                name = str(p)
                if name not in names and (not recursive or self._names_entry(p)):
                    add(name, p)
                continue
            if not assume_literal and S3Path.is_glob(p):
                matches = cast(
                    dict[str, S3Object], self.glob(p, maxdepth=maxdepth, detail=True, **kwargs)
                )
                for name, match in matches.items():
                    add(name, match.to_path())
                # As fsspec expands the matches, one level fewer deep.
                if recursive and not (maxdepth is not None and maxdepth <= 1):
                    if not matches:
                        # As fsspec's expansion of no paths raises.
                        raise FileNotFoundError([])
                    depth = maxdepth - 1 if maxdepth is not None else None
                    for match in matches.values():
                        for f, target in self._find_under(
                            match,
                            depth,
                            withdirs=True,
                            prefix=kwargs.get("prefix", ""),
                            refresh=kwargs.get("refresh", False),
                        ):
                            add(f.name, target)
                continue
            if recursive:
                # With the directories, also when a caller's get() passes
                # withdirs, which glob() above follows.
                for f, target in self._find_paths(
                    p, maxdepth=maxdepth, **{**kwargs, "withdirs": True}
                ):
                    add(f.name, target)
            if p not in names and (not recursive or self.exists(p)):
                add(p, p)
        if not out:
            raise FileNotFoundError(paths)
        return out

    def _names_entry(self, path: S3Path) -> bool:
        """Return whether an ``S3Path`` names an entry by ``str()`` of it.

        Args:
            path: The path.

        Returns:
            Whether the path exists, as :meth:`info` looks it up, under its
            own name: an object of its key, or a directory or bucket of that
            name, but not the directory of a key without its trailing slashes.
        """
        try:
            return bool(self._info_entry(path)["name"] == str(path))
        except FileNotFoundError:
            return False

    def _split_version_paths(self, path: Any) -> tuple[list[str | S3Path], list[str | S3Path]]:
        """Split paths into those with a version ID and the others.

        Each list keeps the order of the paths.

        Args:
            path: S3 path, glob pattern, or list of them, as
                :meth:`_batch_paths` converts them.

        Returns:
            Tuple of the paths with a version ID and the other paths: the
            strings without the trailing slashes, as :meth:`_strip_protocol`
            returns them, and the ``S3Path`` objects as they are.
        """
        versions: list[str | S3Path] = []
        others: list[str | S3Path] = []
        for p in [path] if isinstance(path, (str, os.PathLike, S3Path)) else path:
            if isinstance(p, S3Path):
                (versions if p.version_id else others).append(p)
                continue
            name = self._strip_protocol(p)
            has_version = S3Path._split_version_id(name)[1] is not None
            (versions if has_version else others).append(name)
        return versions, others

    def exists(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> bool:
        """Check if an S3 path exists.

        Determines whether a bucket, object, or prefix exists in S3.
        Uses caching and efficient head operations to minimize API calls.

        Args:
            path: S3 path to check (e.g., "s3://bucket" or "s3://bucket/key").
            **kwargs: Additional arguments including:
                refresh: If True, bypass the cache and query S3.
                ExpectedBucketOwner, RequestPayer, SSECustomerAlgorithm,
                SSECustomerKey, SSECustomerKeyMD5: The request parameters
                on which the authorization of the requests depends, as
                described in :meth:`info`, which also tells when cached
                listings are not used. Other request parameters are
                ignored.

        Returns:
            True if the path exists, False otherwise. A bucket that HeadBucket
            denies access to (403) exists.

        Raises:
            PermissionError: If the lookup of an object is denied (403).
                Without ``s3:ListBucket`` on the bucket, S3 also answers 403
                for a key that does not exist.

        Example:
            >>> fs = S3FileSystem()
            >>> fs.exists("s3://my-bucket/file.txt")
            >>> fs.exists("s3://my-bucket/")
        """
        refresh = kwargs.pop("refresh", False)
        s3_path = self._lookup_path_or_root(path)
        if s3_path is None:
            # The root always exists.
            return True
        listed = self._listings_check(kwargs, s3_path)
        lookup_kwargs = self._lookup_params(kwargs, s3_path)
        # The cached listings are made with the filesystem's own parameters.
        use_listings = not refresh and not lookup_kwargs and listed
        try:
            if use_listings and self._listing_cache.get_entry(s3_path) is not None:
                return True
            if s3_path.key:
                return bool(self._request_info(s3_path, refresh, lookup_kwargs))
        except FileNotFoundError:
            return False
        try:
            file = self._head_bucket(s3_path.bucket, refresh=refresh, lookup_kwargs=lookup_kwargs)
        except PermissionError:
            # HeadBucket answers 403 for a bucket that exists but that the
            # caller may not access.
            return True
        return bool(file)

    def isfile(self, path: str | os.PathLike[str] | S3Path) -> bool:
        """Return whether a path is a file, as fsspec's ``isfile()`` does.

        Unlike fsspec, only an ``OSError`` of the lookup, such as a missing
        or denied path, means False; a path that is not an S3 path raises
        ``ValueError``, as in the other methods.

        Args:
            path: The path, as for :meth:`info`.

        Returns:
            Whether the path is an object.

        Raises:
            ValueError: If the path is not an S3 path.
        """
        try:
            return bool(self.info(path)["type"] == S3ObjectType.S3_OBJECT_TYPE_FILE)
        except OSError:
            return False

    def rm_file(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> None:
        """Delete an S3 object with DeleteObject.

        Does nothing for a bucket path. If the path has a version ID, that
        version is deleted.

        Args:
            path: S3 path (s3://bucket/key) of the object to delete.
            **kwargs: Additional parameters passed to the DeleteObject API,
                such as ``RequestPayer``. Those that it does not accept are
                ignored, for fsspec compatibility.

        Raises:
            TypeError: If kwargs has ``bucket``, ``key`` or ``version_id``,
                or ``Bucket``, ``Key`` or ``VersionId``, which the path gives.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        if not s3_path.key:
            return
        for name in ("bucket", "key", "version_id", "Bucket", "Key", "VersionId"):
            if name in kwargs:
                raise TypeError(f"rm_file() got multiple values for keyword argument '{name}'")
        _logger.debug(f"Delete object: {s3_path.uri}")
        try:
            with self._evicting_stale(s3_path):
                self.core.delete_object(
                    s3_path, **self.core.operation_params("delete_object", kwargs)
                )
        finally:
            # Also after a failure, which may have deleted the object.
            self._listing_cache.invalidate_path(s3_path)

    def rm(self, path, recursive=False, maxdepth=None, batch_size=None, **kwargs) -> None:
        """Delete objects with DeleteObjects requests.

        Expands the paths with ``expand_path`` and deletes the matched objects
        in parallel requests of up to ``S3DeleteBatch.MAX_KEYS`` keys each,
        one set of requests per bucket. A path with a version ID deletes that
        version without expansion.

        Unlike the other batch operations, ``rm`` sends every DeleteObjects
        request, also after another has failed, and raises once all of them
        have ended: the first exception that a request raised, in the order
        of the requests, with a note that lists the objects that S3 reported
        as not deleted, or else an ``OSError`` that lists them. An interrupt
        cancels the requests that have not started.

        Args:
            path: S3 path (s3://bucket/key) or list of paths to delete.
            recursive: Whether to delete all objects below the paths.
            maxdepth: Maximum depth to expand when ``recursive`` is True.
            batch_size: Number of DeleteObjects requests to send at the same
                time. By default the ``batch_size`` of the filesystem; None or
                -1 there is ``max_workers``. ``max_workers`` is a deprecated
                alias.
            **kwargs: Additional parameters passed to the DeleteObjects API.
                ``Quiet`` (default True) sets the quiet mode of the requests.

        Raises:
            ValueError: If a path is a bucket, or ``batch_size`` is neither
                positive, -1, nor None.
            TypeError: If both ``batch_size`` and ``max_workers`` are given.
            OSError: If S3 could not delete some of the objects.
        """
        path = self._batch_paths(path)
        max_workers = self._delete_batch_limit(batch_size, kwargs)
        paths = self._delete_paths(path, recursive=recursive, maxdepth=maxdepth)
        self._delete_objects(paths, max_workers=max_workers, **kwargs)

    def _delete_batch_limit(self, batch_size: int | None, kwargs: dict[str, Any]) -> int:
        """Return the number of DeleteObjects requests of ``rm()`` to send at once.

        Args:
            batch_size: The ``batch_size`` argument of ``rm()``.
            kwargs: The other arguments of ``rm()``, from which its deprecated
                alias ``max_workers`` is removed.

        Returns:
            The number of requests.

        Raises:
            ValueError: If the number is neither positive, -1, nor None.
            TypeError: If both ``batch_size`` and ``max_workers`` are given.
        """
        if "max_workers" in kwargs:
            if batch_size is not None:
                raise TypeError("rm() got both batch_size and its alias max_workers.")
            warnings.warn(
                "The max_workers argument of rm() is deprecated; use batch_size.",
                DeprecationWarning,
                stacklevel=3,
            )
            batch_size = kwargs.pop("max_workers")
        return self._batch_limit(batch_size)

    def _delete_paths(
        self,
        path: str | S3Path | list[str | S3Path],
        recursive: bool = False,
        maxdepth: int | None = None,
    ) -> list[str | S3Path]:
        """Expand the paths that ``rm()`` deletes (see :meth:`S3PathPairing.delete_paths`).

        Args:
            path: S3 path or list of paths, as :meth:`_batch_paths` converts
                them.
            recursive: Whether to include all objects below the paths.
            maxdepth: Maximum depth to expand when ``recursive`` is True.

        Returns:
            The paths with a version ID as given, followed by the paths that
            the expansion of the other paths names (see
            :meth:`_expand_paths`): the path strings that the caller passed,
            and the listed paths.

        Raises:
            ValueError: If a path is a bucket.
        """
        versioned_paths, unversioned_paths = S3PathPairing.delete_paths(path)
        paths: list[str | S3Path] = list(versioned_paths)
        if not unversioned_paths:
            # The expansion raises FileNotFoundError for no paths.
            return paths
        return paths + [
            target
            for _, target in self._expand_paths(
                unversioned_paths, recursive=recursive, maxdepth=maxdepth
            )
        ]

    def _create_executor(self, max_workers: int) -> _S3PoolScope:
        """Create the executor of the parallel requests of a file or an operation.

        The files of ``S3FileSystem`` and ``AioS3FileSystem`` and the
        parallel operations of both take their executors from this method.
        The requests run in the request pool of the filesystem, which they
        share, at most ``max_workers`` of those of the executor at once;
        shutting the executor down waits for its own requests only, and
        leaves the pool running.

        Args:
            max_workers: The maximum number of requests of the executor in
                the request pool at once.

        Returns:
            An executor on the request pool of the filesystem.

        Raises:
            ValueError: If ``max_workers`` is not positive.
        """
        return _S3PoolScope(self._request_pool, max_workers)

    def _map(
        self,
        fn: Callable[[ItemT], T],
        items: Iterable[ItemT],
        max_workers: int | None = None,
        **kwargs: Any,
    ) -> S3MapResult[T]:
        """Run the parallel requests of an operation in a scope of their own.

        See :meth:`S3Executor.map() <pyathena.filesystem.s3_executor.S3Executor.map>`.
        The scope is shut down without another wait, since the map has waited
        for the calls that it started, unless a second interrupt stopped it.

        Args:
            fn: The request to run for each item.
            items: The items.
            max_workers: Maximum number of parallel requests. Defaults to
                ``self.max_workers``.
            **kwargs: The options of ``S3Executor.map()``.

        Returns:
            The results of the requests.
        """
        executor = self._create_executor(max_workers=max_workers or self.max_workers)
        try:
            return executor.map(fn, items, **kwargs)
        finally:
            executor.shutdown(wait=False)

    @staticmethod
    def _check_batch_size(batch_size: int | None) -> int | None:
        """Check a ``batch_size`` argument.

        Args:
            batch_size: The argument.

        Returns:
            The argument.

        Raises:
            ValueError: If it is neither positive, -1, nor None.
        """
        if batch_size is not None and batch_size != -1 and batch_size <= 0:
            raise ValueError("batch_size must be a positive integer, -1, or None.")
        return batch_size

    def _batch_limit(self, batch_size: int | None) -> int:
        """Return the number of calls of a batch operation that may run at once.

        Args:
            batch_size: The ``batch_size`` of the call. None takes that of the
                filesystem; None or -1 there is ``max_workers``, the size of
                the request pool.

        Returns:
            The number of calls.

        Raises:
            ValueError: If ``batch_size`` is neither positive, -1, nor None.
        """
        batch_size = self._check_batch_size(batch_size)
        if batch_size is None:
            batch_size = self.batch_size
        if batch_size is None or batch_size == -1:
            return self.max_workers
        return batch_size

    def _batch_kwargs(self, concurrency: int, kwargs: dict[str, Any]) -> dict[str, Any]:
        """Return the arguments of the per-object calls of a batch operation.

        With several calls at once, each object gets ``max_workers //
        concurrency`` parallel requests, at least one, so that a batch keeps
        about ``max_workers`` requests in the request pool. A ``max_workers``
        of the caller is capped at that; None or 0 takes it, also for a
        single call, which then gets the ``max_workers`` of the filesystem.

        Args:
            concurrency: The number of calls that run at once.
            kwargs: The arguments that the caller gave the operation.

        Returns:
            The arguments of each call.
        """
        given = kwargs.get("max_workers")
        if concurrency <= 1:
            if "max_workers" in kwargs and not given:
                return {k: v for k, v in kwargs.items() if k != "max_workers"}
            return kwargs
        window = max(1, self.max_workers // concurrency)
        return {**kwargs, "max_workers": min(given, window) if given else window}

    def _run_batch(
        self,
        fn: Callable[[ItemT], T],
        items: list[ItemT],
        concurrency: int,
        counts: Callable[[BaseException], bool] | None = None,
    ) -> S3MapResult[T]:
        """Run the per-object calls of a batch operation.

        The calls are composite: each one waits for requests of its object in
        the request pool. They run in threads of a pool of their own, at most
        ``concurrency`` at once, and never in the request pool. A single
        item runs in the calling thread, as the map would: not once an
        enclosing stop scope has stopped, and a ``CancelledError`` always
        counts. See :meth:`S3Executor.map()
        <pyathena.filesystem.s3_executor.S3Executor.map>` for the failures,
        interrupts, and ``counts``.

        Args:
            fn: The call to run for each item.
            items: The items, in the order of the results.
            concurrency: The number of calls that run at once.
            counts: Whether a failure stops the batch, by default every one.

        Returns:
            The results of the calls.
        """
        if len(items) == 1:
            raise_if_stopped("start the batch")
            try:
                return S3MapResult([fn(items[0])], None)
            except Exception as e:
                if counts is None or isinstance(e, CancelledError) or counts(e):
                    raise
                return S3MapResult([e], None)
        executor = S3ThreadPool(max_workers=concurrency)
        try:
            return executor.map(fn, items, counts=counts)
        finally:
            # The map has waited for the calls that it started, unless a
            # second interrupt stopped it.
            executor.shutdown(wait=False)

    def _delete_objects(
        self,
        paths: list[str | S3Path],
        etags: Mapping[S3Path, str | None] | None = None,
        /,
        max_workers: int | None = None,
        **kwargs,
    ) -> None:
        """Delete objects with DeleteObjects requests grouped by bucket.

        Args:
            paths: Paths of the objects to delete. Bucket paths are skipped.
            etags: The ETag that an object must still have to be deleted, by
                path (see :class:`S3DeleteBatch`).
            max_workers: Maximum number of parallel requests. Defaults to
                ``self.max_workers``.
            **kwargs: Additional parameters passed to the DeleteObjects API.
                ``Quiet`` (default True) sets the quiet mode of the requests.

        Raises:
            TypeError: If kwargs has ``Bucket`` or ``Delete``.
            OSError: If S3 could not delete some of the objects.
        """
        batches, params = self._delete_batches(paths, etags, **kwargs)
        if not batches:
            return

        # Every request runs also after another failed, and an interrupt
        # cancels those that have not started.
        mapped = self._map(
            functools.partial(self._delete_batch, **params),
            batches,
            max_workers=max_workers,
            stop_on_failure=False,
        )
        S3DeleteResult.raise_for_errors(mapped.results)

    @staticmethod
    def _delete_batches(
        paths: list[str | S3Path], etags: Mapping[S3Path, str | None] | None = None, /, **kwargs
    ) -> tuple[list[S3DeleteBatch], dict[str, Any]]:
        """Group the objects that ``rm`` deletes into DeleteObjects batches.

        Args:
            paths: Paths of the objects to delete. Bucket paths are skipped.
            etags: The ETag that an object must still have to be deleted, by
                path.
            **kwargs: Additional parameters of the DeleteObjects API.
                ``Quiet`` (default True) sets the quiet mode of the batches.

        Returns:
            The batches, and the parameters of their requests without
            ``Quiet``.

        Raises:
            TypeError: If kwargs has ``Bucket`` or ``Delete``.
        """
        for name in ("Bucket", "Delete"):
            if name in kwargs:
                raise TypeError(f"rm() got an unexpected keyword argument '{name}'")
        quiet = kwargs.pop("Quiet", True)
        s3_paths = [S3Path.parse(p) if isinstance(p, str) else p for p in paths]
        # The expansion of a pattern such as "bucket/**" names the bucket
        # itself when a key starts with "/" (the directory "bucket/").
        batches = S3DeleteBatch.from_paths([p for p in s3_paths if p.key], quiet=quiet, etags=etags)
        return batches, kwargs

    def _delete_batch(self, batch: S3DeleteBatch, **kwargs) -> S3DeleteResult:
        """Delete a batch and invalidate the cache of its objects.

        The cache is invalidated when the request has finished, also when it
        fails, because S3 may have deleted some of the objects.

        Args:
            batch: The objects to delete.
            **kwargs: Additional parameters passed to the DeleteObjects API.

        Returns:
            The result of the request.
        """
        try:
            with self._evicting_stale(S3Path(batch.bucket)):
                return self.core.delete_objects(batch, **kwargs)
        finally:
            for path in batch.objects:
                self._listing_cache.invalidate_path(path)

    def mkdir(
        self, path: str | os.PathLike[str] | S3Path, create_parents: bool = True, **kwargs
    ) -> None:
        """Create an S3 bucket.

        S3 has no real directories below the bucket level; creating a key
        prefix requires no operation. This method creates the bucket when the
        path points at a bucket (or when ``create_parents`` is True and the
        bucket does not exist yet), and does nothing for key prefixes under
        an existing bucket.

        Bucket lifecycle operations are disabled by default because they are
        infrastructure-level changes; pass ``allow_bucket_creation=True`` to
        the filesystem constructor to enable bucket creation.

        Args:
            path: S3 path (e.g., "s3://bucket" or "s3://bucket/prefix").
            create_parents: If True, create the bucket when it does not exist,
                even if the path contains a key prefix.
            **kwargs: Additional arguments including:

                - ``acl``: Canned ACL to apply to the bucket.
                - ``region_name``: Region to create the bucket in. Defaults to
                  the client's region.

                Other parameters that the CreateBucket API accepts, such as
                ``ObjectLockEnabledForBucket``, are passed to it; the others
                are ignored, for fsspec compatibility.

        Raises:
            FileExistsError: If the path is a bucket that already exists.
            FileNotFoundError: If the bucket does not exist and
                ``create_parents`` is False.
            PermissionError: If the bucket would be created but bucket
                creation is not enabled on this filesystem instance.
            ValueError: If the ACL is invalid, the path is empty, or
                botocore rejects the parameters of the CreateBucket request.
        """
        s3_path = self._lookup_path_or_root(path)
        if s3_path is None:
            raise ValueError("Cannot create the root directory.")
        # Looked up with HeadBucket when the answer decides whether the
        # bucket is created or FileExistsError is raised, since the cache may
        # predate a bucket that another client has created or deleted. A key
        # prefix that cannot create the bucket uses the cache. A bucket that
        # HeadBucket denies access to (403) exists, as for exists().
        if self.exists(
            S3Path(s3_path.bucket), refresh=not s3_path.key or self.allow_bucket_creation
        ):
            if not s3_path.key:
                # Requested to create a bucket, but the bucket already exists.
                raise FileExistsError(s3_path.bucket)
            # Do nothing as the bucket already exists.
        elif not s3_path.key or create_parents:
            if not self.allow_bucket_creation:
                raise PermissionError(
                    "Bucket creation is disabled. "
                    "Set allow_bucket_creation=True on the filesystem to enable it."
                )
            self.core.create_bucket(
                s3_path.bucket,
                acl=kwargs.pop("acl", None),
                region_name=kwargs.pop("region_name", None),
                **self.core.operation_params("create_bucket", kwargs),
            )
            self._listing_cache.invalidate_bucket(s3_path.bucket)
        else:
            # exists() has already confirmed the bucket does not exist,
            # and it is not requested to be created.
            raise FileNotFoundError(s3_path.bucket)

    def makedirs(self, path: str | os.PathLike[str] | S3Path, exist_ok: bool = False) -> None:
        """Recursively create a directory, creating the bucket if necessary.

        Creating the bucket requires ``allow_bucket_creation=True`` on the
        filesystem constructor; see :meth:`mkdir`.

        Args:
            path: S3 path (e.g., "s3://bucket" or "s3://bucket/prefix").
            exist_ok: If False, raise FileExistsError when the path is a
                bucket that already exists.

        Raises:
            FileExistsError: If the path is a bucket that already exists and
                ``exist_ok`` is False.
            PermissionError: If the bucket would be created but bucket
                creation is not enabled on this filesystem instance.
        """
        try:
            self.mkdir(path, create_parents=True)
        except FileExistsError:
            if not exist_ok:
                raise

    def rmdir(self, path: str | os.PathLike[str] | S3Path) -> None:
        """Remove an S3 bucket, which must be empty.

        S3 has no real directories below the bucket level, so only bucket
        paths can be removed.

        Bucket lifecycle operations are disabled by default because they are
        infrastructure-level changes; pass ``allow_bucket_deletion=True`` to
        the filesystem constructor to enable bucket deletion.

        Args:
            path: S3 bucket path (e.g., "s3://bucket").

        Raises:
            FileExistsError: If the path contains a key that exists. The user
                may have meant ``rm(path, recursive=True)``.
            FileNotFoundError: If the path contains a key that does not exist,
                or the bucket does not exist.
            PermissionError: If bucket deletion is not enabled on this
                filesystem instance.
            OSError: If the bucket is not empty.
        """
        s3_path = self._lookup_path(path)
        if s3_path.key:
            if self.exists(s3_path):
                # The user may have meant rm(path, recursive=True).
                raise FileExistsError(str(s3_path))
            raise FileNotFoundError(str(s3_path))
        if not self.allow_bucket_deletion:
            raise PermissionError(
                "Bucket deletion is disabled. "
                "Set allow_bucket_deletion=True on the filesystem to enable it."
            )

        try:
            self.core.delete_bucket(s3_path.bucket)
        except FileNotFoundError:
            # NoSuchBucket: the entries cached of the bucket are stale too.
            self._listing_cache.invalidate_bucket(s3_path.bucket)
            raise
        self._listing_cache.invalidate_bucket(s3_path.bucket)

    def touch(
        self, path: str | os.PathLike[str] | S3Path, truncate: bool = True, **kwargs
    ) -> dict[str, Any]:
        """Create an empty object with PutObject.

        Args:
            path: S3 path (s3://bucket/key) of the object.
            truncate: If True, replace an existing object with an empty one;
                if False, raise if the object exists, as HeadObject finds it
                or as PutObject, sent with ``IfNoneMatch="*"``, reports it. A
                key that is only a prefix of other keys has no object.
            **kwargs: Additional parameters passed to the PutObject API,
                except ``Body``: the object is empty.

        Returns:
            The PutObject response as botocore returns it, including
            ``ResponseMetadata``, as s3fs returns it.

        Raises:
            TypeError: If kwargs has ``Body``, ``Bucket`` or ``Key``.
            ValueError: If the path has a version ID, is a bucket, or exists
                while ``truncate`` is False.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        if s3_path.version_id:
            raise ValueError("Cannot touch the file with the version specified.")
        if "Body" in kwargs:
            raise TypeError("touch() creates an empty object; use pipe_file() to write data.")
        if not s3_path.key:
            raise ValueError("Cannot touch the bucket.")
        exists = "Cannot touch the existing file without specifying truncate."
        if not truncate:
            if self._key_exists(s3_path, self.core.authorization_params(kwargs)):
                raise ValueError(exists)
            kwargs = {"IfNoneMatch": "*", **kwargs}

        try:
            with self._evicting_stale(s3_path):
                return self.core.call(
                    self.core.client.put_object, Bucket=s3_path.bucket, Key=s3_path.key, **kwargs
                )
        except FileExistsError as e:
            if truncate:
                raise
            raise ValueError(exists) from e
        finally:
            # Also after a failure, which may have written the object, and
            # after a 412, which shows that the object exists.
            self._listing_cache.invalidate_path(s3_path)

    def mv(self, path1, path2, recursive=False, maxdepth=None, batch_size=None, **kwargs) -> None:
        """Move files from one S3 location to another.

        Copies the files to the destinations that ``copy()`` gives them, and
        then deletes only the source objects that were copied. fsspec's
        ``AbstractFileSystem.mv()`` instead removes ``path1`` by expanding it
        again, which also deletes copies placed where ``path1`` matches them
        and files that ``maxdepth`` kept from being copied. A file whose
        destination is the file itself is left in place, and directories,
        which S3 does not store as objects, are not copied. A ``null`` version
        moved onto its key is copied and deleted only when bucket versioning
        is enabled. Without versioning, or with versioning suspended, that
        move is left in place because the copy would replace the version
        that the deletion removes.

        Comparing a ``null`` version with its unversioned key calls
        GetBucketVersioning once per bucket during the move's planning and
        requires ``s3:GetBucketVersioning``. The result is not cached across
        moves. Directory buckets and their access points do not support
        versioning and need no lookup.
        A source without a version whose destination conflicts with another
        pair is looked up with HeadObject during the planning too.

        A bucket and its access points are names of the same objects. If a
        destination has the key of a source or of another destination under
        another bucket name, and one of the two names is an access point, the
        bucket of the access point is looked up with HeadBucket, and both
        paths are compared in it. HeadBucket requires ``s3:ListBucket``, or
        ``s3express:CreateSession`` for an access point of a directory
        bucket. A version other than ``null`` is distinct from its key.

        The files are copied in parallel as ``copy()`` copies them, and are
        deleted once every copy has succeeded; nothing is deleted after a
        failed copy. A source without a version ID is copied with
        ``CopySourceIfMatch`` on the ETag of its lookup, or on a
        ``CopySourceIfMatch`` of the caller, and deleted only if it still has
        that ETag, so that an object with another ETag that replaces it after
        its copy is kept; a source that another client deleted is no error.
        With only a ``CopySourceIfUnmodifiedSince`` of the caller, a
        CopyObject is not bound to an ETag (the parts of a multipart copy are
        bound to that of its HeadObject), and the source is deleted on the
        ETag of a lookup without the cache (see :meth:`_copy_file`). A source with a
        version ID is deleted by its version ID.

        Args:
            path1: Source S3 path, glob pattern, or list of paths.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to move the directories with their contents.
            maxdepth: Maximum depth of a recursive move.
            batch_size: Number of copies to run at the same time, as in
                ``copy()``.
            **kwargs: Additional S3 copy parameters passed to ``cp_file()``.
                The lookups and the deletion of the sources receive
                ``RequestPayer`` and the source's expected bucket owner (see
                :meth:`S3Core.copy_source_params`); the lookups also receive
                the source's SSE-C parameters.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, including one left in place,
                which is checked before anything is copied. A source without
                an object at its key, such as a directory, writes no
                destination and does not conflict. Also if ``batch_size`` is
                neither positive, -1, nor None, or if ``block_size`` or
                ``max_workers`` is invalid (see :meth:`cp_file`) and a source
                is paired, which is raised before anything is copied.
            FileNotFoundError: If a source does not exist, once the running
                copies have ended; nothing is deleted.
            OSError: If bucket versioning or the bucket of an access point
                cannot be read, before anything is copied, or, once every
                deletion has ended, if S3 did not delete a source, such as
                one that another object replaced after its copy
                (``PreconditionFailed``), which is kept.
        """
        paired = isinstance(path1, (list, tuple)) and isinstance(path2, (list, tuple))
        path1, path2 = self._batch_paths(path1, paired), self._batch_paths(path2, paired)
        if path1 == path2:
            return
        limit = self._batch_limit(batch_size)
        source_params = self.core.copy_source_params(kwargs)
        pairs = self._move_pairs(
            path1,
            path2,
            recursive=recursive,
            maxdepth=maxdepth,
            source_params=source_params,
        )
        if not pairs:
            return
        concurrency = min(limit, len(pairs))
        call_kwargs = self._batch_kwargs(concurrency, kwargs)

        def copy_pair(
            pair: tuple[str | S3Path, str | S3Path],
        ) -> tuple[S3Path, str | None] | None:
            """Copy a pair of the move.

            Args:
                pair: The source and its destination.

            Returns:
                The copied source and its ETag, as ``_copy_file()`` returns
                them.
            """
            # True: match_source, as the deletion of the source requires.
            return self._copy_file(*pair, True, **call_kwargs)

        # Every copy has ended, and succeeded, before anything is deleted.
        copied = self._run_batch(copy_pair, pairs, concurrency).results
        # Each source is deleted only if it still has the ETag of its copy.
        moved = dict(c for c in copied if isinstance(c, tuple))
        self._delete_objects(
            list(moved), moved, **self.core.operation_params("delete_objects", source_params)
        )

    def _move_pairs(
        self,
        path1: str | S3Path | list[str | S3Path],
        path2: str | S3Path | list[str | S3Path],
        recursive: bool = False,
        maxdepth: int | None = None,
        source_params: Mapping[str, Any] | None = None,
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Pair and check the paths of a move (see :meth:`S3PathPairing.move_pairs`).

        Args:
            path1: Source S3 path, glob pattern, or list of paths.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to include the contents of the directories.
            maxdepth: Maximum depth of the expansion.
            source_params: The parameters of the requests that read the
                sources (see :meth:`S3Core.copy_source_params`), sent with
                the lookups of the sources.

        Returns:
            The sources and destinations that are moved.

        Raises:
            ValueError: If the move has conflicting paths.
            OSError: If bucket versioning or the bucket of an access point
                cannot be read.
        """
        bucket_names: dict[str, str] = {}
        if isinstance(path1, (str, S3Path)) and isinstance(path2, (str, S3Path)):
            source, destination = S3Path.of(path1), S3Path.of(path2)
            key = source.key or ""
            # A trailing slash or a glob pattern of a string is literal in the
            # key of an S3Path.
            if type(path1) is type(path2) or not (key.endswith("/") or has_magic(key)):
                # mv() leaves a path moved onto itself in place, before a
                # directory would be moved into itself.
                bucket_names = self._access_point_buckets([(path1, path2)], True)
                source, destination = (
                    replace(path, bucket=bucket_names.get(path.bucket, path.bucket))
                    for path in (source, destination)
                )
                if source == destination:
                    return []
        pairing = S3PathPairing(path1, path2, recursive=recursive, maxdepth=maxdepth)
        pairs = self._copy_pairs(pairing)
        bucket_names = self._access_point_buckets(pairs, True, bucket_names)
        missing, versioned_buckets = self._conflict_lookups(
            pairing, pairs, source_params, bucket_names
        )
        return pairing.move_pairs(
            pairs,
            missing=missing,
            versioning_enabled_buckets=versioned_buckets,
            bucket_names=bucket_names,
        )

    def _access_point_buckets(
        self,
        pairs: list[tuple[str | S3Path, str | S3Path]],
        move: bool,
        known: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        """Look up the buckets of the access points whose paths may name the same object as others.

        A bucket and its access points are names of the same objects. An
        access point is looked up with HeadBucket if one of its paths has the
        key and the version of a destination, or is that destination, and the
        pairs name them under several bucket names.

        Args:
            pairs: The pairs of a move or a copy.
            move: Whether the pairs are moved. The copy of an object onto
                itself is no conflict, so a copy needs no lookup for a key
                that only one pair names.
            known: The buckets of access points that were looked up before.

        Returns:
            The name of the bucket by the name of each access point that was
            looked up, now or before.

        Raises:
            OSError: If HeadBucket fails, or does not return the bucket.
        """
        buckets = dict(known or {})
        named = [(S3Path.of(p1).target, S3Path.of(p2).target) for p1, p2 in pairs]
        if not any(path.is_access_point for pair in named for path in pair):
            return buckets
        # The bucket names and the pairs of each key and version.
        objects: dict[tuple[str | None, str | None], tuple[set[S3Path], set[int]]] = {}
        for i, pair in enumerate(named):
            for path in pair:
                paths, indexes = objects.setdefault((path.key, path.version_id), (set(), set()))
                paths.add(path)
                indexes.add(i)
        names: set[str] = set()
        for _, destination in named:
            paths, indexes = objects[destination.key, destination.version_id]
            if len(paths) > 1 and (move or len(indexes) > 1):
                names.update(path.bucket for path in paths if path.is_access_point)
        for name in sorted(names - buckets.keys()):
            arn = self.core.head_bucket(name).bucket_arn or ""
            # arn:aws:s3:::name, or arn:aws:s3express:region:account:bucket/name.
            bucket = arn.rpartition(":")[2].removeprefix("bucket/")
            if not bucket or "/" in bucket:
                raise OSError(f"Cannot tell which bucket the access point {name} belongs to.")
            buckets[name] = bucket
        return buckets

    def _conflict_lookups(
        self,
        pairing: S3PathPairing,
        pairs: list[tuple[str | S3Path, str | S3Path]],
        source_params: Mapping[str, Any] | None = None,
        bucket_names: Mapping[str, str] | None = None,
    ) -> tuple[set[str | S3Path], set[str]]:
        """Look up what the conflict checks of a move or a copy need.

        See :meth:`S3PathPairing.conflict_candidates`.

        Args:
            pairing: The paths of the move or the copy.
            pairs: The pairs of the paths.
            source_params: The parameters of the requests that read the
                sources (see :meth:`S3Core.copy_source_params`), sent with
                the lookups of the sources.
            bucket_names: The bucket of each access point, by its name (see
                :meth:`_access_point_buckets`).

        Returns:
            The conflict candidates with no object at their key, and the
            buckets whose versioning is enabled among those with a ``null``
            version and its unversioned key in the pairs.

        Raises:
            OSError: If bucket versioning cannot be read.
        """
        names = bucket_names or {}
        paths = {
            replace(path, bucket=names.get(path.bucket, path.bucket))
            for pair in pairs
            for path in map(S3Path.of, pair)
        }
        unversioned = {p.name for p in paths if not p.version_id}
        buckets = {
            p.bucket
            for p in paths
            if p.version_id == "null" and p.name in unversioned and not p.is_directory_bucket
        }
        versioned_buckets = {
            bucket for bucket in buckets if self.core.get_bucket_versioning(bucket) == "Enabled"
        }
        lookup_kwargs = self.core.authorization_params(source_params or {})
        missing = {
            source
            for source in pairing.conflict_candidates(
                pairs, versioning_enabled_buckets=versioned_buckets, bucket_names=bucket_names
            )
            if self._head_object(S3Path.of(source), lookup_kwargs=lookup_kwargs) is None
        }
        return missing, versioned_buckets

    def _copy_pairs(
        self,
        pairing: S3PathPairing,
        local: bool = False,
        versioned: bool = False,
        /,
        **kwargs: Any,
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Expand and pair the paths of a copy (see :meth:`S3PathPairing.s3_copy_pairs`).

        The sources are expanded as :meth:`_expand_paths` names them: a path
        that the caller passes as the string it was given, and a listed entry
        as its bucket and key. The destination is looked up only when it
        decides the pairing.

        Args:
            pairing: The paths of the copy.
            local: Whether the destinations are the local paths of ``get()``,
                which the local filesystem looks up, and which are named as
                :meth:`S3PathPairing.copy_pairs` names them.
            versioned: Whether every source names a version of an object,
                which the ``get_file()`` arguments of a ``get()`` request (see
                :meth:`_requests_version`), so that only a source whose name
                ends in a separator, which names a local directory, is left
                out as a directory.
            **kwargs: Passed to the expansion, as fsspec's ``get()`` passes its
                keyword arguments to ``expand_path()``, with ``recursive``,
                ``maxdepth`` and ``assume_literal`` of the pairing.

        Returns:
            The sources and their destinations.
        """
        if not pairing.expands:
            return list(pairing.copy_pairs())
        sources = [
            target
            for name, target in self._expand_paths(
                pairing.path1,
                recursive=pairing.recursive,
                maxdepth=pairing.maxdepth,
                assume_literal=pairing.assume_literal,
                **kwargs,
            )
            if not (
                pairing.skips_directories
                and (
                    # A caller's S3Path names the object of its key as
                    # written, also when the key ends in a slash.
                    (target != pairing.path1 and S3PathPairing.names_directory(name, target))
                    or (not versioned and self.isdir(target))
                )
            )
        ]
        isdir = LocalFileSystem().isdir if local else self.isdir
        destination_is_dir = (
            # A single path, as looks_up_destination_for() checks.
            isdir(pairing.path2) if sources and pairing.looks_up_destination_for(sources) else None
        )
        if local:
            return list(pairing.copy_pairs(sources, destination_is_dir))
        return pairing.s3_copy_pairs(sources, destination_is_dir)

    def _checked_copy_pairs(
        self,
        path1: str | S3Path | list[str | S3Path],
        path2: str | S3Path | list[str | S3Path],
        recursive: bool = False,
        maxdepth: int | None = None,
        source_params: Mapping[str, Any] | None = None,
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Pair and check the paths of a copy (see :meth:`S3PathPairing.check_copy_pairs`).

        Args:
            path1: Source S3 path, glob pattern, or list of them.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to include the contents of the directories.
            maxdepth: Maximum depth of the expansion.
            source_params: The parameters of the requests that read the
                sources (see :meth:`S3Core.copy_source_params`), sent with
                the lookups of the sources.

        Returns:
            The sources and destinations that are copied.

        Raises:
            ValueError: If the copy has conflicting paths.
            OSError: If bucket versioning or the bucket of an access point
                cannot be read.
        """
        pairing = S3PathPairing(path1, path2, recursive=recursive, maxdepth=maxdepth)
        pairs = self._copy_pairs(pairing)
        if pairs:
            bucket_names = self._access_point_buckets(pairs, False)
            missing, versioned_buckets = self._conflict_lookups(
                pairing, pairs, source_params, bucket_names
            )
            pairing.check_copy_pairs(
                pairs,
                missing=missing,
                versioning_enabled_buckets=versioned_buckets,
                bucket_names=bucket_names,
            )
        return pairs

    def copy(
        self,
        path1,
        path2,
        recursive=False,
        maxdepth=None,
        on_error=None,
        batch_size=None,
        **kwargs,
    ) -> None:
        """Copy files within S3.

        As fsspec's ``copy()``, except that a source with a version ID copies
        that version of the object to a destination named after its key, as
        :meth:`~pyathena.filesystem.s3_path_pairing.S3PathPairing.copy_pairs`
        pairs them, and that the files are copied in parallel, ``batch_size``
        at a time. Pairs that would depend on the order of the copies raise
        before anything is copied (see
        :meth:`~pyathena.filesystem.s3_path_pairing.S3PathPairing.check_copy_pairs`).

        An error that ``on_error`` does not ignore starts no further copy,
        stops the running ones before their next request where it can (a
        multipart copy sends no further part and is aborted), and is raised
        once they have ended. Copies that ended before it stay in place.

        Args:
            path1: Source S3 path, glob pattern, or list of them.
            path2: Destination S3 path, or list of paths when ``path1`` is a
                list.
            recursive: Whether to copy the directories with their contents.
            maxdepth: Maximum depth of a recursive copy.
            on_error: ``"ignore"`` to skip a missing source; any other value
                raises its ``FileNotFoundError``, as in fsspec's
                ``AsyncFileSystem._copy()``. By default ``"ignore"`` with
                ``recursive`` and ``"raise"`` otherwise.
            batch_size: Number of copies to run at the same time. By default
                the ``batch_size`` of the filesystem; None or -1 there is
                ``max_workers``. With ``n`` copies at once, the smaller of
                ``batch_size`` and the number of pairs, each multipart copy
                sends at most ``max(1, max_workers // n)`` parts at once.
            **kwargs: Additional S3 copy parameters passed to ``cp_file()``.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, except for a source without an
                object at its key, such as a directory, which is not copied.
                Also if ``batch_size`` is neither positive, -1, nor None, or
                if ``block_size`` or ``max_workers`` is invalid (see
                :meth:`cp_file`) and a source is paired, which is raised
                before anything is copied.
            OSError: If bucket versioning or the bucket of an access point
                (see :meth:`mv`) cannot be read for the checks.
        """
        paired = isinstance(path1, (list, tuple)) and isinstance(path2, (list, tuple))
        path1, path2 = self._batch_paths(path1, paired), self._batch_paths(path2, paired)
        if on_error is None:
            on_error = "ignore" if recursive else "raise"
        limit = self._batch_limit(batch_size)
        pairs = self._checked_copy_pairs(
            path1,
            path2,
            recursive=recursive,
            maxdepth=maxdepth,
            source_params=self.core.copy_source_params(kwargs),
        )
        if not pairs:
            return
        concurrency = min(limit, len(pairs))
        call_kwargs = self._batch_kwargs(concurrency, kwargs)

        def copy_pair(pair: tuple[str | S3Path, str | S3Path]) -> None:
            """Copy a pair.

            Args:
                pair: The source and its destination.
            """
            self.cp_file(*pair, **call_kwargs)

        self._run_batch(
            copy_pair,
            pairs,
            concurrency,
            counts=None if on_error != "ignore" else lambda e: not isinstance(e, FileNotFoundError),
        )

    def get(
        self,
        rpath,
        lpath,
        recursive=False,
        callback=_DEFAULT_CALLBACK,
        maxdepth=None,
        batch_size=None,
        **kwargs,
    ) -> None:
        """Copy files from S3 to the local filesystem.

        As fsspec's ``get()``, except that a source with a version ID
        downloads that version of the object to a local path named after its
        key, as :meth:`~pyathena.filesystem.s3_path_pairing.S3PathPairing.copy_pairs`
        pairs them, and that the files are downloaded in parallel, as with
        ``copy()``. The destinations named after the sources are checked to
        lie under ``lpath``. With ``outfile``, the files are written to it
        one after another, in order. A sequence of local destinations, such
        as a tuple, is paired as a list is: in order with a list or tuple of
        sources, or with the expanded sources, which are sorted. Its paths
        are made absolute, with ``~`` expanded, as one destination path is. A
        version that the arguments of ``get_file()`` request (``version_id``,
        or a ``VersionId`` parameter) names the version of every source, which
        ``get_file()`` downloads as an object, so only a source whose name
        ends in a slash, which names a local directory, is left out as a
        directory. The destinations are checked before any download (see
        :meth:`_check_local_destinations`), and a source that the check finds
        to be a directory, such as a listed folder marker, creates its local
        directory without a call of ``get_file()``.

        A failed download starts no further one, the running ones read and
        write no further block, and the error is raised once they have ended.

        Args:
            rpath: Source S3 path, glob pattern, or list of them.
            lpath: Local destination path, or sequence of paths or file-like
                objects, one for each source.
            recursive: Whether to copy the directories with their contents.
            callback: Progress callback, advanced by one as each download
                ends, also a failed one. It and its branches for the files
                are used from the threads that download them, one at a time.
            maxdepth: Maximum depth of a recursive copy.
            batch_size: Number of downloads to run at the same time, as in
                ``copy()``.
            **kwargs: Additional parameters passed to ``get_file()`` and, as
                in fsspec, to the expansion of the sources, such as
                ``prefix`` or ``assume_literal`` (see
                :attr:`~pyathena.filesystem.s3_path_pairing.S3PathPairing.assume_literal`).

        Raises:
            ValueError: If a destination named after a source lies outside
                ``lpath``, two downloads write the same local file, a download
                writes a file at a local path that another destination lies
                below or that is an existing directory, or ``batch_size`` is
                neither positive, -1, nor None.
        """
        rpath = self._batch_paths(
            rpath, isinstance(rpath, (list, tuple)) and isinstance(lpath, (list, tuple))
        )
        limit = self._batch_limit(batch_size)
        pairs, directories = self._checked_get_pairs(
            rpath, lpath, kwargs, limit, recursive=recursive, maxdepth=maxdepth, **kwargs
        )
        if not pairs:
            return
        # get_file() writes to an outfile instead of the local paths.
        outfile = kwargs.get("outfile") is not None
        concurrency = 1 if outfile else min(limit, len(pairs))
        call_kwargs = self._batch_kwargs(concurrency, kwargs)
        locked = _S3LockedCallback(callback, threading.Lock())

        def get_pair(pair: tuple[str | S3Path, Any]) -> None:
            """Download a pair with a branch of the callback.

            Args:
                pair: The S3 source and its local destination. The branch
                    is named after the source as a string.
            """
            rp, lp = pair
            try:
                with locked.branched(str(rp), lp) as child:
                    # A file-like or ignored destination may not be hashable.
                    if directories and not isfilelike(lp) and (rp, lp) in directories:
                        os.makedirs(lp, exist_ok=True)
                    else:
                        self.get_file(rp, lp, callback=child, **call_kwargs)
            finally:
                # As each download ends, also a failed one, as in _get().
                locked.relative_update(1)

        locked.set_size(len(pairs))
        if outfile:
            # One after another, in order, in the calling thread, which may
            # own the stream.
            for pair in pairs:
                get_pair(pair)
            return
        self._run_batch(get_pair, pairs, concurrency)

    def _local_root(self, lpath: Any) -> Any:
        """Return the local destination of a ``get()`` as :meth:`get` pairs it.

        In a sequence, file-like objects are kept, also when they are
        ``os.PathLike``, as ``get_file()`` writes into them. One
        ``os.PathLike`` destination is a path, as in fsspec's ``_get()``; a
        list or tuple is a sequence, also when it is ``os.PathLike`` or looks
        file-like, as the sources are (see :meth:`_batch_paths`).

        Args:
            lpath: Local destination path, or sequence of paths or file-like
                objects.

        Returns:
            The absolute path, ``lpath`` if it is file-like, or a list of
            the destinations.
        """
        if isinstance(lpath, (list, tuple)):
            # A sequence, also when it is path-like or file-like.
            return [
                make_path_posix(p) if isinstance(p, (str, os.PathLike)) and not isfilelike(p) else p
                for p in lpath
            ]
        if isinstance(lpath, (str, os.PathLike)):
            return make_path_posix(lpath)
        if isfilelike(lpath):
            return lpath
        return [
            make_path_posix(p) if isinstance(p, (str, os.PathLike)) and not isfilelike(p) else p
            for p in lpath
        ]

    def _checked_get_pairs(
        self,
        rpath: Any,
        lpath: Any,
        file_kwargs: Mapping[str, Any],
        limit: int,
        /,
        *,
        recursive: bool = False,
        maxdepth: int | None = None,
        assume_literal: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[str | S3Path, Any]], set[tuple[str | S3Path, Any]]]:
        """Expand, pair and check the paths of a ``get()``.

        The destinations named after the sources are checked to lie under the
        local destination. Without ``outfile``, the files are downloaded in
        parallel, so no two of them may write the same local file, and no
        file may be written where another destination needs a directory (see
        :meth:`_check_local_destinations`).

        Args:
            rpath: The S3 sources, with their paths as strings.
            lpath: The local destination, as given to :meth:`get` (see
                :meth:`_local_root`).
            file_kwargs: The arguments of ``get_file()``, whose ``outfile``
                and requested version (see :meth:`_is_directory_source`) the
                pairing and the checks follow.
            limit: The number of lookups of the check that may run at once.
            recursive: Whether to copy the directories with their contents.
            maxdepth: Maximum depth of a recursive copy.
            assume_literal: Whether the expansion and the pairing take a
                source string as a path (see
                :attr:`S3PathPairing.assume_literal`).
            **kwargs: Passed to the expansion of the sources.

        Returns:
            The S3 sources and their local destinations, and the pairs whose
            source the check found to be a directory (see
            :meth:`_check_local_destinations`).

        Raises:
            ValueError: If a destination named after a source lies outside
                the local destination, two downloads write the same local
                file, or a download writes a file at a local path that another
                destination lies below or that is an existing directory.
        """
        pairing = S3PathPairing(
            rpath,
            self._local_root(lpath),
            recursive=recursive,
            maxdepth=maxdepth,
            assume_literal=assume_literal,
        )
        # Positional, so that the keyword arguments of the expansion cannot
        # collide with them.
        pairs = self._copy_pairs(pairing, True, self._requests_version(file_kwargs), **kwargs)
        if isinstance(pairing.path2, str):
            check_contained(pairing.path2, [lp for _, lp in pairs])
        if pairs and file_kwargs.get("outfile") is None:
            # The caller's S3Path objects name the objects of their keys as
            # written, which get_file() downloads, unless a recursive copy
            # lists them in a directory, where a key that ends in a slash
            # names a local directory as the other listed keys do.
            given = pairing.path1 if isinstance(pairing.path1, list) else [pairing.path1]
            # A version names one object, also in a recursive get().
            literals = {
                p
                for p in given
                if isinstance(p, S3Path)
                and (p.version_id or not (pairing.expands and pairing.recursive))
            }
            if pairing.expands and literals and isinstance(pairing.path2, str):
                # A local path named after a key that ends in a slash, below
                # the destination, names a file without the slash, as the key
                # dir/ is written to dir in a directory. The destination
                # itself is kept as given.
                root = pairing.path2.rstrip("/")
                pairs = [
                    (rp, lp.rstrip("/"))
                    if isinstance(rp, S3Path)
                    and rp in literals
                    and rp.name.endswith("/")
                    and isinstance(lp, str)
                    and lp.endswith("/")
                    and lp.rstrip("/") not in (root, "")
                    else (rp, lp)
                    for rp, lp in pairs
                ]
            return pairs, self._check_local_destinations(pairs, file_kwargs, limit, literals)
        return pairs, set()

    def _check_local_destinations(
        self,
        pairs: list[tuple[str | S3Path, Any]],
        file_kwargs: Mapping[str, Any],
        limit: int,
        literals: Collection[S3Path] = (),
    ) -> set[tuple[str | S3Path, Any]]:
        """Check the local destinations of a batch of downloads, and find its directories.

        Destinations are compared by the file for existing paths, such as
        hard links to one file, and for the regular files that ``open()``
        returns in binary mode, also read-only; by the object for other
        file-like objects, such as subclasses of those or text files;
        and by the resolved path otherwise, and local paths are also compared
        by their resolved paths, such as an existing file and that path with
        a trailing slash. A source that ``get_file()`` creates as a local
        directory writes no file, so several of them may share a local path,
        other destinations may lie below it, and it may already exist, while a
        file may not be written at a local path that another destination lies
        below, such as an object ``key`` with the key ``key/child``, or that
        is an existing directory.

        A listed key that ends in a slash, such as a folder marker, names a
        local directory, also with a requested version, and is not looked
        up. Only the slash, the separator of S3 keys, counts, also where
        :meth:`S3PathPairing.names_directory` takes another local separator
        for one, such as a backslash on Windows. A caller's ``S3Path`` outside
        a recursive expansion, and an ``S3Path`` with a version, name their
        objects, which ``get_file()`` downloads.
        The other sources are looked up only when their local path is shared,
        is an existing directory, or another destination lies below it, at
        most ``limit`` at once, and the first one that is not a directory, or
        whose lookup fails, such as for a missing source, stops the lookups.

        Args:
            pairs: The S3 sources and their local paths or file-like objects.
            file_kwargs: The arguments of ``get_file()``, whose requested
                version (see :meth:`_is_directory_source`) the check follows.
            limit: The number of lookups that may run at once.
            literals: The ``S3Path`` objects that the caller passed as
                sources, which name the objects of their keys as written and
                are no listed keys.

        Returns:
            The pairs with a local path whose source names or was found to be
            a directory, whose local directory :meth:`get` creates instead of
            ``get_file()``.

        Raises:
            ValueError: If two downloads write the same file, one creates
                a directory where another writes a file, or one writes a
                file at a local path that another destination lies below or
                that is an existing directory.
            OSError: If the lookup of a source fails, such as
                ``FileNotFoundError`` for a missing source.
        """
        # The listed keys that name a local directory.
        markers = {
            rp
            for rp, _ in pairs
            if isinstance(rp, S3Path)
            and rp.name.endswith("/")
            and not rp.version_id
            and rp not in literals
        }
        sources: dict[tuple[Any, ...], list[str | S3Path]] = {}
        # The keys of file-like objects, which get_file() writes into
        # whatever the source.
        streams: set[tuple[Any, ...]] = set()
        # The sources of each resolved local path that is not an existing
        # directory, to find the destinations that others lie below.
        paths: dict[str, list[str | S3Path]] = {}
        # The sources that must be directories, with the error that each one
        # that is not raises: those of existing local directories, those of
        # the local paths that other destinations lie below, and those of a
        # shared file or resolved local path.
        errors: dict[str | S3Path, str] = {}
        for rpath, destination in pairs:
            key: tuple[Any, ...]
            if isfilelike(destination):
                # Other streams are not asked for a file descriptor, which
                # some create, such as a spooled temporary file.
                raw = (
                    getattr(destination, "raw", None)
                    if type(destination) in (BufferedRandom, BufferedReader, BufferedWriter)
                    else destination
                )
                key = ("object", id(destination))
                if type(raw) is FileIO and not raw.closed:
                    info = os.fstat(raw.fileno())
                    if S_ISREG(info.st_mode):
                        key = ("file", info.st_dev, info.st_ino)
                streams.add(key)
            else:
                path = os.fspath(destination)
                try:
                    stat: os.stat_result | None = os.stat(path)
                except OSError:
                    stat = None
                if stat is not None and S_ISDIR(stat.st_mode):
                    # Directories are created, not written, so that only a
                    # source that is a directory may name one.
                    errors[rpath] = "Cannot get a file to an existing local directory."
                    continue
                resolved = os.path.normcase(os.path.realpath(path))
                key = ("path", resolved) if stat is None else ("file", stat.st_dev, stat.st_ino)
                paths.setdefault(resolved, []).append(rpath)
            sources.setdefault(key, []).append(rpath)
        shared = {key: rpaths for key, rpaths in sources.items() if len(rpaths) > 1}
        if shared.keys() & streams:
            raise ValueError("Cannot get several paths to the same destination.")
        # Walk up each local path until a directory already walked.
        walked: set[str] = set()
        for path in paths:
            child, parent = path, os.path.dirname(path)
            while parent != child and parent not in walked:
                walked.add(parent)
                for rp in paths.get(parent, ()):
                    errors[rp] = "Cannot get paths below the destination of a file."
                child, parent = parent, os.path.dirname(parent)
        for rpaths in [*shared.values(), *(r for r in paths.values() if len(r) > 1)]:
            for rp in rpaths:
                errors[rp] = "Cannot get several paths to the same destination."
        lookups = [rp for rp in errors if rp not in markers]

        def look_up(rpath: str | S3Path) -> None:
            """Look up a source that must be a directory.

            Args:
                rpath: The S3 source.

            Raises:
                ValueError: If the source is not a directory, which stops the
                    other lookups.
                OSError: If the lookup fails, such as for a missing source,
                    which also stops the other lookups.
            """
            if not self._is_directory_source(rpath, file_kwargs):
                raise ValueError(errors[rpath])

        if lookups:
            # At once, as get_file() looked them up in the batch.
            self._run_batch(look_up, lookups, min(limit, len(lookups)))
        directories = markers.union(lookups)
        return {(rp, lp) for rp, lp in pairs if not isfilelike(lp) and rp in directories}

    def _is_directory_source(
        self,
        rpath: str | os.PathLike[str] | S3Path,
        file_kwargs: Mapping[str, Any] | None = None,
    ) -> bool:
        """Return whether ``get_file()`` creates a local directory for a source.

        A requested version always names an object, while ``isdir()`` would
        look up the latest version, or the prefix of the same name when the
        version does not exist. The source is looked up with the request
        parameters of the file that authorize the lookup (see
        :meth:`S3Core.authorization_params`), such as
        ``ExpectedBucketOwner``, those of the filesystem included, as
        ``open()`` looks up a key, and a lookup that fails raises its error,
        as that of ``open()`` would for a key.

        Args:
            rpath: The S3 source, or an ``S3Path``, as for ``get_file()``.
            file_kwargs: The arguments of ``get_file()``, which ``open()``
                receives: its ``version_id``, or a non-empty ``VersionId``
                among the request parameters of the file (see
                :meth:`S3FileTarget.resolve`), requests a version.

        Returns:
            True if the source has no version and is a directory.

        Raises:
            OSError: If the lookup fails, such as ``FileNotFoundError`` for a
                missing source or ``PermissionError`` for one that S3 denies.
        """
        # The key as written, as get_file() reads it.
        path = self._written_path(rpath)
        if path.version_id or self._requests_version(file_kwargs):
            return False
        # Selected here, so that arguments of the file such as refresh are not
        # taken for options of the lookup.
        lookup_kwargs = self.core.authorization_params(self._file_request_params(file_kwargs))
        info = self._info_entry(path, **lookup_kwargs)
        return bool(info.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY)

    def _requests_version(self, file_kwargs: Mapping[str, Any] | None) -> bool:
        """Return whether the arguments of ``get_file()`` request a version.

        Args:
            file_kwargs: The arguments of ``get_file()``, which ``open()``
                receives: its ``version_id``, or a non-empty ``VersionId``
                among the request parameters of the file (see
                :meth:`S3FileTarget.resolve`), requests a version.

        Returns:
            Whether a version is requested.
        """
        params = self._file_request_params(file_kwargs)
        return bool((file_kwargs or {}).get("version_id") or params.get("VersionId"))

    def _file_request_params(self, file_kwargs: Mapping[str, Any] | None) -> dict[str, Any]:
        """Return the request parameters of the file that ``get_file()`` opens.

        Args:
            file_kwargs: The arguments of ``get_file()``, which ``open()``
                receives.

        Returns:
            The ``s3_additional_kwargs`` of the filesystem, overridden by
            those of the arguments and then by the other arguments, as
            :meth:`S3FileTarget.resolve` merges them.
        """
        file_kwargs = file_kwargs or {}
        return {
            **self.s3_additional_kwargs,
            **(file_kwargs.get("s3_additional_kwargs") or {}),
            **file_kwargs,
        }

    def cp_file(
        self,
        path1: str | os.PathLike[str] | S3Path,
        path2: str | os.PathLike[str] | S3Path,
        recursive=False,
        maxdepth=None,
        on_error=None,
        **kwargs,
    ):
        """Copy an S3 object to another S3 location.

        Performs server-side copy of S3 objects, which is more efficient than
        downloading and re-uploading. Automatically chooses between simple copy
        and multipart copy based on object size.

        Args:
            path1: Source S3 path (s3://bucket/key), whose key is used as
                written, also with a trailing slash, such as the folder marker
                ``dir/``, or an ``S3Path``, whose bucket, key and version are
                used as they are, such as a key that a listing returns.
            path2: Destination S3 path (s3://bucket/key), or an ``S3Path``.
            recursive: Unused parameter for fsspec compatibility.
            maxdepth: Unused parameter for fsspec compatibility.
            on_error: Unused parameter for fsspec compatibility.
            **kwargs: Additional S3 copy parameters (e.g., metadata, storage
                class). The ``block_size`` and ``max_workers`` parameters
                control a multipart copy and are not sent to S3; 0 or None
                selects their defaults. The lookup
                of the source receives ``RequestPayer``, and the source's
                expected bucket owner and SSE-C parameters under the names of
                the requests that read it (see
                :meth:`S3Core.copy_source_params`).

        Raises:
            ValueError: If trying to copy to a versioned file or copy buckets,
                if a directive of a multipart copy has an invalid value, or,
                before any request and whatever the size of the source, if
                ``block_size`` is outside the part size limits (see
                ``S3Core.check_block_size``) or ``max_workers`` is negative.

        Note:
            Uses multipart copy for objects larger than the maximum part size
            to optimize performance for large files. The copy operation is
            performed entirely on the S3 service without data transfer.
            The multipart copy applies the metadata, tagging and annotation
            directives as CopyObject does (default ``COPY``).
            A directory ``path1``, which recursive ``copy()`` passes along
            with the files under it, is skipped.
        """
        self._copy_file(self._written_path(path1), self._written_path(path2), **kwargs)

    def _copy_file(
        self, path1: str | S3Path, path2: str | S3Path, match_source: bool = False, /, **kwargs
    ) -> tuple[S3Path, str | None] | None:
        """Copy an S3 object as :meth:`cp_file` does.

        With ``match_source``, as :meth:`mv` copies, a source without a
        version ID is copied with ``CopySourceIfMatch`` on the ETag of its
        lookup, which may be cached, so that the copy reads that object or
        fails. If that condition fails with 412, the cached entry of the
        source is invalidated, and the source is looked up again without the
        cache and copied once more on the ETag of that lookup. The lookup
        raises ``FileNotFoundError`` for a source that no longer exists, and
        the 412 is raised for a source that is no object with an ETag, such
        as a key prefix, and for a second such 412. A
        ``CopySourceIfMatch`` of the caller is sent instead and is the ETag
        of the source; with a ``CopySourceIfUnmodifiedSince`` of the
        caller, which a successful ``CopySourceIfMatch`` would override, no
        condition is added, and the ETag of a lookup without the cache is
        that of the source. A 412 of a condition on the destination, such as
        ``IfNoneMatch``, is raised without another lookup.

        Args:
            path1: Source S3 path (s3://bucket/key), or an ``S3Path``.
            path2: Destination S3 path (s3://bucket/key), or an ``S3Path``.
            match_source: Whether the copy is conditioned on the ETag of the
                source, as described above.
            **kwargs: Additional S3 copy parameters, as for :meth:`cp_file`.

        Returns:
            None if ``path1`` is a directory, which is skipped; otherwise the
            source, and, with ``match_source``, the ETag of the copied
            object, or None for a source with a version ID or without a
            known ETag.

        Raises:
            ValueError: As in :meth:`cp_file`.
        """
        source = self._written_path(path1)
        destination = self._written_path(path2)
        if destination.version_id:
            raise ValueError("Cannot copy to a versioned file.")
        if not source.key or not destination.key:
            raise ValueError("Cannot copy buckets.")
        # The parameters of a multipart copy, which _copy_object takes out
        # of the S3 parameters, are checked whatever the size of the source;
        # falsy values select the defaults.
        block_size = kwargs.get("block_size")
        max_workers = kwargs.get("max_workers")
        if block_size:
            self.core.check_block_size(block_size)
        if max_workers is not None and max_workers < 0:
            raise ValueError("max_workers must not be negative")

        # A stopped copy sends nothing, also not the lookup of its source.
        raise_if_stopped(f"copy {source.uri} to {destination.uri}")
        matched = match_source and not source.version_id
        given = {**self.core.request_kwargs, **kwargs}
        # The object that is copied, looked up with the parameters that
        # authorize the access to it, such as its customer-provided key. A
        # move that copies on the caller's CopySourceIfUnmodifiedSince
        # deletes the source on the ETag of this lookup, which is then not
        # taken from the cache.
        source_kwargs = self.core.copy_source_params(kwargs)
        info1 = self._info_entry(
            source,
            refresh=bool(
                matched
                and "CopySourceIfUnmodifiedSince" in given
                and "CopySourceIfMatch" not in given
            ),
            **source_kwargs,
        )
        if info1.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
            # Recursive copy() passes the directories too; S3 has no object
            # to copy for them.
            return None
        # The source is bound to the ETag of the lookup, unless the caller
        # gave a condition on the source that CopySourceIfMatch would
        # replace or override.
        condition = (
            {"CopySourceIfMatch": info1.get("etag")}
            if matched
            and info1.get("etag")
            and given.keys().isdisjoint({"CopySourceIfMatch", "CopySourceIfUnmodifiedSince"})
            else {}
        )
        kwargs.update(condition)
        try:
            # A source found missing is evicted, as a lookup evicts it.
            with self._evicting_stale(source, other_bucket=destination.bucket):
                for retry in (True, False):
                    try:
                        self._copy_object(source, destination, info1.get("size", 0), **kwargs)
                        break
                    except OSError as e:
                        if not condition or not S3ClientError.is_copy_source_precondition_failed(e):
                            raise
                        # The entry of the condition is stale.
                        self._listing_cache.invalidate_path(source)
                        if not retry:
                            raise
                        # A stopped copy does not look the source up again.
                        raise_if_stopped(f"look up {source.uri} again")
                        info1 = self._info_entry(source, refresh=True, **source_kwargs)
                        if info1.get(
                            "type"
                        ) == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY or not info1.get("etag"):
                            # No object to copy on an ETag any more.
                            raise
                        # Copied once more, on the ETag of the object that
                        # replaced the one looked up.
                        kwargs["CopySourceIfMatch"] = info1.get("etag")
        finally:
            # A multipart copy that fails to copy an annotation has already
            # written the destination.
            self._listing_cache.invalidate_path(destination)
        if not matched:
            return source, None
        # The ETag that the copy was bound to, or, with the caller's
        # CopySourceIfUnmodifiedSince, that of the lookup.
        return source, given.get("CopySourceIfMatch", info1.get("etag"))

    def _copy_object(self, source: S3Path, destination: S3Path, size: int, **kwargs) -> None:
        """Copy an object of a known size with CopyObject or a multipart copy.

        A source larger than a single CopyObject request copies, or found to
        have grown beyond it (see :meth:`_copy_source_outgrown`), is copied
        with :meth:`_copy_object_with_multipart_upload`.

        Args:
            source: Source S3 path, with the version ID to copy, if any.
            destination: Destination S3 path.
            size: The size of the source as its lookup reported it.
            **kwargs: The copy parameters, as for :meth:`cp_file`.
        """
        # Parameters of the multipart copy, not of the S3 requests.
        block_size = kwargs.pop("block_size", None)
        max_workers = kwargs.pop("max_workers", None)
        if size <= self.core.MULTIPART_UPLOAD_MAX_PART_SIZE:
            raise_if_stopped(f"copy {source.uri} to {destination.uri}")
            try:
                self.core.copy_object(source, destination, **kwargs)
                return
            except OSError as e:
                if not self._copy_source_outgrown(e, source, self.core.copy_source_params(kwargs)):
                    raise
        self._copy_object_with_multipart_upload(
            source,
            destination,
            max_workers=max_workers,
            block_size=block_size,
            **kwargs,
        )

    def _copy_source_outgrown(
        self, error: OSError, source: S3Path, lookup_kwargs: Mapping[str, Any]
    ) -> bool:
        """Tell whether CopyObject failed because the source has grown since its size was cached.

        S3 answers ``InvalidRequest`` to a CopyObject of a source larger than
        it copies. The source is then looked up again, without the cache.

        Args:
            error: The error that CopyObject raised.
            source: The object that CopyObject copied.
            lookup_kwargs: The lookup parameters of the source (see
                :meth:`S3Core.copy_source_params`).

        Returns:
            True if the error is ``InvalidRequest`` and the source is now
            larger than a single CopyObject request copies; False otherwise,
            also if the lookup fails, so that the error of CopyObject is raised.

        Raises:
            CancelledError: If an enclosing stop scope has stopped before
                the lookup, or the lookup raises it, such as before the
                listing that follows a HeadObject 404.
        """
        if S3ClientError.code_of(error) != "InvalidRequest":
            return False
        # A stopped copy does not look the source up again.
        raise_if_stopped(f"look up {source.uri} again")
        try:
            info = self._info_entry(source, refresh=True, **lookup_kwargs)
        except CancelledError:
            # A stop during the lookup is raised as the stop of the copy.
            raise
        except Exception:
            return False
        return bool(info.get("size", 0) > self.core.MULTIPART_UPLOAD_MAX_PART_SIZE)

    def _copy_object_with_multipart_upload(
        self,
        source: S3Path,
        destination: S3Path,
        max_workers: int | None = None,
        block_size: int | None = None,
        **kwargs,
    ) -> None:
        """Copy an object with a multipart upload of its byte ranges.

        Runs the plan of :meth:`S3Core.plan_multipart_copy`, which reads the
        source and lists its annotations before anything is written. The
        parts are copied in parallel with UploadPartCopy, ``max_workers`` at
        a time, each one sent once an earlier one has finished, and the
        annotations are copied onto the destination after the upload
        completes (see :meth:`_copy_annotations`). Once the upload has been
        created, the listings above it are invalidated, which show it in a
        directory bucket. A failed part or completion aborts the upload, and
        so does an interrupt, after the creation of the upload and the running
        part copies, which then make no further attempt, have finished. A
        further interrupt while the creation is waited for does not stop that
        wait, and is raised once the upload is aborted; one while the part
        copies are waited for or the upload is aborted stops the cleanup
        without waiting for the part copies that still run, and the upload ID
        is logged. A stop of an enclosing stop scope, such as that of a batch
        operation, sends no further part or completion, and the upload is
        aborted; a completion that has been sent keeps its retries, the
        annotations of the destination that it commits are attempted, and
        the stop is then raised. If HeadObject reports a
        size that fits in a single CopyObject request, the reported version is
        copied with CopyObject instead. Before the copy is sent, the HeadObject
        result of the plan is cached as a lookup of the source, and evicts the
        entries that it contradicts. If a copy request then finds the source
        replaced, the cached entries of the source are invalidated.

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
        max_workers = max_workers if max_workers else self.max_workers
        # Its lookups are not sent by a stopped copy either.
        raise_if_stopped(f"copy {source.uri} to {destination.uri}")
        since = self._listing_cache.generation(source.bucket)
        plan = self.core.plan_multipart_copy(source, destination, block_size, **kwargs)
        if plan.source_metadata is not None:
            # Cached under the path as looked up: plan.source can have the
            # version that HeadObject reported, which is another entry.
            self._listing_cache.put_lookup(
                source,
                self._lookup_params(self.core.copy_source_params(kwargs), source),
                S3Object.from_metadata(plan.source_metadata),
                since,
            )
        # The requests of the plan are sent with its defaults, which already
        # applied the directives, instead of those of the core.
        core = self.core.with_request_kwargs(plan.request_kwargs)
        if plan.fits_single_request:
            # The size that the caller found, which may come from a cached
            # listing, was larger than the copied version, which fits in a
            # single CopyObject request.
            raise_if_stopped(f"copy {plan.source.uri} to {plan.destination.uri}")
            try:
                core.copy_object(plan.source, plan.destination, **kwargs)
            except OSError as e:
                if S3ClientError.is_copy_source_precondition_failed(e):
                    self._listing_cache.invalidate_path(source)
                raise
            return
        # The requests run on the executor, so that an interrupt lets the
        # running ones finish and the upload be aborted. It is shut down
        # without another wait, since the completion or the abort has waited
        # for its requests, unless a further interrupt stopped that wait.
        executor = self._create_executor(max_workers=max_workers)
        try:
            session = S3WriteSession(
                core,
                plan.destination,
                executor,
                block_size=block_size if block_size else self.core.MULTIPART_UPLOAD_MAX_PART_SIZE,
                max_workers=max_workers,
                prepared_params={
                    "create_multipart_upload": plan.create_params,
                    "upload_part_copy": plan.part_params,
                    "complete_multipart_upload": plan.complete_params,
                    "abort_multipart_upload": plan.abort_params,
                },
            )
            try:
                session.start()
                session.wait_ready()
                # Raises the failure of the creation.
                session.check()
                self._invalidate_upload_listings(plan.destination)
                for part_number, range_ in enumerate(plan.ranges, 1):
                    session.wait_ready()
                    session.submit_copy(part_number, plan.source, range_)
                completed = cast(S3CompleteMultipartUpload, session.commit())
            except BaseException as e:
                # The error that made the copy fail is raised, not a failure
                # of the abort.
                session.abort_or_log()
                if S3ClientError.is_copy_source_precondition_failed(e):
                    # Replaced since the HeadObject of the plan, whose result
                    # is cached.
                    self._listing_cache.invalidate_path(source)
                raise
        finally:
            executor.shutdown(wait=False)
        self._copy_annotations(core, plan, completed, max_workers, **kwargs)

    def _copy_annotations(
        self,
        core: S3Core,
        plan: S3MultipartCopyPlan,
        completed: S3CompleteMultipartUpload,
        max_workers: int,
        **kwargs,
    ) -> None:
        """Copy the annotations of a committed multipart copy, then raise a stop of its scope.

        The destination is committed, so every annotation is attempted, at
        most ``max_workers`` at once in the request pool, each with its
        retries, also after another has failed and once an enclosing stop
        scope, such as that of a batch operation or of the cancellation of an
        ``AioS3FileSystem`` coroutine, has been stopped. Once all of them
        have ended, the first failure in the order of the annotations is
        raised, with the other failures logged by name, or, if an enclosing
        stop scope has been stopped, the stop, with the failures logged by
        name; the stop is raised also when there is no annotation to copy.
        An interrupt, such as
        ``KeyboardInterrupt``, stops them as :meth:`S3Executor.map()
        <pyathena.filesystem.s3_executor.S3Executor.map>` does and is raised,
        with the failures logged by name.

        Args:
            core: The core that sends the requests of the copy, with the
                defaults of its plan.
            plan: The plan of the copy.
            completed: The result of the completion of the upload.
            max_workers: Maximum number of parallel requests.
            **kwargs: The CopyObject parameters of the copy.

        Raises:
            BaseException: The first failure of an annotation copy.
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        failures: dict[str, BaseException] = {}

        def copy_annotation(name: str) -> None:
            """Copy an annotation, and record its failure.

            Args:
                name: The name of the annotation.
            """
            try:
                core.copy_object_annotation(
                    name,
                    plan.source,
                    plan.destination,
                    completed.version_id,
                    completed.etag,
                    **kwargs,
                )
            except BaseException as e:
                failures[name] = e
                raise

        failure: BaseException | None = None
        try:
            if plan.annotations:
                with unstoppable_retries():
                    mapped = self._map(
                        copy_annotation,
                        plan.annotations,
                        max_workers=max_workers,
                        stop_on_failure=False,
                    )
                # Also those that did not run, such as those that a shut
                # down pool refused.
                for name, result in zip(plan.annotations, mapped.results, strict=True):
                    if isinstance(result, BaseException):
                        failures.setdefault(name, result)
                # Not kept by this frame, which the traceback of the error
                # keeps.
                del mapped, result
            # Also without annotations, so that a committed copy reports the
            # stop whatever annotations its source has.
            raise_if_stopped(f"finish the copy to {plan.destination.uri}, which is committed")
            first = next((name for name in plan.annotations if name in failures), None)
            if first is not None:
                raise failures.pop(first)
        except BaseException:
            # Whatever is raised, the failures that are not are logged, in the
            # order of the annotations.
            for name in plan.annotations:
                if (failure := failures.get(name)) is not None:
                    _logger.error(
                        f"Failed to copy annotation {name} of {plan.source.uri} "
                        f"to {plan.destination.uri}.",
                        exc_info=failure,
                    )
            raise
        finally:
            # Not kept by this frame, which the traceback of the error keeps.
            failures.clear()
            failure = None

    def pipe(self, path, value=None, batch_size=None, **kwargs) -> None:
        """Write bytes into one or more paths.

        As fsspec's ``pipe()``, except that the values of a mapping are
        written in parallel with ``pipe_file()``, as ``copy()`` copies its
        files. As in fsspec's ``AsyncFileSystem._pipe()``, the mapping may be
        any object other than a string with an ``items()`` method, such as a
        ``dict`` or a ``types.MappingProxyType``.

        Args:
            path: S3 path to write ``value`` to, or a mapping of the values
                to write by path.
            value: The bytes to write to a single path; ignored with a
                mapping.
            batch_size: Number of writes to run at the same time, as in
                ``copy()``.
            **kwargs: Additional parameters passed to ``pipe_file()``. A
                ``max_workers`` of 0 or None selects the default, for a single
                path as for a mapping.

        Raises:
            ValueError: If ``path`` is neither a path nor a mapping, two paths
                of a mapping name the same object, or ``batch_size`` is
                neither positive, -1, nor None.
        """
        limit = self._batch_limit(batch_size)
        items, mapping = self._pipe_items(path, value)
        concurrency = min(limit, len(items))
        call_kwargs = self._batch_kwargs(concurrency, kwargs)
        if not mapping:
            # A single path, which is written without a batch.
            self.pipe_file(items[0][0], value, **call_kwargs)
            return
        if not items:
            return

        def pipe_item(item: tuple[S3Path, Any]) -> None:
            """Write a value.

            Args:
                item: The path and its value.
            """
            self.pipe_file(*item, **call_kwargs)

        self._run_batch(pipe_item, items, concurrency)

    @classmethod
    def _pipe_items(cls, path: Any, value: Any = None) -> tuple[list[tuple[S3Path, Any]], bool]:
        """Return the paths and values that ``pipe()`` writes.

        ``AioS3FileSystem`` shares this method, so that its paths are
        converted with the protocols of its class.

        Args:
            path: The ``path`` argument of ``pipe()``: a mapping of the
                values by path, which is any object other than a string with
                an ``items()`` method, or a single path, a string, an
                ``os.PathLike`` object or an ``S3Path``.
            value: The value of a single path.

        Returns:
            The paths, each converted once as the lookups convert it (see
            :meth:`_lookup_path`): a path string without the trailing
            slashes, except those that end a version ID, as ``pipe()`` names
            its destinations, unlike ``pipe_file()``, which writes the key as
            written, and an ``S3Path`` as it is; their values; and whether
            ``path`` is a mapping. Every path is converted before anything is
            written.

        Raises:
            ValueError: If ``path`` is neither a path nor a mapping, a path is
                not an S3 path, or two paths of a mapping name the same
                object.
        """
        if isinstance(path, (str, S3Path)) or not callable(getattr(path, "items", None)):
            path = stringify_path(path)
            if not isinstance(path, (str, S3Path)):
                raise ValueError("path must be a str or a mapping")
            return [(cls._lookup_path(path), value)], False
        items = [(cls._lookup_path(k), v) for k, v in path.items()]
        if len({k for k, _ in items}) != len(items):
            raise ValueError("Cannot pipe several values to the same destination.")
        return items, True

    def pipe_file(
        self,
        path: str | os.PathLike[str] | S3Path,
        value: bytes | bytearray | memoryview,
        mode: str = "overwrite",
        **kwargs,
    ) -> None:
        """Write bytes into the path.

        Writes data up to the block size with a single PutObject request
        instead of the inherited ``open()`` + ``write()`` path. Larger data
        and writes inside an fsspec transaction go through the buffered
        path, which uploads data of the block size or more as a parallel
        multipart upload, and smaller data with a single PutObject request.
        Inside a transaction, the completion of the multipart upload or the
        PutObject request is deferred until the transaction commits. A write
        that fails on that path leaves the existing object unchanged. Both
        paths write the key as written, also one that ends in a slash, such
        as ``dir/`` for ``s3://bucket/dir/`` and ``/`` for ``s3://bucket//``,
        while ``open()`` writes the key without the trailing slashes.

        Args:
            path: S3 path (s3://bucket/key) to write to, or an ``S3Path``,
                whose bucket and key are written as they are.
            value: The bytes to write.
            mode: "overwrite" (default) or "create". With "create", raise
                FileExistsError when the object already exists, including
                one created during the write, which is not replaced.
            **kwargs: Additional parameters passed to the PutObject API
                (e.g., ContentType, StorageClass) on the single-request
                path, as given. The ``block_size``, ``max_workers``,
                ``s3_additional_kwargs`` and ``compression`` parameters of
                ``open()`` are also accepted; ``compression`` is the codec
                to compress the value with before it is uploaded, or
                ``"infer"`` to take it from the extension of the path. On
                the single-request path, PutObject receives the
                ``s3_additional_kwargs`` that it accepts.

        Raises:
            FileExistsError: If the mode is "create" and the path already
                exists, or an object is created at it before the write is
                committed.
            ValueError: If the path does not contain a key or specifies a
                version, if the compression is not supported, if the block
                size, or the ``default_block_size`` of the filesystem if none
                is given, is not valid for a write with ``open()`` (see
                ``S3Core.check_block_size``), if ``max_workers`` is given and
                not positive, or if the data takes more than
                ``S3Core.MULTIPART_UPLOAD_MAX_PARTS`` blocks. Raised before
                any request.
        """
        # In a transaction, through the buffered open() path, which keeps the
        # deferred-commit semantics of fsspec transactions.
        self._pipe_file_with_opener(
            path, value, mode, self._open_path if self._intrans else None, **kwargs
        )

    def _write_block_size(self, block_size: int | None) -> int:
        """Resolve and check the block size of a :meth:`pipe_file` or :meth:`put_file`.

        Args:
            block_size: The block size given, or None for the
                ``default_block_size`` of the filesystem.

        Returns:
            The block size of the write.

        Raises:
            ValueError: As in ``S3Core.check_block_size``.
        """
        if block_size is None:
            block_size = self.default_block_size
        self.core.check_block_size(block_size)
        return block_size

    def _pipe_file_with_opener(
        self,
        path: str | os.PathLike[str] | S3Path,
        value: bytes | bytearray | memoryview,
        mode: str,
        open_file: Callable[..., S3File] | None,
        **kwargs,
    ) -> None:
        """Write bytes into the path as :meth:`pipe_file` does, or through an opener.

        The body of :meth:`pipe_file`, which ``AioS3FileSystem`` also runs
        for a write of its transaction, whose file it opens with the
        opener of the write.

        Args:
            path: S3 path (s3://bucket/key) to write to, or an ``S3Path``,
                as in :meth:`pipe_file`.
            value: The bytes to write.
            mode: "overwrite" or "create", as in :meth:`pipe_file`.
            open_file: Opens the file, with the arguments of ``open()``,
                and then takes the write whatever its size. None writes
                with a single PutObject request when the data, compressed
                if a compression is given, takes no more than the block
                size, and with ``open()`` otherwise.
            **kwargs: As in :meth:`pipe_file`.

        Raises:
            FileExistsError: As in :meth:`pipe_file`.
            ValueError: As in :meth:`pipe_file`.
        """
        # Parsed once, so that the key written, and the codec that "infer"
        # takes from its extension, do not depend on the path that the size
        # of the value selects.
        s3_path = self._written_path(path)
        compression = get_compression(s3_path.key or "", kwargs.pop("compression", None))
        block_size = self._write_block_size(kwargs.pop("block_size", None))
        max_workers = kwargs.get("max_workers")
        if max_workers is not None and max_workers <= 0:
            # As open() checks it, also when no file is opened.
            raise ValueError("max_workers must be greater than 0")
        if compression is not None:
            # Compressed up front, so that every path uploads the compressed
            # bytes, and open() returns the file instead of a wrapper.
            value = CompressedBuffer.compress(value, compression)
        # The size in bytes; the length of a memoryview counts its items.
        size = memoryview(value).nbytes
        self.core.check_multipart_upload_size(size, block_size)
        if open_file is not None or size > block_size:
            # Through the opener, or through open() for large data, which it
            # uploads as a parallel multipart upload.
            file = (open_file or self._open_path)(
                s3_path, "xb" if mode == "create" else "wb", block_size=block_size, **kwargs
            )
            try:
                file._write_and_close(value)
            except BaseException:
                if not file.closed:
                    # For an interrupt on entry to the call. A failed close
                    # has closed the file without committing it, unless its
                    # final flush ended, which leaves the write complete.
                    file._close_without_commit()
                raise
            return
        if s3_path.version_id:
            raise ValueError("Cannot write to the file with the version specified.")
        if not s3_path.key:
            raise ValueError("Cannot write to a bucket.")
        kwargs.pop("max_workers", None)
        # The s3_additional_kwargs of the filesystem and of the call are the
        # request_kwargs of the core that sends the request, as for a file,
        # so that PutObject receives those that it accepts under its own
        # fields; the keyword arguments are sent as given.
        additional = {
            **self.s3_additional_kwargs,
            **(kwargs.pop("s3_additional_kwargs", None) or {}),
        }
        core = self.core.with_request_kwargs({**self.core.request_kwargs, **additional})
        if mode == "create":
            # Checked up front, as open() does in "xb" mode, and with
            # IfNoneMatch for an object created since.
            if self._object_exists(
                s3_path, self.core.authorization_params({**additional, **kwargs})
            ):
                raise FileExistsError(s3_path.name)
            kwargs["IfNoneMatch"] = "*"
        if not isinstance(value, bytes):
            # Accept bytes-like values (bytearray, memoryview) as the
            # buffered path does.
            value = bytes(value)

        raise_if_stopped(f"put {s3_path.uri}")
        try:
            with self._evicting_stale(s3_path):
                core.put_object(s3_path, value, **kwargs)
        finally:
            # Also after a failure, which may have written the object, and
            # after a 412, which shows that an object exists.
            self._listing_cache.invalidate_path(s3_path)

    def cat(self, path, recursive=False, on_error="raise", batch_size=None, **kwargs):
        """Read the contents of one or more paths.

        As fsspec's ``cat()``, except that the objects are read in parallel
        with ``cat_file()``, as ``copy()`` copies its files. With
        ``on_error="raise"``, an error starts no further read and is raised
        once the running reads have ended.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to read the files below the directories.
            on_error: ``"raise"`` to raise an error of a read, ``"omit"`` to
                leave out the paths whose read failed, or ``"return"`` to
                return the error in place of their contents. As in fsspec,
                the error of a single path that is not expanded is raised.
            batch_size: Number of reads to run at the same time, as in
                ``copy()``.
            **kwargs: Additional parameters passed to ``expand_path()``, such
                as ``prefix``, and to ``cat_file()``, except those of the
                expansion.

        Returns:
            The contents of the path, or a dict of the contents by path if
            there are several paths or the path was expanded.

        Raises:
            ValueError: If ``batch_size`` is neither positive, -1, nor None.
        """
        limit = self._batch_limit(batch_size)
        targets, kwargs, by_name = self._cat_targets(
            self._batch_paths(path), recursive=recursive, **kwargs
        )
        if not by_name:
            return self.cat_file(next(iter(targets.values())), **kwargs)
        results: list[Any] | None = None
        contents: dict[str, Any] | None = None
        result = None
        try:
            results = self._run_batch(
                functools.partial(self.cat_file, **kwargs),
                list(targets.values()),
                min(limit, len(targets)),
                counts=None if on_error == "raise" else lambda e: False,
            ).results
            contents = {}
            for p, result in zip(targets, results, strict=True):
                if on_error != "omit" or not isinstance(result, Exception):
                    contents[p] = result
            return contents
        except BaseException:
            # Not kept by this frame, which the traceback of an interrupt
            # keeps (F5).
            contents = results = result = None
            raise

    def _cat_targets(
        self, path: Any, recursive: bool = False, **kwargs: Any
    ) -> tuple[dict[str, str | S3Path], dict[str, Any], bool]:
        """Expand the paths of a ``cat()`` and select the arguments of its reads.

        An explicit version and a listed key that ends in the same query
        share a name. The contents are returned by name, so a name is read
        once, as the first path that it names, which is the path that the
        caller passed.

        Args:
            path: S3 path, glob pattern, or list of them.
            recursive: Whether to include the files below the directories.
            **kwargs: The keyword arguments of ``cat()``, which are passed to
                the expansion (see :meth:`_expand_paths`).

        Returns:
            The first path that each name of the expansion names, by name in
            the order of the names; the keyword arguments of the reads, which
            leave out those of the expansion, such as ``prefix``, since they
            are not sent with GetObject; and whether the contents are
            returned by name, as they are unless ``path`` is a single path
            that names only itself.
        """
        targets: dict[str, str | S3Path] = {}
        for name, target in self._expand_paths(path, recursive=recursive, **kwargs):
            targets.setdefault(name, target)
        by_name = (
            len(targets) > 1
            or isinstance(path, list)
            or next(iter(targets))
            != (str(path) if isinstance(path, S3Path) else self._strip_protocol(path))
        )
        read_kwargs = {k: v for k, v in kwargs.items() if k not in _EXPANSION_KWARGS}
        return targets, read_kwargs, by_name

    @staticmethod
    def _range_items(
        paths: Any, starts: Any, ends: Any, max_gap: Any = None
    ) -> list[tuple[Any, Any, Any]]:
        """Return the path, start and end of each range that ``cat_ranges()`` reads.

        As in fsspec's ``AsyncFileSystem._cat_ranges()``, a start or an end
        that is not iterable is the same for every path; a sequence, such as
        a list or a tuple, gives one for each path.

        Args:
            paths: The ``paths`` argument of ``cat_ranges()``.
            starts: The ``starts`` argument of ``cat_ranges()``.
            ends: The ``ends`` argument of ``cat_ranges()``.
            max_gap: The ``max_gap`` argument of ``cat_ranges()``.

        Returns:
            The ranges, in the order of the paths.

        Raises:
            NotImplementedError: If ``max_gap`` is given.
            TypeError: If ``paths`` is not a list.
            ValueError: If the numbers of paths, starts, and ends differ.
        """
        if max_gap is not None:
            raise NotImplementedError
        if not isinstance(paths, list):
            raise TypeError
        if not isinstance(starts, Iterable):
            starts = [starts] * len(paths)
        if not isinstance(ends, Iterable):
            ends = [ends] * len(paths)
        if len(starts) != len(paths) or len(ends) != len(paths):
            raise ValueError
        return list(zip(paths, starts, ends, strict=True))

    def cat_ranges(
        self, paths, starts, ends, max_gap=None, on_error="return", batch_size=None, **kwargs
    ) -> list[bytes | Exception]:
        """Read byte ranges of one or more paths.

        As fsspec's ``cat_ranges()``, except that the ranges are read in
        parallel with ``cat_file()``, as ``copy()`` copies its files, and
        that, as in fsspec's ``AsyncFileSystem._cat_ranges()``, the starts or
        the ends may be any sequence, such as a tuple. Unless ``on_error`` is
        ``"return"``, an error starts no further read and is raised once the
        running reads have ended.

        Args:
            paths: The S3 paths, one per range.
            starts: The start offset of each range, as a list, a tuple, or
                another sequence, or one for all of them.
            ends: The end offset of each range, as the starts, or one for
                all of them.
            max_gap: Not supported; must be None.
            on_error: ``"return"`` to return the error of a read in place of
                its bytes; otherwise the error is raised.
            batch_size: Number of reads to run at the same time, as in
                ``copy()``.
            **kwargs: Additional parameters passed to ``cat_file()``.

        Returns:
            The bytes of each range, or the error of its read.

        Raises:
            NotImplementedError: If ``max_gap`` is given.
            TypeError: If ``paths`` is not a list.
            ValueError: If the numbers of paths, starts, and ends differ, if
                a path is not an S3 path, which is checked before any read,
                also with ``on_error="return"``, or if ``batch_size`` is
                neither positive, -1, nor None.
        """
        # Each path is converted to a string once, checked, and read as it is.
        items = [
            (p if isinstance(p, S3Path) else stringify_path(p), start, end)
            for p, start, end in self._range_items(paths, starts, ends, max_gap)
        ]
        for path, _, _ in items:
            self._written_path(path)
        limit = self._batch_limit(batch_size)
        if not items:
            return []

        def cat_range(item: tuple[Any, Any, Any]) -> bytes:
            """Read a range.

            Args:
                item: The path, start, and end.

            Returns:
                The bytes of the range.
            """
            return self.cat_file(*item, **kwargs)

        return cast(
            list[bytes | Exception],
            self._run_batch(
                cat_range,
                items,
                min(limit, len(items)),
                counts=None if on_error != "return" else lambda e: False,
            ).results,
        )

    def cat_file(
        self,
        path: str | os.PathLike[str] | S3Path,
        start: int | None = None,
        end: int | None = None,
        **kwargs,
    ) -> bytes:
        """Read the contents of an S3 object with GetObject.

        ``start`` and ``end`` select bytes like a slice of the object: an
        empty range, or one that starts at or past the end of the object,
        returns ``b""``, and an end past the object reads up to its end.
        Non-negative offsets are sent to S3 as they are, and so is a negative
        ``start`` without an ``end``, as a suffix range of the last bytes.
        Other negative offsets are resolved against the size from
        :meth:`info` of the key as written, also one that ends in a slash,
        such as a folder marker, which also checks that the object exists for
        an empty range and receives the lookup parameters among ``kwargs``.

        Args:
            path: S3 path (s3://bucket/key) of the object, or an ``S3Path``,
                whose bucket, key and version are read as they are, such as a
                key that a listing returns.
            start: Byte offset to start reading at. A negative value counts
                from the end of the object.
            end: Byte offset to stop reading at (exclusive). A negative value
                counts from the end of the object.
            **kwargs: Additional parameters passed to the GetObject API,
                except ``version_id``: the version ID to read when the path
                has none, which takes precedence over ``VersionId``.

        Returns:
            The bytes read from the object.

        Raises:
            FileNotFoundError: If the path has no key or the key does not
                exist.
        """
        if isinstance(path, S3Path):
            return self._cat_object(path, start=start, end=end, **kwargs)
        path = stringify_path(path)
        return self._cat_object(self._written_path(path), start=start, end=end, name=path, **kwargs)

    def _cat_object(
        self,
        path: S3Path,
        start: int | None = None,
        end: int | None = None,
        name: str | None = None,
        **kwargs,
    ) -> bytes:
        """Read the contents of the object of a path, as :meth:`cat_file` describes.

        Args:
            path: The path of the object, whose bucket, key and version are
                used as they are.
            start: Byte offset to start reading at, as in :meth:`cat_file`.
            end: Byte offset to stop reading at, as in :meth:`cat_file`.
            name: The path string that the caller passed, which the errors
                raised here name; None to use ``path`` itself.
            **kwargs: Additional parameters passed to the GetObject API, and
                ``version_id``, as in :meth:`cat_file`.

        Returns:
            The bytes read from the object.

        Raises:
            FileNotFoundError: If the path has no key or the key does not
                exist.
        """
        if not path.key:
            raise FileNotFoundError(name or str(path))
        version_id = kwargs.pop("version_id", None)
        # The version that GetObject reads, which also sizes a negative
        # offset: that of the path, then version_id, then a non-empty
        # VersionId parameter. An empty one is sent as given when neither of
        # the others names a version.
        version_id = path.version_id or version_id or kwargs.get("VersionId") or None
        if version_id:
            kwargs.pop("VersionId", None)
        ranges: tuple[int, int | None] | None = None
        if start is not None and start < 0 and end is None:
            # S3 returns the last bytes, or the whole object when it is
            # shorter, without the size of the object.
            ranges = (start, None)
        else:
            if (start is not None and start < 0) or (
                end is not None and (end < 0 or (start or 0) >= end)
            ):
                # A negative offset needs the size of the object, and an
                # empty range sends no GetObject request that would report a
                # missing object.
                lookup_kwargs = self.core.authorization_params(kwargs)
                # The key is looked up as parsed, also one that ends in a
                # slash, such as a folder marker, which the name would drop.
                info = self._info_entry(path, version_id=version_id, **lookup_kwargs)
                if info.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
                    # There is no object to read, as GetObject reports for
                    # the other ranges.
                    raise FileNotFoundError(name or str(path))
                start, end, _ = slice(start, end).indices(info.get("size", 0))
            if start is not None or end is not None:
                start = start or 0
                if end is not None and start >= end:
                    # S3 would return the whole object for an empty range.
                    return b""
                ranges = (start, end)
        path = path.with_version_id(version_id)
        try:
            with self._evicting_stale(path):
                return self.core.get_object(path, ranges, **kwargs)
        except OSError as e:
            if ranges and S3ClientError.code_of(e) == "InvalidRange":
                # The range starts at or past the end of the object.
                return b""
            raise

    def put(
        self,
        lpath,
        rpath,
        recursive=False,
        callback=_DEFAULT_CALLBACK,
        maxdepth=None,
        batch_size=None,
        **kwargs,
    ) -> None:
        """Copy files from the local filesystem to S3.

        As fsspec's ``put()``, except that the files are uploaded in parallel
        with ``put_file()``, as ``copy()`` copies its files. A failed upload
        starts no further one, the running ones send no further part and do
        not commit, and the error is raised once they have ended. Each upload
        sends ``max(1, max_workers // n)`` parts at once, or the caller's
        smaller ``max_workers``, where ``n`` is the number of local files, or
        ``batch_size`` when it is smaller; the local directories upload
        nothing and are not counted.

        Args:
            lpath: Local source path, glob pattern, or list of them.
            rpath: S3 destination path, or list of paths when ``lpath`` is a
                list, each of which is the key as written, as ``put_file()``
                writes it, also one that ends in a slash.
            recursive: Whether to copy the directories with their contents.
            callback: Progress callback, advanced by one as each upload
                ends, also a failed one; the local directories, which upload
                nothing, are not counted. It and its branches for the files
                are used from the threads that upload them, one at a time.
            maxdepth: Maximum depth of a recursive copy.
            batch_size: Number of uploads to run at the same time, as in
                ``copy()``.
            **kwargs: Additional parameters passed to ``put_file()``.

        Raises:
            ValueError: If two files have the same destination, the
                destination of a local file is not an S3 path or names a
                version, also when ``rpath`` names one and the file is named
                below it, or ``batch_size`` is neither positive, -1, nor
                None. A destination without a key, to which ``put_file()``
                writes nothing, is not checked.
        """
        rpath = self._batch_paths(
            rpath, isinstance(rpath, (list, tuple)) and isinstance(lpath, (list, tuple))
        )
        lpath = self._stringify_paths(lpath)
        limit = self._batch_limit(batch_size)
        pairs, files = self._put_pairs(
            lpath, rpath, recursive=recursive, maxdepth=maxdepth, **kwargs
        )
        if not pairs:
            return
        # The local directories, which upload nothing, take no share of the
        # requests of the uploads.
        concurrency = min(limit, max(1, len(files)))
        call_kwargs = self._batch_kwargs(concurrency, kwargs)
        locked = _S3LockedCallback(callback, threading.Lock())

        def put_pair(pair: tuple[str, str | S3Path]) -> None:
            """Upload a pair with a branch of the callback.

            Args:
                pair: The local source and its S3 destination.
            """
            lp, rp = pair
            try:
                # Named after the destination as a string.
                with locked.branched(lp, str(rp)) as child:
                    self.put_file(lp, rp, callback=child, **call_kwargs)
            finally:
                # As each upload ends, also a failed one, as in _put().
                locked.relative_update(1)

        # As in _put(), only the files are transferred and counted.
        locked.set_size(len(files))
        self._run_batch(put_pair, files, concurrency)

    def _put_pairs(
        self, lpath, rpath, recursive=False, maxdepth=None, **kwargs
    ) -> tuple[list[tuple[str, str | S3Path]], list[tuple[str, str | S3Path]]]:
        """Pair the local sources of ``put()`` with their S3 destinations as fsspec does.

        The files are uploaded in parallel, so no two files may have the
        same destination; a local directory uploads nothing.

        The destination of a local file named after it below ``rpath`` is an
        ``S3Path``: ``rpath`` parsed, with the rest of the local name added to
        its key as it is (see :meth:`S3Path.with_key_suffix`), so that a file
        named, e.g., ``x?versionId=v1`` is written to that key instead of
        naming a version. An ``S3Path`` ``rpath`` is the object of its key as
        written, or, if it is a directory, the directory of its key without
        the trailing slashes, below which the files are named. A destination
        of a list paired with a list of local paths is passed on as given, so
        that ``put_file()`` writes its key as written, also one that ends in a
        slash, as paired ``copy()`` and ``mv()`` write theirs. Any other
        destination, such as a string ``rpath`` itself, a string of a list of
        destinations paired with an expanded source, or that of an expanded
        local directory, is a string without the protocol and the trailing
        slashes, as fsspec's ``put()`` strips it.

        Args:
            lpath: Local source path, glob pattern, or list of them.
            rpath: S3 destination path, or list of paths when ``lpath`` is a
                list.
            recursive: Whether to include the directories with their contents.
            maxdepth: Maximum depth of a recursive copy.
            **kwargs: Additional arguments passed to the ``expand_path()`` of
                the local filesystem.

        Returns:
            The local paths, including the directories of a recursive copy,
            with their destinations, and those of the local files among them,
            which ``put_file()`` uploads.

        Raises:
            ValueError: If two files have the same destination, the
                destination of a file is not an S3 path or names a version,
                or ``rpath`` names a version and a local file is named below
                it. A destination without a key, to which ``put_file()``
                writes nothing, is not checked.
        """
        if isinstance(lpath, list) and isinstance(rpath, list):
            pairs: list[tuple[str, str | S3Path]] = list(zip(lpath, rpath, strict=False))
            directories = [os.path.isdir(lp) for lp, _ in pairs]
        else:
            source_is_str = isinstance(lpath, str)
            if source_is_str:
                lpath = make_path_posix(lpath)
            local = LocalFileSystem()
            lpaths = local.expand_path(lpath, recursive=recursive, maxdepth=maxdepth, **kwargs)
            if source_is_str and (not recursive or maxdepth is not None):
                # A string source without recursion does not copy directories.
                lpaths = [p for p in lpaths if not (trailing_sep(p) or local.isdir(p))]
                if not lpaths:
                    return [], []
            directory: S3Object | None = None
            if isinstance(rpath, S3Path):
                # An S3Path is the object of its key as written, or, if it is
                # a directory, the directory of its key without the trailing
                # slashes, below which the files are named.
                dest_is_dir = self.isdir(rpath)
                directory = S3Object.directory_of(rpath)
                rname: Any = directory.to_path().name
            elif isinstance(rpath, list):
                # A list of destinations, each as given, as in fsspec.
                dest_is_dir = False
                rname = [rp if isinstance(rp, S3Path) else self._strip_protocol(rp) for rp in rpath]
            else:
                dest_is_dir = isinstance(rpath, str) and (trailing_sep(rpath) or self.isdir(rpath))
                rname = self._strip_protocol(rpath)
            exists = source_is_str and (
                (has_magic(lpath) and len(lpaths) == 1)
                or (not has_magic(lpath) and dest_is_dir and not trailing_sep(lpath))
            )
            rpaths: list[str | S3Path] = other_paths(
                lpaths, rname, exists=exists, flatten=not source_is_str
            )
            directories = [os.path.isdir(lp) for lp in lpaths]
            # The files named after their local names below rpath; a local
            # directory, which put_file() skips, keeps its string.
            named = [
                rp != rname and not is_dir for rp, is_dir in zip(rpaths, directories, strict=True)
            ]
            if isinstance(rpath, S3Path):
                # The destination that is rpath itself is its key as written.
                rpaths = [rpath if rp == rname else rp for rp in rpaths]
            if isinstance(rname, str) and any(named):
                root = rpath if isinstance(rpath, S3Path) else S3Path.parse(rname)
                if root.version_id:
                    raise ValueError("Cannot write to the file with the version specified.")
                # Every destination starts with the name of the directory,
                # which has no trailing slash, followed by the rest of the
                # local name, which is added to its key as it is.
                below = directory or S3Object.directory_of(root)
                rpaths = [
                    below.path_below(cast(str, rp)[len(rname) :]) if typed else rp
                    for rp, typed in zip(rpaths, named, strict=True)
                ]
            pairs = list(zip(lpaths, rpaths, strict=True))
        # put_file() uploads nothing for a local directory.
        files = [pair for pair, is_dir in zip(pairs, directories, strict=True) if not is_dir]
        # Checked as the S3 paths that put_file() parses them into, before
        # anything is uploaded: one that is not an S3 path or names a version
        # raises, as put_file() would. put_file() writes nothing to one
        # without a key.
        destinations = [d for d in (S3Path.of(rp) for _, rp in files) if d.key]
        if any(d.version_id for d in destinations):
            raise ValueError("Cannot write to the file with the version specified.")
        if len(set(destinations)) != len(destinations):
            raise ValueError("Cannot put several paths to the same destination.")
        return pairs, files

    def put_file(
        self,
        lpath: str | os.PathLike[str],
        rpath: str | os.PathLike[str] | S3Path,
        callback=_DEFAULT_CALLBACK,
        mode: str = "overwrite",
        **kwargs,
    ):
        """Upload a local file to S3.

        Uploads a file from the local filesystem to an S3 location. Supports
        automatic content type detection based on file extension and provides
        progress callback functionality. An upload that fails before it is
        completed, including one of a local file that cannot be read, leaves
        the existing object unchanged.

        Args:
            lpath: Local file path to upload.
            rpath: S3 destination path (s3://bucket/key), whose key is
                written as given, also one that ends in a slash, such as
                ``dir/`` for ``s3://bucket/dir/`` and ``/`` for
                ``s3://bucket//``, or an ``S3Path``, whose bucket and key are
                written as they are.
            callback: Progress callback for tracking upload progress.
            mode: "overwrite" (default) or "create". With "create", the file
                is written as with ``open()`` in ``xb`` mode: raise
                FileExistsError when the object already exists, including
                one created during the upload, which is not replaced.
            **kwargs: Additional S3 parameters (e.g., ContentType, StorageClass).
                The ``block_size``, ``max_workers``, and ``s3_additional_kwargs``
                parameters of ``open()`` are also accepted.

        Raises:
            FileExistsError: If the mode is "create" and the path already
                exists, or an object is created at it before the upload is
                committed.
            ValueError: If the block size, or the ``default_block_size`` of
                the filesystem if none is given, is not valid for a write
                with ``open()`` (see ``S3Core.check_block_size``), or if the
                file takes more than ``S3Core.MULTIPART_UPLOAD_MAX_PARTS``
                blocks. Raised before any request, with the size of the file
                when the upload starts.

        Note:
            Directories are not supported for upload. If lpath is a directory,
            the method returns without performing any operation once rpath
            is parsed, which raises ``ValueError`` for an invalid path.
            Bucket-only destinations (without key) are also not supported.
        """
        self._put_file_with_opener(lpath, rpath, callback, mode, self._open_path, **kwargs)

    def _put_file_with_opener(
        self,
        lpath: str | os.PathLike[str],
        rpath: str | os.PathLike[str] | S3Path,
        callback: Callback,
        mode: str,
        open_file: Callable[..., S3File],
        **kwargs,
    ) -> None:
        """Upload a local file as :meth:`put_file` does, through an opener.

        The body of :meth:`put_file`, which opens the file with
        :meth:`_open_path`, and which ``AioS3FileSystem`` also runs for a
        write of its transaction, whose file it opens with the opener of the
        write.

        Args:
            lpath: Local file path to upload.
            rpath: S3 destination path (s3://bucket/key), or an ``S3Path``,
                whose bucket and key are written as they are.
            callback: Progress callback for tracking upload progress.
            mode: "overwrite" or "create", as in :meth:`put_file`.
            open_file: Opens the file, with the arguments of ``open()``, for
                a path string or an ``S3Path``.
            **kwargs: As in :meth:`put_file`.

        Raises:
            FileExistsError: As in :meth:`put_file`.
            ValueError: As in :meth:`put_file`.
        """
        # Parsed first, as AioS3FileSystem parses it before it delegates.
        s3_path = self._written_path(rpath)
        if os.path.isdir(lpath):
            # No support for directory uploads.
            return

        if not s3_path.key:
            # No support for bucket copy.
            return

        size = os.path.getsize(lpath)
        block_size = self._write_block_size(kwargs.pop("block_size", None))
        max_workers = kwargs.pop("max_workers", self.max_workers)
        # The other parameters are S3 request parameters, as in pipe_file().
        s3_additional_kwargs = {**(kwargs.pop("s3_additional_kwargs", None) or {}), **kwargs}
        self.core.check_multipart_upload_size(size, block_size)
        callback.set_size(size)
        if "ContentType" not in {**self.s3_additional_kwargs, **s3_additional_kwargs}:
            content_type, _ = mimetypes.guess_type(lpath)
            if content_type is not None:
                s3_additional_kwargs["ContentType"] = content_type

        # The local file is opened first, so that an unreadable one fails
        # before the remote file is opened.
        with open(lpath, "rb") as local:
            file = open_file(
                s3_path,
                "xb" if mode == "create" else "wb",
                block_size=block_size,
                max_workers=max_workers,
                s3_additional_kwargs=s3_additional_kwargs,
            )
            try:
                file._write_file_and_close(local, callback)
            except BaseException:
                if not file.closed:
                    # For an interrupt on entry to the call. A failed close
                    # has closed the file without committing it, unless its
                    # final flush ended, which leaves the write complete.
                    file._close_without_commit()
                raise

    def get_file(
        self,
        rpath: str | os.PathLike[str] | S3Path,
        lpath=None,
        callback=_DEFAULT_CALLBACK,
        outfile=None,
        **kwargs,
    ):
        """Download an S3 file to local filesystem.

        The object is read in waves of parallel range requests of the block
        size, at most ``max_workers`` of them at once, but no more than the
        request pool of the filesystem runs, and the bodies of each wave are
        written in order before the next wave is read, so that the download
        holds at most one wave of bodies; a thread of the pool that has just
        read a range drops its body when its call returns (see
        :meth:`S3File._download`). The reads are
        conditional on the version and the ETag of the object looked up when
        the download starts, possibly in the listing cache, as with
        ``open()``, so that an object replaced during the download fails it
        instead of mixing two objects, unless the download reads a version
        other than ``null``, which a replacement does not change. An
        ``IfMatch`` given is sent instead. A failed
        download leaves the part written so far in a local file ``lpath``,
        as fsspec's ``AbstractFileSystem.get_file()`` does.

        As with fsspec's ``AbstractFileSystem.get_file()``, a directory
        ``rpath`` creates the local directory ``lpath``, and the parent
        directories of a local file ``lpath`` are created as needed.

        Args:
            rpath: S3 source path (s3://bucket/key), whose key is read as
                given, also one that ends in a slash, such as the folder
                marker ``dir/`` for ``s3://bucket/dir/``, or an ``S3Path``,
                whose bucket, key and version are used as they are, such as a
                key that a listing returns.
            lpath: Local destination path, or a file-like object to write to.
                Not needed when ``outfile`` is given.
            callback: Progress callback for tracking download progress, with
                the size of the object, updated with the number of bytes that
                each write of the destination takes. A write that takes fewer
                bytes than it is given is called again with the rest, and one
                that returns 0 raises ``OSError``. One that returns None
                counts as having taken all of them, so a non-blocking raw
                file is not supported.
            outfile: A file-like object to write to instead of ``lpath``.
            **kwargs: The arguments of ``open()``, such as ``block_size``,
                ``max_workers``, ``version_id``, and ``s3_additional_kwargs``,
                and additional S3 parameters. ``cache_type`` and
                ``cache_options`` are not used. With ``compression``, the
                object is decompressed into the destination, read in order
                through ``open()`` with a block cache, whose block size, if
                not positive, is that of the filesystem, or
                ``DEFAULT_BLOCK_SIZE`` if that is not positive either, and the
                size of the callback is unknown.
        """
        s3_path = self._written_path(rpath)
        if outfile is None and isfilelike(lpath):
            outfile = lpath
        elif outfile is None and self._is_directory_source(s3_path, kwargs):
            os.makedirs(lpath, exist_ok=True)
            return

        # The codec, if any, as fsspec's open() resolves it, with "infer"
        # from the key without the version.
        codec = get_compression(s3_path.key or "", kwargs.pop("compression", None))
        # Not the caller's cache: one such as "all" would read the whole
        # object when the file is opened, and "background" reads outside
        # the stop scopes of the caller. Without a codec, the object is read
        # in ranges without a cache; with one, the decompressor's small reads
        # go through a block cache, which needs a positive block size.
        kwargs.pop("cache_options", None)
        kwargs["cache_type"] = "none" if codec is None else "bytes"
        if codec is not None and not (
            isinstance(kwargs.get("block_size"), int) and kwargs["block_size"] > 0
        ):
            kwargs["block_size"] = (
                self.default_block_size if self.default_block_size > 0 else self.DEFAULT_BLOCK_SIZE
            )
        # The remote file is opened first so that no local file is created
        # when open() finds no object at the path.
        with contextlib.ExitStack() as stack:
            remote = stack.enter_context(self._open_path(s3_path, "rb", **kwargs))
            reader: Any = None
            if codec is not None:
                # As fsspec's open() wraps the file, but closed with it.
                reader = stack.enter_context(compr[codec](remote, mode="r"))
            if outfile is None:
                # Not abspath(), which would resolve ".." before symlinks.
                if parent := os.path.dirname(lpath):
                    os.makedirs(parent, exist_ok=True)
                outfile = stack.enter_context(open(lpath, "wb"))
            if reader is None:
                callback.set_size(remote.size)
                remote._download(outfile, callback)
                return
            # The size of the decompressed data is unknown.
            callback.set_size(None)
            while data := reader.read(remote.blocksize):
                remote._write_all(outfile, data, callback)

    def checksum(self, path: str | os.PathLike[str] | S3Path, **kwargs):
        """Get checksum for S3 object or directory.

        Computes a checksum for the specified S3 path. For individual objects,
        returns the ETag converted to an integer. For directories, returns a
        checksum based on the directory's tokenized representation.

        Args:
            path: S3 path (s3://bucket/key) to get checksum for.
            **kwargs: Additional arguments including:
                refresh: If True, refresh cached info before computing checksum.

        Returns:
            Integer checksum value derived from S3 ETag or directory token.

        Note:
            For multipart uploads, ETag format is different and only the first
            part before the dash is used for checksum calculation.
        """
        refresh = kwargs.pop("refresh", False)
        info = self._info_entry(path, refresh=refresh)
        if info.get("type") != S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
            return int(cast(str, info.get("etag")).strip('"').split("-")[0], 16)
        return int(tokenize(info), 16)

    def sign(self, path: str | os.PathLike[str] | S3Path, expiration: int = 3600, **kwargs):
        """Generate a presigned URL for S3 object access.

        Creates a presigned URL that allows temporary access to an S3 object
        without requiring AWS credentials. Useful for sharing files or providing
        time-limited access to resources.

        Args:
            path: S3 path (s3://bucket/key) to generate URL for, or an
                ``S3Path``, whose bucket, key and version are used as they are.
            expiration: URL expiration time in seconds. Defaults to 3600 (1 hour).
            **kwargs: Additional parameters including:

                - ``client_method``: S3 operation ('get_object', 'put_object',
                  etc.). Defaults to 'get_object'.

                The other parameters are passed to the S3 operation.

        Returns:
            Presigned URL string that provides temporary access to the S3 object.

        Example:
            >>> fs = S3FileSystem()
            >>> url = fs.sign("s3://my-bucket/file.txt", expiration=7200)
            >>> # URL valid for 2 hours
            >>>
            >>> # Generate upload URL
            >>> upload_url = fs.sign(
            ...     "s3://my-bucket/upload.txt",
            ...     client_method="put_object"
            ... )
        """
        s3_path = self._written_path(path)
        client_method = kwargs.pop("client_method", "get_object")
        # Signing for a directory bucket can create an S3 Express session.
        with self._evicting_stale(s3_path):
            return self.core.generate_presigned_url(s3_path, client_method, expiration, **kwargs)

    def metadata(self, path: str | os.PathLike[str] | S3Path, **kwargs) -> S3Metadata:
        """Return the metadata of the path.

        Args:
            path: S3 path (s3://bucket/key) to get metadata for, or an
                ``S3Path``, whose bucket, key and version are used as they are.
            **kwargs: Additional parameters passed to the HeadObject API.
                A request with only the lookup parameters of :meth:`info`
                is a lookup, whose result the listing cache compares with its
                entries and keeps, as for ``info()``.

        Returns:
            S3Metadata, which behaves as a read-only mapping of the
            user-defined metadata (``x-amz-meta-*``) and exposes the
            system-defined metadata (content type, encryption settings,
            etc.) as typed properties.
        """
        s3_path = self._written_path(path)
        if not s3_path.key:
            raise ValueError("Cannot get metadata of a bucket.")
        _logger.debug(f"Head object metadata: {s3_path.uri}")
        # A VersionId parameter names the version that is looked up.
        looked_up = s3_path.with_version_id(s3_path.version_id or kwargs.get("VersionId") or None)
        lookup_kwargs = self.core.authorization_params(kwargs)
        since = self._listing_cache.generation(s3_path.bucket)
        with self._evicting_stale(looked_up):
            metadata = self.core.head_object(s3_path, **kwargs)
        if kwargs.keys() <= lookup_kwargs.keys():
            # The request is a lookup, whose result the cache compares and
            # keeps; other parameters, such as PartNumber, ResponseContentType
            # or a VersionId that the path does not name, change what it
            # returns or how it is named.
            self._listing_cache.put_lookup(
                looked_up,
                self._lookup_params(lookup_kwargs, looked_up),
                S3Object.from_metadata(metadata),
                since,
            )
        return metadata

    def getxattr(
        self, path: str | os.PathLike[str] | S3Path, attr_name: str, **kwargs
    ) -> str | None:
        """Get an attribute from the user-defined metadata of the path.

        Args:
            path: S3 path (s3://bucket/key) to get the attribute for, or an
                ``S3Path``, as for :meth:`metadata`.
            attr_name: The name of the attribute.
            **kwargs: Additional parameters passed to :meth:`metadata`.

        Returns:
            The value of the attribute, or None if the attribute is not set.
        """
        return self.metadata(path, **kwargs).get(attr_name)

    def setxattr(
        self,
        path: str | os.PathLike[str] | S3Path,
        copy_kwargs: dict[str, Any] | None = None,
        **kw_args,
    ) -> None:
        """Set the user-defined metadata of the path.

        S3 does not allow updating the metadata of an existing object in
        place, so the object is copied onto itself with the REPLACE metadata
        directive. Note that this rewrites the object and updates its
        last-modified time. The system-defined metadata (e.g.,
        ``ContentType`` and ``CacheControl``), the storage class, and the
        server-side encryption algorithm and KMS key of the object are kept.
        HeadObject does not return the KMS encryption context, and an
        ``Expires`` value that botocore cannot parse as a date is not kept.

        Args:
            path: S3 path (s3://bucket/key) to set metadata for, or an
                ``S3Path``, as for :meth:`metadata`. A path with a version ID
                is rejected, since copying a version onto the key would
                replace the current object with it.
            copy_kwargs: Additional parameters to use for the underlying
                CopyObject API call. They take precedence over the kept
                system-defined metadata and storage class. Any encryption
                parameter replaces all kept encryption settings. The lookup
                of the object receives ``RequestPayer``, and the source's
                expected bucket owner and SSE-C parameters (e.g.,
                ``CopySourceSSECustomerKey``) under the names of HeadObject
                (see :meth:`S3Core.copy_source_params`).
            **kw_args: Key-value pairs to set, where the values must be
                strings. The keys are used as-is; names that are not valid
                Python identifiers (e.g., containing hyphens) can be passed
                by unpacking a dictionary. Does not alter existing fields,
                unless the field appears here - if the value is None, delete
                the field.

        Example:
            >>> fs = S3FileSystem()
            >>> fs.setxattr("s3://bucket/key", attribute1="value1")
            >>> fs.setxattr("s3://bucket/key", **{"attribute-2": "value2"})

        Raises:
            ValueError: If the path is a bucket or has a version ID.
        """
        s3_path = self._written_path(path)
        if not s3_path.key:
            raise ValueError("Cannot set metadata of a bucket.")
        if s3_path.version_id:
            raise ValueError("Cannot set metadata of a version.")
        copy_kwargs = copy_kwargs or {}
        # Looked up with the parameters that authorize the access to the
        # object as the source of the copy, such as its customer-provided key.
        head = self.metadata(s3_path, **self.core.copy_source_params(copy_kwargs))
        metadata = dict(head)
        for k, v in kw_args.items():
            if v is None:
                metadata.pop(k, None)
            else:
                metadata[k] = v
        try:
            with self._evicting_stale(s3_path):
                self.core.replace_object_metadata(s3_path, head, metadata, **copy_kwargs)
        finally:
            # Also after a failure, which may have rewritten the object.
            self._listing_cache.invalidate_path(s3_path)

    def get_tags(self, path: str | os.PathLike[str] | S3Path) -> dict[str, str]:
        """Retrieve the tag key/values for the given path.

        Args:
            path: S3 path (s3://bucket/key) to get tags for.

        Returns:
            Dictionary mapping tag keys to tag values.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        if not s3_path.key:
            raise ValueError("Cannot get tags of a bucket.")
        with self._evicting_stale(s3_path):
            return self.core.get_object_tagging(s3_path)

    def put_tags(
        self, path: str | os.PathLike[str] | S3Path, tags: dict[str, str], mode: str = "o"
    ) -> None:
        """Set the tags for the given existing key.

        Tags are a str:str mapping that can be attached to any key, distinct
        from the user-defined metadata, which is usually set at key creation
        time. See
        https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html

        Args:
            path: S3 path (s3://bucket/key) of the existing key to attach
                tags to.
            tags: Tags to apply.
            mode: One of 'o' or 'm'. 'o' will over-write any existing tags.
                'm' will merge in new tags with existing tags, which incurs
                two remote calls.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        if not s3_path.key:
            raise ValueError("Cannot put tags of a bucket.")
        if mode not in ("o", "m"):
            raise ValueError(f"Mode must be {{'o', 'm'}}, not {mode}.")
        with self._evicting_stale(s3_path):
            new_tags = {**self.core.get_object_tagging(s3_path), **tags} if mode == "m" else tags
            self.core.put_object_tagging(s3_path, new_tags)

    def chmod(
        self, path: str | os.PathLike[str] | S3Path, acl: str, recursive: bool = False, **kwargs
    ) -> None:
        """Set the Access Control on a bucket/key.

        See https://docs.aws.amazon.com/AmazonS3/latest/userguide/acl-overview.html#canned-acl

        Args:
            path: S3 path (s3://bucket or s3://bucket/key) to set the ACL on.
            acl: The value of the canned ACL to apply.
            recursive: Whether to apply the ACL to all keys below the given
                path too, and to the object at the key, if any. The keys are
                updated in parallel; once one fails, the updates that have not
                started are cancelled, and the running ones make no further
                attempt. A path with a version ID updates that version only.
            **kwargs: Additional parameters passed to the PutObjectAcl or
                PutBucketAcl API.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        # The path as find() looks it up ("bucket//" is the bucket), which a
        # recursive change addresses as a batch method does.
        self._chmod(s3_path, self._lookup_path(path) if recursive else None, acl, **kwargs)

    def _chmod(self, s3_path: S3Path, own: S3Path | None, acl: str, **kwargs) -> None:
        """Set the canned ACL of a path as :meth:`chmod` does.

        Args:
            s3_path: The path, as the single-object methods convert it.
            own: For a recursive change, the path as the lookups convert it;
                None otherwise.
            acl: The canned ACL.
            **kwargs: The parameters of the requests.
        """
        # Validate before any ACL is applied so that a recursive call cannot
        # partially apply object ACLs and then fail on the bucket ACL.
        if not s3_path.key and acl not in self.core.BUCKET_ACLS:
            raise ValueError(f"ACL not in {self.core.BUCKET_ACLS}.")
        if s3_path.key and acl not in self.core.OBJECT_ACLS:
            raise ValueError(f"ACL not in {self.core.OBJECT_ACLS}.")
        if own is not None and not s3_path.version_id:
            found = self._find_paths(own, withdirs=False)
            items: list[tuple[str | S3Path, bool]] = [(target, False) for _, target in found]
            if own.key and found and str(own) not in {f.name for f, _ in found}:
                # Objects lie below the key, so find() has not looked the key
                # itself up; it may be an object too, which is skipped if missing.
                items.append((own, True))
            self._map(lambda item: self._chmod_object(*item, acl, **kwargs), items)
            if s3_path.key:
                return
        if s3_path.key:
            self._chmod_object(s3_path, False, acl, **kwargs)
        else:
            with self._evicting_stale(s3_path):
                self.core.put_bucket_acl(s3_path.bucket, acl, **kwargs)

    def _chmod_object(self, path: str | S3Path, missing_ok: bool, acl: str, **kwargs) -> None:
        """Apply a canned ACL to an object for :meth:`chmod`.

        Args:
            path: S3 path of the object.
            missing_ok: Whether to skip the object if it does not exist.
            acl: The canned ACL, one of ``OBJECT_ACLS``.
            **kwargs: Additional parameters passed to the PutObjectAcl API.

        Raises:
            FileNotFoundError: If the object does not exist and ``missing_ok``
                is False.
        """
        s3_path = S3Path.of(path)
        try:
            # A VersionId parameter names the version that is updated.
            with self._evicting_stale(
                s3_path.with_version_id(s3_path.version_id or kwargs.get("VersionId") or None)
            ):
                self.core.put_object_acl(s3_path, acl, **kwargs)
        except FileNotFoundError:
            if not missing_ok:
                raise

    def list_multipart_uploads(
        self, path: str | os.PathLike[str] | S3Path
    ) -> list[S3MultipartUpload]:
        """List in-progress (incomplete) multipart uploads in a bucket.

        Incomplete multipart uploads continue to accrue storage costs until
        they are completed or aborted. Use :meth:`clear_multipart_uploads`
        to abort all of them.

        Args:
            path: S3 bucket or key path (e.g., "bucket", "s3://bucket" or
                "s3://bucket/prefix"). If the path contains a key, only the
                uploads to that key and to the keys under ``key/`` are
                listed, not those to sibling keys that merely start with the
                same characters (e.g., ``prefix2/a``). In a directory bucket or
                an access point of one, which accept only a prefix that ends
                with ``/``, the uploads
                under the directory of the key are requested and filtered.

        Returns:
            List of S3MultipartUpload instances describing the in-progress
            multipart uploads.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        _logger.debug(f"List multipart uploads: {s3_path.uri}")
        prefix = s3_path.key or None
        if prefix is not None and s3_path.is_directory_bucket and not prefix.endswith("/"):
            # The directory of the key, or the whole bucket for a key
            # without one.
            directory, separator, _ = prefix.rpartition("/")
            prefix = directory + separator if separator else None
        with self._evicting_stale(S3Path(s3_path.bucket)):
            return [
                upload
                for page in self.core.list_multipart_uploads(s3_path.bucket, prefix=prefix)
                for upload in page.uploads
                if upload.key is not None and s3_path.covers(upload.key)
            ]

    def object_version_info(
        self, path: str | os.PathLike[str] | S3Path, delete_markers: bool = False, **kwargs
    ) -> list[S3ObjectVersion]:
        """List the versions of the object or of the objects under the path.

        A key path without a trailing slash selects that key if it has any
        versions or delete markers, and otherwise the keys under ``key/``.
        The choice does not depend on ``delete_markers``, so a key that has
        only delete markers yields no versions without them. A key path with
        a trailing slash selects the keys under it, and a bucket path selects
        all the keys in the bucket. Sibling keys that merely start with the
        same characters (e.g., ``key.bak``) are never included.

        Args:
            path: S3 path (s3://bucket/key or a key prefix) to list the
                versions for.
            delete_markers: Whether to include delete markers in the result.
            **kwargs: Additional parameters passed to the ListObjectVersions
                API.

        Returns:
            List of S3ObjectVersion instances describing the versions.
        """
        path = stringify_path(path)
        s3_path = self._written_path(path)
        _logger.debug(f"List object versions: {s3_path.uri}")
        versions: list[S3ObjectVersion] = []
        # Explicit markers start the listing, which the pages then advance.
        key_marker = kwargs.pop("KeyMarker", None)
        version_id_marker = kwargs.pop("VersionIdMarker", None)
        with self._evicting_stale(S3Path(s3_path.bucket)):
            for page in self.core.list_object_versions(
                s3_path.bucket,
                prefix=s3_path.key or "",
                key_marker=key_marker,
                version_id_marker=version_id_marker,
                **kwargs,
            ):
                versions.extend(page.versions)
                # Delete markers are kept until the key is chosen, so that the
                # choice is the same with and without them.
                versions.extend(page.delete_markers)
        # The core decodes the keys of an explicit EncodingType="url".
        if (
            s3_path.key
            and not s3_path.key.endswith("/")
            and any(v.key == s3_path.key for v in versions)
        ):
            selected = [v for v in versions if v.key == s3_path.key]
        else:
            prefix = s3_path.subtree_prefix
            selected = [v for v in versions if v.key.startswith(prefix)]
        return [v for v in selected if delete_markers or not v.is_delete_marker]

    def clear_multipart_uploads(self, path: str | os.PathLike[str] | S3Path) -> None:
        """Abort any incomplete multipart uploads in the bucket.

        Uploads completed or aborted after listing are already cleared.
        All abort results are checked before another abort error is raised.
        When the enclosing scopes are stopped by the time a listing that
        returned uploads has ended, such as by the cancellation of
        ``AioS3FileSystem._clear_multipart_uploads()``, nothing is aborted.

        Args:
            path: S3 bucket or key path (e.g., "bucket", "s3://bucket" or
                "s3://bucket/prefix"). If the path contains a key, only the
                uploads to that key and to the keys under ``key/`` are
                aborted, as listed by :meth:`list_multipart_uploads`.

        Raises:
            concurrent.futures.CancelledError: If the enclosing scopes are
                stopped when a listing that returned uploads has ended.
            OSError: The error of an abort that failed, other than for an
                upload that no longer exists.
        """
        s3_path = self._written_path(path)
        uploads = self.list_multipart_uploads(s3_path)
        if not uploads:
            return
        # A caller that stopped during the listing, such as a cancelled
        # _clear_multipart_uploads() of AioS3FileSystem, aborts nothing.
        raise_if_stopped("abort the listed multipart uploads")
        try:
            # Every abort runs also after another failed, and an interrupt
            # cancels those that have not started.
            mapped = self._map(
                self.core.abort_multipart_upload,
                uploads,
                stop_on_failure=False,
                counts=lambda e: not S3ClientError.is_no_such_upload(e),
            )
        finally:
            if s3_path.is_directory_bucket:
                for key in {upload.key for upload in uploads}:
                    self._invalidate_upload_listings(S3Path(cast(str, uploads[0].bucket), key))
        if mapped.failure is not None:
            with self._evicting_stale(S3Path(cast(str, uploads[0].bucket))):
                raise mapped.failure

    def _invalidate_upload_listings(self, path: S3Path) -> None:
        """Invalidate the cached listings that the creation or abort of a multipart upload changes.

        A delimited listing of a directory bucket, or of an access point of
        one, includes the prefix of a multipart upload in progress, so its
        creation can add a prefix and its abort can remove one; the path and
        the directories above it are invalidated.
        The listings of a general purpose bucket do not show uploads.

        Args:
            path: The path of an upload that has been created, or whose abort
                has been sent, whatever its outcome.
        """
        if path.is_directory_bucket:
            self._listing_cache.invalidate_path(path)

    def created(self, path: str | os.PathLike[str] | S3Path) -> datetime | None:
        """Return the creation time of the path.

        Returns the same value as :meth:`modified`.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The last-modified time of the object, or None for a bucket or a
            directory, which have none. The creation date of a bucket is in
            the :class:`~pyathena.filesystem.s3_object.S3Bucket` of
            ``core.list_buckets()``.
        """
        return self.modified(path)

    def modified(self, path: str | os.PathLike[str] | S3Path) -> datetime | None:
        """Return the last-modified time of the path.

        Args:
            path: S3 path (s3://bucket/key).

        Returns:
            The ``last_modified`` field from :meth:`info`, which is None for
            buckets and directories.
        """
        info = self._info_entry(path)
        return cast(datetime | None, info.get("last_modified"))

    def invalidate_cache(self, path: str | os.PathLike[str] | S3Path | None = None) -> None:
        """Remove the cached entries of the path and its parent paths.

        The cached bucket listing is removed only by the root path (``""``,
        ``"/"`` or ``"s3://"``), not by the paths of buckets or keys, and the
        cached lookup of a bucket only by the bucket path, not by the paths of
        its keys.
        A version-qualified path invalidates the lookup of the version, and
        also the object path without the version, because deleting or
        copying a version can change the current version of the object. It
        also invalidates the keys that end in its query, in each spelling
        that names the version, such as the keys ``a/x?versionId=v1`` and
        ``a/x?version_id=v1`` of ``bucket/a/x?versionId=v1``, which a listing
        names as the paths. Only the path itself is parsed for a version: its
        parent paths are directories, named as they are listed, such as
        ``bucket/a/dir?versionId=v1`` for the key ``a/dir?versionId=v1/x``.
        A path that ends in slashes is invalidated both with and without
        them, since lookups strip them while a key such as ``dir//`` is
        listed in the directory ``bucket/dir/``. The slashes after a version
        ID are part of the ID instead: ``bucket/key?versionId=v1/``
        invalidates the version ``v1/``, not ``v1``. A path string is read by
        this grammar without being parsed, so that a name that a listing
        returns, such as ``bucket/?versionId=v1`` of the key ``?versionId=v1``,
        raises nothing; a path that starts with two protocols raises
        ``ValueError``. An ``S3Path`` invalidates its bucket, key and version
        as they are, and the directories above them.

        Args:
            path: The path to invalidate. If None, clear the whole cache.
        """
        if path is None:
            self._listing_cache.clear()
        elif isinstance(path, S3Path):
            self._listing_cache.invalidate_path(path)
        else:
            self._invalidate_name(self._strip_protocol(path), stringify_path(path))

    def _invalidate_name(self, name: str, raw: str) -> None:
        """Remove the cached entries of a path string, as :meth:`invalidate_cache` describes.

        Args:
            name: The path without the protocol and the trailing slashes, as
                :meth:`_strip_protocol` returns it.
            raw: The path string as given, whose trailing slashes are counted.
        """
        self._listing_cache.invalidate_name(name, len(S3Path._split_trailing_separators(raw)[1]))

    def _invalidate(self, path: S3Path) -> None:
        """Remove the cached entries that a write of an object makes stale.

        For the files of the filesystem; see :meth:`S3ListingCache.invalidate_path`.

        Args:
            path: The path of the object.
        """
        self._listing_cache.invalidate_path(path)

    @contextlib.contextmanager
    def _evicting_stale(
        self, path: S3Path, if_match_from_lookup: bool = False, other_bucket: str | None = None
    ) -> Generator[None, None, None]:
        """Evict the cached entries of a path that the requests in the block show to be stale.

        Only an error that S3 returned is considered, and is raised again.
        ``NoSuchBucket`` evicts the bucket that the error names, or else the
        bucket of the path and the other bucket, if any, and every entry
        cached below them, as :meth:`S3ListingCache.evict_missing_bucket` does.
        Another ``FileNotFoundError``, such as one translated from
        ``NoSuchKey`` or a HeadObject 404, evicts the entries of the path as
        :meth:`S3ListingCache.evict_missing_object` does, or those of the bucket if
        the path has no key; ``NoSuchUpload``, of a multipart upload that no
        longer exists, says nothing about the path.

        Args:
            path: The path of the bucket or the object that the requests
                address, with its version, if any.
            if_match_from_lookup: Whether the requests are conditioned with
                ``IfMatch`` on the ETag of the entry looked up for them,
                possibly in the cache. A ``PreconditionFailed`` error then
                shows that another object replaced that one, and invalidates
                the path as a write does, so that the next lookup finds it.
            other_bucket: The other bucket that the requests address, such as
                the bucket of the destination of a copy, either of which can
                be the missing one.
        """
        try:
            yield
        except OSError as e:
            response = S3ClientError.of(e)
            if response is None:
                raise
            code = response.code
            if if_match_from_lookup and code == "PreconditionFailed":
                self._listing_cache.invalidate_path(path)
            elif code == "NoSuchBucket":
                if response.bucket_name:
                    buckets = {response.bucket_name}
                else:
                    buckets = {b for b in (path.bucket, other_bucket) if b}
                for bucket in buckets:
                    self._listing_cache.evict_missing_bucket(bucket)
            elif isinstance(e, FileNotFoundError) and code != "NoSuchUpload":
                if path.key:
                    self._listing_cache.evict_missing_object(path)
                else:
                    self._listing_cache.evict_missing_bucket(path.bucket)
            raise

    def _key_exists(self, path: S3Path, lookup_kwargs: Mapping[str, Any]) -> bool:
        """Check whether an object exists at the key of the path as written.

        Unlike :meth:`_object_exists`, the key is looked up as it is, also one
        that ends in a slash, such as a folder marker, with HeadObject and
        without the listing cache, which can predate an object created or
        deleted since; the result replaces the cached lookup. A key that is
        only a prefix of other keys has no object.

        Args:
            path: The path of the object.
            lookup_kwargs: The lookup parameters (see :meth:`S3Core.authorization_params`)
                to send with the requests.

        Returns:
            True if an object exists at the key.
        """
        return self._head_object(path, refresh=True, lookup_kwargs=lookup_kwargs) is not None

    def _object_exists(self, path: str | S3Path, lookup_kwargs: Mapping[str, Any]) -> bool:
        """Check whether an object exists at the path, for a write that must not replace one.

        The object is looked up with HeadObject, without the listing cache,
        whose entries may predate a change by another client. A key that is
        only a prefix of other keys has no object, as when reading.

        Args:
            path: S3 path (s3://bucket/key) with a key, normalized as
                ``open()`` normalizes it, or an ``S3Path``, whose key is looked
                up as it is.
            lookup_kwargs: The lookup parameters (see :meth:`S3Core.authorization_params`)
                to send with the request.

        Returns:
            True if an object exists at the path.
        """
        s3_path = self._lookup_path(path)
        return self._head_object(s3_path, refresh=True, lookup_kwargs=lookup_kwargs) is not None

    def open(
        self,
        path: Any,
        mode: str = "rb",
        block_size: int | None = None,
        cache_options: dict[Any, Any] | None = None,
        compression: str | None = None,
        **kwargs,
    ) -> Any:
        """Open a file, as fsspec's ``open()`` does.

        The path is converted once, as the lookups convert it (see
        :meth:`_lookup_path`): ``s3://bucket/dir/`` opens the object ``dir``,
        and an ``S3Path`` its key as written, such as the folder marker
        ``dir/``. The file names the path by ``str()`` of it (see
        :class:`S3File`). With ``compression``, a binary file is returned as
        an :class:`S3CompressedFile`, whose close also closes the file of the
        object, so that a written file is committed when it is closed, or,
        in a transaction, can be committed afterwards. fsspec's ``open()``
        returns the stream of the codec, whose close leaves that file open.
        A text file wraps it, as in fsspec.

        Args:
            path: S3 path (s3://bucket/key), or an ``S3Path``.
            mode: The mode, as in fsspec's ``open()``.
            block_size: The block size, as in fsspec's ``open()``.
            cache_options: The options of the cache, as in fsspec's ``open()``.
            compression: A codec of fsspec, or ``"infer"`` to infer it from
                the extension of the key.
            **kwargs: The other arguments of ``open()``, and ``encoding``,
                ``errors`` and ``newline`` of a text file.

        Returns:
            The file.

        Raises:
            ValueError: If the path is not an S3 path, or the codec is not
                one of fsspec.
        """
        s3_path = self._lookup_path(path)
        if "b" not in mode:
            # As fsspec's open() wraps the binary file.
            mode = mode.replace("t", "") + "b"
            text_kwargs = {
                k: kwargs.pop(k) for k in ("encoding", "errors", "newline") if k in kwargs
            }
            return TextIOWrapper(
                self.open(
                    s3_path,
                    mode,
                    block_size=block_size,
                    cache_options=cache_options,
                    compression=compression,
                    **kwargs,
                ),
                **text_kwargs,
            )
        codec = get_compression(s3_path.key or "", compression) if compression is not None else None
        file = self._open_path(
            s3_path, mode, block_size=block_size, cache_options=cache_options, **kwargs
        )
        return S3CompressedFile.open(file, codec) if codec is not None else file

    def _open_path(self, path: S3Path, mode: str, **kwargs) -> S3File:
        """Open a binary file of a converted path as ``open()`` does.

        The file is opened by the bucket, key and version of the path, and a
        file written in a transaction of the filesystem joins it.

        Args:
            path: The path, as converted.
            mode: A binary mode of ``open()``.
            **kwargs: The other arguments of ``open()``, except
                ``compression``.

        Returns:
            The file.
        """
        autocommit = kwargs.pop("autocommit", not self._intrans)
        file = self._open(path, mode=mode, autocommit=autocommit, **kwargs)
        if not autocommit and "r" not in mode:
            self.transaction.files.append(file)
        return file

    def _open(
        self,
        path: str | S3Path,
        mode: str = "rb",
        block_size: int | None = None,
        cache_type: str | None = None,
        autocommit: bool = True,
        cache_options: dict[Any, Any] | None = None,
        **kwargs,
    ) -> S3File:
        # The file takes the defaults of the filesystem for the arguments
        # that are None. It creates its own executor, which it shuts down when
        # it closes, so that an executor given to open() raises TypeError.
        return S3File(
            self,
            path,
            mode,
            executor=None,
            block_size=block_size,
            cache_type=cache_type,
            autocommit=autocommit,
            cache_options=cache_options,
            **kwargs,
        )


# The parameters of the encryption of a written object, kept from an appended
# object as a whole.
_ENCRYPTION_PARAMS = frozenset(
    [
        "ServerSideEncryption",
        "SSEKMSKeyId",
        "SSEKMSEncryptionContext",
        "BucketKeyEnabled",
        "SSECustomerAlgorithm",
        "SSECustomerKey",
        "SSECustomerKeyMD5",
    ]
)
# The object lock of an appended object, which the rewritten object does not
# keep.
_OBJECT_LOCK_PARAMS = frozenset(
    ["ObjectLockMode", "ObjectLockRetainUntilDate", "ObjectLockLegalHoldStatus"]
)


@dataclass
class S3FileTarget:
    """The object that a file reads or writes, resolved when it is opened.

    In read mode, the object is looked up, possibly in the listing cache, and
    the reads are made conditional on its ETag (``IfMatch``), unless the
    caller gives ``IfMatch``; a read that fails on the ETag looked up evicts
    the cached entry. In append mode, an existing
    object is looked up; one smaller than
    ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` is also read, so that the file
    rewrites it from its buffer, and a larger one is copied by the file as the
    first parts of a multipart upload. In
    exclusive-create mode, the object must not exist, and the upload is
    committed with ``IfNoneMatch="*"``.

    Attributes:
        path: The path of the file. A version that is read is carried in the
            path as a ``?versionId=`` suffix, so that a reopened file reads
            the same version.
        bucket: The bucket of the object.
        key: The key of the object.
        version_id: The version that is read, if any.
        request_kwargs: The parameters of the S3 requests of the file, with
            the conditions above and, in append mode, the attributes of the
            existing object that the request parameters (those of the call
            and of the filesystem) do not give, which the rewritten object
            keeps: its system-defined and user-defined metadata, storage
            class, and encryption, unless they give any encryption
            parameter. Its object lock is not kept.
        details: The object that is read or appended, or an empty dictionary.
        size: The size of the object that is read, if known.
        appended: The existing object in append mode, if any.
        append_data: The data of an appended object that the file rewrites
            from its buffer, if any, until the file has written it into its
            buffer.
        if_match_from_lookup: Whether the reads are conditioned with
            ``IfMatch`` on the ETag of the object looked up for reading,
            possibly in the listing cache, rather than on the caller's
            condition or none.
    """

    path: str
    bucket: str
    key: str
    version_id: str | None
    # Left out of the representation, which logs may show: the parameters
    # can hold a customer-provided key (SSECustomerKey), and the data is
    # the buffered content of the object.
    request_kwargs: dict[str, Any] = field(repr=False)
    details: S3Object | dict[str, Any] = field(default_factory=dict)
    size: int | None = None
    appended: S3Object | None = None
    append_data: bytes | None = field(default=None, repr=False)
    if_match_from_lookup: bool = False
    # The commit requests of the write session counted when the cache of the
    # path was last invalidated after a commit (see commit()).
    _invalidated_commit_attempts: int = field(default=0, init=False, repr=False, compare=False)
    # Whether an abort may have changed the listings above the upload since
    # they were last invalidated (see abort()).
    _abort_listings_stale: bool = field(default=False, init=False, repr=False, compare=False)

    @classmethod
    def resolve(
        cls,
        fs: S3FileSystem,
        path: str | S3Path,
        mode: str,
        *,
        block_size: int,
        version_id: str | None = None,
        size: int | None = None,
        request_kwargs: Mapping[str, Any] | None = None,
    ) -> S3FileTarget:
        """Validate the arguments of a file and look up its object.

        Sends the lookup requests of the mode, which block.

        Args:
            fs: The filesystem that the file belongs to.
            path: S3 path (s3://bucket/key) of the file, or an ``S3Path``,
                whose bucket, key and version are used as they are, such as
                a key that a listing returns, and which is looked up by them.
                The path of the file is then the string of the ``S3Path``.
            mode: The file mode: ``rb``, ``wb``, ``ab``, or ``xb``.
            block_size: The block size of the file.
            version_id: The version ID to read. Must match the version ID in
                the path if both are given. A version cannot be given, in
                either form, for writing or appending.
            size: The size of the object to read, if known.
            request_kwargs: The parameters of the S3 requests of the file,
                which take precedence over the ``s3_additional_kwargs`` of
                the filesystem; a merged copy is kept. When reading, a
                non-empty ``VersionId`` among them names the version to read,
                as ``version_id`` does, and must match ``version_id`` and the
                version ID in the path if they are given; the write requests
                drop it.

        Returns:
            The resolved target.

        Raises:
            FileExistsError: If an object exists at the path in
                exclusive-create mode.
            FileNotFoundError: If no object exists at the path when reading,
                including when the path is a prefix.
            NotImplementedError: If the mode is not supported. Raised before
                any request.
            ValueError: If the path has no key, the version IDs do not match,
                a version is given for writing, or the block size is not
                between ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE`` for writing.
        """
        if mode not in {"rb", "wb", "ab", "xb"}:
            # As fsspec's file initializer rejects it, but before the lookups.
            raise NotImplementedError("File mode not supported")
        # A new dictionary, so that neither the caller's nor the filesystem's
        # is modified.
        kwargs: dict[str, Any] = {**fs.s3_additional_kwargs, **(request_kwargs or {})}
        # The path as it is looked up: by its bucket, key and version, as the
        # entry of the filesystem converts it. A path string is the key as
        # written; open() passes the path as converted for a lookup.
        s3_path = fs._written_path(path)
        target = s3_path
        path = str(s3_path)
        path_version_id = s3_path.version_id
        if not s3_path.key:
            raise ValueError("The path does not contain a key.")
        if version_id and path_version_id:
            if version_id != path_version_id:
                raise ValueError(
                    f"The version_id: {version_id} specified in the argument and "
                    f"the version_id: {path_version_id} specified in the path do not match."
                )
        elif path_version_id:
            version_id = path_version_id
        requested_version_id = kwargs.get("VersionId")
        if requested_version_id and "r" in mode:
            # A VersionId parameter names the version to read as version_id
            # does, so that the lookup sizes the version that the reads get.
            # It stays among the parameters, which a reopened file is given
            # again. The write requests do not accept it and drop it, and an
            # empty one is sent as given, as cat_file() sends it.
            if version_id and requested_version_id != version_id:
                raise ValueError(
                    f"The VersionId: {requested_version_id} specified in the parameters and "
                    f"the version_id: {version_id} specified in the argument or the path "
                    "do not match."
                )
            version_id = requested_version_id
        if version_id and "r" not in mode:
            raise ValueError("Cannot write to the file with the version specified.")
        if version_id and not path_version_id:
            # Carry the version in the path, as with the ?versionId= suffix,
            # so that a reopened (e.g., unpickled) file reads the same version.
            path = f"{path}?versionId={version_id}"
        if version_id:
            # A version is looked up by its bucket, key and version, without
            # parsing the path again.
            target = s3_path.with_version_id(version_id)
        if "r" not in mode:
            # When writing, every full block is uploaded as a part of a
            # multipart upload.
            fs.core.check_block_size(block_size)

        details: S3Object | dict[str, Any] = {}
        appended: S3Object | None = None
        append_data: bytes | None = None
        if_match_from_lookup = False
        # The lookups need the parameters of the file on which their
        # authorization depends, such as the customer-provided key.
        lookup_kwargs = fs.core.authorization_params(kwargs)
        if "r" in mode:
            # Looked up here; the base class initializer of a file would
            # otherwise take the size from the latest version of the object.
            info = fs._info_entry(target, version_id=version_id, **lookup_kwargs)
            if info.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
                # A prefix has no object to read.
                raise FileNotFoundError(path)
            if fs.version_aware and not version_id and requested_version_id is None:
                # Pin the version observed at open time so that reads are
                # consistent even if the object is overwritten. info() heads
                # the object when the cached entry carries no version. An
                # empty VersionId parameter is sent instead, as given.
                version_id = info.get("version_id")
                if version_id:
                    # Carried in the path as an explicit version is, so that
                    # the methods of the file use it too.
                    path = f"{path}?versionId={version_id}"
            if etag := info.get("etag"):
                # A caller's condition is sent as given, so that a read of
                # another object fails as S3 answers it (412).
                kwargs.setdefault("IfMatch", etag)
                if_match_from_lookup = kwargs["IfMatch"] == etag
            details = info.copy()
            if size is None:
                size = info.get("size")
        elif "a" in mode:
            # The rewritten object keeps the metadata of the existing one,
            # which a cached listing entry lacks, so look up the object.
            with contextlib.suppress(FileNotFoundError):
                # A copy, whose metadata the file sends.
                appended = fs._info_entry(target, refresh=True, **lookup_kwargs).copy()
            if (
                appended is not None
                and appended.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
            ):
                # A prefix has no object to append to, as when reading.
                appended = None
            if appended is not None:
                etag = appended.get("etag")
                if appended.get("size", 0) < fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE:
                    # Too small to be a part of a multipart upload: rewritten
                    # from the buffer. Only the lookup parameters, and the
                    # condition on the object looked up, are sent, so that
                    # the whole object is read, and an object replaced since
                    # is not.
                    condition = {"IfMatch": etag} if etag else {}
                    # A 412 shows that the entry just cached is stale.
                    with fs._evicting_stale(s3_path, if_match_from_lookup=bool(etag)):
                        append_data = fs.cat_file(target, **condition, **lookup_kwargs)
                # The attributes of the object looked up are kept where the
                # caller gives none: the encryption as a whole, so that its
                # fields are not combined with another encryption, and
                # without the object lock, which the caller sets.
                inherited = appended.to_api_repr()
                if _ENCRYPTION_PARAMS.intersection(kwargs):
                    inherited = {k: v for k, v in inherited.items() if k not in _ENCRYPTION_PARAMS}
                for k, v in inherited.items():
                    if k not in _OBJECT_LOCK_PARAMS:
                        kwargs.setdefault(k, v)
                # The part copies read the object looked up, with the
                # parameters that authorize the access to it under the names
                # of the copy source; a caller's values are kept.
                copy_source = fs.core.copy_from_source_params(lookup_kwargs)
                if etag:
                    copy_source["CopySourceIfMatch"] = etag
                for k, v in copy_source.items():
                    kwargs.setdefault(k, v)
                # Another copy, apart from the metadata that is sent.
                details = appended.copy()
        elif "x" in mode:
            # Checked up front so that no data is uploaded for an existing
            # object, and on commit with IfNoneMatch for one created since.
            if fs._object_exists(target, lookup_kwargs):
                raise FileExistsError(path)
            kwargs.update({"IfNoneMatch": "*"})
        return cls(
            path=path,
            bucket=s3_path.bucket,
            key=s3_path.key,
            version_id=version_id,
            request_kwargs=kwargs,
            details=details,
            size=size,
            appended=appended,
            append_data=append_data,
            if_match_from_lookup=if_match_from_lookup,
        )

    def read_ranges(
        self, start: int, end: int, block_size: int, max_workers: int
    ) -> list[tuple[int, int]]:
        """Split a byte range of the object that is read into the ranges of its requests.

        The range is clamped to the size of the object, since fsspec caches
        may request a range that is empty or reaches past the end of the
        object. It is read in one range if the block size is not positive,
        ``max_workers`` is 1, or the range is no larger than a block, and
        otherwise in ranges of the block size, the last of them shorter if
        needed.

        Args:
            start: The offset of the first byte to read.
            end: The offset to stop reading at (exclusive).
            block_size: The block size of the file.
            max_workers: The number of parallel requests of the file.

        Returns:
            The ranges, each with an exclusive end, in order; empty if the
            clamped range is empty.
        """
        if self.size is not None:
            end = min(end, self.size)
        if start >= end:
            return []
        if block_size <= 0 or max_workers <= 1 or end - start <= block_size:
            return [(start, end)]
        return [(offset, min(offset + block_size, end)) for offset in range(start, end, block_size)]

    def read_range(self, fs: S3FileSystem, core: S3Core, range_: tuple[int, int], /) -> bytes:
        """Read a byte range of the object with GetObject unless the read has been stopped.

        A range that waited behind other requests checks the stop scopes of
        its context when it starts, since the retry stop does not cover the
        first attempt. A range that finds the object missing, or replaced
        since the ETag of its condition was looked up, evicts the cached
        entries of the object in the thread that reads it, so that the next
        open looks it up again, also when another range has failed first or
        the read has been cancelled.

        Args:
            fs: The filesystem, which caches the object.
            core: The core that sends the request, whose ``request_kwargs``
                carry the parameters of the read, such as the conditions of
                a file (see :meth:`S3File._request_core`).
            range_: The range, with an exclusive end.

        Returns:
            The bytes of the range.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        path = S3Path(self.bucket, self.key, self.version_id)
        raise_if_stopped(f"read {path.uri}")
        with fs._evicting_stale(path, self.if_match_from_lookup):
            return core.get_object(path, range_)

    def write_session(
        self, core: S3Core, executor: S3Executor, *, block_size: int, max_workers: int
    ) -> S3WriteSession:
        """Create the session of a write of the object, without sending any request.

        A target creates the session of one file: :meth:`commit` and
        :meth:`abort` take that session, and the target records which of its
        commits have invalidated the cache, which a new session starts over.

        Args:
            core: The core of the filesystem, which sends the requests.
            executor: The executor of the creation and part requests.
            block_size: The block size of the file.
            max_workers: The number of part requests of the file in flight.

        Returns:
            The session, whose requests inherit the mapping of
            ``request_kwargs``, read when each request is sent; a mapping
            assigned to ``request_kwargs`` later is not read.

        Raises:
            ValueError: If the target names a version, which a write cannot
                replace, or the block size is invalid.
        """
        self._invalidated_commit_attempts = 0
        return S3WriteSession(
            core,
            S3Path(self.bucket, self.key, self.version_id),
            executor,
            block_size=block_size,
            max_workers=max_workers,
            request_kwargs=self.request_kwargs,
        )

    def iter_append_copies(
        self, session: S3WriteSession
    ) -> Iterator[tuple[int, tuple[int, int] | None]]:
        """Plan the part copies of the appended object, which lead the multipart upload.

        For an appended object that the file copies, which :meth:`resolve`
        leaves without ``append_data``; one that it reads into
        ``append_data`` is rewritten from the buffer of the file instead.

        Args:
            session: The session of the write, which plans and numbers the
                parts.

        Yields:
            The part number and the source range of each copy, with an
            exclusive end, or None to copy an object that fits in one part
            whole. Nothing if no object is appended.
        """
        size = self.appended.get("size", 0) if self.appended is not None else 0
        parts = list(session.iter_copy_parts(size))
        # An object planned as one part is copied whole.
        whole_source = len(parts) == 1
        for part_number, range_ in parts:
            yield part_number, None if whole_source else range_

    def commit(
        self,
        fs: S3FileSystem,
        session: S3WriteSession,
        buffer: BytesIO | None,
        on_failure: Callable[[], None] | None = None,
    ) -> None:
        """Commit a write of the object whose final flush has prepared its data.

        Sends the buffered data with PutObject if the write started no
        multipart upload, and otherwise completes the upload (see
        :meth:`S3WriteSession.commit`). A failure that shows a cached entry
        to be stale evicts it before ``on_failure`` runs, and again once it
        has run, for an entry cached meanwhile. A commit reserved with
        :meth:`S3WriteSession.reserve_commit` that the failure kept from
        taking its reservation, such as a failed read of the buffer, is
        withdrawn. Once a commit
        request has started to be sent since the last invalidation, the
        cache of the path is invalidated last, also when the request fails,
        since a request whose response is lost may have committed the
        object, and a rejected conditional write shows that an object exists.

        Args:
            fs: The filesystem, which caches the object.
            session: The session of the write.
            buffer: The written data that no part has uploaded, or None.
                The data of a multipart upload is in its parts.
            on_failure: Run after a failure of the commit, before the error
                is raised, such as the abort of the multipart upload.
        """
        path = S3Path(self.bucket, self.key)
        try:
            # Evicts again after the cleanup, for an entry cached meanwhile.
            with fs._evicting_stale(path):
                try:
                    # Evicts before the cleanup, which an interrupt may end.
                    with fs._evicting_stale(path):
                        body = None
                        if buffer is not None and not session.multipart:
                            # None without data, which writes an empty object as well.
                            body = buffer.getvalue() or None
                        session.commit(body)
                except BaseException:
                    session.withdraw_commit()
                    if on_failure is not None:
                        on_failure()
                    raise
        finally:
            if session.commit_attempts != self._invalidated_commit_attempts:
                # A commit refused, stopped, or ended by a failed part before
                # its request leaves the object as it was. Recorded after the
                # invalidation, so that a later commit invalidates again if
                # an interrupt stopped it.
                fs._invalidate(path)
                self._invalidated_commit_attempts = session.commit_attempts

    def abort(self, fs: S3FileSystem, session: S3WriteSession, abort: Callable[[], None]) -> None:
        """Abort a write of the object, and invalidate the cached listings that the abort changes.

        A failure of the abort that reaches this method, and that shows a
        cached entry to be stale, evicts it. The listings above a multipart
        upload of a directory bucket are invalidated unless the write is
        committed instead, or was already discarded and its listings
        invalidated since, as the abort then sends nothing; an interrupt of
        that invalidation leaves it to the next abort.

        Args:
            fs: The filesystem, which caches the object.
            session: The session of the write.
            abort: The abort of the session to run:
                :meth:`S3WriteSession.abort`, or
                :meth:`S3WriteSession.abort_or_log`.
        """
        path = S3Path(self.bucket, self.key)
        if session.multipart and session.state is not S3WriteState.ABORTED:
            self._abort_listings_stale = True
        try:
            with fs._evicting_stale(path):
                abort()
        finally:
            self.invalidate_aborted_listings(fs, session)

    def invalidate_aborted_listings(self, fs: S3FileSystem, session: S3WriteSession) -> None:
        """Invalidate the listings that an abort of the write changed, unless done since.

        Args:
            fs: The filesystem, which caches the listings.
            session: The session of the write.
        """
        if self._abort_listings_stale and session.state not in (
            S3WriteState.COMMITTING,
            S3WriteState.COMMITTED,
        ):
            fs._invalidate_upload_listings(S3Path(self.bucket, self.key))
            self._abort_listings_stale = False


class S3File(AbstractBufferedFile):
    """A buffered file object for reading and writing an S3 object.

    Instances are returned by ``S3FileSystem.open()``.
    """

    fs: S3FileSystem
    buffer: BytesIO | None
    # Whether a flush uploads the buffer, and whether a write during a
    # garbage collection was refused or interrupted, which the next flush
    # discards (see write()).
    _flushing = False
    _collected_write_failed = False
    # Whether a flush, commit, or discard of the file runs in this thread,
    # which a garbage collection may interrupt (see close()).
    _operating = False

    def __init__(
        self,
        fs: S3FileSystem,
        path: str | S3Path,
        mode: str = "rb",
        version_id: str | None = None,
        max_workers: int | None = None,
        executor: S3Executor | None = None,
        block_size: int | None = None,
        cache_type: str | None = None,
        autocommit: bool = True,
        cache_options: dict[Any, Any] | None = None,
        size: int | None = None,
        s3_additional_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """Initialize the file for the path and mode.

        In read mode, the object is looked up with ``info()``, which can
        answer from the listing cache, and the reads are made conditional on
        its ETag (``IfMatch``), unless ``IfMatch`` is given; a read that fails
        on the ETag looked up evicts the cached entry, so that a file opened
        afterwards looks the object up again. In append mode, an
        existing object smaller than ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` is
        read into the write buffer; a larger one is copied with
        ``UploadPartCopy`` as the first parts of a multipart upload, whatever
        the block size. In exclusive-create mode, the object must not exist
        when the file is opened, and the upload is committed with
        ``IfNoneMatch="*"`` so that it does not replace an object created in
        the meantime.

        Args:
            fs: The filesystem that the file belongs to.
            path: S3 path (s3://bucket/key) of the file, or an ``S3Path``
                (see :meth:`S3FileTarget.resolve`).
            mode: The file mode: ``rb``, ``wb``, ``ab``, or ``xb``.
            version_id: The version ID to read. Must match the version ID in
                the path, and a non-empty ``VersionId`` parameter, if they are
                given. A version cannot be given, as an argument or in the
                path, for writing or appending.
            max_workers: The number of parallel requests of the file: range
                reads, part copies, and part uploads. A write keeps at most
                ``max_workers`` parts, including the part copies of an append,
                in flight, waiting for one of them to finish before it submits
                another. If None, the ``max_workers`` of the filesystem.
            executor: The executor for parallel operations, which the file
                shuts down when it closes. If None, one on the request pool of
                the filesystem (``fs._create_executor()``).
            block_size: The block size for reads and writes. If None, the
                ``default_block_size`` of the filesystem. Must be between
                ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE``, inclusive, unless
                reading. A read with a block size that is not positive reads
                each range that its cache requests in one request, and the
                ``"bytes"`` and ``"readahead"`` caches read ahead nothing;
                the ``"blockcache"``, ``"mmap"``, and ``"background"`` caches
                need a positive block size.
            cache_type: The fsspec cache type for reads; see
                ``S3FileSystem.__init__()``. If None, the
                ``default_cache_type`` of the filesystem.
            autocommit: Whether to commit the written data when the file is
                closed. If False, :meth:`commit` must be called.
            cache_options: Options for the fsspec cache.
            size: The size of the object, if known. Passed to
                ``fsspec.spec.AbstractBufferedFile``.
            s3_additional_kwargs: Additional parameters for the S3 requests of
                the file, such as ``ContentType`` or ``RequestPayer``, which
                take precedence over the ``s3_additional_kwargs`` of the
                filesystem. Each request receives those that its operation
                accepts.
            **kwargs: Additional parameters for the S3 requests of the file,
                which take precedence over ``s3_additional_kwargs``.

        Raises:
            FileExistsError: If an object exists at the path in
                exclusive-create mode.
            FileNotFoundError: If no object exists at the path when reading,
                including when the path is a prefix.
            NotImplementedError: If the mode is not supported. Raised before
                any request.
            ValueError: If the path has no key, the version IDs do not match,
                a version is given for writing, or the block size is not
                between ``S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE`` for writing, or
                ``max_workers`` is not positive.
        """
        if max_workers is None:
            max_workers = fs.max_workers
        if max_workers <= 0:
            raise ValueError("max_workers must be greater than 0")
        if block_size is None:
            block_size = fs.default_block_size
        if cache_type is None:
            cache_type = fs.default_cache_type
        # The process that opened the file; a forked child rejects it.
        self._pid = os.getpid()
        self.max_workers = max_workers
        # The arguments are validated, and the objects looked up, before the
        # base class initializer: a file that fails here is never opened, so
        # its garbage collection does not close (flush and commit) it.
        target = S3FileTarget.resolve(
            fs,
            path,
            mode,
            block_size=block_size,
            version_id=version_id,
            size=size,
            request_kwargs={**(s3_additional_kwargs or {}), **kwargs},
        )
        self.bucket = target.bucket
        self.key = target.key
        self.version_id: str | None = target.version_id
        self.s3_additional_kwargs: dict[str, Any] = target.request_kwargs
        self._details: S3Object | dict[str, Any] = target.details
        # The object that the file reads or writes, which splits and sends
        # the range reads, and commits and aborts the write.
        self._target = target

        self._executor: S3Executor = executor or fs._create_executor(max_workers=max_workers)
        # The requests and the state of the write; None when reading.
        self._session: S3WriteSession | None = None
        if mode != "rb":
            self._session = target.write_session(
                fs.core, self._executor, block_size=block_size, max_workers=max_workers
            )
        negative_read_block = mode == "rb" and isinstance(block_size, int) and block_size < 0
        super().__init__(
            fs=fs,
            path=target.path,
            mode=mode,
            # The cache of a negative block size reads ahead nothing, as that
            # of 0: fsspec's caches, such as "bytes" and "readahead", would read
            # short or divide by zero. fsspec replaces "default" and None.
            block_size=0 if negative_read_block else block_size,
            autocommit=autocommit,
            cache_type=cache_type,
            cache_options=cache_options,
            size=target.size,
            # Kept as ``self.kwargs``, which fsspec passes to open() when it
            # reopens the file (e.g., when it is unpickled): the parameters
            # of the requests, including the condition on the object looked
            # up, so that the reopened file reads the same object or fails.
            **(target.request_kwargs if mode == "rb" else {}),
        )
        if negative_read_block:
            # Kept for the reads that take the block size as their length,
            # such as fsspec's readline(), which reads the rest with it.
            self.blocksize = block_size

        self.append_block = False
        if target.appended is not None:
            if target.append_data is not None:
                try:
                    self.write(target.append_data)
                except BaseException:
                    # Also for an interrupt on entry to the write, which would
                    # leave an empty buffer that the close of the file, at its
                    # finalization, commits in place of the object.
                    self._close_without_commit()
                    raise
                # Not kept twice while the file is open: the target is.
                target.append_data = None
            else:
                # Copied with UploadPartCopy as the leading part(s).
                self.append_block = True
            self.loc = target.appended.get("size", 0)

    @property
    def _s3_path(self) -> S3Path:
        """The bucket, key and version of the object that the file reads or writes."""
        return S3Path(self.bucket, self.key, self.version_id)

    def _request_core(self) -> S3Core:
        """Return the core that sends the requests of the file with its parameters as they are now.

        The parameters in ``s3_additional_kwargs`` are the ``request_kwargs``
        of a copy of the filesystem's core, so that each request receives
        those that its operation accepts, under the fields that it sets,
        such as the ``Range`` of a read or the ``VersionId`` of a file with
        a version (see :meth:`S3Core.with_request_kwargs`).

        Returns:
            The copy of the core.
        """
        core = self.fs.core
        return core.with_request_kwargs({**core.request_kwargs, **self.s3_additional_kwargs})

    @override
    def __reduce__(self) -> tuple[Any, ...]:
        """Reopen the file, when it is unpickled, as a file of the same class.

        As fsspec's file does, but the file is reopened by its class, with
        its filesystem and ``max_workers``, instead of by the ``open()`` of
        its filesystem, which would return an ``S3File`` for any subclass.
        The reopened file reads the same object (see
        :meth:`S3FileTarget.resolve`) from the same position, with the same
        block size and parameters, and with the cache type as fsspec takes
        it from the cache, without the cache options: ``"none"`` for a cache
        that evaluates as false, such as a ``"bytes"`` cache that holds no
        data yet. The parameters of the file take precedence over the
        ``s3_additional_kwargs`` of the filesystem that reopens it, as when it
        was opened.

        Returns:
            The reopening function and its arguments.

        Raises:
            RuntimeError: If the file is open for writing.
        """
        if self.mode != "rb":
            raise RuntimeError("Pickling a writeable file is not supported")
        options = {
            "block_size": self.blocksize,
            "cache_type": self.cache.name if self.cache else "none",
            "size": self.size,
            "max_workers": self.max_workers,
        }
        return type(self)._reopen, (self.fs, self._s3_path, self.loc, options, self.kwargs)

    @classmethod
    def _reopen(
        cls,
        fs: S3FileSystem,
        path: str | S3Path,
        loc: int,
        options: dict[str, Any],
        kwargs: dict[str, Any],
    ) -> S3File:
        """Open a file for reading again, as :meth:`__reduce__` returns it.

        Args:
            fs: The filesystem of the file.
            path: The path of the file: its bucket, key and version, or, from
                a file pickled by an earlier version, its path string.
            loc: The position of the file.
            options: The block size, cache type, size, and ``max_workers`` of
                the file.
            kwargs: The parameters of the requests of the file.

        Returns:
            The file, at the position.
        """
        file = cls(fs, path, "rb", **options, **kwargs)
        if loc > 0:
            file.seek(loc)
        return file

    def close(self) -> None:
        """Close the file, flushing any written data, and shut down its executor.

        If the final flush of a file opened for writing, or fsspec's close
        around it, fails or is interrupted, the file is closed without
        committing it, as after a failed write, so that a later
        :meth:`commit` raises
        :class:`~pyathena.filesystem.s3_writer.S3WriteStateError`, unless
        the flush has committed it with ``autocommit``. A file
        whose write has been discarded, which an interrupt of
        :meth:`discard` can leave open, is closed without committing it, as
        :meth:`discard` closes it. In
        a forked child process, a file that the parent opened is only
        marked closed: its data is neither flushed nor committed, and its
        upload is not aborted, since they belong to the parent. Called by
        another finalizer while the cyclic garbage collector runs in this
        thread, such as that of a ``TextIOWrapper``, the file is closed in a
        new thread once the collection has ended (see :meth:`__del__`), or
        once a later close, commit, or discard in another thread starts it
        (see :meth:`_wait_for_close_or_start`), and this returns without
        waiting for it. A close during a collection that interrupted a flush, commit,
        or discard of the file in this thread is left to that operation, and
        one of a closed file does nothing then. A close handed over to
        another thread is waited for, except during a collection or in a
        thread of an :class:`S3ThreadPool`, where this returns without
        waiting.
        """
        if self._inherited():
            self.closed = True
            return
        if self.closed and S3File._in_collection():
            # Its close, if any, runs outside the collection, whose thread may
            # hold the lock of its executor that a shutdown takes.
            return
        if not self.closed and S3File._in_collection():
            if self._flushing or self._operating:
                # The flush, commit, or discard that the collection
                # interrupted owns the file, which a close in another thread
                # would close meanwhile.
                return
            self._close_later()
            return
        if self._wait_for_close_later():
            self._close()

    def _close(self) -> None:
        """Close the file in this thread, flushing any written data, and shut down its executor.

        A file that is still open after an interrupt stopped :meth:`discard`
        once the write was discarded is closed without committing it: the
        discard runs again, logging a failure of the abort instead of raising
        it. A file that is closed already is not waited for again: an
        interrupt may have stopped the wait for its running requests.
        """
        session = self._session
        if (
            not self.closed
            and session is not None
            and session.state
            in (S3WriteState.ABORTING, S3WriteState.ABORTED, S3WriteState.ABORT_FAILED)
        ):
            self._discard_write(log_abort_failure=True)
            return
        if self.closed:
            # Closed without committing it, or closed already: an interrupt
            # may have stopped the wait for its running requests, which this
            # does not repeat, or the invalidation of the listings after its
            # abort.
            self._executor.shutdown(wait=False)
            if session is not None and session.state is S3WriteState.ABORTED:
                # Not while an abort runs, such as one that a collection
                # interrupted in this thread, which invalidates them itself.
                self._target.invalidate_aborted_listings(self.fs, session)
            return
        flushed = False
        try:
            super().close()
            flushed = True
        except BaseException:
            if self._session is not None:
                # fsspec marks the file closed also when the close fails or
                # is interrupted, so that commit() would skip the close and
                # commit the write without the data that the final flush did
                # not upload. Also for an interrupt outside the cleanup of the
                # steps of the flush, and around the flush.
                self._close_without_commit()
            raise
        finally:
            # The executor is shut down even if the final flush fails. The
            # abort of a failed one has waited for the running parts, unless
            # an interrupt stopped that wait, which this does not repeat; the
            # range reads of a file opened for reading are waited for.
            self._executor.shutdown(wait=flushed or self._session is None)

    def __del__(self) -> None:
        """Close the file when it is finalized without having been closed.

        A file whose last reference is dropped in a user thread is closed
        here. A file that the cyclic garbage collector finalizes, or that is
        finalized in a thread of an :class:`S3ThreadPool`, is closed in a new
        thread instead, since a wait here could last forever (T1): the
        requests of the file may be queued behind this thread or include the
        one that runs the collection, and this thread may hold a lock that
        the close takes. During a collection, the thread starts once the
        collection has ended, after the other finalizers of the collection,
        such as that of a ``TextIOWrapper``, have written to the file,
        unless a waiter in another thread starts it first (see
        :meth:`_wait_for_close_or_start`).
        """
        if getattr(self, "closed", True) or self._inherited():
            # The upload of a file inherited across a fork is the parent's.
            return
        if S3ThreadPool.in_pool_thread():
            self._close_later()
        else:
            # Hands the close over itself during a collection.
            self.close()

    @staticmethod
    def _track_collection(phase: str, info: dict[str, int]) -> None:
        """Record whether the cyclic garbage collector runs in this thread.

        Registered in ``gc.callbacks``, which the collector calls in the
        thread that runs it. When the collection stops, the closes that it
        handed over start.

        Args:
            phase: ``"start"`` or ``"stop"``.
            info: The details of the collection, which are not used.
        """
        _collecting.active = phase == "start"
        pending = getattr(_collecting, "pending", None)
        if not _collecting.active and pending:
            _collecting.pending = []
            for file, complete in pending:
                file._start_close(complete)

    @staticmethod
    def _in_collection() -> bool:
        """Whether the cyclic garbage collector runs in this thread.

        Returns:
            True while a collection runs in the calling thread.
        """
        return getattr(_collecting, "active", False)

    def _close_later(self) -> None:
        """Close the file in a new thread, once.

        The written data is copied first: the collector finalizes every
        object that it found unreachable before it checks whether a
        finalizer has made it reachable again, and finalizing the buffer
        closes it. If the buffer is already closed, the data is incomplete,
        so the write is discarded instead of committed. During a collection,
        the thread starts once the collection has ended, so that the other
        finalizers of the collection can still write to the file, unless a
        waiter in another thread starts it first. The close
        is registered before the buffer is copied, with the attempts that
        claim it, so that a waiter can start a close that an interrupt kept
        from being started (see :meth:`_start_unclaimed_close`).
        """
        if getattr(self, "_close_claims", None) is not None:
            return
        # Built first, so that the state below is set without an interrupt
        # point in between; a close that a collection in the construction
        # handed over meanwhile is the one.
        closed_later = threading.Event()
        origin = threading.get_ident()
        if getattr(self, "_close_claims", None) is not None:
            return
        # The attempts to run the close, the first of which runs it (see
        # _close_collected).
        self._close_claims: list[object] = []
        self._close_origin = origin
        self._closed_later = closed_later
        _handed_over_closes[closed_later] = self
        complete = True
        if self.mode != "rb" and self.buffer is not None:
            if self.buffer.closed:
                complete = False
            else:
                buffer = BytesIO(self.buffer.getvalue())
                buffer.seek(self.buffer.tell())
                self.buffer = buffer
        if S3File._in_collection():
            if not hasattr(_collecting, "pending"):
                _collecting.pending = []
            _collecting.pending.append((self, complete))
        else:
            self._start_close(complete)

    def _start_close(self, complete: bool) -> None:
        """Start the close that :meth:`_close_later` handed over.

        The file is closed in a thread of the ``_thread`` module, since
        ``Thread.start()`` takes locks of the ``threading`` module, which this
        thread, in which a finalizer or the collector runs, may hold, and
        waits for the new thread, which may take another. The interpreter
        does not join such a thread, so an exit waits for the close instead
        (see :meth:`_wait_for_handed_over_closes`). The thread runs with an
        empty context, so that the stop scopes of the finalizing thread do
        not stop the requests of the file. During interpreter finalization,
        and once the exit has waited for the handed-over closes, the file is
        closed in this thread without starting one, since no thread started
        during finalization runs, and none started afterwards is waited for.
        No other thread runs requests then, and the pools take no more
        calls, so the close does not wait for a part queued behind it. If no
        thread can be started otherwise, the file is left unclosed rather
        than closed in this thread, where it could wait forever, until a
        later :meth:`close`, :meth:`commit`, or :meth:`discard` closes it
        (see :meth:`_wait_for_close_later`).

        Args:
            complete: Whether the written data is complete.
        """
        if self._inherited():
            # Handed over in the parent, which forked before the collection
            # ended. Its event, whose lock the fork may have copied held, is
            # left alone.
            self.closed = True
            return
        attempt = object()
        if sys.is_finalizing() or _handed_over_closes_waited:
            self._close_collected(complete, attempt)
            return
        try:
            _thread.start_new_thread(
                contextvars.Context().run, (self._close_collected, complete, attempt)
            )
        except Exception:
            # Such as RuntimeError, when no more threads can be started. A
            # claim of its own, as the thread may have started all the same.
            attempt = object()
            if not self._claim_close(attempt):
                # Another attempt runs the close.
                return
            # Published before the warning, which an interrupt can stop.
            self._unstarted_close: tuple[bool, object] | None = (complete, attempt)
            _handed_over_closes.pop(self._closed_later, None)
            # Wakes the callers that wait for it, which then close the file.
            self._closed_later.set()
            _logger.warning(
                f"s3://{self.bucket}/{self.key} was not closed, and no thread could be "
                "started to close it when it was finalized; a later close(), commit(), "
                "or discard() of the file closes it."
            )

    def _close_collected(self, complete: bool, attempt: object) -> None:
        """Close a finalized file, logging a failure instead of raising it.

        Runs once: the first attempt that claims the close runs it, and the
        others return.

        Args:
            complete: Whether the written data is complete. If not, the
                write is discarded instead of committed.
            attempt: The attempt that claims the close.
        """
        claims = self._close_claims
        try:
            if not self._claim_close(attempt):
                return
            self._closer_ident = threading.get_ident()
            if complete:
                self._close()
            else:
                _logger.warning(
                    f"s3://{self.bucket}/{self.key} was not closed, and its buffer was "
                    "finalized before it; its data was not committed."
                )
                self._close_without_commit()
            if getattr(self, "_discard_later", False):
                self.discard()
        except Exception:
            _logger.exception(f"Failed to close s3://{self.bucket}/{self.key}.")
        finally:
            if claims and claims[0] is attempt:
                self._end_close_later()

    def _claim_close(self, attempt: object) -> bool:
        """Claim the handed-over close for an attempt to run it.

        Args:
            attempt: The attempt, which claims the close again when it runs
                a close that it claimed earlier.

        Returns:
            Whether the attempt runs the close: it is the first to claim it.
        """
        self._close_claims.append(attempt)
        return self._close_claims[0] is attempt

    def _end_close_later(self) -> None:
        """Mark the close that :meth:`_close_later` handed over as ended."""
        _handed_over_closes.pop(self._closed_later, None)
        self._closed_later.set()

    def _start_unclaimed_close(self) -> None:
        """Start the handed-over close unless an attempt has claimed it.

        An interrupt can stop :meth:`_close_later`, or the start of the
        closes at the end of a collection, before the close is started;
        nothing would end it then. A close that is started again runs once
        (see :meth:`_close_collected`). The caller waits first for a close
        handed over in another thread, whose collection starts it once it
        ends: a later finalizer of that collection may still write to the
        file.
        """
        if not self._close_claims:
            # The data is incomplete if the collection has finalized the
            # buffer, which _close_later() did not copy.
            buffer = None if self.mode == "rb" else self.buffer
            self._start_close(not (buffer is not None and buffer.closed))

    @staticmethod
    def _wait_for_handed_over_closes() -> None:
        """Wait for the closes that run in threads of the ``_thread`` module.

        Registered with :mod:`atexit`, since the interpreter does not join
        these threads when it exits. Also waits for the closes that are
        handed over while it waits; later ones, such as in an exit handler
        that runs after it, are closed in the finalizing thread. A close
        that an interrupt kept from being started is started here.
        """
        global _handed_over_closes_waited
        while _handed_over_closes:
            for file in list(_handed_over_closes.values()):
                file._wait_for_close_or_start()
        _handed_over_closes_waited = True

    def _wait_for_close_later(self) -> bool:
        """Wait for a close that :meth:`_close_later` handed over to end.

        It is not waited for in the thread that runs it, during a
        collection, whose end starts it, or in a thread of an
        :class:`S3ThreadPool`, since it may wait for a request queued behind
        that thread. A close that an interrupt kept from being started is
        started here, and a close for which no thread could be started is
        run here instead, where it can be waited for.

        Returns:
            False if a handed-over close has not ended and cannot be waited
            for in this thread; otherwise True.
        """
        closed_later = getattr(self, "_closed_later", None)
        if closed_later is None or getattr(self, "_closer_ident", None) == threading.get_ident():
            return True
        unsafe = S3File._in_collection() or S3ThreadPool.in_pool_thread()
        if not closed_later.is_set():
            if unsafe:
                return False
            self._wait_for_close_or_start()
        if getattr(self, "_unstarted_close", None) is not None:
            if unsafe:
                return False
            complete, attempt = cast(tuple[bool, object], self._unstarted_close)
            self._close_collected(complete, attempt)
            # Kept until it has run, as an interrupt on entry to the call
            # leaves it to the next caller.
            self._unstarted_close = None
        return True

    def _wait_for_close_or_start(self) -> None:
        """Wait for the handed-over close to end, starting it if nothing does.

        A close handed over in this thread, outside a collection, is started
        at once unless an attempt has claimed it: the collection or the
        finalizer that handed it over has ended. One handed over in another
        thread is started once it is still unclaimed after a recheck, as its
        collection starts it when it ends (see
        :meth:`_start_unclaimed_close`).
        """
        closed_later = self._closed_later
        if getattr(self, "_close_origin", None) == threading.get_ident():
            self._start_unclaimed_close()
        while not closed_later.wait(_RECHECK_INTERVAL):
            self._start_unclaimed_close()

    def _raise_unless_closed_later(self) -> None:
        """Wait for a handed-over close to end, or raise if it cannot be waited for here.

        Raises:
            RuntimeError: If a close of the file was handed over to another
                thread and runs, and this is called during a collection or
                in a thread of an :class:`S3ThreadPool`.
        """
        if not self._wait_for_close_later():
            raise RuntimeError(
                f"s3://{self.bucket}/{self.key} is being closed in another thread, which "
                "cannot be waited for during a garbage collection or in a thread of an "
                "S3ThreadPool."
            )

    def read(self, length: int = -1) -> bytes:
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
        data: bytes = super().read(length)
        return data

    def flush(self, force: bool = False) -> None:
        """Upload the buffered data as a part once a block is full; ``force`` ends the writing.

        If the flush of a file opened for writing fails or is interrupted,
        the file is closed without committing it, as after a failed write. A
        flush without ``force`` after the final flush does nothing.

        Args:
            force: Whether this is the final flush, after which the file
                cannot be written: the remaining data is uploaded as parts,
                or kept for the PutObject of :meth:`commit` if no multipart
                upload was needed, and the file is committed if
                ``autocommit`` is set.

        Raises:
            BaseException: The error that stopped the flush, after which the
                file is closed without committing it.
            RuntimeError: In a forked child process of the process that
                opened the file.
            RuntimeError: Also with ``force`` during a garbage collection
                that interrupted a flush, commit, or discard of the file in
                this thread.
            ValueError: If the file is closed, or if ``force`` is given again
                after a forced flush; or, after which the file is closed
                without committing it, if a write during a garbage collection
                was refused or interrupted (see :meth:`write`).
        """
        self._check_process()
        if force:
            self._raise_if_operating_in_collection()
        if (
            not force
            and not self.closed
            # fsspec sets forced for a file opened for writing only.
            and (getattr(self, "forced", False) or S3File._in_collection())
        ):
            # The final flush has uploaded the buffer, which it keeps for
            # commit(). During a collection, see write(): the close that the
            # collection hands over uploads the buffered data.
            return
        if self._session is None or self.closed or (force and self.forced):
            # Nothing to upload, or fsspec raises ValueError, which leaves the
            # write unchanged.
            super().flush(force=force)
            return
        # Refuses the writes of a collection meanwhile (see write()).
        self._flushing = True
        try:
            if not self._collected_write_failed:
                super().flush(force=force)
            if self._collected_write_failed:
                raise ValueError(
                    f"s3://{self.bucket}/{self.key} was written during a garbage collection "
                    "that refused or interrupted the write; its write is discarded."
                )
        except BaseException:
            # Also for an interrupt outside the cleanup of the steps, such as
            # after a part was submitted and before fsspec reset the buffer,
            # which the next flush would upload again, or after fsspec marked
            # the flush forced and before it uploaded the rest of the data.
            self._close_without_commit()
            raise
        finally:
            self._flushing = False

    def _inherited(self) -> bool:
        """Whether this process is a forked child of the process that opened the file.

        Returns:
            True in a forked child process of the process that opened the
            file.
        """
        # Compared with the process ID, not a count that an at-fork hook
        # updates, since hooks registered before it may close the file.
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

    def write(self, data: bytes | bytearray | memoryview) -> int:
        """Write data to the buffer, uploading each full block as a part.

        If the write fails or is interrupted after it added data to the
        buffer, the file is closed without committing it, as after a failed
        flush. During a garbage collection in this thread, such as when the
        finalizer of a ``TextIOWrapper`` writes its remaining text, the data
        is only added to the buffer, which the close that the collection
        hands over uploads (see :meth:`close`), or the next write or flush
        outside a collection, unless the write cannot continue, which raises
        :class:`~pyathena.filesystem.s3_writer.S3WriteStateError`. If the
        collection runs while a flush of the file other than its final flush
        uploads the buffer, the data is refused, and that flush closes the
        file without committing it; so does the next flush after a
        write during a collection that is interrupted after it added data
        to the buffer.

        Args:
            data: The bytes to write.

        Returns:
            The number of bytes written.

        Raises:
            BaseException: The error of a request of the write that failed
                since the last write, or the error that stopped the write
                after it added data to the buffer, after which the file is
                closed without committing it.
            RuntimeError: In a forked child process of the process that
                opened the file.
            S3WriteStateError: If the write was committed while the file
                stayed open: by ``flush(force=True)`` with ``autocommit``, or
                by :meth:`commit` after ``flush(force=True)``; or discarded
                while it stayed open, as an interrupt of :meth:`discard` can
                leave it.
            ValueError: If the file is not open for writing, also after
                :meth:`discard` or a :meth:`commit` that closed it, if it
                was flushed with ``flush(force=True)`` and not committed, or
                if it is written during a garbage collection while a flush of
                the file uploads the buffer.
        """
        self._check_process()
        if self._session is None or self.closed:
            # fsspec raises ValueError.
            return cast(int, super().write(data))
        if S3File._in_collection():
            # The collection may run in a thread that holds the lock of the
            # write session, which the check and the upload of a part take,
            # and which is not reentrant.
            if self.forced:
                # fsspec raises ValueError.
                return cast(int, super().write(data))
            if self._session.state not in (
                S3WriteState.IDLE,
                S3WriteState.CREATING,
                S3WriteState.ACTIVE,
            ):
                # Read without the lock, which check() takes to raise.
                raise S3WriteStateError(
                    f"Cannot write: the write to s3://{self.bucket}/{self.key} has been "
                    f"committed, discarded, or has failed ({self._session.state.name})."
                )
            if self._flushing:
                # The flush reads the buffer from its position, and replaces
                # it once it has read it.
                self._collected_write_failed = True
                raise ValueError(
                    f"s3://{self.bucket}/{self.key} cannot be written during a garbage "
                    "collection while a flush of the file uploads its buffer."
                )
            buffer = cast(BytesIO, self.buffer)
            position = buffer.tell()
            try:
                buffered = buffer.write(data)
                self.loc += buffered
            except BaseException:
                if buffer.tell() != position:
                    # As below; discarded by the next flush, outside the
                    # collection, whose thread may hold the lock that the
                    # discard takes.
                    self._collected_write_failed = True
                raise
            return buffered
        try:
            with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                self._session.check()
        except BaseException:
            self._close_without_commit()
            raise
        buffer = cast(BytesIO, self.buffer)
        position = buffer.tell()
        try:
            written: int = super().write(data)
        except BaseException:
            if self.buffer is not buffer or buffer.tell() != position:
                # Also for an interrupt after fsspec added the data to the
                # buffer and before it counted the data, which the choice of
                # an upload reads, as tell().
                self._close_without_commit()
            raise
        return written

    def _close_without_commit(self) -> None:
        """Close the file without uploading the written data.

        Drops the buffered data, and discards the write (see
        :meth:`discard`), so that neither close() nor a deferred commit()
        uploads the data. An abort failure is logged instead of raised, so it
        does not mask the error that the caller is handling; the upload is
        then kept, so that :meth:`discard` can abort it. The executor is shut
        down here, as fsspec does not close a closed file again when it is
        garbage collected. In a forked child process of the process that
        opened the file, the buffered data is dropped and the file is marked
        closed, without aborting anything or shutting the executor down,
        since the upload is the parent's.
        """
        if self.buffer is None and getattr(self, "closed", False):
            return
        if not self._inherited() and self._session is not None:
            # Before the buffer is dropped, so that an interrupt from here on
            # leaves the write refusing its commit, not committable without
            # its data.
            self._session.begin_abort()
        self.buffer = None
        self.closed = True
        if self._inherited():
            return
        try:
            if self._wait_for_close_later():
                # The abort of discard(); the file is closed above, and its
                # executor shut down below.
                if (session := self._session) is not None:
                    # Logged outside the eviction, which the failure reaches
                    # first.
                    with session._logging_abort_failure():
                        self._target.abort(self.fs, session, session.abort)
            else:
                # The handed-over close, which cannot be waited for here,
                # discards the write once it ends.
                self._discard_later = True
        finally:
            # The abort has waited for the running parts, unless an interrupt
            # stopped that wait, which this does not repeat, or it cannot
            # wait here.
            self._executor.shutdown(wait=False)

    def _write_and_close(self, value: bytes | bytearray | memoryview) -> None:
        """Write the whole value and close the file.

        Unlike a ``with`` block, a failed write closes the file without
        committing it, so the existing object is left unchanged; the caller
        does so for an interrupt on entry, and a failed close is handled by
        :meth:`close`.

        Args:
            value: The bytes to write.
        """
        try:
            if isinstance(value, memoryview) and not value.c_contiguous:
                # The buffer of the file cannot write a non-contiguous memoryview.
                value = value.tobytes()
            self.write(value)
        except BaseException:
            self._close_without_commit()
            raise
        self.close()

    def _write_file_and_close(self, local: BinaryIO, callback: Callback) -> None:
        """Write the rest of a local file and close the file.

        Unlike a ``with`` block, a failed read, write, or progress update
        closes the file without committing it, also when it closed the file
        itself, so the existing object is left unchanged unless the write was
        committed already, as a progress update that closes a file with
        ``autocommit`` does; the caller does so for an interrupt on entry,
        and a failed close is handled by :meth:`close`.

        Args:
            local: The local file to read from.
            callback: Progress callback, updated with the size of each block.
        """
        try:
            while data := local.read(self.blocksize):
                self.write(data)
                callback.relative_update(len(data))
        except BaseException:
            self._close_without_commit()
            raise
        self.close()

    @property
    def multipart_upload(self) -> S3MultipartUpload | None:
        """The multipart upload of the write, from its creation until it is aborted."""
        return self._session.upload if self._session is not None else None

    @property
    def completed_parts(self) -> tuple[S3MultipartUploadPart, ...]:
        """The uploaded or copied parts in part-number order; empty after an abort."""
        return self._session.completed_parts if self._session is not None else ()

    def _initiate_upload(self) -> None:
        if not self.append_block and self.tell() < self.blocksize:
            return

        session = cast(S3WriteSession, self._session)
        path = S3Path(self.bucket, self.key)
        try:
            with self.fs._evicting_stale(path):
                session.start()
                session.wait_ready()
                # Raises the failure of the creation.
                session.check()
                self.fs._invalidate_upload_listings(path)
                if self.append_block:
                    # Copies the object looked up when opening, on which the
                    # part copies are conditional.
                    for part_number, range_ in self._target.iter_append_copies(session):
                        # The part copies count toward max_workers, as the
                        # parts do.
                        session.wait_ready()
                        session.submit_copy(part_number, path, range_)
        except BaseException:
            # A creation that has started may still create an upload, which
            # the abort waits for.
            self._close_without_commit()
            raise

    def _upload_chunk(self, final: bool = False) -> bool:
        """Upload the buffered data as parts of the multipart upload.

        A file smaller than the block size, unless an append copied the
        existing object as parts, is left in the buffer for :meth:`commit`,
        which uploads it with PutObject. Otherwise, the buffered data is
        uploaded as parts, and a part is submitted only while fewer than
        ``max_workers`` parts, including the part copies of an append, are in
        flight; the write waits for one of them to finish first. A request
        found failed before a part is submitted stops the write with its
        error; one that fails afterwards is reported by the next write or by
        :meth:`commit`. If the upload of the chunk fails or is interrupted,
        the file is closed without committing it.

        Args:
            final: Whether this is the last flush of the file, after which
                the upload is committed if ``autocommit`` is set.

        Returns:
            Whether fsspec's ``flush()`` resets the buffer afterwards, which
            it does for any value other than False.

        Raises:
            BaseException: The error of a request of the write that failed
                before a part is submitted.
            ValueError: If the data needs more parts than a multipart upload
                allows.
        """
        # Returning ``not final`` keeps the buffer intact on the final flush so a
        # deferred commit() (autocommit=False, i.e. inside an fsspec transaction)
        # can still read the bytes; resetting it there would upload an empty
        # object for small files. Mid-stream chunks (final=False) return True so
        # fsspec clears the already-uploaded buffer between parts.
        if not self.append_block and self.tell() < self.blocksize:
            # Files smaller than block size in size cannot be multipart uploaded.
            if self.autocommit and final:
                self._commit()
            return not final

        session = cast(S3WriteSession, self._session)
        # fsspec's flush() never calls this on a closed file, whose buffer
        # may have been dropped.
        buffer = cast(BytesIO, self.buffer)
        buffer.seek(0)
        try:
            # A failed part is raised by a later wait or submission.
            with self.fs._evicting_stale(S3Path(self.bucket, self.key)):
                for part_number, data in session.iter_parts(buffer):
                    # Otherwise the parts waiting for a worker pile up in memory.
                    session.wait_ready()
                    session.submit_part(part_number, data)
        except BaseException:
            self._close_without_commit()
            raise

        if self.autocommit and final:
            self._commit()
        return not final

    def commit(self) -> None:
        """Commit the written data.

        A file that is still open is closed first, which uploads the rest of
        the written data, including the parts that an append copies (see
        :meth:`close`); with ``autocommit``, the close commits the file
        itself. A file flushed with ``flush(force=True)`` is committed
        without being closed. Creates an empty object if nothing was
        written, uploads the buffered data with PutObject if no multipart
        upload was started, and otherwise completes the multipart upload
        once its parts have been uploaded. A failed part is raised as soon as
        it fails, without waiting for the parts before it. If the commit
        fails or is interrupted, the file is closed without committing it,
        its buffer is dropped, and its multipart upload, if any, is aborted;
        if the abort also fails, the upload is kept so that :meth:`discard`
        can abort it. Committing again after a successful commit sends no
        request. Once the commit request has started to be sent, the cache
        of the path is invalidated, also when the request fails, since a
        request whose response is lost may have committed the object, and a
        rejected conditional write shows that an object exists; a commit
        refused, stopped, or ended by a failed part before its request does
        not invalidate it itself. Does nothing for a file
        opened for reading. Waits first for a close of the file that was
        handed over to another thread (see :meth:`close`).

        Raises:
            FileExistsError: If an object was created at the path after the
                file was opened in exclusive-create mode.
            RuntimeError: In a forked child process of the process that
                opened the file, or if a close of the file that was handed
                over to another thread runs and this is called during a
                garbage collection or in a thread of an :class:`S3ThreadPool`,
                or during a garbage collection that interrupted a flush,
                commit, or discard of the file in this thread.
            S3WriteStateError: If the write was discarded, or the write
                or an earlier commit failed.
        """
        self._check_process()
        self._raise_if_operating_in_collection()
        self._raise_unless_closed_later()
        if self._session is None:
            # A file opened for reading has nothing to commit.
            return
        operating, self._operating = self._operating, True
        try:
            if not self.closed and not self.forced:
                # The final flush of the close uploads the rest of the data,
                # and commits the file if autocommit is set; fsspec sets
                # forced before it, so that a commit from it does not close
                # again.
                try:
                    if S3File._in_collection():
                        # As close() does outside an operation of the file;
                        # it would leave the close to this commit.
                        self._close_later()
                    else:
                        self.close()
                except BaseException:
                    # As _commit() does after a failure: a failed request of
                    # the final flush, such as a part copy that finds the
                    # object changed, can show that the cached entry is stale.
                    self.fs._invalidate(S3Path(self.bucket, self.key))
                    raise
                # A close during a garbage collection is handed over, and
                # waited for here unless this cannot wait.
                self._raise_unless_closed_later()
            self._commit()
        finally:
            self._operating = operating

    def _raise_if_operating_in_collection(self) -> None:
        """Refuse to end the write during a collection that interrupted an operation of the file.

        For a commit, a discard, or a final flush, which the interrupted
        flush, commit, or discard of the file in this thread would race.

        Raises:
            RuntimeError: If this is called during a garbage collection that
                runs while a flush, commit, or discard of the file runs in
                this thread.
        """
        if S3File._in_collection() and (self._flushing or self._operating):
            raise RuntimeError(
                f"s3://{self.bucket}/{self.key} is being flushed, committed, or discarded "
                "in this thread, which a garbage collection interrupted; it cannot be "
                "committed, discarded, or force-flushed during the collection."
            )

    def _commit(self) -> None:
        """Send the commit of the written data, whose upload the final flush has prepared.

        The part of :meth:`commit` that the final flush of an ``autocommit``
        file also runs. See :meth:`commit`.
        """
        # A failed commit closes the file without the buffer, which a failed
        # write cannot commit again; for a multipart upload, it holds only
        # the data of the last part.
        session = cast(S3WriteSession, self._session)
        self._target.commit(
            self.fs,
            session,
            # A multipart upload has its data in its parts; the buffer, which
            # the error of a failed commit would keep, is not passed.
            None if session.multipart else self.buffer,
            on_failure=self._close_without_commit,
        )

    def discard(self) -> None:
        """Discard the written data, close the file, and abort the multipart upload, if any.

        Waits first for a close of the file that was handed over to another
        thread (see :meth:`close`). A file that is committed by then is only
        closed, and a file opened for reading is left unchanged. Otherwise,
        the write is discarded before the buffered data is dropped and the
        file is closed. Once it is discarded, also when the abort then fails
        or is interrupted, a later :meth:`close`, also at the end of a
        ``with`` block, commits nothing, and :meth:`commit` raises
        :class:`~pyathena.filesystem.s3_writer.S3WriteStateError`, or first
        the error of a request of the write that failed and has not been
        raised yet; an interrupt after the wait and before the write is
        discarded leaves the write and its data unchanged. The part requests
        that have not started are cancelled, and the running ones make no
        further attempt and are waited for before the abort, whose own
        retries are not stopped. If the abort fails, or an interrupt stops
        it before S3 aborted the upload, the upload is kept, and calling this
        again retries the abort.

        Raises:
            RuntimeError: In a forked child process of the process that
                opened the file, or if a close of the file that was handed
                over to another thread runs and this is called during a
                garbage collection or in a thread of an :class:`S3ThreadPool`,
                or during a garbage collection that interrupted a flush,
                commit, or discard of the file in this thread.
        """
        self._check_process()
        self._raise_if_operating_in_collection()
        self._raise_unless_closed_later()
        if self._session is not None:
            self._discard_write(log_abort_failure=False)

    def _discard_write(self, *, log_abort_failure: bool) -> None:
        """Discard the write, drop the buffered data, close the file, and abort the upload.

        The part of :meth:`discard` after its checks, which :meth:`_close`
        also runs for a file that an interrupt of :meth:`discard` left open.

        Args:
            log_abort_failure: Whether a failure of the abort is logged
                instead of raised; an interrupt is raised either way.
        """
        session = cast(S3WriteSession, self._session)
        operating, self._operating = self._operating, True
        try:
            # Before the buffer is dropped, as in _close_without_commit().
            session.begin_abort()
            self.buffer = None
            self.closed = True
            try:
                # Logged outside the eviction, which the failure reaches first.
                with (
                    session._logging_abort_failure()
                    if log_abort_failure
                    else contextlib.nullcontext()
                ):
                    self._target.abort(self.fs, session, session.abort)
            finally:
                # The abort has waited for the running parts, unless an
                # interrupt stopped that wait, which this does not repeat.
                self._executor.shutdown(wait=False)
        finally:
            self._operating = operating

    def _lookup_kwargs(self) -> dict[str, Any]:
        """Select the parameters of the file on which the access to its object depends.

        Returns:
            The lookup parameters of the file (see
            ``S3Core.authorization_params``), such as ``RequestPayer`` or
            the ``SSECustomer*`` parameters of an object encrypted with a
            customer-provided key.
        """
        return self.fs.core.authorization_params(self.s3_additional_kwargs)

    def url(self, expiration: int = 3600, **kwargs) -> str:
        """Generate a presigned HTTP URL to read this file (if it already exists).

        The URL is signed with the lookup parameters of the file that the
        signed operation accepts, such as ``RequestPayer`` or the
        ``SSECustomer*`` parameters, whose headers the request with the URL
        must then send.

        Args:
            expiration: URL expiration time in seconds. Defaults to 3600 (1 hour).
            **kwargs: Additional parameters passed to :meth:`S3FileSystem.sign`,
                which take precedence over those of the file.

        Returns:
            Presigned URL string that provides temporary access to the S3 object.
        """
        # Only the parameters of the file that the signed operation accepts.
        params = self.fs.core.operation_params(
            kwargs.get("client_method", "get_object"), self._lookup_kwargs()
        )
        return cast(str, self.fs.sign(self._s3_path, expiration=expiration, **{**params, **kwargs}))

    def metadata(self, **kwargs) -> S3Metadata:
        """Return the metadata of the file.

        See :meth:`S3FileSystem.metadata`. The HeadObject request receives the
        lookup parameters of the file, such as ``RequestPayer`` or the
        ``SSECustomer*`` parameters.

        Args:
            **kwargs: Additional parameters passed to the HeadObject API,
                which take precedence over those of the file.

        Returns:
            S3Metadata, which behaves as a read-only mapping of the
            user-defined metadata and exposes the system-defined metadata
            as typed properties.
        """
        return self.fs.metadata(self._s3_path, **{**self._lookup_kwargs(), **kwargs})

    def getxattr(self, xattr_name: str, **kwargs) -> str | None:
        """Get an attribute from the user-defined metadata of the file.

        See :meth:`S3FileSystem.getxattr`, and :meth:`metadata` for the
        parameters of the request.

        Args:
            xattr_name: The name of the attribute.
            **kwargs: Additional parameters passed to the HeadObject API,
                which take precedence over those of the file.

        Returns:
            The value of the attribute, or None if the attribute is not set.
        """
        return self.fs.getxattr(self._s3_path, xattr_name, **{**self._lookup_kwargs(), **kwargs})

    def setxattr(self, copy_kwargs: dict[str, Any] | None = None, **kwargs) -> None:
        """Set the user-defined metadata of the file.

        See :meth:`S3FileSystem.setxattr`. The copy of the object onto itself
        receives the lookup parameters of the file both for its source and
        for its destination: ``RequestPayer``, the expected bucket owner as
        ``ExpectedSourceBucketOwner`` and ``ExpectedBucketOwner``, and the
        ``SSECustomer*`` parameters also as ``CopySourceSSECustomer*``, so
        that an object encrypted with a customer-provided key keeps it. A
        ``ServerSideEncryption`` in ``copy_kwargs`` replaces the
        ``SSECustomer*`` parameters of the file for the destination; those
        in the ``s3_additional_kwargs`` of the filesystem are still sent.

        Args:
            copy_kwargs: Additional parameters to use for the underlying
                CopyObject API call, which take precedence over those of the
                file.
            **kwargs: Key-value pairs of metadata to set.
        """
        if self.writable():
            raise NotImplementedError("Cannot update metadata while the file is open for writing.")
        copy_kwargs = copy_kwargs or {}
        lookup_kwargs = self._lookup_kwargs()
        destination = lookup_kwargs
        if "ServerSideEncryption" in copy_kwargs:
            # Another encryption of the copy replaces the customer-provided key.
            destination = {
                k: v for k, v in lookup_kwargs.items() if not k.startswith("SSECustomer")
            }
        self.fs.setxattr(
            self._s3_path,
            copy_kwargs={
                **destination,
                **self.fs.core.copy_from_source_params(lookup_kwargs),
                **copy_kwargs,
            },
            **kwargs,
        )

    def _fetch_range(self, start: int, end: int) -> bytes:
        """Read a byte range of the object for the fsspec cache.

        The range is clamped to the size of the object, since fsspec caches
        may request a range that is empty or reaches past the end of the
        object. S3 would answer the former with the whole object and a range
        starting past the end with an ``InvalidRange`` error. A range larger
        than the block size is read with parallel requests (see
        :meth:`S3FileTarget.read_ranges` and
        :meth:`S3Executor.map() <pyathena.filesystem.s3_executor.S3Executor.map>`);
        when one fails, those that have not started are cancelled, the running
        ones make no further attempt, and its error is raised once they have
        ended. Once an enclosing stop scope is stopped, such as that of a
        batch operation after another object failed, no further request is
        sent (see :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`).

        Args:
            start: The offset of the first byte to read.
            end: The offset to stop reading at (exclusive).

        Returns:
            The bytes read, empty if the clamped range is empty.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
        """
        target = self._target
        ranges = target.read_ranges(start, end, self.blocksize, self.max_workers)
        if not ranges:
            return b""
        read = functools.partial(target.read_range, self.fs, self._request_core())
        if len(ranges) > 1:
            # Not kept by a variable of this frame, which the traceback of an
            # interrupt keeps (F5).
            return b"".join(cast(list[bytes], self._executor.map(read, ranges).results))
        return read(ranges[0])

    def _download(self, outfile: Any, callback: Callback) -> None:
        """Write the whole object into a writable file with parallel range reads.

        The object is read in waves of ranges of the block size, or in one
        range if the block size is not positive, as a read does, one wave of
        at most ``max_workers`` ranges at a time, but no more than the request
        pool of the filesystem runs at once, since the others would only wait
        with their bodies held. Each wave is read with :meth:`S3Executor.map()
        <pyathena.filesystem.s3_executor.S3Executor.map>`, and its bodies are
        written in order, each dropped once written, before the next wave is
        read, so that the download holds at most one wave of bodies; a thread
        of the pool that has just returned a body drops it when its call
        returns. The reads carry the version and the conditions of the file,
        and each checks the stop scopes when it starts; a body read when a
        stop came is not written. Each body is written as
        :meth:`_write_all` writes it.

        A failure or an interrupt while a wave is read is raised as
        :meth:`S3Executor.map()` raises it. One while its bodies are written,
        including a failure of the write or of the callback, drops the bodies
        first, also from the completed frames of its traceback (see
        :meth:`S3MapResult.release()
        <pyathena.filesystem.s3_executor.S3MapResult.release>`).

        Args:
            outfile: The writable file-like object.
            callback: Progress callback, updated with the number of bytes of
                each write.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
            OSError: If ``outfile`` writes no byte of a body.
        """
        target = self._target
        size = cast(int, self.size)
        # A positive block for the arithmetic of the waves; read_ranges()
        # reads a non-positive block size in one range as well.
        block = self.blocksize if self.blocksize > 0 else max(size, 1)
        window = min(self.max_workers, self.fs._request_pool.max_workers)
        wave = window * block
        mapped: S3MapResult[bytes] | None = None
        try:
            for wave_start in range(0, size, wave):
                # Assigned within the try block, so that an interrupt right
                # after the wave was read still drops its bodies.
                mapped = self._executor.map(
                    # Each wave is read with the parameters as they are now.
                    functools.partial(target.read_range, self.fs, self._request_core()),
                    target.read_ranges(wave_start, wave_start + wave, block, window),
                )
                bodies = mapped.results
                for i in range(len(bodies)):
                    self._write_all(outfile, cast(bytes, bodies[i]), callback)
                    # Not kept while the next one is written or read.
                    bodies[i] = b""
        except BaseException as e:
            if mapped is not None:
                mapped.release(e)
            raise

    def _write_all(self, outfile: Any, data: bytes, callback: Callback) -> None:
        """Write data read from the object into a writable file, all of it.

        The rest of the data is written again after a write that returns a
        smaller count, as a raw file may; a write that returns None, as many
        file-like objects do, wrote all of it, so a non-blocking raw file,
        whose write returns None when it would block, is not supported. Once
        an enclosing stop scope is stopped, no further write is started, so
        that data read when the stop came is not written.

        Args:
            outfile: The writable file-like object.
            data: The data.
            callback: Progress callback, updated with the number of bytes of
                each write.

        Raises:
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped.
            OSError: If a write returns 0 for data that is not empty.
        """
        rest: bytes | memoryview = data
        while rest:
            raise_if_stopped(f"write the contents of {self.path}")
            written = outfile.write(rest)
            if written is None:
                written = len(rest)
            if written <= 0:
                raise OSError(f"The destination of {self.path} wrote no bytes.")
            callback.relative_update(written)
            # A view of the rest after a short write, not a copy.
            rest = memoryview(rest)[written:] if written < len(rest) else b""


gc.callbacks.append(S3File._track_collection)
atexit.register(S3File._wait_for_handed_over_closes)
if hasattr(os, "register_at_fork"):
    # The closes of the parent do not run in a child.
    os.register_at_fork(after_in_child=_handed_over_closes.clear)
