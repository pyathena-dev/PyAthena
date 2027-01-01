import array
import asyncio
import collections
import contextlib
import copy
import dataclasses
import gc
import gzip
import io
import logging
import os
import pickle
import sys
import threading
import time
import traceback
import uuid
import warnings
import weakref
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest import mock

import boto3
import pytest
from botocore.stub import Stubber
from fsspec import config as fsspec_config
from fsspec.callbacks import Callback
from fsspec.core import OpenFile
from fsspec.dircache import DirCache

from pyathena.filesystem.s3 import S3FileSystem
from pyathena.filesystem.s3_async import (
    AioS3File,
    AioS3FileSystem,
    AioS3StreamedFile,
    _S3TransactionWrite,
)
from pyathena.filesystem.s3_core import S3Core, S3MultipartCopyPlan
from pyathena.filesystem.s3_executor import S3Executor, S3ThreadPool, _S3PoolScope
from pyathena.filesystem.s3_object import (
    S3Metadata,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3Object,
    S3ObjectType,
    S3ObjectVersion,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_retry import raise_if_stopped, retries_stopped
from pyathena.filesystem.s3_writer import S3WriteSession, S3WriteState, S3WriteStateError
from pyathena.fs import s3_filesystem
from pyathena.util import RetryConfig, stop_retries_on
from tests import ENV
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    MOVE_SOURCE_PARAMS,
    BranchRecordingCallback,
    OpaquePath,
    ThrottledOperation,
    answer_s3_requests,
    await_bounded,
    call_bounded,
    cancel_when_started,
    chained_s3_uri,
    connect,
    doubled_s3_uri,
    forking,
    interrupt_each_opcode,
    mock_client,
    other_doubled_uri,
    other_uri,
    overlapping_calls,
    poll_until,
    record_core_requests,
    retried,
    run_bounded,
    run_in_forked_child,
    s3_client_error,
    s3_copy_targets,
    s3_request_targets,
    s3_uri,
    serve_s3_keys,
    serve_s3_objects,
    shutdown_bounded,
    store_s3_objects,
    stub_move_with_source_params,
    typed_s3_path,
    wait_until,
)

PATH_CALLS = [
    pytest.param(lambda fs, p, local: fs.rm(p("bucket/key")), False, id="rm"),
    pytest.param(lambda fs, p, local: fs.rm([p("bucket/key")]), False, id="rm-list"),
    pytest.param(lambda fs, p, local: fs.mv(p("bucket/key"), p("bucket/new")), False, id="mv"),
    pytest.param(lambda fs, p, local: fs.copy(p("bucket/key"), p("bucket/new")), False, id="copy"),
    pytest.param(
        lambda fs, p, local: fs.cp_file(p("bucket/key"), p("bucket/new")),
        False,
        id="cp_file",
    ),
    pytest.param(lambda fs, p, local: fs.pipe(p("bucket/new"), b"x"), False, id="pipe"),
    pytest.param(lambda fs, p, local: fs.glob(p("bucket/dir/*")), False, id="glob"),
    pytest.param(lambda fs, p, local: fs.put(p(f"{local}/src"), p("bucket/new")), False, id="put"),
    pytest.param(
        lambda fs, p, local: fs.put_file(p(f"{local}/src"), p("bucket/new")),
        True,
        id="put_file-transaction",
    ),
    pytest.param(lambda fs, p, local: fs.get(p("bucket/key"), p(f"{local}/dst")), False, id="get"),
    pytest.param(
        lambda fs, p, local: fs.unstrip_protocol(p("bucket/key")),
        False,
        id="unstrip_protocol",
    ),
    pytest.param(lambda fs, p, local: fs.tree(p("bucket/dir")), False, id="tree"),
    pytest.param(
        lambda fs, p, local: fs.get_mapper(p("bucket/dir"), check=True).root,
        False,
        id="get_mapper",
    ),
    # GH-1491: the lookups, listings and reads convert their paths with the
    # protocols of the class before the internal S3FileSystem receives them.
    pytest.param(lambda fs, p, local: fs.info(p("bucket/key"))["name"], False, id="info"),
    pytest.param(lambda fs, p, local: fs.ls(p("bucket/dir")), False, id="ls"),
    pytest.param(lambda fs, p, local: fs.exists(p("bucket/key")), False, id="exists"),
    pytest.param(lambda fs, p, local: fs.isfile(p("bucket/key")), False, id="isfile"),
    pytest.param(lambda fs, p, local: fs.find(p("bucket/dir")), False, id="find"),
    pytest.param(lambda fs, p, local: list(fs.walk(p("bucket/dir"))), False, id="walk"),
    pytest.param(lambda fs, p, local: fs.du(p("bucket/dir")), False, id="du"),
    pytest.param(
        lambda fs, p, local: fs.expand_path(p("bucket/dir"), recursive=True),
        False,
        id="expand_path",
    ),
    pytest.param(lambda fs, p, local: fs.cat(p("bucket/key")), False, id="cat"),
    pytest.param(
        lambda fs, p, local: fs.cat_ranges([p("bucket/key")], 0, 1), False, id="cat_ranges"
    ),
    pytest.param(lambda fs, p, local: _read_open(fs, p("bucket/key")), False, id="open"),
    pytest.param(
        lambda fs, p, local: asyncio.run(_read_open_async(fs, p("bucket/key"))),
        False,
        id="open_async",
    ),
    pytest.param(
        lambda fs, p, local: fs.get(p("bucket/dir"), p(f"{local}/dst"), recursive=True),
        False,
        id="get-recursive",
    ),
    pytest.param(lambda fs, p, local: fs.rm_file(p("bucket/key")), False, id="rm_file"),
    pytest.param(lambda fs, p, local: fs.touch(p("bucket/new")), False, id="touch"),
    pytest.param(lambda fs, p, local: fs.cat_file(p("bucket/key")), False, id="cat_file"),
    pytest.param(lambda fs, p, local: fs.sign(p("bucket/key")), False, id="sign"),
    pytest.param(lambda fs, p, local: fs.metadata(p("bucket/key")), False, id="metadata"),
    pytest.param(lambda fs, p, local: fs.get_tags(p("bucket/key")), False, id="get_tags"),
    pytest.param(lambda fs, p, local: fs.chmod(p("bucket/key"), "private"), False, id="chmod"),
    pytest.param(
        lambda fs, p, local: fs.chmod(p("bucket/dir"), "private", recursive=True),
        False,
        id="chmod-recursive",
    ),
]


def _read_open(fs, path):
    """Read a file that ``open()`` opens, and close it.

    Args:
        fs: The filesystem.
        path: The path.

    Returns:
        The bytes of the file.
    """
    with fs.open(path, "rb") as f:
        return f.read()


async def _read_open_async(fs, path):
    """Read a file that ``open_async()`` opens, and close it.

    Args:
        fs: The filesystem.
        path: The path.

    Returns:
        The bytes of the file.
    """
    async with await fs.open_async(path, "rb") as f:
        return await f.read()


class _RecordingCallback(Callback):
    """A progress callback that records its updates."""

    def __init__(self):
        super().__init__()
        self.events = []

    def set_size(self, size):
        self.events.append(("size", size))

    def relative_update(self, inc=1):
        self.events.append(("update", inc))


class TestAioS3FileSystem:
    @staticmethod
    def _large_source(sync_fs):
        # The lookup of the source of a copy finds an object that only a
        # multipart copy copies.
        sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="src",
            )
        )

    @pytest.mark.parametrize(
        ("bucket", "evicted"), [("b--usw2-az1--x-s3", True), ("bucket", False)]
    )
    async def test_upload_invalidates_directory_bucket_listing(self, bucket, evicted):
        # GH-1527: as TestS3FileSystem.test_upload_invalidates_directory_bucket_listing,
        # the async file invalidates the listings above its upload in a
        # directory bucket once the creation has succeeded and once the abort
        # of a failed write has been sent.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        cache = fs._sync_fs._listing_cache
        listing = [S3Object.directory(bucket, "dir/upload")]

        def call(method, **request):
            if method.__name__ == "create_multipart_upload":
                return {"Bucket": bucket, "Key": request["Key"], "UploadId": "u1"}
            if method.__name__ == "upload_part":
                return {"ETag": '"e"'}
            return {}

        fs.core.call = mock.MagicMock(side_effect=call)
        cache.put_listing(f"{bucket}/dir", "/", listing)
        evictions = []

        async def write():
            async with await fs.open_async(
                f"s3://{bucket}/dir/upload/key", "wb", block_size=4
            ) as file:
                await file.write(b"abcdefgh")
                await file.flush()
                evictions.append(cache.get_listing(f"{bucket}/dir", "/") is None)
                cache.put_listing(f"{bucket}/dir", "/", listing)
                raise RuntimeError("write failed")

        async def write_and_fail():
            # The write fails before its commit, which would invalidate the
            # listings above it in any bucket (GH-1523), so that only the
            # abort is seen.
            with pytest.raises(RuntimeError, match="write failed"):
                await write()
            evictions.append(cache.get_listing(f"{bucket}/dir", "/") is None)

        await await_bounded(write_and_fail())
        assert evictions == [evicted, evicted]
        assert [
            c.kwargs["UploadId"]
            for c in fs.core.call.call_args_list
            if c.args[0].__name__ == "abort_multipart_upload"
        ] == ["u1"]

    @forking
    def test_read_in_forked_child(self):
        # GH-1332: in a forked child, a file that a filesystem created in the
        # parent opens reads its ranges in parallel. Its open() raised there
        # since GH-1336, and before that, its reads waited forever for the
        # event loop of the parent.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        block_size = 2**10
        size = block_size * 4
        fs.core.get_object = mock.MagicMock(
            side_effect=lambda path, range_, **kwargs: bytes(range_[1] - range_[0])
        )
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = size
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)

        def read():
            calls = fs.core.get_object.call_count
            with fs.open("s3://bucket/key", "rb", block_size=block_size, cache_type="none") as f:
                data = f.read()
            # The ranges of the read, each a request of its own.
            return data == bytes(size) and fs.core.get_object.call_count - calls > 1

        # Read in the parent too, whose file threads the child does not have.
        assert read()
        assert run_in_forked_child(read) == 0

    def test_mv_source_lookup_and_delete_params(self):
        # GH-1333: see stub_move_with_source_params. max_workers=1 runs the
        # copies, which _mv() gathers, in the order of the stubbed requests.
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1,
            skip_instance_cache=True,
        )
        with Stubber(fs.core.client) as stubber:
            stub_move_with_source_params(stubber)
            fs.mv(
                ["s3://bucket/a", "s3://bucket/a/x"],
                ["s3://bucket/c", "s3://bucket/c"],
                **MOVE_SOURCE_PARAMS,
            )
            stubber.assert_no_pending_responses()

    def test_open_s3_additional_kwargs_none(self):
        # GH-1528: see TestS3FileSystem.test_s3_additional_kwargs_none, for the
        # open() of the async filesystem.
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            skip_instance_cache=True,
            s3_additional_kwargs={"ServerSideEncryption": "AES256"},
        )
        _, requests = serve_s3_keys(fs._sync_fs, set())

        with fs.open("s3://bucket/key", "wb", s3_additional_kwargs=None) as f:
            f.write(b"x")
        assert [
            (request["Key"], request["ServerSideEncryption"])
            for name, request in requests
            if name == "put_object"
        ] == [("key", "AES256")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("create", ["open", "open_async", "AioS3StreamedFile"])
    async def test_file_takes_filesystem_defaults(self, create):
        # GH-1454: see TestS3FileSystem.test_file_takes_filesystem_defaults, for
        # the openers of the async filesystem and the streamed file. AioS3File
        # takes the initializer of S3File.
        # The client sends no requests; its service model selects the
        # parameters that each operation accepts.
        fs = AioS3FileSystem(
            client=boto3.client(
                "s3",
                region_name="us-east-1",
                aws_access_key_id="dummy",
                aws_secret_access_key="dummy",
            ),
            skip_instance_cache=True,
            default_block_size=6 * 2**20,
            default_cache_type="readahead",
            max_workers=3,
            s3_additional_kwargs={"ServerSideEncryption": "AES256", "StorageClass": "STANDARD"},
        )
        fs._sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": 3, "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        requests = []

        def answer(name, request):
            requests.append((name, request))
            return {"ETag": '"e"'}

        answer_s3_requests(fs._sync_fs, answer)

        async def open_file(mode, **kwargs):
            if create == "open":
                return fs.open("s3://bucket/key", mode, **kwargs)
            if create == "open_async":
                return await fs.open_async("s3://bucket/key", mode, **kwargs)
            return AioS3StreamedFile(fs, "s3://bucket/key", mode, **kwargs)

        async def close(file):
            if isinstance(file, AioS3StreamedFile):
                await file.close()
            else:
                file.close()

        f = await open_file("rb")
        assert (f.blocksize, f.max_workers) == (6 * 2**20, 3)
        # The streamed file has no read cache.
        assert f.cache.name == ("none" if isinstance(f, AioS3StreamedFile) else "readahead")
        assert f.s3_additional_kwargs == {**fs.s3_additional_kwargs, "IfMatch": '"e"'}
        reopen, args = f.__reduce__()
        g = reopen(*args)
        # A reopened file has the same parameters.
        assert g.s3_additional_kwargs == f.s3_additional_kwargs
        await close(g)
        await close(f)
        f = await open_file("wb", s3_additional_kwargs={"StorageClass": "GLACIER_IR"})
        if isinstance(f, AioS3StreamedFile):
            await f.write(b"x")
        else:
            f.write(b"x")
        await close(f)

        assert requests == [
            (
                "put_object",
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "Body": b"x",
                    "ServerSideEncryption": "AES256",
                    "StorageClass": "GLACIER_IR",
                },
            )
        ]

    def test_open_rejects_executor(self):
        # GH-1454: see TestS3FileSystem.test_open_rejects_executor, for the
        # open() of the async filesystem.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        executor = S3ThreadPool(1)

        with pytest.raises(TypeError):
            fs.open("s3://bucket/key", "wb", executor=executor)
        assert executor.submit(int).result(timeout=EVENT_TIMEOUT) == 0
        executor.shutdown()

    @pytest.mark.asyncio
    async def test_cp_file_missing_source_evicts_cache(self):
        # GH-1523: see TestS3FileSystem.test_request_finding_object_missing_evicts_it.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        source = S3Object(
            init={"ContentLength": 2},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="src",
        )
        sync_fs._listing_cache.put_lookup(S3Path("bucket", "src"), {}, source)
        sync_fs.core.copy_object = mock.MagicMock(side_effect=s3_client_error("NoSuchKey", 404))
        sync_fs.core.head_object = mock.MagicMock(side_effect=FileNotFoundError("src"))
        sync_fs.core.list_objects_page = mock.MagicMock(side_effect=FileNotFoundError("src"))

        with pytest.raises(FileNotFoundError):
            await fs._cp_file("s3://bucket/src", "s3://bucket/dst")
        assert not await fs._exists("s3://bucket/src")

    @pytest.mark.asyncio
    async def test_cp_file_missing_destination_bucket_evicts_it(self):
        # GH-1492: see TestS3FileSystem.test_request_finding_bucket_missing_evicts_bucket.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        cache = sync_fs._listing_cache
        for path in (S3Path("src", "key"), S3Path("bucket", "other")):
            cache.put_lookup(
                path,
                {},
                S3Object(
                    init={"ContentLength": 2},
                    type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                    bucket=path.bucket,
                    key=path.key,
                ),
            )
        # Without the bucket in the error, both buckets of the copy.
        sync_fs.core.copy_object = mock.MagicMock(side_effect=s3_client_error("NoSuchBucket", 404))

        with pytest.raises(FileNotFoundError):
            await fs._cp_file("s3://src/key", "s3://bucket/new")
        assert cache.get_lookup(S3Path("bucket", "other"), {}) is None
        assert cache.get_lookup(S3Path("src", "key"), {}) is None

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_max_workers(self):
        # GH-1159: max_workers of the copy bounds its parallel part copies,
        # whatever the size of the default executor of the event loop, in
        # which they used to run.
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        condition = threading.Condition()
        state = {"calls": 0, "active": 0, "peak": 0}
        # The first three part copies run at once.
        first_three = threading.Barrier(3, timeout=EVENT_TIMEOUT)

        def upload_part_copy(**kw):
            with condition:
                state["calls"] += 1
                number = state["calls"]
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
                condition.notify_all()
            try:
                if number <= 3:
                    first_three.wait()
                    # Waits briefly for a fourth overlapping call, which only a
                    # copy that exceeds max_workers runs.
                    with condition:
                        condition.wait_for(lambda: state["active"] > 3, timeout=0.5)
            finally:
                with condition:
                    state["active"] -= 1
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        # The HeadObject of the source, with 4 parts of the default block size.
        size = 4 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})

        await fs._copy_file(
            S3Path("bucket", "src"),
            S3Path("bucket", "dst"),
            max_workers=3,
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )

        assert sync_fs.core.upload_part_copy.call_count == 4
        assert state["peak"] == 3
        sync_fs.core.complete_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_shares_threads(self):
        # GH-1159: concurrent copies share the threads of the filesystem, so
        # that a bulk copy of large objects does not start max_workers threads
        # per object.
        fs = AioS3FileSystem(client=mock_client(), max_workers=2, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        # Waits briefly for a third overlapping call, which only copies
        # with threads of their own run.
        call, state = overlapping_calls(3, timeout=0.5)

        def upload_part_copy(**kw):
            call()
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})

        await asyncio.gather(
            *[
                fs._copy_file(
                    S3Path("bucket", "src"),
                    S3Path("bucket", f"dst{i}"),
                    MetadataDirective="REPLACE",
                    TaggingDirective="REPLACE",
                    AnnotationDirective="EXCLUDE",
                )
                for i in range(2)
            ]
        )

        assert sync_fs.core.upload_part_copy.call_count == 4
        assert state["peak"] == 2

    @pytest.mark.asyncio
    async def test_blocking_calls_bypass_default_executor(self):
        # GH-1159: the blocking calls of the coroutines run in the threads of
        # the filesystem, so that a busy default executor of the event loop
        # does not hold them. They used to run in it.
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs._info_entry = mock.MagicMock(return_value={"name": "bucket/key"})
        release = threading.Event()
        # Held until it is released, after the lookup has had to finish.
        blocker = loop.run_in_executor(None, release.wait, 60)
        try:
            info = await asyncio.wait_for(fs._info("s3://bucket/key"), 5)
        finally:
            release.set()
            await blocker

        assert info == {"name": "bucket/key"}

    @pytest.mark.parametrize(
        ("method", "sync_method", "args", "kwargs"),
        [
            (
                "_info",
                "info",
                ("s3://bucket/key?versionId=v1",),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            ("_ls", "ls", ("s3://bucket/dir",), {"detail": True}),
            (
                "_cat_file",
                "cat_file",
                ("s3://bucket/key",),
                {"start": 1, "end": 2, "ExpectedBucketOwner": "111122223333"},
            ),
            (
                "_exists",
                "exists",
                ("s3://bucket/key?versionId=v1",),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            ("_rm_file", "rm_file", ("s3://bucket/key?versionId=v1",), {}),
            (
                "_pipe_file",
                "pipe_file",
                ("s3://bucket/new", b"a"),
                {"mode": "create", "ContentType": "text/csv"},
            ),
            (
                "_put_file",
                "put_file",
                ("local-source", "s3://bucket/new"),
                {"mode": "create", "callback": "recording", "ContentType": "text/csv"},
            ),
            (
                "_get_file",
                "get_file",
                ("s3://bucket/key?versionId=v1", "local-destination"),
                {"callback": "recording", "ExpectedBucketOwner": "111122223333"},
            ),
            ("_touch", "touch", ("s3://bucket/new",), {"ContentType": "text/csv"}),
            # An existing object is not replaced.
            ("_touch", "touch", ("s3://bucket/key",), {"truncate": False}),
            ("touch", "touch", ("s3://bucket/new",), {"ContentType": "text/csv"}),
            ("touch", "touch", ("s3://bucket/key",), {"truncate": False}),
            ("_mkdir", "mkdir", ("s3://newbucket",), {"acl": "private"}),
            # An existing bucket is accepted.
            ("_makedirs", "makedirs", ("s3://bucket",), {"exist_ok": True}),
            ("_rmdir", "rmdir", ("s3://bucket",), {}),
            ("rmdir", "rmdir", ("s3://bucket",), {}),
            ("_find", "find", ("s3://bucket/dir",), {"maxdepth": 1, "withdirs": True}),
            ("_find", "find", ("s3://bucket/dir",), {"detail": True}),
            (
                "_mv",
                "mv",
                ("s3://bucket/dir", "s3://bucket/out"),
                {"recursive": True, "maxdepth": 1, "MetadataDirective": "REPLACE"},
            ),
            (
                "metadata",
                "metadata",
                ("s3://bucket/key?versionId=v1",),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            ("get_tags", "get_tags", ("s3://bucket/key?versionId=v1",), {}),
            ("put_tags", "put_tags", ("s3://bucket/key", {"b": "2"}), {"mode": "m"}),
            ("chmod", "chmod", ("s3://bucket/dir", "private"), {"recursive": True}),
            (
                "object_version_info",
                "object_version_info",
                ("s3://bucket/key",),
                {"delete_markers": True},
            ),
            (
                "getxattr",
                "getxattr",
                ("s3://bucket/key", "m"),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            (
                "setxattr",
                "setxattr",
                ("s3://bucket/key",),
                {"copy_kwargs": {"ContentType": "text/csv"}, "m": "2"},
            ),
            ("list_multipart_uploads", "list_multipart_uploads", ("s3://bucket/dir",), {}),
            ("clear_multipart_uploads", "clear_multipart_uploads", ("s3://bucket/dir",), {}),
            ("created", "created", ("s3://bucket/key",), {}),
            ("modified", "modified", ("s3://bucket/key",), {}),
            (
                "sign",
                "sign",
                ("s3://bucket/key",),
                {"expiration": 100, "client_method": "put_object"},
            ),
            # GH-1457: the coroutine forms of the methods above.
            (
                "_metadata",
                "metadata",
                ("s3://bucket/key?versionId=v1",),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            ("_get_tags", "get_tags", ("s3://bucket/key?versionId=v1",), {}),
            ("_put_tags", "put_tags", ("s3://bucket/key", {"b": "2"}), {"mode": "m"}),
            ("_chmod", "chmod", ("s3://bucket/dir", "private"), {"recursive": True}),
            (
                "_object_version_info",
                "object_version_info",
                ("s3://bucket/key",),
                {"delete_markers": True},
            ),
            (
                "_getxattr",
                "getxattr",
                ("s3://bucket/key", "m"),
                {"ExpectedBucketOwner": "111122223333"},
            ),
            (
                "_setxattr",
                "setxattr",
                ("s3://bucket/key",),
                {"copy_kwargs": {"ContentType": "text/csv"}, "m": "2"},
            ),
            # A metadata key named as an argument of the thread pool.
            ("_setxattr", "setxattr", ("s3://bucket/key",), {"fn": "2"}),
            ("_list_multipart_uploads", "list_multipart_uploads", ("s3://bucket/dir",), {}),
            ("_clear_multipart_uploads", "clear_multipart_uploads", ("s3://bucket/dir",), {}),
            ("_checksum", "checksum", ("s3://bucket/key",), {}),
            ("_created", "created", ("s3://bucket/key",), {}),
            ("_modified", "modified", ("s3://bucket/key",), {}),
            ("_tree", "tree", ("s3://bucket/dir",), {"recursion_limit": 1, "display_size": True}),
            # GH-1519: _du() runs du(), which includes the bucket with withdirs.
            ("_du", "du", ("s3://bucket",), {"total": False, "withdirs": True}),
        ],
    )
    @pytest.mark.asyncio
    async def test_delegations_send_the_requests_of_the_sync_methods(
        self, tmp_path, method, sync_method, args, kwargs
    ):
        # The methods that run the synchronous filesystem's methods pass their
        # arguments through: each sends the requests, and returns the result,
        # of the synchronous method called with the same arguments.
        keys = {"key", "dir/a", "dir/sub/b"}
        source = tmp_path / "source"
        source.write_bytes(b"a")

        def comparable(value):
            # The metadata, the listed versions and uploads compare by their
            # public properties.
            if isinstance(value, list):
                return [comparable(v) for v in value]
            if isinstance(value, S3Object):
                return S3Object, dict(value)
            if isinstance(value, dict):
                return {k: comparable(v) for k, v in value.items()}
            if isinstance(value, (S3Metadata, S3ObjectVersion, S3MultipartUpload)):
                cls = type(value)
                properties = [n for n in dir(cls) if isinstance(getattr(cls, n), property)]
                fields = [f.name for f in dataclasses.fields(value)]
                return cls, {n: getattr(value, n) for n in [*properties, *fields]}
            return value

        outcomes = []
        for run, name in (("sync", sync_method), ("async", method)):
            fs = AioS3FileSystem(
                key="dummy",
                secret="dummy",
                region_name="us-east-1",
                allow_bucket_creation=True,
                allow_bucket_deletion=True,
                skip_instance_cache=True,
            )
            store, requests = serve_s3_keys(fs._sync_fs, keys)
            (tmp_path / run).mkdir()
            local = {
                "local-source": str(source),
                "local-destination": str(tmp_path / run / "downloaded"),
            }
            call_args = [local.get(a, a) if isinstance(a, str) else a for a in args]
            callback = _RecordingCallback()
            call_kwargs = {k: callback if v == "recording" else v for k, v in kwargs.items()}
            try:
                if run == "sync":
                    result = getattr(fs._sync_fs, name)(*call_args, **call_kwargs)
                else:
                    result = getattr(fs, name)(*call_args, **call_kwargs)
                    if asyncio.iscoroutine(result):
                        result = await await_bounded(result)
            except Exception as e:
                result = type(e)
            downloaded = {p.name: p.read_bytes() for p in (tmp_path / run).iterdir()}
            outcomes.append(
                (
                    comparable(result),
                    sorted(map(repr, requests)),
                    sorted(store),
                    downloaded,
                    callback.events,
                )
            )
        assert outcomes[0][1], "no request was sent"
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize(
        ("method", "sync_method", "args", "kwargs", "returns", "passed"),
        [
            # "fn" is also the name of the callable argument of the pool.
            # GH-1491: the path is passed converted with the protocols of the
            # class.
            (
                "_metadata",
                "metadata",
                ("s3://bucket/key",),
                {"fn": 1},
                True,
                (S3Path("bucket", "key"),),
            ),
            (
                "_getxattr",
                "getxattr",
                ("s3://bucket/key", "m"),
                {"fn": 1},
                True,
                (S3Path("bucket", "key"), "m"),
            ),
            (
                "_setxattr",
                "setxattr",
                ("s3://bucket/key",),
                {"fn": "2"},
                False,
                (S3Path("bucket", "key"),),
            ),
            ("_get_tags", "get_tags", ("s3://bucket/key",), {}, True, (S3Path("bucket", "key"),)),
            (
                "_put_tags",
                "put_tags",
                ("s3://bucket/key", {"b": "2"}),
                {"mode": "m"},
                False,
                (S3Path("bucket", "key"), {"b": "2"}),
            ),
            (
                "_chmod",
                "_chmod",
                ("s3://bucket/key", "private"),
                {"fn": 1},
                False,
                (S3Path("bucket", "key"), None, "private"),
            ),
            (
                "_object_version_info",
                "object_version_info",
                ("s3://bucket/key",),
                {"fn": 1},
                True,
                (S3Path("bucket", "key"),),
            ),
            (
                "_list_multipart_uploads",
                "list_multipart_uploads",
                ("s3://bucket",),
                {},
                True,
                (S3Path("bucket"),),
            ),
            (
                "_clear_multipart_uploads",
                "clear_multipart_uploads",
                ("s3://bucket",),
                {},
                False,
                (S3Path("bucket"),),
            ),
            (
                "_checksum",
                "checksum",
                ("s3://bucket/key",),
                {"refresh": True, "fn": 1},
                True,
                (S3Path("bucket", "key"),),
            ),
            ("_created", "created", ("s3://bucket/key",), {}, True, (S3Path("bucket", "key"),)),
            ("_modified", "modified", ("s3://bucket/key",), {}, True, (S3Path("bucket", "key"),)),
            (
                "_tree",
                "_tree_of",
                ("s3://bucket/dir",),
                {
                    "recursion_limit": 1,
                    "max_display": 3,
                    "display_size": True,
                    "prefix": ">",
                    "is_last": False,
                    "first": False,
                    "indent_size": 2,
                },
                True,
                ("s3://bucket/dir", S3Path("bucket", "dir")),
            ),
            (
                "_du",
                "du",
                ("s3://bucket",),
                {"total": False, "maxdepth": 1, "withdirs": True},
                True,
                (S3Path("bucket"),),
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_coroutine_forms_run_in_the_threads_of_the_filesystem(
        self, method, sync_method, args, kwargs, returns, passed
    ):
        # GH-1457: the coroutine forms of the methods that run on the
        # caller's thread run them in the threads of the filesystem with the
        # given arguments, while the event loop keeps running: here, the
        # call waits until the loop releases it. Each returns what its
        # synchronous form returns.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        result = object() if returns else None
        entered = threading.Event()
        released = threading.Event()
        ended = threading.Event()
        calls = []

        def delegate(*call_args, **call_kwargs):
            calls.append((call_args, call_kwargs, fs._thread_pool.owns_current_thread()))
            entered.set()
            if not released.wait(EVENT_TIMEOUT):
                raise TimeoutError("the event loop did not release the call")
            ended.set()
            return result

        async def wait_entered():
            while not entered.is_set():
                await asyncio.sleep(0.01)

        setattr(fs._sync_fs, sync_method, delegate)
        task = asyncio.ensure_future(getattr(fs, method)(*args, **kwargs))
        try:
            await asyncio.wait_for(wait_entered(), EVENT_TIMEOUT)
            # The coroutine waits for the call.
            assert not task.done()
        finally:
            released.set()
        assert await asyncio.wait_for(task, EVENT_TIMEOUT) is result
        # The coroutine returned after the call ended.
        assert ended.is_set()
        [(call_args, call_kwargs, in_pool)] = calls
        assert call_args == passed
        assert call_kwargs.items() >= kwargs.items()
        assert in_pool
        fs.close()

    @pytest.mark.parametrize(
        ("method", "sync_method", "args", "passed"),
        [
            # GH-1491: the path is passed converted with the protocols of the
            # class.
            ("metadata", "metadata", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            ("getxattr", "getxattr", ("s3://bucket/key", "m"), (S3Path("bucket", "key"), "m")),
            ("setxattr", "setxattr", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            ("get_tags", "get_tags", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            (
                "put_tags",
                "put_tags",
                ("s3://bucket/key", {"b": "2"}),
                (S3Path("bucket", "key"), {"b": "2"}),
            ),
            (
                "chmod",
                "_chmod",
                ("s3://bucket/key", "private"),
                (S3Path("bucket", "key"), None, "private"),
            ),
            (
                "object_version_info",
                "object_version_info",
                ("s3://bucket/key",),
                (S3Path("bucket", "key"),),
            ),
            (
                "list_multipart_uploads",
                "list_multipart_uploads",
                ("s3://bucket",),
                (S3Path("bucket"),),
            ),
            (
                "clear_multipart_uploads",
                "clear_multipart_uploads",
                ("s3://bucket",),
                (S3Path("bucket"),),
            ),
            ("checksum", "checksum", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            ("created", "created", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            ("modified", "modified", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            (
                "tree",
                "_tree_of",
                ("s3://bucket/dir",),
                ("s3://bucket/dir", S3Path("bucket", "dir")),
            ),
            ("touch", "touch", ("s3://bucket/key",), (S3Path("bucket", "key"),)),
            ("rmdir", "rmdir", ("s3://bucket",), (S3Path("bucket"),)),
        ],
    )
    @pytest.mark.asyncio
    async def test_sync_forms_run_inside_the_event_loop(self, method, sync_method, args, passed):
        # GH-1457: the synchronous forms of these methods run on the caller's
        # thread, not through fsspec's event loop, so that they also work on
        # an asynchronous filesystem inside a running event loop, where
        # fsspec's sync() raises.
        fs = AioS3FileSystem(asynchronous=True, client=mock_client(), skip_instance_cache=True)
        calls = []
        setattr(
            fs._sync_fs,
            sync_method,
            lambda *call_args, **_kwargs: calls.append((call_args, threading.get_ident())),
        )

        getattr(fs, method)(*args)
        assert calls == [(passed, threading.get_ident())]
        fs.close()

    @pytest.mark.asyncio
    async def test_clear_multipart_uploads_cancelled_while_listing(self):
        # GH-1457: cancelling _clear_multipart_uploads() while it lists the
        # uploads aborts none of the uploads that the listing returns. The
        # listing returns once the cancellation has stopped its call.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        entered = threading.Event()
        finished = threading.Event()
        clear = fs._sync_fs.clear_multipart_uploads

        listed = []

        def list_uploads(path):
            entered.set()
            poll_until(retries_stopped, "the cancellation did not stop the listing")
            listed.append(mock.sentinel.upload)
            return listed

        def clear_and_finish(path):
            try:
                clear(path)
            finally:
                finished.set()

        fs._sync_fs.list_multipart_uploads = list_uploads
        fs._sync_fs.clear_multipart_uploads = clear_and_finish
        abort = fs._sync_fs.core.abort_multipart_upload = mock.MagicMock()
        task = asyncio.ensure_future(fs._clear_multipart_uploads("s3://bucket"))
        assert await asyncio.to_thread(entered.wait, EVENT_TIMEOUT)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, EVENT_TIMEOUT)
        assert finished.wait(EVENT_TIMEOUT)
        # The listing saw the stop and returned an upload, which is not
        # aborted.
        assert listed == [mock.sentinel.upload]
        abort.assert_not_called()
        fs.close()

    @pytest.mark.parametrize(
        ("call", "transaction"),
        PATH_CALLS,
    )
    def test_path_like_paths(self, monkeypatch, tmp_path, call, transaction):
        # GH-1380: an os.PathLike path is used as its string by the methods
        # that do not run those of the synchronous filesystem.
        outcomes = self._path_call_outcomes(
            monkeypatch, tmp_path, call, transaction, (str, OpaquePath)
        )
        # Each call either sends a request or returns a value.
        assert outcomes[0][0] is not None or outcomes[0][1]
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize(("call", "transaction"), PATH_CALLS)
    def test_chained_protocol_paths(self, request, monkeypatch, tmp_path, call, transaction):
        # GH-1491: as in S3FileSystem, a path with the "s3::" protocol names
        # what the "s3://" path names.
        outcomes = self._path_call_outcomes(
            monkeypatch, tmp_path, call, transaction, (s3_uri, chained_s3_uri)
        )
        if request.node.callspec.id == "tree":
            # tree() names its root by the path as given.
            root, _, rest = outcomes[1][0].partition("\n")
            assert root == "s3::bucket/dir"
            outcomes[1] = (f"s3://bucket/dir\n{rest}", *outcomes[1][1:])
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda fs, dst: fs.copy("s3://bucket/key", dst), id="copy"),
            pytest.param(lambda fs, dst: fs.mv("s3://bucket/key", dst), id="mv"),
            pytest.param(lambda fs, dst: fs.cp_file("s3://bucket/key", dst), id="cp_file"),
            pytest.param(lambda fs, dst: fs.pipe_file(dst, b"x"), id="pipe_file"),
        ],
    )
    @pytest.mark.parametrize("dst", ["s3://s3a://bucket/new", "s3::s3://bucket/new"])
    def test_doubled_protocol_destination(self, call, dst):
        # GH-1491: as in S3FileSystem, a destination that starts with two
        # protocols writes nothing, also after a valid source.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"key"})
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            call(fs, dst)
        assert sorted(store) == ["key"]
        assert [name for name, _ in requests if name != "head_object"] == []

    def test_mapper_of_chained_root(self):
        # GH-1491: as in S3FileSystem, a store rooted at "s3::" reads the keys
        # that one rooted at "s3://" reads.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"key"})
        fs.get_mapper("s3::")["bucket/key"]
        assert [(name, r["Bucket"], r["Key"], "VersionId" in r) for name, r in requests] == [
            ("get_object", "bucket", "key", False)
        ]

    @pytest.mark.parametrize("protocol", [("other", "s3", "s3a"), "s3a"])
    def test_mapper_of_relative_root_in_subclass(self, monkeypatch, protocol):
        # A root that does not start with a "::" protocol of the class is
        # passed as it is: the check touches the root as given, where a
        # protocol added by fsspec would not parse.
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=0))

        class Filesystem(AioS3FileSystem):
            pass

        Filesystem.protocol = protocol
        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"dir/a", "key"})
        assert fs.get_mapper("bucket/dir", check=True).root == "bucket/dir"
        assert ("put_object", f"dir/{uuid.UUID(int=0).hex}", None) in s3_request_targets(requests)
        # A root with the first protocol of the class, chained, reads its keys.
        first = protocol if isinstance(protocol, str) else protocol[0]
        requests.clear()
        fs.get_mapper(f"{first}::")["bucket/key"]
        assert [(name, r["Bucket"], r["Key"], "VersionId" in r) for name, r in requests] == [
            ("get_object", "bucket", "key", False)
        ]

    @pytest.mark.parametrize(
        ("call", "transaction"),
        [c for c in PATH_CALLS if c.id != "unstrip_protocol"],
    )
    def test_doubled_protocol_paths(self, tmp_path, call, transaction):
        # GH-1491: as in S3FileSystem, a path that starts with two protocols
        # raises ValueError before any request.
        local = tmp_path / "local"
        local.mkdir()
        (local / "src").write_bytes(b"a")
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"key", "dir/a"})
        before = sorted(store)
        with (
            pytest.raises(ValueError, match="Invalid S3 path format s3://s3://bucket/"),
            fs.transaction if transaction else contextlib.nullcontext(),
        ):
            call(fs, doubled_s3_uri, local)
        assert (requests, sorted(store), [f.name for f in local.iterdir()]) == (
            [],
            before,
            ["src"],
        )

    @pytest.mark.parametrize(("call", "transaction"), [c for c in PATH_CALLS if c.id != "glob"])
    def test_s3path_paths(self, request, monkeypatch, tmp_path, call, transaction):
        # GH-1491: as in S3FileSystem, every method takes an S3Path, which
        # names what the path string of its bucket and key names.
        outcomes = self._path_call_outcomes(
            monkeypatch, tmp_path, call, transaction, (s3_uri, typed_s3_path)
        )
        if request.node.callspec.id == "tree":
            root, _, rest = outcomes[1][0].partition("\n")
            assert root == "bucket/dir"
            outcomes[1] = (f"s3://bucket/dir\n{rest}", *outcomes[1][1:])
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize(("call", "transaction"), PATH_CALLS)
    def test_subclass_protocol_paths(self, request, monkeypatch, tmp_path, call, transaction):
        # GH-1491, GH-1647 (item 6): a subclass reads its paths with its own
        # protocols before the internal S3FileSystem, whose protocols are
        # s3 and s3a, receives them; an expanded get() raised ValueError.
        class Filesystem(AioS3FileSystem):
            protocol = ("other",)

        outcomes = self._path_call_outcomes(
            monkeypatch,
            tmp_path,
            call,
            transaction,
            (s3_uri, other_uri),
            (AioS3FileSystem, Filesystem),
        )
        if request.node.callspec.id in ("tree", "unstrip_protocol", "get_mapper"):
            outcomes[1] = (outcomes[1][0].replace("other://", "s3://"), *outcomes[1][1:])
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize(
        ("call", "transaction"), [c for c in PATH_CALLS if c.id != "unstrip_protocol"]
    )
    @pytest.mark.parametrize("convert", [s3_uri, other_doubled_uri])
    def test_subclass_rejects_other_protocols(self, tmp_path, call, transaction, convert):
        # GH-1491: as in S3FileSystem, a subclass rejects a protocol that is
        # not one of its own, which the internal S3FileSystem would remove.
        class Filesystem(AioS3FileSystem):
            protocol = ("other",)

        local = tmp_path / "local"
        local.mkdir()
        (local / "src").write_bytes(b"a")
        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"key", "dir/a"})
        before = sorted(store)
        with (
            pytest.raises(ValueError, match="Invalid S3 path format"),
            fs.transaction if transaction else contextlib.nullcontext(),
        ):
            call(fs, convert, local)
        assert (requests, sorted(store), [f.name for f in local.iterdir()]) == ([], before, ["src"])

    def test_subclass_invalidates_its_paths(self):
        # GH-1647 (item 6): invalidate_cache() of a subclass reads the path
        # with its protocols; the internal S3FileSystem left "other://" in
        # the name and kept the cached listing.
        class Filesystem(AioS3FileSystem):
            protocol = ("other",)

        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"dir/a"})
        fs.ls("other://bucket/dir")
        fs.invalidate_cache("other://bucket/dir")
        fs.ls("other://bucket/dir")
        assert [name for name, _ in requests] == ["list_objects_v2", "list_objects_v2"]

    def _path_call_outcomes(
        self, monkeypatch, tmp_path, call, transaction, converters, classes=None
    ):
        """Run a call of ``PATH_CALLS`` with each converter of its paths, on a fresh store.

        Args:
            monkeypatch: The pytest fixture.
            tmp_path: The local directory of the calls.
            call: The call.
            transaction: Whether to run the call in a transaction.
            converters: The converters of the paths.
            classes: The filesystem class of each converter;
                ``AioS3FileSystem`` for all of them if None.

        Returns:
            The result, the requests, the keys of the store and the local
            files of each call.
        """
        # The check of get_mapper() writes a key named by uuid4().
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=0))
        outcomes = []
        for convert, cls in zip(
            converters, classes or [AioS3FileSystem] * len(converters), strict=True
        ):
            local = tmp_path / convert.__name__
            local.mkdir()
            (local / "src").write_bytes(b"a")
            fs = cls(key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True)
            store, requests = serve_s3_keys(fs._sync_fs, {"key", "dir/a"})
            with fs.transaction if transaction else contextlib.nullcontext():
                result = call(fs, convert, local)
            files = sorted(f.relative_to(local).as_posix() for f in local.rglob("*"))
            outcomes.append((result, sorted(map(repr, requests)), sorted(store), files))
        return outcomes

    @pytest.mark.asyncio
    async def test_walks_list_listed_prefixes(self):
        # GH-1401: the walks and the tree list a listed directory by its
        # common prefix, as those of S3FileSystem do, not by parsing its name.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"a/dir?versionId=v1/z", "a/e//f"})
        expected = [
            ("bucket/a", ["dir?versionId=v1", "e"], []),
            ("bucket/a/dir?versionId=v1", [], ["z"]),
            ("bucket/a/e", [""], []),
            ("bucket/a/e/", [], ["f"]),
        ]

        assert [step async for step in fs._walk("s3://bucket/a")] == expected
        assert list(fs.walk("s3://bucket/a")) == expected
        assert fs.tree("bucket/a", recursion_limit=2) == (
            "bucket/a\n├── dir?versionId=v1\n│   └── z\n└── e\n    └── "
        )
        # As in fsspec, the walks yield a path whose listing fails with no
        # entries.
        assert [step async for step in fs._walk("s3://bucket/missing")] == [
            ("bucket/missing", [], [])
        ]
        assert list(fs.walk("s3://bucket/missing")) == [("bucket/missing", [], [])]

    @pytest.mark.asyncio
    async def test_walk_skips_directories_removed_from_the_names(self):
        # GH-1519: as in fsspec, a directory that the caller removes from the
        # names of a directory yielded before those below it is not walked.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a/b/x", "a/c/y"})
        steps = []
        async for step in fs._walk("s3://bucket/a"):
            steps.append(step)
            if step[0] == "bucket/a":
                step[1].remove("b")
        assert steps == [("bucket/a", ["c"], []), ("bucket/a/c", [], ["y"])]
        assert [r["Prefix"] for _, r in requests] == ["a/", "a/c/"]

    @pytest.mark.parametrize(
        ("path", "kwargs", "expected"),
        [
            pytest.param(
                "s3://bucket/missing",
                {"yield_failed": False},
                [("bucket/missing", [], [])],
                id="yield_failed",
            ),
            pytest.param(
                "s3://bucket/a", {"directory": "x"}, [("bucket/a", [], ["x"])], id="directory"
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_walk_ignores_other_keyword_arguments(self, path, kwargs, expected):
        # GH-1519: as S3FileSystem.walk() does, in both forms.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"a/x"})
        assert [step async for step in fs._walk(path, **kwargs)] == expected
        assert list(fs.walk(path, **kwargs)) == expected

    @pytest.mark.asyncio
    async def test_walk_calls_on_error_while_handling_the_error(self):
        # GH-1519: as in fsspec, so that the error is also the one that is
        # handled, which a bare raise in on_error raises again.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, set())
        seen = []

        def on_error(e):
            seen.append((e, sys.exc_info()[1]))

        assert [s async for s in fs._walk("s3://bucket/missing", on_error=on_error)] == [
            ("bucket/missing", [], [])
        ]
        assert list(fs.walk("s3://bucket/missing", on_error=on_error)) == [
            ("bucket/missing", [], [])
        ]
        assert len(seen) == 2
        assert all(isinstance(e, FileNotFoundError) and handled is e for e, handled in seen)

    @pytest.mark.asyncio
    async def test_walk_reports_errors_in_the_event_loop(self):
        # GH-1401: as in fsspec, _walk() calls on_error in the event loop.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, set())
        threads = []

        steps = [
            step
            async for step in fs._walk(
                "s3://bucket/missing", on_error=lambda e: threads.append(threading.current_thread())
            )
        ]
        assert steps == [("bucket/missing", [], [])]
        assert threads == [threading.current_thread()]

    @pytest.mark.asyncio
    async def test_walk_cancellation_sends_no_further_listing(self):
        # GH-1401: _walk() awaits each listing on its own, so a cancellation
        # during a listing sends no further one, also when walking bottom up.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a/b/c"})
        serve = fs._sync_fs._core.call
        started, release = threading.Event(), threading.Event()

        def call(method, **request):
            if not started.is_set():
                started.set()
                release.wait(EVENT_TIMEOUT)
            return serve(method, **request)

        fs.core.call = call
        task = asyncio.ensure_future(anext(fs._walk("s3://bucket/a", topdown=False)))
        assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert [name for name, _ in requests] == ["list_objects_v2"]

    @pytest.mark.parametrize(
        ("call", "result", "sent"),
        [
            pytest.param(
                lambda fs: fs._rm("s3://bucket/a", recursive=True),
                None,
                [
                    ("delete_objects", "a", None),
                    ("delete_objects", "a/x", None),
                    ("delete_objects", "a/x?versionId=v1", None),
                ],
                id="rm",
            ),
            pytest.param(
                lambda fs: fs._cat("s3://bucket/a/*"),
                {"bucket/a/x": b"aa", "bucket/a/x?versionId=v1": b"aa"},
                [("get_object", "a/x", None), ("get_object", "a/x?versionId=v1", None)],
                id="cat",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_fan_outs_act_on_listed_keys(self, call, result, sent):
        # GH-1402: the asynchronous fan-outs act on the keys that a listing
        # returns, as those of S3FileSystem do, never on the version that
        # parsing a name would give.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a/x", "a/x?versionId=v1"})
        assert await await_bounded(call(fs)) == result
        assert s3_request_targets(requests) == sent

    @pytest.mark.parametrize(
        ("call", "stored", "copied", "deleted"),
        [
            pytest.param(
                lambda fs: fs._copy("s3://bucket/a", "s3://bucket/b", recursive=True),
                {"a/x", "a/x?versionId=null", "b/x", "b/x?versionId=null"},
                [("a/x", None, "b/x"), ("a/x?versionId=null", None, "b/x?versionId=null")],
                [],
                id="copy",
            ),
            pytest.param(
                lambda fs: fs._copy("s3://bucket/a/*", "s3://bucket/c/"),
                {"a/x", "a/x?versionId=null", "c/x", "c/x?versionId=null"},
                [("a/x", None, "c/x"), ("a/x?versionId=null", None, "c/x?versionId=null")],
                [],
                id="copy-glob",
            ),
            pytest.param(
                lambda fs: fs._mv("s3://bucket/a", "s3://bucket/b", recursive=True),
                {"b/x", "b/x?versionId=null"},
                [("a/x", None, "b/x"), ("a/x?versionId=null", None, "b/x?versionId=null")],
                [("delete_objects", "a/x", None), ("delete_objects", "a/x?versionId=null", None)],
                id="mv",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_copies_act_on_listed_keys(self, call, stored, copied, deleted):
        # GH-1403: the asynchronous copies act on the keys that a listing
        # returns, as those of S3FileSystem do.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"a/x", "a/x?versionId=null"})
        await await_bounded(call(fs))
        assert store == stored
        assert s3_copy_targets(requests) == copied
        assert [t for t in s3_request_targets(requests) if t[0] == "delete_objects"] == deleted

    @pytest.mark.asyncio
    async def test_get_downloads_listed_keys(self, tmp_path):
        # GH-1403: _get() downloads the keys that a listing returns as get()
        # does, with the branches of the callback named after them as strings.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a/x", "a/x?versionId=null"})
        callback = BranchRecordingCallback()
        await await_bounded(
            fs._get("s3://bucket/a", str(tmp_path / "out"), recursive=True, callback=callback)
        )
        assert sorted(os.listdir(tmp_path / "out")) == ["x", "x?versionId=null"]
        assert [t for t in s3_request_targets(requests) if t[0] == "get_object"] == [
            ("get_object", "a/x", None),
            ("get_object", "a/x?versionId=null", None),
        ]
        assert sorted(callback.sources) == ["bucket/a", "bucket/a/x", "bucket/a/x?versionId=null"]

    @pytest.mark.parametrize(
        ("source", "kwargs", "sent"),
        [
            pytest.param(
                "x?versionId=v1", {}, [("put_object", "up/x?versionId=v1", None)], id="file"
            ),
            pytest.param(
                "", {"recursive": True}, [("put_object", "up/x?versionId=v1", None)], id="dir"
            ),
            pytest.param(
                "x?versionId=v1",
                {"mode": "create"},
                [
                    ("head_object", "up/x?versionId=v1", None),
                    ("put_object", "up/x?versionId=v1", "*"),
                ],
                id="create",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_put_names_destinations_after_local_files(self, tmp_path, source, kwargs, sent):
        # GH-1404: _put() writes the keys named after local files as put()
        # does, with the branches of the callback named after them as strings.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "x?versionId=v1").write_bytes(b"aa")
        callback = BranchRecordingCallback()
        await await_bounded(
            fs._put(f"{tmp_path}/{source}", "s3://bucket/up/", callback=callback, **kwargs)
        )
        assert store == {"up/x?versionId=v1"}
        assert [
            (name, request.get("Key"), request.get("IfNoneMatch"))
            for name, request in requests
            if name != "list_objects_v2"
        ] == sent
        assert callback.destinations == ["bucket/up/x?versionId=v1"]

    @pytest.mark.parametrize("run", ["sync", "async"])
    @pytest.mark.parametrize("glob", [False, True])
    @pytest.mark.asyncio
    async def test_put_strips_listed_destinations(self, tmp_path, run, glob):
        # GH-1482: the destinations given in a list reach put_file() and the
        # branches of the callback without their protocol, also for the files
        # of a glob, unlike the sources of two lists of get().
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "a").write_bytes(b"a")
        (tmp_path / "b").write_bytes(b"b")
        sources = f"{tmp_path}/*" if glob else [str(tmp_path / "a"), str(tmp_path / "b")]
        destinations = ["s3://bucket/up/a", "s3::bucket/up/b"]
        received = []
        callback = BranchRecordingCallback()
        if run == "sync":
            put_file = fs._sync_fs.put_file

            def recording_put_file(lpath, rpath, **kwargs):
                received.append(rpath)
                return put_file(lpath, rpath, **kwargs)

            fs._sync_fs.put_file = recording_put_file
            fs._sync_fs.put(sources, destinations, callback=callback)
        else:
            put_file = fs._put_file

            async def recording_put_file(lpath, rpath, **kwargs):
                received.append(rpath)
                return await put_file(lpath, rpath, **kwargs)

            fs._put_file = recording_put_file
            await await_bounded(fs._put(sources, destinations, callback=callback))
        assert store == {"up/a", "up/b"}
        assert sorted(received) == ["bucket/up/a", "bucket/up/b"]
        assert sorted(callback.destinations) == ["bucket/up/a", "bucket/up/b"]

    @pytest.mark.parametrize("run", ["sync", "async"])
    @pytest.mark.parametrize(
        ("sources", "destinations", "uploaded"),
        [
            pytest.param(["a"], ["s3://bucket/dir/"], {"dir/"}, id="slash"),
            pytest.param(["a"], ["s3://bucket//"], {"/"}, id="root-key"),
            # Two keys, which were the same destination.
            pytest.param(["a", "b"], ["s3://bucket/d", "s3://bucket/d/"], {"d", "d/"}, id="pair"),
            # A source that is expanded is paired as in fsspec, which strips
            # the destinations.
            pytest.param("a*", ["s3://bucket/dir/"], {"dir"}, id="expanded"),
        ],
    )
    @pytest.mark.asyncio
    async def test_put_paired_destinations_key_as_written(
        self, tmp_path, run, sources, destinations, uploaded
    ):
        # GH-1647: put() with lists of both local files and destinations
        # writes each destination at its key as written, as put_file() and
        # paired copy() and mv() do. It wrote the key without the trailing
        # slashes.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "a").write_bytes(b"a")
        (tmp_path / "b").write_bytes(b"b")
        if isinstance(sources, list):
            lpath = [str(tmp_path / name) for name in sources]
        else:
            lpath = f"{tmp_path}/{sources}"
        if run == "sync":
            fs._sync_fs.put(lpath, destinations)
        else:
            await await_bounded(fs._put(lpath, destinations))
        assert store == uploaded

    @pytest.mark.parametrize("run", ["sync", "async"])
    @pytest.mark.parametrize(
        ("destination", "match", "uploaded"),
        [
            pytest.param("https://bad/key", "Invalid S3 path", set(), id="not-s3"),
            pytest.param("bucket/x?versionId=v1", "version", set(), id="version"),
            # put_file() writes nothing to a destination without a key, so two
            # of them are no conflict.
            pytest.param("bucket", None, {"ok"}, id="no-key"),
        ],
    )
    @pytest.mark.asyncio
    async def test_put_checks_destinations_first(self, tmp_path, run, destination, match, uploaded):
        # GH-1482: put() and _put() raise for a destination that put_file()
        # would reject before anything is uploaded, one file at a time.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        sources = []
        for name in ("a", "b", "c"):
            (tmp_path / name).write_bytes(b"x")
            sources.append(str(tmp_path / name))
        args = (sources, ["bucket/ok", destination, "bucket/"])

        async def transfer():
            if run == "sync":
                fs._sync_fs.put(*args, batch_size=1)
            else:
                await await_bounded(fs._put(*args, batch_size=1))

        if match is None:
            await transfer()
        else:
            with pytest.raises(ValueError, match=match):
                await transfer()
        assert store == uploaded

    @pytest.mark.parametrize("run", ["sync", "async"])
    @pytest.mark.asyncio
    async def test_put_counts_local_files(self, tmp_path, run):
        # GH-1482: put() and _put() size and advance the callback by the
        # local files, without the directories of a recursive copy.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "src" / "empty").mkdir(parents=True)
        (tmp_path / "src" / "a").write_bytes(b"a")
        callback = _RecordingCallback()
        if run == "sync":
            fs._sync_fs.put(
                str(tmp_path / "src"), "s3://bucket/up/", recursive=True, callback=callback
            )
        else:
            await await_bounded(
                fs._put(str(tmp_path / "src"), "s3://bucket/up/", recursive=True, callback=callback)
            )
        assert store == {"up/src/a"}
        assert callback.events == [("size", 1), ("update", 1)]

    @pytest.mark.parametrize("run", ["sync", "async"])
    @pytest.mark.parametrize("method", ["get", "put"])
    @pytest.mark.asyncio
    async def test_failed_transfer_advances_progress(self, tmp_path, run, method):
        # GH-1482: get() and put() advance the callback as each transfer
        # ends, also a failed one, as _get() and _put() do.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, set())
        if method == "get":
            # A missing object. GH-1654: not an object paired with an existing
            # local directory, which the check rejects before any download.
            args, error = (["bucket/missing"], [str(tmp_path / "out")]), FileNotFoundError
        else:
            args, error = ([str(tmp_path / "missing")], ["bucket/x"]), FileNotFoundError
        callback = _RecordingCallback()

        async def transfer():
            if run == "sync":
                getattr(fs._sync_fs, method)(*args, callback=callback)
            else:
                await await_bounded(getattr(fs, f"_{method}")(*args, callback=callback))

        with pytest.raises(error):
            await transfer()
        assert callback.events == [("size", 1), ("update", 1)]

    def test_put_in_transaction_names_destinations_after_local_files(self, tmp_path):
        # GH-1404: in a transaction, the file of a destination named after a
        # local file joins the transaction of this filesystem.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "x?versionId=v1").write_bytes(b"aa")
        with fs.transaction:
            fs.put(str(tmp_path / "x?versionId=v1"), "s3://bucket/up/")
            assert store == set()
        assert store == {"up/x?versionId=v1"}

    @pytest.mark.asyncio
    async def test_transfers_run_through_branch_coro(self, tmp_path):
        # GH-1404: as in fsspec, each download and upload runs through the
        # callback's branch_coro(), with the paths named as strings.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"a/x?versionId=null"})
        (tmp_path / "x?versionId=v1").write_bytes(b"aa")
        finished = []

        class Recording(Callback):
            def branch_coro(self, fn):
                run = super().branch_coro(fn)

                async def recorded(path1, path2, **kwargs):
                    result = await run(path1, path2, **kwargs)
                    finished.append((path1, path2))
                    return result

                return recorded

        await await_bounded(
            fs._get("s3://bucket/a/*", str(tmp_path / "out") + "/", callback=Recording())
        )
        await await_bounded(
            fs._put(str(tmp_path / "x?versionId=v1"), "s3://bucket/up/", callback=Recording())
        )
        assert finished == [
            ("bucket/a/x?versionId=null", str(tmp_path / "out" / "x?versionId=null")),
            (str(tmp_path / "x?versionId=v1"), "bucket/up/x?versionId=v1"),
        ]

    @pytest.mark.asyncio
    async def test_transfers_are_wrapped_before_they_run(self, tmp_path):
        # GH-1404: as in fsspec, the callback wraps every transfer before any
        # runs, also when batch_size lets one run at a time.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        for name in ("x", "y"):
            (tmp_path / name).write_bytes(b"aa")
        wrapped = asyncio.Event()

        class AllWrapped(Callback):
            count = 0

            def branch_coro(self, fn):
                run = super().branch_coro(fn)
                self.count += 1
                if self.count == 2:
                    wrapped.set()

                async def wait_then_run(path1, path2, **kwargs):
                    await wrapped.wait()
                    return await run(path1, path2, **kwargs)

                return wait_then_run

        await await_bounded(
            fs._put(
                [str(tmp_path / "x"), str(tmp_path / "y")],
                ["s3://bucket/up/x", "s3://bucket/up/y"],
                callback=AllWrapped(),
                batch_size=1,
            )
        )
        assert store == {"up/x", "up/y"}

    @pytest.mark.asyncio
    async def test_cancelled_put_starts_no_waiting_transfer(self, tmp_path):
        # GH-1404: a transfer whose branch_coro() wrapper waits before it
        # starts belongs to the batch, so a cancellation of _put() stops it
        # and it uploads nothing afterwards.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "x").write_bytes(b"aa")
        waiting, release = asyncio.Event(), asyncio.Event()
        stopped = []

        class Waiting(Callback):
            def branch_coro(self, fn):
                run = super().branch_coro(fn)

                async def wait_then_run(path1, path2, **kwargs):
                    waiting.set()
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        stopped.append(path2)
                        raise
                    return await run(path1, path2, **kwargs)

                return wait_then_run

        task = asyncio.ensure_future(
            fs._put(str(tmp_path / "x"), "s3://bucket/up/", callback=Waiting())
        )
        await await_bounded(waiting.wait())
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        # The waiting wrapper was cancelled, and waited for, before _put() raised.
        assert stopped == ["bucket/up/x"]
        assert store == set()

    @pytest.mark.asyncio
    async def test_du_cancellation_sends_no_further_request(self):
        # GH-1519: du() looks up a bucket that withdirs includes before it
        # lists the keys, so a cancellation during the listing sends nothing
        # more.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a/x", "a/y"})
        serve = fs._sync_fs._core.call
        started, release = threading.Event(), threading.Event()

        def call(method, **request):
            if getattr(method, "__name__", "") == "list_objects_v2" and not started.is_set():
                started.set()
                release.wait(EVENT_TIMEOUT)
            return serve(method, **request)

        fs.core.call = call
        task = asyncio.ensure_future(fs._du("s3://bucket", withdirs=True))
        assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert [name for name, _ in requests] == ["head_bucket", "list_objects_v2"]

    @pytest.mark.parametrize("path", ["s3://bucket/dir", None])
    def test_invalidate_cache(self, path):
        # invalidate_cache() clears the listings that the asynchronous methods
        # cache, which the synchronous filesystem holds. The cache is enabled
        # here, whatever fsspec's configuration says.
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            use_listings_cache=True,
            listings_expiry_time=None,
            skip_instance_cache=True,
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"dir/a"})

        fs.ls("s3://bucket/dir")
        fs.ls("s3://bucket/dir")
        assert len(requests) == 1
        fs.invalidate_cache(path)
        fs.ls("s3://bucket/dir")
        assert len(requests) == 2

    @pytest.mark.asyncio
    async def test_max_workers_none(self):
        # None takes the connection pool of the S3 client for the threads of
        # the filesystem, its request pool, and as the default max_workers of
        # its files and copies (GH-1332; it used to take the default of
        # ThreadPoolExecutor). The files and copies used to fail with it.
        fs = AioS3FileSystem(client=mock_client(7), max_workers=None, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        assert fs._thread_pool.max_workers == sync_fs._request_pool.max_workers == 7
        sync_fs._info_entry = mock.MagicMock(return_value={"name": "bucket/key"})

        assert await fs._info("s3://bucket/key") == {"name": "bucket/key"}
        # A multipart copy and a file without max_workers of their own.
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        sync_fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        sync_fs.core.put_object = mock.MagicMock()
        # The HeadObject of the source, with 2 parts of the default block size.
        sync_fs.core.call = mock.MagicMock(
            return_value={"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
        )
        self._large_source(sync_fs)
        await fs._copy_file(
            S3Path("bucket", "src"),
            S3Path("bucket", "dst"),
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )
        assert sync_fs.core.upload_part_copy.call_count == 2
        sync_fs.core.complete_multipart_upload.assert_called_once()

        def write():
            with fs.open("s3://bucket/key", "wb") as f:
                f.write(b"a")

        await asyncio.to_thread(write)
        sync_fs.core.put_object.assert_called_once()

    @pytest.mark.parametrize("cancellations", [1, 2])
    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_cancelled(self, cancellations):
        # GH-1046: a cancellation waits for the part copies that are running,
        # aborts the upload, and is re-raised, as S3FileSystem does on an
        # interrupt. A repeated cancellation returns without stopping the
        # cleanup.
        fs = AioS3FileSystem(client=mock_client(), max_workers=2, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        events = []
        lock = threading.Lock()
        started = threading.Semaphore(0)
        release = threading.Event()
        aborted = threading.Event()

        def upload_part_copy(**kw):
            part_number = kw["part_number"]
            with lock:
                events.append(f"start {part_number}")
            started.release()
            # The finally blocks of the test always release it.
            release.wait()
            with lock:
                events.append(f"end {part_number}")
            return SimpleNamespace(etag='"e"', part_number=part_number)

        def abort_multipart_upload(*args, **kwargs):
            events.append("abort")
            aborted.set()

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        # The HeadObject of the source, with 3 parts of the default block size.
        size = 3 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        sync_fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)

        task = asyncio.ensure_future(
            fs._copy_file(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            for _ in range(2):
                assert await asyncio.to_thread(started.acquire, timeout=5)
            # The running parts are held until the copy has been cancelled.
            for _ in range(cancellations):
                task.cancel()
                # Lets the copy enter its cleanup.
                await asyncio.sleep(0)
            if cancellations > 1:
                # The repeated cancellation returns while the parts still run.
                assert task.done()
                assert events[2:] == []
            else:
                assert not task.done()
        except BaseException:
            task.cancel()
            raise
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert await asyncio.to_thread(aborted.wait, 5)

        # Part 3 waits for a worker and is not started after the cancellation.
        assert sorted(events[:2]) == ["start 1", "start 2"]
        assert sorted(events[2:4]) == ["end 1", "end 2"]
        assert events[4:] == ["abort"]
        sync_fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_copy_object_stopped_sends_no_request(self):
        # GH-1520: as in S3FileSystem, a copy with a single CopyObject request
        # in a stopped scope sends nothing and raises the stop. The async copy
        # used to send it.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"src"})
        stop = threading.Event()
        stop.set()
        with stop_retries_on(stop), pytest.raises(asyncio.CancelledError):
            await await_bounded(fs._cp_file("s3://bucket/src", "s3://bucket/dst"))
        assert requests == []

    @pytest.mark.asyncio
    async def test_copy_cancelled_while_its_requests_are_queued(self):
        # GH-1520: a cancelled copy whose creation waits for a thread of the
        # request pool, which other work holds, ends within the second in
        # which the stop is checked, without waiting for that thread, and
        # sends nothing.
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.call = mock.MagicMock(
            return_value={"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
        )
        sync_fs.core.create_multipart_upload = mock.MagicMock()
        sync_fs.core.abort_multipart_upload = mock.MagicMock()
        release = threading.Event()
        held = sync_fs._request_pool.submit(release.wait, EVENT_TIMEOUT)
        queued = threading.Event()
        submit_to = _S3PoolScope.submit_to

        def record_creation(scope, future, fn, *args, **kwargs):
            # The first request of the copy is its creation.
            submit_to(scope, future, fn, *args, **kwargs)
            queued.set()

        patch = mock.patch.object(
            _S3PoolScope, "submit_to", autospec=True, side_effect=record_creation
        )
        patch.start()
        task = asyncio.ensure_future(
            fs._copy_file(
                "bucket/src",
                "bucket/dst",
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            # The creation is queued behind the held thread.
            assert await asyncio.to_thread(queued.wait, EVENT_TIMEOUT)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task, timeout=3)
            assert not held.done()
        finally:
            release.set()
            patch.stop()
        sync_fs.core.create_multipart_upload.assert_not_called()
        sync_fs.core.abort_multipart_upload.assert_not_called()

    def test_copy_interrupted_while_scheduled_does_not_run(self):
        # GH-1520: an interrupt of the event loop, such as KeyboardInterrupt,
        # while a copy waits for a thread of the filesystem keeps the copy
        # from running afterward, as the removed copy driver kept its
        # completion from running (GH-1230).
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        copy_file = mock.MagicMock(return_value=True)
        fs._sync_fs._copy_file = copy_file
        release = threading.Event()
        held = fs._thread_pool.submit(release.wait, EVENT_TIMEOUT)
        submit_to = S3ThreadPool.submit_to

        def interrupt_after_queueing(pool, future, fn, *args, **kwargs):
            submit_to(pool, future, fn, *args, **kwargs)
            raise KeyboardInterrupt

        async def copy():
            await fs._copy_file("bucket/src", "bucket/dst")

        try:
            with (
                mock.patch.object(
                    S3ThreadPool, "submit_to", autospec=True, side_effect=interrupt_after_queueing
                ),
                pytest.raises(KeyboardInterrupt),
            ):
                asyncio.run(copy())
        finally:
            release.set()
        held.result(EVENT_TIMEOUT)
        shutdown_bounded(fs._thread_pool)
        copy_file.assert_not_called()

    def test_transaction_write_interrupted_is_not_committed(self):
        # GH-1520: an interrupt, such as KeyboardInterrupt, that reaches a
        # write of a transaction while it waits keeps its file out of the
        # transaction, as a cancellation does, so that a caller that handles
        # the interrupt and ends the transaction does not commit the file
        # before the stopped write discards it.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        file = mock.MagicMock()
        fs._open = mock.MagicMock(return_value=file)
        opened, release = threading.Event(), threading.Event()

        def write(open_file):
            open_file("bucket/key", "wb")
            opened.set()
            release.wait(EVENT_TIMEOUT)

        submit = fs._thread_pool.submit

        async def interrupted_run(fn, /, *args, **kwargs):
            # The write runs, and the wait for it is interrupted once its file
            # has joined the transaction, while the write still runs.
            submit(fn, *args, **kwargs)
            assert await asyncio.to_thread(opened.wait, EVENT_TIMEOUT)
            assert file in fs.transaction.files
            raise KeyboardInterrupt

        fs._thread_pool.run = interrupted_run
        try:
            with fs.transaction:
                with pytest.raises(KeyboardInterrupt):
                    asyncio.run(fs._write_in_transaction(write))
                assert file not in fs.transaction.files
        finally:
            release.set()
        # The stopped write discards its file once it ends.
        poll_until(lambda: file.discard.called, "the file was not discarded")
        file.commit.assert_not_called()

    def test_transaction_write_discard_refused(self, caplog):
        # GH-1520: when the filesystem refuses to run the discard of a write
        # that had ended before an interrupt of its wait, the refusal is
        # logged and the interrupt is raised, with the file out of the
        # transaction.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        file = mock.MagicMock()
        fs._open = mock.MagicMock(return_value=file)

        def write(open_file):
            open_file("bucket/key", "wb")

        pool = fs._thread_pool

        async def interrupted_run(fn, /, *args, **kwargs):
            # The write ends unstopped, and then its wait is interrupted, and
            # the pool refuses further calls.
            pool.submit(fn, *args, **kwargs).result(EVENT_TIMEOUT)
            assert file in fs.transaction.files
            pool.submit = mock.MagicMock(side_effect=RuntimeError("refused discard 1520"))
            raise KeyboardInterrupt

        pool.run = interrupted_run
        with fs.transaction:
            with (
                caplog.at_level(logging.ERROR, logger="pyathena.filesystem.s3_async"),
                pytest.raises(KeyboardInterrupt),
            ):
                asyncio.run(fs._write_in_transaction(write))
            assert file not in fs.transaction.files
        assert "refused discard 1520" in caplog.text
        # Scheduled once, and not attempted otherwise.
        pool.submit.assert_called_once()
        file.commit.assert_not_called()
        file.discard.assert_not_called()

    @pytest.mark.asyncio
    async def test_copy_cancelled_during_lookup_sends_no_further_request(self):
        # GH-1520: a copy cancelled while it looks up its source, whose size
        # needs a multipart copy, sends none of the lookups of the plan.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        started, release = threading.Event(), threading.Event()
        info = S3Object(
            init={"ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="src",
        )

        def info_entry(*args, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return info

        sync_fs._info_entry = info_entry
        sync_fs.core.call = mock.MagicMock()
        task = asyncio.ensure_future(fs._copy_file("bucket/src", "bucket/dst"))
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            task.cancel()
            await asyncio.sleep(0.1)
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        sync_fs.core.call.assert_not_called()

    @pytest.mark.asyncio
    async def test_copy_invalidates_destination_after_second_cancellation(self):
        # GH-1520: after a second cancellation, which ends the wait, the copy
        # ends in its thread, which then invalidates the cached entries of
        # the destination, so that an entry cached in the meantime is not
        # left stale. The invalidation used to run when the coroutine
        # returned, before the copy had written the destination.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"src"})
        serve = fs.core.call
        started, release, ended = threading.Event(), threading.Event(), threading.Event()

        def call(method, **request):
            if method.__name__ != "copy_object":
                return serve(method, **request)
            started.set()
            release.wait(EVENT_TIMEOUT)
            try:
                return serve(method, **request)
            finally:
                ended.set()

        fs.core.call = call
        destination = S3Path("bucket", "dst")
        cache = fs._sync_fs._listing_cache
        task = asyncio.ensure_future(fs._cp_file("s3://bucket/src", "s3://bucket/dst"))
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            task.cancel()
            await asyncio.sleep(0.1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
            # A lookup of the destination while the copy still runs.
            cache.put_lookup(destination, {}, S3Object.directory("bucket", "dst"))
        finally:
            release.set()
        assert await asyncio.to_thread(ended.wait, EVENT_TIMEOUT)
        await wait_until(lambda: cache.get_lookup(destination, {}) is None)

    @pytest.mark.parametrize("exit_with", ["close", "with", "async with"])
    @pytest.mark.asyncio
    async def test_close_releases_threads(self, exit_with):
        # GH-1209: close(), also at the end of a with block, ends the threads
        # of the filesystem, which stays usable with new ones.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        threads = []

        def exists(path, **kwargs):
            threads.append(threading.current_thread())
            return True

        fs._sync_fs.exists = mock.MagicMock(side_effect=exists)
        if exit_with == "close":
            assert await fs._exists("s3://bucket/key")
            fs.close()
        elif exit_with == "with":
            with fs:
                assert await fs._exists("s3://bucket/key")
        else:
            async with fs:
                assert await fs._exists("s3://bucket/key")
        await asyncio.to_thread(threads[0].join, EVENT_TIMEOUT)
        assert not threads[0].is_alive()

        assert await fs._exists("s3://bucket/key")
        assert threads[1] is not threads[0]
        fs.close()

    def test_close_releases_request_threads(self):
        # GH-1332: close() also ends the threads of the request pool of the
        # internal S3FileSystem, which the files and parallel requests share.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        threads = []
        fs._sync_fs._request_pool.submit(lambda: threads.append(threading.current_thread())).result(
            EVENT_TIMEOUT
        )
        fs.close()
        threads[0].join(EVENT_TIMEOUT)
        assert not threads[0].is_alive()

    @pytest.mark.parametrize("cancel", [False, True])
    @pytest.mark.asyncio
    async def test_close_during_multipart_copy(self, cancel):
        # GH-1209: a copy that runs at close() still schedules its remaining
        # requests and its completion or abort.
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        started, release, finished = threading.Event(), threading.Event(), threading.Event()

        def upload_part_copy(**kw):
            started.set()
            # Bounded, so that a close() that waits for this part fails the
            # test instead of hanging it.
            release.wait(EVENT_TIMEOUT)
            finished.set()
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        sync_fs.core.abort_multipart_upload = mock.MagicMock()
        # The HeadObject of the source, with 2 parts of the default block size.
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        task = asyncio.ensure_future(
            fs._copy_file(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            fs.close()
            # close() returned without waiting for the running part.
            assert not finished.is_set()
            if cancel:
                task.cancel()
                # Lets the copy enter its cleanup.
                await asyncio.sleep(0)
        except BaseException:
            task.cancel()
            raise
        finally:
            release.set()
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
            sync_fs.core.abort_multipart_upload.assert_called_once()
            sync_fs.core.complete_multipart_upload.assert_not_called()
        else:
            await await_bounded(task)
            assert sync_fs.core.upload_part_copy.call_count == 2
            sync_fs.core.complete_multipart_upload.assert_called_once()
            sync_fs.core.abort_multipart_upload.assert_not_called()
        fs.close()

    @pytest.mark.parametrize("completion_fails", [False, True])
    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_cancelled_completion(self, completion_fails):
        # GH-1046: a cancellation during CompleteMultipartUpload waits for it,
        # aborts the upload only if it failed, and is re-raised.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        events = []
        started = threading.Event()
        release = threading.Event()

        def complete_multipart_upload(*args, **kw):
            started.set()
            # The finally blocks of the test always release it.
            release.wait()
            events.append("complete")
            if completion_fails:
                raise OSError("completion failed")
            return SimpleNamespace()

        sync_fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        sync_fs.core.complete_multipart_upload = mock.MagicMock(
            side_effect=complete_multipart_upload
        )
        # The HeadObject of the source, with 2 parts of the default block size.
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        sync_fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda *args, **kwargs: events.append("abort")
        )

        logged = []
        asyncio.get_running_loop().set_exception_handler(
            lambda _, context: logged.append(context["message"])
        )
        task = asyncio.ensure_future(
            fs._copy_file(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            # Gives the cleanup time to abort early or to return, which it
            # must not do while the completion is held.
            await asyncio.sleep(0.1)
            assert not task.done()
            assert events == []
        except BaseException:
            task.cancel()
            raise
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        # The threads have run the callbacks of the requests once they are
        # shut down, and the event loop runs theirs on the next iterations.
        await asyncio.to_thread(shutdown_bounded, fs._thread_pool)
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)

        assert events == (["complete", "abort"] if completion_fails else ["complete"])
        # GH-1186: a completion that fails after the cancellation is not
        # logged as never retrieved.
        assert logged == []

    @pytest.mark.parametrize("creation_fails", [False, True])
    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_cancelled_creation(self, creation_fails):
        # A cancellation during CreateMultipartUpload waits for it, aborts
        # the upload that it created before any part is copied, and is
        # re-raised. The created upload used to be left incomplete.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        events = []
        started = threading.Event()
        release = threading.Event()

        def create_multipart_upload(*args, **kw):
            started.set()
            # The finally blocks of the test always release it.
            release.wait()
            events.append("create")
            if creation_fails:
                raise OSError("creation failed")
            return S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"})

        sync_fs.core.create_multipart_upload = mock.MagicMock(side_effect=create_multipart_upload)
        sync_fs.core.upload_part_copy = mock.MagicMock()
        # The HeadObject of the source, with 2 parts of the default block size.
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        sync_fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda upload, **params: events.append(("abort", upload.upload_id))
        )

        logged = []
        asyncio.get_running_loop().set_exception_handler(
            lambda _, context: logged.append(context["message"])
        )
        task = asyncio.ensure_future(
            fs._copy_file(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            # Gives the cleanup time to return, which it must not do while
            # the creation is held.
            await asyncio.sleep(0.1)
            assert not task.done()
            assert events == []
        except BaseException:
            task.cancel()
            raise
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        # The threads have run the callbacks of the requests once they are
        # shut down, and the event loop runs theirs on the next iterations.
        await asyncio.to_thread(shutdown_bounded, fs._thread_pool)
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)

        assert events == (["create"] if creation_fails else ["create", ("abort", "uploadid")])
        # GH-1186: a creation that fails after the cancellation is not logged
        # as never retrieved.
        assert logged == []
        sync_fs.core.upload_part_copy.assert_not_called()

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_failed_part_with_threads_taken(self):
        # GH-1230: a part copy that fails after the last one was submitted
        # stops the copy at once, also when a part copy that it frees the only
        # thread of the request pool for retries; a completion that waits for
        # it would notice the failure only after its backoff wait of at least
        # EVENT_TIMEOUT seconds.
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        self._large_source(sync_fs)
        plan = S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path("bucket", "dst"),
            size=2,
            ranges=((0, 1), (1, 2)),
        )
        sync_fs.core.plan_multipart_copy = mock.MagicMock(return_value=plan)
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "id"})
        )
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        sync_fs.core.abort_multipart_upload = mock.MagicMock()
        operation = ThrottledOperation(operation_name="UploadPartCopy")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
        submitted = threading.Event()
        submit_to = _S3PoolScope.submit_to

        def record_part(scope, future, fn, *args, **kwargs):
            submit_to(scope, future, fn, *args, **kwargs)
            if kwargs.get("part_number") == 2:
                submitted.set()

        def upload_part_copy(part_number, **kwargs):
            if part_number == 1:
                # Fails once part 2 waits for the only thread.
                assert submitted.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        with (
            mock.patch.object(_S3PoolScope, "submit_to", autospec=True, side_effect=record_part),
            pytest.raises(PermissionError, match="Access Denied"),
        ):
            # The retries stop, or part 2 is cancelled, before the bound.
            await await_bounded(fs._copy_file(plan.source, plan.destination, max_workers=2))
        assert operation.calls <= 1
        sync_fs.core.complete_multipart_upload.assert_not_called()
        sync_fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_annotations_retry_after_stop(self):
        # GH-1472: as in S3FileSystem, the annotations of a committed
        # multipart copy are copied to the end, retries included. GH-1520:
        # also when the coroutine is cancelled during an annotation copy,
        # whose retries the cancellation does not stop; the cancellation is
        # raised once they have been copied.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        self._large_source(sync_fs)
        plan = S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path("bucket", "dst"),
            size=1,
            ranges=((0, 1),),
            annotations=("a",),
        )
        sync_fs.core.plan_multipart_copy = mock.MagicMock(return_value=plan)
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "id"})
        )
        sync_fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )

        sync_fs.core.complete_multipart_upload = mock.MagicMock(
            return_value=SimpleNamespace(version_id="v1", etag='"e"')
        )
        # The first attempt is held until the coroutine is cancelled.
        operation = ThrottledOperation(block=True, failures=1, operation_name="PutObjectAnnotation")
        sync_fs.core.copy_object_annotation = retried(
            operation, RetryConfig(attempt=2, multiplier=0)
        )
        task = asyncio.ensure_future(fs._copy_file(plan.source, plan.destination))
        try:
            assert await asyncio.to_thread(operation.started.wait, EVENT_TIMEOUT)
            task.cancel()
            await asyncio.sleep(0.1)
        finally:
            operation.release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert operation.calls == 2

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_cancelled_annotation_copy(self):
        # GH-1332 (B6): a cancelled copy raises once its running annotation
        # copy has ended, which used to run on after the cancellation.
        # GH-1520: the annotation copies that wait for a thread run too, as
        # the destination is committed; they used to be cancelled.
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        self._large_source(sync_fs)
        plan = S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path("bucket", "dst"),
            size=1,
            ranges=((0, 1),),
            annotations=("a1", "a2"),
        )
        sync_fs.core.plan_multipart_copy = mock.MagicMock(return_value=plan)
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "id"})
        )
        sync_fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        sync_fs.core.complete_multipart_upload = mock.MagicMock(
            return_value=SimpleNamespace(version_id=None, etag='"e"')
        )
        started = threading.Event()
        release = threading.Event()
        ended = []

        def copy_object_annotation(name, *args, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            ended.append(name)

        sync_fs.core.copy_object_annotation = mock.MagicMock(side_effect=copy_object_annotation)
        task = asyncio.ensure_future(fs._copy_file(plan.source, plan.destination))
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            task.cancel()
            await asyncio.sleep(0.1)
            assert not task.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
            assert ended == ["a1", "a2"]
        finally:
            release.set()

    @pytest.mark.asyncio
    async def test_copy_object_with_multipart_upload_cancelled_queued_parts(self):
        # GH-1186: a cancellation cancels the part copies that wait for a
        # thread of the request pool, whose threads bound all the copies and
        # files of the filesystem, before it waits for the running ones and
        # aborts the upload. The queued part copies used to run before the
        # abort.
        fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        events = []
        started = threading.Event()
        release = threading.Event()

        def upload_part_copy(**kw):
            events.append(f"start {kw['part_number']}")
            started.set()
            # The finally block of the test always releases it.
            release.wait()
            events.append(f"end {kw['part_number']}")
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        # The HeadObject of the source, with 2 parts of the default block size.
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        sync_fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda upload, **params: events.append("abort")
        )
        submit_to = _S3PoolScope.submit_to
        queued = threading.Event()

        def record_part(scope, future, fn, *args, **kwargs):
            submit_to(scope, future, fn, *args, **kwargs)
            if kwargs.get("part_number") == 2:
                queued.set()

        patch = mock.patch.object(_S3PoolScope, "submit_to", autospec=True, side_effect=record_part)
        patch.start()
        task = asyncio.ensure_future(
            fs._copy_file(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                max_workers=2,
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        )
        try:
            assert await asyncio.to_thread(started.wait, 5)
            # Part 2 waits for the thread that part 1 holds.
            assert await asyncio.to_thread(queued.wait, 5)
            task.cancel()
            # Gives the cleanup time to cancel the queued part copy.
            await asyncio.sleep(0.1)
        except BaseException:
            task.cancel()
            raise
        finally:
            release.set()
            patch.stop()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)

        assert events == ["start 1", "end 1", "abort"]
        sync_fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize(
        ("stage", "expected"),
        [
            ("create", ["start create", "end create", "abort"]),
            ("part", ["start part", "start part", "end part", "end part", "abort"]),
            ("complete", ["start complete", "end complete"]),
        ],
    )
    @pytest.mark.parametrize("cancelled", [False, True])
    def test_copy_object_with_multipart_upload_loop_shutdown(self, stage, expected, cancelled):
        # GH-1186: when the shutdown of the event loop at the end of
        # asyncio.run() cancels a copy, or a cleanup that a cancellation of
        # the copy has started, the cleanup still waits for the running
        # requests and aborts the upload unless it completed. The shutdown
        # also cancelled the tasks of the requests and of the cleanup, so the
        # cleanup left an upload created during the cancellation, aborted
        # before the running parts ended, or aborted during the completion.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        events = []
        lock = threading.Lock()
        copy: asyncio.Task[None] | None = None

        def request(name):
            with lock:
                events.append(f"start {name}")
            # Held until asyncio.run() has cancelled the copy, after the
            # cancellation of the test, if any.
            assert copy is not None
            deadline = time.monotonic() + 5
            while copy.cancelling() < (2 if cancelled else 1):
                assert time.monotonic() < deadline
                time.sleep(0.01)
            with lock:
                events.append(f"end {name}")

        def create_multipart_upload(*args, **kw):
            if stage == "create":
                request("create")
            return S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"})

        def upload_part_copy(**kw):
            if stage == "part":
                request("part")
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        def complete_multipart_upload(*args, **kw):
            request("complete")
            return SimpleNamespace()

        sync_fs.core.create_multipart_upload = mock.MagicMock(side_effect=create_multipart_upload)
        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock(
            side_effect=complete_multipart_upload
        )
        # The HeadObject of the source, with 2 parts of the default block size.
        size = 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        sync_fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda upload, **params: events.append("abort")
        )

        async def main():
            nonlocal copy
            copy = asyncio.ensure_future(
                fs._copy_file(
                    S3Path("bucket", "src"),
                    S3Path("bucket", "dst"),
                    max_workers=2,
                    MetadataDirective="REPLACE",
                    TaggingDirective="REPLACE",
                    AnnotationDirective="EXCLUDE",
                )
            )
            # Returns once the held requests have started.
            started = expected.count(f"start {stage}")
            deadline = time.monotonic() + 5
            while len(events) < started:
                assert time.monotonic() < deadline
                await asyncio.sleep(0.01)
            if cancelled:
                copy.cancel()
                # Lets the copy start its cleanup.
                await asyncio.sleep(0.1)

        run_bounded(main)
        # The cleanup may end after asyncio.run() returns.
        shutdown_bounded(fs._thread_pool)

        assert events == expected

    @pytest.mark.parametrize("commit", [True, False])
    def test_transaction_pipe_put_file(self, tmp_path, commit):
        # GH-977: pipe_file() and put_file() join the transaction of this
        # filesystem; they used to write through the internal S3FileSystem,
        # which is not in the transaction, and were not rolled back.
        # A real client selects the request parameters of each operation.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, set())
        local = tmp_path / "local.txt"
        local.write_bytes(b"local")

        def write():
            with fs.transaction:
                fs.pipe_file("s3://bucket/k1", b"data")
                fs.put_file(str(local), "s3://bucket/k2")
                assert requests == []
                if not commit:
                    raise RuntimeError("rollback")

        if commit:
            write()
            assert sorted(
                (r["Key"], r["Body"], r.get("ContentType"))
                for n, r in requests
                if n == "put_object"
            ) == [("k1", b"data", None), ("k2", b"local", "text/plain")]
        else:
            with pytest.raises(RuntimeError, match="rollback"):
                write()
            assert requests == []

    def test_transaction_pipe_put_file_create_existing(self, tmp_path):
        # GH-972: in a transaction, put_file(mode="create") also raises, when
        # the file is opened, for an existing object.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs._object_exists = mock.MagicMock(return_value=True)
        fs.core.call = mock.MagicMock()
        local = tmp_path / "local"
        local.write_bytes(b"a")
        with fs.transaction:
            with pytest.raises(FileExistsError):
                fs.pipe_file("s3://bucket/k1", b"data", mode="create")
            with pytest.raises(FileExistsError):
                fs.put_file(str(local), "s3://bucket/k2", mode="create")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "compression"),
        [
            ("s3://bucket/key", "gzip"),
            ("s3://bucket/key.gz", "infer"),
        ],
    )
    def test_transaction_pipe_file_compression(self, path, compression):
        # GH-1037: the value is compressed before it is uploaded, also in a
        # transaction of this filesystem, whose pipe_file() is its own; outside
        # one, it is the synchronous filesystem's.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        put_object = fs._sync_fs.core.put_object = mock.MagicMock()

        with fs.transaction:
            fs.pipe_file(path, b"data", compression=compression)

        (((_, body), kwargs),) = put_object.call_args_list
        assert "compression" not in kwargs
        assert gzip.decompress(body) == b"data"

    def test_transaction_pipe_file_write(self):
        # GH-997: in a transaction, a non-contiguous memoryview is written,
        # and a failed write does not replace the object with an empty one
        # when the transaction commits. GH-1211: the commit of the failed
        # write raises, and fsspec discards the rest of the transaction.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        put_object = fs._sync_fs.core.put_object = mock.MagicMock()

        def write_in_transaction():
            with fs.transaction:
                with (
                    mock.patch.object(AioS3File, "write", side_effect=RuntimeError("write failed")),
                    pytest.raises(RuntimeError, match="write failed"),
                ):
                    fs.pipe_file("s3://bucket/k1", b"data")
                fs.pipe_file("s3://bucket/k2", b"data")

        with pytest.raises(S3WriteStateError):
            write_in_transaction()
        put_object.assert_not_called()

        with fs.transaction:
            fs.pipe_file("s3://bucket/k2", memoryview(b"ab" * 4)[::2])

        assert [(c.args[0].key, c.args[1]) for c in put_object.call_args_list] == [("k2", b"aaaa")]

    @pytest.mark.parametrize("error", [RuntimeError, PermissionError])
    def test_transaction_put_file_failed_write(self, tmp_path, error):
        # GH-1014: in a transaction, a failed write or a local file that
        # cannot be read does not replace the object with the data written
        # so far, or with an empty one, when the transaction commits.
        # GH-1211: the commit of the failed write raises, and fsspec discards
        # the rest of the transaction. A local file that cannot be read opens
        # no remote file.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        put_object = fs._sync_fs.core.put_object = mock.MagicMock()
        local = tmp_path / "local"
        local.write_bytes(b"a")
        failing = tmp_path / "failing"
        failing.write_bytes(b"b")
        if error is PermissionError:
            if os.geteuid() == 0:
                pytest.skip("root can read a file without read permission.")
            failing.chmod(0)

        def write_in_transaction():
            with fs.transaction:
                with (
                    mock.patch.object(AioS3File, "write", side_effect=RuntimeError("write failed"))
                    if error is RuntimeError
                    else contextlib.nullcontext(),
                    pytest.raises(error),
                ):
                    fs.put_file(str(failing), "s3://bucket/k1")
                fs.put_file(str(local), "s3://bucket/k2")

        if error is PermissionError:
            write_in_transaction()
            assert [(c.args[0].key, c.args[1]) for c in put_object.call_args_list] == [("k2", b"a")]
        else:
            with pytest.raises(S3WriteStateError):
                write_in_transaction()
            put_object.assert_not_called()

    @pytest.mark.parametrize("kwargs", [{"block_size": 4}, {}])
    def test_transaction_pipe_put_file_exceeding_max_parts(self, tmp_path, kwargs):
        # GH-953: in a transaction, as outside one, pipe_file() and put_file()
        # reject data that does not fit in the maximum number of parts before
        # opening the file.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs.core.MULTIPART_UPLOAD_MAX_PARTS = 3
        # A block size of 4 bytes is valid for this core.
        fs._sync_fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs._sync_fs.default_block_size = 4
        fs.core.call = mock.MagicMock()
        fs._open = mock.MagicMock()
        local = tmp_path / "local"
        local.write_bytes(b"a" * 13)

        with fs.transaction:
            with pytest.raises(ValueError, match="in 3 parts with a block size of 4 bytes"):
                fs.pipe_file("s3://bucket/k1", b"a" * 13, **kwargs)
            with pytest.raises(ValueError, match="in 3 parts with a block size of 4 bytes"):
                fs.put_file(str(local), "s3://bucket/k2", **kwargs)
        fs._open.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("default_block_size", "kwargs"),
        [
            (S3FileSystem.DEFAULT_BLOCK_SIZE, {"block_size": 0}),
            (S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1, {}),
        ],
        ids=["zero", "default_below_min"],
    )
    def test_transaction_pipe_put_file_invalid_block_size(
        self, tmp_path, default_block_size, kwargs
    ):
        # GH-1592: in a transaction, as outside one, pipe_file() and put_file()
        # check the block size before opening the file. put_file() used to
        # take 0 for the default of the filesystem.
        fs = AioS3FileSystem(
            client=mock_client(), default_block_size=default_block_size, skip_instance_cache=True
        )
        fs.core.call = mock.MagicMock()
        fs._open = mock.MagicMock()
        local = tmp_path / "local"
        local.write_bytes(b"abc")

        with fs.transaction:
            with pytest.raises(ValueError, match="Block size must be between"):
                fs.pipe_file("s3://bucket/k1", b"abc", **kwargs)
            with pytest.raises(ValueError, match="Block size must be between"):
                fs.put_file(str(local), "s3://bucket/k2", **kwargs)
        fs._open.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.asyncio
    async def test_rm_requests(self):
        # GH-971: _rm() sent the keys of every bucket to the bucket of the
        # first path and dropped the DeleteObjects parameters. The async
        # filesystem sends the request of each bucket in parallel.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.call = mock.MagicMock(return_value={})

        await fs._rm(["s3://b1/a", "s3://b2/b"], ExpectedBucketOwner="111122223333")
        assert sorted(
            (c.kwargs["Bucket"], c.kwargs["Delete"]["Objects"], c.kwargs["ExpectedBucketOwner"])
            for c in sync_fs.core.call.call_args_list
        ) == [
            ("b1", [{"Key": "a"}], "111122223333"),
            ("b2", [{"Key": "b"}], "111122223333"),
        ]

    @pytest.mark.asyncio
    async def test_rm_request_error_keeps_errors(self):
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)

        def call(method, **request):
            if request["Bucket"] == "b1":
                raise PermissionError("Access Denied")
            return {"Errors": [{"Key": "b", "Code": "AccessDenied", "Message": "Access Denied"}]}

        fs.core.call = call
        with pytest.raises(PermissionError, match="Access Denied") as exc_info:
            await fs._rm(["s3://b1/a", "s3://b2/b"])
        assert exc_info.value.__notes__ == [
            "Failed to delete objects: b2/b (AccessDenied: Access Denied)"
        ]

    @pytest.mark.asyncio
    async def test_rm_cancel_waits_for_running_requests(self):
        # GH-1332 (B6): a cancelled _rm() raises once its running requests
        # have ended, and each request invalidates the cache of its objects
        # when it ends. The requests used to run on after the cancellation was
        # raised.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        started = {"b1": threading.Event(), "b2": threading.Event()}
        release = {"b1": threading.Event(), "b2": threading.Event()}

        def call(method, **request):
            started[request["Bucket"]].set()
            release[request["Bucket"]].wait(EVENT_TIMEOUT)
            return {}

        fs.core.call = call
        task = asyncio.create_task(fs._rm(["s3://b1/a", "s3://b2/b"]))
        try:
            for event in started.values():
                assert await asyncio.to_thread(event.wait, EVENT_TIMEOUT)
            # Cached while the requests run, e.g. by a concurrent info().
            cache = fs._sync_fs._listing_cache
            paths = {bucket: S3Path(bucket, key) for bucket, key in (("b1", "a"), ("b2", "b"))}
            for path in paths.values():
                cache.put_lookup(path, {}, S3Object.directory(path.bucket, path.key))
            task.cancel()
            release["b1"].set()
            await wait_until(lambda: cache.get_lookup(paths["b1"], {}) is None)
            assert cache.get_lookup(paths["b2"], {}) is not None
            assert not task.done()
            release["b2"].set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
            assert cache.get_lookup(paths["b2"], {}) is None
        finally:
            for event in release.values():
                event.set()

    @pytest.mark.asyncio
    async def test_rm_maxdepth(self):
        # GH-962: _rm() did not pass maxdepth when expanding the path, so a
        # key below maxdepth was deleted too.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        with Stubber(fs.core.client) as stubber:
            # One level of the directory: dir/sub/deep is not listed.
            stubber.add_response(
                "list_objects_v2",
                {
                    "Contents": [{"Key": "dir/a"}],
                    "CommonPrefixes": [{"Prefix": "dir/sub/"}],
                    "KeyCount": 2,
                },
                {"Bucket": "bucket", "Prefix": "dir/", "Delimiter": "/"},
            )
            stubber.add_response(
                "delete_objects",
                {},
                {
                    "Bucket": "bucket",
                    "Delete": {
                        "Objects": [{"Key": "dir"}, {"Key": "dir/a"}, {"Key": "dir/sub"}],
                        "Quiet": True,
                    },
                },
            )
            # batch_size is part of fsspec's async _rm() signature.
            await fs._rm("s3://bucket/dir", recursive=True, maxdepth=1, batch_size=10)
            stubber.assert_no_pending_responses()

    @pytest.mark.asyncio
    async def test_put_file_cancelled_stops_upload(self, tmp_path):
        # GH-1337: a cancelled _put_file() sends no further part, does not
        # complete the upload, aborts it, and raises once the abort has ended.
        # The upload used to run on in its thread and commit.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        local = tmp_path / "local"
        local.write_bytes(bytes(3 * block_size + 1))
        started = threading.Event()
        release = threading.Event()
        requests = []

        def call(method, **request):
            name = method.__name__
            requests.append(name)
            if name == "create_multipart_upload":
                return {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            if name == "upload_part":
                started.set()
                release.wait(EVENT_TIMEOUT)
                return {"ETag": '"e"'}
            return {}

        fs.core.call = call
        task = asyncio.ensure_future(
            fs._put_file(str(local), "s3://bucket/key", block_size=block_size, max_workers=1)
        )
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            task.cancel()
            done, _ = await asyncio.wait([task], timeout=0.1)
            assert not done
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
        finally:
            release.set()
        assert requests == ["create_multipart_upload", "upload_part", "abort_multipart_upload"]

    @staticmethod
    def _held_until_stopped(state, release, result=None):
        # Return a blocking call that records in state that it started, waits
        # until a stop scope of its thread stops, records that, and then
        # waits for release. A call that is never stopped ends after
        # EVENT_TIMEOUT without being recorded as stopped.
        lock = threading.Lock()

        def call(*args, **kwargs):
            with lock:
                state["started"] += 1
            deadline = time.monotonic() + EVENT_TIMEOUT
            while time.monotonic() < deadline:
                try:
                    raise_if_stopped("continue")
                except CancelledError:
                    with lock:
                        state["stopped"] += 1
                    release.wait(EVENT_TIMEOUT)
                    break
                time.sleep(0.01)
            with lock:
                state["ended"] += 1
            return result

        return call

    @pytest.mark.parametrize(
        ("method", "cancellation"),
        [
            (method, cancellation)
            for method in ["_cat", "_cat_ranges", "_pipe", "_put", "_get", "_copy", "_mv"]
            for cancellation in ["batch", "calls_first", "shutdown"]
        ],
    )
    def test_batch_cancelled_waits_for_calls(self, tmp_path, method, cancellation):
        # GH-1337: a cancelled batch coroutine cancels its per-object calls,
        # which make no further request, and raises once they have ended.
        # fsspec's batch coroutines left them running after the
        # cancellation. A call whose task is already being cancelled, as the
        # shutdown of the event loop at the end of asyncio.run() cancels
        # every task, possibly before the batch handles its own
        # cancellation (calls_first), is not cancelled again, which would
        # stop its wait.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        state = {"started": 0, "ended": 0, "stopped": 0}
        release = threading.Event()
        sources = ["s3://bucket/a", "s3://bucket/b"]
        destinations = ["s3://bucket/c", "s3://bucket/d"]
        local = [str(tmp_path / "a"), str(tmp_path / "b")]
        held = self._held_until_stopped(state, release)
        # _cat_file() reads with S3FileSystem._cat_object() (GH-1491).
        sync_fs._cat_object = self._held_until_stopped(state, release, b"")
        sync_fs.pipe_file = sync_fs.put_file = sync_fs.get_file = held
        sync_fs._info_entry = self._held_until_stopped(
            state, release, {"name": "bucket/a", "type": "file", "size": 0}
        )
        sync_fs._move_pairs = mock.MagicMock(
            return_value=list(zip(sources, destinations, strict=True))
        )
        batches = {
            "_cat": lambda: fs._cat(sources),
            "_cat_ranges": lambda: fs._cat_ranges(sources, 0, 1),
            "_pipe": lambda: fs._pipe(dict.fromkeys(sources, b"a")),
            "_put": lambda: fs._put(local, sources),
            "_get": lambda: fs._get(sources, local),
            "_copy": lambda: fs._copy(sources, destinations),
            "_mv": lambda: fs._mv(sources, destinations),
        }
        # The calls that had ended when the batch finished, recorded in the
        # event loop.
        ended_when_done = []

        def release_once_stopped():
            # The shutdown: the stopped calls are held until the end of the
            # batch has been recorded, which must not happen before they end,
            # or for 0.5 s.
            poll_until(lambda: state["stopped"] == 2, "the calls were not stopped")
            deadline = time.monotonic() + 0.5
            while not ended_when_done and time.monotonic() < deadline:
                time.sleep(0.01)
            release.set()

        async def main():
            task = asyncio.ensure_future(batches[method]())
            task.add_done_callback(lambda _: ended_when_done.append(state["ended"]))
            await wait_until(lambda: state["started"] == 2)
            if cancellation == "shutdown":
                # asyncio.run() cancels the batch and its calls once main()
                # has returned.
                threading.Thread(target=release_once_stopped, daemon=True).start()
                return
            if cancellation == "calls_first":
                current = asyncio.current_task()
                for call in asyncio.all_tasks() - {current, task}:
                    call.cancel()
                await wait_until(lambda: state["stopped"] == 2)
            task.cancel()
            await wait_until(lambda: state["stopped"] == 2)
            done, _ = await asyncio.wait([task], timeout=0.1)
            assert not done
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)

        try:
            run_bounded(main)
        finally:
            release.set()
        assert state == {"started": 2, "ended": 2, "stopped": 2}
        assert ended_when_done == [2]

    @pytest.mark.parametrize(
        "method", ["_cat", "_cat_ranges", "_pipe", "_put", "_get", "_copy", "_mv"]
    )
    def test_batch_failure_waits_for_calls(self, tmp_path, method):
        # GH-1337: when a per-object call of _pipe(), _put(), or _get() fails,
        # the others are cancelled, make no further request, and the failure
        # is raised once they have ended. They used to run on, and commit,
        # after the failure was raised. GH-1456: the same for _cat(),
        # _cat_ranges(), _copy(), and _mv(), whose other calls used to run to
        # their end, as in S3FileSystem.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        state = {"started": 0, "ended": 0, "stopped": 0}
        release = threading.Event()
        held = self._held_until_stopped(state, release)
        held_info = self._held_until_stopped(
            state, release, {"name": "bucket/b", "type": "file", "size": 0}
        )

        def failing(call):
            def fail_or_call(source, *args, **kwargs):
                if str(source).endswith("/a"):
                    # Once the other call has started.
                    poll_until(lambda: state["started"] == 1, "the other call did not start")
                    raise ValueError("failed")
                return call(source, *args, **kwargs)

            return fail_or_call

        # _cat_file() reads with S3FileSystem._cat_object() (GH-1491).
        sync_fs._cat_object = sync_fs.pipe_file = sync_fs.put_file = sync_fs.get_file = failing(
            held
        )
        # The lookup of the source, the first request of a copy.
        sync_fs._info_entry = failing(held_info)
        sources = ["s3://bucket/b", "s3://bucket/a"]
        destinations = ["s3://bucket/d", "s3://bucket/c"]
        sync_fs._move_pairs = mock.MagicMock(
            return_value=list(zip(sources, destinations, strict=True))
        )
        local = [str(tmp_path / "b"), str(tmp_path / "a")]
        batches = {
            "_cat": lambda: fs._cat(sources),
            "_cat_ranges": lambda: fs._cat_ranges(sources, 0, 1, on_error="raise"),
            "_pipe": lambda: fs._pipe(dict.fromkeys(sources, b"a")),
            "_put": lambda: fs._put(local, sources),
            "_get": lambda: fs._get(sources, local),
            "_copy": lambda: fs._copy(sources, destinations),
            "_mv": lambda: fs._mv(sources, destinations),
        }

        async def main():
            task = asyncio.ensure_future(batches[method]())
            await wait_until(lambda: state["stopped"] == 1)
            done, _ = await asyncio.wait([task], timeout=0.1)
            assert not done
            release.set()
            with pytest.raises(ValueError, match="failed"):
                await await_bounded(task)
            assert state == {"started": 1, "ended": 1, "stopped": 1}

        try:
            run_bounded(main)
        finally:
            release.set()

    # The batch operations, and the request of each object that the failure
    # schedule of test_batch_failure_requests holds or fails.
    BATCH_REQUESTS = {
        "cat": "get_object",
        "cat_ranges": "get_object",
        "pipe": "put_object",
        "put": "put_object",
        "get": "get_object",
        "copy": "copy_object",
        "mv": "copy_object",
    }

    @pytest.mark.parametrize("operation", list(BATCH_REQUESTS))
    @pytest.mark.parametrize("failing", [0, 2])
    @pytest.mark.parametrize("batch_size", [1, 2, -1])
    def test_batch_failure_requests(self, tmp_path, operation, failing, batch_size):
        # GH-1456: AioS3FileSystem sends the requests that S3FileSystem sends
        # when an object of a batch fails: those of the objects that started
        # before the failure and no others. With four objects and the batch
        # size as the window, the objects before the failing one end first,
        # the failing one fails once the window is full, and the objects
        # after it in the window are held until they are stopped. The aio
        # batches used to send every request of _cat(), _cat_ranges(),
        # _copy() and _mv(). The objects that never start leave no
        # coroutine behind; the aio batches used to create the coroutines of
        # every object up front, and those that never ran warned "coroutine
        # ... was never awaited".
        # Fewer workers than objects, so that -1 is bounded by max_workers.
        count, max_workers = 4, 3
        window = max_workers if batch_size == -1 else batch_size
        request = self.BATCH_REQUESTS[operation]
        for i in range(count):
            (tmp_path / f"l{i}").write_bytes(b"a")

        def run(fs, serve):
            lock = threading.Condition()
            started, ended = set(), set()

            def call(method, **params):
                name = method.__name__
                key = params.get("Key") or ""
                if name != request or not key[-1:].isdigit():
                    return serve(method, **params)
                index = int(key[-1])
                with lock:
                    started.add(index)
                    lock.notify_all()
                try:
                    if index == failing:
                        with lock:
                            assert lock.wait_for(
                                lambda: ended >= set(range(failing))
                                and len(started) == min(count, failing + window),
                                EVENT_TIMEOUT,
                            )
                        raise PermissionError("failed")
                    if index > failing:
                        poll_until(retries_stopped, "the call was not stopped")
                    return serve(method, **params)
                finally:
                    with lock:
                        ended.add(index)
                        lock.notify_all()

            fs.core.call = call
            sources = [f"s3://bucket/src/{i}" for i in range(count)]
            targets = [f"s3://bucket/dst/{i}" for i in range(count)]
            local = [str(tmp_path / f"l{i}") for i in range(count)]
            gets = [str(tmp_path / f"{type(fs).__name__}{i}") for i in range(count)]
            calls = {
                "cat": lambda: fs.cat(sources, batch_size=batch_size),
                "cat_ranges": lambda: fs.cat_ranges(
                    sources, 0, 1, on_error="raise", batch_size=batch_size
                ),
                "pipe": lambda: fs.pipe(dict.fromkeys(targets, b"a"), batch_size=batch_size),
                "put": lambda: fs.put(local, targets, batch_size=batch_size),
                "get": lambda: fs.get(sources, gets, batch_size=batch_size),
                "copy": lambda: fs.copy(sources, targets, batch_size=batch_size),
                "mv": lambda: fs.mv(sources, targets, batch_size=batch_size),
            }
            with pytest.raises(PermissionError, match="failed"):
                call_bounded(calls[operation])
            return started

        sync_fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=max_workers,
            skip_instance_cache=True,
        )
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=max_workers,
            skip_instance_cache=True,
        )
        keys = {f"src/{i}" for i in range(count)}
        _, sync_requests = serve_s3_keys(sync_fs, keys)
        sync_started = run(sync_fs, sync_fs.core.call)
        _, aio_requests = serve_s3_keys(fs._sync_fs, keys)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            aio_started = run(fs, fs.core.call)
            gc.collect()
        assert [str(w.message) for w in caught if issubclass(w.category, RuntimeWarning)] == []
        expected = set(range(min(count, failing + window)))
        assert sync_started == aio_started == expected
        assert sorted(name for name, _ in aio_requests) == sorted(name for name, _ in sync_requests)

    @pytest.mark.asyncio
    async def test_batch_failure_wait_outlasts_one_cancellation(self):
        # GH-1456: a cancellation during the wait for the running calls after
        # a failure is raised once they have ended; only a repeated one stops
        # the wait. This holds also in a task that handled an earlier
        # cancellation without uncancel(), whose cancellations are counted
        # from the start of the batch.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        started, stopping, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        ended = []

        async def pipe_file(path, value, **kwargs):
            # GH-1491: _pipe() passes an S3Path.
            if str(path).endswith("/a"):
                await started.wait()
                raise ValueError("failed")
            started.set()
            try:
                await asyncio.sleep(EVENT_TIMEOUT)
            except asyncio.CancelledError:
                stopping.set()
                await release.wait()
                ended.append(path)
                raise

        fs._pipe_file = pipe_file

        async def batch():
            asyncio.current_task().cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(0)
            await fs._pipe({"s3://bucket/b": b"b", "s3://bucket/a": b"a"})

        task = asyncio.ensure_future(batch())
        await await_bounded(stopping.wait())
        task.cancel()
        done, _ = await asyncio.wait([task], timeout=0.1)
        assert not done
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert ended == [S3Path("bucket", "b")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pending", [False, True])
    async def test_batch_second_cancellation_stops_wait(self, pending):
        # GH-1456: a second cancellation of a batch stops its wait for the
        # running calls, also when the first was requested before the batch
        # started, and the error that such a call raises when it ends later
        # is retrieved, so that asyncio does not report it as never
        # retrieved. A pending cancellation needs the call to start before
        # the batch waits, as with an eager task factory.
        if pending and not hasattr(asyncio, "eager_task_factory"):
            pytest.skip("eager tasks need Python 3.12")
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        started, stopping, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = []

        async def pipe_file(path, value, **kwargs):
            calls.append(asyncio.current_task())
            started.set()
            try:
                await asyncio.sleep(EVENT_TIMEOUT)
            except asyncio.CancelledError:
                stopping.set()
                await release.wait()
                raise ValueError("cleanup failed") from None

        async def batch():
            if pending:
                asyncio.current_task().cancel()
            await fs._pipe({"s3://bucket/a": b"a"})

        fs._pipe_file = pipe_file
        loop = asyncio.get_running_loop()
        handler, factory = loop.get_exception_handler(), loop.get_task_factory()
        reported = []
        loop.set_exception_handler(lambda _, context: reported.append(context))
        try:
            if pending:
                loop.set_task_factory(asyncio.eager_task_factory)
            task = loop.create_task(batch())
            loop.set_task_factory(factory)
            await await_bounded(started.wait())
            if not pending:
                task.cancel()
            await await_bounded(stopping.wait())
            # The batch still waits for its call after the first cancellation.
            assert task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
            (call,) = calls
            assert not call.done()
            release.set()
            await wait_until(call.done)
            calls.clear()
            del call
            gc.collect()
            await asyncio.sleep(0)
        finally:
            release.set()
            loop.set_task_factory(factory)
            loop.set_exception_handler(handler)
        assert reported == []

    @pytest.mark.asyncio
    async def test_batch_call_cancelled_from_outside(self):
        # GH-1456: a call that is cancelled other than by its batch fails the
        # batch with its own cancellation, which keeps its message.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        calls = []

        async def pipe_file(path, value, **kwargs):
            calls.append(asyncio.current_task())
            await asyncio.sleep(EVENT_TIMEOUT)

        fs._pipe_file = pipe_file
        task = asyncio.ensure_future(fs._pipe({"s3://bucket/a": b"a"}))
        await wait_until(lambda: calls)
        calls[0].cancel("the reason")
        with pytest.raises(asyncio.CancelledError, match="the reason"):
            await await_bounded(task)

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not hasattr(asyncio, "eager_task_factory"), reason="eager tasks need Python 3.12"
    )
    @pytest.mark.parametrize(
        ("failing", "started", "read"),
        [
            # The first call fails as it is created: no other call starts.
            ("bucket/a", ["bucket/a"], ["bucket/a"]),
            # The second fails as it is created, while the first waits to
            # read: the first is stopped before it reads.
            ("bucket/b", ["bucket/a", "bucket/b"], ["bucket/b"]),
        ],
    )
    async def test_batch_failure_with_eager_tasks(self, failing, started, read):
        # GH-1456: with an eager task factory, a call that fails as its task
        # is created starts no further call, and the running ones take no
        # further step.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        calls, reads = [], []

        async def cat_file(path, start=None, end=None, **kwargs):
            calls.append(path)
            if path != failing:
                await asyncio.sleep(0)
            reads.append(path)
            if path == failing:
                raise PermissionError(path)
            return b"x"

        fs._cat_file = cat_file
        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        loop.set_task_factory(asyncio.eager_task_factory)
        try:
            with pytest.raises(PermissionError):
                await await_bounded(
                    fs._cat_ranges(["bucket/a", "bucket/b"], 0, 1, on_error="raise", batch_size=2)
                )
        finally:
            loop.set_task_factory(factory)
        assert calls == started
        assert reads == read

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not hasattr(asyncio, "eager_task_factory"), reason="eager tasks need Python 3.12"
    )
    async def test_batch_failure_during_yield_with_eager_tasks(self):
        # GH-1456: with an eager task factory, a call that fails while the
        # batch yields after another has ended as it was created stops the
        # batch before the next call starts.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        calls = []

        async def cat_file(path, start=None, end=None, **kwargs):
            calls.append(path)
            if path == "bucket/a":
                await asyncio.sleep(0)
                raise PermissionError(path)
            return b"x"

        fs._cat_file = cat_file
        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        loop.set_task_factory(asyncio.eager_task_factory)
        try:
            with pytest.raises(PermissionError):
                await await_bounded(
                    fs._cat_ranges(
                        ["bucket/a", "bucket/b", "bucket/c"], 0, 1, on_error="raise", batch_size=2
                    )
                )
        finally:
            loop.set_task_factory(factory)
        assert calls == ["bucket/a", "bucket/b"]

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not hasattr(asyncio, "eager_task_factory"), reason="eager tasks need Python 3.12"
    )
    @pytest.mark.parametrize("running", [False, True])
    async def test_batch_cancelled_by_callback_with_eager_tasks(self, tmp_path, running):
        # GH-1456: with an eager task factory, a cancellation of the batch that
        # a callback requests as a transfer ends is delivered before another
        # transfer starts, with one transfer at a time or with another still
        # running. It counts as the first cancellation of the batch: the
        # batch waits for a running transfer, and a second cancellation stops
        # that wait.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        batches, uploads = [], []
        stopping, release = asyncio.Event(), asyncio.Event()

        async def put_file(lpath, rpath, **kwargs):
            uploads.append(rpath)
            if running and rpath.endswith("/a"):
                try:
                    await asyncio.sleep(EVENT_TIMEOUT)
                except asyncio.CancelledError:
                    stopping.set()
                    await release.wait()
                    raise

        class Cancelling(Callback):
            def relative_update(self, inc=1):
                if not self.size_cancelled:
                    self.size_cancelled = True
                    batches[0].cancel()

            size_cancelled = False

        async def batch():
            batches.append(asyncio.current_task())
            await fs._put(
                [str(tmp_path / name) for name in ("a", "b", "c")],
                [f"s3://bucket/{name}" for name in ("a", "b", "c")],
                callback=Cancelling(),
                batch_size=2 if running else 1,
            )

        fs._put_file = put_file
        for name in ("a", "b", "c"):
            (tmp_path / name).write_bytes(b"x")
        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        # Eager also for the transfers, which start after the pairing has
        # run in a thread.
        loop.set_task_factory(asyncio.eager_task_factory)
        try:
            task = loop.create_task(batch())
            if running:
                await await_bounded(stopping.wait())
                assert task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
        finally:
            release.set()
            loop.set_task_factory(factory)
        assert uploads == (["bucket/a", "bucket/b"] if running else ["bucket/a"])

    @pytest.mark.asyncio
    async def test_transfer_arguments_reach_the_calls(self, tmp_path):
        # GH-1456: keyword arguments of _put() named as the internal
        # arguments of its batch reach each upload. GH-1511, GH-1491: _pipe()
        # passes a single path to _pipe_file() converted, as it passes the
        # paths of a mapping and as S3FileSystem.pipe() passes it.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        calls = []

        async def put_file(lpath, rpath, **kwargs):
            calls.append(kwargs)

        async def pipe_file(path, value, **kwargs):
            calls.append(path)

        fs._put_file = put_file
        fs._pipe_file = pipe_file
        (tmp_path / "a").write_bytes(b"a")
        await fs._put(str(tmp_path / "a"), "s3://bucket/a", limit=1, pairs="x")
        await fs._pipe("s3://bucket/b", b"b")
        assert calls[0]["limit"] == 1
        assert calls[0]["pairs"] == "x"
        assert calls[1] == S3Path("bucket", "b")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("method", "on_error"), [("_cat", "omit"), ("_cat", "return"), ("_cat_ranges", "return")]
    )
    async def test_batch_stop_is_not_kept_by_on_error(self, method, on_error):
        # GH-1456: a stopped call, which raises
        # concurrent.futures.CancelledError, stops the batch also when
        # on_error keeps the errors of the reads, as in S3FileSystem.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        paths = ["bucket/a", "bucket/b"]
        fs._sync_fs._cat_targets = lambda path, recursive=False, **kwargs: (
            dict(zip(paths, paths, strict=True)),
            {},
            True,
        )
        reads = []

        async def cat_file(path, start=None, end=None, **kwargs):
            reads.append(path)
            raise CancelledError("stopped")

        fs._cat_file = cat_file
        batch = (
            fs._cat(paths, on_error=on_error, batch_size=1)
            if method == "_cat"
            else fs._cat_ranges(paths, 0, 1, on_error=on_error, batch_size=1)
        )
        with pytest.raises(CancelledError, match="stopped"):
            await batch
        assert reads == ["bucket/a"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("operation", list(BATCH_REQUESTS))
    @pytest.mark.parametrize("batch_size", [0, -2])
    async def test_batch_size_invalid(self, tmp_path, operation, batch_size):
        # GH-1456: a batch_size that is neither positive, -1, nor None raises
        # before any request, as in S3FileSystem, also for a pattern, which
        # would be listed. 0 used to take fsspec's default batch size, and a
        # negative one raised after the paths were listed, with fsspec's bare
        # ValueError for _cat() and _cat_ranges().
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"src/a"})
        (tmp_path / "a").write_bytes(b"a")
        calls = {
            "cat": lambda: fs._cat("s3://bucket/src/*", batch_size=batch_size),
            "cat_ranges": lambda: fs._cat_ranges(
                ["s3://bucket/src/a"], 0, 1, batch_size=batch_size
            ),
            "pipe": lambda: fs._pipe({"s3://bucket/dst/a": b"a"}, batch_size=batch_size),
            "put": lambda: fs._put(str(tmp_path / "*"), "s3://bucket/dst/", batch_size=batch_size),
            "get": lambda: fs._get(
                "s3://bucket/src/*", str(tmp_path / "out") + "/", batch_size=batch_size
            ),
            "copy": lambda: fs._copy(
                "s3://bucket/src/*", "s3://bucket/dst/", batch_size=batch_size
            ),
            "mv": lambda: fs._mv("s3://bucket/src/*", "s3://bucket/dst/", batch_size=batch_size),
        }
        with pytest.raises(ValueError, match="batch_size"):
            await calls[operation]()
        assert requests == []

    @pytest.mark.parametrize("batch_size", [0, -2])
    def test_batch_size_invalid_filesystem(self, batch_size):
        # GH-1456: the batch_size of the filesystem is checked when it is
        # created, as for S3FileSystem. 0 used to take fsspec's default.
        with pytest.raises(ValueError, match="batch_size"):
            AioS3FileSystem(
                key="dummy",
                secret="dummy",
                region_name="us-east-1",
                batch_size=batch_size,
                skip_instance_cache=True,
            )

    @staticmethod
    def _failing_reads():
        # A filesystem whose reads of "bucket/src/a" fail.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"src/a"})
        serve = fs.core.call

        def call(method, **request):
            if method.__name__ == "get_object":
                raise PermissionError(request["Key"])
            return serve(method, **request)

        fs.core.call = call
        return fs

    @pytest.mark.asyncio
    @pytest.mark.parametrize("on_error", ["raise", "omit", "return"])
    async def test_cat_single_path_error(self, on_error):
        # GH-1456: _cat() of a single path that is not expanded raises the
        # error of its read whatever on_error is, as S3FileSystem.cat() and
        # the synchronous cat() of AioS3FileSystem do: there is no
        # dictionary to hold it. It used to return the error with
        # on_error="omit" or "return".
        fs = self._failing_reads()
        with pytest.raises(PermissionError):
            await fs._cat("s3://bucket/src/a", on_error=on_error)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("path", "on_error", "expected"),
        [
            (["s3://bucket/src/a"], "return", ["bucket/src/a"]),
            ("s3://bucket/src/a*", "return", ["bucket/src/a"]),
            ("s3://bucket/src/a*", "omit", []),
        ],
    )
    async def test_cat_one_path_by_name_error(self, path, on_error, expected):
        # GH-1456: a list of one path, or a pattern that matches one, still
        # returns the contents by name, which hold or leave out the error of
        # the read as on_error says.
        fs = self._failing_reads()
        result = await fs._cat(path, on_error=on_error)
        assert list(result) == expected
        assert all(isinstance(v, PermissionError) for v in result.values())

    @pytest.mark.asyncio
    async def test_transaction_put_file_cancelled_is_discarded(self, tmp_path):
        # GH-1337: a _put_file() in a transaction that is cancelled while its
        # last part runs is discarded, and the transaction does not commit
        # it. The part ended normally, so the write had nothing left to stop,
        # and the file stayed in the transaction.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        local = tmp_path / "local"
        local.write_bytes(bytes(2 * block_size))
        started = threading.Event()
        release = threading.Event()
        requests = []

        def call(method, **request):
            name = method.__name__
            requests.append(name)
            if name == "create_multipart_upload":
                return {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            if name == "upload_part":
                if request["PartNumber"] == 2:
                    started.set()
                    release.wait(EVENT_TIMEOUT)
                return {"ETag": '"e"'}
            return {}

        fs.core.call = call
        try:
            with fs.transaction:
                task = asyncio.ensure_future(
                    fs._put_file(
                        str(local), "s3://bucket/key", block_size=block_size, max_workers=1
                    )
                )
                assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
                task.cancel()
                await asyncio.sleep(0.1)
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await await_bounded(task)
        finally:
            release.set()
        assert requests == [
            "create_multipart_upload",
            "upload_part",
            "upload_part",
            "abort_multipart_upload",
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stage", ["before_open", "last_part", "write_ended", "returned"])
    async def test_transaction_put_file_cancelled_late(self, tmp_path, stage):
        # GH-1337: the transaction does not commit the file of a _put_file()
        # whose task is cancelled, and a cancellation adds no wait for a
        # discard behind other calls of the filesystem. The cases: cancelled
        # twice before the write opens its file (before_open), while it runs
        # its last part (last_part), or just after the write has ended, the
        # second time (write_ended); and cancelled once after the write has
        # returned (returned), whose file the coroutine discards.
        queued = stage in ("write_ended", "returned")
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1 if queued else None,
            skip_instance_cache=True,
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        local = tmp_path / "local"
        multipart = stage in ("last_part", "returned")
        local.write_bytes(bytes(2 * block_size if multipart else 1))
        state = {"started": 0, "ended": 0, "stopped": 0}
        release = threading.Event()
        held = self._held_until_stopped(state, release)
        requests = []

        def call(method, **request):
            requests.append(method.__name__)
            if method.__name__ == "create_multipart_upload":
                return {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            if (
                stage == "last_part"
                and method.__name__ == "upload_part"
                and request["PartNumber"] == 2
            ):
                held()
            return {"ETag": '"e"'}

        class HeldCallback(Callback):
            def set_size(self, size):
                if stage == "before_open":
                    held()

            def relative_update(self, inc=1):
                if stage == "write_ended":
                    held()
                elif stage == "returned" and state["started"] == 0:
                    # Held without a stop, until the test releases it.
                    state["started"] = 1
                    release.wait(EVENT_TIMEOUT)

        fs.core.call = call
        blocker_started = threading.Event()
        blocker_release = threading.Event()
        blocker_ended = threading.Event()

        def blocker(*args, **kwargs):
            blocker_started.set()
            blocker_release.wait(EVENT_TIMEOUT)
            blocker_ended.set()
            return {}

        fs._sync_fs._info_entry = blocker
        try:
            with fs.transaction:
                task = asyncio.ensure_future(
                    fs._put_file(
                        str(local),
                        "s3://bucket/key",
                        callback=HeldCallback(),
                        block_size=block_size,
                        max_workers=1,
                    )
                )
                await wait_until(lambda: state["started"] == 1)
                if queued:
                    # Takes the only thread once the write has ended.
                    info = asyncio.ensure_future(fs._info("s3://bucket/other"))
                    await asyncio.sleep(0.1)
                if stage != "returned":
                    task.cancel()
                    await wait_until(lambda: state["stopped"] == 1)
                if queued:

                    def end_write_then_cancel():
                        # In one callback of the event loop, so that the task
                        # is cancelled before it sees the end of the write,
                        # once the only thread has taken the next call.
                        release.set()
                        assert blocker_started.wait(EVENT_TIMEOUT)
                        task.cancel()

                    asyncio.get_running_loop().call_soon(end_write_then_cancel)
                else:
                    task.cancel()
                # While the write is held, or the next call holds the thread.
                with pytest.raises(asyncio.CancelledError):
                    await await_bounded(task, timeout=2)
                assert not blocker_ended.is_set()
                if not queued:
                    # The write ends while the transaction is still open.
                    release.set()
                    await asyncio.to_thread(shutdown_bounded, fs._thread_pool)
            blocker_release.set()
            if queued:
                await info
                await asyncio.to_thread(shutdown_bounded, fs._thread_pool)
        finally:
            release.set()
            blocker_release.set()
        assert "complete_multipart_upload" not in requests
        assert "put_object" not in requests
        if multipart:
            assert requests[-1] == "abort_multipart_upload"

    @pytest.mark.asyncio
    async def test_transaction_write_cancelled_before_it_joins(self, tmp_path):
        # GH-1337: a _put_file() in a transaction that is cancelled twice
        # before it opens its file never adds the file to the transaction,
        # whose exit at any moment therefore commits nothing. The file used
        # to join the transaction in open(), and to be dropped from it only
        # afterwards.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        local = tmp_path / "local"
        local.write_bytes(b"a")
        state = {"started": 0, "ended": 0, "stopped": 0}
        release = threading.Event()
        held = self._held_until_stopped(state, release)
        requests = []
        joined = threading.Event()
        proceed = threading.Event()

        class HeldFiles(collections.deque):
            def append(self, file):
                # Holds the write once its file has joined the transaction.
                super().append(file)
                joined.set()
                proceed.wait(EVENT_TIMEOUT)

        class HeldCallback(Callback):
            def set_size(self, size):
                held()

        def call(method, **request):
            requests.append(method.__name__)
            return {}

        fs.core.call = call
        write_ended = threading.Event()
        run = _S3TransactionWrite.run

        def run_and_signal(transaction_write):
            try:
                run(transaction_write)
            finally:
                write_ended.set()

        try:
            with (
                mock.patch.object(_S3TransactionWrite, "run", run_and_signal),
                fs.transaction,
            ):
                fs.transaction.files = HeldFiles()
                task = asyncio.ensure_future(
                    fs._put_file(str(local), "s3://bucket/key", callback=HeldCallback())
                )
                await wait_until(lambda: state["started"] == 1)
                task.cancel()
                await wait_until(lambda: state["stopped"] == 1)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await await_bounded(task, timeout=2)
                release.set()
                # Exits once the file has joined, or once the write has ended.
                await wait_until(lambda: joined.is_set() or write_ended.is_set())
        finally:
            proceed.set()
            release.set()
        await asyncio.to_thread(shutdown_bounded, fs._thread_pool)
        assert not joined.is_set()
        assert requests == []

    @pytest.mark.asyncio
    async def test_transaction_write_stopped_by_enclosing_scope(self):
        # GH-1337: a transaction write that an enclosing stop scope, not a
        # cancellation, has stopped raises instead of returning, since its
        # file is discarded and left out of the transaction. The
        # concurrent.futures.CancelledError of the stop reaches the coroutine
        # as asyncio.CancelledError, which asyncio.wrap_future() converts it to.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        requests = []

        def call(method, **request):
            requests.append(method.__name__)
            return {}

        fs.core.call = call
        stop = threading.Event()
        stop.set()
        with fs.transaction:
            with stop_retries_on(stop), pytest.raises(asyncio.CancelledError):
                await fs._pipe_file("s3://bucket/key", b"a")
            assert not fs.transaction.files
        assert requests == []

    @pytest.mark.asyncio
    async def test_put_pipe_return_values(self, tmp_path):
        # GH-1337: _put() and _pipe() return the values of their per-object
        # calls, as fsspec's do, and _put() accepts a path-like destination.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        local = tmp_path / "local"
        local.write_bytes(b"a")

        assert await fs._pipe("s3://bucket/a", b"a") == [None]
        assert await fs._put(str(local), PurePosixPath("bucket/b")) == [None]
        assert store == {"a", "b"}

    @pytest.mark.parametrize(
        ("call", "expected", "sizes"),
        [
            pytest.param(
                lambda fs, tmp, cb: fs._get("s3://bucket/dir/a", str(tmp / "out"), callback=cb),
                [("done", None)],
                [1],
                id="get-file",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._get([], [], callback=cb), [], [0], id="get-no-pairs"
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._get("s3://bucket/dir", str(tmp / "out"), callback=cb),
                None,
                [],
                id="get-directory",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._get(
                    "s3://bucket/deep", str(tmp / "out"), recursive=True, maxdepth=1, callback=cb
                ),
                None,
                [],
                id="get-maxdepth-directories",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._get(
                    PurePosixPath("bucket/dir"), str(tmp / "out"), callback=cb
                ),
                None,
                [],
                id="get-path-like-directory",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._put(str(tmp / "src" / "a"), "s3://bucket/up", callback=cb),
                [("done", None)],
                [1],
                id="put-file",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._put(
                    str(tmp / "empty"), "s3://bucket/up/", recursive=True, callback=cb
                ),
                [],
                [0],
                id="put-recursive-empty-directory",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._put(str(tmp / "src"), "s3://bucket/up/", callback=cb),
                None,
                [],
                id="put-directory",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._put(
                    str(tmp / "deep"), "s3://bucket/up/", recursive=True, maxdepth=1, callback=cb
                ),
                None,
                [],
                id="put-maxdepth-directories",
            ),
            pytest.param(
                lambda fs, tmp, cb: fs._put(tmp / "empty", "s3://bucket/up/", callback=cb),
                None,
                [],
                id="put-path-like-directory",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_get_put_return_values(self, tmp_path, call, expected, sizes):
        # GH-1429: _get() and _put() return what fsspec's return: the results
        # of the transfers as the callback's branch_coro() wraps them, or
        # None, without a use of the callback, when a source given as a str
        # copied without recursive, or with maxdepth, names only directories.
        # GH-1470: a path-like source returns what its string returns, as
        # every method uses it as its string; fsspec keeps its directories.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"dir/a", "deep/sub/a"})
        (tmp_path / "src").mkdir()
        (tmp_path / "src" / "a").write_bytes(b"a")
        (tmp_path / "empty").mkdir()
        (tmp_path / "deep" / "sub").mkdir(parents=True)
        (tmp_path / "deep" / "sub" / "a").write_bytes(b"a")

        class Recording(Callback):
            def __init__(self):
                super().__init__()
                self.sizes = []

            def set_size(self, size):
                self.sizes.append(size)
                super().set_size(size)

            def branch_coro(self, fn):
                run = super().branch_coro(fn)

                async def wrapped(path1, path2, **kwargs):
                    return "done", await run(path1, path2, **kwargs)

                return wrapped

        callback = Recording()
        # Records every use of the callback.
        spy = mock.Mock(wraps=callback)
        result = await await_bounded(call(fs, tmp_path, spy))
        assert result == expected
        assert callback.sizes == sizes
        assert (spy.mock_calls == []) is (expected is None)
        # One update of the progress for each transfer, as in fsspec.
        assert spy.relative_update.call_args_list == [mock.call(1)] * len(result or [])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("files", "kwargs", "expected"),
        [
            # A single download keeps the max_workers of the filesystem.
            (1, {}, None),
            (2, {}, 2),
            # More downloads than max_workers (4) get one range each.
            (8, {}, 1),
            (2, {"batch_size": 1}, None),
            (2, {"batch_size": -1}, 2),
            # A smaller max_workers of the caller is kept.
            (2, {"max_workers": 1}, 1),
        ],
    )
    async def test_get_window(self, tmp_path, files, kwargs, expected):
        # GH-1323: as in S3FileSystem.get(), each download gets max(1,
        # max_workers // n) parallel range reads, n being the downloads
        # that run at once, so that a batch holds about max_workers bodies.
        # Each download used to get max_workers of them.
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=4,
            skip_instance_cache=True,
        )
        serve_s3_keys(fs._sync_fs, {f"dir/{i}" for i in range(files)})
        windows = []

        def get_file(rpath, lpath, **get_kwargs):
            windows.append(get_kwargs.get("max_workers"))

        fs._sync_fs.get_file = get_file
        await fs._get(
            [f"s3://bucket/dir/{i}" for i in range(files)],
            [str(tmp_path / str(i)) for i in range(files)],
            **kwargs,
        )
        assert windows == [expected] * files

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("fs_kwargs", "conf", "kwargs", "expected"),
        [
            # GH-1456: an explicit None takes the batch size of the
            # filesystem, as in S3FileSystem.get(). It used to take fsspec's
            # default, as fsspec's _get() does.
            ({"batch_size": 1}, {}, {"batch_size": None}, None),
            # GH-1456: fsspec's configured default batch size does not
            # apply; None is max_workers. It used to be counted.
            ({}, {"gather_batch_size": 1}, {}, 2),
            # 0 is rejected before any download is created.
            ({}, {}, {"batch_size": 0}, ValueError),
        ],
    )
    async def test_get_batch_size(self, tmp_path, monkeypatch, fs_kwargs, conf, kwargs, expected):
        # GH-1427: the window of each download counts the downloads that run
        # at once. GH-1456: _get() resolves its batch size as
        # S3FileSystem.get() does. The given fsspec configuration replaces
        # any other.
        monkeypatch.setattr(fsspec_config, "conf", dict(conf))
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=4,
            skip_instance_cache=True,
            **fs_kwargs,
        )
        serve_s3_keys(fs._sync_fs, {"dir/0", "dir/1"})
        windows = []

        def get_file(rpath, lpath, **get_kwargs):
            windows.append(get_kwargs.get("max_workers"))

        fs._sync_fs.get_file = get_file
        get = fs._get(
            ["s3://bucket/dir/0", "s3://bucket/dir/1"],
            [str(tmp_path / "0"), str(tmp_path / "1")],
            **kwargs,
        )
        if expected is ValueError:
            with pytest.raises(ValueError, match="batch_size"):
                await get
        else:
            await get
        assert windows == ([] if expected is ValueError else [expected] * 2)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("rpath", ["s3://bucket/key", ["s3://bucket/key"]])
    async def test_get_relative_destination_list(self, tmp_path, monkeypatch, rpath):
        # GH-1323: relative local paths in a list are made absolute, as
        # fsspec's _get() does for one source, so that it can create their
        # parent directories.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"key"})
        monkeypatch.chdir(tmp_path)

        await fs._get(rpath, ["download.txt"])
        assert (tmp_path / "download.txt").read_bytes() == b"aa"

    @pytest.mark.asyncio
    async def test_put_recursive_creates_no_directories(self, tmp_path):
        # GH-1337: a recursive _put() sends no request for the local
        # directories. fsspec's _put() created a directory for each, which
        # looked up the bucket, created it if it was missing and allowed, and
        # otherwise raised PermissionError before any upload.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "src" / "sub").mkdir(parents=True)
        (tmp_path / "src" / "a").write_bytes(b"a")
        (tmp_path / "src" / "sub" / "b").write_bytes(b"b")

        await fs._put(f"{tmp_path}/src/", "s3://bucket/dst/", recursive=True)
        assert store == {"dst/a", "dst/sub/b"}
        assert [name for name, _ in requests] == ["put_object", "put_object"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("small_files", "kwargs", "expected"),
        [
            # A single upload keeps the max_workers of the filesystem.
            (0, {}, 4),
            # Two uploads at once get two parts each.
            (1, {}, 2),
            (1, {"batch_size": 1}, 4),
            # A smaller max_workers of the caller is kept.
            (1, {"max_workers": 1}, 1),
        ],
    )
    async def test_put_window(self, tmp_path, small_files, kwargs, expected):
        # GH-1427: as in S3FileSystem.put(), each upload sends max(1,
        # max_workers // n) parts at once, n being the uploads that run at
        # once, so that a batch holds about max_workers parts. Each upload
        # used to send up to max_workers of them.
        fs = AioS3FileSystem(client=mock_client(), max_workers=4, skip_instance_cache=True)
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        overlap, state = overlapping_calls(expected)

        def upload_part(**part_kwargs):
            overlap()
            return S3MultipartUploadPart(part_kwargs["part_number"], {"ETag": '"e"'})

        core = fs._sync_fs.core
        core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "big", "UploadId": "u"})
        )
        core.upload_part = mock.MagicMock(side_effect=upload_part)
        core.complete_multipart_upload = mock.MagicMock()
        core.put_object = mock.MagicMock()
        # One file of four parts, and small files of a single request each.
        big = tmp_path / "big"
        big.write_bytes(b"a" * block_size * 4)
        lpaths = [str(big)]
        for i in range(small_files):
            (tmp_path / str(i)).write_bytes(b"a")
            lpaths.append(str(tmp_path / str(i)))

        await fs._put(
            lpaths,
            [f"s3://bucket/{os.path.basename(p)}" for p in lpaths],
            block_size=block_size,
            **kwargs,
        )
        assert core.upload_part.call_count == 4
        assert core.put_object.call_count == small_files
        assert state["peak"] == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("operation", "fs_kwargs", "conf", "count", "kwargs", "expected"),
        [
            (operation, {}, {}, *case)
            for operation in ("copy", "mv", "pipe")
            for case in (
                # A single object keeps the max_workers of the filesystem.
                (1, {}, None),
                (2, {}, 2),
                # More objects than max_workers (4) get one request each.
                (8, {}, 1),
                # A smaller max_workers of the caller is kept.
                (2, {"max_workers": 1}, 1),
            )
        ]
        + [
            (operation, fs_kwargs, {}, 2, kwargs, None)
            for operation in ("copy", "mv", "pipe")
            for fs_kwargs, kwargs in (({}, {"batch_size": 1}), ({"batch_size": 1}, {}))
        ]
        # GH-1456: fsspec's configured default batch size does not apply;
        # None is max_workers, as in S3FileSystem. It used to be counted.
        + [
            (operation, {}, {"nofiles_gather_batch_size": 1}, 2, {}, 2)
            for operation in ("copy", "mv", "pipe")
        ]
        # Any mapping of values, or other object with items(), whose items
        # fsspec writes.
        + [(operation, {}, {}, 2, {}, 2) for operation in ("pipe-mapping", "pipe-items")],
    )
    async def test_batch_window(
        self, monkeypatch, operation, fs_kwargs, conf, count, kwargs, expected
    ):
        # GH-1427: as in S3FileSystem, each multipart copy or write of a batch
        # gets max(1, max_workers // n) parallel requests, n being the objects
        # that run at once. Each one used to get max_workers of them. The
        # given fsspec configuration replaces any other.
        monkeypatch.setattr(fsspec_config, "conf", dict(conf))
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=4,
            skip_instance_cache=True,
            **fs_kwargs,
        )
        serve_s3_keys(fs._sync_fs, {f"src/{i}" for i in range(count)})
        windows = []

        async def copy_file(path1, path2, match_source=False, **copy_kwargs):
            windows.append(copy_kwargs.get("max_workers"))

        def pipe_file(path, value, **pipe_kwargs):
            windows.append(pipe_kwargs.get("max_workers"))

        fs._copy_file = copy_file
        fs._sync_fs.pipe_file = pipe_file
        targets = [f"s3://bucket/dst/{i}" for i in range(count)]
        if operation == "pipe":
            await fs._pipe(dict.fromkeys(targets, b"x"), **kwargs)
        elif operation == "pipe-mapping":
            await fs._pipe(collections.UserDict(dict.fromkeys(targets, b"x")), **kwargs)
        elif operation == "pipe-items":
            values = dict.fromkeys(targets, b"x")
            await fs._pipe(SimpleNamespace(items=values.items), **kwargs)
        else:
            sources = [f"s3://bucket/src/{i}" for i in range(count)]
            await getattr(fs, f"_{operation}")(sources, targets, **kwargs)
        assert windows == [expected] * count

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["path-like", "open-file"])
    async def test_pipe_single_path_objects(self, path):
        # GH-1427: a path-like object or an fsspec OpenFile names a single
        # destination, as fsspec's stringify_path() reads it, while an object
        # with items() holds several values.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        target = PurePosixPath("bucket/key") if path == "path-like" else OpenFile(fs, "bucket/key")

        await fs._pipe(target, b"x")
        assert store == {"key"}

    @pytest.mark.asyncio
    async def test_pipe_single_path_trailing_slash(self):
        # GH-1511: _pipe() of a single path names its destination as fsspec
        # does, without the trailing slash, as S3FileSystem.pipe() does,
        # while _pipe_file() writes the key as written.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())

        await fs._pipe("s3://bucket/dir/", b"x")
        assert store == {"dir"}
        await fs._pipe_file("s3://bucket/dir/", b"x")
        assert store == {"dir", "dir/"}

    @pytest.mark.parametrize("intrans", [False, True])
    def test_object_methods_subclass_protocol(self, tmp_path, intrans):
        # GH-1511: pipe_file(), put_file() and get_file() parse the path with
        # the protocols of the class, which the internal S3FileSystem does
        # not have in a subclass with other protocols, also in a
        # transaction, whose writer used to remove them.

        class Other(AioS3FileSystem):
            protocol = ("other",)

        fs = Other(key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True)
        store, _ = serve_s3_keys(fs._sync_fs, {"k"})
        local = tmp_path / "data"
        local.write_bytes(b"a")

        with fs.transaction if intrans else contextlib.nullcontext():
            fs.pipe_file("other://bucket/p/", b"x")
            fs.put_file(str(local), "other://bucket/u/")
            # A write of a transaction is committed with it.
            assert store == ({"k"} if intrans else {"k", "p/", "u/"})
        assert store == {"k", "p/", "u/"}
        fs.get_file("other://bucket/k", str(tmp_path / "out"))
        assert (tmp_path / "out").read_bytes() == b"aa"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("source", "data"), [("dir", b"payload"), ("dir/", b"marker")])
    async def test_get_paired_source_as_written(self, tmp_path, source, data):
        # GH-1511: as in S3FileSystem.get(), a source in a list paired with a
        # list of destinations is downloaded at its key as written.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store_s3_objects(fs._sync_fs, {"dir": b"payload", "dir/": b"marker"})
        out = tmp_path / "out"

        await fs._get([f"s3://bucket/{source}"], [str(out)])
        assert out.read_bytes() == data

    def test_pipe_spellings_of_one_object_subclass_protocol(self):
        # GH-1511: _pipe() finds two spellings of a path of a subclass with
        # other protocols to name the same object, as it does for s3.

        class Other(AioS3FileSystem):
            protocol = ("other",)

        fs = Other(key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True)
        store, _ = serve_s3_keys(fs._sync_fs, set())

        with pytest.raises(ValueError, match="same destination"):
            fs.pipe({"other://bucket/k": b"a", "other::bucket/k": b"b"})
        assert store == set()
        fs.pipe("other://bucket/k", b"a")
        assert store == {"k"}
        # The protocols of the internal S3FileSystem are not those of the
        # subclass.
        with pytest.raises(ValueError, match="Invalid S3 path"):
            fs.pipe("s3://bucket/k", b"a")

    def test_get_file_outfile_without_local_path(self):
        # GH-1511: as S3FileSystem.get_file(), the local path is not needed
        # with an outfile.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"k"})
        out = io.BytesIO()

        fs.get_file("s3://bucket/k", outfile=out)
        assert out.getvalue() == b"aa"
        # Positionally, as S3FileSystem.get_file() takes it.
        out = io.BytesIO()
        fs.get_file("s3://bucket/k", None, Callback(), out)
        assert out.getvalue() == b"aa"

    @pytest.mark.asyncio
    async def test_put_checks_directories_in_thread(self, tmp_path):
        # GH-1427: the local directories are left out in the thread that
        # pairs the paths. _put() used to check each local path with
        # os.path.isdir() on the event loop.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs._sync_fs, set())
        (tmp_path / "src" / "sub").mkdir(parents=True)
        (tmp_path / "src" / "a").write_bytes(b"a")
        isdir = os.path.isdir
        on_loop = []

        def checked_isdir(path):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                on_loop.append(path)
            return isdir(path)

        with mock.patch("os.path.isdir", checked_isdir):
            await fs._put(f"{tmp_path}/src/", "s3://bucket/dst/", recursive=True)
        assert store == {"dst/a"}
        assert on_loop == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "case", ["copy-destination", "copy-source", "pipe", "put", "get-destination"]
    )
    async def test_batch_conflicting_pairs(self, tmp_path, case):
        # GH-1398: as in S3FileSystem, pairs whose outcome would depend on the
        # order of the concurrent transfers raise before anything is
        # transferred. They used to be transferred at the same time.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"a", "b"})
        local = [tmp_path / "x", tmp_path / "y"]
        for path in local:
            path.write_bytes(b"x")
        operations = {
            # Two sources with one destination.
            "copy-destination": lambda: fs._copy(
                ["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/c"] * 2
            ),
            # A destination that is another source.
            "copy-source": lambda: fs._copy(
                ["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/b", "s3://bucket/c"]
            ),
            # Two keys of one object.
            "pipe": lambda: fs._pipe({"s3://bucket/a": b"1", "bucket/a": b"2"}),
            "put": lambda: fs._put([str(p) for p in local], ["s3://bucket/a", "bucket/a"]),
            # Two spellings of one local file.
            "get-destination": lambda: fs._get(
                ["s3://bucket/a", "s3://bucket/b"], [str(local[0]), f"{tmp_path}/./x"]
            ),
        }
        with pytest.raises(ValueError, match="Cannot"):
            await operations[case]()
        assert store == {"a", "b"}
        transfers = {"copy_object", "put_object", "get_object", "create_multipart_upload"}
        assert not [name for name, _ in requests if name in transfers]
        assert [p.read_bytes() for p in local] == [b"x", b"x"]

    @pytest.mark.asyncio
    async def test_get_outfile_runs_in_order(self, tmp_path):
        # GH-1398: as in S3FileSystem.get(), downloads into one output stream
        # run one after another, in the order of the sources, and the local
        # paths, which _get_file() ignores then, do not conflict. They used
        # to write into the stream at the same time.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        sources = [f"s3://bucket/src/{i}" for i in range(3)]
        started = []
        # Each download waits for its own release.
        releases = [asyncio.Event() for _ in sources]

        async def get_file(rpath, lpath, callback=None, outfile=None, **kwargs):
            started.append(rpath)
            await releases[len(started) - 1].wait()
            outfile.write(rpath.encode() + b";")

        fs._get_file = get_file
        outfile = io.BytesIO()
        task = asyncio.ensure_future(
            fs._get(sources, [str(tmp_path / "unused")] * 3, outfile=outfile)
        )
        try:
            for count, release in enumerate(releases, 1):
                await wait_until(lambda count=count: len(started) >= count)
                # A download scheduled with the waiting one would have
                # started by now.
                for _ in range(10):
                    await asyncio.sleep(0)
                # GH-1491: the sources are passed on without the protocol.
                assert started == [p[5:] for p in sources[:count]]
                release.set()
        finally:
            for release in releases:
                release.set()
            await await_bounded(task)
        assert outfile.getvalue() == b"".join(p[5:].encode() + b";" for p in sources)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path_like", [False, True])
    async def test_get_file_like_destinations(self, tmp_path, path_like):
        # GH-1425: as in S3FileSystem.get(), a list of destinations may hold
        # file-like objects, which the files are written into, also when
        # they are os.PathLike, and the parent directories of a local path
        # are created. _get() created the parent directory of every
        # destination first, which raised TypeError for a file-like object,
        # and wrote to the path of an os.PathLike one.
        class PathLikeStream(io.BytesIO):
            def __fspath__(self):
                return str(tmp_path / "unused" / "stream")

        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"a", "b"})
        serve = fs.core.call

        def call(method, **request):
            # Each object holds its key twice, so that the destinations tell
            # the objects apart.
            response = serve(method, **request)
            if "Body" in response:
                response = {**response, "Body": io.BytesIO(request["Key"].encode() * 2)}
            return response

        fs.core.call = call
        stream = PathLikeStream() if path_like else io.BytesIO()

        await await_bounded(
            fs._get(["s3://bucket/a", "s3://bucket/b"], [stream, str(tmp_path / "new" / "b")])
        )
        assert stream.getvalue() == b"aa"
        assert (tmp_path / "new" / "b").read_bytes() == b"bb"
        assert not (tmp_path / "unused").exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("keys", "rpath", "lpath", "kwargs"),
        [
            # An object and a key below it.
            ({"k", "k/child"}, "s3://bucket/k", "out/", {"recursive": True}),
            # Destinations that the caller names.
            (
                {"k", "k/child"},
                ["s3://bucket/k", "s3://bucket/k/child"],
                ["out/a", "out/a/b"],
                {},
            ),
        ],
    )
    async def test_get_file_with_destinations_below_it(self, tmp_path, keys, rpath, lpath, kwargs):
        # GH-1487: as in S3FileSystem.get(), a download that writes a file at
        # a local path that another destination lies below raises before any
        # transfer or local directory. It failed with IsADirectoryError after
        # creating the directory of the key below the object.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, keys)
        local = (
            [f"{tmp_path}/{p}" for p in lpath] if isinstance(lpath, list) else f"{tmp_path}/{lpath}"
        )

        with pytest.raises(ValueError):  # noqa: PT011
            await await_bounded(fs._get(rpath, local, **kwargs))
        assert not [name for name, _ in requests if name == "get_object"]
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("rpath", "local"),
        [
            ("s3://bucket/dir", ["dir/", "dir/a", "dir/b"]),
            ("s3://bucket/dir/", ["a", "b"]),
        ],
    )
    async def test_get_folder_markers(self, tmp_path, rpath, local):
        # GH-1487: as in S3FileSystem.get(), a folder marker creates the local
        # directory of its directory, which it does not conflict with. It
        # raised "Cannot get several paths to the same destination.", and
        # for "dir/" IsADirectoryError.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"dir/", "dir/a", "dir/b"})

        await await_bounded(fs._get(rpath, f"{tmp_path}/out/", recursive=True))
        out = tmp_path / "out"
        assert (
            sorted(
                p.relative_to(out).as_posix() + ("/" if p.is_dir() else "") for p in out.rglob("*")
            )
            == local
        )
        assert not [r for name, r in requests if name == "get_object" and r["Key"].endswith("/")]

    def test_open_compressed_write_raises_commit_failure(self):
        # GH-1518: as S3FileSystem.open() does, the close of the compressed
        # file commits the file of the object and raises the failure of the
        # commit.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs._sync_fs)

        f = fs.open("s3://bucket/key", "xb", compression="gzip")
        f.write(b"data")
        # Another client creates the object before the commit.
        objects["key"] = b"other"

        with pytest.raises(FileExistsError):
            f.close()
        assert objects["key"] == b"other"

    @pytest.mark.asyncio
    async def test_get_looks_up_directories_once(self, tmp_path):
        # GH-1487: as in S3FileSystem.get(), _get() reuses the lookups of the
        # check for the directories instead of letting _get_file() look them
        # up again.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"t/d/f", "t/d/g"})

        await await_bounded(fs._get("s3://bucket/t", f"{tmp_path}/out/", recursive=True))
        lookups = [r["Key"] for name, r in requests if name == "head_object"]
        assert sorted(k for k in lookups if k in {"t", "t/d"}) == ["t", "t/d"]
        assert sorted(p.name for p in (tmp_path / "out" / "t" / "d").iterdir()) == ["f", "g"]

    @pytest.mark.asyncio
    async def test_get_uncreatable_directory_fails_first(self, tmp_path):
        # GH-1425: as in fsspec's _get(), the parent directories of the local
        # paths are created before any download, so a directory that cannot
        # be created fails before the other files are downloaded.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"a", "b"})
        (tmp_path / "file").write_bytes(b"")

        with pytest.raises(FileExistsError):
            await await_bounded(
                fs._get(
                    ["s3://bucket/a", "s3://bucket/b"],
                    [str(tmp_path / "a"), str(tmp_path / "file" / "b")],
                    batch_size=1,
                )
            )
        assert sorted(p.name for p in tmp_path.iterdir()) == ["file"]
        assert not any(name == "get_object" for name, _ in requests)

    @pytest.mark.asyncio
    async def test_get_outfile_creates_no_directories(self, tmp_path):
        # GH-1425: as in S3FileSystem.get(), the local paths that _get_file()
        # ignores for an outfile are not created. _get() created their parent
        # directories.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"a", "b"})
        outfile = io.BytesIO()

        await await_bounded(
            fs._get(
                ["s3://bucket/a", "s3://bucket/b"],
                [str(tmp_path / "new" / "unused")] * 2,
                outfile=outfile,
            )
        )
        assert outfile.getvalue() == b"aaaa"
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.asyncio
    async def test_expand_path_kwargs(self):
        # GH-1337: the keyword arguments of _expand_path() reach the listing,
        # as with S3FileSystem.expand_path(). fsspec's _expand_path() takes
        # none, so they raised TypeError.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"dir/a1", "dir/b1"})

        assert await fs._expand_path("s3://bucket/dir", recursive=True, prefix="a") == [
            "bucket/dir",
            "bucket/dir/a1",
        ]

    def test_strip_protocol_keeps_version_slashes(self):
        # GH-1469: as S3FileSystem, whose expansion and lookups the
        # filesystem runs, so that both name the same paths.
        path = "s3://bucket/a/key?versionId=v1/"
        assert AioS3FileSystem._strip_protocol(path) == "bucket/a/key?versionId=v1/"
        assert AioS3FileSystem._parent(path) == "bucket/a"

        # The protocols and the root marker of a subclass are used, as fsspec
        # uses them.
        class Filesystem(AioS3FileSystem):
            protocol = ("s3", "s3a", "other")
            root_marker = "/"

        assert Filesystem._strip_protocol("other://bucket/key?versionId=v1/") == (
            "bucket/key?versionId=v1/"
        )
        assert Filesystem._parent("other://bucket/a/key") == "/bucket/a"
        assert Filesystem._parent("other://bucket/a/key?versionId=x/y") == "/bucket/a"
        assert Filesystem._parent("s3://bucket?versionId=v1/") == "/"
        # GH-1491: the parent is joined to the root marker once.
        assert Filesystem._parent("/bucket/a/key") == "/bucket/a"

    @pytest.mark.asyncio
    async def test_glob_pattern_ending_in_a_slash_after_a_query(self):
        # GH-1469: as with S3FileSystem.glob(), the pattern selects the
        # directories that it matches.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"abversionId=v1/x", "acversionId=v1"})

        assert await fs._glob("s3://bucket/a?versionId=v1/") == ["bucket/abversionId=v1"]

    @pytest.mark.asyncio
    async def test_get_passes_kwargs_to_expansion(self, tmp_path):
        # GH-1425: as with S3FileSystem.get(), the keyword arguments of
        # _get() reach the expansion of the sources, such as prefix, and
        # select the same objects; withdirs, which the expansion sets itself,
        # is accepted. They were passed to _get_file() only, and every object
        # below the source was downloaded.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs._sync_fs, {"dir/a1", "dir/b1"})

        await await_bounded(
            fs._get(
                "s3://bucket/dir",
                str(tmp_path / "out"),
                recursive=True,
                prefix="a",
                withdirs=True,
            )
        )
        assert [p.name for p in (tmp_path / "out").iterdir()] == ["a1"]

    @pytest.mark.asyncio
    async def test_cat_passes_kwargs_to_expansion(self):
        # GH-1425: as with S3FileSystem.cat(), the keyword arguments of _cat()
        # reach the expansion of the paths, such as prefix and withdirs, and
        # are not sent with GetObject, while the request parameters are. They
        # were sent with GetObject only, which botocore rejected, and did not
        # select the paths.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"d/a1", "d/a2/b", "d/b1"})

        assert await await_bounded(
            fs._cat(
                "s3://bucket/d/*",
                prefix="a",
                withdirs=False,
                maxdepth=1,
                refresh=True,
                RequestPayer="requester",
            )
        ) == {"bucket/d/a1": b"aa"}
        assert [r for name, r in requests if name == "get_object"] == [
            {"RequestPayer": "requester", "Bucket": "bucket", "Key": "d/a1"}
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("argument", ["batch_size", "max_workers", "filesystem", "assigned"])
    async def test_rm_batch_size(self, argument):
        # GH-1337: batch_size of _rm() is the number of DeleteObjects requests
        # sent at once, and max_workers its deprecated alias, as for
        # S3FileSystem.rm(). batch_size was ignored, and max_workers was sent
        # to DeleteObjects, which rejected it. GH-1456: so is the batch_size
        # of the filesystem, also one assigned after it was created, which
        # _rm() used to ignore.
        fs = AioS3FileSystem(
            client=mock_client(),
            skip_instance_cache=True,
            **({"batch_size": 1} if argument == "filesystem" else {}),
        )
        if argument == "assigned":
            fs.batch_size = 1
        overlap, state = overlapping_calls(2, timeout=0.2)
        requests = []

        def call(method, **request):
            requests.append(request)
            overlap()
            return {}

        fs.core.call = call
        with contextlib.ExitStack() as stack:
            if argument == "max_workers":
                stack.enter_context(pytest.warns(DeprecationWarning, match="use batch_size"))
            await fs._rm(
                ["s3://b1/a", "s3://b2/b"],
                **({argument: 1} if argument in {"batch_size", "max_workers"} else {}),
            )
        assert state["peak"] == 1
        assert sorted(r["Bucket"] for r in requests) == ["b1", "b2"]
        assert all(set(r) == {"Bucket", "Delete"} for r in requests)

    @pytest.mark.asyncio
    async def test_cp_file_fsspec_arguments(self):
        # GH-1337: the recursive, maxdepth, and on_error arguments of
        # _cp_file(), unused as with S3FileSystem.cp_file(), are not sent to
        # CopyObject, which rejected them.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, {"key"})

        await fs._cp_file(
            "s3://bucket/key", "s3://bucket/dst", recursive=True, maxdepth=1, on_error="ignore"
        )
        assert [r for name, r in requests if name == "copy_object"] == [
            {"CopySource": {"Bucket": "bucket", "Key": "key"}, "Bucket": "bucket", "Key": "dst"}
        ]

    @pytest.mark.parametrize(("mode", "open_mode"), [("overwrite", "wb"), ("create", "xb")])
    def test_put_file_in_transaction_open_parameters(self, tmp_path, mode, open_mode):
        # GH-969: in a transaction, the open() parameters of put_file() go to
        # the file, and the other parameters, also in s3_additional_kwargs, to
        # S3. GH-972: fsspec's mode argument selects the mode of the file.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._open = mock.MagicMock()
        lpath = tmp_path / "data.csv"
        lpath.write_bytes(b"a")

        with fs.transaction:
            fs.put_file(
                str(lpath),
                "s3://bucket/key",
                mode=mode,
                block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                max_workers=2,
                StorageClass="STANDARD_IA",
            )
            # Without them, the file gets the defaults of the filesystem.
            fs.put_file(str(lpath), "s3://bucket/key", mode=mode)

        assert fs._open.call_args_list == [
            mock.call(
                S3Path("bucket", "key"),
                open_mode,
                autocommit=False,
                block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                max_workers=2,
                s3_additional_kwargs={"StorageClass": "STANDARD_IA", "ContentType": "text/csv"},
            ),
            mock.call(
                S3Path("bucket", "key"),
                open_mode,
                autocommit=False,
                block_size=fs._sync_fs.default_block_size,
                max_workers=fs._sync_fs.max_workers,
                s3_additional_kwargs={"ContentType": "text/csv"},
            ),
        ]

    @pytest.mark.asyncio
    async def test_cp_file_directory(self):
        # GH-1008: recursive copy() passes the directories, which used to be
        # sent to CopyObject and fail with NoSuchKey.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs._info_entry = mock.MagicMock(return_value=S3Object.directory("bucket", "src"))
        fs.core.call = mock.MagicMock()

        await fs._cp_file("s3://bucket/src", "s3://bucket/dst")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("keys", "path1", "looked_up", "copied", "raises"),
        [
            # A folder marker, which was looked up as "dir" and skipped as
            # the directory.
            ({"dir/", "dir/a"}, "s3://bucket/dir/", "dir/", [("dir/", None, "dst")], None),
            # An object "k" without "k/", which was looked up as "k" and
            # then copied as "k/".
            ({"k"}, "s3://bucket/k/", "k/", [], FileNotFoundError),
        ],
    )
    @pytest.mark.asyncio
    async def test_cp_file_looks_up_the_copied_key(self, keys, path1, looked_up, copied, raises):
        # GH-1510: _cp_file() looks up the key that it copies, as written, for
        # its type and size, as S3FileSystem.cp_file() does.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs._sync_fs, keys)
        with pytest.raises(raises) if raises else contextlib.nullcontext():
            await fs._cp_file(path1, "s3://bucket/dst")
        assert [t for t in s3_request_targets(requests) if t[0] == "head_object"] == [
            ("head_object", looked_up, None)
        ]
        assert s3_copy_targets(requests) == copied

    @pytest.mark.parametrize(("method", "stored"), [("_copy", {"a", "dst/a"}), ("_mv", {"dst/a"})])
    @pytest.mark.asyncio
    async def test_recursive_copy_of_a_bucket(self, method, stored):
        # GH-1510: a recursive copy or move of a bucket leaves the bucket out,
        # as S3FileSystem does. The bucket was paired as a source, which
        # raised "Cannot copy buckets." once every object had been copied.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"a"})
        await getattr(fs, method)("s3://bucket", "s3://bucket/dst", recursive=True)
        assert s3_copy_targets(requests) == [("a", None, "dst/a")]
        assert store == stored

    @pytest.mark.asyncio
    async def test_copy_version(self):
        # GH-979: a version is copied to a destination named after its key,
        # not globbed with "?" as a wildcard.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"b"})

        await fs._copy("s3://bucket/b?versionId=v1", "s3://bucket/d/", RequestPayer="requester")
        assert [r for name, r in requests if name == "copy_object"] == [
            {
                "CopySource": {"Bucket": "bucket", "Key": "b", "VersionId": "v1"},
                "Bucket": "bucket",
                "Key": "d/b",
                "RequestPayer": "requester",
            }
        ]
        assert store == {"b", "d/b"}

    @pytest.mark.parametrize("method", ["_info", "_ls", "_find", "_glob", "_walk"])
    @pytest.mark.asyncio
    async def test_returned_entries_are_copies(self, method):
        # GH-1382: changing a returned entry, or its metadata, does not change
        # the cached entry, which the next call returns again.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.call = mock.MagicMock()
        file = S3Object(
            init={"Metadata": {"k": "v"}},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="dir/a",
        )
        sub_file = S3Object(
            init={}, type=S3ObjectType.S3_OBJECT_TYPE_FILE, bucket="bucket", key="dir/sub/b"
        )
        cache = sync_fs._listing_cache
        # Listings that agree with each other (GH-1525).
        cache.put_listing("bucket/dir", "/", [file, S3Object.directory("bucket", "dir/sub")])
        cache.put_listing("bucket/dir", "", [file, sub_file])
        cache.put_listing("bucket/dir/sub", "/", [sub_file])
        expected = copy.deepcopy(file)

        async def entries():
            if method == "_info":
                return [await fs._info("bucket/dir/a")]
            if method == "_ls":
                return await fs._ls("bucket/dir", detail=True)
            if method == "_find":
                return list((await fs._find("bucket/dir", detail=True)).values())
            if method == "_glob":
                return list((await fs._glob("bucket/dir/*", detail=True)).values())
            return [
                entry
                async for _, dirs, files in fs._walk("bucket/dir", detail=True)
                for entry in (*dirs.values(), *files.values())
            ]

        for entry in await entries():
            entry["size"] = 999
            if "metadata" in entry:
                entry["metadata"]["k"] = "changed"
        assert file == expected
        assert [e for e in await entries() if e["name"] == "bucket/dir/a"] == [expected]
        sync_fs.core.call.assert_not_called()

    @pytest.mark.asyncio
    async def test_walk_detail_lists_the_listed_directories(self):
        # GH-1382: changing a yielded directory entry does not change what
        # the walk lists below it.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        # A listing of another prefix fails, which the walk yields empty.
        sync_fs.core.call = mock.MagicMock(side_effect=FileNotFoundError)
        cache = sync_fs._listing_cache
        cache.put_listing("bucket/dir", "/", [S3Object.directory("bucket", "dir/sub")])
        cache.put_listing(
            "bucket/dir/sub",
            "/",
            [
                S3Object(
                    init={}, type=S3ObjectType.S3_OBJECT_TYPE_FILE, bucket="bucket", key="dir/sub/b"
                )
            ],
        )

        walked = []
        async for root, dirs, files in fs._walk("bucket/dir", detail=True):
            walked.append((root, list(files)))
            for entry in dirs.values():
                entry["name"] = entry["key"] = "changed"
        assert walked == [("bucket/dir", []), ("bucket/dir/sub", ["b"])]
        sync_fs.core.call.assert_not_called()

    @pytest.mark.asyncio
    async def test_expand_path_glob_lists_stem_prefix(self):
        # A glob lists only the keys that start with the stem before the
        # first wildcard, as fsspec's async expansion, which _expand_path()
        # used before GH-1337, does.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.call = mock.MagicMock(
            side_effect=lambda method, **request: {"Contents": [], "KeyCount": 0}
        )

        with pytest.raises(FileNotFoundError):
            await fs._expand_path("s3://bucket/reports/2026-*.csv")
        listings = [
            c.kwargs
            for c in sync_fs.core.call.call_args_list
            if c.args[0] is sync_fs.core.client.list_objects_v2
        ]
        assert listings[0]["Prefix"] == "reports/2026-"

    @pytest.mark.asyncio
    async def test_expand_path_version_maxdepth(self):
        # A maxdepth below 1 is rejected, also for a version, which fsspec's
        # expansion does not see.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)

        with pytest.raises(ValueError):  # noqa: PT011
            await fs._expand_path("s3://bucket/b?versionId=v1", maxdepth=0)

    @pytest.mark.parametrize(
        ("destination", "expected"),
        [
            # GH-979: a version is downloaded to a local path named after its
            # key.
            ("directory", "b"),
            # A Path destination is paired too: the version is downloaded to
            # the file, not into a directory of that name.
            ("path", "out.bin"),
        ],
        ids=["directory", "path"],
    )
    @pytest.mark.asyncio
    async def test_get_version(self, tmp_path, destination, expected):
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs.isdir = mock.MagicMock(return_value=False)
        fs._get_file = mock.AsyncMock()

        lpath = f"{tmp_path}/" if destination == "directory" else tmp_path / "out.bin"
        await fs._get("s3://bucket/b?versionId=v1", lpath)
        assert fs._get_file.await_args.args[:2] == (
            "bucket/b?versionId=v1",
            f"{tmp_path.as_posix()}/{expected}",
        )

    @pytest.mark.asyncio
    async def test_get_version_argument_of_a_prefix(self, tmp_path):
        # GH-1467: as with S3FileSystem.get(), a source whose version a
        # version_id argument requests is downloaded when its name is a
        # prefix. It was left out as a directory.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        # The latest name is a directory.
        fs._sync_fs.isdir = mock.MagicMock(return_value=True)
        fs._get_file = mock.AsyncMock()

        await fs._get("s3://bucket/key", str(tmp_path / "key"), version_id="v1")
        fs._get_file.assert_awaited_once()
        assert str(fs._get_file.await_args.args[0]) == "bucket/key"
        assert fs._get_file.await_args.kwargs["version_id"] == "v1"

    @pytest.mark.asyncio
    async def test_mv(self):
        # GH-1008: the files are copied in parallel, the directories are
        # skipped, and only the copied sources are deleted. GH-1427: each
        # copy gets max_workers // 3 parallel requests, the directory
        # included, as in S3FileSystem.mv().
        fs = AioS3FileSystem(client=mock_client(), max_workers=6, skip_instance_cache=True)
        started = asyncio.Event()
        copies = []

        async def copy_file(path1, path2, match_source, **kwargs):
            if path1 == "bucket/d":
                return None
            copies.append((path1, path2, kwargs))
            if len(copies) == 2:
                started.set()
            # Both copies start before either finishes.
            await asyncio.wait_for(started.wait(), 1)
            return S3Path.of(path1), None

        fs._copy_file = copy_file
        fs.core.call = mock.MagicMock(return_value={})

        await fs._mv(
            ["s3://bucket/a", "s3://bucket/d", "s3://bucket/c"],
            ["s3://bucket/x/a", "s3://bucket/x/d", "s3://bucket/x/c"],
            RequestPayer="requester",
        )
        assert sorted(copies) == [
            ("bucket/a", "bucket/x/a", {"RequestPayer": "requester", "max_workers": 2}),
            ("bucket/c", "bucket/x/c", {"RequestPayer": "requester", "max_workers": 2}),
        ]
        fs.core.call.assert_called_once_with(
            fs.core.client.delete_objects,
            Bucket="bucket",
            Delete={"Objects": [{"Key": "a"}, {"Key": "c"}], "Quiet": True},
        )

    @pytest.mark.asyncio
    async def test_mv_keeps_a_replaced_source(self):
        # GH-1521: as in S3FileSystem.mv(), the source is deleted only if it
        # still has the ETag of its copy. A replacement used to be deleted.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, requests = serve_s3_objects(fs._sync_fs, {"src": '"old"'}, "replace")
        with pytest.raises(OSError, match="bucket/src \\(PreconditionFailed"):
            await fs._mv("s3://bucket/src", "s3://bucket/dst")
        assert objects == {"src": '"new"', "dst": '"copied"'}
        deletes = [r["Delete"]["Objects"] for name, r in requests if name == "delete_objects"]
        assert deletes == [[{"Key": "src", "ETag": '"old"'}]]

    @pytest.mark.asyncio
    async def test_mv_batch_size(self):
        # GH-1427: _mv() runs batch_size copies at a time, as
        # S3FileSystem.mv() does. It used to run all of them at once and send
        # batch_size to CopyObject.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs._sync_fs, {"src/0", "src/1", "src/2"})
        # Waits briefly for a second overlapping copy, which only a batch of
        # more than one copy runs.
        overlap, state = overlapping_calls(1, timeout=0.5)
        copy_object = fs._sync_fs.core.copy_object

        def overlapping_copy_object(*args, **kwargs):
            overlap()
            return copy_object(*args, **kwargs)

        fs._sync_fs.core.copy_object = overlapping_copy_object
        await fs._mv(
            [f"s3://bucket/src/{i}" for i in range(3)],
            [f"s3://bucket/dst/{i}" for i in range(3)],
            batch_size=1,
        )
        assert state["peak"] == 1
        assert store == {"dst/0", "dst/1", "dst/2"}
        assert all("batch_size" not in r for name, r in requests if name == "copy_object")

    @pytest.mark.asyncio
    async def test_mv_copy_failure(self):
        # GH-1456: a failed copy cancels the running copies and is raised once
        # they have ended, as in S3FileSystem.mv(); nothing is deleted. The
        # other copies used to run to their end.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        started = asyncio.Event()
        cancelled = []

        async def copy_file(path1, path2, match_source, **kwargs):
            if path1 == "bucket/a":
                await started.wait()
                raise OSError("copy failed")
            started.set()
            try:
                await asyncio.sleep(EVENT_TIMEOUT)
            except asyncio.CancelledError:
                cancelled.append(path1)
                raise
            return True

        fs._copy_file = copy_file
        fs.core.call = mock.MagicMock()

        with pytest.raises(OSError, match="copy failed"):
            await await_bounded(
                fs._mv(["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/x/a", "s3://bucket/x/b"])
            )
        assert cancelled == ["bucket/b"]
        fs.core.call.assert_not_called()

    @pytest.mark.asyncio
    async def test_mv_copy_failure_in_batches(self):
        # GH-1456: with batch_size, a failed copy starts no further copy, as
        # in S3FileSystem.mv(), and nothing is deleted. The later copies used
        # to run.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        started = []

        async def copy_file(path1, path2, match_source, **kwargs):
            started.append(path1)
            if path1 == "bucket/a":
                raise OSError("copy failed")
            return True

        fs._copy_file = copy_file
        fs.core.call = mock.MagicMock()

        with pytest.raises(OSError, match="copy failed"):
            await fs._mv(
                ["s3://bucket/a", "s3://bucket/b", "s3://bucket/c"],
                ["s3://bucket/x/a", "s3://bucket/x/b", "s3://bucket/x/c"],
                batch_size=1,
            )
        assert started == ["bucket/a"]
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("size", [10, 5 * 2**30 + 1])
    @pytest.mark.asyncio
    async def test_cp_file_multipart_parameters(self, size):
        # GH-967: block_size and max_workers control a multipart copy and are
        # not sent to S3, whatever the size of the object.
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs._sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": size},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="src",
            )
        )
        sync_fs = fs._sync_fs
        sync_fs.core.copy_object = mock.MagicMock()
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        overlap, state = overlapping_calls(1)

        def upload_part_copy(**kw):
            overlap()
            return SimpleNamespace(etag='"e"', part_number=kw["part_number"])

        sync_fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        # The HeadObject of the source.
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": size})
        directives = {
            "MetadataDirective": "REPLACE",
            "TaggingDirective": "REPLACE",
            "AnnotationDirective": "EXCLUDE",
        }

        await await_bounded(
            fs._cp_file(
                "s3://bucket/src",
                "s3://bucket/dst",
                block_size=S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE // 2,
                max_workers=1,
                RequestPayer="requester",
                ContentType="text/csv",
                # Copy without reading the metadata, tags and annotations of the
                # source (GH-973).
                **directives,
            )
        )

        if size <= S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE:
            sync_fs.core.copy_object.assert_called_once_with(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                RequestPayer="requester",
                ContentType="text/csv",
                **directives,
            )
        else:
            sync_fs.core.create_multipart_upload.assert_called_once_with(
                S3Path("bucket", "dst"), RequestPayer="requester", ContentType="text/csv"
            )
            # The part copies receive the parameters that they accept, and
            # max_workers limits how many run at once.
            # Two parts, the second with the 1-byte tail.
            assert sync_fs.core.upload_part_copy.call_count == 2
            assert all(
                c.kwargs["RequestPayer"] == "requester" and "ContentType" not in c.kwargs
                for c in sync_fs.core.upload_part_copy.call_args_list
            )
            assert state["peak"] == 1
            assert (
                sync_fs.core.complete_multipart_upload.call_args.kwargs["RequestPayer"]
                == "requester"
            )

    def test_client(self):
        # GH-1363: the requests go through the given client with the given retry
        # policy, whose two attempts fail with SlowDown.
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
        )
        retry_config = RetryConfig(exceptions=["SlowDown"], attempt=2, multiplier=0)
        fs = AioS3FileSystem(client=client, retry_config=retry_config, skip_instance_cache=True)
        with Stubber(client) as stubber:
            for _ in range(2):
                stubber.add_client_error(
                    "head_object", service_error_code="SlowDown", http_status_code=503
                )
            with pytest.raises(OSError, match="Errno 16"):
                fs.info("bucket/key")
            stubber.assert_no_pending_responses()

    def test_s3_filesystem(self):
        connection = mock.MagicMock()
        connection.s3_client = mock_client()
        fs = s3_filesystem(connection, AioS3FileSystem, skip_instance_cache=True)
        assert type(fs) is AioS3FileSystem
        assert fs.core.client is connection.s3_client
        assert fs.core.retry_config is connection.retry_config

    def test_connection_rejected(self):
        # GH-1386: the error names the async filesystem, and the client of the
        # connection is not used.
        connection = mock.MagicMock()
        s3_client = mock.PropertyMock(return_value=mock_client())
        type(connection).s3_client = s3_client
        with pytest.raises(
            TypeError, match=r"pyathena\.fs\.s3_filesystem\(connection, AioS3FileSystem\)"
        ):
            AioS3FileSystem(connection=connection, skip_instance_cache=True)
        s3_client.assert_not_called()

    def test_client_building_args_rejected(self):
        with pytest.raises(TypeError, match="profile cannot be combined"):
            AioS3FileSystem(client=mock_client(), profile="dummy", skip_instance_cache=True)

    def test_positional_args_rejected(self):
        # GH-1386: every argument is a keyword argument.
        with pytest.raises(TypeError, match="positional argument"):
            AioS3FileSystem(mock.MagicMock(), client=mock_client(), skip_instance_cache=True)

    @pytest.mark.parametrize(("creation", "deletion"), [(True, False), (False, True)])
    def test_attributes_of_the_internal_filesystem(self, creation, deletion):
        # GH-1457: the s3fs attributes of S3FileSystem are those of the
        # internal filesystem, which reads them, and cannot be assigned.
        s3_additional_kwargs = {"ContentType": "text/csv"}
        fs = AioS3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            default_block_size=8 * 2**20,
            default_cache_type="none",
            max_workers=3,
            s3_additional_kwargs=s3_additional_kwargs,
            allow_bucket_creation=creation,
            allow_bucket_deletion=deletion,
            version_aware=True,
            requester_pays=True,
            skip_instance_cache=True,
        )
        assert fs.default_block_size == 8 * 2**20
        assert fs.default_cache_type == "none"
        assert fs.max_workers == 3
        assert fs.s3_additional_kwargs is fs._sync_fs.s3_additional_kwargs
        assert fs.s3_additional_kwargs == {"ContentType": "text/csv"}
        assert fs.allow_bucket_creation is creation
        assert fs.allow_bucket_deletion is deletion
        assert fs.version_aware is True
        assert fs.request_kwargs["RequestPayer"] == "requester"
        assert fs.request_kwargs == fs._sync_fs.request_kwargs
        # A copy, which does not change the parameters of the requests.
        fs.request_kwargs.clear()
        assert fs.request_kwargs["RequestPayer"] == "requester"
        for name in (
            "default_block_size",
            "default_cache_type",
            "max_workers",
            "s3_additional_kwargs",
            "allow_bucket_creation",
            "allow_bucket_deletion",
            "version_aware",
            "request_kwargs",
        ):
            with pytest.raises(AttributeError):
                setattr(fs, name, getattr(fs, name))
        fs.close()

    def test_pickle(self):
        # GH-1339: a filesystem with a given client raises TypeError, which names
        # the s3fs-style arguments; one built from them pickles.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        with pytest.raises(TypeError, match=r"AioS3FileSystem.*cannot be pickled.*profile="):
            pickle.dumps(fs)
        fs = AioS3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        unpickled = pickle.loads(pickle.dumps(fs))
        assert unpickled.core.client.meta.region_name == "us-east-1"

    @pytest.mark.asyncio
    async def test_assigned_dircache_caches_the_lookups(self):
        # GH-1384: the dircache assigned to the filesystem holds the lookups
        # of both filesystems. It did not reach the internal S3FileSystem.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs.core.call = mock.MagicMock(return_value={"ContentLength": 2})
        dircache = DirCache()
        fs.dircache = dircache

        await fs._info("s3://bucket/key")
        assert fs.dircache is dircache
        assert dircache
        # Replacing the dircache of the internal filesystem replaces it too.
        other = DirCache()
        sync_fs.dircache = other
        assert fs.dircache is other

    def test_internal_file_system_not_cached(self):
        # GH-978: the internal S3FileSystem was kept in the fsspec instance
        # cache, so skip_instance_cache=True instances shared it.
        client = mock_client()
        fs1 = AioS3FileSystem(client=client, skip_instance_cache=True)
        fs2 = AioS3FileSystem(client=client, skip_instance_cache=True)
        assert fs1._sync_fs is not fs2._sync_fs
        assert fs1.dircache is not fs2.dircache

        fs3 = AioS3FileSystem(client=client)
        assert AioS3FileSystem(client=client) is fs3
        for fs in (fs1, fs2, fs3):
            assert fs._sync_fs not in S3FileSystem._cache.values()

    @pytest.fixture(scope="class")
    def fs(self, aws_test_schema):
        fs = s3_filesystem(connect(), AioS3FileSystem)
        yield fs
        fs.close()

    @pytest.mark.parametrize(
        "size",
        [
            10 * 2**20,  # > block size (5 MiB): multipart path via the async executor
        ],
    )
    def test_write_transaction(self, fs, size):
        # GH-719 regression for the async filesystem: the deferred commit of a
        # multipart write whose parts the async executor uploads. The
        # single-request path is S3File's, as in the sync test.
        data = b"a" * size
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_async_write_transaction/{uuid.uuid4()}"
        )
        with fs.transaction, fs.open(path, "wb") as f:
            f.write(data)
        with fs.open(path, "rb") as f:
            actual = f.read()
            assert len(actual) == len(data)
            assert actual == data

    @pytest.mark.parametrize(
        "size",
        [
            2**10,  # < block size: PutObject
            10 * 2**20,  # > block size (5 MiB): two parts of a multipart upload
        ],
    )
    @pytest.mark.asyncio
    async def test_open_async_write_read(self, fs, size):
        data = os.urandom(size)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_async_open_async/{uuid.uuid4()}"
        )
        async with await fs.open_async(path, "wb", block_size=5 * 2**20) as f:
            assert isinstance(f, AioS3StreamedFile)
            await f.write(data)
        async with await fs.open_async(path, "rb", block_size=5 * 2**20) as f:
            assert await f.read() == data
            f.seek(size // 2)
            assert await f.read(10) == data[size // 2 : size // 2 + 10]

    @pytest.mark.asyncio
    async def test_open_async_append_exclusive(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_async_open_async_append/{uuid.uuid4()}"
        )
        async with await fs.open_async(path, "xb") as f:
            await f.write(b"hello")
        with pytest.raises(FileExistsError):
            await fs.open_async(path, "xb")
        async with await fs.open_async(path, "ab") as f:
            await f.write(b" world")
        async with await fs.open_async(path, "rb") as f:
            assert await f.read() == b"hello world"

    @pytest.mark.skipif(
        os.getenv("AWS_ATHENA_S3_VERSIONING_TESTS") != "1",
        reason="Set AWS_ATHENA_S3_VERSIONING_TESTS=1 to create versioning test buckets.",
    )
    @pytest.mark.parametrize(
        "status",
        [
            pytest.param(None, id="async-None"),
            pytest.param("Enabled", id="async-Enabled"),
            pytest.param("Suspended", id="async-Suspended"),
        ],
    )
    @pytest.mark.asyncio
    async def test_move_null_version_onto_key(self, fs, versioning_buckets, status):
        client, buckets = versioning_buckets
        bucket = buckets[status]
        key = "async"
        path = f"s3://{bucket}/{key}"
        before = [
            v
            for v in client.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]
            if v["Key"] == key
        ]
        assert any(v["VersionId"] == "null" for v in before)
        if status:
            assert not next(v for v in before if v["VersionId"] == "null")["IsLatest"]

        await fs._mv(f"{path}?versionId=null", path)

        with client.get_object(Bucket=bucket, Key=key)["Body"] as body:
            assert body.read() == (b"original" if status != "Suspended" else b"current")
        after = [
            v
            for v in client.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]
            if v["Key"] == key
        ]
        if status == "Enabled":
            assert not any(v["VersionId"] == "null" for v in after)
            assert len(after) == len(before)
            latest = next(v for v in after if v["IsLatest"])
            assert latest["VersionId"] not in {v["VersionId"] for v in before}
        else:
            assert after == before

    @pytest.mark.asyncio
    async def test_move_recursive(self, fs):
        # GH-974: the directory entries used to make mv() fail, after copying
        # the files.
        base = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_async_move_recursive/{uuid.uuid4()}"
        )
        await fs._pipe_file(f"{base}/src/a", b"a")
        await fs._pipe_file(f"{base}/src/sub/b", b"b")
        fs.mv(f"{base}/src", f"{base}/dst", recursive=True)
        assert await fs._cat_file(f"{base}/dst/a") == b"a"
        assert await fs._cat_file(f"{base}/dst/sub/b") == b"b"
        assert not await fs._exists(f"{base}/src/a")
        assert not await fs._exists(f"{base}/src/sub/b")


class TestAioS3File:
    @pytest.mark.parametrize("max_workers", [2, None])
    def test_open_max_workers(self, max_workers):
        # GH-1158: None takes the default of the filesystem. It used to raise
        # TypeError when the executor of the file was created.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        with fs.open("s3://bucket/key", "wb", max_workers=max_workers) as f:
            assert isinstance(f, AioS3File)
            assert f.max_workers == (max_workers or fs._sync_fs.max_workers)

    @pytest.mark.parametrize("asynchronous", [False, True])
    @pytest.mark.asyncio
    async def test_open_parallel_requests(self, asynchronous):
        # GH-954: max_workers bounds the parallel part uploads and range
        # reads. GH-977: a filesystem created with asynchronous=True has no
        # event loop of its own and used to fail to run them.
        fs = AioS3FileSystem(
            client=mock_client(), asynchronous=asynchronous, skip_instance_cache=True
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        size = block_size * 4
        condition = threading.Condition()
        state = {"active": 0, "peak": 0}

        def track(result):
            def call(*args, **kwargs):
                with condition:
                    state["active"] += 1
                    state["peak"] = max(state["peak"], state["active"])
                    condition.notify_all()
                    # Hold the call until another one overlaps it, then
                    # briefly for a third one, which only an executor
                    # without the limit runs.
                    condition.wait_for(lambda: state["active"] >= 2, timeout=5)
                    condition.wait_for(lambda: state["active"] >= 3, timeout=0.2)
                with condition:
                    state["active"] -= 1
                return result(*args, **kwargs)

            return mock.MagicMock(side_effect=call)

        sync_fs = fs._sync_fs
        sync_fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        sync_fs.core.upload_part = track(
            lambda **kw: S3MultipartUploadPart(kw["part_number"], {"ETag": '"e"'})
        )
        sync_fs.core.complete_multipart_upload = mock.MagicMock()
        sync_fs.core.get_object = track(lambda path, range_, **kw: b"a" * (range_[1] - range_[0]))
        sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"Key": "key"},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        sync_fs._info_entry.return_value.size = size

        def write():
            with fs.open("s3://bucket/key", "wb", block_size=block_size, max_workers=2) as f:
                f.write(b"a" * size)

        await asyncio.to_thread(write)
        assert sync_fs.core.upload_part.call_count == 4
        assert state["peak"] == 2

        def read():
            with fs.open(
                "s3://bucket/key", "rb", block_size=block_size, cache_type="none", max_workers=2
            ) as f:
                return f.read()

        state["peak"] = 0
        assert await asyncio.to_thread(read) == b"a" * size
        assert sync_fs.core.get_object.call_count == 4
        assert state["peak"] == 2

    def test_reopen_keeps_class_and_max_workers(self):
        # GH-1517: fsspec reopened the file with the open() of its filesystem,
        # the internal S3FileSystem, as an S3File with the max_workers of the
        # filesystem.
        data = b"0123456789"
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        sync_fs = fs._sync_fs
        sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": len(data), "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        sync_fs.core.operation_params = mock.MagicMock(
            side_effect=lambda method, params: dict(params)
        )
        sync_fs.core.get_object = mock.MagicMock(
            side_effect=lambda path, range_, **kwargs: data[range_[0] : range_[1]]
        )
        with fs.open("s3://bucket/key", "rb", block_size=4, max_workers=2, cache_type="none") as f:
            f.read(3)
            reopen, args = f.__reduce__()
        with reopen(*args) as g:
            assert type(g) is AioS3File
            assert g.max_workers == 2
            assert g.read() == b"3456789"

    def test_open_invalid_max_workers(self):
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        with pytest.raises(ValueError, match="max_workers must be greater than 0"):
            fs.open("s3://bucket/key", "wb", max_workers=0)

    def test_open_lookup_parameters(self):
        # GH-1004: the lookup of the file sends its lookup parameters, and
        # looks up the version that is opened.
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        fs._sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": 4},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}

        with fs.open(
            "s3://bucket/key", "rb", version_id="v1", ContentType="text/plain", **sse_c
        ) as f:
            assert isinstance(f, AioS3File)
            assert f.version_id == "v1"
            assert f.size == 4
        fs._sync_fs._info_entry.assert_called_once_with(
            S3Path("bucket", "key", "v1"), version_id="v1", **sse_c
        )


class TestAioS3StreamedFile:
    @pytest.fixture
    def fs(self):
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        core = fs._sync_fs.core
        core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: S3MultipartUploadPart(kw["part_number"], {"ETag": '"e"'})
        )
        core.complete_multipart_upload = mock.MagicMock()
        core.abort_multipart_upload = mock.MagicMock()
        core.put_object = mock.MagicMock()
        # The mocked client has no operation model to select the parameters.
        core.operation_params = mock.MagicMock(side_effect=lambda method, params: dict(params))
        # The requests of a file are sent through a copy of the core with the
        # file's parameters as its request_kwargs (GH-1436), which reach the
        # mocks above and are recorded with those request_kwargs.
        fs.core_requests = record_core_requests(core)
        return fs

    @staticmethod
    def _serve(fs, data):
        # Serve data as the object at s3://bucket/key, and record the ranges
        # that are read.
        ranges = []

        def get_object(path, range_, **kwargs):
            ranges.append(range_)
            return data[range_[0] : range_[1]]

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        fs._sync_fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": len(data), "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        return ranges

    @forking
    @pytest.mark.parametrize("block_size", [0, -1])
    def test_read_non_positive_block_size(self, fs, block_size):
        # GH-1517: with more than one worker, a block size that is not
        # positive hung the read, blocking the event loop.
        ranges = self._serve(fs, b"0123456789")

        async def read():
            async with await fs.open_async(
                "s3://bucket/key", "rb", block_size=block_size, max_workers=3
            ) as f:
                assert await f.read(3) == b"012"
                assert await f.read() == b"3456789"
            assert ranges == [(0, 3), (3, 10)]
            return True

        # As in TestS3FileSystem.test_open_read_non_positive_block_size.
        assert run_in_forked_child(lambda: asyncio.run(read()), timeout=5) == 0

    @pytest.mark.asyncio
    async def test_read_in_stopped_scope(self, fs, monkeypatch):
        # GH-1517: once the enclosing stop scope is stopped, such as that of a
        # batch operation after another object failed, a range read that has
        # not started sends no request, as with S3File; every range was sent.
        ranges = self._serve(fs, b"0123456789ab")
        stop = threading.Event()
        map_async = S3Executor.map_async

        async def map_stopped(executor, fn, items, **kwargs):
            def call(item):
                # After the executor has checked the scope for this call.
                stop.set()
                return fn(item)

            return await map_async(executor, call, items, **kwargs)

        monkeypatch.setattr(S3Executor, "map_async", map_stopped)
        f = await fs.open_async("s3://bucket/key", "rb", block_size=4, max_workers=2)
        try:
            with stop_retries_on(stop), pytest.raises(CancelledError):
                await await_bounded(f.read())
        finally:
            await await_bounded(f.close())
        assert stop.is_set()
        assert ranges == []

    @pytest.mark.asyncio
    async def test_reopen_keeps_class_and_max_workers(self, fs):
        # GH-1517: fsspec reopened the file with the open() of its filesystem
        # as an AioS3File with the max_workers of the filesystem.
        self._serve(fs, b"0123456789")
        f = await fs.open_async("s3://bucket/key", "rb", block_size=4, max_workers=2)
        await f.read(3)
        reopen, args = f.__reduce__()
        await f.close()
        g = await asyncio.to_thread(reopen, *args)
        async with g:
            assert type(g) is AioS3StreamedFile
            assert g.fs is fs
            assert g.max_workers == 2
            assert await g.read() == b"3456789"

    @pytest.mark.parametrize("mode", ["rb", "wb"])
    @pytest.mark.asyncio
    async def test_open_async_ignores_cache_options(self, fs, mode):
        # GH-1517: the file has no cache, so cache_type and cache_options are
        # not used, as with s3fs; cache_type failed a read after the lookup,
        # and both became request parameters of a write.
        self._serve(fs, b"0123456789")
        async with await fs.open_async(
            "s3://bucket/key", mode, cache_type="bytes", cache_options={"blocksize": 1}
        ) as f:
            assert not {"cache_type", "cache_options"} & set(f.s3_additional_kwargs)
            if mode == "rb":
                assert await f.read() == b"0123456789"

    @pytest.mark.parametrize(
        "method", ["readinto", "readinto1", "readuntil", "readline", "readlines", "__next__"]
    )
    @pytest.mark.asyncio
    async def test_line_and_buffer_reads_unsupported(self, fs, method):
        # GH-1517: the line and buffer reads of fsspec call read(), a
        # coroutine here, and failed with a TypeError, leaving the coroutine
        # unawaited.
        self._serve(fs, b"0123456789")
        # With the size arguments of io, which fsspec's readline() lacks.
        args = {"readinto": (bytearray(4),), "readinto1": (bytearray(4),)}.get(
            method, (5,) if method in ("readline", "readlines") else ()
        )
        async with await fs.open_async("s3://bucket/key", "rb") as f:
            with mock.patch.object(f, "read") as read:
                with pytest.raises(io.UnsupportedOperation):
                    getattr(f, method)(*args)
                read.assert_not_called()
        fs.core.get_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_writelines_unsupported(self, fs):
        # GH-1517: io's writelines() called write(), a coroutine here, without
        # awaiting it, so that the lines were dropped silently and the close
        # committed an empty object.
        async with await fs.open_async("s3://bucket/key", "wb") as f:
            with mock.patch.object(f, "write") as write:
                with pytest.raises(io.UnsupportedOperation):
                    f.writelines([b"abc"])
                write.assert_not_called()
            await f.write(b"def")
        fs.core.put_object.assert_called_once_with(S3Path("bucket", "key"), b"def")

    @pytest.mark.asyncio
    async def test_concurrent_close_waits_for_the_first(self, fs):
        # GH-1517: a close while another task closes the file waits for that
        # close; it returned while a read that the first close waits for ran.
        started, release = threading.Event(), threading.Event()
        finished = []

        def get_object(path, range_, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            finished.append(range_)
            return bytes(range_[1] - range_[0])

        self._serve(fs, b"0123456789")
        fs.core.get_object.side_effect = get_object
        f = await fs.open_async("s3://bucket/key", "rb")
        read = asyncio.ensure_future(f.read())
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            first = asyncio.ensure_future(f.close())
            second = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            assert not second.done()
            # A cancellation of the waiting close does not stop it waiting.
            second.cancel()
            await asyncio.sleep(0.1)
            assert not second.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(second)
            assert first.done()
            await await_bounded(first)
            assert finished == [(0, 10)]
            await read
        finally:
            release.set()

    @pytest.mark.asyncio
    async def test_close_waits_for_the_abort_of_a_failed_write(self, fs):
        # GH-1517: a write that finds a failed part closes the file without
        # committing it; a close in another task meanwhile waits for that
        # abort instead of returning while it runs.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborting, release = threading.Event(), threading.Event()
        aborted = []

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            release.wait(EVENT_TIMEOUT)
            aborted.append(True)

        fs.core.upload_part = mock.MagicMock(side_effect=PermissionError("Access Denied"))
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        # Resolves once the part has failed, with max_workers=1.
        await asyncio.wrap_future(f._session.ready())
        write = asyncio.ensure_future(f.write(b"a"))
        try:
            assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            assert not close.done()
            release.set()
            await await_bounded(close)
            assert aborted == [True]
            with pytest.raises(PermissionError, match="Access Denied"):
                await write
        finally:
            release.set()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_exit_with_exception_aborts_while_another_task_closes(self, fs):
        # GH-1517: leaving an async with block with an exception while another
        # task closes the file, before the commit is reserved, aborts the
        # upload, as without the other close.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        await f.write(b"a")
        assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
        # Waits for part 1 before it submits the last byte.
        close = asyncio.ensure_future(f.close())

        async def fail():
            async with f:
                raise ValueError("failed")

        try:
            await asyncio.sleep(0.1)
            exit_ = asyncio.ensure_future(fail())
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(ValueError, match="failed"):
                await await_bounded(exit_)
            # The close fails to submit the last byte of the aborted upload.
            with pytest.raises(S3WriteStateError):
                await await_bounded(close)
        finally:
            release.set()
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_concurrent_exits_with_exception_wait_and_abort_once(self, fs):
        # GH-1546: an exit with an exception while another one aborts the
        # upload waits for that abort, and sends no other abort, also when that
        # one fails. It returned at once, while the abort still ran.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborting, release = threading.Event(), threading.Event()
        released = []

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            released.append(release.wait(EVENT_TIMEOUT))
            raise PermissionError("Access Denied")

        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def fail(message):
            async with f:
                raise ValueError(message)

        first = asyncio.ensure_future(fail("first"))
        second = None
        try:
            assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
            second = asyncio.ensure_future(fail("second"))
            await asyncio.sleep(0.1)
            assert not second.done()
            release.set()
            with pytest.raises(ValueError, match="first"):
                await await_bounded(first)
            with pytest.raises(ValueError, match="second"):
                await await_bounded(second)
        finally:
            release.set()
        # Released by the test, not by the timeout of a blocked event loop.
        assert released == [True]
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.parametrize("outcome", ["cancelled", "released"])
    @pytest.mark.asyncio
    async def test_close_waits_for_direct_final_flush(self, fs, outcome):
        # GH-1546: a close while another task's flush(force=True) waits to
        # submit the last part waits for that flush, which then closes the
        # file. The close skipped the flush and closed the file: a cancelled
        # flush left the multipart upload neither completed nor aborted, and
        # a released one failed to submit the part.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            if kwargs["part_number"] == 1:
                started.set()
                release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        await f.write(b"a")
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)

            async def flush_and_check():
                await f.flush(force=True)
                # Closed by the flush, before the waiting close resumes.
                return f.closed

            # Waits for part 1 before it submits the last byte.
            flush = asyncio.ensure_future(flush_and_check())
            await asyncio.sleep(0.1)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            if outcome == "cancelled":
                flush.cancel()
                await asyncio.sleep(0.1)
            assert not close.done()
            release.set()
            if outcome == "cancelled":
                with pytest.raises(asyncio.CancelledError):
                    await await_bounded(flush)
            else:
                assert await await_bounded(flush)
            await await_bounded(close)
        finally:
            release.set()
        assert f.closed
        if outcome == "cancelled":
            fs.core.abort_multipart_upload.assert_called_once()
            fs.core.complete_multipart_upload.assert_not_called()
        else:
            fs.core.complete_multipart_upload.assert_called_once()
            fs.core.abort_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_close_raises_error_of_direct_final_flush(self, fs):
        # GH-1546: a close while another task's flush(force=True) commits
        # raises the error of that commit; it returned as if the data had
        # been committed.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        committing, release = threading.Event(), threading.Event()

        def complete_multipart_upload(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)
        flush = asyncio.ensure_future(f.flush(force=True))
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            release.set()
            results = await await_bounded(asyncio.gather(flush, close, return_exceptions=True))
        finally:
            release.set()
        assert results[0] is results[1]
        assert isinstance(results[0], PermissionError)
        assert f.closed

    @pytest.mark.parametrize("owner", ["close", "flush"])
    @pytest.mark.asyncio
    async def test_close_raises_failed_commit_of_cancelled_owner(self, fs, owner):
        # GH-1692: a close while another task's close or flush(force=True)
        # commits raises the error of that commit, also when that task is
        # cancelled while the commit runs. It returned as if the data had been
        # committed.
        committing, release = threading.Event(), threading.Event()

        def put_object(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.put_object = mock.MagicMock(side_effect=put_object)
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")
        first = asyncio.ensure_future(f.close() if owner == "close" else f.flush(force=True))
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            first.cancel()
            await asyncio.sleep(0.1)
            assert not close.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(first)
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(close)
        finally:
            release.set()
        assert f.closed
        fs.core.put_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_raises_failed_part_of_owner_cancelled_during_abort(self, fs):
        # GH-1692: a close while another task's close aborts the upload after
        # a part failed raises that failure, also when that task is cancelled
        # during the abort. It returned as if the data had been committed.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborting, release = threading.Event(), threading.Event()

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            release.wait(EVENT_TIMEOUT)

        fs.core.upload_part = mock.MagicMock(side_effect=PermissionError("Access Denied"))
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        # Resolves once the part has failed, with max_workers=1.
        await await_bounded(asyncio.wrap_future(f._session.ready()))
        first = asyncio.ensure_future(f.close())
        try:
            assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            first.cancel()
            await asyncio.sleep(0.1)
            assert not close.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(first)
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(close)
        finally:
            release.set()
        assert f.closed
        fs.core.abort_multipart_upload.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_close_raises_failed_part_of_owner_cancelled_before_raising_it(self, fs):
        # GH-1692: a close while another task's close waits to submit a part
        # raises the failure of an earlier part, also when that task is
        # cancelled after the part failed and before a step raised the
        # failure. It returned as if the data had been committed.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        await f.write(b"a")
        # Waits for part 1 before it submits the last byte.
        first = asyncio.ensure_future(f.close())
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            release.set()
            # Blocks the event loop, so that the first close cannot resume and
            # raise the failure before it is cancelled.
            deadline = time.monotonic() + EVENT_TIMEOUT
            while f._session.state is not S3WriteState.FAILED:
                assert time.monotonic() < deadline
                time.sleep(0.01)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(first)
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(close)
        finally:
            release.set()
        assert f.closed
        fs.core.abort_multipart_upload.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_cancelled_final_flush_leaves_part_failure_to_its_commit(self, fs):
        # GH-1692: a final flush cancelled while its commit waits to run, with
        # no close waiting for it, leaves the failure of a part to the commit,
        # which raises it and evicts the missing bucket. The cancelled flush
        # took the failure, so that the commit raised S3WriteStateError, which
        # evicted nothing. GH-1702: the next close raises it.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        uploading, release_part = threading.Event(), threading.Event()
        committing, release_commit = threading.Event(), threading.Event()
        # Released by the test, not by the timeout of a stalled event loop.
        released = []

        def upload_part(**kwargs):
            uploading.set()
            released.append(release_part.wait(EVENT_TIMEOUT))
            raise s3_client_error("NoSuchBucket", 404, bucket_name="bucket")

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        self._cache_file(fs, "other")
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        complete_upload = f._complete_upload

        def held_complete_upload(buffer):
            committing.set()
            released.append(release_commit.wait(EVENT_TIMEOUT))
            complete_upload(buffer)

        f._complete_upload = held_complete_upload
        await f.write(b"a" * block_size)
        assert await asyncio.to_thread(uploading.wait, EVENT_TIMEOUT)
        flush = asyncio.ensure_future(f.flush(force=True))
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            release_part.set()
            await wait_until(lambda: f._session._failure_summary is not None)
            flush.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(flush)
            release_commit.set()
            with pytest.raises(FileNotFoundError):
                await await_bounded(f.close())
        finally:
            release_part.set()
            release_commit.set()
        assert released == [True, True]
        assert fs._sync_fs._listing_cache.get_lookup(S3Path("bucket", "other"), {}) is None

    @pytest.mark.parametrize("commit_end", ["during the close", "before the close"])
    @pytest.mark.asyncio
    async def test_close_raises_failed_commit_of_cancelled_final_flush(self, fs, commit_end):
        # GH-1702: the first close after a flush(force=True) that was
        # cancelled while its commit ran, with no close waiting for it, raises
        # the failure of the commit, whether the commit ends before or during
        # the close; a close after it returns. The close returned as if the
        # data had been committed.
        committing, release = threading.Event(), threading.Event()
        # Released by the test, not by the timeout of a stalled event loop.
        released = []

        def put_object(*args, **kwargs):
            committing.set()
            released.append(release.wait(EVENT_TIMEOUT))
            raise PermissionError("Access Denied")

        fs.core.put_object = mock.MagicMock(side_effect=put_object)
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")
        flush = asyncio.ensure_future(f.flush(force=True))
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            flush.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(flush)
            if commit_end == "before the close":
                release.set()
                await wait_until(lambda: f._commit_future.done())
                close = asyncio.ensure_future(f.close())
            else:
                close = asyncio.ensure_future(f.close())
                # The close has closed the file and waits for the commit.
                await wait_until(lambda: f.closed)
                assert not close.done()
                release.set()
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(close)
        finally:
            release.set()
        assert released == [True]
        await await_bounded(f.close())
        fs.core.put_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_after_failed_final_flush_returns(self, fs):
        # GH-1702: a close after a flush(force=True) that raised the failure
        # of its commit returns, as the failure has been raised once.
        fs.core.put_object = mock.MagicMock(side_effect=PermissionError("Access Denied"))
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")
        with pytest.raises(PermissionError, match="Access Denied"):
            await await_bounded(f.flush(force=True))
        await await_bounded(f.close())
        assert f.closed
        fs.core.put_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_after_timed_out_final_flush_raises_failed_commit(self, fs):
        # GH-1702: a close in the task whose flush(force=True) a timeout
        # stopped while the commit ran raises the failure of the commit, as
        # the timeout has ended the cancellation of the task.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        committing, release = threading.Event(), threading.Event()

        def complete_multipart_upload(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def expire(timeout):
            # Expires the timeout once the commit runs.
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            timeout.reschedule(asyncio.get_running_loop().time())

        async def flush_with_timeout():
            async with asyncio.timeout(None) as timeout:
                expiry = asyncio.ensure_future(expire(timeout))
                try:
                    await f.flush(force=True)
                finally:
                    await expiry

        async def flush_then_close():
            # The flush and the close run in this one task.
            with pytest.raises(TimeoutError):
                await flush_with_timeout()
            release.set()
            with pytest.raises(PermissionError, match="Access Denied"):
                await f.close()

        try:
            await await_bounded(flush_then_close())
        finally:
            release.set()
        assert f.closed
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_in_cancelled_final_flush_task_raises_cancellation(self, fs):
        # GH-1702: a close in a finally block of the task whose
        # flush(force=True) was cancelled while the commit ran waits for the
        # commit, and leaves the cancellation of the task to propagate instead
        # of replacing it with the failure of the commit.
        committing, release = threading.Event(), threading.Event()
        # Released by the test, not by the timeout of a stalled event loop.
        released = []

        def put_object(*args, **kwargs):
            committing.set()
            released.append(release.wait(EVENT_TIMEOUT))
            raise PermissionError("Access Denied")

        fs.core.put_object = mock.MagicMock(side_effect=put_object)
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")

        async def flush_and_close():
            try:
                await f.flush(force=True)
            finally:
                await f.close()

        task = asyncio.ensure_future(flush_and_close())
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            task.cancel()
            # The close has closed the file and waits for the commit.
            await wait_until(lambda: f.closed)
            assert not task.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(task)
        finally:
            release.set()
        assert released == [True]
        fs.core.put_object.assert_called_once()

    @pytest.mark.parametrize("caller", ["after a swallowed cancellation", "in a child's handler"])
    @pytest.mark.asyncio
    async def test_close_raises_failed_commit_outside_own_cancellation(self, fs, caller):
        # GH-1702: only a close while its task handles its own cancellation
        # leaves the failure of the commit of a cancelled flush(force=True)
        # unraised. A close after a task swallowed its cancellation, whose
        # cancelling() count stays positive (as after a TaskGroup on Python
        # 3.11 and 3.12), and a close in a handler of the cancellation of
        # another task raise it.
        committing, release = threading.Event(), threading.Event()

        def put_object(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.put_object = mock.MagicMock(side_effect=put_object)
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")

        async def swallow_then_close():
            with contextlib.suppress(asyncio.CancelledError):
                await f.flush(force=True)
            assert asyncio.current_task().cancelling()
            release.set()
            await f.close()

        async def close_in_handler(flush):
            try:
                await flush
            except asyncio.CancelledError:
                release.set()
                await f.close()

        try:
            if caller == "after a swallowed cancellation":
                task = asyncio.ensure_future(swallow_then_close())
                assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
                task.cancel()
            else:
                flush = asyncio.ensure_future(f.flush(force=True))
                task = asyncio.ensure_future(close_in_handler(flush))
                assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
                flush.cancel()
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(task)
        finally:
            release.set()
        assert f.closed
        fs.core.put_object.assert_called_once()

    @pytest.mark.parametrize("cancelled_task", ["owns the close", "waits for the close"])
    @pytest.mark.asyncio
    async def test_close_with_cancelled_task_leaves_failed_commit_to_other_close(
        self, fs, cancelled_task
    ):
        # GH-1702: of two closes after a flush(force=True) that was cancelled
        # while its commit ran, the one in a finally block of a cancelled task
        # lets the cancellation propagate, and the other raises the failure of
        # the commit, whichever of them owns the close.
        committing, release = threading.Event(), threading.Event()
        # Released by the test, not by the timeout of a stalled event loop.
        released = []

        def put_object(*args, **kwargs):
            committing.set()
            released.append(release.wait(EVENT_TIMEOUT))
            raise PermissionError("Access Denied")

        fs.core.put_object = mock.MagicMock(side_effect=put_object)
        f = await fs.open_async("s3://bucket/key", "wb")
        await f.write(b"abc")
        entered = asyncio.Event()

        async def close_when_cancelled():
            try:
                entered.set()
                await asyncio.sleep(EVENT_TIMEOUT)
            finally:
                await f.close()

        flush = asyncio.ensure_future(f.flush(force=True))
        cancelled = asyncio.ensure_future(close_when_cancelled())
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            flush.cancel()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(flush)
            await await_bounded(entered.wait())
            if cancelled_task == "owns the close":
                cancelled.cancel()
                # The close of the cancelled task waits for the commit.
                await wait_until(lambda: f.closed)
                other = asyncio.ensure_future(f.close())
            else:
                other = asyncio.ensure_future(f.close())
                await wait_until(lambda: f.closed)
                cancelled.cancel()
            # The second close waits for the first.
            await wait_until(lambda: f._close_requested)
            assert not cancelled.done()
            assert not other.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(cancelled)
            with pytest.raises(PermissionError, match="Access Denied"):
                await await_bounded(other)
        finally:
            release.set()
            cancelled.cancel()
        assert released == [True]
        fs.core.put_object.assert_called_once()

    @pytest.mark.parametrize("exit_", ["during the abort", "afterwards"])
    @pytest.mark.asyncio
    async def test_exit_after_failed_commit_aborts_once(self, fs, exit_):
        # GH-1546: once the commit is submitted, the file sends no abort; the
        # commit aborts the upload itself when the completion fails. An exit
        # with an exception sent another abort after that one failed.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborting, release = threading.Event(), threading.Event()

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=OSError("complete failed"))
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        if exit_ == "afterwards":
            release.set()
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def fail():
            async with f:
                raise ValueError("failed")

        flush = asyncio.ensure_future(f.flush(force=True))
        try:
            if exit_ == "during the abort":
                assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
                exit_task = asyncio.ensure_future(fail())
                await asyncio.sleep(0.1)
                assert not exit_task.done()
                release.set()
            with pytest.raises(OSError, match="complete failed"):
                await await_bounded(flush)
            if exit_ == "afterwards":
                exit_task = asyncio.ensure_future(fail())
            with pytest.raises(ValueError, match="failed"):
                await await_bounded(exit_task)
        finally:
            release.set()
        assert f.closed
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_exit_with_exception_waits_for_cancelled_close(self, fs):
        # GH-1546: an exit with an exception after a close whose task was
        # cancelled during the commit waits for the commit, which it does not
        # abort. It returned at once, while the commit ran.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        committing, release = threading.Event(), threading.Event()

        def complete_multipart_upload(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def fail():
            async with f:
                raise ValueError("failed")

        close = asyncio.ensure_future(f.close())
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            close.cancel()
            await asyncio.sleep(0.1)
            exit_ = asyncio.ensure_future(fail())
            await asyncio.sleep(0.1)
            assert not exit_.done()
            release.set()
            with pytest.raises(ValueError, match="failed"):
                await await_bounded(exit_)
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(close)
        finally:
            release.set()
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_close_cancelled_keeps_message(self, fs):
        # GH-1546: a close cancelled while it waits for a read raises the
        # cancellation with its message; it raised a new one without it.
        started, release = threading.Event(), threading.Event()

        def get_object(path, range_, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return bytes(range_[1] - range_[0])

        self._serve(fs, b"0123456789")
        fs.core.get_object.side_effect = get_object
        f = await fs.open_async("s3://bucket/key", "rb")
        read = asyncio.ensure_future(f.read())
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            close.cancel("deadline")
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError) as e:
                await await_bounded(close)
            assert e.value.args == ("deadline",)
            await await_bounded(read)
        finally:
            release.set()

    @pytest.mark.parametrize("closing", ["exit", "close"])
    @pytest.mark.asyncio
    async def test_cancelled_twice_keeps_first_message(self, fs, closing):
        # GH-1546: an exit with an exception or a close, cancelled while it
        # waits for the abort or the commit and again while it waits for the
        # requests, raises the first cancellation.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=2)
        await f.write(b"a" * block_size)

        async def fail():
            async with f:
                raise ValueError("failed")

        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # The abort, or the commit, waits for the running part.
            task = asyncio.ensure_future(fail() if closing == "exit" else f.close())
            await asyncio.sleep(0.1)
            task.cancel("first")
            await asyncio.sleep(0.1)
            task.cancel("second")
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError) as e:
                await await_bounded(task)
            assert e.value.args == ("first",)
        finally:
            release.set()
        if closing == "exit":
            fs.core.abort_multipart_upload.assert_called_once()
        else:
            fs.core.complete_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_waiting_for_write_cancelled_twice_keeps_first_message(self, fs):
        # GH-1546: a close cancelled while it waits for a write in another
        # task, and again while it aborts the upload, raises the first
        # cancellation.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # Waits for part 1 before it submits part 2.
            write = asyncio.ensure_future(f.write(b"b" * block_size))
            await asyncio.sleep(0.1)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            close.cancel("first")
            await asyncio.sleep(0.1)
            # The abort waits for part 1.
            assert close.cancel("second")
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError) as e:
                await await_bounded(close)
            assert e.value.args == ("first",)
            with pytest.raises(S3WriteStateError):
                await await_bounded(write)
        finally:
            release.set()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_write_cancelled_while_close_waits_for_it(self, fs):
        # GH-1546: a write cancelled while a close in another task waits for
        # it closes the file without committing it: the close, which then
        # finds the write sealed, aborts the upload once, and neither waits
        # for the other.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()

        def upload_part(**kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # Waits for part 1 before it submits part 2.
            write = asyncio.ensure_future(f.write(b"b" * block_size))
            await asyncio.sleep(0.1)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            write.cancel()
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(write)
            with pytest.raises(S3WriteStateError):
                await await_bounded(close)
        finally:
            release.set()
        assert f.closed
        assert fs.core.upload_part.call_count == 1
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_close_runs_final_flush_through_flush(self, fs):
        # GH-1546: close() runs the final flush through flush(force=True), as
        # fsspec's close does, so that a subclass that overrides flush() takes
        # part in it.
        calls = []

        class TrailerFile(AioS3StreamedFile):
            async def flush(self, force=False):
                if force:
                    calls.append(force)
                    await self.write(b"trailer")
                await super().flush(force=force)

        put = []
        fs.core.put_object = mock.MagicMock(
            side_effect=lambda path, body=None, **kwargs: put.append(body)
        )
        f = TrailerFile(fs, "bucket/key", "wb", block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE)
        await f.write(b"data")
        await await_bounded(f.close())
        assert calls == [True]
        assert put == [b"datatrailer"]

    @pytest.mark.asyncio
    async def test_failed_completion_invalidates_after_the_abort(self, fs):
        # GH-1455: as TestS3File.test_failed_commit_invalidates_after_the_abort,
        # a failed completion aborts the upload before the cache of the path
        # is invalidated.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        cache = fs._sync_fs._listing_cache
        path = S3Path("bucket", "key")
        cached = S3Object(
            init={"ContentLength": 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=OSError("complete failed"))
        # A lookup that caches the object while the abort runs.
        fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda *args, **kwargs: cache.put_lookup(path, {}, cached)
        )
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)
        with pytest.raises(OSError, match="complete failed"):
            await await_bounded(f.close())
        fs.core.abort_multipart_upload.assert_called_once()
        assert cache.get_lookup(path, {}) is None

    @pytest.mark.asyncio
    async def test_close_cancelled_before_final_flush_aborts(self, fs):
        # GH-1546: a close whose final flush ends before it begins, here in an
        # override of flush() that is cancelled before it calls the base
        # flush, aborts the upload instead of leaving it incomplete.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        entered = asyncio.Event()

        class SlowFile(AioS3StreamedFile):
            async def flush(self, force=False):
                if force:
                    entered.set()
                    await asyncio.Event().wait()
                await super().flush(force=force)

        f = SlowFile(fs, "bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size * 2)
        # With one worker, ready() resolves once no part is in flight.
        await await_bounded(asyncio.wrap_future(f._session.ready()))
        close = asyncio.ensure_future(f.close())
        await await_bounded(entered.wait())
        close.cancel()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(close)
        assert f.closed
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_exit_after_cancelled_final_flush_keeps_first_message(self, fs):
        # GH-1546: leaving an async with block with the cancellation of a
        # final flush whose commit runs on, and cancelled again while the exit
        # waits for that commit, raises the first cancellation.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        committing, release = threading.Event(), threading.Event()

        def complete_multipart_upload(*args, **kwargs):
            committing.set()
            release.wait(EVENT_TIMEOUT)

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def flush_in_block():
            async with f:
                await f.flush(force=True)

        task = asyncio.ensure_future(flush_in_block())
        try:
            assert await asyncio.to_thread(committing.wait, EVENT_TIMEOUT)
            assert task.cancel("first")
            await asyncio.sleep(0.1)
            # The exit waits for the commit.
            assert task.cancel("second")
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError) as e:
                await await_bounded(task)
            assert e.value.args == ("first",)
        finally:
            release.set()
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    def test_close_waiting_for_flush_interrupted_while_releasing(self):
        # GH-1546: a close that waits for a write's flush, which an interrupt
        # ends while it releases its record, ends once the event loop runs
        # again, instead of waiting forever for that flush.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE

        def case(interrupt):
            fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
            core = fs._sync_fs.core
            release = threading.Event()

            def upload_part(**kwargs):
                if kwargs["part_number"] == 1:
                    release.wait(EVENT_TIMEOUT)
                return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

            core.create_multipart_upload = mock.MagicMock(
                return_value=S3MultipartUpload(
                    {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
                )
            )
            core.upload_part = mock.MagicMock(side_effect=upload_part)
            core.complete_multipart_upload = mock.MagicMock()
            core.abort_multipart_upload = mock.MagicMock()
            core.operation_params = mock.MagicMock(side_effect=lambda method, params: dict(params))
            loop = asyncio.new_event_loop()
            try:
                f = loop.run_until_complete(
                    fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
                )
                loop.run_until_complete(f.write(b"a" * block_size))
                # Waits for part 1 before it submits part 2.
                write = loop.create_task(f.write(b"b" * block_size))
                close = loop.create_task(f.close())
                loop.run_until_complete(asyncio.sleep(0.1))
                assert not close.done()
                release.set()
                # An interrupt ends the event loop, and the task that it hits.
                interrupt(loop.run_until_complete, asyncio.wait({write}, timeout=EVENT_TIMEOUT))
                done, _ = loop.run_until_complete(asyncio.wait({close}, timeout=EVENT_TIMEOUT))
                assert done
                # The outcomes depend on where the interrupt hit; retrieved,
                # since run_until_complete() never returns for a task that
                # an interrupt ended.
                assert write.done()
                for task in (write, close):
                    if not task.cancelled():
                        task.exception()
            finally:
                release.set()
                loop.close()

        assert interrupt_each_opcode(AioS3StreamedFile._end_walk, case) > 0

    def test_close_waiting_for_flush_interrupted_while_releasing_task_runs_on(self):
        # GH-1638: a close that waited for the flush of a write, which an
        # interrupt stopped on entry to the release of its record, waited
        # until the task of the write ended, which catches the interrupt and
        # runs on here. It goes on once it checks the flush again.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
        core = fs._sync_fs.core
        release = threading.Event()

        def upload_part(**kwargs):
            if kwargs["part_number"] == 1:
                release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        core.upload_part = mock.MagicMock(side_effect=upload_part)
        core.complete_multipart_upload = mock.MagicMock()
        core.abort_multipart_upload = mock.MagicMock()
        core.operation_params = mock.MagicMock(side_effect=lambda method, params: dict(params))
        end_walk = AioS3StreamedFile._end_walk
        interrupted = []

        def end_walk_interrupted_once(file, walk):
            if not interrupted:
                # An interrupt on entry.
                interrupted.append(walk)
                raise KeyboardInterrupt
            end_walk(file, walk)

        async def write_and_run_on(f):
            try:
                await f.write(b"b" * block_size)
            except KeyboardInterrupt:
                await asyncio.sleep(2 * EVENT_TIMEOUT)

        loop = asyncio.new_event_loop()
        try:
            f = loop.run_until_complete(
                fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
            )
            loop.run_until_complete(f.write(b"a" * block_size))
            with mock.patch.object(AioS3StreamedFile, "_end_walk", end_walk_interrupted_once):
                # Waits for part 1 before it submits part 2.
                write = loop.create_task(write_and_run_on(f))
                close = loop.create_task(f.close())
                loop.run_until_complete(asyncio.sleep(0.1))
                assert not close.done()
                release.set()
                done, _ = loop.run_until_complete(asyncio.wait({close}, timeout=EVENT_TIMEOUT))
            assert done
            assert interrupted
            assert not write.done()
            close.result()
        finally:
            release.set()
            write.cancel()
            loop.run_until_complete(asyncio.wait({write}, timeout=EVENT_TIMEOUT))
            loop.close()
        core.complete_multipart_upload.assert_called_once()

    def test_cancelled_write_interrupted_while_releasing_is_not_committed(self):
        # GH-1546: a write cancelled while a close waits for it, and
        # interrupted while its cleanup releases the record that the close
        # waits for, is not committed: the write is sealed before the release.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE

        def case(interrupt):
            fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
            core = fs._sync_fs.core
            release = threading.Event()

            def upload_part(**kwargs):
                if kwargs["part_number"] == 1:
                    release.wait(EVENT_TIMEOUT)
                return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

            core.create_multipart_upload = mock.MagicMock(
                return_value=S3MultipartUpload(
                    {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
                )
            )
            core.upload_part = mock.MagicMock(side_effect=upload_part)
            core.complete_multipart_upload = mock.MagicMock()
            core.abort_multipart_upload = mock.MagicMock()
            core.operation_params = mock.MagicMock(side_effect=lambda method, params: dict(params))
            loop = asyncio.new_event_loop()
            try:
                f = loop.run_until_complete(
                    fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
                )
                loop.run_until_complete(f.write(b"a" * block_size))
                # Waits for part 1 before it submits part 2.
                write = loop.create_task(f.write(b"b" * block_size))
                close = loop.create_task(f.close())
                loop.run_until_complete(asyncio.sleep(0.1))
                release.set()
                write.cancel()
                # An interrupt ends the event loop, and the task that it hits.
                interrupt(loop.run_until_complete, asyncio.wait({write}, timeout=EVENT_TIMEOUT))
                done, _ = loop.run_until_complete(asyncio.wait({close}, timeout=EVENT_TIMEOUT))
                assert done
                # The outcomes depend on where the interrupt hit; retrieved,
                # since run_until_complete() never returns for a task that
                # an interrupt ended.
                for task in (write, close):
                    if task.done() and not task.cancelled():
                        task.exception()
            finally:
                release.set()
                loop.close()
            core.complete_multipart_upload.assert_not_called()
            core.abort_multipart_upload.assert_called_once()

        assert interrupt_each_opcode(AioS3StreamedFile._end_walk, case) > 0

    # An interrupt after a step's coroutine was created and before it was
    # awaited drops the coroutine.
    @pytest.mark.filterwarnings("ignore:coroutine .* was never awaited:RuntimeWarning")
    def test_interrupted_write_commits_all_or_nothing(self):
        # GH-1638: an interrupt of the flush of a write after it submitted a
        # part and before it reset the buffer left the buffer to the next
        # flush, which uploaded the same data again, and one after a write
        # added its data to the buffer and before it counted the data made a
        # later flush drop the buffer. Wherever the write or its flush is
        # interrupted, a later flush and close either commit all the data,
        # or commit nothing.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        data = b"x" * (block_size - 5)
        extra = b"z" * 10

        def case(interrupt):
            fs = AioS3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, _ = store_s3_objects(fs._sync_fs)
            loop = asyncio.new_event_loop()
            try:
                f = loop.run_until_complete(
                    fs.open_async("s3://bucket/key", "wb", block_size=block_size)
                )
                loop.run_until_complete(f.write(data))
                # An interrupt ends the event loop, and the task that it hits.
                interrupt(loop.run_until_complete, f.write(extra))
                with contextlib.suppress(S3WriteStateError):
                    if not f.closed:
                        loop.run_until_complete(f.flush())
                    loop.run_until_complete(f.close())
                assert objects.get("key") in (None, data, data + extra)
            finally:
                loop.close()
                fs._sync_fs.close()

        for target in (AioS3StreamedFile.write, AioS3StreamedFile.flush):
            assert interrupt_each_opcode(target, case) > 0

    def test_write_waiting_for_part_ends_after_interrupted_abort(self):
        # GH-1638: an interrupt of the abort that a close without commit
        # begins, after it took the waits of the parts and before it resolved
        # them, left a write that waited to submit a part waiting forever.
        # The write checks the session again, and ends.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE

        def case(interrupt):
            fs = AioS3FileSystem(client=mock_client(), skip_instance_cache=True)
            core = fs._sync_fs.core
            release = threading.Event()

            def upload_part(**kwargs):
                release.wait(EVENT_TIMEOUT)
                return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

            core.create_multipart_upload = mock.MagicMock(
                return_value=S3MultipartUpload(
                    {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
                )
            )
            core.upload_part = mock.MagicMock(side_effect=upload_part)
            core.complete_multipart_upload = mock.MagicMock()
            core.abort_multipart_upload = mock.MagicMock()
            core.operation_params = mock.MagicMock(side_effect=lambda method, params: dict(params))
            abort = S3WriteSession.abort

            def release_and_abort(session):
                # Part 1 ends once the abort, which begin_abort() began, waits
                # for it.
                release.set()
                abort(session)

            loop = asyncio.new_event_loop()
            try:
                f = loop.run_until_complete(
                    fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
                )
                loop.run_until_complete(f.write(b"a" * block_size))
                # Waits for part 1 before it submits part 2.
                write = loop.create_task(f.write(b"b" * block_size))
                loop.run_until_complete(asyncio.sleep(0.1))
                assert not write.done()
                # Also once an interrupt kept the abort from running.
                threading.Timer(1.0, release.set).start()
                # An interrupt ends the event loop, and the task that it hits.
                with mock.patch.object(S3WriteSession, "abort", release_and_abort):
                    interrupt(
                        loop.run_until_complete, f.__aexit__(RuntimeError, RuntimeError(), None)
                    )
                done, _ = loop.run_until_complete(asyncio.wait({write}, timeout=EVENT_TIMEOUT))
                assert done
                if not write.cancelled():
                    write.exception()
            finally:
                release.set()
                loop.close()
            core.complete_multipart_upload.assert_not_called()

        assert interrupt_each_opcode(S3WriteSession.begin_abort, case) > 0

    @pytest.mark.parametrize("other", ["close", "force flush", "flush"])
    @pytest.mark.asyncio
    async def test_flush_while_write_uploads(self, fs, other):
        # GH-1546: a close or a final flush while a write in another task
        # waits to submit a part waits for that write; a flush that is not
        # final leaves the buffer to it. Both flushes walked the same buffer:
        # the second one failed to submit a part, and the upload was aborted.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()
        bodies = {}

        def upload_part(**kwargs):
            bodies[kwargs["part_number"]] = kwargs["body"]
            if kwargs["part_number"] == 1:
                started.set()
                release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # Waits for part 1 before it submits part 2.
            write = asyncio.ensure_future(f.write(b"b" * block_size))
            await asyncio.sleep(0.1)
            if other == "close":
                task = asyncio.ensure_future(f.close())
            elif other == "force flush":
                task = asyncio.ensure_future(f.flush(force=True))
            else:
                task = asyncio.ensure_future(f.flush())
            await asyncio.sleep(0.1)
            # A flush that is not final leaves the buffer to the write.
            assert task.done() == (other == "flush")
            release.set()
            await await_bounded(write)
            await await_bounded(task)
            if other != "flush":
                fs.core.complete_multipart_upload.assert_called_once()
            await await_bounded(f.close())
        finally:
            release.set()
        assert bodies == {1: b"a" * block_size, 2: b"b" * block_size}
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    @forking
    @pytest.mark.asyncio
    async def test_close_in_forked_child_while_the_parent_closes(self, fs):
        # GH-1517: in a forked child, closing a file that the parent is
        # closing only marks it closed, instead of waiting for the close of
        # the parent.
        started, release = threading.Event(), threading.Event()

        def get_object(path, range_, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            return bytes(range_[1] - range_[0])

        self._serve(fs, b"0123456789")
        fs.core.get_object.side_effect = get_object
        f = await fs.open_async("s3://bucket/key", "rb")
        read = asyncio.ensure_future(f.read())
        close = None
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            assert not close.done()

            def child():
                # In a new thread: this one runs the event loop of the parent.
                closed = []
                thread = threading.Thread(
                    target=lambda: closed.append(asyncio.run(f.close()) is None and f.closed)
                )
                thread.start()
                thread.join(EVENT_TIMEOUT)
                return closed == [True]

            assert run_in_forked_child(child) == 0
            release.set()
            await await_bounded(close)
            await read
        finally:
            release.set()

    @pytest.mark.asyncio
    async def test_concurrent_close_raises_the_error_of_the_first(self, fs):
        # GH-1517: a close that waits for another raises the error of its
        # commit; it returned as if the data had been committed.
        commit_error = PermissionError("Access Denied")
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started, release = threading.Event(), threading.Event()
        events = []

        def upload_part(**kwargs):
            if kwargs["part_number"] == 1:
                started.set()
                release.wait(EVENT_TIMEOUT)
            return S3MultipartUploadPart(kwargs["part_number"], {"ETag": '"e"'})

        def complete_multipart_upload(*args, **kwargs):
            events.append("completed")
            raise commit_error

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        # Part 1, which the commit of the close waits for, is held until
        # released.
        await f.write(b"a" * (block_size + 1))
        first = asyncio.ensure_future(f.close())
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            second = asyncio.ensure_future(f.close())
            release.set()
            results = await await_bounded(asyncio.gather(first, second, return_exceptions=True))
        finally:
            release.set()
        assert results == [commit_error, commit_error]
        assert events == ["completed"]

    @staticmethod
    def _cache_file(fs, key):
        # Cache the lookup of a file of 2 bytes, and answer later lookups
        # with a file of 4 bytes.
        fs._sync_fs._listing_cache.put_lookup(
            S3Path("bucket", key),
            {},
            S3Object(
                init={"ContentLength": 2, "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key=key,
            ),
        )
        fs._sync_fs.core.head_object = mock.MagicMock(
            return_value=S3Metadata(
                {"ContentLength": 4, "ETag": '"new"'}, path=S3Path("bucket", key)
            )
        )

    @pytest.mark.parametrize("multipart", [False, True])
    @pytest.mark.asyncio
    async def test_failed_commit_invalidates_cache(self, fs, multipart):
        # GH-1523: see TestS3FileSystem.test_failed_write_invalidates_cache.
        core = fs._sync_fs.core
        failing = core.complete_multipart_upload if multipart else core.put_object
        failing.side_effect = PermissionError("Access Denied")
        self._cache_file(fs, "key")
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE

        with pytest.raises(PermissionError):
            async with await fs.open_async("s3://bucket/key", "wb", block_size=block_size) as f:
                await f.write(b"a" * (block_size + 1 if multipart else 2))
        assert (await fs._info("s3://bucket/key"))["size"] == 4

    @pytest.mark.parametrize(
        ("operation", "parts"),
        [("put_object", 0), ("create_multipart_upload", 1), ("upload_part", 3)],
    )
    @pytest.mark.asyncio
    async def test_write_finding_bucket_missing_evicts_bucket(self, fs, operation, parts):
        # GH-1492: see TestS3FileSystem.test_request_finding_bucket_missing_evicts_bucket.
        # With one worker, a failed part is raised when the next part waits.
        getattr(fs._sync_fs.core, operation).side_effect = s3_client_error(
            "NoSuchBucket", 404, bucket_name="bucket"
        )
        self._cache_file(fs, "other")
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE

        with pytest.raises(FileNotFoundError):
            async with await fs.open_async(
                "s3://bucket/key", "wb", block_size=block_size, max_workers=1
            ) as f:
                await f.write(b"a" * (parts * block_size + 1 if parts else 2))
        assert fs._sync_fs._listing_cache.get_lookup(S3Path("bucket", "other"), {}) is None

    @pytest.mark.parametrize("then", ["write", "close"])
    @pytest.mark.asyncio
    async def test_after_failed_part_finding_bucket_missing_evicts_bucket(self, fs, then):
        # GH-1492: a part that finds the bucket missing after write() has
        # returned is raised by the next write(), or by close() when no part
        # is left to upload, which evicts the bucket.
        fs._sync_fs.core.upload_part.side_effect = s3_client_error(
            "NoSuchBucket", 404, bucket_name="bucket"
        )
        self._cache_file(fs, "other")
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        # Wait until the part has failed, without evicting anything.
        with contextlib.suppress(FileNotFoundError):
            await asyncio.to_thread(f._session.wait_ready)

        with pytest.raises(FileNotFoundError):
            await (f.write(b"b") if then == "write" else f.close())
        assert fs._sync_fs._listing_cache.get_lookup(S3Path("bucket", "other"), {}) is None

    @pytest.mark.parametrize(
        ("code", "status"),
        [
            pytest.param("NoSuchKey", 404, id="missing"),
            pytest.param("PreconditionFailed", 412, id="replaced"),
        ],
    )
    @pytest.mark.asyncio
    async def test_failed_read_evicts_cache(self, fs, code, status):
        # GH-1523: see TestS3FileSystem.test_request_finding_object_missing_evicts_it
        # and TestS3FileSystem.test_read_failing_on_cached_etag_evicts_it.
        self._cache_file(fs, "key")
        fs._sync_fs.core.get_object = mock.MagicMock(side_effect=s3_client_error(code, status))

        f = await fs.open_async("s3://bucket/key", "rb")
        with pytest.raises(OSError, match="The message of the error"):
            await f.read()
        await f.close()
        assert (await fs._info("s3://bucket/key"))["size"] == 4

    @pytest.mark.asyncio
    async def test_cancelled_read_evicts_cache(self, fs):
        # GH-1523: a range that finds the object replaced after the read was
        # cancelled evicts its entry, although the read raises the
        # cancellation instead of the error of the range.
        self._cache_file(fs, "key")
        started, release = threading.Event(), threading.Event()

        def get_object(path, range_, **kwargs):
            started.set()
            assert release.wait(EVENT_TIMEOUT)
            # The object has been replaced since its ETag was cached.
            raise s3_client_error("PreconditionFailed", 412)

        fs._sync_fs.core.get_object = mock.MagicMock(side_effect=get_object)
        f = await fs.open_async("s3://bucket/key", "rb")
        task = asyncio.create_task(f.read())
        await wait_until(started.is_set)
        # The range fails only after the cancellation has been requested.
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            # The cancelled read waits for its running range.
            await await_bounded(task)
        # GH-1436: the range was conditional on the cached ETag, which the
        # core that sent it carried.
        assert [r["IfMatch"] for name, r in fs.core_requests if name == "get_object"] == ['"e"']
        assert (await fs._info("s3://bucket/key"))["size"] == 4
        await await_bounded(f.close())

    @pytest.mark.asyncio
    async def test_reopen_keeps_parameters_and_pin(self, fs):
        # GH-1334: fsspec reopens an unpickled streamed file with its kwargs,
        # which carry the parameters of the requests, including the SSE-C
        # key, and the ETag looked up when it was opened, so that the
        # reopened file reads the same object, or fails.
        sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}

        def lookup(etag, size):
            return S3Object(
                init={"ContentLength": size, "ETag": etag},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )

        fs._sync_fs._info_entry = mock.MagicMock(return_value=lookup('"e"', 4))
        f = await fs.open_async("s3://bucket/key", "rb", **sse_c)
        reopen, args = f.__reduce__()
        await f.close()

        # The object is replaced by a larger one before the file is reopened.
        fs._sync_fs._info_entry.return_value = lookup('"new"', 8)
        g = await asyncio.to_thread(reopen, *args)
        async with g:
            assert g.size == 4
            assert {k: g.s3_additional_kwargs.get(k) for k in [*sse_c, "IfMatch"]} == {
                **sse_c,
                "IfMatch": '"e"',
            }

    @forking
    def test_file_inherited_across_fork(self, fs):
        # GH-1332: in a forked child, a file that the parent opened raises on
        # use, and closing it only marks it closed, without uploading or
        # aborting anything: the upload belongs to the parent.
        core = fs._sync_fs.core
        f = asyncio.run(fs.open_async("s3://bucket/key", "wb"))
        asyncio.run(f.write(b"x"))

        async def use():
            for call in (lambda: f.write(b"y"), f.flush, lambda: f.read(0)):
                with pytest.raises(RuntimeError, match="parent of this forked process"):
                    await call()
            await f.close()

        def child():
            asyncio.run(use())
            return (
                f.closed
                and not core.put_object.called
                and not core.complete_multipart_upload.called
                and not core.abort_multipart_upload.called
            )

        try:
            assert run_in_forked_child(child) == 0
        finally:
            asyncio.run(f._close_without_commit())
        core.put_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_default_max_workers(self, fs):
        # GH-1332: a streamed file constructed without max_workers takes that
        # of the filesystem, as open_async() passes it; None used to raise.
        f = await asyncio.to_thread(AioS3StreamedFile, fs, "s3://bucket/key", "wb")
        try:
            assert f.max_workers == fs._sync_fs.max_workers
        finally:
            await f._close_without_commit()

    @pytest.mark.asyncio
    async def test_write_parts_in_flight(self, fs):
        # GH-1159: a write keeps at most max_workers parts in flight, and waits
        # for one to finish without blocking the event loop, on which the
        # parts are released here.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        lock = threading.Lock()
        gates: dict[int, threading.Event] = {}
        active: list[int] = []
        uploads: dict[int, Future[S3MultipartUploadPart]] = {}
        in_flight: list[int] = []
        submit_to = _S3PoolScope.submit_to

        def record_upload(scope, future, fn, *args, **kwargs):
            # The parts submitted and not finished, including those that
            # wait for a thread with their data.
            if "body" in kwargs:
                uploads[kwargs["part_number"]] = future
                in_flight.append(sum(not upload.done() for upload in uploads.values()))
            submit_to(scope, future, fn, *args, **kwargs)

        def upload_part(**kw):
            part_number = kw["part_number"]
            with lock:
                gate = gates.setdefault(part_number, threading.Event())
                active.append(part_number)
            if not gate.wait(5):
                raise TimeoutError(part_number)
            with lock:
                active.remove(part_number)
            return S3MultipartUploadPart(part_number, {"ETag": '"e"'})

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        written = asyncio.Event()

        async def release():
            deadline = time.monotonic() + EVENT_TIMEOUT
            while True:
                assert time.monotonic() < deadline
                with lock:
                    if written.is_set() or len(active) >= 2:
                        # Only the newest part finishes until the data is
                        # written, so a write that waits for the oldest one
                        # would time out.
                        for part_number in active if written.is_set() else active[-1:]:
                            gates.setdefault(part_number, threading.Event()).set()
                    if written.is_set() and not active:
                        return
                await asyncio.sleep(0.01)

        releaser = asyncio.ensure_future(release())
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=2)
        with mock.patch.object(_S3PoolScope, "submit_to", autospec=True, side_effect=record_upload):
            await f.write(b"a" * block_size * 4)
            written.set()
            await f.close()
        await releaser

        assert len(in_flight) == 4
        assert max(in_flight) <= 2
        (_, parts), _ = fs.core.complete_multipart_upload.call_args
        assert [part.part_number for part in parts] == [1, 2, 3, 4]
        fs.core.abort_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_write_failed_part_while_waiting(self, fs):
        # A part found failed when a write waits for a part stops the write
        # with its error and aborts the upload.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        # Both parts start before either fails; otherwise the cleanup after a
        # failure may cancel the other one before a thread takes it.
        started = threading.Barrier(2, timeout=5)

        def upload_part(**kwargs):
            started.wait()
            raise PermissionError("Access Denied")

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=2)

        with pytest.raises(PermissionError, match="Access Denied"):
            await f.write(b"a" * block_size * 3)

        assert f.closed
        assert sorted(c.kwargs["part_number"] for c in fs.core.upload_part.call_args_list) == [
            1,
            2,
        ]
        fs.core.abort_multipart_upload.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize("blocks", [0, 2])
    @pytest.mark.asyncio
    async def test_exit_with_exception(self, fs, blocks):
        # Leaving the block with an exception does not commit the written
        # data, and aborts the multipart upload, if any.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)

        async def write_and_fail():
            async with f:
                await f.write(b"a" * (block_size * blocks + 1))
                raise RuntimeError("failed")

        with pytest.raises(RuntimeError, match="failed"):
            await write_and_fail()

        assert f.closed
        fs.core.put_object.assert_not_called()
        fs.core.complete_multipart_upload.assert_not_called()
        assert fs.core.abort_multipart_upload.call_count == (1 if blocks else 0)

    @pytest.mark.asyncio
    async def test_exit_with_exception_after_close(self, fs):
        # An exception raised after the file was closed propagates unchanged.
        f = await fs.open_async("s3://bucket/key", "wb")

        async def close_and_fail():
            async with f:
                await f.write(b"abc")
                await f.close()
                raise KeyError("failed")

        with pytest.raises(KeyError, match="failed"):
            await close_and_fail()

        fs.core.put_object.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_sync_with(self, fs):
        # A synchronous with block cannot await close(), so it is rejected
        # instead of leaving the data uncommitted.
        f = await fs.open_async("s3://bucket/key", "wb")
        with pytest.raises(TypeError, match="async with"), f:
            pass
        await f.close()

    @pytest.mark.parametrize("mode", ["rb", "wb"])
    @pytest.mark.asyncio
    async def test_open_async_cancelled(self, fs, mode):
        # GH-1208: a file opened after open_async() is cancelled is closed
        # without committing anything, instead of being left to the garbage
        # collector with a ResourceWarning.
        info = S3Object(
            init={"Key": "key", "ContentLength": 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        started = threading.Event()
        release = threading.Event()
        files = []
        init = AioS3StreamedFile.__init__

        def blocking_init(self, *args, **kwargs):
            init(self, *args, **kwargs)
            files.append(self)
            started.set()
            assert release.wait(EVENT_TIMEOUT)

        with mock.patch.object(AioS3StreamedFile, "__init__", blocking_init):
            task = asyncio.create_task(fs.open_async("s3://bucket/key", mode))
            await cancel_when_started(task, started, release)
            # The requests of the file are shut down last.
            await wait_until(lambda: files[0]._requests._shutdown)

        assert files[0].closed
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            files.clear()
            gc.collect()
        # GH-1309: gc.collect() also collects the objects that earlier tests
        # left, such as the event loop that pytest-asyncio creates on Python
        # 3.13, so only the warning of this file counts.
        assert [
            w
            for w in caught
            if issubclass(w.category, ResourceWarning) and "s3://bucket/key" in str(w.message)
        ] == []
        fs.core.put_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_read_version_id_parameter(self, fs):
        # GH-1383: the reads send the version that a VersionId parameter
        # names with the path, not again as a parameter.
        info = S3Object(
            init={"Key": "key"},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = 2
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        fs.core.get_object = mock.MagicMock(return_value=b"ab")
        f = AioS3StreamedFile(fs, "bucket/key", "rb", VersionId="v1", RequestPayer="requester")
        assert await f.read() == b"ab"
        await f.close()
        assert fs.core.get_object.call_args_list
        for call in fs.core.get_object.call_args_list:
            assert call.args[0] == S3Path("bucket", "key", "v1")
            assert call.kwargs == {}
        # GH-1436: the parameters are the request_kwargs of the core that
        # sends each read, whose VersionId yields to that of the path.
        reads = [r for name, r in fs.core_requests if name == "get_object"]
        assert len(reads) == fs.core.get_object.call_count
        assert all(r == {"VersionId": "v1", "RequestPayer": "requester"} for r in reads)

    @pytest.mark.asyncio
    async def test_garbage_collected_unclosed(self, fs):
        # An unclosed file that is garbage collected warns, and aborts its
        # multipart upload instead of leaving it incomplete.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborted = threading.Event()
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=lambda *a, **k: aborted.set())

        async def write_unclosed():
            # Created directly: the futures of open_async() reference the
            # file until the garbage collector breaks their cycle.
            f = AioS3StreamedFile(fs, "bucket/key", "wb", block_size=block_size)
            await f.write(b"a" * block_size * 2)

        # The file is released when the coroutine returns.
        with pytest.warns(ResourceWarning, match="was not closed"):
            await write_unclosed()
        assert await asyncio.to_thread(aborted.wait, 5)

        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_garbage_collected_after_failed_commit(self, fs):
        # GH-1546: an unclosed file whose commit was submitted and failed,
        # aborting the upload, neither warns nor aborts again when it is
        # garbage collected, also when that abort failed.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=OSError("complete failed"))
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=PermissionError("denied"))
        f = AioS3StreamedFile(fs, "bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)
        with pytest.raises(OSError, match="complete failed"):
            await f.flush(force=True)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            # Called as the garbage collector does; the traceback of the
            # error keeps the file alive here.
            f.__del__()
        # Waits for an abort that the destructor would have submitted.
        await asyncio.to_thread(fs._thread_pool.shutdown, True)
        assert not [w for w in caught if issubclass(w.category, ResourceWarning)]
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.parametrize("max_workers", [1, 2])
    @pytest.mark.asyncio
    async def test_append_failed_part_copy(self, fs, max_workers):
        # A failed part copy of an append stops the write before it uploads
        # another part, whether or not the write waits for the copy, as with
        # S3File (GH-1178). GH-1211: the part copies count toward max_workers.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        info = S3Object(
            init={"Key": "key"},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = block_size
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        # The part uploaded while the copy is in flight, which throttles until
        # the abort stops its retries; their backoff wait would take at least
        # EVENT_TIMEOUT seconds.
        operation = ThrottledOperation(operation_name="UploadPart")
        fs.core.upload_part = mock.MagicMock(
            side_effect=retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
        )

        def upload_part_copy(**kwargs):
            if max_workers > 1:
                # Failing once the part is in flight.
                assert operation.started.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        f = await fs.open_async(
            "s3://bucket/key", "ab", block_size=block_size, max_workers=max_workers
        )
        started = time.monotonic()
        if max_workers > 1:
            # The write uploads a part while the copy is in flight, and the
            # next one waits for the copy or the part to finish.
            await f.write(b"a" * block_size)
        with pytest.raises(PermissionError, match="Access Denied"):
            await f.write(b"a" * block_size)

        assert time.monotonic() - started < EVENT_TIMEOUT
        assert [c.kwargs["part_number"] for c in fs.core.upload_part.call_args_list] == (
            [] if max_workers == 1 else [2]
        )
        assert operation.calls == (0 if max_workers == 1 else 1)
        assert f.closed
        fs.core.abort_multipart_upload.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_commit_failed_part_first(self, fs):
        # The commit raises a failed part without waiting for the parts
        # before it, and stops the retries of the running ones before the
        # abort, as S3File does (GH-1178). The parts before and after it
        # throttle, and their backoff wait would take at least EVENT_TIMEOUT
        # seconds. GH-1562: the commit ends before its request, so the cached
        # lookup still answers.
        self._cache_file(fs, "key")
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        events = []
        operations = {
            part_number: ThrottledOperation(operation_name="UploadPart") for part_number in (1, 3)
        }
        throttled = {
            part_number: retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
            for part_number, operation in operations.items()
        }

        queued = threading.Event()
        submit_to = S3ThreadPool.submit_to

        def record_commit(pool, future, fn, *args, **kwargs):
            if getattr(fn, "__name__", None) == "_complete_upload":
                queued.set()
            return submit_to(pool, future, fn, *args, **kwargs)

        def upload_part(part_number, **kwargs):
            try:
                if part_number == 2:
                    # Failing once the parts before and after it are running,
                    # and the commit waits for the thread of this part.
                    for operation in operations.values():
                        assert operation.started.wait(EVENT_TIMEOUT)
                    assert queued.wait(EVENT_TIMEOUT)
                    raise PermissionError("Access Denied")
                return throttled[part_number]()
            finally:
                events.append(f"part {part_number} ended")

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        fs.core.abort_multipart_upload = mock.MagicMock(
            side_effect=lambda *args, **kwargs: events.append("abort")
        )
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=3)
        await f.write(b"a" * block_size * 3)
        started = time.monotonic()
        with (
            mock.patch.object(S3ThreadPool, "submit_to", autospec=True, side_effect=record_commit),
            pytest.raises(PermissionError, match="Access Denied"),
        ):
            await f.close()

        assert time.monotonic() - started < EVENT_TIMEOUT
        assert {part_number: op.calls for part_number, op in operations.items()} == {1: 1, 3: 1}
        assert sorted(events) == ["abort", "part 1 ended", "part 2 ended", "part 3 ended"]
        assert events[-1] == "abort"
        fs.core.complete_multipart_upload.assert_not_called()
        assert (await fs._info("s3://bucket/key"))["size"] == 2

    @pytest.mark.asyncio
    async def test_write_after_failed_part(self, fs):
        # GH-1211: a write raises the failure of a part that failed since the
        # last write before it buffers more data, and closes the file without
        # committing it, as S3File does. The failure used to be found only by
        # a write that waited for a part in flight, or by the commit.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs.core.upload_part = mock.MagicMock(side_effect=PermissionError("Access Denied"))
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        await f.write(b"a" * block_size)
        # Resolves once the part has failed, with max_workers=1; no public
        # object observes it.
        await asyncio.wrap_future(f._session.ready())
        buffer = f.buffer

        with pytest.raises(PermissionError, match="Access Denied"):
            await f.write(b"a")

        assert buffer.getvalue() == b""
        assert f.tell() == block_size
        assert f.closed
        with pytest.raises(ValueError, match="closed"):
            await f.write(b"a")
        fs.core.upload_part.assert_called_once()
        fs.core.abort_multipart_upload.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()

    @pytest.mark.parametrize("cancellations", [1, 2])
    @pytest.mark.asyncio
    async def test_write_cancelled(self, fs, cancellations):
        # A cancelled write waits for the running parts in the threads of the
        # file and aborts the upload, also after a repeated cancellation.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        events = []
        lock = threading.Lock()
        started = threading.Semaphore(0)
        release = threading.Event()
        released = []
        aborted = threading.Event()

        def upload_part(**kw):
            part_number = kw["part_number"]
            with lock:
                events.append(f"start {part_number}")
            started.release()
            # The finally block of the test releases it. The wait is bounded,
            # and its timeout recorded, so that a regression that blocks the
            # event loop fails instead of hanging or passing.
            released.append(release.wait(EVENT_TIMEOUT))
            with lock:
                events.append(f"end {part_number}")
            return S3MultipartUploadPart(part_number, {"ETag": '"e"'})

        def abort_multipart_upload(*args, **kwargs):
            events.append("abort")
            aborted.set()

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=2)
        task = asyncio.ensure_future(f.write(b"a" * block_size * 3))
        try:
            for _ in range(2):
                assert await asyncio.to_thread(started.acquire, timeout=5)
            for _ in range(cancellations):
                task.cancel()
                # Lets the write enter its cleanup.
                await asyncio.sleep(0)
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await await_bounded(task)
        assert await asyncio.to_thread(aborted.wait, 5)

        assert f.closed
        assert sorted(events[:2]) == ["start 1", "start 2"]
        assert sorted(events[2:4]) == ["end 1", "end 2"]
        assert events[4:] == ["abort"]
        assert released == [True, True]
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize("cancelled", ["close", "flush"])
    @pytest.mark.asyncio
    async def test_commit_cancelled(self, fs, cancelled):
        # A commit that has started completes, and the upload is not aborted,
        # when the task that closes the file is cancelled, or when the block
        # is left with the exception of a cancelled final flush. GH-1332 (F2):
        # the close waits for the commit before it raises the cancellation;
        # it used to return while the commit ran.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        started = threading.Event()
        release = threading.Event()
        released = []

        def complete_multipart_upload(*args, **kwargs):
            started.set()
            # The finally block of the test releases it. The wait is bounded,
            # and its timeout recorded, so that a regression that blocks the
            # event loop fails instead of hanging or passing.
            released.append(release.wait(EVENT_TIMEOUT))

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)

        async def close():
            await f.write(b"a" * block_size * 2)
            task = asyncio.ensure_future(f.close())
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            task.cancel()
            await task

        async def flush_and_exit():
            async with f:
                await f.write(b"a" * block_size * 2)
                flush = asyncio.ensure_future(f.flush(force=True))
                assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
                flush.cancel()
                await flush

        scenario = asyncio.ensure_future(close() if cancelled == "close" else flush_and_exit())
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # The cancelled close waits for the running commit.
            await asyncio.sleep(0.1)
            assert not scenario.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(scenario)
        finally:
            release.set()
            scenario.cancel()

        assert f.closed
        assert released == [True]
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    def test_close_after_interrupted_cancel(self):
        # GH-1332 (F2, I1): an interrupt at any point of the cancellation of a
        # request that a close waits for, including one that skips the
        # callbacks of its future, does not keep the close waiting.
        def case(interrupt):
            fs = AioS3FileSystem(client=mock_client(), max_workers=1, skip_instance_cache=True)
            info = S3Object(
                init={"Key": "key", "ETag": '"etag"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
            info.size = 1
            fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
            pool = fs._sync_fs._request_pool
            release = threading.Event()
            loop = asyncio.new_event_loop()
            thread = threading.Thread(target=loop.run_forever, daemon=True)
            thread.start()
            try:
                # Holds the only thread of the pool, longer than the waits
                # below, so that the pool cannot reach the cancelled request.
                _S3PoolScope(pool, 1).submit(release.wait, 3 * EVENT_TIMEOUT)
                f = asyncio.run_coroutine_threadsafe(
                    fs.open_async("s3://bucket/key", "rb"), loop
                ).result(EVENT_TIMEOUT)
                future = f._requests.submit(sum, [1, 2])
                waiting = threading.Event()
                add_done_callback = future.add_done_callback

                def watch(fn):
                    add_done_callback(fn)
                    waiting.set()

                future.add_done_callback = watch  # type: ignore[method-assign]
                closed = asyncio.run_coroutine_threadsafe(f.close(), loop)
                assert waiting.wait(EVENT_TIMEOUT)
                interrupt(future.cancel)
                if not future.cancelled():
                    # Interrupted before it changed the state.
                    assert future.cancel()
                closed.result(EVENT_TIMEOUT)
            finally:
                release.set()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(EVENT_TIMEOUT)
                loop.close()
                pool.shutdown()

        assert interrupt_each_opcode(Future.cancel, case) > 0

    @pytest.mark.asyncio
    async def test_close_waits_for_cancelled_read(self, fs):
        # GH-1332 (F2): closing a file whose read was cancelled twice while its
        # request ran waits for the request, which used to run on after the
        # close returned.
        block_size = 2**10
        started = threading.Event()
        release = threading.Event()
        finished = []

        def get_object(path, range_, **kwargs):
            started.set()
            release.wait(EVENT_TIMEOUT)
            finished.append(range_)
            return bytes(range_[1] - range_[0])

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = block_size
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        f = await fs.open_async("s3://bucket/key", "rb", block_size=block_size)
        read = asyncio.ensure_future(f.read())
        close = None
        try:
            assert await asyncio.to_thread(started.wait, EVENT_TIMEOUT)
            # The read waits for its running request (B6) until a second
            # cancellation stops that wait.
            read.cancel()
            await asyncio.sleep(0.1)
            assert not read.done()
            read.cancel()
            with pytest.raises(asyncio.CancelledError):
                await read
            close = asyncio.ensure_future(f.close())
            await asyncio.sleep(0.1)
            assert not close.done()
            # A cancellation of the close does not stop it waiting either.
            close.cancel()
            await asyncio.sleep(0.1)
            assert not close.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(close)
            assert finished == [(0, block_size)]
        finally:
            release.set()
            if close is not None:
                close.cancel()

    @pytest.mark.asyncio
    async def test_flush_cancelled_while_queued_then_exit_with_exception(self, fs):
        # GH-1211: the final flush reserves the commit before it is queued, so
        # leaving the block with an exception after the flush is cancelled
        # while its commit waits for a thread does not abort the upload.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        release = threading.Event()
        released = []

        def hold():
            # The finally block of the test releases it. The wait is bounded,
            # and its timeout recorded, so that a regression that blocks the
            # event loop fails instead of hanging or passing.
            released.append(release.wait(EVENT_TIMEOUT))

        queued = threading.Event()
        submit_to = S3ThreadPool.submit_to

        def record_commit(pool, future, fn, *args, **kwargs):
            if getattr(fn, "__name__", None) == "_complete_upload":
                queued.set()
            return submit_to(pool, future, fn, *args, **kwargs)

        fs._thread_pool = S3ThreadPool(1)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)

        async def flush_and_exit():
            async with f:
                await f.write(b"a" * block_size)
                # The commit waits for the only thread of the filesystem,
                # which this call holds.
                fs._thread_pool.submit(hold)
                flush = asyncio.ensure_future(f.flush(force=True))
                await wait_until(queued.is_set)
                flush.cancel()
                await flush

        with mock.patch.object(S3ThreadPool, "submit_to", autospec=True, side_effect=record_commit):
            scenario = asyncio.ensure_future(flush_and_exit())
            try:
                await await_bounded(asyncio.to_thread(queued.wait, EVENT_TIMEOUT))
                # GH-1332 (F2): leaving the block waits for the queued commit.
                await asyncio.sleep(0.1)
                assert not scenario.done()
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await await_bounded(scenario)
            finally:
                release.set()
                scenario.cancel()

        assert f.closed
        assert released == [True]
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_not_called()

    def test_close_interrupted_while_queuing_commit(self, fs):
        # GH-1230: an interrupt, such as a repeated SIGINT, after the commit
        # is reserved and before it is queued closes the file without
        # committing it and aborts the upload. The upload used to be left
        # incomplete with a commit that nothing sends.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        submit_to = S3ThreadPool.submit_to

        def interrupt_commit(pool, future, fn, *args, **kwargs):
            if getattr(fn, "__name__", None) == "_complete_upload":
                raise KeyboardInterrupt
            return submit_to(pool, future, fn, *args, **kwargs)

        async def write_and_close():
            async with asyncio.timeout(EVENT_TIMEOUT):
                await write_and_close_file()

        async def write_and_close_file():
            f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
            await f.write(b"a" * block_size)
            try:
                with mock.patch.object(
                    S3ThreadPool, "submit_to", autospec=True, side_effect=interrupt_commit
                ):
                    await f.close()
            finally:
                closed.append(f.closed)

        closed = []
        with pytest.raises(KeyboardInterrupt):
            # In an event loop of its own, which the interrupt stops; bounded
            # in the task that the interrupt stops, whose error is retrieved.
            asyncio.run(write_and_close())

        assert closed == [True]
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.abort_multipart_upload.assert_called_once()

    def test_close_interrupted_after_queuing_commit(self, fs):
        # GH-1332 (F2, I3): an interrupt of the queuing of the commit after the
        # commit has started lets the close return only after the commit has
        # ended. The commit used to be tracked only once its queuing returned.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        submit_to = S3ThreadPool.submit_to
        started, interrupted = threading.Event(), threading.Event()
        events = []

        def complete_multipart_upload(*args, **kwargs):
            started.set()
            # Until the interrupt has been raised and the close waits.
            assert interrupted.wait(EVENT_TIMEOUT)
            time.sleep(0.1)
            events.append("committed")

        fs.core.complete_multipart_upload = mock.MagicMock(side_effect=complete_multipart_upload)

        def interrupt_commit(pool, future, fn, *args, **kwargs):
            submit_to(pool, future, fn, *args, **kwargs)
            if getattr(fn, "__name__", None) == "_complete_upload":
                assert started.wait(EVENT_TIMEOUT)
                try:
                    raise KeyboardInterrupt
                finally:
                    interrupted.set()

        async def write_and_close():
            async with asyncio.timeout(EVENT_TIMEOUT):
                f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
                await f.write(b"a" * block_size)
                try:
                    with mock.patch.object(
                        S3ThreadPool, "submit_to", autospec=True, side_effect=interrupt_commit
                    ):
                        await f.close()
                finally:
                    events.append("closed")

        with pytest.raises(KeyboardInterrupt):
            asyncio.run(write_and_close())

        assert events == ["committed", "closed"]
        fs.core.abort_multipart_upload.assert_not_called()

    def test_exit_interrupted_while_queuing_abort(self, fs):
        # GH-1332 (F2, I1): an interrupt that stops the queuing of the abort
        # of an exit with an exception is raised; the close used to wait
        # forever for the abort, which nothing runs.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        submit_to = S3ThreadPool.submit_to

        def interrupt_abort(pool, future, fn, *args, **kwargs):
            if getattr(fn, "__name__", None) == "_discard":
                raise KeyboardInterrupt
            return submit_to(pool, future, fn, *args, **kwargs)

        async def write_and_fail():
            f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
            await f.write(b"a" * block_size * 2)
            with mock.patch.object(
                S3ThreadPool, "submit_to", autospec=True, side_effect=interrupt_abort
            ):
                async with f:
                    raise ValueError("failed")

        errors = []

        def run():
            try:
                asyncio.run(write_and_fail())
            except BaseException as e:
                errors.append(e)

        # In a thread, which a regression leaves waiting instead of hanging
        # the test.
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        thread.join(EVENT_TIMEOUT)
        assert not thread.is_alive()
        assert [type(e) for e in errors] == [KeyboardInterrupt]

    @pytest.mark.asyncio
    async def test_flush_cancelled_then_exit_joins_abort(self, fs):
        # GH-1211: leaving the block with an exception after a cancelled final
        # flush whose commit failed waits for the abort that the commit runs,
        # instead of returning before it or sending another one.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        events = []
        aborting = threading.Event()
        fs.core.complete_multipart_upload = mock.MagicMock(
            side_effect=PermissionError("Access Denied")
        )

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            # Running until the exit has closed the file, and then long enough
            # for the exit to wait for it.
            deadline = time.monotonic() + EVENT_TIMEOUT
            while not f.closed and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.1)
            events.append("aborted")

        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)

        async def flush_and_exit():
            async with f:
                await f.write(b"a" * block_size * 2)
                flush = asyncio.ensure_future(f.flush(force=True))
                # The commit has failed and runs the abort.
                assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
                flush.cancel()
                await flush

        with pytest.raises(asyncio.CancelledError):
            await flush_and_exit()
        events.append("exited")

        assert events == ["aborted", "exited"]
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_exit_cancelled_while_aborting(self, fs):
        # GH-1332 (F2): a cancellation of the exit that aborts the upload is
        # raised only after the abort has ended; the abort used to run on
        # after the cancelled exit returned.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        aborting, release = threading.Event(), threading.Event()
        aborted = []

        def abort_multipart_upload(*args, **kwargs):
            aborting.set()
            release.wait(EVENT_TIMEOUT)
            aborted.append(True)

        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=abort_multipart_upload)
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size)
        await f.write(b"a" * block_size * 2)

        async def write_and_fail():
            async with f:
                raise ValueError("failed")

        exit_ = asyncio.ensure_future(write_and_fail())
        try:
            assert await asyncio.to_thread(aborting.wait, EVENT_TIMEOUT)
            exit_.cancel()
            await asyncio.sleep(0.1)
            assert not exit_.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await await_bounded(exit_)
            assert aborted == [True]
        finally:
            release.set()

    @pytest.mark.parametrize("data", [b"", b"abc"])
    @pytest.mark.asyncio
    async def test_close_small(self, fs, data):
        # Data smaller than a block is uploaded with PutObject, and no data
        # creates an empty object.
        async with await fs.open_async("s3://bucket/key", "wb", ContentType="text/plain") as f:
            await f.write(data)

        fs.core.put_object.assert_called_once_with(S3Path("bucket", "key"), data or None)
        assert fs.core_requests == [("put_object", {"ContentType": "text/plain"})]
        fs.core.create_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_failed_read_frees_other_ranges(self, fs):
        # GH-1186: a parallel read that fails cancels the reads that have not
        # finished and frees the data of the others, also while its error is
        # held, as with S3File.
        block_size = 2**10
        read = []
        others_read = threading.Semaphore(0)

        def get_object(path, range_, **kwargs):
            if range_[0] == 0:
                for _ in range(3):
                    assert others_read.acquire(timeout=5)
                raise PermissionError("Access Denied")
            # Unlike bytes, an array can be weakly referenced.
            data = array.array("B", bytes(range_[1] - range_[0]))
            read.append(weakref.ref(data))
            others_read.release()
            return data

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = block_size * 4
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        f = await fs.open_async("s3://bucket/key", "rb", block_size=block_size, max_workers=4)
        with pytest.raises(PermissionError, match="Access Denied") as info_:
            await f.read()
        await f.close()
        # The threads have set the results once the requests of the file are
        # shut down, and leave the frames of the calls, and the event loop
        # runs their callbacks, right after.
        await asyncio.to_thread(f._requests.shutdown, True)
        assert len(read) == 3
        await wait_until(lambda: [ref() for ref in read] == [None] * 3)
        assert info_.value.__traceback__ is not None

    @pytest.mark.asyncio
    async def test_failed_read_stops_running_reads(self, fs):
        # GH-1203: a failed parallel read stops the retries of the running
        # reads, whose backoff wait would take at least EVENT_TIMEOUT seconds.
        block_size = 2**10
        operation = ThrottledOperation()
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def get_object(path, range_, **kwargs):
            if range_[0] == 0:
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = block_size * 2
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        f = await fs.open_async("s3://bucket/key", "rb", block_size=block_size, max_workers=2)
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            await f.read()
        await f.close()
        # Waits for the thread of the running read.
        await asyncio.to_thread(f._requests.shutdown, True)
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1

    @pytest.mark.asyncio
    async def test_failed_part_stops_running_parts(self, fs):
        # GH-1203: a failed part stops the retries of the running parts before
        # the upload is aborted; their backoff wait would take at least
        # EVENT_TIMEOUT seconds.
        operation = ThrottledOperation(operation_name="UploadPart")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def upload_part(part_number, **kwargs):
            if part_number == 1:
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        fs.core.upload_part = mock.MagicMock(side_effect=upload_part)
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=2)
        await f.write(b"x" * (2 * block_size))
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            await f.close()
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        fs.core.abort_multipart_upload.assert_called_once()

    @pytest.mark.asyncio
    async def test_cancelled_creation_stops_retries(self, fs):
        # GH-1203: cancelling a write stops the retries of the creation of its
        # multipart upload, which the cleanup waits for; their backoff wait
        # would take at least EVENT_TIMEOUT seconds.
        operation = ThrottledOperation(block=True, operation_name="CreateMultipartUpload")
        fs.core.create_multipart_upload = retried(
            operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT)
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        # The creation holds the only thread, after which the cleanup waits.
        f = await fs.open_async("s3://bucket/key", "wb", block_size=block_size, max_workers=1)
        task = asyncio.ensure_future(f.write(b"x" * block_size))
        try:
            assert await asyncio.to_thread(operation.started.wait, EVENT_TIMEOUT)
            task.cancel()
        finally:
            operation.release.set()
        started = time.monotonic()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        assert f.closed

    @pytest.mark.asyncio
    async def test_cancelled_read_frees_ranges(self, fs):
        # GH-1186: a cancelled parallel read stops the retries of the running
        # reads, waits for them (GH-1332, B6), and frees the data of the
        # others, also while the cancellation is held, as a failed read does.
        block_size = 2**10
        read = []
        all_read = threading.Barrier(4, timeout=EVENT_TIMEOUT)
        held = threading.Event()
        # The held range throttles and would retry after EVENT_TIMEOUT.
        operation = ThrottledOperation(failures=1)
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def get_object(path, range_, **kwargs):
            if range_[0] == 0:
                # Retrying when the read is cancelled, once the other ranges
                # have been read.
                all_read.wait()
                held.set()
                try:
                    throttled()
                except Exception as e:
                    # The stopped retry keeps its error in a reference cycle
                    # through the frames of its traceback, which would keep
                    # this frame and the data, as S3Core.call() avoids.
                    traceback.clear_frames(e.__traceback__)
            # Unlike bytes, an array can be weakly referenced.
            data = array.array("B", bytes(range_[1] - range_[0]))
            read.append(weakref.ref(data))
            if range_[0] != 0:
                all_read.wait()
            return data

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = block_size * 4
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)

        f = await fs.open_async("s3://bucket/key", "rb", block_size=block_size, max_workers=4)
        task = asyncio.ensure_future(f.read())
        assert await asyncio.to_thread(held.wait, EVENT_TIMEOUT)
        started = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as info_:
            await asyncio.wait_for(task, EVENT_TIMEOUT)
        await f.close()
        await asyncio.wait_for(asyncio.to_thread(f._requests.shutdown, True), EVENT_TIMEOUT)
        # The retries of the held range stopped.
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        assert len(read) == 4
        # The threads leave the frames of the calls, and the event loop runs
        # their callbacks, right after the results are set.
        await wait_until(lambda: [ref() for ref in read] == [None] * 4)
        assert info_.value.__traceback__ is not None

    @pytest.mark.asyncio
    async def test_read_parallel(self, fs):
        # A read runs at most max_workers range requests at once, conditional
        # on the ETag of the object.
        block_size = 2**10
        size = block_size * 4
        call, state = overlapping_calls(2)

        def get_object(path, range_, **kwargs):
            call()
            return b"a" * (range_[1] - range_[0])

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        info = S3Object(
            init={"Key": "key", "ETag": '"etag"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = size
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)

        async with await fs.open_async(
            "s3://bucket/key", "rb", block_size=block_size, max_workers=2
        ) as f:
            assert await f.read() == b"a" * size
            assert await f.read() == b""

        assert fs.core.get_object.call_count == 4
        assert state["peak"] == 2
        # GH-1436: through a core whose request_kwargs pin the ETag, and not
        # with another IfMatch of the read.
        assert all(c.kwargs == {} for c in fs.core.get_object.call_args_list)
        assert [r for name, r in fs.core_requests if name == "get_object"] == [
            {"IfMatch": '"etag"'}
        ] * 4

    @pytest.mark.parametrize(
        ("mode", "kwargs", "error"),
        [
            ("r", {}, ValueError),
            ("wb", {"compression": "gzip"}, ValueError),
            ("r+b", {}, NotImplementedError),
            ("wb", {"max_workers": 0}, ValueError),
            ("wb", {"block_size": 2**10}, ValueError),
            ("wb", {"version_id": "v"}, ValueError),
            ("wb", {"autocommit": False}, NotImplementedError),
        ],
    )
    @pytest.mark.asyncio
    async def test_open_async_invalid(self, fs, mode, kwargs, error):
        with pytest.raises(error):
            await fs.open_async("s3://bucket/key", mode, **kwargs)

    @pytest.mark.asyncio
    async def test_open_async_in_transaction(self, fs):
        # The file always commits when it is closed, so it cannot write in a
        # transaction, which defers the commit.
        with fs.transaction, pytest.raises(NotImplementedError, match="transaction"):
            await fs.open_async("s3://bucket/key", "wb")

    @pytest.mark.parametrize("exists", [False, True])
    @pytest.mark.asyncio
    async def test_exclusive_create(self, fs, exists):
        fs._sync_fs._object_exists = mock.MagicMock(return_value=exists)
        if exists:
            with pytest.raises(FileExistsError):
                await fs.open_async("s3://bucket/key", "xb")
            return
        async with await fs.open_async("s3://bucket/key", "xb") as f:
            await f.write(b"abc")

        fs.core.put_object.assert_called_once_with(S3Path("bucket", "key"), b"abc")
        assert fs.core_requests == [("put_object", {"IfNoneMatch": "*"})]

    @pytest.mark.parametrize("size", [3, S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE])
    @pytest.mark.asyncio
    async def test_append(self, fs, size):
        # An existing object smaller than a part is rewritten from the buffer,
        # and a larger one is copied as the first part.
        info = S3Object(
            init={"Key": "key", "ContentType": "text/plain"},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        info.size = size
        fs._sync_fs._info_entry = mock.MagicMock(return_value=info)
        fs._sync_fs.cat_file = mock.MagicMock(return_value=b"a" * size)
        fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: S3MultipartUploadPart(kw["part_number"], {"ETag": '"c"'})
        )

        async with await fs.open_async("s3://bucket/key", "ab") as f:
            await f.write(b"b")

        if size < S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE:
            fs.core.put_object.assert_called_once()
            assert fs.core.put_object.call_args.args == (S3Path("bucket", "key"), b"aaab")
            # The rewritten object keeps the metadata of the existing one,
            # which the core sends as its request_kwargs.
            assert fs.core.put_object.call_args.kwargs == {}
            assert [r["ContentType"] for name, r in fs.core_requests if name == "put_object"] == [
                "text/plain"
            ]
            fs.core.upload_part_copy.assert_not_called()
        else:
            fs.core.put_object.assert_not_called()
            fs.core.upload_part_copy.assert_called_once()
            assert fs.core.upload_part_copy.call_args.kwargs["range_"] is None
            (_, parts), _ = fs.core.complete_multipart_upload.call_args
            assert [part.part_number for part in parts] == [1, 2]
