import _thread
import array
import asyncio
import bz2
import contextlib
import contextvars
import copy
import errno
import functools
import gc
import gzip
import io
import itertools
import logging
import lzma
import os
import pickle
import re
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import uuid
import warnings
import weakref
import zlib
from base64 import b64encode
from collections import UserDict
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, wait
from datetime import UTC, datetime
from itertools import chain
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from unittest import mock
from zlib import crc32

import boto3
import botocore.exceptions
import fsspec
import pytest
from botocore.stub import Stubber
from fsspec import Callback
from fsspec.compression import compr
from fsspec.dircache import DirCache
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.spec import AbstractBufferedFile

import pyathena
from pyathena.filesystem import register_s3_filesystem, s3_path_pairing
from pyathena.filesystem.s3 import (
    CompressedBuffer,
    S3CompressedFile,
    S3File,
    S3FileSystem,
    S3FileTarget,
    _handed_over_closes,
)
from pyathena.filesystem.s3_async import AioS3FileSystem
from pyathena.filesystem.s3_core import S3Core, S3DeleteBatch, S3MultipartCopyPlan
from pyathena.filesystem.s3_errors import S3ClientError
from pyathena.filesystem.s3_executor import S3Executor, S3ThreadPool, _S3Batch, _S3PoolScope
from pyathena.filesystem.s3_object import (
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3Object,
    S3ObjectType,
    S3StorageClass,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_retry import raise_if_stopped
from pyathena.filesystem.s3_writer import S3WriteSession, S3WriteState, S3WriteStateError
from pyathena.fs import s3_filesystem
from pyathena.util import RetryConfig, stop_retries_on
from tests import ENV
from tests.pyathena.util import (
    EVENT_TIMEOUT,
    MOVE_SOURCE_PARAMS,
    MULTIPART_COPY_BLOCK_SIZE,
    MULTIPART_COPY_KWARGS,
    MULTIPART_COPY_SIZE,
    BranchRecordingCallback,
    OpaquePath,
    PathTuple,
    ThrottledOperation,
    answer_s3_requests,
    call_bounded,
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
    run_in_forked_child,
    s3_client_error,
    s3_copy_targets,
    s3_request_targets,
    s3_uri,
    serve_s3_keys,
    serve_s3_objects,
    shutdown_bounded,
    sigint_when,
    store_s3_objects,
    stub_move_with_source_params,
    stub_multipart_copy,
    typed_s3_path,
)

# A client that sends no requests; its service model selects the parameters
# that each S3 operation accepts.
S3_CLIENT = boto3.client(
    "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
)


PATH_CALLS = [
    pytest.param(lambda fs, p, local: fs.rm_file(p("bucket/key")), id="rm_file"),
    pytest.param(lambda fs, p, local: fs.rm(p("bucket/key")), id="rm"),
    pytest.param(lambda fs, p, local: fs.rm([p("bucket/key")]), id="rm-list"),
    pytest.param(lambda fs, p, local: fs.touch(p("bucket/new")), id="touch"),
    pytest.param(lambda fs, p, local: fs.mv(p("bucket/key"), p("bucket/new")), id="mv"),
    pytest.param(lambda fs, p, local: fs.copy(p("bucket/key"), p("bucket/new")), id="copy"),
    pytest.param(
        lambda fs, p, local: fs.copy([p("bucket/key")], [p("bucket/new")]),
        id="copy-list",
    ),
    pytest.param(lambda fs, p, local: fs.cp_file(p("bucket/key"), p("bucket/new")), id="cp_file"),
    pytest.param(lambda fs, p, local: fs.pipe(p("bucket/new"), b"x"), id="pipe"),
    pytest.param(lambda fs, p, local: fs.cat_file(p("bucket/key")), id="cat_file"),
    pytest.param(lambda fs, p, local: fs.glob(p("bucket/dir/*")), id="glob"),
    pytest.param(
        lambda fs, p, local: fs.put_file(p(f"{local}/src"), p("bucket/new")),
        id="put_file",
    ),
    pytest.param(lambda fs, p, local: fs.put(p(f"{local}/src"), p("bucket/new")), id="put"),
    # GH-1482: the paths of a tuple are converted as those of a list.
    pytest.param(lambda fs, p, local: fs.rm((p("bucket/key"), p("bucket/dir/a"))), id="rm-tuple"),
    pytest.param(lambda fs, p, local: fs.get(p("bucket/key"), p(f"{local}/dst")), id="get"),
    pytest.param(lambda fs, p, local: fs.sign(p("bucket/key")), id="sign"),
    pytest.param(lambda fs, p, local: fs.metadata(p("bucket/key")), id="metadata"),
    pytest.param(lambda fs, p, local: fs.setxattr(p("bucket/key"), m="2"), id="setxattr"),
    pytest.param(lambda fs, p, local: fs.get_tags(p("bucket/key")), id="get_tags"),
    pytest.param(lambda fs, p, local: fs.put_tags(p("bucket/key"), {"a": "2"}), id="put_tags"),
    pytest.param(lambda fs, p, local: fs.chmod(p("bucket/key"), "private"), id="chmod"),
    pytest.param(
        lambda fs, p, local: [vars(u) for u in fs.list_multipart_uploads(p("bucket/dir"))],
        id="list_multipart_uploads",
    ),
    pytest.param(
        lambda fs, p, local: [vars(v) for v in fs.object_version_info(p("bucket/key"))],
        id="object_version_info",
    ),
    pytest.param(lambda fs, p, local: fs.unstrip_protocol(p("bucket/key")), id="unstrip_protocol"),
    pytest.param(lambda fs, p, local: fs.tree(p("bucket/dir")), id="tree"),
    pytest.param(
        lambda fs, p, local: fs.get_mapper(p("bucket/dir"), check=True).root,
        id="get_mapper",
    ),
    # GH-1491: the lookups, listings and reads convert their paths too.
    pytest.param(lambda fs, p, local: fs.info(p("bucket/key"))["name"], id="info"),
    pytest.param(lambda fs, p, local: fs.ls(p("bucket/dir")), id="ls"),
    pytest.param(lambda fs, p, local: fs.exists(p("bucket/key")), id="exists"),
    pytest.param(lambda fs, p, local: fs.isfile(p("bucket/key")), id="isfile"),
    pytest.param(lambda fs, p, local: fs.find(p("bucket/dir")), id="find"),
    pytest.param(lambda fs, p, local: list(fs.walk(p("bucket/dir"))), id="walk"),
    pytest.param(lambda fs, p, local: fs.du(p("bucket/dir")), id="du"),
    pytest.param(
        lambda fs, p, local: fs.expand_path(p("bucket/dir"), recursive=True), id="expand_path"
    ),
    pytest.param(lambda fs, p, local: fs.cat(p("bucket/key")), id="cat"),
    pytest.param(lambda fs, p, local: fs.cat_ranges([p("bucket/key")], 0, 1), id="cat_ranges"),
    pytest.param(lambda fs, p, local: _read_open(fs, p("bucket/key")), id="open"),
    pytest.param(
        lambda fs, p, local: fs.get_file(p("bucket/key"), p(f"{local}/dst")), id="get_file"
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


@pytest.fixture(scope="class")
def register_filesystem():
    register_s3_filesystem()


@pytest.mark.usefixtures("register_filesystem")
class TestS3FileSystem:
    @staticmethod
    def _make_fs():
        # Build a minimal S3FileSystem without touching AWS, bypassing
        # __init__ which would require a boto3 client.
        fs = S3FileSystem.__new__(S3FileSystem)
        fs.dircache = DirCache()
        client = mock.MagicMock()
        client.meta.method_to_api_mapping = S3_CLIENT.meta.method_to_api_mapping
        client.meta.service_model = S3_CLIENT.meta.service_model
        fs._core = S3Core(client, retry_config=RetryConfig())
        # The requests of the core go to a mock.
        fs.core.call = mock.MagicMock()
        fs.max_workers = 4
        fs._request_pool = S3ThreadPool(fs.max_workers)
        fs.default_block_size = S3FileSystem.DEFAULT_BLOCK_SIZE
        fs.default_cache_type = "bytes"
        fs.allow_bucket_creation = False
        fs.allow_bucket_deletion = False
        fs.s3_additional_kwargs = {}
        fs._intrans = False
        fs.version_aware = False
        fs.batch_size = None
        return fs

    @staticmethod
    def _file_object(key):
        # Build a listed file entry in the bucket named "bucket".
        return S3Object(
            init={"Key": key},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key=key,
        )

    @staticmethod
    def _barrier_dircache():
        # Build a DirCache that holds every reader of the entry cached first
        # until two threads have read it, so that both read before either
        # deletes.
        barrier = threading.Barrier(2, timeout=5)

        class BarrierDirCache(DirCache):
            first = None

            def __setitem__(self, key, value):
                if self.first is None:
                    self.first = key
                super().__setitem__(key, value)

            def __getitem__(self, item):
                value = super().__getitem__(item)
                if item == self.first:
                    barrier.wait()
                return value

        return BarrierDirCache()

    @staticmethod
    def _cache(fs, *entries, value=None):
        # Cache an entry for each description: ("buckets",), ("listing",
        # name, delimiter), or ("lookup", path) and ("lookups", path), the
        # lookup of an S3Path without and with lookup parameters. The value
        # defaults to a listing of one directory, an empty bucket listing, or
        # a directory entry of the path. The entries are stored as they are,
        # not compared with each other as fresh results are (GH-1525): the
        # lookups first, and then the listings under the keys of the cache,
        # since the default values do not agree with each other.
        cache = fs._listing_cache
        for kind, *args in entries:
            if kind in ("lookup", "lookups"):
                (path,) = args
                cache.put_lookup(
                    path,
                    TestS3FileSystem.LOOKUP_KWARGS if kind == "lookups" else {},
                    S3Object.directory(path.bucket, path.key) if value is None else value,
                )
        for kind, *args in entries:
            if kind == "buckets":
                cache.put_buckets([] if value is None else value)
            elif kind == "listing":
                fs.dircache[tuple(args)] = (
                    [S3Object.directory("bucket", "dir")] if value is None else value
                )

    @staticmethod
    def _cached(fs, entries):
        # The descriptions, as _cache() takes them, of the entries that the
        # listing cache holds.
        cache = fs._listing_cache

        def get(kind, *args):
            if kind == "buckets":
                return cache.get_buckets()
            if kind == "listing":
                return cache.get_listing(*args)
            return cache.get_lookup(
                args[0], TestS3FileSystem.LOOKUP_KWARGS if kind == "lookups" else {}
            )

        return [e for e in entries if get(*e) is not None]

    def test_collected_filesystem_cache_in_finalizers(self):
        # GH-1384: a finalizer that the cyclic garbage collector runs, as that
        # of an unclosed file, invalidates the cache of a filesystem collected
        # with it. CPython up to 3.14 clears the weak references to the
        # collected objects before it runs their finalizers, so the cache
        # must not reach its filesystem through one.
        remaining = []

        class Finalized:
            def __init__(self, fs):
                self.fs = fs
                self.cycle = self

            def __del__(self):
                self.fs.invalidate_cache("s3://bucket/key")
                remaining.append(self.fs._listing_cache.get_lookup(S3Path("bucket", "key"), {}))

        fs = self._make_fs()
        self._cache(fs, ("lookup", S3Path("bucket", "key")))
        enabled = gc.isenabled()
        gc.disable()
        try:
            Finalized(fs)
            del fs
            gc.collect()
        finally:
            if enabled:
                gc.enable()
        assert remaining == [None]

    @pytest.mark.usefixtures("isolated_aws_config")
    def test_get_client_compatible_with_s3fs(self):
        # Only constructs a boto3 client; no AWS access.
        fs = S3FileSystem(
            key="test_access_key",
            secret="test_secret_key",
            region_name="us-east-1",
            use_ssl=False,
            skip_instance_cache=True,
        )
        # use_ssl=False is honored (previously dropped by a truthiness check).
        assert fs.core.client.meta.endpoint_url.startswith("http://")
        assert pyathena.user_agent_extra in fs.core.client.meta.config.user_agent_extra

        fs = S3FileSystem(
            key="test_access_key",
            secret="test_secret_key",
            region_name="us-east-1",
            endpoint_url="http://localhost:9000",
            skip_instance_cache=True,
        )
        assert fs.core.client.meta.endpoint_url == "http://localhost:9000"

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            ({}, "DEFAULTKEY"),
            # s3fs names the boto3 profile_name argument "profile".
            ({"profile": "other"}, "OTHERKEY"),
            ({"profile_name": "other"}, "OTHERKEY"),
            ({"profile": "other", "profile_name": "default"}, "DEFAULTKEY"),
        ],
    )
    @pytest.mark.usefixtures("isolated_aws_config")
    def test_get_client_compatible_with_s3fs_profile(self, monkeypatch, tmp_path, kwargs, expected):
        # Only constructs a boto3 client from local profile files; no AWS access.
        config = tmp_path / "config"
        config.write_text("[default]\n[profile other]\n")
        credentials = tmp_path / "credentials"
        credentials.write_text(
            "[default]\naws_access_key_id = DEFAULTKEY\naws_secret_access_key = secret\n"
            "[other]\naws_access_key_id = OTHERKEY\naws_secret_access_key = secret\n"
        )
        monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
        monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials))

        fs = S3FileSystem(region_name="us-east-1", skip_instance_cache=True, **kwargs)
        assert fs.core.client._request_signer._credentials.access_key == expected

    def test_cached_object_is_not_a_listing_of_its_children(self):
        fs = self._make_fs()
        obj = self._file_object("key")
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, obj)
        fs.core.call.side_effect = FileNotFoundError

        assert fs.info("s3://bucket/key") == obj
        fs.core.call.assert_not_called()
        # A child path of a cached object entry is looked up with requests
        # (fsspec's implementation assumes every cache value is a listing and
        # raises TypeError here).
        assert not fs.exists("s3://bucket/key/child")
        assert fs.core.call.call_args_list[0] == mock.call(
            fs.core.client.head_object, Bucket="bucket", Key="key/child"
        )

    def test_info_uses_cached_listings(self):
        # GH-965: listings cached under (path, delimiter) answer info() and
        # exists() without HeadObject or ListObjectsV2 requests.
        fs = self._make_fs()
        fs.core.call.return_value = {
            "CommonPrefixes": [{"Prefix": "d/sub/"}],
            "Contents": [{"Key": "d/direct", "Size": 4, "ETag": '"etag"'}],
        }
        fs.ls("s3://bucket/d")
        fs.core.call.reset_mock()

        file = fs.info("s3://bucket/d/direct")
        assert (file.type, file.size, file.etag) == (S3ObjectType.S3_OBJECT_TYPE_FILE, 4, '"etag"')
        assert fs.isdir("s3://bucket/d/sub")
        with pytest.raises(FileNotFoundError):
            fs.info("s3://bucket/d/missing")
        assert not fs.exists("s3://bucket/d/missing")
        fs.core.call.assert_not_called()

    def test_info_prefers_listed_object_to_prefix_of_same_name(self):
        # A key that is both an object and a key prefix is an object, as the
        # uncached lookup with HeadObject finds.
        fs = self._make_fs()
        fs._listing_cache.put_listing(
            "bucket", "/", [S3Object.directory("bucket", "d"), self._file_object("d")]
        )

        assert fs.isfile("s3://bucket/d")
        fs.core.call.assert_not_called()

    def test_info_does_not_use_listing_of_path(self):
        # The listing of the path cannot tell whether an object of the same
        # name exists.
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/direct")])
        fs.core.call.return_value = {"ContentLength": 4}

        assert fs.isfile("s3://bucket/d")
        fs.core.call.assert_called_once_with(fs.core.client.head_object, Bucket="bucket", Key="d")

    @pytest.mark.parametrize(
        ("version_aware", "lookup"),
        [
            pytest.param(
                False, lambda fs: fs.exists("s3://bucket/d/key", refresh=True), id="exists"
            ),
            pytest.param(
                False,
                lambda fs: pytest.raises(
                    FileNotFoundError, fs.ls, "s3://bucket/d/key", refresh=True
                ),
                id="ls",
            ),
            # The listed entry has no version, so it is looked up again.
            pytest.param(True, lambda fs: fs.isfile("s3://bucket/d/key"), id="version_aware"),
        ],
    )
    def test_missing_object_drops_cached_parent_listing(self, version_aware, lookup):
        # A lookup that finds a listed object deleted is not contradicted by
        # the listing afterwards.
        fs = self._make_fs()
        fs.version_aware = version_aware
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/key")])

        def call(method, **kwargs):
            if method == fs.core.client.head_object:
                raise FileNotFoundError
            return {}

        fs.core.call.side_effect = call

        lookup(fs)
        assert fs._listing_cache.get_listing("bucket/d", "/") is None
        assert not fs.exists("s3://bucket/d/key")

    def test_refreshed_prefix_drops_cached_parent_listing(self):
        # A key prefix created after the parent was listed is not reported
        # missing by the listing after a refreshed lookup finds it.
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/key")])

        def call(method, **kwargs):
            if method == fs.core.client.head_object:
                raise FileNotFoundError
            return {"KeyCount": 1}

        fs.core.call.side_effect = call

        assert fs.isdir("s3://bucket/d/new") is False
        assert (
            fs.info("s3://bucket/d/new", refresh=True).type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        assert fs.isdir("s3://bucket/d/new")

    def test_missing_object_keeps_cached_parent_listing_without_it(self):
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/key")])
        fs.core.call.side_effect = FileNotFoundError

        assert not fs.exists("s3://bucket/d/other", refresh=True)
        # The listed key is still answered from the cached listing.
        fs.core.call.reset_mock()
        assert fs.exists("s3://bucket/d/key")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("version_aware", [False, True])
    def test_info_version_aware_heads_listed_file(self, version_aware):
        # Only in version-aware mode is a listed file looked up, since the
        # listed entry has no version to pin. GH-1529: the entry of a lookup
        # records the version that HeadObject reports in either mode.
        fs = self._make_fs()
        fs.version_aware = version_aware
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/direct")])
        fs.core.call.return_value = {"ContentLength": 4, "VersionId": "v1"}

        assert fs.info("s3://bucket/d/direct").version_id == ("v1" if version_aware else None)
        assert fs.info("s3://bucket/other").version_id == "v1"
        looked_up = ["d/direct", "other"] if version_aware else ["other"]
        assert fs.core.call.call_args_list == [
            mock.call(fs.core.client.head_object, Bucket="bucket", Key=key) for key in looked_up
        ]

    @pytest.mark.parametrize(
        ("path", "version_id", "reported", "name", "recorded"),
        [
            ("s3://bucket/d/key?versionId=v1", None, "v1", "bucket/d/key?versionId=v1", "v1"),
            ("s3://bucket/d/key", "v1", "v1", "bucket/d/key?versionId=v1", "v1"),
            ("s3://bucket/d/key?versionId=null", None, "null", "bucket/d/key", "null"),
            # Without a reported version, the requested one is recorded.
            ("s3://bucket/d/key?versionId=v1", None, None, "bucket/d/key?versionId=v1", "v1"),
            # The name comes from the request, the version from the response.
            ("s3://bucket/d/key?versionId=v1", None, "v2", "bucket/d/key?versionId=v1", "v2"),
        ],
        ids=["path-version", "version_id", "null-version", "unreported", "reported-first"],
    )
    def test_info_names_an_explicit_version(self, path, version_id, reported, name, recorded):
        # GH-1529: info() names an explicitly requested version other than
        # "null" as ls() and find() do, from the request; the entry of any
        # other lookup keeps the name of its key, though HeadObject reports a
        # version, and a lookup of the key afterwards is not named after it.
        # The reported version is recorded, or else the requested one.
        fs = self._make_fs()
        fs.core.call.return_value = {"ContentLength": 4, "VersionId": reported}

        actual = fs.info(path, version_id=version_id)
        assert (actual["name"], actual["version_id"]) == (name, recorded)
        if name != "bucket/d/key":
            assert fs.info("s3://bucket/d/key")["name"] == "bucket/d/key"

    def test_read_without_version_aware_is_not_pinned(self):
        # GH-1529: the entry records the version that HeadObject reports also
        # without version_aware, and the reads of a filesystem that is not
        # version-aware are still not pinned to it.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        sent = []

        def answer(name, request):
            # As the client receives the request.
            sent.append((name, request))
            if name == "head_object":
                return {"ContentLength": 2, "ETag": '"e"', "VersionId": "v1"}
            return {"Body": io.BytesIO(b"aa"), "ContentLength": 2, "ETag": '"e"'}

        answer_s3_requests(fs, answer)
        assert fs.info("s3://bucket/key")["version_id"] == "v1"
        with fs.open("s3://bucket/key", "rb") as f:
            assert f.read() == b"aa"
        gets = [request for name, request in sent if name == "get_object"]
        assert gets
        assert all("VersionId" not in request for request in gets)

    def test_exists_version_ignores_cached_parent_listing(self):
        # The listing describes the current versions, so a version missing
        # from it is looked up with HeadObject.
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/other")])
        fs.core.call.return_value = {"ContentLength": 4}

        assert fs.exists("s3://bucket/d/direct?versionId=v1")
        fs.core.call.assert_called_once_with(
            fs.core.client.head_object, Bucket="bucket", Key="d/direct", VersionId="v1"
        )

    def test_info_bucket_missing_from_bucket_listing(self):
        # GH-980: the bucket listing holds only the buckets of the caller.
        fs = self._make_fs()
        fs._listing_cache.put_buckets([S3Object.directory("mine")])
        fs.core.call.return_value = {}

        info = fs.info("s3://other-account-bucket")
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_BUCKET
        fs.core.call.assert_called_once_with(
            fs.core.client.head_bucket, Bucket="other-account-bucket"
        )
        fs.core.call.reset_mock()
        assert fs.isdir("s3://other-account-bucket")
        assert fs.isdir("s3://mine")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("path", ["", "/", "s3://", S3Object.root().to_path()])
    def test_info_root(self, path):
        fs = self._make_fs()

        info = fs.info(path)
        assert (info.name, info.type, info.size) == ("", S3ObjectType.S3_OBJECT_TYPE_DIRECTORY, 0)
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_BUCKET
        assert fs.isdir(path)
        assert not fs.isfile(path)
        assert fs.size(path) == 0
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("path", ["", "/", "s3://"])
    def test_invalidate_cache_root_drops_bucket_listing(self, path):
        fs = self._make_fs()
        entries = [("buckets",), ("lookup", S3Path("bucket"))]
        self._cache(fs, *entries)

        fs.invalidate_cache(path)
        assert self._cached(fs, entries) == [("lookup", S3Path("bucket"))]

    def test_exists_bucket_access_denied(self):
        # GH-980: HeadBucket answers 403 for a bucket that exists but that
        # the caller may not access.
        fs = self._make_fs()
        fs.core.call.side_effect = PermissionError

        assert fs.exists("s3://not-my-bucket")
        fs.makedirs("s3://not-my-bucket/prefix", exist_ok=True)
        assert (
            fs.core.call.call_args_list
            == [
                mock.call(fs.core.client.head_bucket, Bucket="not-my-bucket"),
            ]
            * 2
        )

    def test_invalidate_cache_drops_listings_of_path_and_parents(self):
        fs = self._make_fs()
        invalidated = [
            ("lookup", S3Path("bucket", "a/b/c.txt")),
            ("listing", "bucket/a/b", "/"),
            ("listing", "bucket/a/b", ""),
            ("listing", "bucket/a", "/"),
            ("listing", "bucket/a", ""),
            ("listing", "bucket", "/"),
            ("listing", "bucket", ""),
        ]
        kept = [("buckets",), ("listing", "bucket/a/x", "/")]
        self._cache(fs, *invalidated, *kept)

        fs.invalidate_cache("s3://bucket/a/b/c.txt")
        assert self._cached(fs, invalidated + kept) == kept

    @pytest.mark.parametrize(
        ("path", "cache_key"),
        [
            # The lookup of a version is invalidated whatever spelling of the
            # query named it.
            ("s3://bucket/a/c.txt?versionId=v1", S3Path("bucket", "a/c.txt", "v1")),
            (Path("bucket/a/c.txt?versionId=v1"), S3Path("bucket", "a/c.txt", "v1")),
            ("s3://bucket/a/c.txt?version_id=v1", S3Path("bucket", "a/c.txt", "v1")),
            # A directory marker object keeps the trailing slash before the query.
            ("s3://bucket/a/c.txt/?versionId=v1", S3Path("bucket", "a/c.txt/", "v1")),
            # GH-1469: a slash after the version ID belongs to it. (The ID of
            # the row it was, before a row that dropped the slash was removed.)
            pytest.param(
                "s3://bucket/a/c.txt?versionId=v1/",
                S3Path("bucket", "a/c.txt", "v1/"),
                id="s3://bucket/a/c.txt?versionId=v1/-cache_key5",
            ),
        ],
    )
    def test_invalidate_cache_version_drops_object_path(self, path, cache_key):
        fs = self._make_fs()
        invalidated = [
            ("lookup", cache_key),
            ("lookups", cache_key),
            ("lookup", S3Path("bucket", "a/c.txt")),
            ("listing", "bucket/a", "/"),
            ("listing", "bucket", "/"),
        ]
        # Other versions of the object do not change.
        kept = [("lookup", S3Path("bucket", "a/c.txt", "v2"))]
        self._cache(fs, *invalidated, *kept)
        fs.invalidate_cache(path)
        assert self._cached(fs, invalidated + kept) == kept

    def test_invalidate_cache_query_without_version(self):
        # GH-1491: without a version ID after it, the query is part of the
        # key, also in the spelling with the trailing slash, which named the
        # version "/" of a/c.txt and invalidated its lookup.
        fs = self._make_fs()
        cache_key = S3Path("bucket", "a/c.txt?versionId=")
        invalidated = [
            ("lookup", cache_key),
            ("lookups", cache_key),
            ("lookup", S3Path("bucket", "a/c.txt?versionId=/")),
            ("listing", "bucket/a", "/"),
            ("listing", "bucket", "/"),
        ]
        kept = [
            ("lookup", S3Path("bucket", "a/c.txt")),
            ("lookup", S3Path("bucket", "a/c.txt", "v2")),
        ]
        self._cache(fs, *invalidated, *kept)
        fs.invalidate_cache("s3://bucket/a/c.txt?versionId=/")
        assert self._cached(fs, invalidated + kept) == kept

    def test_invalidate_cache_version_ending_in_a_slash(self):
        # GH-1469: the path names the version v1/, whose slash is not one of
        # a directory, so the versions v1 and v1// stay cached. The version
        # v1 was invalidated too.
        fs = self._make_fs()
        versions = [("lookup", S3Path("bucket", "a/c.txt", v)) for v in ("v1", "v1/", "v1//")]
        self._cache(fs, *versions)
        fs.invalidate_cache("s3://bucket/a/c.txt?versionId=v1/")
        assert self._cached(fs, versions) == [versions[0], versions[2]]

    @pytest.mark.parametrize(
        ("path", "stripped", "parent"),
        [
            # GH-1469: the slashes that end a version ID are kept. They were
            # stripped, which named the version v1.
            ("s3://bucket/key?versionId=v1/", "bucket/key?versionId=v1/", "bucket"),
            ("s3a://bucket/a/key?versionId=x/y//", "bucket/a/key?versionId=x/y//", "bucket/a"),
            ("s3://bucket/a/key?versionId=x/y", "bucket/a/key?versionId=x/y", "bucket/a"),
            # A query that names no version without the slash is a key.
            ("s3://bucket/key?versionId=/", "bucket/key?versionId=", "bucket"),
            ("s3://bucket/dir//", "bucket/dir", "bucket"),
            # A version of a folder marker is in the directory of the marker.
            ("s3://bucket/a/dir/?versionId=v1", "bucket/a/dir/?versionId=v1", "bucket/a/dir"),
            ("s3://bucket/?versionId=v1", "bucket/?versionId=v1", "bucket"),
        ],
    )
    def test_strip_protocol_keeps_version_slashes(self, path, stripped, parent):
        assert S3FileSystem._strip_protocol(path) == stripped
        assert S3FileSystem._strip_protocol([path]) == [stripped]
        # The parent of a version is that of its object.
        assert S3FileSystem._parent(path) == parent

    def test_rm_file_version_invalidates_object_path(self):
        fs = self._make_fs()
        fs._listing_cache.put_lookup(S3Path("bucket", "a/c.txt"), {}, self._file_object("a/c.txt"))

        fs.rm_file("s3://bucket/a/c.txt?versionId=v1")
        fs.core.call.assert_called_once_with(
            fs.core.client.delete_object, Bucket="bucket", Key="a/c.txt", VersionId="v1"
        )

        # The deleted version was the only one: HeadObject and the prefix
        # listing find nothing, instead of the cached object answering.
        fs.core.call.side_effect = [FileNotFoundError("bucket/a/c.txt"), {}]
        assert not fs.exists("s3://bucket/a/c.txt")

    # GH-1372: also as the parameters of DeleteObject, which rm_file passes.
    @pytest.mark.parametrize("name", ["bucket", "key", "version_id", "Bucket", "Key", "VersionId"])
    def test_rm_file_path_kwargs(self, name):
        # The path gives these; rm_file() must not delete another version
        # than the one asked for.
        fs = self._make_fs()

        with pytest.raises(TypeError, match=f"multiple values for keyword argument '{name}'"):
            fs.rm_file("s3://bucket/a", **{name: "v1"})
        fs.core.call.assert_not_called()

    @staticmethod
    def _sent_delete_objects(fs):
        return sorted(
            (c.kwargs["Bucket"], c.kwargs["Delete"]["Objects"])
            for c in fs.core.call.call_args_list
            if c.args == (fs.core.client.delete_objects,)
        )

    def test_rm_paths_across_buckets(self):
        # GH-971: a list of paths was rejected, and every request went to the
        # bucket of one path.
        fs = self._make_fs()
        fs.core.call.return_value = {}

        fs.rm(["s3://b1/a", "s3://b2/b", "s3://b1/c"], ExpectedBucketOwner="111122223333")
        assert self._sent_delete_objects(fs) == [
            ("b1", [{"Key": "a"}, {"Key": "c"}]),
            ("b2", [{"Key": "b"}]),
        ]
        for c in fs.core.call.call_args_list:
            assert c.kwargs["ExpectedBucketOwner"] == "111122223333"
            assert c.kwargs["Delete"]["Quiet"] is True

    def test_rm_version(self):
        # GH-971: expand_path treated "?" in the version query as a wildcard.
        fs = self._make_fs()
        fs.core.call.return_value = {}
        fs._listing_cache.put_lookup(S3Path("bucket", "a.csv"), {}, self._file_object("a.csv"))

        fs.rm("s3://bucket/a.csv?versionId=v1", recursive=True)
        assert self._sent_delete_objects(fs) == [
            ("bucket", [{"Key": "a.csv", "VersionId": "v1"}]),
        ]
        assert fs._listing_cache.get_lookup(S3Path("bucket", "a.csv"), {}) is None

        fs.core.call.reset_mock()
        fs.rm(["s3://bucket/a.csv?versionId=v1", "s3://bucket/b.csv"])
        assert self._sent_delete_objects(fs) == [
            ("bucket", [{"Key": "a.csv", "VersionId": "v1"}, {"Key": "b.csv"}]),
        ]

    @pytest.mark.parametrize(
        "path",
        [
            "s3://bucket",
            "s3://bucket/",
            # expand_path strips the slashes to the bucket.
            "s3://bucket//",
            ["s3://bucket/a", "s3://bucket"],
        ],
    )
    def test_rm_bucket(self, path):
        fs = self._make_fs()
        fs.core.call.return_value = {}

        with pytest.raises(ValueError, match="Cannot delete the bucket"):
            fs.rm(path, recursive=True)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            ("info", ()),
            ("rm_file", ()),
            ("rm", ()),
            ("mv", ("s3://bucket/dst",)),
            ("expand_path", ()),
        ],
    )
    def test_bucket_path_with_version_is_rejected(self, method, args):
        # GH-1491: a version ID query is read only after a key. The bucket
        # path with a version was the bucket for info(), rm_file() returned
        # without a request, mv() moved nothing, and expand_path() returned
        # it.
        fs = self._make_fs()

        with pytest.raises(ValueError):  # noqa: PT011
            getattr(fs, method)("s3://bucket?versionId=v1", *args)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "deleted"),
        [
            # GH-1491: a query that names no version is part of the key, and
            # its "?" is no glob character, which also deleted keyXversionId=.
            ("s3://bucket/key?versionId=", ("key?versionId=", None)),
            # Also with a trailing slash, which named the version "/" of key.
            ("s3://bucket/key?versionId=/", ("key?versionId=", None)),
            # A version ID that ends in a slash names that version.
            ("s3://bucket/key?versionId=v1/", ("key", "v1/")),
            # The key "/" may have a version, which was rejected as the bucket.
            ("s3://bucket//?versionId=v1", ("/", "v1")),
        ],
    )
    def test_rm_version_query_shape(self, path, deleted):
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"/", "key", "key?versionId=", "keyXversionId="})

        fs.rm(path)
        assert s3_request_targets(requests) == [("delete_objects", *deleted)]

    @pytest.mark.parametrize(
        ("path", "copied"),
        [
            # GH-1491: as with rm(), the query that names no version is part
            # of the key; both keys were moved into dst/.
            ("s3://bucket/key?versionId=", ("key?versionId=", None)),
            ("s3://bucket/key?versionId=/", ("key?versionId=", None)),
            # The key "/" may have a version.
            ("s3://bucket//?versionId=v1", ("/", "v1")),
        ],
    )
    def test_mv_version_query_shape(self, path, copied):
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"/", "key?versionId=", "keyXversionId="})

        fs.mv(path, "s3://bucket/dst")
        assert s3_copy_targets(requests) == [(*copied, "dst")]
        assert [t for t in s3_request_targets(requests) if t[0] == "delete_objects"] == [
            ("delete_objects", *copied)
        ]
        assert "keyXversionId=" in store

    def test_rm_errors(self):
        # GH-971: S3 reports the objects it could not delete in a successful
        # response, which rm() ignored.
        fs = self._make_fs()
        fs.core.call.return_value = {
            "Errors": [{"Key": "locked", "Code": "AccessDenied", "Message": "Access Denied"}]
        }
        with pytest.raises(OSError, match=r"bucket/locked \(AccessDenied: Access Denied\)"):
            fs.rm("s3://bucket/locked")

        fs.core.call.return_value = {
            "Errors": [
                {"Key": "locked", "Code": "AccessDenied", "Message": "Access Denied"},
                {"Key": "a", "VersionId": "v1", "Code": "InternalError", "Message": "Error"},
            ]
        }
        fs._listing_cache.put_lookup(S3Path("bucket", "b"), {}, self._file_object("b"))

        with pytest.raises(OSError, match="Failed to delete objects: ") as exc_info:
            fs.rm(["s3://bucket/locked", "s3://bucket/a?versionId=v1", "s3://bucket/b"])
        assert str(exc_info.value) == (
            "Failed to delete objects: "
            "bucket/a?versionId=v1 (InternalError: Error), "
            "bucket/locked (AccessDenied: Access Denied)"
        )
        # The deleted object is not left in the cache.
        assert fs._listing_cache.get_lookup(S3Path("bucket", "b"), {}) is None

    @pytest.mark.parametrize("name", ["Bucket", "Delete"])
    def test_rm_request_target_kwargs(self, name):
        fs = self._make_fs()

        with pytest.raises(TypeError, match=f"unexpected keyword argument '{name}'"):
            fs.rm("s3://bucket/a", **{name: "other"})
        fs.core.call.assert_not_called()

    def test_rm_request_error_keeps_errors(self):
        fs = self._make_fs()

        def call(method, **request):
            if request["Bucket"] == "b1":
                raise PermissionError("Access Denied")
            return {"Errors": [{"Key": "b", "Code": "AccessDenied", "Message": "Access Denied"}]}

        fs.core.call.side_effect = call
        with pytest.raises(PermissionError, match="Access Denied") as exc_info:
            fs.rm(["s3://b1/a", "s3://b2/b"])
        assert exc_info.value.__notes__ == [
            "Failed to delete objects: b2/b (AccessDenied: Access Denied)"
        ]

    @pytest.mark.skipif(
        threading.current_thread() is not threading.main_thread(),
        reason="SIGINT interrupts the main thread.",
    )
    @pytest.mark.parametrize("operation", ["rm", "clear_multipart_uploads"])
    def test_interrupted_operation_cancels_queued_requests(self, operation):
        # GH-1332 (B3): an interrupt of rm() or clear_multipart_uploads(),
        # which run every request also after one failed, cancels the requests
        # that have not started. The queued requests used to be sent after
        # the interrupt.
        fs = self._make_fs()
        fs.max_workers = 1
        started = threading.Event()
        requested = []

        def call(method, **request):
            requested.append(request["Bucket"] if operation == "rm" else request["UploadId"])
            started.set()
            time.sleep(0.2)
            return {}

        fs.core.call.side_effect = call
        if operation == "rm":
            run = functools.partial(fs.rm, ["s3://b1/a", "s3://b2/b"])
        else:
            fs.list_multipart_uploads = mock.MagicMock(
                return_value=[
                    S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": u})
                    for u in ("u1", "u2")
                ]
            )
            run = functools.partial(fs.clear_multipart_uploads, "s3://bucket/")
        try:
            with sigint_when(started.is_set), pytest.raises(KeyboardInterrupt):
                run()
        finally:
            shutdown_bounded(fs._request_pool)
        assert len(requested) == 1

    def test_clear_multipart_uploads_raises_first_failure(self):
        # GH-1332: the error raised is the first abort failure, other than an
        # upload that no longer exists, in the order the aborts ended.
        fs = self._make_fs()
        fs.max_workers = 3
        recorded = {u: threading.Event() for u in ("gone", "late", "early")}
        record = _S3Batch._record

        def recording(batch, future, error):
            record(batch, future, error)
            if error is not None:
                recorded[str(error)].set()

        def abort_multipart_upload(upload):
            # "gone" ends first, then "early", then "late".
            name = upload.upload_id
            if name == "early":
                assert recorded["gone"].wait(EVENT_TIMEOUT)
            if name == "late":
                assert recorded["early"].wait(EVENT_TIMEOUT)
            if name == "gone":
                error = botocore.exceptions.ClientError(
                    {"Error": {"Code": "NoSuchUpload", "Message": name}}, "AbortMultipartUpload"
                )
                raise FileNotFoundError(name) from error
            raise PermissionError(name)

        fs.core.abort_multipart_upload = abort_multipart_upload
        fs.list_multipart_uploads = mock.MagicMock(
            return_value=[
                S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": u})
                for u in ("gone", "late", "early")
            ]
        )
        with (
            mock.patch.object(_S3Batch, "_record", recording),
            pytest.raises(PermissionError, match="early"),
        ):
            fs.clear_multipart_uploads("s3://bucket/")

    def test_rm_requests_invalidate_shared_parent(self):
        # The request threads invalidate the shared parent "bucket/dir" at
        # once. DirCache.pop() reads before it deletes, so the second delete
        # raised KeyError when both threads had read the entry.
        fs = self._make_fs()
        fs.core.call.return_value = {}
        fs.dircache = self._barrier_dircache()
        entry = ("lookup", S3Path("bucket", "dir"))
        self._cache(fs, entry)

        with mock.patch.object(S3DeleteBatch, "MAX_KEYS", 1):
            fs.rm(["s3://bucket/dir/a", "s3://bucket/dir/b"])
        assert fs.core.call.call_count == 2
        assert self._cached(fs, [entry]) == []

    @pytest.mark.parametrize(
        ("entry", "read"),
        [
            (("lookup", S3Path("bucket")), lambda fs: fs.info("s3://bucket")),
            (("lookup", S3Path("bucket", "key")), lambda fs: fs.info("s3://bucket/key")),
            # The object is looked up after an empty listing of the path.
            (
                ("lookup", S3Path("bucket", "key")),
                lambda fs: fs.ls("s3://bucket/key", detail=True)[0],
            ),
            (("buckets",), lambda fs: fs.ls("s3://", detail=True)),
            (("listing", "bucket/dir", "/"), lambda fs: fs.ls("s3://bucket/dir", detail=True)),
        ],
        ids=["info-bucket", "info-object", "ls-object", "ls-buckets", "ls-dir"],
    )
    def test_cache_read_with_concurrent_invalidation(self, entry, read):
        # Another thread invalidates the entry right after this thread looks
        # it up. Checking the key and then reading it raised KeyError.
        class InvalidatingDirCache(DirCache):
            cached = None

            def __setitem__(self, key, value):
                self.cached = key
                super().__setitem__(key, value)

            def __getitem__(self, item):
                value = super().__getitem__(item)
                if item == self.cached:
                    self._cache.pop(item, None)
                return value

        fs = self._make_fs()
        fs.dircache = InvalidatingDirCache()
        kind, *args = entry
        if kind in ("buckets", "listing"):
            cached = [self._file_object("dir/a")]
        elif args[0].key is None:
            cached = S3Object.directory("bucket")
        else:
            cached = self._file_object("key")
        self._cache(fs, entry, value=cached)
        fs.core.call.return_value = {}

        assert read(fs) == cached
        methods = [c.args[0] for c in fs.core.call.call_args_list]
        assert fs.core.client.head_bucket not in methods
        assert fs.core.client.head_object not in methods

    @pytest.mark.parametrize(
        ("key", "call", "evict"),
        [
            pytest.param(
                ("lookup", S3Path("bucket")),
                {"side_effect": FileNotFoundError("bucket")},
                lambda fs: fs.exists("s3://bucket", refresh=True),
                id="bucket-call0-<lambda>",
            ),
            pytest.param(
                ("lookup", S3Path("bucket", "key")),
                {"side_effect": FileNotFoundError("bucket/key")},
                lambda fs: fs.exists("s3://bucket/key", refresh=True),
                id="bucket/key-call1-<lambda>",
            ),
            (
                ("listing", "bucket/dir", "/"),
                {"return_value": {}},
                lambda fs: fs.ls("s3://bucket/dir", refresh=True),
            ),
        ],
    )
    def test_cache_eviction_with_concurrent_invalidation(self, key, call, evict):
        # Two threads evict the same entry at once. DirCache.pop() reads
        # before it deletes, so the second delete raised KeyError when both
        # threads had read the entry.
        fs = self._make_fs()
        fs.core.call.configure_mock(**call)
        fs.dircache = self._barrier_dircache()
        self._cache(fs, key)

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(evict, fs) for _ in range(2)]
            for future in futures:
                future.result()
        assert self._cached(fs, [key]) == []

    def test_rm_request_error_invalidates_cache(self):
        fs = self._make_fs()
        fs.core.call.side_effect = PermissionError("Access Denied")
        fs._listing_cache.put_lookup(S3Path("bucket", "a"), {}, self._file_object("a"))

        with pytest.raises(PermissionError, match="Access Denied"):
            fs.rm("s3://bucket/a")
        assert fs._listing_cache.get_lookup(S3Path("bucket", "a"), {}) is None

    @staticmethod
    def _denied(request):
        # Answer a request as S3 answers one that is denied, or as the
        # filesystem sees one whose response was lost.
        raise PermissionError("Access Denied")

    @staticmethod
    def _discard_file(fs, path):
        # Discard a write whose multipart upload has started. A failed abort
        # is retried with one that succeeds, and the discarded file is closed,
        # so that the collected file does not raise.
        f = fs.open(path, "wb", block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE)
        f.write(b"a" * S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE)
        try:
            f.discard()
        finally:
            with mock.patch.object(fs.core, "call", return_value={}):
                f.discard()
            with contextlib.suppress(S3WriteStateError):
                f.close()

    @staticmethod
    def _write_file(fs, path, mode, size, **kwargs):
        with fs.open(path, mode, block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE, **kwargs) as f:
            f.write(b"a" * size)

    @pytest.mark.parametrize(
        ("write", "requests_kwargs"),
        [
            pytest.param(
                lambda fs: fs.touch("s3://bucket/d/key"),
                {"responses": {"put_object": _denied}},
                id="touch",
            ),
            pytest.param(
                lambda fs: fs.pipe_file("s3://bucket/d/key", b"aa"),
                {"responses": {"put_object": _denied}},
                id="pipe_file",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(fs, "s3://bucket/d/key", "wb", 2),
                {"responses": {"put_object": _denied}},
                id="commit",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(
                    fs, "s3://bucket/d/key", "wb", S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1
                ),
                {"responses": {"complete_multipart_upload": _denied}},
                id="commit_multipart",
            ),
            pytest.param(
                lambda fs: fs.rm_file("s3://bucket/d/key"),
                {"responses": {"delete_object": _denied}},
                id="rm_file",
            ),
            pytest.param(
                lambda fs: fs.setxattr("s3://bucket/d/key", a="1"),
                {"responses": {"copy_object": _denied}},
                id="setxattr",
            ),
            # A 412 of a write that must not replace an object shows that an
            # object exists, which the lookup before the write did not find.
            pytest.param(
                lambda fs: fs.pipe_file("s3://bucket/d/key", b"aa", mode="create"),
                {"precondition_failed": True, "exists": False},
                id="pipe_file_create",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(fs, "s3://bucket/d/key", "xb", 2),
                {"precondition_failed": True, "exists": False},
                id="commit_create",
            ),
        ],
    )
    def test_failed_write_invalidates_cache(self, write, requests_kwargs):
        # GH-1523: a write that fails may have changed the object, as when
        # its response is lost, so the next lookup does not answer from the
        # listing cached before it.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        requests = self._record_requests(fs, **requests_kwargs)
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/other")])

        with pytest.raises((PermissionError, FileExistsError)):
            write(fs)
        requests.clear()
        fs.exists("s3://bucket/d/key")
        assert requests[0][0] == "head_object"

    @pytest.mark.parametrize(
        ("case", "error"),
        [
            ("part_failed", PermissionError),
            ("stopped", CancelledError),
            ("stopped_multipart", CancelledError),
            ("refused", S3WriteStateError),
            ("refused_retry", S3WriteStateError),
        ],
    )
    def test_unsent_commit_keeps_cache(self, case, error):
        # GH-1562: a commit that ends before its request is sent, as when a
        # part fails, a stop scope is stopped, or the write was discarded or
        # failed before, leaves the object as it was, so the cached listing
        # still answers. A refused retry does not invalidate again for the
        # request of an earlier attempt.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        # The deferred file joins the transaction of fsspec, which
        # __init__() would set up.
        fs._transaction = None
        failing = {"part_failed": "upload_part", "refused_retry": "put_object"}.get(case)
        requests = self._record_requests(fs, responses={failing: self._denied} if failing else None)
        path = "s3://bucket/d/key"
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file = None
        if case != "part_failed":
            file = fs.open(path, "wb", block_size=block_size, autocommit=False)
            file.write(b"a" * (block_size + 1 if case == "stopped_multipart" else 2))
            file.close()
            if case == "refused":
                file.discard()
            elif case == "refused_retry":
                with pytest.raises(PermissionError):
                    file.commit()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/other")])

        def commit():
            if file is None:
                self._write_file(fs, path, "wb", block_size + 1)
            elif case.startswith("stopped"):
                stopped = threading.Event()
                stopped.set()
                with stop_retries_on(stopped):
                    file.commit()
            else:
                file.commit()

        with pytest.raises(error):
            commit()
        requests.clear()
        assert not fs.exists(path)
        assert requests == []

    def test_commit_retry_after_interrupted_invalidation(self):
        # GH-1562: an interrupt that stops the invalidation after a commit
        # leaves it to the next commit, which returns the result of the
        # committed request without sending another and then invalidates.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._transaction = None
        requests = self._record_requests(fs)
        path = "s3://bucket/d/key"
        file = fs.open(
            path, "wb", block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE, autocommit=False
        )
        file.write(b"aa")
        file.close()
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/other")])
        invalidate = fs._invalidate
        calls = []

        def interrupt_once(path):
            calls.append(path)
            if len(calls) == 1:
                raise KeyboardInterrupt
            invalidate(path)

        with mock.patch.object(fs, "_invalidate", side_effect=interrupt_once):
            with pytest.raises(KeyboardInterrupt):
                file.commit()
            file.commit()

        assert [name for name, _ in requests].count("put_object") == 1
        requests.clear()
        assert fs.exists(path)
        assert [name for name, _ in requests] == ["head_object"]

    @staticmethod
    def _looked_up_file(key, etag='"e"'):
        # A file entry of 2 bytes in the bucket named "bucket", as HeadObject
        # describes it.
        return S3Object(
            init={"ContentLength": 2, "ETag": etag},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key=key,
        )

    @staticmethod
    def _missing(request):
        # Answer a request as S3 answers one for a missing object.
        raise s3_client_error("NoSuchKey", 404)

    @staticmethod
    def _precondition_failed(request):
        # Answer a read as S3 answers one whose IfMatch names another ETag.
        raise s3_client_error("PreconditionFailed", 412)

    @staticmethod
    def _read_file(fs, path, **kwargs):
        with fs.open(path, "rb", **kwargs) as f:
            return f.read()

    @staticmethod
    def _get_file(fs, path):
        outfile = io.BytesIO()
        fs.get_file(path, outfile)
        return outfile.getvalue()

    @pytest.mark.parametrize(
        ("request_object", "operation"),
        [
            pytest.param(lambda fs: fs.cat_file("s3://bucket/d/key"), "get_object", id="cat_file"),
            pytest.param(
                lambda fs: TestS3FileSystem._read_file(fs, "s3://bucket/d/key"),
                "get_object",
                id="read",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._get_file(fs, "s3://bucket/d/key"),
                "get_object",
                id="get_file",
            ),
            pytest.param(lambda fs: fs.metadata("s3://bucket/d/key"), "head_object", id="metadata"),
            pytest.param(
                lambda fs: fs.put_tags("s3://bucket/d/key", {"a": "1"}, mode="m"),
                "get_object_tagging",
                id="put_tags_merge",
            ),
            pytest.param(
                lambda fs: fs.get_tags("s3://bucket/d/key"), "get_object_tagging", id="get_tags"
            ),
            pytest.param(
                lambda fs: fs.put_tags("s3://bucket/d/key", {"a": "1"}),
                "put_object_tagging",
                id="put_tags",
            ),
            pytest.param(
                lambda fs: fs.chmod("s3://bucket/d/key", "private"),
                "put_object_acl",
                id="chmod",
            ),
            pytest.param(
                lambda fs: fs.cp_file("s3://bucket/d/key", "s3://bucket/dst"),
                "copy_object",
                id="cp_file_source",
            ),
        ],
    )
    def test_request_finding_object_missing_evicts_it(self, request_object, operation):
        # GH-1523: a request that finds the object missing evicts the entry
        # cached for it, so that exists() does not keep answering True.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._listing_cache.put_lookup(S3Path("bucket", "d/key"), {}, self._looked_up_file("d/key"))
        self._record_requests(fs, exists=False, responses={operation: self._missing})

        with pytest.raises(FileNotFoundError):
            request_object(fs)
        assert not fs.exists("s3://bucket/d/key")

    @pytest.mark.parametrize(
        ("request_bucket", "operation", "bucket_name", "exists"),
        [
            pytest.param(
                lambda fs: fs.exists("s3://bucket", refresh=True),
                "head_bucket",
                None,
                True,
                id="head_bucket",
            ),
            # The S3 Express session of an access point names the bucket.
            pytest.param(
                lambda fs: fs.exists("s3://bucket-other", refresh=True),
                "head_bucket",
                "bucket",
                True,
                id="head_bucket_named",
            ),
            pytest.param(
                lambda fs: fs.ls("s3://bucket", refresh=True),
                "list_objects_v2",
                "bucket",
                True,
                id="ls",
            ),
            pytest.param(
                lambda fs: fs.find("s3://bucket", refresh=True),
                "list_objects_v2",
                "bucket",
                True,
                id="find",
            ),
            # The lookup of a key outside the cached listings finds no object,
            # and the listing of its prefix finds the bucket missing.
            pytest.param(
                lambda fs: fs.info("s3://bucket/new/key"),
                "list_objects_v2",
                "bucket",
                False,
                id="info",
            ),
            # The S3 Express session that signing HeadObject creates for a
            # directory bucket; a version is not probed as a key prefix.
            pytest.param(
                lambda fs: fs.info("s3://bucket/d/key?versionId=v1"),
                "head_object",
                "bucket",
                True,
                id="head_object",
            ),
            pytest.param(
                lambda fs: fs.object_version_info("s3://bucket/d"),
                "list_object_versions",
                "bucket",
                True,
                id="object_version_info",
            ),
            pytest.param(
                lambda fs: fs.list_multipart_uploads("s3://bucket"),
                "list_multipart_uploads",
                "bucket",
                True,
                id="list_multipart_uploads",
            ),
            # Without the bucket in the error, the bucket of the path.
            pytest.param(
                lambda fs: fs.cat_file("s3://bucket/d/key"),
                "get_object",
                None,
                True,
                id="cat_file",
            ),
            pytest.param(
                lambda fs: fs.pipe_file("s3://bucket/new", b"aa"),
                "put_object",
                "bucket",
                True,
                id="pipe_file",
            ),
            pytest.param(
                lambda fs: fs.touch("s3://bucket/new"), "put_object", "bucket", True, id="touch"
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(fs, "s3://bucket/new", "wb", 2),
                "put_object",
                "bucket",
                True,
                id="commit",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(
                    fs, "s3://bucket/new", "wb", S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1
                ),
                "create_multipart_upload",
                "bucket",
                True,
                id="commit_multipart",
            ),
            # With one worker, the failed part is raised when the next part
            # waits, before the commit.
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(
                    fs,
                    "s3://bucket/new",
                    "wb",
                    3 * S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                    max_workers=1,
                ),
                "upload_part",
                "bucket",
                True,
                id="upload_part",
            ),
            # The append copies the existing object in parts, and the failed
            # copy is raised when the next copy waits.
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(
                    fs, "s3://bucket/d/key", "ab", 1, max_workers=1
                ),
                "upload_part_copy",
                "bucket",
                True,
                id="append",
            ),
            pytest.param(
                lambda fs: fs.rm_file("s3://bucket/new"),
                "delete_object",
                "bucket",
                True,
                id="rm_file",
            ),
            pytest.param(
                lambda fs: fs.rm("s3://bucket/new"), "delete_objects", "bucket", True, id="rm"
            ),
            pytest.param(
                lambda fs: fs.setxattr("s3://bucket/new", a="1"),
                "copy_object",
                "bucket",
                True,
                id="setxattr",
            ),
            pytest.param(
                lambda fs: fs.chmod("s3://bucket", "private"),
                "put_bucket_acl",
                "bucket",
                True,
                id="chmod_bucket",
            ),
            # Signing for a directory bucket can create an S3 Express session.
            pytest.param(
                lambda fs: fs.sign("s3://bucket/d/key"),
                "generate_presigned_url",
                "bucket",
                True,
                id="sign",
            ),
            pytest.param(
                lambda fs: fs.clear_multipart_uploads("s3://bucket"),
                "abort_multipart_upload",
                "bucket",
                True,
                id="clear_multipart_uploads",
            ),
            pytest.param(
                lambda fs: TestS3FileSystem._discard_file(fs, "s3://bucket/new"),
                "abort_multipart_upload",
                "bucket",
                True,
                id="discard",
            ),
            # A copy addresses two buckets, and the error names the missing one.
            pytest.param(
                lambda fs: fs.cp_file("s3://bucket/d/key", "s3://other/new"),
                "copy_object",
                "bucket",
                True,
                id="cp_file_source",
            ),
            pytest.param(
                lambda fs: fs.cp_file("s3://other/key", "s3://bucket/new"),
                "copy_object",
                "bucket",
                True,
                id="cp_file_destination",
            ),
        ],
    )
    def test_request_finding_bucket_missing_evicts_bucket(
        self, request_bucket, operation, bucket_name, exists
    ):
        # GH-1492: a request that finds the bucket missing evicts every entry
        # cached of the bucket, so that exists() below it does not keep
        # answering True from the cache. The entries of other buckets stay.
        fs = self._make_fs()
        fs.default_cache_type = "none"

        def missing(request):
            if operation == "head_bucket" and bucket_name is None:
                raise s3_client_error("404", 404)
            raise s3_client_error("NoSuchBucket", 404, bucket_name=bucket_name)

        responses = {operation: missing}
        if operation == "abort_multipart_upload":
            responses["list_multipart_uploads"] = lambda request: {
                "Bucket": "bucket",
                "Uploads": [{"Key": "new", "UploadId": "uploadid"}],
            }
        if operation == "upload_part_copy":
            fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
            responses["head_object"] = lambda request: {
                "ContentLength": 3 * S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                "ETag": '"e"',
            }
        requests = self._record_requests(fs, exists=exists, responses=responses)
        bucket_entries = [
            ("lookup", S3Path("bucket")),
            ("lookups", S3Path("bucket")),
            ("listing", "bucket", "/"),
            ("lookups", S3Path("bucket", "d/key")),
            ("listing", "bucket/d", "/"),
            ("listing", "bucket/d", ""),
        ]
        other_entries = [
            ("lookup", S3Path("bucket-other", "d/key")),
            ("listing", "bucket-other/d", "/"),
        ]
        self._cache(fs, *bucket_entries, *other_entries)
        # The files that the copies look up, stored as they are, as _cache()
        # stores the entries above (a lookup would evict the listings that
        # do not list it).
        files = [("lookup", S3Path("bucket", "d/key")), ("lookup", S3Path("other", "key"))]
        for _, path in files:
            fs.dircache[path.name] = S3Object(
                init={"ContentLength": 2, "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket=path.bucket,
                key=path.key,
            )

        if operation == "head_bucket":
            assert request_bucket(fs) is False
        else:
            with pytest.raises(FileNotFoundError) as e:
                request_bucket(fs)
            # The error of S3 is raised as it is, except by info() of a
            # version, which raises its own for a missing version.
            if operation == "head_object":
                assert S3ClientError.code_of(e.value) is None
                assert str(e.value) == "bucket/d/key?versionId=v1"
            else:
                assert S3ClientError.code_of(e.value) == "NoSuchBucket"
        assert operation in [name for name, _ in requests]
        assert self._cached(fs, bucket_entries + files + other_entries) == [
            files[1],
            *other_entries,
        ]

    def test_write_after_failed_part_finding_bucket_missing_evicts_bucket(self):
        # GH-1492: a part that finds the bucket missing after write() has
        # returned is raised by the next write(), which evicts the bucket.
        fs = self._make_fs()
        fs.default_cache_type = "none"

        def upload_part(request):
            raise s3_client_error("NoSuchBucket", 404, bucket_name="bucket")

        self._record_requests(fs, responses={"upload_part": upload_part})
        entries = [("lookup", S3Path("bucket")), ("listing", "bucket/d", "/")]
        self._cache(fs, *entries)
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        f = fs.open("s3://bucket/new", "wb", block_size=block_size, max_workers=1)
        f.write(b"a" * block_size)
        # Wait until the part has failed, without evicting anything.
        with contextlib.suppress(FileNotFoundError):
            f._session.wait_ready()

        with pytest.raises(FileNotFoundError):
            f.write(b"b")
        assert self._cached(fs, entries) == []

    def test_copy_finding_unnamed_bucket_missing_evicts_both_buckets(self):
        # GH-1492: a NoSuchBucket that names no bucket, as some S3-compatible
        # services answer, can be the source or the destination of a copy,
        # so the entries of both buckets are evicted.
        fs = self._make_fs()

        def copy_object(request):
            raise s3_client_error("NoSuchBucket", 404)

        self._record_requests(fs, responses={"copy_object": copy_object})
        entries = [("lookup", S3Path("src")), ("lookup", S3Path("dst"))]
        others = [("lookup", S3Path("bucket-other"))]
        self._cache(fs, *entries, *others)
        fs._listing_cache.put_lookup(
            S3Path("src", "key"),
            {},
            S3Object(
                init={"ContentLength": 2},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="src",
                key="key",
            ),
        )

        with pytest.raises(FileNotFoundError):
            fs.cp_file("s3://src/key", "s3://dst/new")
        assert self._cached(fs, entries + others) == others

    @pytest.mark.parametrize(
        ("size", "version_id", "copy_kwargs", "lookup_kwargs"),
        [
            pytest.param(4, None, {}, {}, id="single_request"),
            pytest.param(4, "v2", {}, {}, id="single_request_version"),
            pytest.param(
                S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 2, "v2", {}, {}, id="multipart_version"
            ),
            # The parameters of the copy source are those of its lookup.
            pytest.param(
                S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 2,
                None,
                {"ExpectedSourceBucketOwner": "1" * 12},
                {"ExpectedBucketOwner": "1" * 12},
                id="multipart_parameters",
            ),
        ],
    )
    def test_multipart_copy_caches_lookup_of_its_source(
        self, size, version_id, copy_kwargs, lookup_kwargs
    ):
        # GH-1639: the HeadObject of a multipart copy is a fresh lookup of the
        # source, which another client has overwritten since it was cached.
        # It answers the lookups of the path as given, also if the plan pins
        # the version that HeadObject reported, and evicts the listing that
        # shows the old object.
        fs = self._make_fs()
        current = {"ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1, "ETag": '"old"'}
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: dict(current),
                "list_objects_v2": lambda request: {
                    "Contents": [
                        {"Key": "src", "Size": current["ContentLength"], "ETag": current["ETag"]}
                    ]
                },
            },
        )
        fs.ls("s3://bucket")
        fs.info("s3://bucket/src", **lookup_kwargs)
        current.update({"ContentLength": size, "ETag": '"new"'})
        if version_id:
            current["VersionId"] = version_id

        fs.cp_file(
            "s3://bucket/src",
            "s3://other/dst",
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
            **copy_kwargs,
        )
        requests.clear()
        info = fs.info("s3://bucket/src", **lookup_kwargs)
        assert (info.size, info.etag, info.version_id) == (size, '"new"', version_id)
        assert requests == []
        assert [f.size for f in fs.ls("s3://bucket", detail=True)] == [size]

    @pytest.mark.parametrize(
        ("size", "failing", "copy_kwargs"),
        [
            pytest.param(
                S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 2, "upload_part_copy", {}, id="multipart"
            ),
            # Only a condition of the caller fails a single CopyObject request.
            pytest.param(4, "copy_object", {"CopySourceIfMatch": '"e"'}, id="single_request"),
        ],
    )
    def test_multipart_copy_of_replaced_source_evicts_its_lookup(self, size, failing, copy_kwargs):
        # GH-1639: another client replaces the source after the HeadObject of
        # the plan, whose cached result the failed copy contradicts.
        fs = self._make_fs()
        current = {"ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1, "ETag": '"e"'}

        def replaced(request):
            current.update({"ContentLength": 3, "ETag": '"new"'})
            raise s3_client_error("PreconditionFailed", 412, "x-amz-copy-source-If-Match")

        self._record_requests(
            fs, responses={"head_object": lambda request: dict(current), failing: replaced}
        )
        fs.info("s3://bucket/src")
        current["ContentLength"] = size

        with pytest.raises(OSError, match="The message of the error"):
            fs.cp_file(
                "s3://bucket/src",
                "s3://other/dst",
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
                **copy_kwargs,
            )
        assert fs.info("s3://bucket/src").etag == '"new"'

    def test_multipart_copy_lookup_overtaken_by_a_write_is_not_cached(self):
        # GH-1639: the source is written through the filesystem while the copy
        # is planned, so the result of its HeadObject may predate the write.
        fs = self._make_fs()
        size = S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1
        sent = []

        def head_object(request):
            sent.append(request)
            if len(sent) == 2:
                # The HeadObject of the plan.
                fs.pipe_file("s3://bucket/src", b"new")
            return {"ContentLength": size if len(sent) <= 2 else 3, "ETag": '"e"'}

        self._record_requests(fs, responses={"head_object": head_object})
        fs.cp_file(
            "s3://bucket/src",
            "s3://other/dst",
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )
        assert fs.info("s3://bucket/src").size == 3

    def test_copy_failing_on_missing_upload_keeps_source_cache(self):
        # NoSuchUpload, of a multipart copy whose upload was aborted, says
        # nothing about the source, whose cached entry stays.
        fs = self._make_fs()
        source = S3Object(
            init={"ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="src",
        )
        fs._listing_cache.put_lookup(S3Path("bucket", "src"), {}, source)

        def upload_part_copy(request):
            raise s3_client_error("NoSuchUpload", 404)

        requests = self._record_requests(
            fs,
            responses={
                # The HeadObject of the copy plan.
                "head_object": lambda request: {
                    "ContentLength": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1,
                    "ETag": '"e"',
                },
                "upload_part_copy": upload_part_copy,
            },
        )

        with pytest.raises(FileNotFoundError):
            fs.cp_file(
                "s3://bucket/src",
                "s3://bucket/dst",
                # Copy without reading the metadata, tags and annotations of
                # the source.
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        assert "upload_part_copy" in [name for name, _ in requests]
        requests.clear()
        assert fs.exists("s3://bucket/src")
        assert requests == []

    def test_local_error_keeps_cache(self):
        # A FileNotFoundError that S3 did not return, such as one of a
        # missing credential file, says nothing about the object.
        fs = self._make_fs()
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, self._looked_up_file("key"))

        def get_object(request):
            raise FileNotFoundError("token")

        requests = self._record_requests(fs, responses={"get_object": get_object})

        with pytest.raises(FileNotFoundError, match="token"):
            fs.cat_file("s3://bucket/key")
        requests.clear()
        assert fs.exists("s3://bucket/key")
        assert requests == []

    @pytest.mark.parametrize("read", [_read_file, _get_file], ids=["read", "get_file"])
    def test_read_failing_on_cached_etag_evicts_it(self, read):
        # GH-1523: a read conditioned on the ETag of a cached entry failed
        # with 412 on every later open after another client replaced the
        # object, until the entry expired.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._listing_cache.put_lookup(
            S3Path("bucket", "key"), {}, self._looked_up_file("key", '"old"')
        )
        # A listing of the same object, whose ETag the next open would use
        # if the failed read removed only the lookup.
        fs._listing_cache.put_listing("bucket", "/", [self._looked_up_file("key", '"old"')])

        def get_object(request):
            if request["IfMatch"] != '"new"':
                self._precondition_failed(request)
            return {"Body": io.BytesIO(b"bb")}

        self._record_requests(
            fs,
            responses={
                "get_object": get_object,
                "head_object": lambda request: {"ContentLength": 2, "ETag": '"new"'},
            },
        )

        with pytest.raises(OSError, match="The message of the error"):
            read(fs, "s3://bucket/key")
        assert read(fs, "s3://bucket/key") == b"bb"

    @pytest.mark.parametrize(
        ("request_version", "operation"),
        [
            pytest.param(
                lambda fs: fs.metadata("s3://bucket/key", VersionId="v1"),
                "head_object",
                id="metadata",
            ),
            pytest.param(
                lambda fs: fs.chmod("s3://bucket/key", "private", VersionId="v1"),
                "put_object_acl",
                id="chmod",
            ),
        ],
    )
    def test_request_finding_version_parameter_missing_evicts_it(self, request_version, operation):
        # GH-1523: a VersionId parameter names the version that the request
        # finds missing, so the entry of that version is evicted, not the
        # entry of the current object.
        fs = self._make_fs()
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, self._looked_up_file("key"))
        fs._listing_cache.put_lookup(S3Path("bucket", "key", "v1"), {}, self._looked_up_file("key"))

        def missing_version(code, response):
            def respond(request):
                # Only the version is missing, if the request names it.
                if request.get("VersionId") == "v1":
                    raise s3_client_error(code, 404)
                return response

            return respond

        requests = self._record_requests(
            fs,
            responses={
                # HeadObject has no body, so botocore reports the status code.
                "head_object": missing_version("404", {"ContentLength": 2, "ETag": '"e"'}),
                "put_object_acl": missing_version("NoSuchVersion", {}),
            },
        )

        with pytest.raises(FileNotFoundError):
            request_version(fs)
        assert [request.get("VersionId") for name, request in requests if name == operation] == [
            "v1"
        ]
        requests.clear()
        assert fs.exists("s3://bucket/key")
        assert requests == []
        assert not fs.exists("s3://bucket/key?versionId=v1")

    def test_append_failing_on_looked_up_etag_evicts_it(self):
        # GH-1523: opening an append reads a small existing object on the
        # ETag that its lookup has just cached; a 412 shows that entry stale.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        requests = self._record_requests(fs, responses={"get_object": self._precondition_failed})

        with pytest.raises(OSError, match="The message of the error"):
            fs.open("s3://bucket/key", "ab")
        requests.clear()
        fs.info("s3://bucket/key")
        assert requests[0][0] == "head_object"

    def test_read_failing_on_callers_condition_keeps_cache(self):
        # A condition given to open() is not the cached ETag, so its failure
        # says nothing about the cached entry.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, self._looked_up_file("key"))
        requests = self._record_requests(fs, responses={"get_object": self._precondition_failed})

        with pytest.raises(OSError, match="The message of the error"):
            self._read_file(fs, "s3://bucket/key", IfMatch='"other"')
        requests.clear()
        assert fs.exists("s3://bucket/key")
        assert requests == []

    _EXCLUSIVE_WRITES = (
        pytest.param(
            lambda fs: fs.pipe_file("s3://bucket/d/key", b"aa", mode="create"),
            id="pipe_file_create",
        ),
        pytest.param(
            lambda fs: TestS3FileSystem._write_file(fs, "s3://bucket/d/key", "xb", 2),
            id="open_xb",
        ),
    )

    @pytest.mark.parametrize(
        "write",
        [
            *_EXCLUSIVE_WRITES,
            # Only here: #1522 tests the listing case of touch().
            pytest.param(
                lambda fs: fs.touch("s3://bucket/d/key", truncate=False),
                id="touch_no_truncate",
            ),
        ],
    )
    def test_exclusive_write_over_stale_cached_object(self, write):
        # GH-1523: a write that must not replace an object refused to write,
        # from a cached entry, after another client deleted the object.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._listing_cache.put_lookup(S3Path("bucket", "d/key"), {}, self._looked_up_file("d/key"))
        requests = self._record_requests(fs, exists=False)

        write(fs)
        assert [name for name, _ in requests] == ["head_object", "put_object"]

    @pytest.mark.parametrize("write", _EXCLUSIVE_WRITES)
    def test_exclusive_write_under_stale_cached_listing(self, write):
        # GH-1523: a write that must not replace an object found no object in
        # a cached listing that predates one created by another client.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs._listing_cache.put_listing("bucket/d", "/", [self._file_object("d/other")])
        requests = self._record_requests(fs)

        with pytest.raises(FileExistsError):
            write(fs)
        assert [name for name, _ in requests] == ["head_object"]

    def test_find_prefix_bypasses_cached_listing(self):
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/dir", "", [self._file_object("dir/cached")])
        fs.core.call.return_value = {"Contents": [{"Key": "dir/test_1"}]}

        assert fs.find("s3://bucket/dir", prefix="test_") == ["bucket/dir/test_1"]
        # A complete listing of the path is still served from the cache.
        fs.core.call.reset_mock()
        assert fs.find("s3://bucket/dir") == ["bucket/dir/cached"]
        fs.core.call.assert_not_called()

    def test_ls_empty_refresh_evicts_cached_listing(self):
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/dir", "/", [self._file_object("dir/deleted")])

        self._serve_keys(fs, ())

        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/dir", refresh=True)
        # The next listing is requested again instead of returning the
        # deleted object from the cache.
        fs.core.call.reset_mock()
        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/dir")
        assert fs.core.call.call_args_list[0].args[0] is fs.core.client.list_objects_v2

    @pytest.mark.parametrize("path", ["s3://bucket"])
    def test_ls_empty_bucket(self, path):
        # An existing bucket without objects is listed as empty, unlike a key
        # path that matches nothing.
        fs = self._make_fs()
        self._serve_keys(fs, ())

        assert fs.ls(path) == []

    @pytest.mark.parametrize(
        ("method", "path", "cache_key"),
        [
            ("ls", "s3://bucket", ("bucket", "/")),
            ("ls", "s3://bucket/dir", ("bucket/dir", "/")),
            ("find", "s3://bucket/dir", ("bucket/dir", "")),
        ],
    )
    def test_listing_of_missing_bucket_evicts_cached_listing(self, method, path, cache_key):
        # GH-1351: a refreshed listing that finds the bucket deleted evicts
        # the listing cached before.
        fs = self._make_fs()
        fs._listing_cache.put_listing(*cache_key, [self._file_object("dir/deleted")])
        fs.core.call.side_effect = s3_client_error("NoSuchBucket", 404)

        with pytest.raises(FileNotFoundError):
            getattr(fs, method)(path, refresh=True)
        fs.core.call.reset_mock()
        with pytest.raises(FileNotFoundError):
            getattr(fs, method)(path)
        assert fs.core.call.call_args_list[0].args[0] is fs.core.client.list_objects_v2

    @staticmethod
    def _serve_versions(fs, keys, versions):
        # Answer as _serve_keys, except that a HeadObject request of a version
        # finds only the versions in the given set of (key, version ID).
        TestS3FileSystem._serve_keys(fs, keys)
        serve = fs.core.call.side_effect

        def call(method, **kwargs):
            if (
                method is fs.core.client.head_object
                and "VersionId" in kwargs
                and (kwargs["Key"], kwargs["VersionId"]) not in versions
            ):
                raise FileNotFoundError(kwargs["Key"])
            return serve(method, **kwargs)

        fs.core.call.side_effect = call

    @pytest.mark.parametrize(
        ("method", "kwargs"),
        [
            ("ls", {}),
            ("find", {}),
            ("find", {"maxdepth": 1, "withdirs": True}),
        ],
    )
    def test_listing_of_version_path_looks_up_the_version(self, method, kwargs):
        # GH-1351, GH-1335: a key path with a version ID names that version,
        # so the keys under the key prefix are not listed.
        fs = self._make_fs()
        self._serve_versions(fs, ("key", "key/child"), {("key", "v2")})

        actual = getattr(fs, method)("s3://bucket/key?versionId=v2", **kwargs)
        assert actual == ["bucket/key?versionId=v2"]
        assert [c.args[0] for c in fs.core.call.call_args_list] == [fs.core.client.head_object]
        # Only the lookup of the version is cached: nothing as a listing of
        # the version-qualified path, nor as the current object.
        listings = [
            ("listing", name, delimiter)
            for name in ("bucket/key?versionId=v2", "bucket/key")
            for delimiter in ("/", "")
        ]
        assert self._cached(fs, listings) == []
        assert fs._listing_cache.get_lookup(S3Path("bucket", "key"), {}) is None
        assert fs._listing_cache.get_lookup(S3Path("bucket", "key", "v2"), {}) is not None

    def test_listing_of_missing_version_path(self):
        # GH-1351: the keys under the key prefix do not make a missing
        # version exist.
        fs = self._make_fs()
        self._serve_versions(fs, ("key", "key/child"), set())

        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/key?versionId=v1")
        assert fs.find("s3://bucket/key?versionId=v1") == []
        assert fs.find("s3://bucket/key?versionId=v1", maxdepth=1, withdirs=True) == []
        assert {c.args[0] for c in fs.core.call.call_args_list} == {fs.core.client.head_object}

    @pytest.mark.parametrize("maxdepth", [None, 10])
    @pytest.mark.parametrize(
        ("keys", "path", "listed", "directories"),
        [
            (
                ("dir//x", "dir/y"),
                "dir",
                ["bucket/dir/", "bucket/dir/y"],
                ["bucket/dir", "bucket/dir/"],
            ),
            (
                ("a//b//c",),
                "a",
                ["bucket/a/"],
                ["bucket/a", "bucket/a/", "bucket/a//b", "bucket/a//b/"],
            ),
            # The bucket itself is not found.
            (("//x",), "", ["bucket/"], ["bucket/", "bucket//"]),
        ],
    )
    def test_listing_of_keys_with_empty_segments(self, keys, path, listed, directories, maxdepth):
        # GH-1335: the common prefix "dir//" is the directory "bucket/dir/",
        # not the listed directory itself, and maxdepth descends into it.
        fs = self._make_fs()
        self._serve_keys(fs, keys)
        url = f"s3://bucket/{path}"
        files = [f"bucket/{k}" for k in keys]

        assert fs.ls(url) == listed
        assert sorted(fs.find(url, maxdepth=maxdepth)) == files
        assert sorted(fs.find(url, maxdepth=maxdepth, withdirs=True)) == sorted(files + directories)

    @pytest.mark.parametrize("path", ["s3://bucket/dir//x", "s3://bucket/dir//?versionId=v1"])
    def test_invalidate_cache_empty_segment_drops_parent_listings(self, path):
        # GH-1335: the parent of "bucket/dir//x" and of the object "dir//" is
        # the directory "bucket/dir/", whose parent is "bucket/dir".
        fs = self._make_fs()
        invalidated = [
            ("listing", "bucket/dir/", "/"),
            ("listing", "bucket/dir", "/"),
            ("listing", "bucket", "/"),
        ]
        kept = [("listing", "bucket/dir/y", "/")]
        self._cache(fs, *invalidated, *kept)

        fs.invalidate_cache(path)
        assert self._cached(fs, invalidated + kept) == kept

    def test_find_withdirs_does_not_modify_cached_listing(self):
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/dir", "", [self._file_object("dir/sub/file")])

        expected = ["bucket/dir", "bucket/dir/sub", "bucket/dir/sub/file"]
        assert sorted(fs.find("s3://bucket/dir", withdirs=True)) == expected
        assert sorted(fs.find("s3://bucket/dir", withdirs=True)) == expected
        assert fs.find("s3://bucket/dir") == ["bucket/dir/sub/file"]
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("method", ["info", "ls", "find", "glob", "walk", "details"])
    def test_returned_entries_are_copies(self, method):
        # GH-1382: changing a returned entry, or its metadata, does not change
        # the cached entry, which the next call returns again.
        fs = self._make_fs()
        file = self._file_object("dir/a")
        file["metadata"] = {"k": "v"}
        sub_file = self._file_object("dir/sub/b")
        # Listings that agree with each other (GH-1525).
        fs._listing_cache.put_listing(
            "bucket/dir", "/", [file, S3Object.directory("bucket", "dir/sub")]
        )
        fs._listing_cache.put_listing("bucket/dir", "", [file, sub_file])
        fs._listing_cache.put_listing("bucket/dir/sub", "/", [sub_file])
        expected = copy.deepcopy(file)

        def entries():
            if method == "info":
                return [fs.info("bucket/dir/a")]
            if method == "ls":
                return fs.ls("bucket/dir", detail=True)
            if method == "find":
                return list(fs.find("bucket/dir", detail=True).values())
            if method == "glob":
                return list(fs.glob("bucket/dir/*", detail=True).values())
            if method == "details":
                with fs.open("bucket/dir/a", "rb", cache_type="none") as f:
                    return [f.details]
            return [
                entry
                for _, dirs, files in fs.walk("bucket/dir", detail=True)
                for entry in (*dirs.values(), *files.values())
            ]

        for entry in entries():
            entry["size"] = 999
            if "metadata" in entry:
                entry["metadata"]["k"] = "changed"
        assert file == expected
        assert [e for e in entries() if e["name"] == "bucket/dir/a"] == [expected]
        fs.core.call.assert_not_called()

    def test_walk_detail_lists_the_listed_directories(self):
        # GH-1382: changing a yielded directory entry does not change what
        # the walk lists below it.
        fs = self._make_fs()
        # A listing of another prefix fails, which the walk skips.
        fs.core.call.side_effect = FileNotFoundError
        fs._listing_cache.put_listing("bucket/dir", "/", [S3Object.directory("bucket", "dir/sub")])
        fs._listing_cache.put_listing("bucket/dir/sub", "/", [self._file_object("dir/sub/b")])

        walked = []
        for root, dirs, files in fs.walk("bucket/dir", detail=True):
            walked.append((root, list(files)))
            for entry in dirs.values():
                entry["name"] = entry["key"] = "changed"
        assert walked == [("bucket/dir", []), ("bucket/dir/sub", ["b"])]
        fs.core.call.assert_not_called()

    def test_find_refresh_bypasses_cached_listings(self):
        fs = self._make_fs()

        def cache_stale_listings():
            # Stale listings that agree with each other (GH-1525: a listing
            # that contradicts another evicts it), cached before each call.
            old, sub_old = self._file_object("dir/old"), self._file_object("dir/sub/old")
            fs._listing_cache.put_listing("bucket/dir", "", [old, sub_old])
            fs._listing_cache.put_listing(
                "bucket/dir", "/", [old, S3Object.directory("bucket", "dir/sub")]
            )
            fs._listing_cache.put_listing("bucket/dir/sub", "/", [sub_old])

        responses = {
            ("dir/", ""): {"Contents": [{"Key": "dir/sub/new"}]},
            ("dir/", "/"): {"CommonPrefixes": [{"Prefix": "dir/sub/"}]},
            ("dir/sub/", "/"): {"Contents": [{"Key": "dir/sub/new"}]},
        }
        fs.core.call.side_effect = lambda method, **kwargs: responses[
            (kwargs["Prefix"], kwargs["Delimiter"])
        ]

        cache_stale_listings()
        assert fs.find("s3://bucket/dir", refresh=True) == ["bucket/dir/sub/new"]
        # The subdirectory listings of maxdepth are refreshed as well.
        cache_stale_listings()
        assert fs.find("s3://bucket/dir", maxdepth=2, refresh=True) == ["bucket/dir/sub/new"]

    FIND_KEYS = ("dir/direct", "dir/sub/nested", "dir/sub/deep/file")

    @staticmethod
    def _serve_keys(fs, keys, versioning=None):
        # Answer the ListObjectsV2, HeadObject, CopyObject, DeleteObject, DeleteObjects,
        # PutObjectAcl, and PutBucketAcl requests of "bucket" from a set of the given keys,
        # which is returned.
        # GetBucketVersioning answers the status of each bucket in the
        # versioning dict, none by default, or raises versioning if it is an
        # exception.
        keys = set(keys)

        def call(method, **kwargs):
            if method is fs.core.client.get_bucket_versioning:
                if isinstance(versioning, BaseException):
                    raise versioning
                status = (versioning or {}).get(kwargs["Bucket"])
                return {"Status": status} if status else {}
            if method is fs.core.client.head_object:
                if kwargs["Key"] not in keys:
                    raise FileNotFoundError(kwargs["Key"])
                return {"ContentLength": 0}
            if method is fs.core.client.copy_object:
                if kwargs["CopySource"]["Key"] not in keys:
                    raise FileNotFoundError(kwargs["CopySource"]["Key"])
                keys.add(kwargs["Key"])
                return {}
            if method is fs.core.client.delete_object:
                keys.discard(kwargs["Key"])
                return {}
            if method is fs.core.client.put_object_acl:
                if kwargs["Key"] not in keys:
                    raise FileNotFoundError(kwargs["Key"])
                return {}
            if method is fs.core.client.put_bucket_acl:
                return {}
            if method is fs.core.client.delete_objects:
                keys.difference_update(o["Key"] for o in kwargs["Delete"]["Objects"])
                return {}
            prefix, delimiter = kwargs["Prefix"], kwargs["Delimiter"]
            contents, prefixes = [], set()
            for key in sorted(keys):
                if not key.startswith(prefix):
                    continue
                rest = key[len(prefix) :]
                if delimiter and delimiter in rest:
                    prefixes.add(prefix + rest.split(delimiter)[0] + delimiter)
                else:
                    contents.append({"Key": key})
            return {
                "Contents": contents,
                "CommonPrefixes": [{"Prefix": p} for p in sorted(prefixes)],
                "KeyCount": len(contents) + len(prefixes),
            }

        fs.core.call.side_effect = call
        return keys

    @staticmethod
    def _memory_fs(keys):
        # Build an fsspec MemoryFileSystem with the keys under "/bucket".
        memory = MemoryFileSystem(skip_instance_cache=True)
        memory.store = {}
        memory.pseudo_dirs = [""]
        for key in keys:
            memory.pipe(f"/bucket/{key}", b"")
        return memory

    @pytest.mark.parametrize(
        ("path", "maxdepth", "withdirs"),
        [
            ("dir", None, True),
            ("dir", None, False),
            ("dir", 1, True),
            ("dir", 2, True),
            ("dir", 1, False),
            ("dir", 3, False),
            ("dir/sub", 1, True),
            ("dir/direct", None, True),
            ("dir/direct", 1, True),
            ("dir/direct", 1, False),
            ("missing", None, True),
            ("missing", 1, True),
        ],
    )
    def test_find_matches_fsspec(self, path, maxdepth, withdirs):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)
        memory = self._memory_fs(self.FIND_KEYS)

        expected = [p.lstrip("/") for p in memory.find(f"/bucket/{path}", maxdepth, withdirs)]
        assert sorted(fs.find(f"s3://bucket/{path}", maxdepth, withdirs)) == expected

    def test_find_rejects_maxdepth_below_one(self):
        fs = self._make_fs()
        with pytest.raises(ValueError, match="maxdepth"):
            fs.find("s3://bucket/dir", maxdepth=0)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("pattern", "maxdepth"),
        [
            ("dir/**", None),
            ("dir/**", 1),
            ("dir/**", 2),
            ("dir/*", None),
            ("dir/*/*", None),
            ("dir/s*", None),
            ("dir/**/file", None),
            ("missing/*", None),
        ],
    )
    def test_glob_matches_fsspec(self, pattern, maxdepth):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)
        memory = self._memory_fs(self.FIND_KEYS)

        expected = [p.lstrip("/") for p in memory.glob(f"/bucket/{pattern}", maxdepth=maxdepth)]
        assert sorted(fs.glob(f"s3://bucket/{pattern}", maxdepth=maxdepth)) == expected

    def test_glob_lists_stem_prefix(self):
        # GH-1337: glob() lists only the keys that start with the stem before
        # the first wildcard, as fsspec's asynchronous glob does, which
        # AioS3FileSystem used before it expanded its paths with this
        # filesystem. It listed every key of the directory.
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)

        assert fs.glob("s3://bucket/dir/s*") == ["bucket/dir/sub"]
        assert [c.kwargs["Prefix"] for c in fs.core.call.call_args_list] == ["dir/s"]

    def test_find_withdirs_omits_bucket(self):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)

        # A recursive copy of the expanded paths cannot copy a bucket.
        assert "bucket" not in fs.find("s3://bucket", withdirs=True)
        assert "bucket" not in fs.find("s3://bucket", maxdepth=1, withdirs=True)
        assert "bucket" not in fs.expand_path("s3://bucket/**", recursive=True)

    # A directory named with a version ID query, and one named with an empty
    # segment ("bucket/a/e/", whose common prefix is "a/e//").
    TRAVERSAL_KEYS = ("a/dir?versionId=v1/z", "a/e//f")

    @pytest.mark.parametrize(
        ("keys", "call", "expected"),
        [
            pytest.param(
                TRAVERSAL_KEYS,
                lambda fs: sorted(fs.find("s3://bucket/a", maxdepth=3)),
                ["bucket/a/dir?versionId=v1/z", "bucket/a/e//f"],
                id="find-maxdepth",
            ),
            pytest.param(
                TRAVERSAL_KEYS,
                lambda fs: fs.find("s3://bucket/a", prefix="e//", withdirs=True),
                ["bucket/a", "bucket/a/e//f"],
                id="find-prefix-withdirs",
            ),
            pytest.param(
                ("a//f", "a//x/y"),
                lambda fs: sorted(fs.find("s3://bucket/a", prefix="/", withdirs=True)),
                ["bucket/a", "bucket/a//f", "bucket/a//x", "bucket/a//x/y"],
                id="find-prefix-slash-withdirs",
            ),
            pytest.param(
                TRAVERSAL_KEYS,
                lambda fs: list(fs.walk("s3://bucket/a")),
                [
                    ("bucket/a", ["dir?versionId=v1", "e"], []),
                    ("bucket/a/dir?versionId=v1", [], ["z"]),
                    ("bucket/a/e", [""], []),
                    ("bucket/a/e/", [], ["f"]),
                ],
                id="walk",
            ),
            pytest.param(
                # The folder marker of the directory "bucket/a/e/" is its key
                # "a/e//", which is named "" as the marker of a directory is.
                ("a/e//", "a/e//f"),
                lambda fs: list(fs.walk("s3://bucket/a/e")),
                [("bucket/a/e", [""], []), ("bucket/a/e/", [], ["", "f"])],
                id="walk-folder-marker",
            ),
            pytest.param(
                TRAVERSAL_KEYS,
                lambda fs: fs.tree("s3://bucket/a", recursion_limit=3),
                ("s3://bucket/a\n├── dir?versionId=v1\n│   └── z\n└── e\n    └── \n        └── f"),
                id="tree",
            ),
        ],
    )
    def test_traversal_lists_listed_prefixes(self, keys, call, expected):
        # GH-1401: a listed directory is listed by its common prefix, not by
        # parsing its name, which may end in a version ID query or in an
        # empty segment.
        fs = self._make_fs()
        self._serve_keys(fs, keys)
        assert call(fs) == expected

    def test_invalidation_reaches_listed_directories(self):
        # GH-1401: invalidating a path evicts the cached listings of the
        # directories above it, also of a directory named with a version ID
        # query; only the path itself may name a version.
        fs = self._make_fs()
        keys = self._serve_keys(fs, ("a/dir?versionId=v1/old",))
        assert fs.find("s3://bucket/a", maxdepth=3) == ["bucket/a/dir?versionId=v1/old"]

        keys.add("a/dir?versionId=v1/new/file?x=1")
        fs.invalidate_cache("s3://bucket/a/dir?versionId=v1/new/file?x=1")
        assert sorted(fs.find("s3://bucket/a", maxdepth=3)) == [
            "bucket/a/dir?versionId=v1/new/file?x=1",
            "bucket/a/dir?versionId=v1/old",
        ]

    def test_walk_versions_lists_listed_prefixes(self):
        # GH-1401: walk(versions=True) lists the versions under a listed
        # directory by its common prefix too.
        fs = self._make_fs()
        fs.version_aware = True
        listings = {
            "a/": {"CommonPrefixes": [{"Prefix": "a/dir?versionId=v1/"}]},
            "a/dir?versionId=v1/": {
                "Versions": [{"Key": "a/dir?versionId=v1/z", "VersionId": "v2", "IsLatest": True}]
            },
        }
        fs.core.call.side_effect = lambda method, **kwargs: listings[kwargs["Prefix"]]

        assert list(fs.walk("s3://bucket/a", versions=True)) == [
            ("bucket/a", ["dir?versionId=v1"], []),
            ("bucket/a/dir?versionId=v1", [], ["z?versionId=v2"]),
        ]

    def test_walk_skips_failed_listings_below_the_path(self):
        # GH-1401: as in fsspec, on_error applies to the listing of the walked
        # path, and a directory below it whose listing fails is skipped.
        fs = self._make_fs()
        self._serve_keys(fs, ("a/b/c", "a/d/e"))
        serve = fs.core.call.side_effect

        def call(method, **kwargs):
            if method is fs.core.client.list_objects_v2 and kwargs["Prefix"] == "a/b/":
                raise PermissionError("a/b/")
            return serve(method, **kwargs)

        fs.core.call.side_effect = call
        assert list(fs.walk("s3://bucket/a", on_error="raise")) == [
            ("bucket/a", ["b", "d"], []),
            ("bucket/a/d", [], ["e"]),
        ]

    def test_walk_calls_on_error_while_handling_the_error(self):
        # GH-1519: as in fsspec, so that the error is also the one that is
        # handled, which a bare raise in on_error raises again.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, set())
        seen = []

        def on_error(e):
            seen.append((e, sys.exc_info()[1]))

        assert list(fs.walk("s3://bucket/missing", on_error=on_error)) == []
        [(error, handled)] = seen
        assert isinstance(error, FileNotFoundError)
        assert handled is error

    def test_walk_raises_the_listing_error_in_its_context(self):
        # GH-1519: the error that on_error="raise" raises keeps the context
        # that it was raised in, also when the walk runs in an except block.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a/x"})
        serve = fs.core.call

        def call(method, **request):
            if getattr(method, "__name__", method) == "list_objects_v2":
                try:
                    raise LookupError("cause")
                except LookupError:
                    raise PermissionError("a/") from None
            return serve(method, **request)

        fs.core.call = call

        def walk_while_handling_another_error():
            try:
                raise ValueError("unrelated")
            except ValueError:
                return list(fs.walk("s3://bucket/a", on_error="raise"))

        with pytest.raises(PermissionError) as excinfo:
            walk_while_handling_another_error()
        assert isinstance(excinfo.value.__context__, LookupError)

    def test_walk_skips_directories_removed_from_the_names(self):
        # GH-1519: as in fsspec, a directory that the caller removes from the
        # names of a directory yielded before those below it is not walked.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"a/b/x", "a/c/y"})
        steps = []
        for step in fs.walk("s3://bucket/a"):
            steps.append(step)
            if step[0] == "bucket/a":
                step[1].remove("b")
        assert steps == [("bucket/a", ["c"], []), ("bucket/a/c", [], ["y"])]
        assert [r["Prefix"] for _, r in requests] == ["a/", "a/c/"]

    @pytest.mark.parametrize(
        ("path", "kwargs", "expected"),
        [
            pytest.param("s3://bucket/missing", {"yield_failed": True}, [], id="yield_failed"),
            pytest.param(
                "s3://bucket/a", {"directory": "x"}, [("bucket/a", [], ["x"])], id="directory"
            ),
        ],
    )
    def test_walk_ignores_other_keyword_arguments(self, path, kwargs, expected):
        # GH-1519: the keyword arguments of walk() other than those of ls()
        # that it uses are ignored, as fsspec's ls() ignores them.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a/x"})
        assert list(fs.walk(path, **kwargs)) == expected

    # The key "a/x" and a key that a string path would name as its version.
    LITERAL_KEYS = ("a/x", "a/x?versionId=v1")

    @pytest.mark.parametrize(
        ("call", "result", "sent"),
        [
            pytest.param(
                lambda fs: fs.rm("s3://bucket/a", recursive=True),
                None,
                [
                    ("delete_objects", "a", None),
                    ("delete_objects", "a/x", None),
                    ("delete_objects", "a/x?versionId=v1", None),
                ],
                id="rm",
            ),
            pytest.param(
                lambda fs: fs.chmod("s3://bucket/a", "private", recursive=True),
                None,
                [
                    ("put_object_acl", "a", None),
                    ("put_object_acl", "a/x", None),
                    ("put_object_acl", "a/x?versionId=v1", None),
                ],
                id="chmod",
            ),
            pytest.param(
                lambda fs: fs.cat("s3://bucket/a/*"),
                {"bucket/a/x": b"aa", "bucket/a/x?versionId=v1": b"aa"},
                [("get_object", "a/x", None), ("get_object", "a/x?versionId=v1", None)],
                id="cat",
            ),
            pytest.param(
                # GH-1519: the sizes are those of the listed keys, with no lookup.
                lambda fs: fs.du("s3://bucket/a", total=False),
                {"bucket/a/x": 2, "bucket/a/x?versionId=v1": 2},
                [],
                id="du",
            ),
            pytest.param(
                # A path with a version still names the version, and its size
                # is named as info() names it, with the version (GH-1529).
                lambda fs: fs.du("s3://bucket/a/x?versionId=v1", total=False),
                {"bucket/a/x?versionId=v1": 2},
                [("head_object", "a/x", "v1")],
                id="du-version",
            ),
        ],
    )
    def test_fan_outs_act_on_listed_keys(self, call, result, sent):
        # GH-1402: a fan-out acts on the keys that a listing returns, also on a
        # key that ends in what looks like a version ID query, never on the
        # version that parsing its name would give.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, self.LITERAL_KEYS)
        assert call(fs) == result
        assert s3_request_targets(requests) == sent

    @pytest.mark.parametrize(
        ("keys", "path", "expected"),
        [
            pytest.param(
                {"o", "o/p"}, "s3://bucket/o", {"bucket/o": 0, "bucket/o/p": 2}, id="path"
            ),
            pytest.param(
                {"d/o", "d/o/p"},
                "s3://bucket/d",
                {"bucket/d": 0, "bucket/d/o": 2, "bucket/d/o/p": 2},
                id="below-path",
            ),
        ],
    )
    def test_du_of_an_object_that_is_also_a_key_prefix(self, keys, path, expected):
        # GH-1519: the directory of the key prefix counts nothing, and does not
        # replace the size of the object of the same name.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, keys)
        assert fs.du(path, total=False, withdirs=True) == expected

    @pytest.mark.parametrize("maxdepth", [None, 2])
    def test_du_names_directories_as_find_lists_them(self, maxdepth):
        # GH-1519: the directory bucket/d/ of the key d//x counts under its
        # name whatever maxdepth is.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"d//x"})
        assert fs.du("s3://bucket/d", total=False, withdirs=True, maxdepth=maxdepth) == {
            "bucket/d": 0,
            "bucket/d/": 0,
            "bucket/d//x": 2,
        }

    @pytest.mark.parametrize(
        ("keys", "expected"),
        [
            pytest.param(set(), {"bucket": 0}, id="empty"),
            pytest.param({"x"}, {"bucket": 0, "bucket/x": 2}, id="not-empty"),
        ],
    )
    def test_du_withdirs_includes_the_bucket(self, keys, expected):
        # GH-1519: as a directory at the path, which find() leaves out.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, keys)
        assert fs.du("s3://bucket", total=False, withdirs=True) == expected

    def test_du_withdirs_leaves_out_a_path_that_it_cannot_look_up(self):
        # GH-1519: as fsspec's du() does with isdir(), the path is not added
        # when its lookup fails, and the listing is still counted.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"x"})
        serve = fs.core.call

        def call(method, **request):
            if getattr(method, "__name__", method) == "head_bucket":
                raise PermissionError("bucket")
            return serve(method, **request)

        fs.core.call = call
        assert fs.du("s3://bucket", total=False, withdirs=True) == {"bucket/x": 2}

    # The key "a/x" and a key that a string path would name as its null
    # version, which a move compares with the key itself.
    NULL_KEYS = ("a/x", "a/x?versionId=null")

    @pytest.mark.parametrize(
        ("call", "stored", "copied", "deleted"),
        [
            pytest.param(
                lambda fs: fs.copy("s3://bucket/a", "s3://bucket/b", recursive=True),
                {"a/x", "a/x?versionId=null", "b/x", "b/x?versionId=null"},
                [("a/x", None, "b/x"), ("a/x?versionId=null", None, "b/x?versionId=null")],
                [],
                id="copy",
            ),
            pytest.param(
                lambda fs: fs.copy("s3://bucket/a/*", "s3://bucket/c/"),
                {"a/x", "a/x?versionId=null", "c/x", "c/x?versionId=null"},
                [("a/x", None, "c/x"), ("a/x?versionId=null", None, "c/x?versionId=null")],
                [],
                id="copy-glob",
            ),
            pytest.param(
                lambda fs: fs.mv("s3://bucket/a", "s3://bucket/b", recursive=True),
                {"b/x", "b/x?versionId=null"},
                [("a/x", None, "b/x"), ("a/x?versionId=null", None, "b/x?versionId=null")],
                [("delete_objects", "a/x", None), ("delete_objects", "a/x?versionId=null", None)],
                id="mv",
            ),
        ],
    )
    def test_copies_act_on_listed_keys(self, call, stored, copied, deleted):
        # GH-1403: copy() and mv() copy each key that a listing returns to a
        # destination named after the key as it is, also a key that ends in
        # what looks like a version ID query, never the version that parsing
        # its name would give.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, self.NULL_KEYS)
        call(fs)
        assert store == stored
        assert s3_copy_targets(requests) == copied
        assert [t for t in s3_request_targets(requests) if t[0] == "delete_objects"] == deleted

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
    def test_cp_file_looks_up_the_copied_key(self, keys, path1, looked_up, copied, raises):
        # GH-1510: cp_file() looks up the key that it copies, as written, for
        # its type and size.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, keys)
        with pytest.raises(raises) if raises else contextlib.nullcontext():
            fs.cp_file(path1, "s3://bucket/dst")
        assert [t for t in s3_request_targets(requests) if t[0] == "head_object"] == [
            ("head_object", looked_up, None)
        ]
        assert s3_copy_targets(requests) == copied

    @pytest.mark.parametrize(
        ("method", "path1", "keys", "copied", "stored"),
        [
            ("copy", "s3://bucket", {"a"}, [("a", None, "dst/a")], {"a", "dst/a"}),
            ("copy", "s3://bucket/", {"a"}, [("a", None, "dst/a")], {"a", "dst/a"}),
            ("copy", "bucket//", {"a"}, [("a", None, "dst/a")], {"a", "dst/a"}),
            ("mv", "s3://bucket", {"a"}, [("a", None, "dst/a")], {"dst/a"}),
            # The destination of the bucket was another source, the
            # directory "dst", which raised a conflict before any copy.
            (
                "copy",
                "s3://bucket",
                {"a", "dst/x"},
                [("a", None, "dst/a"), ("dst/x", None, "dst/dst/x")],
                {"a", "dst/a", "dst/dst/x", "dst/x"},
            ),
        ],
    )
    def test_recursive_copy_of_a_bucket(self, method, path1, keys, copied, stored):
        # GH-1510: a recursive copy or move of a bucket leaves the bucket out,
        # as the directories that it expands to, and names the destinations
        # after the bucket. The bucket was paired as a source, which raised
        # "Cannot copy buckets."
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, keys)
        getattr(fs, method)(path1, "s3://bucket/dst", recursive=True)
        assert s3_copy_targets(requests) == copied
        assert store == stored

    def test_get_downloads_listed_keys(self, tmp_path):
        # GH-1403: get() downloads each key that a listing returns by its
        # bucket and key to a local path named after the key as it is, and
        # names the branch of the callback after the key as a string.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, self.NULL_KEYS)
        callback = BranchRecordingCallback()
        fs.get("s3://bucket/a", str(tmp_path / "out"), recursive=True, callback=callback)
        assert sorted(os.listdir(tmp_path / "out")) == ["x", "x?versionId=null"]
        assert [t for t in s3_request_targets(requests) if t[0] == "get_object"] == [
            ("get_object", "a/x", None),
            ("get_object", "a/x?versionId=null", None),
        ]
        assert sorted(callback.sources) == ["bucket/a", "bucket/a/x", "bucket/a/x?versionId=null"]

    @pytest.mark.parametrize(
        ("path", "version_id", "sent", "name"),
        [
            (
                S3Path("bucket", "a/x?versionId=null"),
                None,
                ("head_object", "a/x?versionId=null", None),
                "bucket/a/x?versionId=null",
            ),
            # GH-1529: an explicit version names the entry, after the key.
            (
                S3Path("bucket", "a/x?versionId=null"),
                "v2",
                ("head_object", "a/x?versionId=null", "v2"),
                "bucket/a/x?versionId=null?versionId=v2",
            ),
        ],
    )
    def test_info_looks_up_path_as_it_is(self, path, version_id, sent, name):
        # GH-1403: info() looks an S3Path up by its bucket, key and version,
        # as given or from version_id, never by parsing its name.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, self.NULL_KEYS)
        assert fs.info(path, version_id=version_id)["name"] == name
        assert s3_request_targets(requests) == [sent]

    @pytest.mark.parametrize("path", ["s3://bucket", S3Path("bucket"), "s3://bucket//"])
    def test_info_version_of_bucket(self, path):
        # GH-1491: a bucket has no versions, so a version ID given with a
        # bucket path raises; info() returned the bucket and ignored it.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"key"})
        with pytest.raises(ValueError, match="needs a key"):
            fs.info(path, version_id="v1")
        assert requests == []

    @pytest.mark.parametrize(
        ("call", "sent"),
        [
            pytest.param(
                lambda fs: fs.copy(["s3://bucket/a/x", "s3://bucket/a/*"], "s3://bucket/b/"),
                [("copy_object", "b/x", None)],
                id="copy",
            ),
            pytest.param(
                lambda fs: fs.rm(["s3://bucket/a/x", "s3://bucket/a/*"]),
                [("delete_objects", "a/x", None)],
                id="rm",
            ),
        ],
    )
    def test_expansion_acts_on_an_object_once(self, call, sent):
        # GH-1403: a path that the caller passes and a listed key that name
        # the same object are acted on once, as expand_path() names them once.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"a/x"})
        call(fs)
        assert [t for t in s3_request_targets(requests) if t[0] != "head_object"] == sent

    @pytest.mark.parametrize(
        ("source", "kwargs", "sent", "labels"),
        [
            pytest.param(
                "x?versionId=v1",
                {},
                [("put_object", "up/x?versionId=v1", None)],
                ["bucket/up/x?versionId=v1"],
                id="file",
            ),
            pytest.param(
                "",
                {"recursive": True},
                [("put_object", "up/x?versionId=v1", None)],
                # GH-1482: the directory, which uploads nothing, has no branch.
                ["bucket/up/x?versionId=v1"],
                id="dir",
            ),
            pytest.param(
                "x?versionId=v1",
                {"mode": "create"},
                [
                    ("head_object", "up/x?versionId=v1", None),
                    ("put_object", "up/x?versionId=v1", "*"),
                ],
                ["bucket/up/x?versionId=v1"],
                id="create",
            ),
        ],
    )
    def test_put_names_destinations_after_local_files(self, tmp_path, source, kwargs, sent, labels):
        # GH-1404: put() writes a local file to the key named after it as it
        # is, also when its name ends in what looks like a version ID query,
        # and names the branch of the callback after the key as a string.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, set())
        (tmp_path / "x?versionId=v1").write_bytes(b"aa")
        callback = BranchRecordingCallback()
        fs.put(f"{tmp_path}/{source}", "s3://bucket/up/", callback=callback, **kwargs)
        assert store == {"up/x?versionId=v1"}
        assert [
            (name, request.get("Key"), request.get("IfNoneMatch"))
            for name, request in requests
            if name != "list_objects_v2"
        ] == sent
        assert sorted(callback.destinations) == labels

    @pytest.mark.parametrize("with_file", [False, True])
    def test_put_below_versioned_root(self, tmp_path, with_file):
        # GH-1404: a file named below a root that names a version raises
        # before anything is uploaded; local directories, which upload
        # nothing, do not.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, set())
        (tmp_path / "src" / "empty").mkdir(parents=True)
        if with_file:
            (tmp_path / "src" / "x").write_bytes(b"aa")
        put = lambda: fs.put(  # noqa: E731
            f"{tmp_path}/src/", "s3://bucket/up?versionId=v1/", recursive=True
        )
        if with_file:
            with pytest.raises(ValueError, match="version"):
                put()
        else:
            put()
        assert store == set()
        assert [name for name, _ in requests if name != "list_objects_v2"] == []

    def test_put_in_transaction_names_destinations_after_local_files(self, tmp_path):
        # GH-1404: the file of a destination named after a local file joins
        # the transaction, as one opened with open() does.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs, set())
        (tmp_path / "x?versionId=v1").write_bytes(b"aa")
        with fs.transaction:
            fs.put(str(tmp_path / "x?versionId=v1"), "s3://bucket/up/")
            assert store == set()
        assert store == {"up/x?versionId=v1"}

    def test_expand_path_expands_below_listed_matches(self):
        # GH-1402: a recursive glob expands below each match by its key prefix.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a/dir?versionId=v1/z"})
        assert fs.expand_path("s3://bucket/a/*", recursive=True) == [
            "bucket/a/dir?versionId=v1",
            "bucket/a/dir?versionId=v1/z",
        ]

    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            pytest.param(
                lambda fs: fs.expand_path("s3://bucket/a/*", recursive=True, prefix="keep"),
                ["bucket/a/keepdir", "bucket/a/keepdir/keep.txt"],
                id="prefix-below-matches",
            ),
            pytest.param(
                lambda fs: fs.expand_path("s3://bucket/a/*", detail=False),
                ["bucket/a/keepdir"],
                id="detail",
            ),
        ],
    )
    def test_expand_path_passes_options_as_fsspec(self, call, expected):
        # GH-1402: as in fsspec, the expansion below the matches of a
        # recursive glob receives the prefix, and the caller's detail option
        # is accepted.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a/keepdir/keep.txt", "a/keepdir/drop.txt"})
        assert call(fs) == expected

    def test_rm_of_unmatched_recursive_glob_deletes_nothing(self):
        # GH-1402: as in fsspec, a recursive glob that matches nothing raises
        # before anything is deleted.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"a"})
        with pytest.raises(FileNotFoundError):
            fs.rm(["s3://bucket/a", "s3://bucket/missing*"], recursive=True)
        assert store == {"a"}
        assert not [t for t in s3_request_targets(requests) if t[0].startswith("delete")]

    @pytest.mark.parametrize(
        ("path", "cache_key"),
        [
            # The key that ends in the query of a version path.
            pytest.param(
                "s3://bucket/a/x?versionId=v1",
                ("lookup", S3Path("bucket", "a/x?versionId=v1")),
                id="s3://bucket/a/x?versionId=v1-bucket/a/x?versionId=v1",
            ),
            pytest.param(
                "s3://bucket/?versionId=v1",
                ("lookup", S3Path("bucket", "?versionId=v1")),
                id="s3://bucket/?versionId=v1-bucket/?versionId=v1",
            ),
            # The directory named by another spelling of the same query.
            ("s3://bucket/a/dir?versionId=v1", ("listing", "bucket/a/dir?versionID=v1", "/")),
            # The directory of the common prefix "/" (keys such as "/x").
            ("s3://bucket/", ("listing", "bucket/", "/")),
        ],
    )
    def test_invalidate_cache_evicts_the_name_as_given(self, path, cache_key):
        # GH-1402: a path string invalidates the entries named as it is
        # spelled, besides the version that it may name.
        fs = self._make_fs()
        self._cache(fs, cache_key)
        fs.invalidate_cache(path)
        assert self._cached(fs, [cache_key]) == []

    def test_invalidate_cache_root_key_keeps_other_spellings(self):
        # GH-1491: the listed name of a key at the bucket root that looks like
        # a version is no version of the bucket, so the keys of the other
        # spellings of its query stay cached.
        fs = self._make_fs()
        other = ("lookup", S3Path("bucket", "?versionID=v1"))
        self._cache(fs, ("lookup", S3Path("bucket", "?versionId=v1")), other)
        fs.invalidate_cache("s3://bucket/?versionId=v1")
        assert self._cached(fs, [other]) == [other]

    def test_copy_into_directory_named_with_a_query(self):
        # GH-1491: a directory whose name ends in a query that names no
        # version is written below as a key; the copy raised that it cannot
        # copy to a versioned file.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"k"})

        fs.copy("s3://bucket/k", "s3://bucket/key?versionId=/")
        assert s3_copy_targets(requests) == [("k", None, "key?versionId=/k")]
        assert store == {"k", "key?versionId=/k"}

    @pytest.mark.parametrize(
        ("keys", "path1", "path2", "kwargs", "copied"),
        [
            pytest.param({"src", "dir"}, "src/", "dir/", {}, {"src": "dir/src"}, id="into-slash"),
            pytest.param(
                {"src", "dir/x"}, "src/", "dir", {}, {"src": "dir/src"}, id="into-directory"
            ),
            pytest.param(
                {"src", "dir"},
                "src/",
                "dir/",
                {"recursive": True},
                {"src": "dir/src"},
                id="recursive",
            ),
            pytest.param(
                {"src/a", "src/b/c", "dir"},
                "src/",
                "dir/",
                {"recursive": True, "maxdepth": 1},
                {"src/a": "dir/a"},
                id="one-within-maxdepth",
            ),
            pytest.param(
                {"src/b/c", "src/b/d"},
                "src/",
                "dir/",
                {"recursive": True, "maxdepth": 2},
                {"src/b/c": "dir/b/c", "src/b/d": "dir/b/d"},
                id="shared-prefix-within-maxdepth",
            ),
            pytest.param(
                {"a"},
                "",
                "dir/",
                {"recursive": True, "maxdepth": 1},
                {"a": "dir/a"},
                id="one-within-maxdepth-of-bucket",
            ),
        ],
    )
    @pytest.mark.parametrize("operation", ["copy", "mv"])
    def test_copy_source_ending_with_slash_into_directory(
        self, operation, keys, path1, path2, kwargs, copied
    ):
        # GH-1655: the object that a source ending with a slash names is
        # copied into a destination directory by its name, and the keys that
        # maxdepth keeps below the source, also a bucket, by their keys below
        # it. The object and a single kept key were copied onto the key of the
        # directory, replacing the object dir, and mv() then deleted the
        # source; keys with a shared prefix lost it.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, keys)

        getattr(fs, operation)(f"s3://bucket/{path1}", f"s3://bucket/{path2}", **kwargs)
        assert [(s, d) for s, _, d in s3_copy_targets(requests)] == sorted(copied.items())
        moved = set(copied) if operation == "mv" else set()
        assert store == (keys - moved) | set(copied.values())

    def test_get_source_ending_with_slash_into_directory(self, tmp_path):
        # GH-1655: get() downloads the object into the local directory by its
        # name, as copy() copies it; it was written at the path of the
        # directory.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"src"})
        (tmp_path / "dir").mkdir()

        fs.get("s3://bucket/src/", str(tmp_path / "dir"))
        assert [p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*")] == [
            "dir",
            "dir/src",
        ]

    @pytest.mark.parametrize(
        ("keys", "rpath", "lpath", "kwargs", "downloaded"),
        [
            pytest.param(
                {"r[1]/q/a", "r[1]/q/b"},
                "r[1]",
                "out/",
                {"recursive": True},
                ["out/r[1]/q/a", "out/r[1]/q/b"],
                id="directory",
            ),
            pytest.param({"a[1]"}, "a[1]", "out", {}, ["out"], id="onto-new-path"),
            pytest.param({"a[1]"}, "a[1]", "dir", {}, ["dir/a[1]"], id="into-directory"),
        ],
    )
    def test_get_literal_source(self, tmp_path, keys, rpath, lpath, kwargs, downloaded):
        # GH-1706: get() with assume_literal names the destinations of a
        # source with glob characters as those of a path without them, as it
        # expands the source. The directory of the source was left out, and a
        # new path was taken as a directory, as for a glob pattern.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, keys)
        (tmp_path / "dir").mkdir()

        fs.get(f"s3://bucket/{rpath}", f"{tmp_path}/{lpath}", assume_literal=True, **kwargs)
        files = [p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file()]
        assert sorted(files) == downloaded

    def test_mv_into_bucket_path_with_version_keeps_source(self):
        # GH-1491: the destination is rejected before anything is copied or
        # deleted, also for a list of sources named below it.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs, {"key?versionId="})

        with pytest.raises(ValueError):  # noqa: PT011
            fs.mv(["s3://bucket/key?versionId="], "s3://bucket/?versionId=v1")
        assert store == {"key?versionId="}

    def test_lookups_keep_versions_apart_from_listed_keys(self):
        # GH-1402: the lookup of a version is cached apart from that of a key
        # whose name ends in the same version ID query.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, self.LITERAL_KEYS)
        listed = S3Path("bucket", "a/x?versionId=v1")
        fs.info(listed)
        requests.clear()
        fs.info("s3://bucket/a/x?versionId=v1")
        assert s3_request_targets(requests) == [("head_object", "a/x", "v1")]

        fs.invalidate_cache()
        fs.info("s3://bucket/a/x?versionId=v1")
        requests.clear()
        fs.info(listed)
        assert s3_request_targets(requests) == [("head_object", "a/x?versionId=v1", None)]

    def test_deletion_invalidates_listed_directories(self):
        # GH-1402: deleting a key evicts the cached listing of its directory,
        # also of one named with a version ID query.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a/dir?versionId=v1/w", "a/dir?versionId=v1/z"})
        assert sorted(fs.find("s3://bucket/a", maxdepth=3)) == [
            "bucket/a/dir?versionId=v1/w",
            "bucket/a/dir?versionId=v1/z",
        ]
        fs.rm("s3://bucket/a/*/z")
        assert fs.find("s3://bucket/a", maxdepth=3) == ["bucket/a/dir?versionId=v1/w"]

    def test_find_directory_without_extra_requests(self):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)

        assert "bucket/dir" in fs.find("s3://bucket/dir", withdirs=True)
        assert fs.core.call.call_count == 1
        fs.core.call.reset_mock()
        assert "bucket/dir" in fs.find("s3://bucket/dir", maxdepth=1, withdirs=True)
        assert fs.core.call.call_count == 1
        # Only a subdirectory is listed; it is dropped without withdirs, but
        # the path is a directory, so it is not looked up as an object.
        fs.core.call.reset_mock()
        assert fs.find("s3://bucket/dir", maxdepth=1, prefix="s") == []
        assert fs.core.call.call_count == 1

    def test_find_maxdepth_listings_follow_invalidation(self):
        fs = self._make_fs()
        self._serve_keys(fs, ("dir/direct", "dir/sub/nested"))
        assert sorted(fs.find("s3://bucket/dir", maxdepth=2)) == [
            "bucket/dir/direct",
            "bucket/dir/sub/nested",
        ]

        # A write below the subdirectory invalidates its cached listing.
        self._serve_keys(fs, ("dir/direct", "dir/sub/nested", "dir/sub/new"))
        fs.invalidate_cache("s3://bucket/dir/sub/new")
        assert sorted(fs.find("s3://bucket/dir", maxdepth=2)) == [
            "bucket/dir/direct",
            "bucket/dir/sub/nested",
            "bucket/dir/sub/new",
        ]

    def test_find_prefix_counts_levels_from_path(self):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)

        # Nothing directly under dir/ starts with "sub/deep/".
        assert fs.find("s3://bucket/dir", maxdepth=1, prefix="sub/deep/") == []
        assert fs.find("s3://bucket/dir", maxdepth=2, prefix="sub/deep/") == []
        assert fs.find("s3://bucket/dir", maxdepth=3, prefix="sub/deep/") == [
            "bucket/dir/sub/deep/file"
        ]
        assert sorted(fs.find("s3://bucket/dir", maxdepth=2, prefix="sub/")) == [
            "bucket/dir/sub/nested"
        ]
        # The directories above the prefix do not start with it, with or
        # without maxdepth.
        expected = [
            "bucket/dir",
            "bucket/dir/sub/deep",
            "bucket/dir/sub/deep/file",
            "bucket/dir/sub/nested",
        ]
        assert sorted(fs.find("s3://bucket/dir", maxdepth=3, prefix="sub/", withdirs=True)) == (
            expected
        )
        assert sorted(fs.find("s3://bucket/dir", prefix="sub/", withdirs=True)) == expected

    @pytest.mark.parametrize("maxdepth", [None, 1])
    def test_find_object_path_ignores_prefix(self, maxdepth):
        fs = self._make_fs()
        self._serve_keys(fs, self.FIND_KEYS)

        # As in fsspec, the object itself is returned when nothing is listed.
        assert fs.find("s3://bucket/dir/direct", maxdepth=maxdepth, prefix="x") == [
            "bucket/dir/direct"
        ]

    def test_refresh_evicts_cached_object_and_bucket_not_found(self):
        fs = self._make_fs()
        bucket = S3Object.directory("bucket")
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, self._file_object("key"))
        fs._listing_cache.put_lookup(S3Path("bucket"), {}, bucket)
        fs._listing_cache.put_buckets([bucket])

        def call(method, **kwargs):
            if method in (fs.core.client.head_object, fs.core.client.head_bucket):
                raise FileNotFoundError
            return {}

        fs.core.call.side_effect = call

        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/key", refresh=True)
        # The next lookups must not return the deleted object and bucket from the cache.
        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/key")
        assert not fs.exists("s3://bucket/key")
        with pytest.raises(FileNotFoundError):
            fs.info("s3://bucket", refresh=True)
        assert not fs.exists("s3://bucket")

    def test_exists_refresh_bypasses_cache(self):
        fs = self._make_fs()
        bucket = S3Object.directory("bucket")
        fs._listing_cache.put_lookup(S3Path("bucket", "key"), {}, self._file_object("key"))
        fs._listing_cache.put_lookup(S3Path("bucket"), {}, bucket)
        fs._listing_cache.put_buckets([bucket])

        def call(method, **kwargs):
            if method in (fs.core.client.head_object, fs.core.client.head_bucket):
                raise FileNotFoundError
            return {}

        fs.core.call.side_effect = call

        assert fs.exists("s3://bucket/key")
        assert fs.exists("s3://bucket")
        fs.core.call.assert_not_called()

        assert not fs.exists("s3://bucket/key", refresh=True)
        assert not fs.exists("s3://bucket", refresh=True)

    def test_missing_bucket_keeps_bucket_listing_without_it(self):
        fs = self._make_fs()
        fs._listing_cache.put_buckets([S3Object.directory("bucket")])
        fs.core.call.side_effect = FileNotFoundError

        assert not fs.exists("s3://missing")
        # Other buckets are still answered from the cached bucket listing.
        fs.core.call.reset_mock()
        assert fs.exists("s3://bucket")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("client_region", "kwargs", "expected"),
        [
            (
                "ap-northeast-1",
                {},
                {
                    "Bucket": "new-bucket",
                    "CreateBucketConfiguration": {"LocationConstraint": "ap-northeast-1"},
                },
            ),
            # us-east-1 takes no location constraint.
            ("us-east-1", {}, {"Bucket": "new-bucket"}),
            ("us-east-1", {"acl": "private"}, {"Bucket": "new-bucket", "ACL": "private"}),
            (
                "us-east-1",
                {"region_name": "eu-west-1"},
                {
                    "Bucket": "new-bucket",
                    "CreateBucketConfiguration": {"LocationConstraint": "eu-west-1"},
                },
            ),
            # GH-1372: the parameters of CreateBucket are passed, and the
            # others ignored.
            (
                "us-east-1",
                {"ObjectLockEnabledForBucket": True, "exist_ok": True},
                {"Bucket": "new-bucket", "ObjectLockEnabledForBucket": True},
            ),
        ],
        ids=["client-region", "us-east-1", "acl", "region-name", "api-params"],
    )
    def test_mkdir_creates_bucket(self, client_region, kwargs, expected):
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.exists = mock.MagicMock(return_value=False)
        fs.core.client.meta.region_name = client_region
        fs._listing_cache.put_buckets(["stale-bucket-listing"])

        fs.mkdir("s3://new-bucket", **kwargs)
        fs.core.call.assert_called_once_with(fs.core.client.create_bucket, **expected)
        # The cached bucket listing must be evicted.
        assert fs._listing_cache.get_buckets() is None

    def test_mkdir_rejects_invalid_acl(self):
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.exists = mock.MagicMock(return_value=False)

        with pytest.raises(ValueError, match="ACL"):
            fs.mkdir("s3://new-bucket", acl="invalid-acl")
        fs.core.call.assert_not_called()

    def test_mkdir_keeps_bucket_listing_on_failure(self):
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.exists = mock.MagicMock(return_value=False)
        fs.core.client.meta.region_name = "us-east-1"
        fs.core.call.side_effect = ValueError("Parameter validation failed")
        fs._listing_cache.put_buckets(["stale-bucket-listing"])

        with pytest.raises(ValueError, match="Parameter validation failed"):
            fs.mkdir("s3://new-bucket")
        # Nothing was created, so the cached bucket listing is kept.
        assert fs._listing_cache.get_buckets() is not None

    def test_mkdir_bucket_creation_disabled(self):
        # Bucket creation is disabled by default.
        fs = self._make_fs()
        fs.exists = mock.MagicMock(return_value=False)

        with pytest.raises(PermissionError, match="Bucket creation is disabled"):
            fs.mkdir("s3://new-bucket")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("path", ["s3://bucket", "s3://bucket/prefix"])
    @pytest.mark.parametrize(
        "cached",
        [("lookup", S3Path("bucket")), ("buckets",)],
        ids=["lookup", "bucket_listing"],
    )
    def test_mkdir_checks_bucket_without_cache(self, cached, path):
        # GH-1492: mkdir() decides on HeadBucket, so that the cached entry of
        # a bucket that another client has deleted neither makes it raise
        # FileExistsError nor skips the creation.
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.core.client.meta.region_name = "us-east-1"
        fs.core.call.side_effect = [s3_client_error("404", 404), {}]
        self._cache(fs, cached, value=[S3Object.directory("bucket")] if len(cached) == 1 else None)

        fs.mkdir(path)
        assert [c.args[0] for c in fs.core.call.call_args_list] == [
            fs.core.client.head_bucket,
            fs.core.client.create_bucket,
        ]

    def test_mkdir_bucket_without_bucket_creation_checks_bucket(self):
        # GH-1492: mkdir() of a bucket decides on HeadBucket also when it
        # cannot create the bucket, so that a cached entry of a bucket that
        # another client has deleted does not make it raise FileExistsError.
        fs = self._make_fs()
        fs.core.call.side_effect = s3_client_error("404", 404)
        self._cache(fs, ("lookup", S3Path("bucket")))

        with pytest.raises(PermissionError, match="Bucket creation is disabled"):
            fs.mkdir("s3://bucket")
        assert fs.core.call.call_args.args[0] is fs.core.client.head_bucket

    def test_mkdir_key_prefix_without_bucket_creation_uses_cache(self):
        # GH-1492: a key prefix of a filesystem that cannot create the bucket
        # is answered from the cache, as fsspec and pyarrow call makedirs()
        # before each write or for each partition directory.
        fs = self._make_fs()
        self._cache(fs, ("lookup", S3Path("bucket")))

        fs.mkdir("s3://bucket/prefix")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "error"), [("s3://bucket", FileExistsError), ("s3://bucket/prefix", None)]
    )
    def test_mkdir_access_denied_bucket_exists(self, path, error):
        # HeadBucket answers 403 for a bucket that exists but that the caller
        # may not access, which mkdir() does not create.
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.core.call.side_effect = s3_client_error("403", 403)

        with pytest.raises(error) if error else contextlib.nullcontext():
            fs.mkdir(path)
        fs.core.call.assert_called_once()
        assert fs.core.call.call_args.args[0] is fs.core.client.head_bucket

    def test_max_paths_lookups_of_uncached_paths_keep_entries(self):
        # GH-1492: with max_paths, only the reads of stored entries count
        # toward the entries kept, so that the lookups of the keys that the
        # cached listings answer do not push the listings out.
        fs = self._make_fs()
        fs.dircache = DirCache(max_paths=5)
        for i in range(5):
            fs._listing_cache.put_listing(f"bucket/d{i}", "/", [self._file_object(f"d{i}/x")])

        for i in range(5):
            assert fs.exists(f"s3://bucket/d{i}/x")
            assert fs._listing_cache.get_listing(f"bucket/d{i}", "/") is not None
        fs.core.call.assert_not_called()

    def test_max_paths_bucket_eviction_keeps_other_buckets(self):
        # GH-1492: the eviction of a bucket lists the keys without reading
        # them through max_paths, where reading one that had left the entries
        # kept pushed out the others, and emptied the cache.
        fs = self._make_fs()
        fs.allow_bucket_deletion = True
        fs.dircache = DirCache(max_paths=3)
        for i in range(5):
            fs._listing_cache.put_listing(f"other/d{i}", "/", [self._file_object(f"d{i}/x")])

        fs.rmdir("s3://bucket")
        # max_paths keeps the max_paths + 1 entries stored last, without the
        # first, which has left them.
        for i in range(1, 5):
            assert fs._listing_cache.get_listing(f"other/d{i}", "/") is not None

    def test_lookup_with_parameters_drops_expired_results(self, monkeypatch):
        # GH-1492: caching a lookup with parameters drops the results of the
        # path with other parameters that have expired, so that a path looked
        # up with ever new parameters, such as a rotated customer-provided
        # key, does not keep them.
        class Entry(S3Object):
            # An S3Object that can be referenced weakly.
            pass

        now = [1000.0]
        monkeypatch.setattr(time, "time", lambda: now[0])
        fs = self._make_fs()
        fs.dircache = DirCache(listings_expiry_time=10)
        cache = fs._listing_cache
        path = S3Path("bucket", "key")

        def entry():
            return Entry(init={}, type=S3ObjectType.S3_OBJECT_TYPE_FILE, bucket="bucket", key="key")

        expired = entry()
        expired_ref = weakref.ref(expired)
        cache.put_lookup(path, {"ExpectedBucketOwner": "1"}, expired)
        del expired
        now[0] += 5
        kept = entry()
        cache.put_lookup(path, {"ExpectedBucketOwner": "2"}, kept)
        now[0] += 6
        cache.put_lookup(path, {"ExpectedBucketOwner": "3"}, entry())

        gc.collect()
        assert expired_ref() is None
        assert cache.get_lookup(path, {"ExpectedBucketOwner": "2"}) is kept

    @pytest.mark.parametrize(
        ("write", "expected"),
        [
            pytest.param(lambda fs: fs.touch("s3://bucket/d/new"), [], id="touch"),
            pytest.param(lambda fs: fs.pipe_file("s3://bucket/d/new", b"aa"), [], id="pipe_file"),
            pytest.param(
                lambda fs: TestS3FileSystem._write_file(fs, "s3://bucket/d/new", "wb", 2),
                [],
                id="commit",
            ),
            pytest.param(lambda fs: fs.rm_file("s3://bucket/d/key"), [], id="rm_file"),
            pytest.param(lambda fs: fs.rm("s3://bucket/d/key"), [], id="rm"),
            pytest.param(lambda fs: fs.setxattr("s3://bucket/d/key", a="1"), [], id="setxattr"),
            pytest.param(
                lambda fs: fs.cp_file("s3://other/key", "s3://bucket/d/new"), [], id="cp_file"
            ),
            pytest.param(
                lambda fs: fs.invalidate_cache("s3://bucket/d/key"), [], id="invalidate_cache_key"
            ),
            pytest.param(
                lambda fs: fs.invalidate_cache("s3://bucket"),
                ["head_bucket"],
                id="invalidate_cache_bucket",
            ),
        ],
    )
    def test_write_keeps_bucket_lookup(self, write, expected):
        # GH-1492: writing an object does not change its bucket, whose cached
        # lookup still answers exists(); invalidating the bucket evicts it.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        requests = self._record_requests(fs)
        self._cache(fs, ("lookup", S3Path("bucket")))

        write(fs)
        requests.clear()
        assert fs.exists("s3://bucket")
        assert [name for name, _ in requests] == expected

    @pytest.mark.parametrize(
        ("write", "evicted", "kept"),
        [
            pytest.param(
                lambda fs: fs.rm_file("s3://bucket/d/key?versionId=v1"),
                [S3Path("bucket", "d/key", "v1"), S3Path("bucket", "d/key")],
                [S3Path("bucket", "d/key?versionId=v1"), S3Path("bucket", "d/key?version_id=v1")],
                id="rm_file_version",
            ),
            pytest.param(
                lambda fs: fs.pipe_file(S3Path("bucket", "d/key?versionId=v1"), b"a"),
                [S3Path("bucket", "d/key?versionId=v1")],
                [
                    S3Path("bucket", "d/key"),
                    S3Path("bucket", "d/key", "v1"),
                    S3Path("bucket", "d/key?version_id=v1"),
                ],
                id="pipe_file_key_with_query",
            ),
            # The key "/", whose path fsspec normalizes to that of the bucket.
            *(
                pytest.param(write, [S3Path("bucket", "/")], [S3Path("bucket")], id=f"{name}_slash")
                for name, write in {
                    "touch": lambda fs: fs.touch("s3://bucket//"),
                    "pipe_file": lambda fs: fs.pipe_file("s3://bucket//", b"a"),
                    "rm_file": lambda fs: fs.rm_file("s3://bucket//"),
                }.items()
            ),
        ],
    )
    def test_write_evicts_only_lookups_of_written_object(self, write, evicted, kept):
        # GH-1524: a write evicts the lookups of the object that its request
        # names, not those of the other paths that its path string can name.
        fs = self._make_fs()
        requests = self._record_requests(fs)
        self._cache(fs, *(("lookup", path) for path in evicted + kept))

        write(fs)
        requests.clear()
        for path in kept:
            fs.info(path)
        assert requests == []
        for path in evicted:
            fs.info(path)
        assert [name for name, _ in requests] == ["head_object"] * len(evicted)

    @pytest.mark.parametrize(
        ("path", "listed", "kept"),
        [
            pytest.param(
                S3Path("bucket", "dir/sub"),
                S3Object.directory("bucket", "dir/sub"),
                True,
                id="directory",
            ),
            pytest.param(
                S3Path("bucket", "dir/sub"),
                S3Object(
                    init={"Key": "dir/sub"},
                    type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                    bucket="bucket",
                    key="dir/sub",
                ),
                False,
                id="file",
            ),
            pytest.param(
                S3Path("bucket", "dir/sub"),
                S3Object.directory("bucket", "dir/other"),
                False,
                id="other",
            ),
            # GH-1511: a path that ends in a slash names the directory
            # without it, which the listing of its parent holds.
            pytest.param(
                S3Path("bucket", "dir/sub/"),
                S3Object.directory("bucket", "dir/sub"),
                True,
                id="trailing_slash",
            ),
            pytest.param(
                S3Path("bucket", "dir/sub/"),
                S3Object.directory("bucket", "dir/other"),
                False,
                id="trailing_slash_other",
            ),
        ],
    )
    def test_prefix_found_keeps_parent_listing_of_it(self, path, listed, kept):
        # GH-1492: a key prefix that the lookup of info() finds keeps the
        # cached listing of its parent if the listing lists it as a
        # directory, and evicts it otherwise. The listing is cached while
        # the prefix is listed, after the lookup of the object has evicted
        # the listings that list its name.
        fs = self._make_fs()
        # The listing that holds the directory of the path, named as listings
        # name it.
        parent = path.name.rstrip("/").rpartition("/")[0]

        def list_objects_v2(request):
            fs._listing_cache.put_listing(parent, "/", [listed])
            # A key below the prefix, as S3 lists the key prefix/x.
            return {"KeyCount": 1, "Contents": [{"Key": request["Prefix"] + "x", "Size": 1}]}

        self._record_requests(fs, exists=False, responses={"list_objects_v2": list_objects_v2})

        assert fs.info(path, refresh=True)["name"] == "bucket/dir/sub"
        assert (fs._listing_cache.get_listing(parent, "/") is not None) is kept

    @staticmethod
    def _store_responses(objects, uploads=()):
        # Answer HeadObject and ListObjectsV2 from objects, a dictionary of
        # key -> (size, ETag) that a test changes as another client would.
        # uploads are the keys of the multipart uploads in progress, whose
        # key prefixes a listing with a delimiter shows, as a directory bucket
        # lists them.
        def head_object(request):
            if request["Key"] not in objects:
                raise FileNotFoundError(request["Key"])
            size, etag = objects[request["Key"]]
            return {"ContentLength": size, "ETag": etag}

        def list_objects_v2(request):
            prefix, delimiter = request.get("Prefix", ""), request.get("Delimiter", "")
            contents, prefixes = [], []
            for key in sorted({*objects, *uploads}):
                rest = key[len(prefix) :]
                if not key.startswith(prefix):
                    continue
                if delimiter and delimiter in rest:
                    common = prefix + rest.split(delimiter, 1)[0] + delimiter
                    if common not in prefixes:
                        prefixes.append(common)
                elif key in objects:
                    size, etag = objects[key]
                    contents.append({"Key": key, "Size": size, "ETag": etag})
            return {
                "KeyCount": len(contents) + len(prefixes),
                "Contents": contents,
                "CommonPrefixes": [{"Prefix": p} for p in prefixes],
            }

        return {"head_object": head_object, "list_objects_v2": list_objects_v2}

    @pytest.mark.parametrize("with_parameters", [False, True], ids=["plain", "parameters"])
    @pytest.mark.parametrize(
        ("listing", "key", "etag"),
        [
            pytest.param(
                lambda fs: fs.ls("s3://bucket/dir", refresh=True),
                "dir/a",
                '"a2"',
                id="ls_changed",
            ),
            # The same size: only the ETag tells the objects apart.
            pytest.param(
                lambda fs: fs.ls("s3://bucket/dir", refresh=True),
                "dir/c",
                '"c2"',
                id="ls_etag_changed",
            ),
            # No ETag: only the size tells the objects apart.
            pytest.param(
                lambda fs: fs.ls("s3://bucket/dir", refresh=True),
                "dir/d",
                None,
                id="ls_size_changed",
            ),
            pytest.param(
                lambda fs: fs.ls("s3://bucket/dir", refresh=True), "dir/b", None, id="ls_deleted"
            ),
            # Below a directory that the listing no longer shows.
            pytest.param(
                lambda fs: fs.ls("s3://bucket/dir", refresh=True),
                "dir/sub/x",
                None,
                id="ls_directory_gone",
            ),
            pytest.param(
                lambda fs: fs.find("s3://bucket/dir", refresh=True),
                "dir/sub/x",
                None,
                id="find_deleted",
            ),
            pytest.param(
                lambda fs: fs.find("s3://bucket", refresh=True), "dir/a", '"a2"', id="find_changed"
            ),
        ],
    )
    def test_fresh_listing_evicts_contradicted_lookups(self, listing, key, etag, with_parameters):
        # GH-1525: the lookups, with and without lookup parameters, that a
        # fresh listing shows with other values or not at all are not used
        # any more.
        fs = self._make_fs()
        objects = {
            "dir/a": (1, '"a"'),
            "dir/b": (1, '"b"'),
            "dir/c": (1, '"c"'),
            "dir/d": (1, None),
            "dir/sub/x": (1, '"x"'),
        }
        self._record_requests(fs, responses=self._store_responses(objects))
        path = f"s3://bucket/{key}"
        lookup_kwargs = self.LOOKUP_KWARGS if with_parameters else {}
        fs.info(path, **lookup_kwargs)
        objects["dir/a"] = (4, '"a2"')
        objects["dir/c"] = (1, '"c2"')
        objects["dir/d"] = (4, None)
        del objects["dir/b"], objects["dir/sub/x"]

        listing(fs)
        if key not in objects:
            assert not fs.exists(path, **lookup_kwargs)
        else:
            info = fs.info(path, **lookup_kwargs)
            assert (info.size, info.etag) == objects[key]

    @pytest.mark.parametrize("maxdepth", [None, 2], ids=["recursive", "levels"])
    @pytest.mark.parametrize(
        ("path", "prefix", "directory"),
        [
            ("s3://bucket", "dir/", "dir"),
            ("s3://bucket/dir", "sub/", "dir/sub"),
            # A directory of an empty segment is named as listings name it.
            ("s3://bucket/dir", "/", "dir/"),
            ("s3://bucket", "/", ""),
        ],
    )
    def test_find_with_directory_prefix_is_listing_of_it(self, path, prefix, directory, maxdepth):
        # GH-1639: a prefix that ends in a slash lists one directory
        # completely, so the fresh listing evicts the lookups that it
        # contradicts, and is cached as the listing of that directory.
        fs = self._make_fs()
        changed, deleted = f"{directory}/a", f"{directory}/b"
        objects = {changed: (1, '"a"'), deleted: (1, '"b"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        for key in (changed, deleted):
            fs.info(S3Path("bucket", key), **self.LOOKUP_KWARGS)
        objects[changed] = (4, '"a2"')
        del objects[deleted]

        assert fs.find(path, prefix=prefix, maxdepth=maxdepth) == [f"bucket/{changed}"]
        assert fs.info(S3Path("bucket", changed), **self.LOOKUP_KWARGS).size == 4
        assert not fs.exists(S3Path("bucket", deleted), **self.LOOKUP_KWARGS)

        listing = fs._listing_cache.get_listing(f"bucket/{directory}", "/" if maxdepth else "")
        assert [f.size for f in listing] == [4]
        # A prefixed listing is not answered from the cache.
        requests.clear()
        fs.find(path, prefix=prefix, maxdepth=maxdepth)
        assert [name for name, _ in requests] == ["list_objects_v2"]

    def test_find_with_directory_prefix_found_empty_evicts_listings(self):
        # GH-1639: an empty listing of a prefix that ends in a slash shows the
        # directory gone.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"'), "top": (1, '"t"')}
        self._record_requests(fs, responses=self._store_responses(objects))
        assert fs.ls("s3://bucket/dir") == ["bucket/dir/a"]
        assert fs.ls("s3://bucket") == ["bucket/dir", "bucket/top"]
        del objects["dir/a"]

        assert fs.find("s3://bucket", prefix="dir/") == []
        # Checked first, before another request can evict the listing of the
        # directory.
        assert not fs.exists("s3://bucket/dir/a")
        assert fs.ls("s3://bucket") == ["bucket/top"]

    def test_find_with_key_prefix_keeps_cached_entries(self):
        # GH-1639: a prefix that does not end in a slash lists a range of
        # keys, which is the listing of no directory.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"'), "dir/b": (1, '"b"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        fs.find("s3://bucket/dir")
        assert fs.find("s3://bucket", prefix="dir/a") == ["bucket/dir/a"]

        requests.clear()
        assert fs.find("s3://bucket/dir") == ["bucket/dir/a", "bucket/dir/b"]
        assert requests == []

    def test_fresh_listing_keeps_lookups_that_agree(self):
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"'), "top": (1, '"t"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        fs.info("s3://bucket/dir/a", **self.LOOKUP_KWARGS)
        fs.info("s3://bucket/top")

        fs.ls("s3://bucket/dir", refresh=True)
        requests.clear()
        assert fs.info("s3://bucket/dir/a", **self.LOOKUP_KWARGS).size == 1
        assert fs.info("s3://bucket/top").size == 1
        assert requests == []

    def test_missing_object_evicts_listings_that_list_it_as_a_file(self):
        # GH-1525: a missing object evicts the recursive listings above it,
        # and a listing that lists a directory of its name is kept.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"'), "dir/sub/x": (1, '"x"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        fs.find("s3://bucket")
        del objects["dir/a"]

        assert not fs.exists("s3://bucket/dir/a", refresh=True)
        requests.clear()
        assert fs.find("s3://bucket") == ["bucket/dir/sub/x"]
        assert [name for name, _ in requests] == ["list_objects_v2"]

        assert fs.ls("s3://bucket/dir") == ["bucket/dir/sub"]
        assert (
            fs.info("s3://bucket/dir/sub", refresh=True).type
            == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        requests.clear()
        assert fs.ls("s3://bucket/dir") == ["bucket/dir/sub"]
        assert requests == []

    @pytest.mark.parametrize(
        ("check", "expected"),
        [
            pytest.param(lambda fs: fs.isdir("s3://bucket/dir"), False, id="isdir"),
            pytest.param(lambda fs: fs.ls("s3://bucket"), ["bucket/top"], id="parent_listing"),
            pytest.param(lambda fs: fs.find("s3://bucket"), ["bucket/top"], id="recursive_above"),
            pytest.param(lambda fs: fs.find("s3://bucket/dir"), [], id="other_delimiter"),
            pytest.param(lambda fs: fs.exists("s3://bucket/dir/a"), False, id="lookup_below"),
        ],
    )
    def test_empty_listing_evicts_entries_of_the_directory(self, check, expected):
        # GH-1525: an empty listing shows the directory gone, so the listings
        # that show it and the entries below it are not used any more. Each
        # case checks one of them first, before another request can repair
        # it.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"'), "top": (1, '"t"')}
        self._record_requests(fs, responses=self._store_responses(objects))
        fs.ls("s3://bucket")
        fs.find("s3://bucket")
        fs.find("s3://bucket/dir")
        fs.info("s3://bucket/dir/a")
        del objects["dir/a"]

        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/dir", refresh=True)
        assert check(fs) == expected

    def test_empty_listing_keeps_upload_prefix_of_directory_bucket(self):
        # GH-1525: a directory bucket lists the key prefix of a multipart
        # upload in progress, which has no key, so an empty listing of it
        # does not contradict the listing that shows it.
        fs = self._make_fs()
        bucket = "bucket--usw2-az1--x-s3"
        requests = self._record_requests(
            fs, responses=self._store_responses({"top": (1, '"t"')}, uploads=["dir/part"])
        )
        listed = [f"{bucket}/dir", f"{bucket}/top"]
        assert fs.ls(f"s3://{bucket}") == listed

        with pytest.raises(FileNotFoundError):
            fs.ls(f"s3://{bucket}/dir")
        requests.clear()
        assert fs.ls(f"s3://{bucket}") == listed
        assert requests == []

    def test_prefix_found_evicts_listing_of_directory_bucket(self):
        # GH-1525: in a directory bucket, a key prefix that the probe of
        # info() finds can be that of a multipart upload in progress, which
        # a listing of the bucket shows too, so a cached listing that does
        # not show it is evicted, and info() answers as the probe did.
        fs = self._make_fs()
        bucket = "bucket--usw2-az1--x-s3"
        uploads = []
        self._record_requests(
            fs, exists=False, responses=self._store_responses({"top": (1, '"t"')}, uploads)
        )
        assert fs.ls(f"s3://{bucket}") == [f"{bucket}/top"]
        uploads.append("dir/sub/part")

        assert fs.info(f"s3://{bucket}/dir", refresh=True).type == (
            S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        assert fs.info(f"s3://{bucket}/dir").type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        assert fs.ls(f"s3://{bucket}") == [f"{bucket}/dir", f"{bucket}/top"]

    def test_prefix_found_empty_evicts_listings_of_the_directory(self):
        # GH-1525: when the probe of info() finds no key below a path, the
        # directory is gone, as an empty listing shows.
        fs = self._make_fs()
        objects = {"dir/x": (1, '"x"'), "top": (1, '"t"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        assert fs.ls("s3://bucket") == ["bucket/dir", "bucket/top"]
        del objects["dir/x"]

        assert not fs.exists("s3://bucket/dir", refresh=True)
        requests.clear()
        assert not fs.exists("s3://bucket/dir")
        assert fs.ls("s3://bucket") == ["bucket/top"]
        assert [name for name, _ in requests] == [
            "head_object",
            "list_objects_v2",
            "list_objects_v2",
        ]

    def test_prefix_found_with_another_key_evicts_recursive_listing(self):
        # GH-1525: a key that the probe of info() lists below the directory
        # must be in a recursive listing above, even if that one lists other
        # keys below the directory.
        fs = self._make_fs()
        objects = {"d/old": (1, '"o"'), "top": (1, '"t"')}
        self._record_requests(fs, responses=self._store_responses(objects))
        assert fs.find("s3://bucket") == ["bucket/d/old", "bucket/top"]
        del objects["d/old"]
        objects["d/new"] = (1, '"n"')

        assert fs.info("s3://bucket/d", refresh=True).type == (
            S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        assert fs.find("s3://bucket") == ["bucket/d/new", "bucket/top"]

    @staticmethod
    def _probing(responses, truncated):
        # Answer the probe of info() (MaxKeys=1) with its page, truncated or
        # not.
        list_objects_v2 = responses["list_objects_v2"]

        def probe(request):
            response = list_objects_v2(request)
            if request.get("MaxKeys") == 1 and truncated:
                # The first entry only, as S3 answers MaxKeys=1 when more
                # follow.
                response["CommonPrefixes"] = response["CommonPrefixes"][:1]
                response["Contents"] = (
                    [] if response["CommonPrefixes"] else response["Contents"][:1]
                )
                response["KeyCount"] = len(response["CommonPrefixes"]) + len(response["Contents"])
                response["IsTruncated"] = True
            return response

        responses["list_objects_v2"] = probe
        return responses

    @pytest.mark.parametrize("truncated", [False, True], ids=["complete", "truncated"])
    def test_prefix_found_compares_a_file_of_its_page(self, truncated):
        # GH-1525: a file that the probe of info() lists below the directory
        # evicts its lookup and the listings that show it otherwise.
        fs = self._make_fs()
        objects = {"d/x": (1, '"x"')}
        self._record_requests(
            fs, responses=self._probing(self._store_responses(objects), truncated)
        )
        assert fs.info("s3://bucket/d/x").size == 1
        assert fs.ls("s3://bucket/d", detail=True)[0]["size"] == 1
        objects["d/x"] = (2, '"x2"')

        fs.info("s3://bucket/d", refresh=True)
        assert fs.info("s3://bucket/d/x").size == 2
        assert fs.ls("s3://bucket/d", detail=True)[0]["size"] == 2

    @pytest.mark.parametrize("truncated", [False, True], ids=["complete", "truncated"])
    def test_prefix_found_compares_a_directory_of_its_page(self, truncated):
        # GH-1525: a common prefix that the probe of info() lists below the
        # directory must be in a recursive listing above.
        fs = self._make_fs()
        objects = {"d/old/y": (1, '"y"'), "top": (1, '"t"')}
        self._record_requests(
            fs, responses=self._probing(self._store_responses(objects), truncated)
        )
        assert fs.find("s3://bucket") == ["bucket/d/old/y", "bucket/top"]
        del objects["d/old/y"]
        objects["d/new/y"] = (1, '"y"')

        fs.info("s3://bucket/d", refresh=True)
        assert fs.find("s3://bucket") == ["bucket/d/new/y", "bucket/top"]

    def test_prefix_found_on_a_truncated_page_evicts_recursive_listing_of_it(self):
        # GH-1525: a file that a truncated page of the probe of info() lists
        # must be in the recursive listing of the directory itself.
        fs = self._make_fs()
        objects = {"d/z": (1, '"z"')}
        self._record_requests(fs, responses=self._probing(self._store_responses(objects), True))
        assert fs.find("s3://bucket/d") == ["bucket/d/z"]
        objects["d/a"] = (1, '"a"')

        fs.info("s3://bucket/d", refresh=True)
        assert fs.find("s3://bucket/d") == ["bucket/d/a", "bucket/d/z"]

    def test_prefix_found_counted_without_entries_is_no_listing(self):
        # GH-1525: a probe page that counts keys without naming them does
        # not list the directory whole.
        fs = self._make_fs()
        objects = {"d/x": (1, '"x"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]

        def counted(request):
            if request.get("MaxKeys") == 1:
                return {"KeyCount": 1}
            return list_objects_v2(request)

        responses["list_objects_v2"] = counted
        requests = self._record_requests(fs, responses=responses)
        assert fs.ls("s3://bucket/d") == ["bucket/d/x"]

        fs.info("s3://bucket/d", refresh=True)
        requests.clear()
        assert fs.ls("s3://bucket/d") == ["bucket/d/x"]
        assert requests == []

    def test_prefix_found_counted_without_entries_evicts_recursive_listing_above(self):
        # GH-1525: a probe page that counts keys without naming them still
        # shows the directory, which a recursive listing above must show.
        fs = self._make_fs()
        objects = {"top": (1, '"t"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]

        def counted(request):
            if request.get("MaxKeys") == 1:
                return {"KeyCount": 1}
            return list_objects_v2(request)

        responses["list_objects_v2"] = counted
        self._record_requests(fs, responses=responses)
        assert fs.find("s3://bucket") == ["bucket/top"]
        objects["d/x"] = (1, '"x"')

        fs.info("s3://bucket/d", refresh=True)
        assert fs.find("s3://bucket") == ["bucket/d/x", "bucket/top"]

    def test_prefix_found_on_a_complete_page_shows_deleted_keys(self):
        # GH-1525: a complete page of the probe of info() lists the whole
        # directory, so a recursive listing above that lists another key in
        # it is stale, although the listed key agrees.
        fs = self._make_fs()
        objects = {"d/a": (1, '"a"'), "d/b": (1, '"b"')}
        self._record_requests(fs, responses=self._store_responses(objects))
        assert fs.find("s3://bucket") == ["bucket/d/a", "bucket/d/b"]
        del objects["d/b"]

        fs.info("s3://bucket/d", refresh=True)
        assert fs.find("s3://bucket") == ["bucket/d/a"]

    def test_prefix_found_on_a_truncated_page_keeps_entries_it_does_not_show(self):
        # GH-1525: a truncated page of the probe of info() proves only what it
        # shows, so a recursive listing above that agrees with it is kept,
        # with the keys that the page does not show.
        fs = self._make_fs()
        objects = {"d/a": (1, '"a"'), "d/b": (1, '"b"')}
        requests = self._record_requests(
            fs, responses=self._probing(self._store_responses(objects), True)
        )
        assert fs.find("s3://bucket") == ["bucket/d/a", "bucket/d/b"]

        fs.info("s3://bucket/d", refresh=True)
        requests.clear()
        assert fs.find("s3://bucket") == ["bucket/d/a", "bucket/d/b"]
        assert requests == []

    def test_prefix_found_of_slash_key_keeps_listing(self):
        # GH-1524: the key "/" names the directory "bucket/" of the keys that
        # start with "/", so its lookup keeps the listing of that directory.
        fs = self._make_fs()
        contents = {"KeyCount": 1, "Contents": [{"Key": "/x", "Size": 1}]}
        requests = self._record_requests(
            fs, exists=False, responses={"list_objects_v2": lambda request: contents}
        )
        path = S3Path("bucket", "/")

        assert fs.ls(path) == ["bucket//x"]
        assert fs.info(path)["type"] == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        requests.clear()
        assert fs.ls(path) == ["bucket//x"]
        assert requests == []

    def test_prefix_found_empty_of_slash_key_evicts_listing(self):
        # GH-1525: the directory of the key "/", which a listing names
        # "bucket/", is found empty as other directories are.
        fs = self._make_fs()
        objects = {"/x": (1, '"x"'), "top": (1, '"t"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        assert fs.ls("s3://bucket") == ["bucket/", "bucket/top"]
        del objects["/x"]

        with pytest.raises(FileNotFoundError):
            fs.info(S3Path("bucket", "/"), refresh=True)
        requests.clear()
        assert fs.ls("s3://bucket") == ["bucket/top"]
        assert [name for name, _ in requests] == ["list_objects_v2"]

    @pytest.mark.parametrize(
        "page",
        [
            {"KeyCount": 0, "IsTruncated": True},
            {"KeyCount": 0, "NextContinuationToken": "t"},
        ],
        ids=["truncated", "continuation_token"],
    )
    def test_prefix_found_empty_on_a_truncated_page_keeps_listings(self, page):
        # GH-1525: a probe whose page is empty but truncated does not show
        # the directory gone.
        fs = self._make_fs()
        objects = {"dir/x": (1, '"x"'), "top": (1, '"t"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]

        def truncated_probe(request):
            if request.get("MaxKeys") == 1 and "ContinuationToken" not in request:
                return dict(page)
            return list_objects_v2(request)

        responses["list_objects_v2"] = truncated_probe
        requests = self._record_requests(fs, responses=responses)
        assert fs.ls("s3://bucket") == ["bucket/dir", "bucket/top"]

        # The probe reads one page, whatever it answers.
        fs.exists("s3://bucket/dir", refresh=True)
        requests.clear()
        assert fs.ls("s3://bucket") == ["bucket/dir", "bucket/top"]
        assert requests == []

    def test_listing_of_upload_prefix_evicts_parent_of_directory_bucket(self):
        # GH-1525: in a directory bucket, a listing with the delimiter "/"
        # that shows a directory below another one, also the prefix of an
        # upload in progress, shows that one in the listing above it too.
        fs = self._make_fs()
        bucket = "bucket--usw2-az1--x-s3"
        uploads = []
        self._record_requests(
            fs, exists=False, responses=self._store_responses({"top": (1, '"t"')}, uploads)
        )
        assert fs.ls(f"s3://{bucket}") == [f"{bucket}/top"]
        uploads.append("dir/sub/part")

        assert fs.ls(f"s3://{bucket}/dir", refresh=True) == [f"{bucket}/dir/sub"]
        assert fs.info(f"s3://{bucket}/dir").type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY

    def test_listing_without_upload_prefix_evicts_listing_below_of_directory_bucket(self):
        # GH-1525: in a directory bucket, a listing with the delimiter "/"
        # that no longer shows a directory, whose upload was aborted, shows
        # that the cached listing of that directory is stale.
        fs = self._make_fs()
        bucket = "bucket--usw2-az1--x-s3"
        uploads = ["p/d/e/part"]
        requests = self._record_requests(
            fs, exists=False, responses=self._store_responses({"p/f": (1, '"f"')}, uploads)
        )
        assert fs.ls(f"s3://{bucket}/p/d") == [f"{bucket}/p/d/e"]
        uploads.clear()

        assert fs.ls(f"s3://{bucket}/p", refresh=True) == [f"{bucket}/p/f"]
        requests.clear()
        with pytest.raises(FileNotFoundError):
            fs.ls(f"s3://{bucket}/p/d")
        assert [name for name, _ in requests][:1] == ["list_objects_v2"]

    def test_prefix_found_with_a_key_evicts_recursive_listing_of_directory_bucket(self):
        # GH-1525: in a directory bucket, a probe of info() that lists a key
        # below the directory, not only the prefix of an upload, shows that a
        # recursive listing above without it is stale.
        fs = self._make_fs()
        bucket = "bucket--usw2-az1--x-s3"
        objects = {"top": (1, '"t"')}
        self._record_requests(fs, exists=False, responses=self._store_responses(objects))
        assert fs.find(f"s3://{bucket}") == [f"{bucket}/top"]
        objects["d/x"] = (1, '"x"')

        assert fs.info(f"s3://{bucket}/d", refresh=True).type == (
            S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        assert fs.find(f"s3://{bucket}") == [f"{bucket}/d/x", f"{bucket}/top"]

    @pytest.mark.parametrize("with_parameters", [False, True], ids=["plain", "parameters"])
    @pytest.mark.parametrize("key", ["dir/new", "dir/a"], ids=["created", "changed"])
    def test_lookup_evicts_contradicted_listings(self, with_parameters, key):
        # GH-1525: a lookup that finds a key that the cached listings do not
        # list, or list with other values, evicts them. A result with lookup
        # parameters is not used by a lookup without them.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        fs.ls("s3://bucket/dir")
        fs.find("s3://bucket")
        objects[key] = (4, '"n"')
        path = f"s3://bucket/{key}"
        lookup_kwargs = self.LOOKUP_KWARGS if with_parameters else {}

        assert fs.info(path, refresh=True, **lookup_kwargs).size == 4
        requests.clear()
        assert fs.info(path).size == 4
        assert [name for name, _ in requests] == (["head_object"] if with_parameters else [])
        assert fs.find("s3://bucket", detail=True)[f"bucket/{key}"]["size"] == 4
        assert fs.ls("s3://bucket/dir", detail=True)[-1]["size"] == 4

    def test_lookup_keeps_listings_that_agree(self):
        fs = self._make_fs()
        requests = self._record_requests(fs, responses=self._store_responses({"dir/a": (1, '"a"')}))
        fs.ls("s3://bucket/dir")
        fs.find("s3://bucket")

        assert fs.info("s3://bucket/dir/a", refresh=True, **self.LOOKUP_KWARGS).size == 1
        requests.clear()
        assert fs.ls("s3://bucket/dir") == ["bucket/dir/a"]
        assert fs.find("s3://bucket") == ["bucket/dir/a"]
        assert requests == []

    def test_lookup_evicts_lookup_of_another_version(self):
        # GH-1525: two current lookups of the same size and ETag that name
        # other versions describe other objects.
        fs = self._make_fs()
        fs.version_aware = True
        current = ["v1"]
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {
                    "ContentLength": 2,
                    "ETag": '"e"',
                    "VersionId": current[0],
                }
            },
        )
        assert fs.info("s3://bucket/key").version_id == "v1"
        current[0] = "v2"

        assert fs.info("s3://bucket/key", refresh=True, **self.LOOKUP_KWARGS).version_id == "v2"
        requests.clear()
        assert fs.info("s3://bucket/key").version_id == "v2"
        assert [name for name, _ in requests] == ["head_object"]

    def test_version_aware_lookup_with_parameters_pins_a_version(self):
        # GH-1525: a version-aware lookup with lookup parameters looks the
        # object up again when its cached result names no version to pin, as
        # one without them does.
        fs = self._make_fs()
        fs.version_aware = True
        versions = [None]

        def head_object(request):
            response = {"ContentLength": 2, "ETag": '"e"'}
            if versions[0]:
                response["VersionId"] = versions[0]
            return response

        requests = self._record_requests(fs, responses={"head_object": head_object})
        owner = {"ExpectedBucketOwner": "111122223333"}
        assert fs.metadata("s3://bucket/key", **owner).version_id is None
        versions[0] = "v1"

        assert fs.info("s3://bucket/key", **owner).version_id == "v1"
        assert [name for name, _ in requests] == ["head_object", "head_object"]

    def test_metadata_lookup_evicts_contradicted_listing(self):
        # GH-1525: metadata() with only lookup parameters is a lookup, whose
        # result the cache compares and keeps.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        requests = self._record_requests(fs, responses=self._store_responses(objects))
        fs.ls("s3://bucket/dir")
        objects["dir/a"] = (4, '"a2"')

        assert fs.metadata("s3://bucket/dir/a").content_length == 4
        requests.clear()
        assert fs.info("s3://bucket/dir/a").size == 4
        assert requests == []
        assert fs.ls("s3://bucket/dir", detail=True)[0]["size"] == 4

    def test_metadata_with_version_parameter_is_not_cached(self):
        # GH-1525: a VersionId parameter names a version that the path does
        # not name, so its result is not cached as the lookup of the version,
        # which info() names with the version.
        fs = self._make_fs()
        self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {
                    "ContentLength": 2,
                    "ETag": '"e"',
                    "VersionId": request.get("VersionId", "v2"),
                }
            },
        )

        assert fs.metadata("s3://bucket/key", VersionId="v1").version_id == "v1"
        assert fs.info("s3://bucket/key?versionId=v1")["name"] == "bucket/key?versionId=v1"
        assert fs.info("s3://bucket/key").version_id == "v2"

    @pytest.mark.parametrize("version_aware", [False, True])
    @pytest.mark.parametrize(("missing", "evicted"), [("v1", True), ("v0", False)])
    def test_missing_version_evicts_current_entry_naming_it(self, version_aware, missing, evicted):
        # GH-1525: a version found missing evicts the cached lookup of the
        # object that names it as the current version.
        fs = self._make_fs()
        fs.version_aware = version_aware
        current = ["v1"]

        def head_object(request):
            if request.get("VersionId", current[0]) != current[0]:
                raise FileNotFoundError(request["Key"])
            return {"ContentLength": 2, "ETag": '"e"', "VersionId": current[0]}

        requests = self._record_requests(fs, responses={"head_object": head_object})
        assert fs.info("s3://bucket/key").version_id == "v1"
        # Another client deletes v1, and v2 becomes current.
        current[0] = "v2"

        assert not fs.exists(f"s3://bucket/key?versionId={missing}")
        requests.clear()
        assert fs.info("s3://bucket/key").version_id == ("v2" if evicted else "v1")
        assert len(requests) == int(evicted)

    def test_missing_version_keeps_other_lookups_with_parameters(self):
        # GH-1525: a version found missing removes, of the results of a path
        # with lookup parameters, only those that name it.
        fs = self._make_fs()

        def head_object(request):
            response = {"ContentLength": 2, "ETag": '"e"'}
            if "ExpectedBucketOwner" in request:
                if request.get("VersionId", "v1") != "v1":
                    raise FileNotFoundError(request["Key"])
                response["VersionId"] = "v1"
            elif request.get("VersionId"):
                raise FileNotFoundError(request["Key"])
            return response

        requests = self._record_requests(fs, responses={"head_object": head_object})
        path = "s3://bucket/key"
        owner = {"ExpectedBucketOwner": "111122223333"}
        payer = {"RequestPayer": "requester"}
        assert fs.info(path, **owner).version_id == "v1"
        assert fs.info(path, **payer).version_id is None

        assert not fs.exists(f"{path}?versionId=v1")
        requests.clear()
        fs.info(path, **payer)
        assert requests == []
        fs.info(path, **owner)
        assert [name for name, _ in requests] == ["head_object"]

    @pytest.mark.parametrize(
        ("own", "sent", "unlisted"),
        [
            # A listing does not check a customer-provided key, so a lookup
            # that gives one is sent once, and then answered from its result,
            # also without the parameters.
            (
                {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32},
                ["head_object"],
                [],
            ),
            ({"RequestPayer": "requester"}, [], ["head_object"]),
        ],
        ids=["sse_c", "requester_pays"],
    )
    def test_lookup_with_filesystem_parameters_uses_cache(self, own, sent, unlisted):
        # GH-1525: a lookup with the filesystem's own authorization
        # parameters sends what one without them sends, so it uses the same
        # cached results, also the listings where they check the parameters.
        # Other values are cached apart, by all the parameters that the
        # request carries.
        fs = self._make_fs()
        fs._core = fs.core.with_request_kwargs(own)
        requests = self._record_requests(fs, responses=self._store_responses({"dir/a": (1, '"a"')}))
        fs.ls("s3://bucket/dir")
        requests.clear()

        assert fs.exists("s3://bucket/dir/a", **own)
        assert [name for name, _ in requests] == sent
        assert fs.info("s3://bucket/dir/a", **own).size == 1
        assert fs.info("s3://bucket/dir/a").size == 1
        assert [name for name, _ in requests] == sent
        # Without the listing, the lookup of the key answers if one was sent.
        fs.invalidate_cache("s3://bucket/dir")
        requests.clear()
        assert fs.info("s3://bucket/dir/a").size == 1
        assert [name for name, _ in requests] == unlisted
        requests.clear()
        other = {"ExpectedBucketOwner": "111122223333"}
        fs.info("s3://bucket/dir/a", **other)
        fs.info("s3://bucket/dir/a", **own, **other)
        assert requests == [("head_object", {"Bucket": "bucket", "Key": "dir/a", **own, **other})]

    def test_bucket_lookup_cached_by_expected_bucket_owner(self):
        # GH-1525: HeadBucket sends only ExpectedBucketOwner, so the other
        # lookup parameters do not send it again.
        fs = self._make_fs()
        requests = self._record_requests(fs, responses={"head_bucket": lambda request: {}})
        fs.info("s3://bucket")

        assert fs.info("s3://bucket", RequestPayer="requester").type == (
            S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        )
        assert fs.exists("s3://bucket", **self.LOOKUP_KWARGS)
        assert [name for name, _ in requests] == ["head_bucket", "head_bucket"]
        assert requests[-1] == (
            "head_bucket",
            {"Bucket": "bucket", "ExpectedBucketOwner": "111122223333"},
        )

    def test_bucket_lookup_with_object_parameters_uses_bucket_listing(self):
        # GH-1525: the parameters that HeadBucket does not send do not keep a
        # bucket lookup from the cached bucket listing.
        fs = self._make_fs()
        requests = self._record_requests(
            fs, responses={"list_buckets": lambda request: {"Buckets": [{"Name": "bucket"}]}}
        )
        fs.ls("")
        requests.clear()

        assert fs.info("s3://bucket", RequestPayer="requester")["name"] == "bucket"
        assert fs.exists("s3://bucket", SSECustomerAlgorithm="AES256", SSECustomerKey="k" * 32)
        assert requests == []

    def test_exists_ignores_other_keywords_for_listings(self):
        # GH-1525: exists() ignores keywords that are not request
        # parameters on which the authorization depends, also in deciding
        # whether the cached listings answer.
        fs = self._make_fs()
        fs.version_aware = True
        requests = self._record_requests(fs, responses=self._store_responses({"dir/a": (1, '"a"')}))
        fs.ls("s3://bucket/dir")
        requests.clear()

        assert fs.exists("s3://bucket/dir/a", SSECustomerKeyMd5="ignored")
        assert requests == []

    def test_bucket_lookup_with_owner_does_not_use_bucket_listing(self):
        # GH-1525: ListBuckets does not check ExpectedBucketOwner, so a
        # bucket lookup that gives it, even the filesystem's own, sends
        # HeadBucket instead of answering from the bucket listing.
        fs = self._make_fs()
        owner = {"ExpectedBucketOwner": "111122223333"}
        fs._core = fs.core.with_request_kwargs(owner)
        requests = self._record_requests(
            fs,
            responses={
                "list_buckets": lambda request: {"Buckets": [{"Name": "bucket"}]},
                "head_bucket": lambda request: {},
            },
        )
        fs.ls("")
        requests.clear()

        assert fs.exists("s3://bucket")
        assert requests == []
        assert fs.exists("s3://bucket", **owner)
        assert requests == [("head_bucket", {"Bucket": "bucket", **owner})]
        # Only the bucket listing cached again, which the lookup of the
        # bucket does not remove.
        fs.invalidate_cache("s3://bucket")
        requests.clear()
        assert fs.info("s3://bucket", **owner)["name"] == "bucket"
        assert requests == [("head_bucket", {"Bucket": "bucket", **owner})]

    @pytest.mark.parametrize(
        ("change", "cached"),
        [
            ("write", False),
            ("delete", False),
            ("invalidate", False),
            ("clear", False),
            # An invalidation of another bucket.
            ("other_bucket", True),
        ],
    )
    def test_lookup_answered_before_an_eviction_is_not_cached(self, change, cached):
        # GH-1525: a lookup whose request was answered before an
        # invalidation of its bucket through the filesystem, such as a write,
        # does not cache a result that may be stale.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        responses = self._store_responses(objects)
        head_object = responses["head_object"]
        requests = self._record_requests(fs, responses=responses)
        path = "s3://bucket/dir/a"

        def answered_then_changed(request):
            response = head_object(request)
            responses["head_object"] = head_object
            if change == "write":
                fs.pipe_file(path, b"aaaa")
            elif change == "delete":
                fs.rm(path)
            elif change == "invalidate":
                fs.invalidate_cache(path)
            elif change == "clear":
                fs.invalidate_cache()
            else:
                fs.invalidate_cache("s3://other/dir/a")
            return response

        responses["head_object"] = answered_then_changed
        assert fs.info(path).size == 1
        requests.clear()
        fs.exists(path)
        assert [name for name, _ in requests][:1] == ([] if cached else ["head_object"])

    def test_listing_answered_before_an_eviction_is_not_cached(self):
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]
        requests = self._record_requests(fs, responses=responses)

        def answered_then_written(request):
            responses["list_objects_v2"] = list_objects_v2
            response = list_objects_v2(request)
            fs.pipe_file("s3://bucket/dir/b", b"b")
            return response

        responses["list_objects_v2"] = answered_then_written
        assert fs.ls("s3://bucket/dir") == ["bucket/dir/a"]
        requests.clear()
        fs.ls("s3://bucket/dir")
        assert [name for name, _ in requests] == ["list_objects_v2"]

    @pytest.mark.parametrize("with_params", [False, True], ids=["plain", "with_params"])
    def test_lookup_interrupted_after_its_store_is_not_cached(self, with_params):
        # GH-1525: a lookup whose bucket is invalidated between its check and
        # its store, as by a write of another thread to another key, is
        # removed again even if an interrupt follows the store.
        fs = self._make_fs()
        lookup_kwargs = self.LOOKUP_KWARGS if with_params else {}
        path = "s3://bucket/dir/a"

        class InterruptingDirCache(DirCache):
            armed = False

            def __setitem__(self, key, value):
                armed, self.armed = self.armed, False
                if armed:
                    fs.invalidate_cache("s3://bucket/dir/other")
                super().__setitem__(key, value)
                if armed:
                    raise KeyboardInterrupt

        cache = InterruptingDirCache()
        fs.dircache = cache

        requests = self._record_requests(
            fs, responses={"head_object": lambda request: {"ContentLength": 2, "ETag": '"e"'}}
        )
        cache.armed = True
        with pytest.raises(KeyboardInterrupt):
            fs.info(path, **lookup_kwargs)
        requests.clear()
        fs.info(path, **lookup_kwargs)
        assert [name for name, _ in requests] == ["head_object"]

    def test_result_answered_before_an_eviction_leaves_fresh_answers(self):
        # GH-1525: a listing whose request was answered before a write is
        # not cached, and the lookup of the written object answers as it is
        # now, whether or not the stale listing evicted it.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]
        requests = self._record_requests(fs, responses=responses)

        def answered_then_written(request):
            responses["list_objects_v2"] = list_objects_v2
            response = list_objects_v2(request)
            fs.pipe_file("s3://bucket/dir/a", b"aaaa")
            objects["dir/a"] = (4, '"a2"')
            assert fs.info("s3://bucket/dir/a").size == 4
            return response

        responses["list_objects_v2"] = answered_then_written
        assert fs.ls("s3://bucket/dir", detail=True)[0]["size"] == 1
        assert fs.info("s3://bucket/dir/a").size == 4
        requests.clear()
        assert fs.ls("s3://bucket/dir", detail=True)[0]["size"] == 4
        assert [name for name, _ in requests] == ["list_objects_v2"]

    def test_refresh_answered_before_an_eviction_still_evicts_stale_entries(self):
        # GH-1525: a refreshed listing that is not cached, because another
        # key of its bucket was written meanwhile, still evicts the cached
        # listing that it contradicts.
        fs = self._make_fs()
        objects = {"dir/a": (1, '"a"')}
        responses = self._store_responses(objects)
        list_objects_v2 = responses["list_objects_v2"]
        requests = self._record_requests(fs, responses=responses)
        assert fs.ls("s3://bucket/dir", detail=True)[0]["size"] == 1
        objects["dir/a"] = (4, '"a2"')

        def answered_then_written(request):
            responses["list_objects_v2"] = list_objects_v2
            response = list_objects_v2(request)
            fs.pipe_file("s3://bucket/other/key", b"o")
            return response

        responses["list_objects_v2"] = answered_then_written
        assert fs.ls("s3://bucket/dir", refresh=True, detail=True)[0]["size"] == 4
        requests.clear()
        assert fs.ls("s3://bucket/dir", detail=True)[0]["size"] == 4
        assert [name for name, _ in requests] == ["list_objects_v2"]

    def test_bucket_listing_answered_before_a_bucket_deletion_is_not_cached(self):
        # GH-1525: a bucket listing answered before the filesystem deletes a
        # bucket is not cached.
        fs = self._make_fs()
        fs.allow_bucket_deletion = True
        buckets = ["bucket", "gone"]
        answers = []

        def list_buckets(request):
            listed = {"Buckets": [{"Name": b} for b in buckets]}
            if not answers:
                answers.append(listed)
                fs.rmdir("s3://gone")
                buckets.remove("gone")
            return listed

        requests = self._record_requests(fs, responses={"list_buckets": list_buckets})
        assert fs.ls("") == ["bucket", "gone"]
        requests.clear()
        assert fs.ls("") == ["bucket"]
        assert [name for name, _ in requests] == ["list_buckets"]

    # The access point ARNs of a bucket name, with a key below them.
    ACCESS_POINT_ARNS = pytest.mark.parametrize(
        ("arn", "key"),
        [
            ("arn:aws:s3:us-east-1:111122223333:accesspoint/myap", "dir/k"),
            ("arn:aws:s3:us-east-1:111122223333:accesspoint:myap", "logs/accesspoint/k"),
            ("arn:aws:s3-outposts:us-east-1:111122223333:outpost/op-1/accesspoint/myap", "k"),
            ("arn:aws:s3-outposts:us-east-1:111122223333:outpost/op-1/accesspoint:myap", "k"),
            ("arn:aws:s3-object-lambda:us-east-1:111122223333:accesspoint/myol", "dir/k"),
        ],
        ids=["slash", "colon", "outposts", "outposts_colon", "object_lambda"],
    )

    @ACCESS_POINT_ARNS
    def test_access_point_arn_lookup_answered_before_an_invalidation_is_not_cached(self, arn, key):
        # GH-1525: the bucket of an access point ARN, which contains the name
        # of the access point, is the one that an invalidation of its path
        # invalidates.
        fs = self._make_fs()
        path = S3Path(arn, key)
        answers = []

        def head_object(request):
            if not answers:
                answers.append(request)
                fs.invalidate_cache(f"s3://{arn}/{key}")
            return {"ContentLength": 2, "ETag": '"e"'}

        requests = self._record_requests(fs, responses={"head_object": head_object})
        fs.info(path)
        requests.clear()
        fs.info(path)
        assert [name for name, _ in requests] == ["head_object"]
        requests.clear()
        fs.info(path)
        assert requests == []
        fs._listing_cache.invalidate_bucket(arn)
        requests.clear()
        fs.info(path)
        assert [name for name, _ in requests] == ["head_object"]

    @ACCESS_POINT_ARNS
    def test_invalidation_below_access_point_arn_keeps_its_bucket_lookup(self, arn, key):
        # GH-1525: an invalidation of a path below an access point ARN keeps
        # the cached lookup of the access point, as for a bucket.
        fs = self._make_fs()
        requests = self._record_requests(fs, responses={"head_bucket": lambda request: {}})
        fs.info(S3Path(arn))
        requests.clear()

        fs.invalidate_cache(f"s3://{arn}/{key}")
        fs.info(S3Path(arn))
        assert requests == []

    def test_rmdir_deletes_bucket(self):
        fs = self._make_fs()
        fs.allow_bucket_deletion = True
        fs._listing_cache.put_buckets(["stale-bucket-listing"])

        fs.rmdir("s3://bucket")
        fs.core.call.assert_called_once_with(fs.core.client.delete_bucket, Bucket="bucket")
        # The cached bucket listing must be evicted.
        assert fs._listing_cache.get_buckets() is None

    @pytest.mark.parametrize(
        ("method", "responses", "error", "evicted"),
        [
            # HeadBucket finds the bucket missing, and CreateBucket creates it.
            ("mkdir", [FileNotFoundError, {}], None, True),
            ("rmdir", [{}], None, True),
            # NoSuchBucket: the bucket does not exist either.
            ("rmdir", [FileNotFoundError], FileNotFoundError, True),
            # BucketNotEmpty: the bucket and its objects still exist.
            ("rmdir", [OSError], OSError, False),
        ],
        ids=["mkdir", "rmdir", "rmdir-no-such-bucket", "rmdir-bucket-not-empty"],
    )
    def test_bucket_change_invalidates_bucket_cache(self, method, responses, error, evicted):
        # GH-1460: a bucket that has been created, deleted or found missing
        # by DeleteBucket holds none of the objects cached below it, which
        # another client may have deleted.
        fs = self._make_fs()
        fs.allow_bucket_creation = True
        fs.allow_bucket_deletion = True
        fs.core.client.meta.region_name = "us-east-1"
        fs.core.call.side_effect = responses
        key = S3Path("bucket", "dir/key")
        version = S3Path("bucket", "dir/key", "v1")
        bucket_entries = [
            ("buckets",),
            ("lookup", S3Path("bucket")),
            ("lookups", S3Path("bucket")),
            ("listing", "bucket", "/"),
            ("lookup", key),
            ("lookups", key),
            ("lookup", version),
            ("lookups", version),
            ("listing", "bucket/dir", "/"),
            ("listing", "bucket/dir", ""),
        ]
        # The entries of a bucket whose name starts with that of the bucket.
        other_entries = [
            ("lookup", S3Path("bucket-other", "dir/key")),
            ("listing", "bucket-other/dir", "/"),
        ]
        self._cache(fs, *bucket_entries, *other_entries)

        with pytest.raises(error) if error else contextlib.nullcontext():
            getattr(fs, method)("s3://bucket")
        expected = other_entries if evicted else bucket_entries + other_entries
        assert self._cached(fs, bucket_entries + other_entries) == expected

    def test_rmdir_bucket_deletion_disabled(self):
        # Bucket deletion is disabled by default.
        fs = self._make_fs()

        with pytest.raises(PermissionError, match="Bucket deletion is disabled"):
            fs.rmdir("s3://bucket")
        fs.core.call.assert_not_called()

    def test_touch_put_object(self):
        fs = self._make_fs()
        fs.core.call.return_value = {"ETag": '"e"', "ResponseMetadata": {"HTTPStatusCode": 200}}

        # GH-1383: the response as botocore returns it, as s3fs returns it.
        assert fs.touch("s3://bucket/key", ContentType="text/plain") == {
            "ETag": '"e"',
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        fs.core.call.assert_called_once_with(
            fs.core.client.put_object, Bucket="bucket", Key="key", ContentType="text/plain"
        )
        fs.core.call.reset_mock()
        # GH-1372: touch() writes no data, so a body is rejected.
        with pytest.raises(TypeError, match="empty object"):
            fs.touch("s3://bucket/key", Body=b"data")
        # GH-1383: the path sets the bucket and the key.
        with pytest.raises(TypeError, match="Key"):
            fs.touch("s3://bucket/key", Key="other")
        # A version of an object cannot be written.
        with pytest.raises(ValueError):  # noqa: PT011
            fs.touch("s3://bucket/key?versionId=v1")
        # GH-1522: nor a bucket, which is not looked up first.
        with pytest.raises(ValueError, match="Cannot touch the bucket"):
            fs.touch("s3://bucket", truncate=False)
        fs.core.call.assert_not_called()

    def test_touch_no_truncate_lookup(self):
        # GH-1372: the existence check of touch(truncate=False) sends the
        # lookup parameters of the call, and a key that is only a prefix of
        # other keys has no object, so it is created.
        fs = self._make_fs()
        requests = self._record_requests(
            fs,
            exists=False,
            responses={
                "list_objects_v2": lambda request: {
                    "KeyCount": 1,
                    "Contents": [{"Key": "dir/x"}],
                },
                "put_object": lambda request: {"ETag": '"e"'},
            },
        )
        sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}

        fs.touch("s3://bucket/dir", truncate=False, **sse_c)
        # GH-1522: one HeadObject of the key as written decides.
        assert [name for name, _ in requests] == ["head_object", "put_object"]
        heads = [request for name, request in requests if name == "head_object"]
        assert all(request.items() >= sse_c.items() for request in heads)
        (put,) = [request for name, request in requests if name == "put_object"]
        assert put == {"Bucket": "bucket", "Key": "dir", "IfNoneMatch": "*", **sse_c}

    @pytest.mark.parametrize("exists", [True, False], ids=["existing", "created_after_lookup"])
    def test_touch_no_truncate_keeps_object(self, exists):
        # GH-1522: touch(truncate=False) looks the object up without a cached
        # listing, which can predate an object created since, and sends
        # PutObject on the condition that no object exists, so that one
        # created after the lookup is not replaced either.
        fs = self._make_fs()
        fs._listing_cache.put_listing("bucket/dir", "/", [self._file_object("dir/other")])
        requests = self._record_requests(
            fs,
            precondition_failed=not exists,
            exists=exists,
            responses={"list_objects_v2": lambda request: {"KeyCount": 0}},
        )

        with pytest.raises(ValueError, match="existing file"):
            fs.touch("s3://bucket/dir/new", truncate=False)
        # The lookup that found the object, or the 412, replaces what the
        # stale cached listing says; exists() reuses that lookup.
        if exists:
            assert fs.exists("s3://bucket/dir/new")
        else:
            assert fs._listing_cache.get_listing("bucket/dir", "/") is None
        head = ("head_object", {"Bucket": "bucket", "Key": "dir/new"})
        put = ("put_object", {"Bucket": "bucket", "Key": "dir/new", "IfNoneMatch": "*"})
        assert requests == ([head] if exists else [head, put])

    def test_touch_no_truncate_folder_marker(self):
        # GH-1372: touch() writes the key as written, so an object at a key
        # that ends in a slash, such as a folder marker, is looked up as it
        # is and not replaced.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        with pytest.raises(ValueError, match="existing file"):
            fs.touch("s3://bucket/dir/", truncate=False)
        assert [request for name, request in requests if name == "head_object"] == [
            {"Bucket": "bucket", "Key": "dir/"}
        ]
        assert "put_object" not in [name for name, _ in requests]

    def test_modified_and_created(self):
        # modified() and created() return the LastModified of the object, and
        # None for a directory, which has no object.
        fs = self._make_fs()
        last_modified = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

        def head_object(request):
            if request["Key"] != "key":
                raise FileNotFoundError(request["Key"])
            return {"ContentLength": 2, "ETag": '"e"', "LastModified": last_modified}

        def list_objects_v2(request):
            if not "dir/x".startswith(request["Prefix"]):
                return {"KeyCount": 0}
            # A listed child has a time of its own, which is not the
            # directory's.
            child = {"Key": "dir/x", "LastModified": datetime(2026, 2, 3, tzinfo=UTC)}
            return {"KeyCount": 1, "Contents": [child]}

        self._record_requests(
            fs, responses={"head_object": head_object, "list_objects_v2": list_objects_v2}
        )

        assert fs.modified("s3://bucket/key") == last_modified
        assert fs.created("s3://bucket/key") == last_modified
        assert fs.modified("s3://bucket/dir") is None
        assert fs.created("s3://bucket/dir") is None

    def test_pipe_file_small_uses_put_object(self):
        fs = self._make_fs()
        fs.default_block_size = S3FileSystem.DEFAULT_BLOCK_SIZE
        fs.s3_additional_kwargs = {"ServerSideEncryption": "AES256"}
        requests = self._record_requests(fs)

        # The filesystem-level s3_additional_kwargs are merged with the
        # call-level kwargs, as in the open() path; max_workers is an open()
        # parameter and is not sent to PutObject.
        fs.pipe_file("s3://bucket/key", b"data", ContentType="text/plain", max_workers=2)
        assert requests == [
            (
                "put_object",
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "Body": b"data",
                    "ContentType": "text/plain",
                    "ServerSideEncryption": "AES256",
                },
            )
        ]

    @pytest.mark.parametrize(
        ("s3_additional_kwargs", "expected"),
        [
            # GH-1528: the s3_additional_kwargs of the call are selected for
            # PutObject, as open() selects them, so a read parameter is not
            # sent,
            (
                {"ChecksumMode": "ENABLED", "StorageClass": "STANDARD_IA"},
                {"ServerSideEncryption": "AES256", "StorageClass": "STANDARD_IA"},
            ),
            # and None means none, as in open().
            (None, {"ServerSideEncryption": "AES256"}),
        ],
        ids=["read_parameter", "none"],
    )
    def test_pipe_file_small_s3_additional_kwargs(self, s3_additional_kwargs, expected):
        fs = self._make_fs()
        fs.s3_additional_kwargs = {"ServerSideEncryption": "AES256", "ChecksumMode": "ENABLED"}
        requests = self._record_requests(fs)

        fs.pipe_file("s3://bucket/key", b"data", s3_additional_kwargs=s3_additional_kwargs)
        assert requests == [
            ("put_object", {"Bucket": "bucket", "Key": "key", "Body": b"data", **expected})
        ]
        requests.clear()
        # The keyword arguments are sent as given, as documented, and take
        # precedence over the s3_additional_kwargs (GH-1436).
        fs.pipe_file(
            "s3://bucket/key",
            b"data",
            s3_additional_kwargs={"StorageClass": "STANDARD_IA"},
            ChecksumMode="ENABLED",
            StorageClass="GLACIER_IR",
        )
        assert (requests[0][1]["ChecksumMode"], requests[0][1]["StorageClass"]) == (
            "ENABLED",
            "GLACIER_IR",
        )

    def test_asynchronous_ignored(self):
        # GH-1339: like fsspec's other synchronous filesystems, the registered "s3"
        # filesystem accepts asynchronous=True and stays synchronous, so that callers
        # such as zarr, which ask for it and wrap a filesystem whose async_impl is
        # False, keep working.
        fs = fsspec.filesystem(
            "s3",
            asynchronous=True,
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            skip_instance_cache=True,
        )
        assert isinstance(fs, S3FileSystem)
        assert not fs.async_impl

    @pytest.mark.parametrize(
        "call",
        PATH_CALLS,
    )
    def test_path_like_paths(self, monkeypatch, tmp_path, call):
        # GH-1380: an os.PathLike path is used as its string.
        outcomes = self._path_call_outcomes(monkeypatch, tmp_path, call, (str, OpaquePath))
        # Each call either sends a request or returns a value.
        assert outcomes[0][0] is not None or outcomes[0][1]
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize("call", PATH_CALLS)
    def test_chained_protocol_paths(self, request, monkeypatch, tmp_path, call):
        # GH-1491: a path with the "s3::" protocol of fsspec's chained URLs
        # names what the "s3://" path names, in every method. The methods
        # that parsed the path as given raised ValueError for it.
        outcomes = self._path_call_outcomes(monkeypatch, tmp_path, call, (s3_uri, chained_s3_uri))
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
        # GH-1491: a destination that starts with two protocols writes
        # nothing, also after a valid source; the methods that removed one
        # protocol before parsing the other wrote "bucket/new".
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"key"})
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            call(fs, dst)
        assert sorted(store) == ["key"]
        # GH-1491: the destination is checked before the source is looked up.
        assert requests == []

    def test_mapper_of_chained_root(self):
        # GH-1491: fsspec joins the root of a store with its keys, so the
        # root "s3::" named the keys "/bucket/key", which raised ValueError.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"key"})
        fs.get_mapper("s3::")["bucket/key"]
        assert [(name, r["Bucket"], r["Key"], "VersionId" in r) for name, r in requests] == [
            ("get_object", "bucket", "key", False)
        ]

    @pytest.mark.parametrize("protocol", [("other", "s3", "s3a"), "s3a"])
    def test_mapper_of_relative_root_in_subclass(self, monkeypatch, protocol):
        # A root that does not start with a "::" protocol of the class is
        # passed as it is, also when the class has other protocols: its check
        # touches the root as given, where a protocol added by fsspec would
        # not parse.
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=0))

        class Filesystem(S3FileSystem):
            pass

        Filesystem.protocol = protocol

        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/a", "key"})
        assert fs.get_mapper("bucket/dir", check=True).root == "bucket/dir"
        assert ("put_object", f"dir/{uuid.UUID(int=0).hex}", None) in s3_request_targets(requests)
        # A root with the first protocol of the class, chained, reads its keys.
        first = protocol if isinstance(protocol, str) else protocol[0]
        requests.clear()
        fs.get_mapper(f"{first}::")["bucket/key"]
        assert [(name, r["Bucket"], r["Key"], "VersionId" in r) for name, r in requests] == [
            ("get_object", "bucket", "key", False)
        ]

    def test_parent_of_subclass_root_marker(self):
        # GH-1491: as fsspec, the parent is joined to the root marker once.
        class Filesystem(S3FileSystem):
            root_marker = "/"

        assert Filesystem._parent("/bucket/a/key") == "/bucket/a"
        assert Filesystem._parent(Filesystem._parent("/bucket/a/key")) == "/bucket"

    @pytest.mark.parametrize("call", [c for c in PATH_CALLS if c.id != "unstrip_protocol"])
    def test_doubled_protocol_paths(self, monkeypatch, tmp_path, call):
        # GH-1491: one protocol is removed, and a path that starts with
        # another one names no bucket. The methods that removed the protocol
        # before parsing removed both, and wrote to "bucket/new".
        local = tmp_path / "local"
        local.mkdir()
        (local / "src").write_bytes(b"a")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"key", "dir/a"})
        before = sorted(store)
        with pytest.raises(ValueError, match="Invalid S3 path format s3://s3://bucket/"):
            call(fs, doubled_s3_uri, local)
        assert (requests, sorted(store), [f.name for f in local.iterdir()]) == ([], before, ["src"])

    @pytest.mark.parametrize(
        ("call", "removed", "written"),
        [
            # A caller's S3Path names the object of its key as written: the
            # folder marker "dir/", not the object "dir" that the path string
            # s3://bucket/dir/ is read as by the batch methods, ...
            pytest.param(lambda fs, p, local: fs.rm(p("dir/")), {"dir/"}, set(), id="rm"),
            pytest.param(
                lambda fs, p, local: fs.copy(p("dir/"), "s3://bucket/dst"),
                set(),
                {("copy_object", "dst", "dir/")},
                id="copy",
            ),
            pytest.param(
                lambda fs, p, local: fs.mv(p("dir/"), "s3://bucket/dst"),
                {"dir/"},
                {("copy_object", "dst", "dir/")},
                id="mv",
            ),
            pytest.param(
                lambda fs, p, local: fs.pipe(p("dir/"), b"x"),
                set(),
                {("put_object", "dir/", None)},
                id="pipe",
            ),
            pytest.param(
                lambda fs, p, local: fs.put(str(local / "src"), p("dir/")),
                set(),
                {("put_object", "dir/", None)},
                id="put",
            ),
            # ... and its directory is that of its key without the trailing
            # slashes, as for the path string; the object dir is no key below
            # it.
            pytest.param(
                lambda fs, p, local: fs.rm(p("dir/"), recursive=True),
                {"dir/", "dir/a", "dir/b"},
                set(),
                id="rm-recursive",
            ),
            pytest.param(
                lambda fs, p, local: fs.copy(p("dir/"), "s3://bucket/dst/", recursive=True),
                set(),
                {
                    ("copy_object", "dst/dir/", "dir/"),
                    ("copy_object", "dst/dir/a", "dir/a"),
                    ("copy_object", "dst/dir/b", "dir/b"),
                },
                id="copy-recursive",
            ),
            pytest.param(
                lambda fs, p, local: fs.put(str(local / "src"), p("x/")),
                set(),
                {("put_object", "x/src", None)},
                id="put-into-directory",
            ),
            # The key "/" is an object, not the bucket that the path string
            # s3://bucket// names.
            pytest.param(lambda fs, p, local: fs.rm(p("/")), {"/"}, set(), id="rm-slash"),
            pytest.param(
                lambda fs, p, local: fs.rm(p("/"), recursive=True),
                {"/"},
                set(),
                id="rm-slash-recursive",
            ),
        ],
    )
    def test_s3path_key_as_written(self, tmp_path, call, removed, written):
        # GH-1491: the batch methods took no S3Path before.
        (tmp_path / "src").write_bytes(b"a")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        keys = {"dir", "dir/", "dir/a", "dir/b", "x/y", "/"}
        store, requests = serve_s3_keys(fs, keys)
        call(fs, lambda key: S3Path("bucket", key), tmp_path)
        assert keys - store == removed
        assert {
            (name, r["Key"], r["CopySource"]["Key"] if name == "copy_object" else None)
            for name, r in requests
            if name in ("put_object", "copy_object")
        } == written

    def test_s3path_listings(self, tmp_path):
        # GH-1491: the listings of an S3Path list the directory of its key
        # without the trailing slashes, and look up its object as written.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"dir/", "dir/a", "x/y", "/", "key"})
        assert fs.ls(S3Path("bucket", "dir/")) == fs.ls("s3://bucket/dir/")
        assert fs.find(S3Path("bucket", "x/")) == ["bucket/x/y"]
        assert fs.ls(S3Path("bucket", "/")) == ["bucket//"]
        assert fs.glob(S3Path("bucket", "dir/")) == ["bucket/dir/"]
        assert fs.glob(S3Path("bucket", "key/")) == []
        assert fs.exists(S3Path("bucket", "x/"))
        with pytest.raises(FileNotFoundError):
            fs.ls(S3Path("bucket", "key/"))
        # get() with lists of both downloads the object of the key.
        fs.get([S3Path("bucket", "dir/")], [str(tmp_path / "marker")])
        assert (tmp_path / "marker").read_bytes() == b"aa"

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda fs, p: fs.isfile(p), id="isfile"),
            pytest.param(
                lambda fs, p: fs.cat_ranges(["s3://bucket/key", p], 0, 1), id="cat_ranges"
            ),
            pytest.param(lambda fs, p: fs.expand_path(["s3://bucket/key", p]), id="expand_path"),
            pytest.param(lambda fs, p: fs.cat(["s3://bucket/key", p]), id="cat"),
            pytest.param(
                lambda fs, p: fs.copy(["s3://bucket/key"], ["s3://bucket/new", p]),
                id="copy-unpaired",
            ),
            pytest.param(lambda fs, p: fs.pipe({"s3://bucket/new": b"x", p: b"y"}), id="pipe"),
        ],
    )
    @pytest.mark.parametrize("path", ["s3://bad bucket/k", "s3://bucket?versionId=v1"])
    def test_invalid_paths_raise_before_requests(self, call, path):
        # GH-1491: every path is checked before the first request:
        # isfile() returned False, cat_ranges() returned the error of the
        # range after reading the others, and expand_path() returned the
        # name of a literal path unchecked.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"key"})
        with pytest.raises(ValueError, match="Invalid S3 path"):
            call(fs, path)
        assert (requests, store) == ([], {"key"})

    def test_mv_same_path_in_other_spelling(self):
        # GH-1491: the paths are compared without their protocols, so a move
        # onto the same path written with another protocol sends nothing, as
        # one onto the same string.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"key"})
        fs.mv("s3://bucket/key", "s3a://bucket/key")
        assert (requests, store) == ([], {"key"})

    def test_reopen_s3path_of_literal_key(self):
        # GH-1491: a file opened with an S3Path of a key that ends in what
        # looks like a version query reopens that key; the path string of
        # the file names the version, and reopening raised AttributeError.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"a/x?versionId=v1", "a/x"})
        with fs.open(S3Path("bucket", "a/x?versionId=v1")) as f:
            assert f.path == "bucket/a/x?versionId=v1"
            reopen, args = f.__reduce__()
        requests.clear()
        with reopen(*args) as g:
            assert g.read() == b"aa"
        assert {(r["Key"], "VersionId" in r) for _, r in requests} == {("a/x?versionId=v1", False)}
        # The path string of a file pickled by an earlier version is read as
        # a path string.
        with S3File._reopen(fs, "bucket/a/x?versionId=v1", 0, {}, {}) as h:
            assert (h.key, h.version_id) == ("a/x", "v1")

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("s3://bucket/k.gz?versionID=v1", "bucket/k.gz?versionId=v1"),
            ("s3://bucket/k.gz?versionId=v1", "bucket/k.gz?versionId=v1"),
        ],
    )
    def test_open_path_and_compression(self, path, expected):
        # GH-1491: a file names its path by the converted S3Path, and the
        # codec of "infer" is that of the extension of the key; the path
        # string ended in the version query, which named no codec.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store_s3_objects(fs, {"k.gz": gzip.compress(b"data")})
        with fs.open(path, "rb", compression="infer") as f:
            assert f.file.path == expected
            assert f.read() == b"data"

    @pytest.mark.parametrize(
        ("call", "written"),
        [
            pytest.param(
                lambda fs, local: fs.copy("s3://bucket/in/x", S3Path("bucket", "/")),
                ("copy_object", "/x"),
                id="copy",
            ),
            pytest.param(
                lambda fs, local: fs.mv("s3://bucket/in/x", S3Path("bucket", "/")),
                ("copy_object", "/x"),
                id="mv",
            ),
            pytest.param(
                lambda fs, local: fs.put(str(local / "x"), S3Path("bucket", "/")),
                ("put_object", "/x"),
                id="put",
            ),
        ],
    )
    def test_s3path_directory_of_slash_key(self, tmp_path, call, written):
        # GH-1491: below the directory of the key "/", the keys that start
        # with "/", a file x is written to the key "/x", not to x at the top
        # of the bucket, where it would overwrite another object.
        (tmp_path / "x").write_bytes(b"a")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"/child", "in/x", "x"})
        call(fs, tmp_path)
        assert [
            (name, r["Key"]) for name, r in requests if name in ("put_object", "copy_object")
        ] == [written]

    def test_put_below_versioned_s3path_raises(self, tmp_path):
        # GH-1491: nothing is written below a version, as for a path string.
        for name in ("a", "b"):
            (tmp_path / name).write_bytes(b"a")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs, {"out/k"})
        with pytest.raises(ValueError, match="version"):
            fs.put([str(tmp_path / "a"), str(tmp_path / "b")], S3Path("bucket", "out", "v1"))
        assert store == {"out/k"}

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(
                lambda fs, local: fs.copy(
                    ["s3://bucket/src"], ["s3://bucket/out", "s3://bad*/key"]
                ),
                id="copy-glob-like",
            ),
            pytest.param(
                lambda fs, local: fs.copy(["s3://bucket/src"], ["s3://bucket/out", "/"]),
                id="copy-root",
            ),
            pytest.param(
                lambda fs, local: fs.get(
                    ["s3://bucket/src", "s3://bad*/key"],
                    [str(local / "one"), str(local / "two")],
                    batch_size=1,
                ),
                id="get",
            ),
        ],
    )
    def test_paired_lists_hold_literal_paths(self, tmp_path, call):
        # GH-1491: the paths of a list paired with another list are used as
        # written, so a glob character makes no pattern of them there; such a
        # path, or the root, raised only after the other pairs were copied or
        # downloaded, or not at all.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"src"})
        with pytest.raises(ValueError, match="Invalid S3 path"):
            call(fs, tmp_path)
        assert (requests, store, list(tmp_path.iterdir())) == ([], {"src"}, [])

    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            # A version of a key that ends in a slash is an object, also in a
            # recursive get, which created a local directory instead.
            pytest.param(
                lambda fs, local: fs.get(
                    S3Path("bucket", "dir/", "v1"), str(local / "out"), recursive=True
                ),
                {"out": b"aa"},
                id="version-recursive",
            ),
            # Into a local directory, the key dir/ is named dir; the path
            # dir/ was created as a directory and then opened for writing.
            pytest.param(
                lambda fs, local: fs.get(S3Path("bucket", "dir/"), str(local)),
                {"dir": b"aa"},
                id="into-directory",
            ),
            # One destination in a list, for one expanded source.
            pytest.param(
                lambda fs, local: fs.get(
                    S3Path("bucket", "x"), [str(local / "out")], recursive=True
                ),
                {"out": b"aa"},
                id="list-destination",
            ),
        ],
    )
    def test_get_s3path_object(self, tmp_path, call, expected):
        # GH-1491: get() of a caller's S3Path downloads the object of its key.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"dir/", "x"})
        call(fs, tmp_path)
        assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == expected

    def test_mv_version_of_marker_into_directory(self):
        # GH-1491: a version of the key dir/ moved into a directory is named
        # dir/ there, not the folder marker of the directory itself.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/", "out/"})
        fs.mv(S3Path("bucket", "dir/", "v1"), "s3://bucket/out/")
        assert [r["Key"] for name, r in requests if name == "copy_object"] == ["out/dir/"]

    def test_get_keeps_an_explicit_local_path(self, tmp_path):
        # GH-1491: a local path given in a list is used as given; only one
        # that get() names after a key that ends in a slash drops the slash.
        saved = tmp_path / "saved"
        saved.write_bytes(b"keep")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"x"})
        with contextlib.suppress(OSError):
            fs.get(S3Path("bucket", "x"), [f"{saved}/"])
        assert saved.read_bytes() == b"keep"

    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            # The destination itself, given as a directory, is not taken for
            # the file of an object named after an empty basename.
            pytest.param(
                lambda fs, local: fs.get([S3Path("bucket", "dir/", "v1")], f"{local}/saved/"),
                {"saved": b"keep"},
                id="list-into-file-path",
            ),
            # A version is one object, also in a recursive get() into a
            # directory, where it is named after its key without the slash.
            pytest.param(
                lambda fs, local: fs.get(
                    S3Path("bucket", "dir/", "v1"), str(local / "out"), recursive=True
                ),
                {"saved": b"keep", "out/dir": b"aa"},
                id="version-into-directory",
            ),
        ],
    )
    def test_get_version_of_marker(self, tmp_path, call, expected):
        # GH-1491: get() of a version of the key dir/.
        (tmp_path / "saved").write_bytes(b"keep")
        (tmp_path / "out").mkdir()
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"dir/"})
        with contextlib.suppress(OSError):
            call(fs, tmp_path)
        assert {
            p.relative_to(tmp_path).as_posix(): p.read_bytes()
            for p in tmp_path.rglob("*")
            if p.is_file()
        } == expected

    def test_put_into_list_of_s3path(self, tmp_path):
        # GH-1491: a list of destinations may hold an S3Path, written at its
        # key as written; it raised AttributeError.
        (tmp_path / "x").write_bytes(b"a")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, _ = serve_s3_keys(fs, set())
        fs.put(str(tmp_path / "x"), [S3Path("bucket", "out/")])
        assert store == {"out/"}

    def test_glob_s3path_arguments(self):
        # GH-1491: glob() of an S3Path checks maxdepth, as fsspec does, and
        # looks the path up with refresh, bypassing the cache.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"k"})
        with pytest.raises(ValueError, match="maxdepth"):
            fs.glob(S3Path("bucket", "k"), maxdepth=0)
        assert requests == []
        fs.glob(S3Path("bucket", "k"))
        fs.glob(S3Path("bucket", "k"), refresh=True)
        assert [name for name, _ in requests] == ["head_object", "head_object"]

    def test_subclass_root_marker(self):
        # GH-1491: a subclass whose root marker is "/" reads "/" as the root
        # of the filesystem, as before; the entry parsed it as a bucket.
        class Filesystem(S3FileSystem):
            root_marker = "/"

        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, set())
        assert fs.info("/")["type"] == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        assert fs.exists("/")

    def test_mkdir_s3path_access_point(self):
        # GH-1491: mkdir() of an S3Path looks its bucket up as an S3Path, also
        # an access point ARN, which no path string can name.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, set())
        arn = "arn:aws:s3:us-east-1:123456789012:accesspoint/ap"
        with pytest.raises(FileNotFoundError):
            fs.mkdir(S3Path(arn, "dir"), create_parents=False)

    def test_open_contracts(self):
        # GH-1491: open() passes the mode by keyword, as fsspec's open() does,
        # and an empty codec name is not one of fsspec, as before.
        class Filesystem(S3FileSystem):
            def _open(self, path, *, mode="rb", **kwargs):
                return super()._open(path, mode=mode, **kwargs)

        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"k"})
        with fs.open("s3://bucket/k", "rb") as f:
            assert f.read() == b"aa"
        with pytest.raises(ValueError, match="Compression type"):
            fs.open("s3://bucket/k", "wb", compression="")

    def test_isfile_uses_info(self):
        # GH-1491: isfile() looks the path up with info(), which a subclass
        # may override, as fsspec's isfile() does.
        class Filesystem(S3FileSystem):
            def info(self, path, **kwargs):
                return {"name": "bucket/virtual", "type": S3ObjectType.S3_OBJECT_TYPE_FILE}

        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, set())
        assert fs.isfile("s3://bucket/virtual")
        assert requests == []

    @pytest.mark.parametrize("call", [c for c in PATH_CALLS if c.id != "glob"])
    def test_s3path_paths(self, request, monkeypatch, tmp_path, call):
        # GH-1491: every method takes an S3Path, which names what the path
        # string of its bucket and key names; most raised AttributeError. A
        # glob pattern is a string: an S3Path is a literal there.
        outcomes = self._path_call_outcomes(monkeypatch, tmp_path, call, (s3_uri, typed_s3_path))
        if request.node.callspec.id == "tree":
            # tree() names its root by the path as given, an S3Path by str().
            root, _, rest = outcomes[1][0].partition("\n")
            assert root == "bucket/dir"
            outcomes[1] = (f"s3://bucket/dir\n{rest}", *outcomes[1][1:])
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize("call", PATH_CALLS)
    def test_subclass_protocol_paths(self, request, monkeypatch, tmp_path, call):
        # GH-1491: a subclass reads the paths of every method with its own
        # protocols; the methods that parsed the path as given rejected them.
        class Filesystem(S3FileSystem):
            protocol = ("other",)

        outcomes = self._path_call_outcomes(
            monkeypatch, tmp_path, call, (s3_uri, other_uri), (S3FileSystem, Filesystem)
        )
        if request.node.callspec.id in ("tree", "unstrip_protocol", "get_mapper"):
            # These name the path with the protocol of the class.
            outcomes[1] = (outcomes[1][0].replace("other://", "s3://"), *outcomes[1][1:])
        assert outcomes[1] == outcomes[0]

    @pytest.mark.parametrize("call", [c for c in PATH_CALLS if c.id != "unstrip_protocol"])
    @pytest.mark.parametrize("convert", [s3_uri, other_doubled_uri])
    def test_subclass_rejects_other_protocols(self, monkeypatch, tmp_path, call, convert):
        # GH-1491: a path with a protocol that is not one of the class names
        # no bucket, also after a protocol of the class. The methods that
        # removed the protocol of the class parsed the rest with s3:// and
        # read "bucket/...".
        class Filesystem(S3FileSystem):
            protocol = ("other",)

        local = tmp_path / "local"
        local.mkdir()
        (local / "src").write_bytes(b"a")
        fs = Filesystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"key", "dir/a"})
        before = sorted(store)
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            call(fs, convert, local)
        assert (requests, sorted(store), [f.name for f in local.iterdir()]) == ([], before, ["src"])

    def _path_call_outcomes(self, monkeypatch, tmp_path, call, converters, classes=None):
        """Run a call of ``PATH_CALLS`` with each converter of its paths, on a fresh store.

        Args:
            monkeypatch: The pytest fixture.
            tmp_path: The local directory of the calls.
            call: The call.
            converters: The converters of the paths.
            classes: The filesystem class of each converter; ``S3FileSystem``
                for all of them if None.

        Returns:
            The result, the requests, the keys of the store and the local
            files of each call.
        """
        # The check of get_mapper() writes a key named by uuid4().
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=0))
        outcomes = []
        for convert, cls in zip(
            converters, classes or [S3FileSystem] * len(converters), strict=True
        ):
            local = tmp_path / convert.__name__
            local.mkdir()
            (local / "src").write_bytes(b"a")
            fs = cls(key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True)
            store, requests = serve_s3_keys(fs, {"key", "dir/a"})
            result = call(fs, convert, local)
            files = sorted(f.relative_to(local).as_posix() for f in local.rglob("*"))
            outcomes.append((result, sorted(map(repr, requests)), sorted(store), files))
        return outcomes

    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            pytest.param(
                lambda fs, seq, local, cb: fs.copy(
                    seq(["bucket/dir/b", "bucket/dir/a"]), seq(["bucket/x", "bucket/y"])
                ),
                [("dir/a", None, "y"), ("dir/b", None, "x")],
                id="copy",
            ),
            pytest.param(
                lambda fs, seq, local, cb: fs.mv(
                    seq(["bucket/dir/b", "bucket/dir/a"]), seq(["bucket/x", "bucket/y"])
                ),
                [("dir/a", None, "y"), ("dir/b", None, "x")],
                id="mv",
            ),
            pytest.param(
                lambda fs, seq, local, cb: fs.get(
                    seq(["bucket/dir/b", "bucket/dir/a"]),
                    seq([f"{local}/x", f"{local}/y"]),
                    callback=cb,
                ),
                [("bucket/dir/a", "y"), ("bucket/dir/b", "x")],
                id="get",
            ),
            pytest.param(
                lambda fs, seq, local, cb: fs.put(
                    seq([f"{local}/b", f"{local}/a"]), seq(["bucket/x", "bucket/y"]), callback=cb
                ),
                [("a", "bucket/y"), ("b", "bucket/x")],
                id="put",
            ),
        ],
    )
    @pytest.mark.parametrize(
        "seq",
        [
            pytest.param(lambda p: list(p), id="list"),
            pytest.param(lambda p: tuple(p), id="tuple"),
            # The sources end in "b", the destinations in "x".
            pytest.param(lambda p: tuple(p) if p[0].endswith("b") else list(p), id="tuple-list"),
            pytest.param(lambda p: list(p) if p[0].endswith("b") else tuple(p), id="list-tuple"),
            # A tuple that is also path-like, and looks file-like, is still a
            # tuple of paths.
            pytest.param(lambda p: PathTuple(p), id="path-like-tuple"),
        ],
    )
    def test_sequence_paths_pair_in_order(self, tmp_path, call, expected, seq):
        # GH-1482: a tuple of sources is paired in order with the
        # destinations, as a list is, instead of being expanded and sorted.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/a", "dir/b"})
        (tmp_path / "a").write_bytes(b"a")
        (tmp_path / "b").write_bytes(b"b")
        callback = BranchRecordingCallback()
        call(fs, seq, tmp_path, callback)

        def name(path):
            # The local paths by their names.
            return path if path.startswith("bucket/") else os.path.basename(path)

        pairs = s3_copy_targets(requests) or sorted(
            (name(s), name(d)) for s, d in zip(callback.sources, callback.destinations, strict=True)
        )
        assert pairs == expected

    @pytest.mark.usefixtures("isolated_aws_config")
    def test_requester_pays(self):
        # GH-969: RequestPayer is sent only with the operations that accept
        # it, and one given to a call does not conflict with it (GH-946).
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            requester_pays=True,
            skip_instance_cache=True,
        )
        head_object = {"ContentLength": 1, "ETag": '"e"'}
        with Stubber(fs.core.client) as stubber:
            stubber.add_response("head_bucket", {}, {"Bucket": "bucket"})
            stubber.add_response(
                "head_object",
                head_object,
                {"Bucket": "bucket", "Key": "key", "RequestPayer": "requester"},
            )
            stubber.add_response(
                "head_object",
                head_object,
                {"Bucket": "bucket", "Key": "key2", "RequestPayer": "requester"},
            )
            fs.info("s3://bucket")
            fs.metadata("s3://bucket/key")
            fs.metadata("s3://bucket/key2", RequestPayer="requester")
            stubber.assert_no_pending_responses()
        assert fs.sign("s3://bucket/key").startswith("https://")

    def test_s3_additional_kwargs_authorization(self):
        # GH-1372: the authorization parameters of s3_additional_kwargs are
        # sent with every request that accepts them, listings and copies
        # included, and with a copy also for its source; the others are not,
        # and the parameters of a call take precedence.
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            s3_additional_kwargs={
                "RequestPayer": "requester",
                "ExpectedBucketOwner": "111122223333",
                "SSECustomerAlgorithm": "AES256",
                "SSECustomerKey": "k" * 32,
                "StorageClass": "STANDARD_IA",
            },
            skip_instance_cache=True,
        )
        responses = {
            "HeadObject": {"ContentLength": 1, "ETag": '"e"'},
            "GetObject": {"Body": io.BytesIO(b"a")},
            "ListObjectsV2": {"KeyCount": 1, "Contents": [{"Key": "dir/x", "Size": 1}]},
            "CopyObject": {"CopyObjectResult": {"ETag": '"c"'}},
            "DeleteObject": {},
        }
        requests = []

        def call(operation, params):
            requests.append((operation, params))
            return responses[operation]

        fs.core.client._make_api_call = call
        fs.cat_file("s3://bucket/key")
        fs.ls("s3://bucket/dir")
        # The expansion and pairing of the paths are sent with them too.
        fs.copy("s3://bucket/key", "s3://bucket/key2")
        fs.rm_file("s3://bucket/key", ExpectedBucketOwner="444455556666")

        owner = {"ExpectedBucketOwner": "111122223333", "RequestPayer": "requester"}
        sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}
        operations = [operation for operation, _ in requests]
        assert {"GetObject", "ListObjectsV2", "HeadObject", "CopyObject"} <= set(operations)
        assert operations[-1] == "DeleteObject"
        for operation, params in requests[:-1]:
            expected = {**owner, **(sse_c if operation in {"GetObject", "HeadObject"} else {})}
            if operation == "CopyObject":
                expected = {
                    **owner,
                    **sse_c,
                    "ExpectedSourceBucketOwner": "111122223333",
                    "CopySourceSSECustomerAlgorithm": "AES256",
                    "CopySourceSSECustomerKey": "k" * 32,
                }
            assert {
                k: v
                for k, v in params.items()
                if k
                not in {
                    "Bucket",
                    "Key",
                    "CopySource",
                    "Prefix",
                    "Delimiter",
                    "MaxKeys",
                    "ContinuationToken",
                }
            } == expected, operation
        assert requests[-1][1] == {
            "Bucket": "bucket",
            "Key": "key",
            "ExpectedBucketOwner": "444455556666",
            "RequestPayer": "requester",
        }

    def test_s3_additional_kwargs_none(self, tmp_path):
        # GH-1528: s3_additional_kwargs=None means none, as in open_async(),
        # for open() and put_file() as for pipe_file().
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.s3_additional_kwargs = {"ServerSideEncryption": "AES256"}
        requests = self._record_requests(fs)
        lpath = tmp_path / "data"
        lpath.write_bytes(b"x")

        with fs.open("s3://bucket/key", "wb", s3_additional_kwargs=None) as f:
            f.write(b"x")
        fs.put_file(str(lpath), "s3://bucket/other", s3_additional_kwargs=None)
        # Both writes are sent with the parameters of the filesystem.
        assert [
            (request["Key"], request["ServerSideEncryption"])
            for name, request in requests
            if name == "put_object"
        ] == [("key", "AES256"), ("other", "AES256")]

    def test_inherited_parameters_yield_to_request_fields(self):
        # GH-1436: a parameter of the filesystem that a request also sets,
        # such as the Range of a read, yields to the request's field instead
        # of raising TypeError.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        fs.s3_additional_kwargs = {"Range": "bytes=0-0", "RequestPayer": "requester"}
        requests = self._record_requests(
            fs, responses={"get_object": lambda request: {"Body": io.BytesIO(b"aa")}}
        )

        with fs.open("s3://bucket/key", "rb") as f:
            assert f.read() == b"aa"
        assert [r for name, r in requests if name == "get_object"] == [
            {
                "Bucket": "bucket",
                "Key": "key",
                "Range": "bytes=0-1",
                "RequestPayer": "requester",
                "IfMatch": '"e"',
            }
        ]

    def test_multipart_write_whole_object_checksum(self):
        # GH-1436: a checksum of the whole object, given for a multipart
        # write, is sent with the completion of a FULL_OBJECT upload, and not
        # with the parts, whose payloads differ.
        fs = self._make_fs()
        fs.default_cache_type = "none"
        requests = self._record_requests(
            fs,
            responses={
                "create_multipart_upload": lambda request: {
                    "Bucket": "bucket",
                    "Key": "key",
                    "UploadId": "u",
                    "ChecksumAlgorithm": request["ChecksumAlgorithm"],
                    "ChecksumType": request["ChecksumType"],
                },
                "upload_part": lambda request: {"ETag": '"p"', "ChecksumCRC32": "AAAAAQ=="},
            },
        )
        data = b"x" * (S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1)

        fs.pipe_file(
            "s3://bucket/key",
            data,
            block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
            ChecksumAlgorithm="CRC32",
            ChecksumType="FULL_OBJECT",
            ChecksumCRC32="AAAAAA==",
        )
        assert [(name, r.get("ChecksumCRC32")) for name, r in requests] == [
            ("create_multipart_upload", None),
            ("upload_part", None),
            ("complete_multipart_upload", "AAAAAA=="),
        ]

    def test_open_s3_additional_kwargs(self):
        # GH-969: the parameters of the call take precedence over those of
        # the filesystem, keyword parameters are added to them, each request
        # receives those that it accepts, and the caller's dictionary is not
        # modified.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.s3_additional_kwargs = {"ServerSideEncryption": "AES256", "StorageClass": "STANDARD"}
        fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": 3, "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        requests = self._record_requests(
            fs, responses={"get_object": lambda request: {"Body": io.BytesIO(b"abc")}}
        )
        kwargs = {"StorageClass": "GLACIER_IR", "ExpectedBucketOwner": "111122223333"}

        with fs.open("s3://bucket/key", "rb", s3_additional_kwargs=kwargs) as f:
            assert f.read() == b"abc"
        with fs.open(
            "s3://bucket/key", "wb", s3_additional_kwargs=kwargs, ContentType="text/csv"
        ) as f:
            f.write(b"x")

        assert kwargs == {"StorageClass": "GLACIER_IR", "ExpectedBucketOwner": "111122223333"}
        assert requests == [
            (
                "get_object",
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "Range": "bytes=0-2",
                    "ExpectedBucketOwner": "111122223333",
                    "IfMatch": '"e"',
                },
            ),
            (
                "put_object",
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "Body": b"x",
                    "ServerSideEncryption": "AES256",
                    "StorageClass": "GLACIER_IR",
                    "ExpectedBucketOwner": "111122223333",
                    "ContentType": "text/csv",
                },
            ),
        ]

    @pytest.mark.parametrize("create", ["open", "S3File"])
    def test_file_takes_filesystem_defaults(self, create):
        # GH-1454: a file takes the block size, cache type, max_workers, and
        # s3_additional_kwargs of the filesystem for the arguments that are not
        # given, whether open() or the class creates it. A file that the class
        # created used constants, and its requests dropped the parameters of
        # the filesystem other than the authorization ones.
        fs = self._make_fs()
        fs.default_block_size = 6 * 2**20
        fs.default_cache_type = "readahead"
        fs.max_workers = 3
        fs.s3_additional_kwargs = {"ServerSideEncryption": "AES256", "StorageClass": "STANDARD"}
        fs._info_entry = mock.MagicMock(
            return_value=S3Object(
                init={"ContentLength": 3, "ETag": '"e"'},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            )
        )
        requests = self._record_requests(fs)
        open_file = fs.open if create == "open" else functools.partial(S3File, fs)

        with open_file("s3://bucket/key", "rb") as f:
            assert (f.blocksize, f.cache.name, f.max_workers) == (6 * 2**20, "readahead", 3)
            assert f.s3_additional_kwargs == {**fs.s3_additional_kwargs, "IfMatch": '"e"'}
            reopen, args = f.__reduce__()
            # A reopened file has the same parameters.
            with reopen(*args) as g:
                assert g.s3_additional_kwargs == f.s3_additional_kwargs
        with open_file(
            "s3://bucket/key", "wb", s3_additional_kwargs={"StorageClass": "GLACIER_IR"}
        ) as f:
            f.write(b"x")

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
        # GH-1454: open() takes no executor, since a file shuts its executor
        # down when it closes, which would stop one that the caller shares.
        fs = self._make_fs()
        executor = S3ThreadPool(1)

        with pytest.raises(TypeError):
            fs.open("s3://bucket/key", "wb", executor=executor)
        assert executor.submit(int).result(timeout=EVENT_TIMEOUT) == 0
        executor.shutdown()

    @pytest.mark.parametrize("transaction", [False, True])
    def test_pipe_file_buffered_s3_parameters(self, transaction):
        # GH-969: the parameters of the call reach the upload when the data
        # goes through the buffered path, as on the single-request path.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, set())
        data = b"x" * (fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1)

        if transaction:
            with fs.transaction:
                fs.pipe_file("s3://bucket/key", b"x", ContentType="text/csv")
            assert [(n, r.get("ContentType")) for n, r in requests] == [("put_object", "text/csv")]
        else:
            fs.pipe_file("s3://bucket/key", data, ContentType="text/csv")
            # Only the creation accepts the content type.
            assert [(n, r.get("ContentType")) for n, r in requests] == [
                ("create_multipart_upload", "text/csv"),
                ("upload_part", None),
                ("complete_multipart_upload", None),
            ]

    def test_pipe_file_buffered_block_size(self):
        # GH-1592: the block size of the call is that of the file that
        # uploads larger data, not the default of the filesystem. Data larger
        # than the block size but not than the default is uploaded in parts.
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            default_block_size=2 * S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
            skip_instance_cache=True,
        )
        _, requests = serve_s3_keys(fs, set())

        fs.pipe_file(
            "s3://bucket/key",
            b"x" * (S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1),
            block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
        )

        assert [n for n, _ in requests] == [
            "create_multipart_upload",
            "upload_part",
            "complete_multipart_upload",
        ]

    def test_put_file_open_parameters(self, tmp_path):
        # GH-969: the open() parameters of put_file() go to the file, and the
        # other parameters, also in s3_additional_kwargs, to S3.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        lpath = tmp_path / "data.csv"
        lpath.write_bytes(b"a")
        block_size = fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE

        with (
            mock.patch.object(fs, "_open_path", wraps=fs._open_path) as open_,
            Stubber(fs.core.client) as stubber,
        ):
            stubber.add_response(
                "put_object",
                {"ETag": '"e"'},
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "Body": b"a",
                    "ContentType": "text/csv",
                    "StorageClass": "STANDARD_IA",
                },
            )
            fs.put_file(
                str(lpath),
                "s3://bucket/key",
                block_size=block_size,
                max_workers=2,
                s3_additional_kwargs={"StorageClass": "STANDARD_IA"},
            )
            stubber.add_response(
                "put_object",
                {"ETag": '"e"'},
                {"Bucket": "bucket", "Key": "key", "Body": b"a", "ContentType": "text/csv"},
            )
            fs.put_file(str(lpath), "s3://bucket/key")
            stubber.assert_no_pending_responses()

        assert open_.call_args_list == [
            mock.call(
                S3Path("bucket", "key"),
                "wb",
                block_size=block_size,
                max_workers=2,
                s3_additional_kwargs={"StorageClass": "STANDARD_IA", "ContentType": "text/csv"},
            ),
            # Without them, the file gets the defaults of the filesystem.
            mock.call(
                S3Path("bucket", "key"),
                "wb",
                block_size=fs.default_block_size,
                max_workers=fs.max_workers,
                s3_additional_kwargs={"ContentType": "text/csv"},
            ),
        ]

    @staticmethod
    def _record_requests(fs, precondition_failed=False, exists=True, responses=None):
        # Record the S3 requests of the filesystem by operation name, as the
        # core sends them to the client, with the request_kwargs of the core
        # that sends them, and with an object of 2 bytes at every key if it
        # exists. With precondition_failed, the conditional writes fail as S3
        # fails them when an object exists. responses maps an operation name
        # to a function that answers its request instead.
        requests = []

        def answer(name, request):
            requests.append((name, request))
            if responses and name in responses:
                return responses[name](request)
            if name == "head_object":
                if not exists:
                    raise FileNotFoundError(request["Key"])
                return {"ContentLength": 2, "ETag": '"e"'}
            if name == "get_object":
                return {"Body": io.BytesIO(b"aa")}
            if precondition_failed and name in {"put_object", "complete_multipart_upload"}:
                raise s3_client_error("PreconditionFailed", 412, condition="If-None-Match")
            if name == "create_multipart_upload":
                return {"Bucket": request["Bucket"], "Key": request["Key"], "UploadId": "uploadid"}
            return {"ETag": '"e"'}

        answer_s3_requests(fs, answer)
        return requests

    @pytest.mark.parametrize(
        ("size", "expected"),
        [
            # An empty file is created by touch().
            (0, ["put_object"]),
            (1, ["put_object"]),
            (
                S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1,
                ["create_multipart_upload", "upload_part", "complete_multipart_upload"],
            ),
        ],
    )
    def test_open_exclusive_create(self, size, expected):
        # GH-972: "xb" used to replace an existing object. The upload is
        # committed only if no object exists, with IfNoneMatch on the
        # requests that accept it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._object_exists = mock.MagicMock(return_value=False)
        requests = self._record_requests(fs)

        with fs.open(
            "s3://bucket/key", "xb", block_size=fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE
        ) as f:
            f.write(b"a" * size)

        fs._object_exists.assert_called_once()
        assert [name for name, _ in requests] == expected
        for name, request in requests:
            conditional = name in {"put_object", "complete_multipart_upload"}
            assert request.get("IfNoneMatch") == ("*" if conditional else None)

    def test_open_exclusive_create_existing(self):
        # GH-972: an existing object is found when the file is opened, before
        # any data is uploaded.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._object_exists = mock.MagicMock(return_value=True)

        with pytest.raises(FileExistsError):
            fs.open("s3://bucket/key", "xb")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("size", "expected"),
        [
            (1, ["put_object"]),
            (
                S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1,
                [
                    "create_multipart_upload",
                    "upload_part",
                    "complete_multipart_upload",
                    "abort_multipart_upload",
                ],
            ),
        ],
    )
    def test_open_exclusive_create_created_since(self, size, expected):
        # GH-972: an object created after the file was opened is not
        # replaced. S3 rejects the conditional write, which raises
        # FileExistsError, and the multipart upload is aborted.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._object_exists = mock.MagicMock(return_value=False)
        requests = self._record_requests(fs, precondition_failed=True)

        with (
            pytest.raises(FileExistsError),
            fs.open(
                "s3://bucket/key", "xb", block_size=fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE
            ) as f,
        ):
            f.write(b"a" * size)

        assert [name for name, _ in requests] == expected

    @pytest.mark.parametrize(("mode", "open_mode"), [("overwrite", "wb"), ("create", "xb")])
    def test_put_file_mode(self, tmp_path, mode, open_mode):
        # GH-972: fsspec's mode argument used to be sent to PutObject. It
        # selects the mode of the remote file instead.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._object_exists = mock.MagicMock(return_value=False)
        requests = self._record_requests(fs)
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a")

        with mock.patch.object(fs, "_open_path", wraps=fs._open_path) as open_:
            fs.put_file(str(lpath), "s3://bucket/key", mode=mode)

        assert open_.call_args.args == (S3Path("bucket", "key"), open_mode)
        ((name, request),) = requests
        assert name == "put_object"
        assert "mode" not in request
        assert request.get("IfNoneMatch") == ("*" if mode == "create" else None)

    def test_put_file_create_existing(self, tmp_path):
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._object_exists = mock.MagicMock(return_value=True)
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a")

        with pytest.raises(FileExistsError):
            fs.put_file(str(lpath), "s3://bucket/key", mode="create")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("size", "conditional"),
        [
            (1, "put_object"),
            (S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1, "complete_multipart_upload"),
        ],
    )
    def test_pipe_file_create_created_since(self, size, conditional):
        # GH-972: pipe_file(mode="create") also writes conditionally, on the
        # single-request path as on the buffered one, so that an object
        # created after the existence check is not replaced.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.default_block_size = fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs._object_exists = mock.MagicMock(return_value=False)
        requests = self._record_requests(fs, precondition_failed=True)

        with pytest.raises(FileExistsError):
            fs.pipe_file("s3://bucket/key", b"a" * size, mode="create")

        fs._object_exists.assert_called_once()
        assert [name for name, request in requests if request.get("IfNoneMatch") == "*"] == [
            conditional
        ]

    @staticmethod
    def _make_storing_fs():
        # A filesystem whose objects a dict holds, with parts of at least 4
        # bytes, so that a write of a few bytes is uploaded as parts.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 1024
        objects, requests = store_s3_objects(fs)
        return fs, objects, requests

    @pytest.mark.parametrize(
        "size", [pytest.param(3, id="buffered"), pytest.param(9, id="multipart")]
    )
    def test_transaction_commits_open_file(self, size):
        # GH-1518: a transaction commits the files that it opened, also one
        # that was not closed. The commit closes it first, so that all its data
        # is committed; (a commit that refused an open file would have failed
        # the transaction, and fsspec would have discarded its other files).
        fs, objects, _ = self._make_storing_fs()

        with fs.transaction:
            f = fs.open("s3://bucket/key", "wb", block_size=4)
            f.write(b"x" * (size - 1))
            # Left in the buffer, also after a part of a multipart write.
            f.write(b"y")

        assert f.closed
        assert objects["key"] == b"x" * (size - 1) + b"y"

    def test_commit_open_file_failed_flush_invalidates_cache(self):
        # GH-1518: commit() of an open file closes it first, and a failure of
        # its final flush, such as of the upload that an append prepares,
        # ends the commit. Its path is invalidated, as after a failure of the
        # commit request, since such a failure can show that the cached entry
        # is stale.
        fs, objects, requests = self._make_storing_fs()
        objects["dir/key"] = b"a" * 6
        call = fs.core.call

        def fail_creation(method, **request):
            if method.__name__ == "create_multipart_upload":
                raise OSError("creation failed")
            return call(method, **request)

        fs.core.call = fail_creation
        f = fs.open("s3://bucket/dir/key", "ab", block_size=4, autocommit=False)
        # The lookup of the append is cached.
        assert fs.exists("s3://bucket/dir/key")

        with pytest.raises(OSError, match="creation failed"):
            f.commit()

        del requests[:]
        assert fs.exists("s3://bucket/dir/key")
        assert requests

    def test_failed_commit_inside_with(self):
        # GH-1518: a commit() inside the with block of a file that fails, such
        # as an exclusive write whose object was created since the file was
        # opened, raises its error and closes the file, whose exit returns
        # quietly. The exit used to commit again and raise
        # S3WriteStateError over the error of the commit.
        fs, objects, _ = self._make_storing_fs()

        def write():
            with fs.open("s3://bucket/key", "xb", block_size=4) as f:
                f.write(b"ab")
                objects["key"] = b"other"
                f.commit()

        with pytest.raises(FileExistsError):
            write()
        assert objects["key"] == b"other"

    @pytest.mark.parametrize("mode", ["xb", "xt"])
    def test_open_compressed_write_raises_commit_failure(self, mode):
        # GH-1518: the close of a compressed file, also through its text
        # wrapper, commits the file of the object and raises the failure of
        # the commit. fsspec's open() returned the stream of the codec, which
        # left the file to be committed when it was finalized, where the
        # failure is logged.
        fs, objects, _ = self._make_storing_fs()

        f = fs.open("s3://bucket/key.gz", mode, compression="infer", block_size=4)
        f.write(b"data" if mode == "xb" else "data")
        # Another client creates the object before the commit.
        objects["key.gz"] = b"other"

        with pytest.raises(FileExistsError):
            f.close()

        assert objects["key.gz"] == b"other"

    def test_open_compressed_write_in_transaction(self):
        # GH-1518: a compressed file of a transaction is committed with the
        # end of its compressed data once it is closed; its file of the object
        # joins the transaction, as with fsspec's open().
        fs, objects, _ = self._make_storing_fs()

        with fs.transaction:
            with fs.open("s3://bucket/key", "wb", compression="gzip", block_size=4) as f:
                f.write(b"x" * 200)
            assert "key" not in objects

        assert gzip.decompress(objects["key"]) == b"x" * 200

    def test_open_compressed_flush_arguments(self):
        # GH-1518: flush() passes the arguments of the codec, such as the mode
        # of GzipFile.flush(), as the stream of the codec that fsspec returned
        # did.
        fs, objects, _ = self._make_storing_fs()

        with fs.open("s3://bucket/key", "wb", compression="gzip", block_size=512) as f:
            f.write(b"a")
            f.flush(zlib.Z_SYNC_FLUSH)
            f.write(b"b")

        assert gzip.decompress(objects["key"]) == b"ab"

    def test_open_compressed_read(self):
        # GH-1518: closing a compressed file that reads also closes the file
        # of the object, which the stream of the codec left open.
        fs, objects, _ = self._make_storing_fs()
        objects["key"] = gzip.compress(b"data\nmore")

        with fs.open("s3://bucket/key", "rb", compression="gzip") as f:
            # The arguments of the codec pass by name too.
            assert f.readline(size=2) == b"da"
            assert f.read() == b"ta\nmore"

        assert isinstance(f, S3CompressedFile)
        assert f.file.closed

    def test_open_compressed_codec_failure(self, monkeypatch):
        # GH-1518: if the codec fails to finish the compressed data, the
        # written file is discarded rather than committed without its end.
        class FailingCodec:
            def __init__(self, file, mode):
                self.file = file

            def writable(self):
                return True

            def write(self, data):
                return self.file.write(data)

            def close(self):
                raise OSError("codec failed")

        monkeypatch.setitem(compr, "failing", FailingCodec)
        fs, objects, requests = self._make_storing_fs()

        with (
            pytest.raises(OSError, match="codec failed"),
            fs.open("s3://bucket/key", "wb", compression="failing", block_size=4) as f,
        ):
            f.write(b"x" * 9)

        assert f.file.closed
        assert objects == {}
        assert requests[-1] == "abort_multipart_upload"

    def test_cp_file_directory(self):
        # GH-1008: recursive copy() passes the directories, which used to be
        # sent to CopyObject and fail with NoSuchKey.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=S3Object.directory("bucket", "src"))
        fs.core.copy_object = mock.MagicMock()

        fs.cp_file("s3://bucket/src", "s3://bucket/dst")
        fs.core.copy_object.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path1", "path2"),
        [
            # Several sources with the same destination.
            (["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/c", "s3a://bucket/c"]),
            # A destination that is another source.
            (["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/b", "s3://bucket/a"]),
            # A destination that is a source left in place.
            (["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/b", "s3://bucket/b"]),
            # A destination whose "null" version is another source.
            (
                ["s3://bucket/a", "s3://bucket/b?versionId=null"],
                ["s3://bucket/b", "s3://bucket/out"],
            ),
        ],
    )
    def test_mv_conflicting_destinations(self, path1, path2):
        # The sources whose destinations conflict are looked up, and objects
        # at their keys raise before anything is copied.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock()
        fs.core.call.return_value = {}

        with pytest.raises(ValueError, match="Cannot move"):
            fs.mv(path1, path2, recursive=True)
        fs._info_entry.assert_not_called()
        expected = {fs.core.client.head_object}
        if any(S3Path.parse(p).version_id == "null" for p in path1):
            expected.add(fs.core.client.get_bucket_versioning)
        assert {c.args[0] for c in fs.core.call.call_args_list} == expected

    def test_mv_conflicting_destinations_of_listed_sources(self):
        # A list of sources is mapped without looking up the destination;
        # only the sources are looked up.
        fs = self._make_fs()
        fs._expand_paths = mock.MagicMock(
            return_value=[(p, S3Path.parse(p)) for p in ("bucket/x/a", "bucket/y/a")]
        )
        fs.isdir = mock.MagicMock()

        with pytest.raises(ValueError, match="same destination"):
            fs.mv(["s3://bucket/x/a", "s3://bucket/y/a"], "s3://bucket/out", recursive=True)
        fs.isdir.assert_not_called()
        assert sorted((c.args[0], c.kwargs["Key"]) for c in fs.core.call.call_args_list) == [
            (fs.core.client.head_object, "x/a"),
            (fs.core.client.head_object, "y/a"),
        ]

    def test_mv_skipped_directory_does_not_conflict(self):
        # GH-1397: a listed source without an object at its key, a prefix
        # that the move skips, writes no destination, so its destination
        # being another source is no conflict, as with copy(). It used to
        # be looked up only with another source below it.
        fs = self._make_fs()
        store = self._serve_keys(fs, {"dir/a", "x"})

        fs.mv(["s3://bucket/dir", "s3://bucket/x"], ["s3://bucket/x", "s3://bucket/y"])
        assert store == {"dir/a", "y"}

    def test_mv_keeps_given_paths(self):
        # The destination keeps its trailing slash, as with copy(), and the
        # copy parameters go to the copy.
        fs = self._make_fs()
        store = self._serve_keys(fs, {"src"})

        fs.mv(["s3://bucket/src"], ["s3://bucket/dst/"], MetadataDirective="REPLACE")
        assert store == {"dst/"}
        copies = [
            c.kwargs for c in fs.core.call.call_args_list if c.args[0] is fs.core.client.copy_object
        ]
        assert [c["MetadataDirective"] for c in copies] == ["REPLACE"]

    @pytest.mark.parametrize(
        ("after_copy", "error", "expected"),
        [
            (None, None, {"dst": '"copied"'}),
            # Another client replaces the source after its copy: it is kept.
            ("replace", "PreconditionFailed", {"src": '"new"', "dst": '"copied"'}),
            # Another client deletes the source after its copy: it is gone, as
            # the move wanted.
            ("delete", None, {"dst": '"copied"'}),
        ],
        ids=["unchanged", "replaced", "deleted"],
    )
    def test_mv_deletes_only_the_copied_source(self, after_copy, error, expected):
        # GH-1521: the source is copied on the ETag of its lookup and deleted
        # only if it still has it. A replacement used to be deleted.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"'}, after_copy)
        if error:
            with pytest.raises(OSError, match=f"bucket/src \\({error}"):
                fs.mv("s3://bucket/src", "s3://bucket/dst")
        else:
            fs.mv("s3://bucket/src", "s3://bucket/dst")
        assert objects == expected
        sent = dict(requests)
        assert sent["copy_object"]["CopySourceIfMatch"] == '"old"'
        assert sent["delete_objects"]["Delete"]["Objects"] == [{"Key": "src", "ETag": '"old"'}]

    def test_mv_copies_again_after_a_stale_etag(self):
        # GH-1521: a cached ETag that another client made stale fails the
        # conditional copy; the source is looked up again and copied once
        # more, and deleted on its current ETag.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"'})
        fs.ls("s3://bucket/")
        objects["src"] = '"new"'
        requests.clear()

        fs.mv("s3://bucket/src", "s3://bucket/dst")
        assert objects == {"dst": '"copied"'}
        assert [
            (name, request.get("CopySourceIfMatch") or request.get("Delete"))
            for name, request in requests
        ] == [
            ("copy_object", '"old"'),
            ("head_object", None),
            ("copy_object", '"new"'),
            (
                "delete_objects",
                {"Objects": [{"Key": "src", "ETag": '"new"'}], "Quiet": True},
            ),
        ]

    def test_mv_multipart_copy_again_after_a_stale_etag(self):
        # GH-1521: the HeadObject of a multipart copy fails on a stale cached
        # ETag before anything is written; the source is looked up again,
        # copied in parts on its current ETag, and deleted on it.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(
            fs, {"src": '"old"'}, size=S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1
        )
        fs.ls("s3://bucket/")
        objects["src"] = '"new"'
        requests.clear()

        fs.mv(
            "s3://bucket/src",
            "s3://bucket/dst",
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )
        assert objects == {"dst": '"copied"'}
        assert [
            (name, request.get("IfMatch") or request.get("CopySourceIfMatch"))
            for name, request in requests
            if name != "delete_objects"
        ] == [
            ("head_object", '"old"'),
            ("head_object", None),
            ("head_object", '"new"'),
            ("create_multipart_upload", None),
            ("upload_part_copy", '"new"'),
            ("upload_part_copy", '"new"'),
            ("complete_multipart_upload", None),
        ]
        deletes = [r["Delete"]["Objects"] for name, r in requests if name == "delete_objects"]
        assert deletes == [[{"Key": "src", "ETag": '"new"'}]]

    def test_lookup_stopped_during_head_sends_no_listing(self):
        # GH-1521: a lookup whose HeadObject finds no object does not list the
        # keys below the path once an enclosing stop scope has stopped.
        fs = self._make_fs()
        _, requests = serve_s3_objects(fs, {})
        stop = threading.Event()
        head = fs.core.client.head_object

        def head_object(**request):
            stop.set()
            return head(**request)

        fs.core.client.head_object = head_object
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.info("s3://bucket/missing")
        assert [name for name, _ in requests] == ["head_object"]

    def test_mv_source_replaced_during_the_retry(self):
        # GH-1521: a source replaced again after it was looked up once more
        # fails the move, and its cached entry is invalidated, so that the
        # next lookup sends a request.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"'})
        fs.ls("s3://bucket/")
        objects["src"] = '"new"'
        head = fs.core.client.head_object

        def head_object(**request):
            response = head(**request)
            # Another client replaces the source after the lookup.
            objects["src"] = '"newer"'
            return response

        fs.core.client.head_object = head_object
        with pytest.raises(OSError):  # noqa: PT011
            fs.mv("s3://bucket/src", "s3://bucket/dst")
        assert objects == {"src": '"newer"'}
        requests.clear()
        assert fs.info("s3://bucket/src")["etag"] == '"newer"'
        assert [name for name, _ in requests] == ["head_object"]

    @pytest.mark.parametrize("prefix", [True, False], ids=["key-prefix", "gone"])
    def test_mv_source_gone_during_the_retry(self, prefix):
        # GH-1521: a source that is no object with an ETag when it is looked
        # up again fails the move without another copy: a key prefix that
        # replaced it with the 412 of its copy, and a deleted one with
        # FileNotFoundError.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"'})
        fs.ls("s3://bucket/")
        objects["src"] = '"new"'
        head = fs.core.client.head_object

        def head_object(**request):
            # Another client deletes the object, or replaces it with keys
            # below it.
            objects.pop("src", None)
            if prefix:
                objects["src/child"] = '"child"'
            return head(**request)

        fs.core.client.head_object = head_object
        with pytest.raises(OSError) as exc_info:  # noqa: PT011
            fs.mv("s3://bucket/src", "s3://bucket/dst")
        if prefix:
            assert S3ClientError.is_copy_source_precondition_failed(exc_info.value)
        else:
            assert type(exc_info.value) is FileNotFoundError
        assert [name for name, _ in requests].count("copy_object") == 1
        assert "dst" not in objects

    def test_mv_stopped_after_a_stale_etag_invalidates_the_source(self):
        # GH-1521: the cached entry whose ETag failed the copy is invalidated
        # also when a stop ends the move before the source is looked up again.
        fs = self._make_fs()
        # The source is listed in a directory that the copy does not write.
        objects, requests = serve_s3_objects(fs, {"a/src": '"old"'})
        fs.ls("s3://bucket/a/")
        objects["a/src"] = '"new"'
        stop = threading.Event()
        copy = fs.core.client.copy_object

        def copy_object(**request):
            stop.set()
            return copy(**request)

        fs.core.client.copy_object = copy_object
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.mv("s3://bucket/a/src", "s3://bucket/b/dst")
        requests.clear()
        assert fs.info("s3://bucket/a/src")["etag"] == '"new"'
        assert [name for name, _ in requests] == ["head_object"]

    def test_cp_file_stopped_during_the_lookup_of_a_grown_source(self):
        # GH-1521: a stop during the lookup that follows an InvalidRequest of
        # CopyObject is raised, not replaced by that error.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"e"'})
        stop = threading.Event()
        head = fs.core.client.head_object
        heads = []

        def head_object(**request):
            heads.append(request)
            if len(heads) == 2:
                # The lookup after the InvalidRequest finds no object.
                stop.set()
                objects.pop("src", None)
            return head(**request)

        def copy_object(**request):
            raise s3_client_error("InvalidRequest", 400)

        fs.core.client.head_object = head_object
        fs.core.client.copy_object = copy_object
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.cp_file("s3://bucket/src", "s3://bucket/dst")
        assert "list_objects_v2" not in [name for name, _ in requests]

    def test_mv_destination_condition_is_not_retried(self):
        # GH-1521: a 412 of a condition on the destination fails the move
        # without another lookup of the source or another copy.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"', "dst": '"other"'})
        with pytest.raises(FileExistsError):
            fs.mv("s3://bucket/src", "s3://bucket/dst", IfNoneMatch="*")
        assert objects == {"src": '"old"', "dst": '"other"'}
        names = [name for name, _ in requests]
        assert names[names.index("copy_object") :] == ["copy_object"]

    @pytest.mark.parametrize(
        ("path1", "kwargs", "copy_condition", "delete"),
        [
            # A CopySourceIfMatch of the caller is sent as given, in one copy,
            # and is the ETag that the source is deleted on, not that of the
            # stale lookup.
            (
                "s3://bucket/src",
                {"CopySourceIfMatch": '"new"'},
                {"CopySourceIfMatch": '"new"'},
                {"Key": "src", "ETag": '"new"'},
            ),
            # CopySourceIfMatch would override CopySourceIfUnmodifiedSince, so
            # none is added; the source is deleted on the ETag of a lookup
            # that does not use the stale cache.
            (
                "s3://bucket/src",
                {"CopySourceIfUnmodifiedSince": datetime(2030, 1, 1, tzinfo=UTC)},
                {"CopySourceIfUnmodifiedSince": datetime(2030, 1, 1, tzinfo=UTC)},
                {"Key": "src", "ETag": '"new"'},
            ),
            # A version is deleted by its ID, which S3 does not combine with
            # an ETag.
            (
                "s3://bucket/src?versionId=v1",
                {},
                {},
                {"Key": "src", "VersionId": "v1"},
            ),
        ],
        ids=["caller-if-match", "caller-if-unmodified-since", "version"],
    )
    def test_mv_source_conditions(self, path1, kwargs, copy_condition, delete):
        # GH-1521: the cache holds an ETag that another client made stale.
        fs = self._make_fs()
        objects, requests = serve_s3_objects(fs, {"src": '"old"'})
        fs.ls("s3://bucket/")
        objects["src"] = '"new"'
        fs.mv(path1, "s3://bucket/dst", **kwargs)
        assert [
            {k: v for k, v in request.items() if k.startswith("CopySourceIf")}
            for name, request in requests
            if name == "copy_object"
        ] == [copy_condition]
        assert dict(requests)["delete_objects"]["Delete"]["Objects"] == [delete]

    @pytest.mark.parametrize(
        ("keys", "path1", "path2", "expected"),
        [
            # The directory itself, which find() includes, is not copied.
            ({"d/a", "d/b"}, "s3://bucket/d/**", "s3://bucket/out/", {"out/a", "out/b"}),
            # The directory moved onto an existing subdirectory is no conflict.
            (
                {"src/a", "src/archive/x"},
                "s3://bucket/src/**",
                "s3://bucket/src/archive/",
                {"src/archive/a", "src/archive/archive/x"},
            ),
            # A directory shares its destination with an object.
            (
                {"d/x", "e/y"},
                ["s3://bucket/d", "s3://bucket/d/x", "s3://bucket/e/y"],
                ["s3://bucket/e", "s3://bucket/e", "s3://bucket/out"],
                {"e", "out"},
            ),
        ],
    )
    def test_mv_glob_with_directories(self, keys, path1, path2, expected):
        fs = self._make_fs()
        store = self._serve_keys(fs, keys)

        fs.mv(path1, path2, recursive=True)
        assert store == expected

    @pytest.mark.parametrize(
        ("keys", "path2"),
        [
            # Onto another source that is only an object.
            ({"d", "d/x", "e"}, ["e", "o/x", "o/e"]),
            # Onto another source that also has keys below it.
            ({"d", "d/x", "d/x/y"}, ["d/x", "o", "o/y"]),
        ],
    )
    def test_mv_objects_with_keys_below_conflict(self, keys, path2):
        # An object that also has keys below it is copied, so moving it onto
        # another source raises before anything is copied.
        fs = self._make_fs()
        store = self._serve_keys(fs, keys)

        with pytest.raises(ValueError, match="another path that is moved"):
            fs.mv(
                [f"s3://bucket/{k}" for k in sorted(keys)],
                [f"s3://bucket/{k}" for k in path2],
                recursive=True,
            )
        assert store == keys
        methods = {c.args[0] for c in fs.core.call.call_args_list}
        assert fs.core.client.copy_object not in methods
        assert fs.core.client.delete_objects not in methods

    def test_mv_version_with_keys_below_conflicts(self):
        # A version names an object even with keys below its key, so it is
        # not taken for a directory when no current object exists at the key.
        fs = self._make_fs()
        self._serve_keys(fs, {"d/x", "a"})

        with pytest.raises(ValueError, match="same destination"):
            fs.mv(
                ["s3://bucket/d?versionId=null", "s3://bucket/d/x", "s3://bucket/a"],
                ["s3://bucket/out", "s3://bucket/x", "s3://bucket/out"],
            )
        methods = {c.args[0] for c in fs.core.call.call_args_list}
        assert fs.core.client.copy_object not in methods
        assert fs.core.client.delete_objects not in methods

    def test_mv_versions_onto_their_key(self):
        fs = self._make_fs()
        self._serve_keys(fs, {"b"})

        # In this unversioned bucket, the "null" version names the key and stays in place.
        fs.mv(["s3://bucket/b?versionId=null"], ["s3://bucket/b"])
        fs.core.call.assert_called_once_with(fs.core.client.get_bucket_versioning, Bucket="bucket")

        # Another version is copied onto the key, and then deleted.
        fs.mv(["s3://bucket/b?versionId=v1"], ["s3://bucket/b"])
        copies = [
            c.kwargs for c in fs.core.call.call_args_list if c.args[0] is fs.core.client.copy_object
        ]
        assert [(c["CopySource"].get("VersionId"), c["Key"]) for c in copies] == [("v1", "b")]
        deletes = [
            c.kwargs["Delete"]["Objects"]
            for c in fs.core.call.call_args_list
            if c.args[0] is fs.core.client.delete_objects
        ]
        assert deletes == [[{"Key": "b", "VersionId": "v1"}]]

    @staticmethod
    def _moves(fs):
        # The CopyObject requests, as (CopySource, Key) sorted by Key, since
        # the copies run in parallel, and the objects of the DeleteObjects
        # requests that the filesystem sent.
        calls = fs.core.call.call_args_list
        copies = sorted(
            (
                (c.kwargs["CopySource"], c.kwargs["Key"])
                for c in calls
                if c.args[0] is fs.core.client.copy_object
            ),
            key=lambda copy: copy[1],
        )
        deletes = [
            c.kwargs["Delete"]["Objects"]
            for c in calls
            if c.args[0] is fs.core.client.delete_objects
        ]
        return copies, deletes

    def test_mv_null_version_request_versions(self):
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "get_bucket_versioning", {"Status": "Enabled"}, {"Bucket": "bucket"}
            )
            stubber.add_response(
                "head_object",
                {"ContentLength": 3, "VersionId": "null"},
                {"Bucket": "bucket", "Key": "key", "VersionId": "null"},
            )
            stubber.add_response(
                "copy_object",
                {"CopyObjectResult": {"ETag": '"copied"'}, "VersionId": "new"},
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "CopySource": {"Bucket": "bucket", "Key": "key", "VersionId": "null"},
                },
            )
            stubber.add_response(
                "delete_objects",
                {},
                {
                    "Bucket": "bucket",
                    "Delete": {"Objects": [{"Key": "key", "VersionId": "null"}], "Quiet": True},
                },
            )

            fs.mv(["s3://bucket/key?versionId=null"], ["s3://bucket/key"])
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("path1", "path2", "copies", "deletes"),
        [
            (
                ["s3://bucket/a"],
                ["s3://bucket/b"],
                [({"Bucket": "bucket", "Key": "a"}, "b")],
                [[{"Key": "a"}]],
            ),
            (
                ["s3://bucket/a?versionId=v1"],
                ["s3://bucket/a"],
                [({"Bucket": "bucket", "Key": "a", "VersionId": "v1"}, "a")],
                [[{"Key": "a", "VersionId": "v1"}]],
            ),
            (
                ["s3://bucket/a?versionId=null"],
                ["s3://bucket/b"],
                [({"Bucket": "bucket", "Key": "a", "VersionId": "null"}, "b")],
                [[{"Key": "a", "VersionId": "null"}]],
            ),
            # The same version, which is left in place.
            (["s3://bucket/a?versionId=null"], ["s3a://bucket/a?version_id=null"], [], []),
            # Directory buckets do not support versioning: the "null" version
            # is the key, onto which it is left in place, and it is moved
            # with the key.
            (
                ["s3://example--usw2-az1--x-s3/a?versionId=null"],
                ["s3://example--usw2-az1--x-s3/a"],
                [],
                [],
            ),
            (
                ["s3://example--usw2-az1--x-s3/a?versionId=null", "s3://example--usw2-az1--x-s3/a"],
                ["s3://example--usw2-az1--x-s3/b", "s3://example--usw2-az1--x-s3/c"],
                [
                    ({"Bucket": "example--usw2-az1--x-s3", "Key": "a", "VersionId": "null"}, "b"),
                    ({"Bucket": "example--usw2-az1--x-s3", "Key": "a"}, "c"),
                ],
                [[{"Key": "a", "VersionId": "null"}, {"Key": "a"}]],
            ),
        ],
        ids=[
            "key",
            "version-onto-key",
            "null-version",
            "same-version",
            "directory-bucket-onto-key",
            "directory-bucket-with-key",
        ],
    )
    def test_mv_without_null_key_comparison_does_not_read_bucket_state(
        self, path1, path2, copies, deletes
    ):
        # Only a "null" version moved with its unversioned key in a general
        # purpose bucket needs s3:GetBucketVersioning.
        fs = self._make_fs()
        self._serve_keys(fs, {"a"}, versioning=PermissionError("Access Denied"))

        fs.mv(path1, path2)
        assert self._moves(fs) == (copies, deletes)

    def test_mv_null_version_reads_each_bucket(self):
        # GetBucketVersioning is called once per bucket of a move, and its
        # result is not cached between moves.
        fs = self._make_fs()
        self._serve_keys(
            fs, {"a", "b"}, versioning={"enabled": "Enabled", "suspended": "Suspended"}
        )

        fs.mv(
            [
                "s3://enabled/a?versionId=null",
                "s3://enabled/b?versionId=null",
                "s3://suspended/a?versionId=null",
            ],
            ["s3://enabled/a", "s3://enabled/b", "s3://suspended/a"],
        )
        lookups = [
            c.kwargs
            for c in fs.core.call.call_args_list
            if c.args[0] is fs.core.client.get_bucket_versioning
        ]
        assert sorted(lookup["Bucket"] for lookup in lookups) == ["enabled", "suspended"]
        # Only with versioning enabled is a "null" version copied onto its key
        # and deleted.
        assert self._moves(fs) == (
            [
                ({"Bucket": "enabled", "Key": "a", "VersionId": "null"}, "a"),
                ({"Bucket": "enabled", "Key": "b", "VersionId": "null"}, "b"),
            ],
            [[{"Key": "a", "VersionId": "null"}, {"Key": "b", "VersionId": "null"}]],
        )

        # Versioning is suspended before the next move.
        fs.core.call.reset_mock()
        self._serve_keys(fs, {"a"}, versioning={"enabled": "Suspended"})
        fs.mv(["s3://enabled/a?versionId=null"], ["s3://enabled/a"])
        assert fs.core.call.call_args_list[0] == mock.call(
            fs.core.client.get_bucket_versioning, Bucket="enabled"
        )
        assert self._moves(fs) == ([], [])

    @pytest.mark.parametrize(
        ("versioning", "failing_copy", "expected"),
        [
            # The failed lookup stops the move before anything is copied.
            (PermissionError("Access Denied"), None, {"other", "key"}),
            # The source copied before the failed copy is not deleted.
            ({"bucket": "Enabled"}, "key", {"other", "key", "out"}),
        ],
        ids=["lookup", "copy"],
    )
    def test_mv_null_version_failure_does_not_delete(self, versioning, failing_copy, expected):
        fs = self._make_fs()
        store = self._serve_keys(fs, {"other", "key"}, versioning=versioning)
        serve = fs.core.call.side_effect

        def call(method, **kwargs):
            if method is fs.core.client.copy_object and kwargs["Key"] == failing_copy:
                raise PermissionError("Access Denied")
            return serve(method, **kwargs)

        fs.core.call.side_effect = call

        with pytest.raises(PermissionError):
            fs.mv(
                ["s3://bucket/other", "s3://bucket/key?versionId=null"],
                ["s3://bucket/out", "s3://bucket/key"],
            )
        assert store == expected
        assert self._moves(fs)[1] == []

    @staticmethod
    def _serve_access_points(fs, keys, buckets, versioning=None):
        # Serve the keys as _serve_keys() does, and HeadBucket from the BucketArn of each
        # access point in the buckets dict, or raise the exception there.
        store = TestS3FileSystem._serve_keys(fs, keys, versioning)
        serve = fs.core.call.side_effect

        def call(method, **kwargs):
            if method is fs.core.client.head_bucket:
                arn = buckets[kwargs["Bucket"]]
                if isinstance(arn, BaseException):
                    raise arn
                return {"BucketArn": arn} if arn else {}
            return serve(method, **kwargs)

        fs.core.call.side_effect = call
        return store

    @pytest.mark.parametrize(
        ("path1", "path2"),
        [
            ("s3://bucket/a", "s3://ap-s3alias/a"),
            ("s3://ap-s3alias/a", "s3://bucket/a"),
            ("s3://ap-s3alias/a", "s3://ap2-s3alias/a"),
            ("s3://bucket/a?versionId=null", "s3://ap-s3alias/a"),
            ("s3://bucket/a?versionId=v1", "s3://ap-s3alias/a?versionId=v1"),
            ("s3://bucket--usw2-az1--x-s3/a", "s3://ap--usw2-az1--xa-s3/a"),
        ],
    )
    def test_mv_onto_itself_through_access_point(self, path1, path2):
        # GH-1763: the copy onto the same object was followed by its deletion.
        fs = self._make_fs()
        store = self._serve_access_points(
            fs,
            {"a"},
            {
                "ap-s3alias": "arn:aws:s3:::bucket",
                "ap2-s3alias": "arn:aws:s3:::bucket",
                "ap--usw2-az1--xa-s3": (
                    "arn:aws:s3express:us-west-2:111122223333:bucket/bucket--usw2-az1--x-s3"
                ),
            },
        )

        fs.mv(path1, path2, MetadataDirective="REPLACE")

        assert store == {"a"}
        assert self._moves(fs) == ([], [])

    @pytest.mark.parametrize("path2", ["s3://ap-s3alias/d", S3Path("bucket", "d")])
    def test_mv_directory_onto_itself_in_another_form(self, path2):
        # It was moved into itself, over the object that is there.
        fs = self._make_fs()
        keys = {"d/a", "d/b", "d/d/a"}
        store = self._serve_access_points(fs, keys, {"ap-s3alias": "arn:aws:s3:::bucket"})

        fs.mv("s3://bucket/d", path2, recursive=True, maxdepth=1)

        assert store == keys
        assert self._moves(fs) == ([], [])

    @pytest.mark.parametrize("bucket", ["bucket", "ap-s3alias"])
    @pytest.mark.parametrize(
        ("path1", "key", "keys", "copied"),
        [
            # The string names the key "a", or the keys that match the pattern.
            ("s3://bucket/a/", "a/", {"a"}, {"a": "a/"}),
            ("s3://bucket/d/*", "d/*", {"d/a", "d/b"}, {"d/a": "d/*/a", "d/b": "d/*/b"}),
        ],
    )
    def test_mv_string_to_literal_key_of_the_same_text(self, path1, key, keys, copied, bucket):
        fs = self._make_fs()
        # HeadBucket, which would raise KeyError, is not needed.
        self._serve_access_points(fs, keys, {})

        fs.mv(path1, S3Path(bucket, key))

        copies, deletes = self._moves(fs)
        assert {source["Key"]: dest for source, dest in copies} == copied
        assert sorted(o["Key"] for objects in deletes for o in objects) == sorted(copied)

    @pytest.mark.parametrize(
        ("path1", "path2", "buckets", "copied"),
        [
            # No lookup, which would raise KeyError, for a single object.
            (["s3://ap-s3alias/a"], ["s3://bucket/a"], {}, ["a"]),
            # Another copy of the object does not conflict with its copy in place.
            (
                ["s3://ap-s3alias/a", "s3://bucket/a"],
                ["s3://bucket/a", "s3://bucket/b"],
                {"ap-s3alias": "arn:aws:s3:::bucket"},
                ["a", "b"],
            ),
        ],
    )
    def test_copy_in_place_through_access_point(self, path1, path2, buckets, copied):
        fs = self._make_fs()
        self._serve_access_points(fs, {"a"}, buckets)

        fs.copy(path1, path2, MetadataDirective="REPLACE")

        assert [key for _, key in self._moves(fs)[0]] == copied

    @pytest.mark.parametrize("method", ["mv", "copy"])
    @pytest.mark.parametrize(
        "path2",
        [
            # Onto another source, and onto the destination of another source.
            ["s3://ap-s3alias/b", "s3://bucket/c"],
            ["s3://ap-s3alias/z", "s3://bucket/z"],
        ],
    )
    def test_conflict_through_access_point(self, method, path2):
        fs = self._make_fs()
        store = self._serve_access_points(fs, {"a", "b"}, {"ap-s3alias": "arn:aws:s3:::bucket"})

        with pytest.raises(ValueError):  # noqa: PT011
            getattr(fs, method)(["s3://bucket/a", "s3://bucket/b"], path2)
        assert store == {"a", "b"}
        assert self._moves(fs) == ([], [])

    @pytest.mark.parametrize(
        ("bucket", "error"),
        [
            (None, OSError),
            ("arn:aws:s3:us-east-1:111122223333:accesspoint/ap", OSError),
            (PermissionError("Forbidden"), PermissionError),
        ],
        ids=["absent", "not-a-bucket", "denied"],
    )
    def test_mv_access_point_of_unknown_bucket(self, bucket, error):
        fs = self._make_fs()
        store = self._serve_access_points(fs, {"a"}, {"ap-s3alias": bucket})

        with pytest.raises(error):
            fs.mv("s3://bucket/a", "s3://ap-s3alias/a")
        assert store == {"a"}
        assert self._moves(fs) == ([], [])

    @pytest.mark.parametrize(
        ("path1", "path2", "buckets"),
        [
            # The access point of another bucket.
            ("s3://bucket/a", "s3://ap-s3alias/a", {"ap-s3alias": "arn:aws:s3:::other"}),
            # No lookup, which would raise KeyError, without a shared key or an
            # access point, or for a version, which is distinct from its key.
            ("s3://bucket/a?versionId=v1", "s3://ap-s3alias/a", {}),
            ("s3://bucket/a", "s3://ap-s3alias/b", {}),
            ("s3://bucket/a", "s3://other/a", {}),
        ],
    )
    def test_mv_to_another_object_through_access_point(self, path1, path2, buckets):
        fs = self._make_fs()
        self._serve_access_points(fs, {"a"}, buckets)

        fs.mv(path1, path2)

        copies, deletes = self._moves(fs)
        assert len(copies) == 1
        assert [[o["Key"] for o in objects] for objects in deletes] == [["a"]]

    @pytest.mark.parametrize(
        ("status", "deletes"),
        [
            # The version is moved onto its key, as with one name.
            ("Enabled", [[{"Key": "a", "VersionId": "null"}]]),
            ("Suspended", []),
        ],
    )
    def test_mv_null_version_reads_versioning_of_the_bucket(self, status, deletes):
        # An access point does not support GetBucketVersioning.
        fs = self._make_fs()
        self._serve_access_points(
            fs, {"a"}, {"ap-s3alias": "arn:aws:s3:::bucket"}, versioning={"bucket": status}
        )

        fs.mv("s3://ap-s3alias/a?versionId=null", "s3://bucket/a")

        assert self._moves(fs)[1] == deletes
        assert len(self._moves(fs)[0]) == len(deletes)

    def test_question_mark_keys(self):
        # GH-979: keys containing "?" are keys, not version ID queries.
        fs = self._make_fs()
        keys = self._serve_keys(fs, {"dir/a.txt", "dir/what?.txt", "dir/q?version_id"})

        assert fs.ls("s3://bucket/dir") == [
            "bucket/dir/a.txt",
            "bucket/dir/q?version_id",
            "bucket/dir/what?.txt",
        ]
        assert fs.info("s3://bucket/dir/what?.txt")["name"] == "bucket/dir/what?.txt"
        fs.invalidate_cache()
        assert fs.exists("s3://bucket/dir/q?version_id")
        heads = [
            c.kwargs for c in fs.core.call.call_args_list if c.args[0] is fs.core.client.head_object
        ]
        assert heads[-1] == {"Bucket": "bucket", "Key": "dir/q?version_id"}

        fs.rm("s3://bucket/dir", recursive=True)
        assert keys == set()

    def test_invalidate_cache_question_mark_key(self):
        # A "?" that does not start a trailing version ID query is part of
        # the key, whose parents are invalidated.
        fs = self._make_fs()
        kept = ("lookup", S3Path("bucket", "dir/what"))
        entries = [
            ("lookup", S3Path("bucket", "dir/what?.txt")),
            ("listing", "bucket/dir", "/"),
            kept,
        ]
        self._cache(fs, *entries)

        fs.invalidate_cache("s3://bucket/dir/what?.txt")
        assert self._cached(fs, entries) == [kept]

    @pytest.mark.parametrize(
        "kwargs",
        [{"path": "s3://bucket/dir?versionId=v1"}, {"path": "s3://bucket/dir", "version_id": "v1"}],
    )
    def test_info_missing_version_is_not_a_prefix(self, kwargs):
        # GH-979: a version names an object, so a missing version is not
        # found even if its key is a key prefix, which info() used to return
        # as a directory.
        fs = self._make_fs()
        self._serve_keys(fs, {"dir/child"})

        with pytest.raises(FileNotFoundError):
            fs.info(**kwargs)
        assert not fs.exists("s3://bucket/dir?versionId=v1")
        methods = {c.args[0] for c in fs.core.call.call_args_list}
        assert fs.core.client.list_objects_v2 not in methods

    @pytest.mark.parametrize("recursive", [False, True])
    def test_expand_path_version(self, recursive):
        # GH-979: "?" of a version ID query is not a glob character, and a
        # version is not expanded below its key.
        fs = self._make_fs()
        self._serve_keys(fs, {"b", "bc", "c"})

        assert fs.expand_path("s3://bucket/b?versionId=v1", recursive=recursive) == [
            "bucket/b?versionId=v1"
        ]
        assert fs.expand_path(
            ["s3://bucket/b?versionId=v1", "s3://bucket/c*"], recursive=recursive
        ) == ["bucket/b?versionId=v1", "bucket/c"]
        with pytest.raises(ValueError, match="maxdepth"):
            fs.expand_path("s3://bucket/b?versionId=v1", maxdepth=0)

    def test_expand_path_recursive_version_lookup_error(self):
        # A failed lookup is raised, not taken for a missing version.
        fs = self._make_fs()
        self._serve_keys(fs, {"a", "b"})
        serve = fs.core.call.side_effect

        def call(method, **kwargs):
            if method is fs.core.client.head_object and kwargs["Key"] == "b":
                raise PermissionError("b")
            return serve(method, **kwargs)

        fs.core.call.side_effect = call
        with pytest.raises(PermissionError):
            fs.expand_path(
                ["s3://bucket/a?versionId=v1", "s3://bucket/b?versionId=v2"], recursive=True
            )

    def test_expand_path_recursive_missing_version(self):
        # With recursive, a version is included only if it is a file, as
        # fsspec includes a path that exists; a key prefix of the same name
        # is not a version.
        fs = self._make_fs()
        self._serve_keys(fs, {"b", "dir/child"})

        assert fs.expand_path(
            ["s3://bucket/b?versionId=v1", "s3://bucket/dir?versionId=v2"], recursive=True
        ) == ["bucket/b?versionId=v1"]
        with pytest.raises(FileNotFoundError):
            fs.expand_path("s3://bucket/dir?versionId=v2", recursive=True)

    @pytest.mark.parametrize(
        ("path1", "path2", "expected"),
        [
            ("s3://bucket/b?versionId=v1", "s3://bucket/out", "out"),
            ("s3://bucket/b?version_id=v1", "s3://bucket/d/", "d/b"),
            (["s3://bucket/b?versionId=v1"], "s3://bucket/d", "d/b"),
            # The key may contain "?" too.
            ("s3://bucket/q?x?versionId=v1", "s3://bucket/d/", "d/q?x"),
        ],
    )
    @pytest.mark.parametrize("method", ["copy", "mv"])
    def test_copy_version(self, method, path1, path2, expected):
        # GH-979: a version is copied to a destination named after its key,
        # not globbed with "?" as a wildcard.
        fs = self._make_fs()
        self._serve_keys(fs, {"b", "q?x", "d/x"})

        getattr(fs, method)(path1, path2)
        source = S3Path.parse(path1 if isinstance(path1, str) else path1[0])
        assert self._moves(fs)[0] == [
            ({"Bucket": "bucket", "Key": source.key, "VersionId": "v1"}, expected)
        ]
        if path2.endswith("/"):
            # A trailing slash makes the destination a directory without a lookup.
            assert not [
                c
                for c in fs.core.call.call_args_list
                if c.args[0] in (fs.core.client.head_object, fs.core.client.list_objects_v2)
                and (c.kwargs.get("Key") or c.kwargs.get("Prefix")).rstrip("/") == "d"
            ]

    @pytest.mark.parametrize(
        ("rpath", "lpath", "expected"),
        [
            ("s3://bucket/key?versionId=v1", "f.txt", "f.txt"),
            ("s3://bucket/key?versionId=v1", "d/", "d/key"),
            (["s3://bucket/key?versionId=v1"], "d", "d/key"),
            (Path("bucket/key?versionId=v1"), "d/", "d/key"),
            ("s3://bucket/key?versionId=v1", Path("f.txt"), "f.txt"),
            # A sequence of destinations is paired by fsspec, as before.
            ("s3://bucket/key?versionId=v1", ("f.txt",), "f.txt"),
        ],
    )
    def test_get_version(self, tmp_path, monkeypatch, rpath, lpath, expected):
        # Path sources and destinations are accepted as fsspec accepts them.
        # GH-979: a version is downloaded to a local path named after its
        # key, which used to be the version-qualified name of the source.
        monkeypatch.chdir(tmp_path)
        (tmp_path / "d").mkdir()
        fs, _ = self._make_object_fs(b"data")

        fs.get(rpath, lpath)
        assert sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*")) == sorted(
            {"d", expected}
        )
        assert (tmp_path / expected).read_bytes() == b"data"

    @pytest.mark.parametrize(
        "rpath",
        [
            "s3://bucket/a/..?versionId=v1",
            # The sources without a version are named by the same pairing.
            ["s3://bucket/x/..", "s3://bucket/key?versionId=v1"],
        ],
    )
    def test_get_version_outside_destination(self, tmp_path, rpath):
        # A destination named after a key must stay under lpath, which
        # fsspec checks for the destinations that it names.
        (tmp_path / "d").mkdir()
        fs, _ = self._make_object_fs(b"data")

        with pytest.raises(ValueError, match="outside"):
            fs.get(rpath, f"{tmp_path}/d/")
        assert sorted(p.name for p in tmp_path.rglob("*")) == ["d"]

    def test_freed_by_reference_counting(self):
        # The filesystem holds no reference cycle, so a filesystem that is
        # not cached, such as the internal one of a cursor (GH-978), is freed
        # as soon as it is unused.
        fs = self._stubbed_fs()
        ref = weakref.ref(fs)
        gc.disable()
        try:
            del fs
            assert ref() is None
        finally:
            gc.enable()

    def test_mv_nothing_within_maxdepth(self):
        # Only directories within maxdepth: nothing is moved, as with copy().
        fs = self._make_fs()
        fs._expand_paths = mock.MagicMock(
            return_value=[("bucket/src/sub", S3Path("bucket", "src/sub"))]
        )
        fs.isdir = mock.MagicMock(return_value=True)

        fs.mv("s3://bucket/src", "s3://bucket/dst/", recursive=True, maxdepth=1)
        fs.core.call.assert_not_called()

    # The per-object method that each batch operation calls.
    BATCH_OPERATIONS = {
        "cat": "cat_file",
        "cat_ranges": "cat_file",
        "pipe": "pipe_file",
        "put": "put_file",
        "get": "get_file",
        "copy": "cp_file",
        "mv": "_copy_file",
    }

    @staticmethod
    def _batch(fs, operation, count, **kwargs):
        # Run a batch operation over count objects, with lists of sources and
        # destinations, which are paired as given without lookups.
        sources = [f"s3://bucket/src/{i}" for i in range(count)]
        targets = [f"s3://bucket/dst/{i}" for i in range(count)]
        local = [f"local/{i}" for i in range(count)]
        if operation == "cat":
            return fs.cat(sources, **kwargs)
        if operation == "cat_ranges":
            return fs.cat_ranges(sources, 0, 1, **kwargs)
        if operation == "pipe":
            return fs.pipe(dict.fromkeys(targets, b"x"), **kwargs)
        if operation == "put":
            return fs.put(local, targets, **kwargs)
        if operation == "get":
            return fs.get(sources, local, **kwargs)
        return getattr(fs, operation)(sources, targets, **kwargs)

    @pytest.mark.parametrize("operation", list(BATCH_OPERATIONS))
    def test_batch_operation_runs_calls_concurrently(self, operation):
        # GH-1322: the per-object calls of a batch operation run batch_size at
        # a time. Run one at a time, the first would wait for the others
        # until the barrier breaks.
        fs = self._make_fs()
        fs._delete_objects = mock.MagicMock()
        barrier = threading.Barrier(3, timeout=EVENT_TIMEOUT)

        def call(*args, **kwargs):
            barrier.wait()
            # The bytes of a read, which also count as a copied file.
            return b"x"

        setattr(fs, self.BATCH_OPERATIONS[operation], call)
        self._batch(fs, operation, 3, batch_size=3)

    @pytest.mark.parametrize(
        ("fs_batch_size", "batch_size", "expected"),
        [(None, None, 4), (None, -1, 4), (None, 3, 3), (2, None, 2), (2, 3, 3), (-1, None, 4)],
    )
    def test_batch_size(self, fs_batch_size, batch_size, expected):
        # GH-1322 (O1): at most batch_size calls run at once, by default that
        # of the filesystem; None or -1 is the size of the request pool
        # (max_workers, 4).
        fs = self._make_fs()
        fs.batch_size = fs_batch_size
        barrier = threading.Barrier(expected, timeout=EVENT_TIMEOUT)
        lock = threading.Lock()
        running = peak = 0

        def cat_file(path, **kwargs):
            nonlocal running, peak
            with lock:
                running += 1
                peak = max(peak, running)
            try:
                barrier.wait()
                return b""
            finally:
                with lock:
                    running -= 1

        fs.cat_file = cat_file
        # A multiple of each expected value, so that every round fills the barrier.
        self._batch(fs, "cat", 12, batch_size=batch_size)
        assert peak == expected

    @pytest.mark.parametrize("batch_size", [0, -2])
    def test_batch_size_invalid(self, batch_size):
        # GH-1322: a batch_size that is neither positive, -1, nor None raises,
        # per call and per filesystem.
        fs = self._make_fs()
        fs.cat_file = mock.MagicMock()
        with pytest.raises(ValueError, match="batch_size"):
            self._batch(fs, "cat", 2, batch_size=batch_size)
        fs.cat_file.assert_not_called()
        with pytest.raises(ValueError, match="batch_size"):
            S3FileSystem(batch_size=batch_size, skip_instance_cache=True)

    @pytest.mark.parametrize(
        ("count", "kwargs", "expected"),
        [
            # A single object keeps the window of the filesystem.
            (1, {}, None),
            (1, {"max_workers": 3}, 3),
            # Two at once: max_workers (4) // 2.
            (2, {}, 2),
            (2, {"max_workers": None}, 2),
            (2, {"max_workers": 0}, 2),
            (2, {"max_workers": 1}, 1),
            # Four at once: a larger max_workers is capped at 4 // 4.
            (4, {"max_workers": 3}, 1),
            # GH-1427: None or 0 takes the window of the filesystem also for
            # a single object. 0 used to reach the file, which rejects it.
            (1, {"max_workers": 0}, None),
        ],
    )
    def test_batch_window(self, count, kwargs, expected):
        # GH-1322 (O2): inside a batch, each object gets max_workers // n
        # parallel requests, n being the calls that run at once, so that the
        # batch keeps about max_workers requests in the request pool.
        fs = self._make_fs()
        windows = []
        lock = threading.Lock()

        def put_file(lpath, rpath, **kwargs):
            with lock:
                windows.append(kwargs.get("max_workers"))

        fs.put_file = put_file
        self._batch(fs, "put", count, **kwargs)
        assert windows == [expected] * count

    def test_put_window_counts_files(self, tmp_path):
        # GH-1427: the local directories of a recursive put(), which upload
        # nothing, take no share of max_workers. A file used to get a
        # smaller window for each directory that was paired with it.
        fs = self._make_fs()
        (tmp_path / "src" / "sub").mkdir(parents=True)
        (tmp_path / "src" / "sub" / "a").write_bytes(b"a")
        windows = {}
        lock = threading.Lock()

        def put_file(lpath, rpath, **kwargs):
            with lock:
                windows[os.path.basename(lpath)] = kwargs.get("max_workers")

        fs.put_file = put_file
        fs.put(f"{tmp_path}/src/", "s3://bucket/dst/", recursive=True)
        # The single file keeps the window of the filesystem.
        assert windows["a"] is None

    def test_batch_failure_stops_the_batch(self):
        # GH-1322 (B2): a failed call starts no further call and stops the
        # retries of the running one, whose backoff wait would take at least
        # EVENT_TIMEOUT seconds; its error is raised once that call has ended.
        fs = self._make_fs()
        operation = ThrottledOperation(operation_name="GetObject")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
        started, ended = set(), []

        def cat_file(path, **kwargs):
            started.add(path)
            if path == "bucket/src/0":
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            try:
                return throttled()
            finally:
                ended.append(path)

        fs.cat_file = cat_file
        begin = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            self._batch(fs, "cat", 4, batch_size=2)
        assert time.monotonic() - begin < EVENT_TIMEOUT
        assert operation.calls == 1
        assert started == {"bucket/src/0", "bucket/src/1"}
        assert ended == ["bucket/src/1"]

    def test_batch_interrupt_waits_for_running_calls(self):
        # GH-1322 (B3): an interrupt of the waiting thread starts no further
        # call and is raised once the running calls have ended.
        fs = self._make_fs()
        lock = threading.Lock()
        started, ended = [], []

        def get_file(rpath, lpath, **kwargs):
            with lock:
                started.append(rpath)
            # Runs until the interrupt stops the batch.
            with pytest.raises(CancelledError):
                poll_until(lambda: raise_if_stopped("end") or False, "the batch did not stop")
            with lock:
                ended.append(rpath)

        fs.get_file = get_file
        with sigint_when(lambda: len(started) == 2), pytest.raises(KeyboardInterrupt):
            self._batch(fs, "get", 4, batch_size=2)
        assert sorted(started) == sorted(ended) == ["bucket/src/0", "bucket/src/1"]

    @pytest.mark.parametrize("on_error", ["omit", "return"])
    def test_cat_on_error(self, on_error):
        # GH-1322 (B5): as in fsspec, a failed read does not stop the others
        # with "omit", which leaves out its path, or "return", which returns
        # its error in place of the contents.
        fs = self._make_fs()
        error = FileNotFoundError("bucket/src/0")

        def cat_file(path, **kwargs):
            if path == "bucket/src/0":
                raise error
            return path.encode()

        fs.cat_file = cat_file
        expected = {"bucket/src/1": b"bucket/src/1", "bucket/src/2": b"bucket/src/2"}
        if on_error == "return":
            expected = {"bucket/src/0": error, **expected}
        assert self._batch(fs, "cat", 3, on_error=on_error, batch_size=2) == expected

    @pytest.mark.parametrize("count", [1, 2])
    def test_cat_on_error_stops_on_interrupt(self, count):
        # GH-1322 (B5): a failure that is not an Exception, such as an
        # interrupt raised in a call, stops the batch also with on_error
        # "return", as fsspec catches Exception only. A single path runs in
        # the calling thread.
        fs = self._make_fs()
        fs.cat_file = mock.MagicMock(side_effect=[KeyboardInterrupt, b"x"])
        with pytest.raises(KeyboardInterrupt):
            self._batch(fs, "cat", count, on_error="return", batch_size=1)
        assert fs.cat_file.call_count == 1

    @pytest.mark.parametrize("count", [1, 2])
    def test_cat_in_stopped_scope(self, count):
        # GH-1472: in an enclosing stop scope that has stopped, cat() reads
        # nothing and raises CancelledError, also with on_error "return" and
        # for a single path, which runs in the calling thread.
        fs = self._make_fs()
        fs.cat_file = mock.MagicMock(return_value=b"x")
        stop = threading.Event()
        stop.set()
        with stop_retries_on(stop), pytest.raises(CancelledError):
            self._batch(fs, "cat", count, on_error="return", batch_size=1)
        fs.cat_file.assert_not_called()

    def test_cat_single_path_raises_cancellation(self):
        # GH-1472: as in a map, a read of a single path that a stop cancels
        # is raised also with on_error "return", not returned as its result.
        fs = self._make_fs()
        fs.cat_file = mock.MagicMock(side_effect=CancelledError)
        with pytest.raises(CancelledError):
            self._batch(fs, "cat", 1, on_error="return", batch_size=1)

    def test_cat_interrupted_while_assembling_keeps_no_contents(self):
        # GH-1322 (F5): an interrupt while cat() builds its dict, after the
        # reads have ended, keeps no contents in the traceback.
        fs = self._make_fs()

        class Contents:
            pass

        refs = []

        class Path(str):
            # Interrupts the insertion of the first path into the dict, once
            # both reads have ended.
            def __hash__(self):
                if len(refs) == 2:
                    raise KeyboardInterrupt
                return str.__hash__(self)

        def cat_file(path, **kwargs):
            contents = Contents()
            refs.append(weakref.ref(contents))
            return contents

        fs.cat_file = cat_file
        fs._expand_paths = mock.MagicMock(
            return_value=[(Path(p), Path(p)) for p in ("bucket/a", "bucket/b")]
        )
        gc.disable()
        try:
            with pytest.raises(KeyboardInterrupt) as info:
                fs.cat(["s3://bucket/a", "s3://bucket/b"], batch_size=2)
            assert info.value.__traceback__ is not None
            assert len(refs) == 2
            assert all(ref() is None for ref in refs)
        finally:
            gc.enable()

    def test_copy_on_error_ignore(self):
        # GH-1322 (B5): as in fsspec, on_error="ignore" skips a missing source
        # without stopping the other copies, and raises the other errors.
        fs = self._make_fs()
        copied = []

        def cp_file(path1, path2, **kwargs):
            if path1 == "bucket/src/0":
                raise FileNotFoundError(path1)
            if path1 == "bucket/src/2":
                raise PermissionError(path1)
            copied.append(path1)

        fs.cp_file = cp_file
        self._batch(fs, "copy", 2, on_error="ignore", batch_size=2)
        assert copied == ["bucket/src/1"]
        with pytest.raises(PermissionError):
            self._batch(fs, "copy", 3, on_error="ignore", batch_size=1)

    def test_copy_on_error_other_value_raises_missing_source(self):
        # GH-1456 (B5): only on_error="ignore" skips a missing source; another
        # value, such as "omit", raises it and starts no further copy, as in
        # fsspec's AsyncFileSystem._copy() and AioS3FileSystem. It used to
        # skip it, as in fsspec's AbstractFileSystem.copy().
        fs = self._make_fs()
        copied = []

        def cp_file(path1, path2, **kwargs):
            if path1 == "bucket/src/0":
                raise FileNotFoundError(path1)
            copied.append(path1)

        fs.cp_file = cp_file
        with pytest.raises(FileNotFoundError):
            self._batch(fs, "copy", 2, on_error="omit", batch_size=1)
        assert copied == []

    def test_mv_deletes_nothing_after_a_failed_copy(self):
        # GH-1322 (O3): mv() deletes once every copy has succeeded, also
        # when another copy ends after the failure.
        fs = self._make_fs()
        fs._delete_objects = mock.MagicMock()
        both = threading.Barrier(2, timeout=EVENT_TIMEOUT)
        failed = threading.Event()
        succeeded = []

        def copy_file(path1, path2, match_source, **kwargs):
            both.wait()
            if path1 == "bucket/src/0":
                failed.set()
                raise PermissionError(path1)
            # Succeeds once the failure has stopped the batch.
            assert failed.wait(EVENT_TIMEOUT)
            with pytest.raises(CancelledError):
                poll_until(lambda: raise_if_stopped("end") or False, "the batch did not stop")
            succeeded.append(path1)
            return S3Path.of(path1), None

        fs._copy_file = copy_file
        with pytest.raises(PermissionError):
            self._batch(fs, "mv", 2, batch_size=2)
        # The other copy succeeded after the failure, and nothing was deleted.
        assert succeeded == ["bucket/src/1"]
        fs._delete_objects.assert_not_called()

    @pytest.mark.parametrize(
        "case", ["copy-destination", "copy-source", "pipe", "put", "put-s3path", "get-stream"]
    )
    def test_batch_conflicting_pairs(self, case):
        # GH-1322: pairs whose outcome depended on the order of the sequential
        # loop raise before anything is transferred, as in mv().
        fs = self._make_fs()
        methods = set(self.BATCH_OPERATIONS.values())
        for method in methods:
            setattr(fs, method, mock.MagicMock())
        stream = io.BytesIO()
        operations = {
            # Two sources with one destination.
            "copy-destination": lambda: fs.copy(
                ["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/c"] * 2
            ),
            # A destination that is another source.
            "copy-source": lambda: fs.copy(
                ["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/b", "s3://bucket/c"]
            ),
            # Two keys of one object.
            "pipe": lambda: fs.pipe({"s3://bucket/a": b"1", "bucket/a": b"2"}),
            "put": lambda: fs.put(["x", "y"], ["s3://bucket/a", "bucket/a"]),
            # Equal only once the string is parsed.
            "put-s3path": lambda: fs.put(["x", "y"], ["s3://bucket/a", S3Path("bucket", "a")]),
            # One stream for two downloads.
            "get-stream": lambda: fs.get(["s3://bucket/a", "s3://bucket/b"], [stream] * 2),
        }
        with pytest.raises(ValueError, match="Cannot"):
            operations[case]()
        assert not any(getattr(fs, method).called for method in methods)

    def test_get_hard_links_conflict(self, tmp_path):
        # GH-1322: two local paths of one file conflict.
        fs = self._make_fs()
        fs.get_file = mock.MagicMock()
        (tmp_path / "a").write_bytes(b"")
        os.link(tmp_path / "a", tmp_path / "b")
        with pytest.raises(ValueError, match="same destination"):
            fs.get(["s3://bucket/a", "s3://bucket/b"], [str(tmp_path / "a"), str(tmp_path / "b")])
        fs.get_file.assert_not_called()

    def test_get_stream_and_path_of_one_file_conflict(self, tmp_path):
        # GH-1425: a stream and a local path of one file conflict, as two
        # local paths of it do. The stream was compared as an object only.
        fs = self._make_fs()
        fs.get_file = mock.MagicMock()
        (tmp_path / "a").write_bytes(b"")
        with (
            open(tmp_path / "a", "r+b") as stream,
            pytest.raises(ValueError, match="same destination"),
        ):
            fs.get(["s3://bucket/a", "s3://bucket/b"], [stream, str(tmp_path / "a")])
        fs.get_file.assert_not_called()

    @pytest.mark.parametrize("stream", ["devnull", "spooled"])
    def test_get_streams_of_no_regular_file(self, stream):
        # GH-1425: only the streams that open() returns for a regular file
        # are compared by their file. Two streams of a device do not
        # conflict, and the check does not roll a spooled temporary file
        # over to a file on disk, as asking it for a file descriptor does.
        fs = self._make_fs()
        fs.get_file = mock.MagicMock()
        with contextlib.ExitStack() as stack:
            streams = [
                stack.enter_context(
                    open(os.devnull, "wb")  # noqa: SIM115
                    if stream == "devnull"
                    else tempfile.SpooledTemporaryFile()  # noqa: SIM115
                )
                for _ in range(2)
            ]
            fs.get(["s3://bucket/a", "s3://bucket/b"], streams)
            assert fs.get_file.call_count == 2
            assert not any(getattr(s, "_rolled", False) for s in streams)

    def test_get_path_like_stream_destination(self, tmp_path):
        # GH-1425: one destination that is os.PathLike is a path, also when
        # it is file-like, as in fsspec's _get(); in a list, such an object
        # is written into.
        class PathLikeStream(io.BytesIO):
            def __fspath__(self):
                return str(tmp_path / "out")

        fs = self._make_fs()
        self._serve_keys(fs, {"a"})
        fs.get_file = mock.MagicMock()

        fs.get("s3://bucket/a", PathLikeStream())
        assert fs.get_file.call_args.args[:2] == ("bucket/a", f"{tmp_path}/out")

    def test_get_destination_sequence(self, tmp_path, monkeypatch):
        # GH-1425: as with AioS3FileSystem.get(), a tuple of destinations is
        # paired with a list of sources in order, as a list is, and its paths
        # are made absolute with "~" expanded, as one destination path is.
        # The tuple was paired with the sorted sources, and "~" was kept as a
        # relative directory.
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.chdir(tmp_path)
        fs = self._make_fs()
        self._serve_keys(fs, {"a", "b"})
        fs.get_file = mock.MagicMock()

        fs.get(["s3://bucket/b", "s3://bucket/a"], ("~/b", "a"))
        assert sorted(c.args[:2] for c in fs.get_file.call_args_list) == [
            # GH-1491: without the protocol, as the entry converts them.
            ("bucket/a", f"{tmp_path}/a"),
            ("bucket/b", f"{tmp_path}/home/b"),
        ]

    @pytest.mark.parametrize(
        ("keys", "conflict"),
        [
            # Two directories, which get_file() creates as local directories.
            ({"p1/data/f1", "p2/data/f2"}, False),
            # A directory, and an object written where it is created.
            ({"p1/data/f1", "p2/data"}, True),
        ],
    )
    def test_get_directories_with_one_destination(self, tmp_path, keys, conflict):
        # GH-1398: a directory source writes no local file, so directories
        # with one local path do not conflict unless an object is written
        # there too. They used to conflict.
        fs = self._make_fs()
        self._serve_keys(fs, keys)
        fs.get_file = mock.MagicMock()
        sources = ["s3://bucket/p1/data", "s3://bucket/p2/data"]

        with (
            pytest.raises(ValueError, match="same destination")
            if conflict
            else contextlib.nullcontext()
        ):
            fs.get(sources, f"{tmp_path}/out/", recursive=True)
        destinations = {c.args[1] for c in fs.get_file.call_args_list}
        # GH-1487: the check looked the directories up, so get() creates
        # their local directory without get_file(), which would look them up
        # again.
        expected = {f"{tmp_path}/out/{name}" for name in ("f1", "f2")}
        assert destinations == (set() if conflict else expected)
        assert (tmp_path / "out" / "data").is_dir() is not conflict

    @pytest.mark.parametrize(
        ("keys", "rpath", "lpath", "kwargs", "existing"),
        [
            # An object and a key below it.
            ({"k", "k/child"}, "s3://bucket/k", "out/", {"recursive": True}, None),
            # A key further below, whose parent directory the file would be.
            ({"k", "k/sub/deep"}, "s3://bucket/k", "out/", {"recursive": True}, None),
            # The matches of a glob pattern, expanded.
            ({"k", "k/child"}, "s3://bucket/k*", "out/", {"recursive": True}, None),
            # Destinations that the caller names, also with a directory
            # between them that no source names.
            (
                {"k", "k/child"},
                ["s3://bucket/k", "s3://bucket/k/child"],
                ["out/a", "out/a/b"],
                {},
                None,
            ),
            (
                {"k", "k/child"},
                ["s3://bucket/k", "s3://bucket/k/child"],
                ["out/a", "out/a/x/b"],
                {},
                None,
            ),
            # An existing local file at the destination of the object.
            ({"k", "k/child"}, "s3://bucket/k", "out/", {"recursive": True}, "out/k"),
            # GH-1467: with a requested version, the directories of a
            # recursion are downloaded as objects.
            (
                {"p/sub/leaf"},
                "s3://bucket/p",
                "out/",
                {"recursive": True, "maxdepth": 1, "version_id": "v1"},
                None,
            ),
        ],
    )
    def test_get_file_with_destinations_below_it(
        self, tmp_path, keys, rpath, lpath, kwargs, existing
    ):
        # GH-1487: a download that writes a file at a local path that another
        # destination lies below raises before any transfer. The downloads
        # failed midway instead, with FileExistsError or IsADirectoryError
        # depending on their order.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, keys)
        if existing:
            (tmp_path / existing).parent.mkdir(parents=True)
            (tmp_path / existing).write_bytes(b"local")
        local = (
            [f"{tmp_path}/{p}" for p in lpath] if isinstance(lpath, list) else f"{tmp_path}/{lpath}"
        )

        with pytest.raises(ValueError):  # noqa: PT011
            fs.get(rpath, local, **kwargs)
        assert not [name for name, _ in requests if name == "get_object"]
        written = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*"))
        assert written == (["out", existing] if existing else [])
        if existing:
            assert (tmp_path / existing).read_bytes() == b"local"

    @pytest.mark.parametrize(
        ("keys", "rpath", "local"),
        [
            # A folder marker names the local directory of its directory.
            ({"dir/", "dir/a", "dir/b"}, "s3://bucket/dir", ["dir/", "dir/a", "dir/b"]),
            ({"dir/", "dir/a", "dir/b"}, "s3://bucket/dir/", ["a", "b"]),
            # Also a nested one, and the one of an empty directory.
            (
                {"dir/", "dir/sub/", "dir/sub/c"},
                "s3://bucket/dir",
                ["dir/", "dir/sub/", "dir/sub/c"],
            ),
            ({"e/"}, "s3://bucket/e", ["e/"]),
        ],
    )
    def test_get_folder_markers(self, tmp_path, keys, rpath, local):
        # GH-1487: a listed key that ends in a slash, such as a folder marker
        # that the S3 console creates, creates its local directory, so it does
        # not conflict with its directory. It raised "Cannot get several
        # paths to the same destination.", and for "dir/" IsADirectoryError.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, keys)

        fs.get(rpath, f"{tmp_path}/out/", recursive=True)
        out = tmp_path / "out"
        assert (
            sorted(
                p.relative_to(out).as_posix() + ("/" if p.is_dir() else "") for p in out.rglob("*")
            )
            == local
        )
        # The markers are not downloaded.
        assert not [r for name, r in requests if name == "get_object" and r["Key"].endswith("/")]

    def test_get_key_ending_in_a_local_separator(self, tmp_path, monkeypatch):
        # GH-1487: only a trailing slash makes a listed key a folder marker
        # in get(), also where the local separator is another character,
        # such as a backslash on Windows, which names_directory() accepts.
        monkeypatch.setattr(
            s3_path_pairing, "trailing_sep", lambda path: path.endswith(("\\", "/"))
        )
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"p/name\\"})

        fs.get(
            "s3://bucket/p",
            [(tmp_path / "p").as_posix(), (tmp_path / "saved.bin").as_posix()],
            recursive=True,
        )
        assert (tmp_path / "p").is_dir()
        assert (tmp_path / "saved.bin").read_bytes() == b"aa"

    def test_get_folder_marker_of_an_existing_file(self, tmp_path):
        # GH-1487: an existing local file and that path with a trailing slash
        # are one local path, so an object and the folder marker of its name
        # conflict before the file is overwritten. They were compared as two
        # destinations, and the marker failed after the download.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"k", "k/"})
        (tmp_path / "out").mkdir()
        (tmp_path / "out" / "k").write_bytes(b"local")

        with pytest.raises(ValueError, match="same destination"):
            fs.get("s3://bucket/k", f"{tmp_path}/out/", recursive=True)
        assert not [name for name, _ in requests if name == "get_object"]
        assert (tmp_path / "out" / "k").read_bytes() == b"local"

    @pytest.mark.parametrize(
        ("keys", "rpath", "lpath", "existing"),
        [
            # An object, after another one to an unrelated destination.
            ({"k", "k2"}, ["s3://bucket/k2", "s3://bucket/k"], ["x", "out"], "out"),
            # The key dir/ paired as written, an object since GH-1511.
            ({"dir/", "dir/x"}, ["s3://bucket/dir/x", "s3://bucket/dir/"], ["out/x", "out"], "out"),
            # GH-1565: an object whose key another key lies below.
            (
                {"k", "k/child"},
                ["s3://bucket/k/child", "s3://bucket/k"],
                ["out/k/child", "out/k"],
                "out/k",
            ),
        ],
    )
    def test_get_file_to_an_existing_directory(self, tmp_path, keys, rpath, lpath, existing):
        # GH-1654: a source that is not a directory, paired with an existing
        # local directory, raises before any download. get_file() raised
        # IsADirectoryError for it after the other files were downloaded.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, keys)
        (tmp_path / existing).mkdir(parents=True)

        with pytest.raises(ValueError):  # noqa: PT011
            fs.get(rpath, [f"{tmp_path}/{p}" for p in lpath], batch_size=1)
        assert not [name for name, _ in requests if name == "get_object"]
        written = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*"))
        assert written == sorted({"out", existing})

    def test_get_missing_source_to_an_existing_directory(self, tmp_path):
        # GH-1654: the check raises the error of a lookup that fails before
        # any download, instead of taking the source for one that is not a
        # directory.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"k2"})
        (tmp_path / "out").mkdir()

        with pytest.raises(FileNotFoundError):
            fs.get(
                ["s3://bucket/k2", "s3://bucket/missing"],
                [f"{tmp_path}/out/x", f"{tmp_path}/out"],
                batch_size=1,
            )
        assert not [name for name, _ in requests if name == "get_object"]
        assert not (tmp_path / "out" / "x").exists()

    def test_get_file_lookup_error_of_a_bucket(self, tmp_path):
        # GH-1654: get_file() raises the error of the lookup of its source.
        # A missing bucket raised ValueError, as a path without a key.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, set())

        with pytest.raises(FileNotFoundError):
            fs.get_file("s3://other", str(tmp_path / "out"))
        assert not (tmp_path / "out").exists()

    def test_get_file_looks_up_with_the_parameters_of_the_filesystem(self, tmp_path):
        # GH-1654: the directory lookup of get_file() takes the parameters of
        # the filesystem as open() does, so a customer-provided key skips the
        # cached listings, which do not check it, and a key written after
        # the listing is downloaded.
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            skip_instance_cache=True,
            s3_additional_kwargs={"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32},
        )
        store, _ = serve_s3_keys(fs, {"dir/a"})
        fs.ls("s3://bucket/dir")
        store.add("dir/new")

        fs.get_file("s3://bucket/dir/new", str(tmp_path / "out"))
        assert (tmp_path / "out").read_bytes() == b"aa"

    def test_get_directories_to_existing_directories(self, tmp_path):
        # GH-1654: the check finds the sources of the existing local
        # directories of an earlier recursive get() to be directories, so the
        # download can be repeated into its local tree.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"t/a", "t/d/f", "t/e/"})

        out = tmp_path / "out"
        fs.get("s3://bucket/t", f"{tmp_path}/out/", recursive=True)
        (out / "t" / "d" / "f").write_bytes(b"local")
        fs.get("s3://bucket/t", f"{tmp_path}/out/", recursive=True)
        assert (out / "t" / "d" / "f").read_bytes() == b"aa"
        assert sorted(
            p.relative_to(out).as_posix() + ("/" if p.is_dir() else "") for p in out.rglob("*")
        ) == ["t/", "t/a", "t/d/", "t/d/f", "t/e/"]

    @pytest.mark.parametrize(
        "kwargs",
        [{"ExpectedBucketOwner": "o"}, {"s3_additional_kwargs": {"ExpectedBucketOwner": "o"}}],
    )
    @pytest.mark.parametrize("call", ["get_file", "get"])
    def test_get_directory_lookup_parameters(self, tmp_path, call, kwargs):
        # GH-1654: the lookup that finds a source to be a directory sends the
        # parameters of the call that authorize it, as the read of an object
        # does. It sent only those of the filesystem.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/child"})
        out = tmp_path / "out"
        if call == "get":
            # The check of get() looks up the source of an existing directory.
            out.mkdir()
            fs.get(["s3://bucket/dir/"], [str(out)], **kwargs)
        else:
            fs.get_file("s3://bucket/dir/", str(out), **kwargs)
        assert out.is_dir()
        lookups = [r for name, r in requests if name in {"head_object", "list_objects_v2"}]
        assert lookups
        assert {r.get("ExpectedBucketOwner") for r in lookups} == {"o"}

    def test_get_versions_of_a_recursion_to_separate_destinations(self, tmp_path):
        # GH-1467: with a requested version, the directories of a recursion
        # with maxdepth are downloaded as versions of objects, also to
        # destinations that the caller names apart.
        fs = self._make_fs()
        self._serve_keys(fs, {"p/sub/leaf"})
        fs.get_file = mock.MagicMock()

        fs.get(
            "s3://bucket/p",
            [(tmp_path / "p").as_posix(), (tmp_path / "sub").as_posix()],
            recursive=True,
            maxdepth=1,
            version_id="v1",
        )
        assert sorted(
            (str(c.args[0]), c.args[1], c.kwargs.get("version_id"))
            for c in fs.get_file.call_args_list
        ) == [
            ("bucket/p", (tmp_path / "p").as_posix(), "v1"),
            ("bucket/p/sub", (tmp_path / "sub").as_posix(), "v1"),
        ]

    def test_get_looks_up_directories_once(self, tmp_path):
        # GH-1487: the check looks up the directories that other destinations
        # lie below, and get() reuses the result instead of letting
        # get_file() look them up again, so a directory costs the requests
        # that it did before the check.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"t/d/f", "t/d/g"})

        fs.get("s3://bucket/t", f"{tmp_path}/out/", recursive=True)
        lookups = [r["Key"] for name, r in requests if name == "head_object"]
        assert sorted(k for k in lookups if k in {"t", "t/d"}) == ["t", "t/d"]
        assert sorted(p.name for p in (tmp_path / "out" / "t" / "d").iterdir()) == ["f", "g"]

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"version_id": "v1"},
            {"VersionId": "v1"},
            {"s3_additional_kwargs": {"VersionId": "v1"}},
        ],
    )
    def test_get_versions_with_one_destination(self, tmp_path, kwargs):
        # GH-1437: get_file() reads a version of a source, also one that a
        # VersionId parameter names, as an object, not as a directory, so
        # sources with one local path conflict.
        fs = self._make_fs()
        self._serve_keys(fs, {"p1/data/f1", "p2/data/f2"})
        fs.get_file = mock.MagicMock()

        with pytest.raises(ValueError, match="same destination"):
            fs.get(["s3://bucket/p1/data", "s3://bucket/p2/data"], f"{tmp_path}/out/", **kwargs)
        fs.get_file.assert_not_called()

    @pytest.mark.parametrize(
        ("pattern", "keys", "kwargs", "sources"),
        [
            # A prefix that a glob matches is left out as a directory.
            ("s3://bucket/k*", {"key/child"}, {}, []),
            # GH-1467: with a requested version, it is handed to get_file(),
            # which downloads the version of the object of that name. It was
            # left out.
            ("s3://bucket/k*", {"key/child"}, {"version_id": "v1"}, [("bucket/key", "v1")]),
            # A listed key that ends in a slash, such as a folder marker,
            # names a local directory, which no version is downloaded into.
            ("s3://bucket/**", {"d/"}, {"withdirs": False, "version_id": "v1"}, []),
        ],
    )
    def test_get_glob_version_of_a_prefix(self, tmp_path, pattern, keys, kwargs, sources):
        fs = self._make_fs()
        self._serve_keys(fs, keys)
        fs.get_file = mock.MagicMock()

        fs.get(pattern, f"{tmp_path}/out/", **kwargs)
        # The downloads run in parallel, in any order.
        assert (
            sorted((str(c.args[0]), c.kwargs.get("version_id")) for c in fs.get_file.call_args_list)
            == sources
        )

    def test_get_root_is_left_out(self, tmp_path):
        # The root path is a directory, which get() leaves out without a
        # recursion: nothing is downloaded and nothing raises.
        fs = self._make_fs()
        fs.get_file = mock.MagicMock()

        fs.get("s3://", f"{tmp_path}/out/")
        fs.get_file.assert_not_called()

    def test_put_directories_with_one_destination(self, tmp_path):
        # GH-1398: put_file() uploads nothing for a local directory, so
        # directories with one destination do not conflict. They used to.
        fs = self._make_fs()
        fs.put_file = mock.MagicMock()
        for name, file in (("a", "f1"), ("b", "f2")):
            (tmp_path / name / "data").mkdir(parents=True)
            (tmp_path / name / "data" / file).write_bytes(b"x")

        fs.put(
            [str(tmp_path / "a" / "data"), str(tmp_path / "b" / "data")],
            "s3://bucket/x/",
            recursive=True,
        )
        # The destinations named after the local files are S3Path objects.
        files = [str(c.args[1]) for c in fs.put_file.call_args_list if not os.path.isdir(c.args[0])]
        assert sorted(files) == ["bucket/x/f1", "bucket/x/f2"]

    def test_copy_skipped_directory_does_not_conflict(self):
        # GH-1322: a listed source without an object at its key, a prefix
        # that cp_file() skips, writes no destination, so its destination
        # being another source is no conflict.
        fs = self._make_fs()
        fs.cp_file = mock.MagicMock()
        fs._head_object = mock.MagicMock(
            side_effect=lambda path, **kwargs: (
                None if path.name.endswith("dir") else self._file_object("x")
            )
        )
        fs.copy(["s3://bucket/dir", "s3://bucket/x"], ["s3://bucket/x", "s3://bucket/y"])
        assert fs.cp_file.call_count == 2

    def test_expand_path_withdirs(self):
        # GH-1425: the expansion follows withdirs for a glob pattern, as
        # glob() does, and lists the directories below a recursive path
        # whatever withdirs, which get() may pass. A recursive path raised
        # TypeError for withdirs.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"d/a", "d/sub/b"})

        assert fs.expand_path("bucket/d/*", withdirs=False) == ["bucket/d/a"]
        assert fs.expand_path("bucket/d", recursive=True, withdirs=False) == [
            "bucket/d",
            "bucket/d/a",
            "bucket/d/sub",
            "bucket/d/sub/b",
        ]

    def test_cat_kwargs_of_expansion(self):
        # GH-1425: the keyword arguments of the expansion, such as prefix and
        # withdirs, select the paths and are not sent with GetObject, as
        # with get(), while the request parameters are. cat() sent them all,
        # which botocore rejected.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"d/a1", "d/a2/b", "d/b1"})

        assert fs.cat(
            "s3://bucket/d/*",
            prefix="a",
            withdirs=False,
            maxdepth=1,
            refresh=True,
            RequestPayer="requester",
        ) == {"bucket/d/a1": b"aa"}
        assert [r for name, r in requests if name == "get_object"] == [
            {"RequestPayer": "requester", "Bucket": "bucket", "Key": "d/a1"}
        ]

    def test_get_put_pass_kwargs_to_expansion(self, tmp_path):
        # GH-1322: as in fsspec, get() and put() pass their keyword arguments
        # to the expansion of the sources, such as prefix or assume_literal.
        fs = self._make_fs()
        fs.put_file = mock.MagicMock()
        (tmp_path / "a").write_bytes(b"")
        with mock.patch.object(
            LocalFileSystem, "expand_path", autospec=True, return_value=[str(tmp_path / "a")]
        ) as expand_path:
            fs.put(str(tmp_path / "a"), "s3://bucket/dst/", assume_literal=True)
        assert expand_path.call_args.kwargs["assume_literal"] is True
        fs._expand_paths = mock.MagicMock(
            return_value=[("bucket/root/a", S3Path("bucket", "root/a"))]
        )
        fs.get_file = mock.MagicMock()
        fs.get("s3://bucket/root/", str(tmp_path / "out") + "/", recursive=True, prefix="a")
        assert fs._expand_paths.call_args.kwargs["prefix"] == "a"

    @pytest.mark.parametrize("on_error", ["return", "raise"])
    def test_cat_ranges_on_error(self, on_error):
        # GH-1322 (B5): with on_error="return", a failed range returns its
        # error in place; otherwise it is raised.
        fs = self._make_fs()
        error = PermissionError("bucket/src/0")
        fs.cat_file = lambda path, start, end, **kwargs: (
            (_ for _ in ()).throw(error) if path == "s3://bucket/src/0" else b"x"
        )
        if on_error == "return":
            assert self._batch(fs, "cat_ranges", 2, on_error=on_error) == [error, b"x"]
        else:
            with pytest.raises(PermissionError):
                self._batch(fs, "cat_ranges", 2, on_error=on_error)

    def test_cat_ranges_iterable_offsets(self):
        # GH-1456 (B7): as in fsspec's AsyncFileSystem._cat_ranges() and
        # AioS3FileSystem, the starts and the ends may be any iterable, such
        # as tuples, with one offset per path. A tuple used to be taken as
        # the offset of every range, whose reads failed.
        fs = self._make_fs()
        reads = []

        def cat_file(path, start, end, **kwargs):
            reads.append((path, start, end))
            return b"x"

        fs.cat_file = cat_file
        assert fs.cat_ranges(["s3://bucket/a", "s3://bucket/b"], (0, 1), (2, 3), batch_size=1) == [
            b"x",
            b"x",
        ]
        assert reads == [("s3://bucket/a", 0, 2), ("s3://bucket/b", 1, 3)]

    @pytest.mark.parametrize("kind", ["mapping-proxy", "user-dict", "items"])
    def test_pipe_mapping(self, kind):
        # GH-1456 (B7): as in fsspec's AsyncFileSystem._pipe() and
        # AioS3FileSystem, pipe() writes the items of any object other than a
        # string with an items() method. Only a dict used to be accepted.
        fs = self._make_fs()
        written = []
        fs.pipe_file = lambda path, value, **kwargs: written.append((path, value))
        values = {"s3://bucket/a": b"1", "s3://bucket/b": b"2"}
        mappings = {
            "mapping-proxy": lambda: MappingProxyType(values),
            "user-dict": lambda: UserDict(values),
            "items": lambda: SimpleNamespace(items=values.items),
        }
        fs.pipe(mappings[kind](), batch_size=1)
        # GH-1491: converted once, as the lookups convert them.
        assert written == [(S3Path("bucket", "a"), b"1"), (S3Path("bucket", "b"), b"2")]

    def test_copy_in_place_does_not_conflict(self):
        # GH-1322: a pair whose destination is its own source rewrites the
        # object in place, such as with MetadataDirective="REPLACE".
        fs = self._make_fs()
        fs.cp_file = mock.MagicMock()
        fs.copy(["s3://bucket/a", "s3://bucket/b"], ["s3://bucket/a", "s3://bucket/c"])
        assert fs.cp_file.call_count == 2

    def test_get_outfile_runs_in_order(self):
        # GH-1322: downloads into one output stream run one after another, in
        # the order of the sources, in the calling thread, which may own the
        # stream; get_file() ignores the local paths then, so they do not
        # conflict.
        fs = self._make_fs()
        threads = set()

        def get_file(rpath, lpath, outfile, **kwargs):
            threads.add(threading.current_thread())
            outfile.write(rpath.encode() + b";")

        fs.get_file = get_file
        sources = [f"s3://bucket/src/{i}" for i in range(3)]
        outfile = io.BytesIO()
        fs.get(sources, ["unused"] * 3, outfile=outfile)
        # GH-1491: the sources are passed on without the protocol.
        assert outfile.getvalue() == b"".join(p[5:].encode() + b";" for p in sources)
        assert threads == {threading.current_thread()}

    def test_batch_callback_is_used_one_thread_at_a_time(self):
        # GH-1322: the callback of a batch and its branches are used from the
        # threads of the batch one at a time; fsspec callbacks need not be
        # thread-safe, nor their branches independent of them.
        fs = self._make_fs()
        busy = threading.Lock()
        overlaps = []

        exited = []

        class Child(Callback):
            # A branch that needs its context: fsspec enters it with "with",
            # and passes on the callback that __enter__() returns.
            entered = False

            def __enter__(self):
                SharedCallback._use(self)
                entered = Child()
                entered.entered = True
                return entered

            def __exit__(self, *exc_args):
                SharedCallback._use(self)
                exited.append(self.entered)

            def set_size(self, size):
                assert self.entered
                SharedCallback._use(self)

            def relative_update(self, inc=1):
                assert self.entered
                SharedCallback._use(self)

            def close(self):
                SharedCallback._use(self)

        class SharedCallback(Callback):
            def _use(self):
                if not busy.acquire(blocking=False):
                    overlaps.append(threading.current_thread().name)
                    return
                try:
                    time.sleep(0.01)
                finally:
                    busy.release()

            def branched(self, path_1, path_2, **kwargs):
                self._use()
                # A branch that shares the lock of its parent.
                return Child()

            def set_size(self, size):
                self._use()

            def relative_update(self, inc=1):
                self._use()

        def put_file(lpath, rpath, callback, **kwargs):
            callback.set_size(5)
            for _ in range(5):
                callback.relative_update(1)

        fs.put_file = put_file
        self._batch(fs, "put", 4, batch_size=4, callback=SharedCallback())
        assert overlaps == []
        # The branches that branched() returned are exited.
        assert exited == [False] * 4

    @pytest.mark.parametrize("kwargs", [{"batch_size": 2}, {"max_workers": 2}])
    def test_rm_batch_size(self, kwargs):
        # GH-1322 (O4): rm(batch_size=) counts the DeleteObjects requests at
        # once; max_workers is its deprecated alias.
        fs = self._make_fs()
        fs._delete_objects = mock.MagicMock()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            fs.rm(["s3://bucket/a?versionId=v1"], **kwargs)
        assert fs._delete_objects.call_args.kwargs["max_workers"] == 2
        deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert len(deprecations) == ("max_workers" in kwargs)
        with pytest.raises(TypeError, match="max_workers"):
            fs.rm(["s3://bucket/a?versionId=v1"], batch_size=2, max_workers=2)

    def test_get_file_stopped_writes_no_further_block(self):
        # GH-1322 (B2): a download whose batch has stopped writes no further
        # block, including the ones read when the stop came (GH-1323: those
        # of the wave).
        fs, _ = self._make_object_fs(b"abcdefgh")
        stop = threading.Event()
        get_object = fs.core.client.get_object.side_effect

        def stopping(**request):
            # The batch stops while the first wave, of one range, is read.
            stop.set()
            return get_object(**request)

        fs.core.client.get_object.side_effect = stopping
        outfile = io.BytesIO()
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.get_file("s3://bucket/key", outfile=outfile, block_size=4, max_workers=1)
        assert outfile.getvalue() == b""

    def test_multipart_copy_annotations_retry_after_stop(self):
        # GH-1322: the annotations of a committed multipart copy are copied
        # to the end also once an enclosing batch has stopped, retries
        # included, so that the object keeps all of them.
        fs = self._make_fs()
        stop = threading.Event()

        def complete(*args, **kwargs):
            # The batch stops once the object is committed.
            stop.set()
            return SimpleNamespace(version_id="v1", etag='"e"')

        plan = self._committing_copy(fs, ("a",), complete=complete)
        operation = ThrottledOperation(failures=1, operation_name="PutObjectAnnotation")
        fs.core.copy_object_annotation = retried(operation, RetryConfig(attempt=2, multiplier=0))
        # GH-1520: the stop is raised once the annotations have been copied.
        with stop_retries_on(stop), pytest.raises(CancelledError, match="finish the copy"):
            fs._copy_object_with_multipart_upload(plan.source, plan.destination, max_workers=2)
        assert operation.calls == 2

    @staticmethod
    def _committing_copy(fs, annotations=(), complete=None, bucket="bucket", key="dst"):
        # A multipart copy of two parts whose upload is created and completed,
        # with the given annotations.
        plan = S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path(bucket, key),
            size=2,
            ranges=((0, 1), (1, 2)),
            annotations=tuple(annotations),
        )
        fs.core.plan_multipart_copy = mock.MagicMock(return_value=plan)
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": bucket, "Key": key, "UploadId": "id"})
        )
        fs.core.upload_part_copy = lambda part_number, **kwargs: SimpleNamespace(
            etag='"e"', part_number=part_number
        )
        fs.core.complete_multipart_upload = complete or (
            lambda *args, **kwargs: SimpleNamespace(version_id="v1", etag='"e"')
        )
        fs.core.abort_multipart_upload = mock.MagicMock()
        return plan

    @pytest.mark.parametrize("max_workers", [1, 3])
    @pytest.mark.parametrize(
        ("failing", "raised", "logged"), [(("a2",), "a2", []), (("a3", "a1"), "a1", ["a3"])]
    )
    def test_multipart_copy_attempts_every_annotation(
        self, caplog, max_workers, failing, raised, logged
    ):
        # GH-1520: once the upload has completed, every annotation is
        # attempted, also after another has failed, and the first failure in
        # the order of the annotations is raised once all have ended, with
        # the others logged by name; the destination is kept. The
        # annotations after a failure used to be skipped.
        fs = self._make_fs()
        plan = self._committing_copy(fs, ("a1", "a2", "a3"))
        attempted = []
        a3_settled = threading.Event()
        submit_to = _S3PoolScope.submit_to

        def record_settled(scope, future, fn, *args, **kwargs):
            if args and args[-1] == "a3":
                future.add_done_callback(lambda _: a3_settled.set())
            submit_to(scope, future, fn, *args, **kwargs)

        def copy_object_annotation(name, *args, **kwargs):
            attempted.append(name)
            if name == "a1" and "a3" in failing and max_workers > 1:
                # a3 has failed first, so that the order of the annotations,
                # not that of the failures, selects the error.
                assert a3_settled.wait(EVENT_TIMEOUT)
            if name in failing:
                raise PermissionError(name)

        fs.core.copy_object_annotation = copy_object_annotation
        with (
            mock.patch.object(_S3PoolScope, "submit_to", autospec=True, side_effect=record_settled),
            caplog.at_level(logging.ERROR, logger="pyathena.filesystem.s3"),
            pytest.raises(PermissionError, match=raised),
        ):
            fs._copy_object_with_multipart_upload(
                plan.source, plan.destination, max_workers=max_workers
            )
        assert sorted(attempted) == ["a1", "a2", "a3"]
        errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
        assert len(errors) == len(logged)
        assert all(name in error for name, error in zip(logged, errors, strict=True))
        fs.core.abort_multipart_upload.assert_not_called()

    def test_multipart_copy_keeps_no_other_failure(self, monkeypatch):
        # GH-1520: the annotation failures that are not raised are freed
        # while the raised one is kept, without the garbage collector: the
        # frames that its traceback keeps hold neither them nor the results
        # of the map. The logger, whose records would keep them, is off.
        monkeypatch.setattr(logging.getLogger("pyathena.filesystem.s3"), "disabled", True)
        fs = self._make_fs()
        plan = self._committing_copy(fs, ("a1", "a2"))
        refs = {}

        class DeniedError(PermissionError):
            # A PermissionError that a weak reference can follow.
            pass

        def copy_object_annotation(name, *args, **kwargs):
            error = DeniedError(name)
            refs[name] = weakref.ref(error)
            raise error

        fs.core.copy_object_annotation = copy_object_annotation
        gc_enabled = gc.isenabled()
        gc.disable()
        try:
            with pytest.raises(PermissionError, match="a1") as raised:
                fs._copy_object_with_multipart_upload(plan.source, plan.destination, max_workers=1)
            assert raised.value is refs["a1"]()
            # Once the thread of the call has let it go too.
            poll_until(lambda: refs["a2"]() is None, "a failure that is not raised is kept")
        finally:
            if gc_enabled:
                gc.enable()

    @pytest.mark.parametrize("interrupt", [False, True])
    def test_multipart_copy_failed_annotation_logged_on_stop(self, caplog, interrupt):
        # GH-1520: a stop of an enclosing scope during the annotation copies,
        # or an interrupt of their wait, is raised in place of a failed
        # annotation copy, which is logged with its name.
        fs = self._make_fs()
        stop = threading.Event()

        def complete(*args, **kwargs):
            if not interrupt:
                # The scope stops once the object is committed.
                stop.set()
            return SimpleNamespace(version_id="v1", etag='"e"')

        plan = self._committing_copy(fs, ("a1", "a2"), complete=complete)

        def copy_object_annotation(name, *args, **kwargs):
            if name == "a1":
                raise PermissionError("denied")

        fs.core.copy_object_annotation = copy_object_annotation
        if interrupt:

            def interrupted_map(fn, items, **kwargs):
                # The copies end, and then the wait for them is interrupted.
                for item in items:
                    with contextlib.suppress(Exception):
                        fn(item)
                raise KeyboardInterrupt

            fs._map = interrupted_map
        with (
            caplog.at_level(logging.ERROR, logger="pyathena.filesystem.s3"),
            stop_retries_on(stop),
            pytest.raises(KeyboardInterrupt if interrupt else CancelledError),
        ):
            fs._copy_object_with_multipart_upload(plan.source, plan.destination)
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR] == [
            "Failed to copy annotation a1 of s3://bucket/src to s3://bucket/dst."
        ]

    def test_multipart_copy_refused_annotation_is_raised(self):
        # GH-1520: an annotation copy that the request pool refuses, which
        # never runs, fails the copy as a failed one does; it used to be
        # dropped.
        fs = self._make_fs()
        plan = self._committing_copy(fs, ("a1", "a2"))
        copied = []
        fs.core.copy_object_annotation = lambda name, *args, **kwargs: copied.append(name)
        submit_to = _S3PoolScope.submit_to

        def refuse_a2(scope, future, fn, *args, **kwargs):
            if args and args[-1] == "a2":
                # As a pool that has been shut down fails a call it refuses.
                future.set_exception(RuntimeError("refused"))
                return
            submit_to(scope, future, fn, *args, **kwargs)

        with (
            mock.patch.object(_S3PoolScope, "submit_to", autospec=True, side_effect=refuse_a2),
            pytest.raises(RuntimeError, match="refused"),
        ):
            fs._copy_object_with_multipart_upload(plan.source, plan.destination, max_workers=1)
        assert copied == ["a1"]

    @pytest.mark.parametrize("stopped", ["before", "head", "tagging", "annotations"])
    def test_multipart_copy_stopped_sends_no_lookup(self, stopped):
        # GH-1520: a stopped multipart copy sends none of the lookups of its
        # plan that it has not sent yet, also when the stop arrives during
        # one of them.
        fs = self._make_fs()
        stop = threading.Event()
        sent = []

        def call(method, **request):
            name = method._extract_mock_name().split(".")[-1]
            sent.append(name)
            if name == {
                "head": "head_object",
                "tagging": "get_object_tagging",
                "annotations": "list_object_annotations",
            }.get(stopped):
                stop.set()
            if name == "head_object":
                return {"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
            if name == "list_object_annotations":
                # A first page of two.
                if sent.count(name) == 1:
                    return {"Annotations": [], "NextContinuationToken": "next"}
                return {"Annotations": []}
            return {"TagSet": []}

        fs.core.call = call
        if stopped == "before":
            stop.set()
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs._copy_object_with_multipart_upload(S3Path("bucket", "src"), S3Path("bucket", "dst"))
        assert (
            sent
            == {
                "before": [],
                "head": ["head_object"],
                "tagging": ["head_object", "get_object_tagging"],
                "annotations": ["head_object", "get_object_tagging", "list_object_annotations"],
            }[stopped]
        )

    def test_cp_file_stopped_when_source_outgrown(self):
        # GH-1520: a copy whose scope stops while CopyObject fails because
        # the source has grown raises the stop, and CopyObject is its last
        # request: the source is not looked up again.
        fs = self._make_fs()
        cached = self._file_object("src")
        cached.size = 1
        fs._listing_cache.put_lookup(S3Path("bucket", "src"), {}, cached)
        error = botocore.exceptions.ClientError(
            {
                "Error": {"Code": "InvalidRequest", "Message": "InvalidRequest"},
                "ResponseMetadata": {"HTTPStatusCode": 400},
            },
            "CopyObject",
        )
        stop = threading.Event()

        def copy_object(request):
            stop.set()
            raise S3ClientError(error).os_error from error

        requests = self._record_requests(fs, responses={"copy_object": copy_object})
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.cp_file("s3://bucket/src", "s3://bucket/dst")
        assert [name for name, _ in requests] == ["copy_object"]

    def test_multipart_copy_without_annotations_raises_stop(self):
        # GH-1520: a multipart copy that an enclosing stop scope stops once
        # its upload has been sent to completion raises the stop once the
        # upload has completed, also without annotations, as one with
        # annotations does once they have been copied.
        fs = self._make_fs()
        stop = threading.Event()

        def complete(*args, **kwargs):
            stop.set()
            return SimpleNamespace(version_id="v1", etag='"e"')

        plan = self._committing_copy(fs, complete=complete)
        with stop_retries_on(stop), pytest.raises(CancelledError, match="which is committed"):
            fs._copy_object_with_multipart_upload(plan.source, plan.destination)
        fs.core.abort_multipart_upload.assert_not_called()

    def test_copy_object_stopped_sends_no_request(self):
        # GH-1520: a copy in a stopped scope sends nothing, neither the
        # lookup of its source nor CopyObject, and raises the stop, as a
        # write does.
        fs = self._make_fs()
        requests = self._record_requests(fs)
        stop = threading.Event()
        stop.set()
        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.cp_file("s3://bucket/src", "s3://bucket/dst")
        assert requests == []

    def test_copy_object_with_multipart_upload_interrupted_cleanup_leaves_running_part(self):
        # GH-1520: an interrupt of the cleanup of a multipart copy leaves the
        # request scope without waiting for a part copy that still runs, as
        # the interrupt stops the cleanup. Leaving it used to wait for the
        # part, up to one UploadPartCopy of 5 GiB.
        fs = self._make_fs()
        plan = self._committing_copy(fs)
        started, release = threading.Event(), threading.Event()

        def upload_part_copy(part_number, **kwargs):
            if part_number == 1:
                started.set()
                release.wait(2 * EVENT_TIMEOUT)
                return SimpleNamespace(etag='"e"', part_number=part_number)
            assert started.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.upload_part_copy = upload_part_copy
        try:
            with (
                mock.patch.object(S3WriteSession, "abort", side_effect=KeyboardInterrupt),
                pytest.raises(KeyboardInterrupt),
            ):
                call_bounded(
                    fs._copy_object_with_multipart_upload,
                    plan.source,
                    plan.destination,
                    max_workers=2,
                )
            assert not release.is_set()
        finally:
            release.set()

    @pytest.mark.parametrize(
        ("bucket", "evicted"), [("b--usw2-az1--x-s3", True), ("bucket", False)]
    )
    def test_multipart_copy_invalidates_directory_bucket_listing(self, bucket, evicted):
        # GH-1520 (from GH-1527): as a file does, a multipart copy
        # invalidates the listings above its upload in a directory bucket
        # once the creation has succeeded, since a delimited listing there
        # shows the upload. A listing cached during the copy used to lack it.
        fs = self._make_fs()
        plan = self._committing_copy(fs, bucket=bucket, key="dir/upload/dst")
        cache = fs._listing_cache
        cache.put_listing(f"{bucket}/dir", "/", [S3Object.directory(bucket, "dir/other")])
        evictions = []

        def upload_part_copy(part_number, **kwargs):
            if part_number == 1:
                evictions.append(cache.get_listing(f"{bucket}/dir", "/") is None)
            return SimpleNamespace(etag='"e"', part_number=part_number)

        fs.core.upload_part_copy = upload_part_copy
        fs._copy_object_with_multipart_upload(plan.source, plan.destination, max_workers=1)
        assert evictions == [evicted]

    def test_cp_file_multipart_parameters(self):
        # GH-967: block_size and max_workers control a multipart copy and are
        # not sent to S3.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        fs.cp_file(
            "s3://bucket/src",
            "s3://bucket/dst",
            block_size=fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE,
            max_workers=2,
            RequestPayer="requester",
        )
        assert [request for name, request in requests if name == "copy_object"] == [
            {
                "CopySource": {"Bucket": "bucket", "Key": "src"},
                "Bucket": "bucket",
                "Key": "dst",
                "RequestPayer": "requester",
            }
        ]

    def test_cp_file_multipart_copy_parameters(self):
        # GH-967: an object larger than the maximum part size is copied in
        # ranges of block_size by max_workers workers, and neither parameter
        # is sent to S3.
        size = 5 * 2**30 + 2**20
        fs = self._make_fs()
        # Fewer workers than the copy is given: both part copies have to run
        # at once to pass the barrier.
        fs.max_workers = 1
        both_running = threading.Barrier(2, timeout=EVENT_TIMEOUT)

        def upload_part_copy(request):
            both_running.wait()
            return {"CopyPartResult": {"ETag": '"e"'}}

        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {"ContentLength": size},
                "upload_part_copy": upload_part_copy,
            },
        )

        fs.cp_file(
            "s3://bucket/src",
            "s3://bucket/dst",
            block_size=3 * 2**30,
            max_workers=2,
            RequestPayer="requester",
            # Copy without reading the metadata, tags and annotations of the
            # source (GH-973).
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )
        assert not [r for _, r in requests if {"block_size", "max_workers"} & set(r)]
        assert sorted(
            request["CopySourceRange"] for name, request in requests if name == "upload_part_copy"
        ) == [f"bytes=0-{3 * 2**30 - 1}", f"bytes={3 * 2**30}-{size - 1}"]
        assert "copy_object" not in [name for name, _ in requests]

    @staticmethod
    def _stubbed_copy_fs(**kwargs):
        # max_workers=1 copies the parts in the order of the stubbed
        # responses.
        return S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            skip_instance_cache=True,
            max_workers=1,
            **kwargs,
        )

    @staticmethod
    def _multipart_copy(fs, source_bucket="bucket", **kwargs):
        fs._copy_object_with_multipart_upload(
            S3Path(source_bucket, "src"),
            S3Path("bucket", "dst"),
            block_size=MULTIPART_COPY_BLOCK_SIZE,
            **kwargs,
        )

    def test_copy_object_with_multipart_upload_copies_source(self):
        # GH-973: as CopyObject does by default, the multipart copy copies
        # the content headers, the user-defined metadata, the tags and the
        # annotations of the source, ignoring the values of the copy; the
        # source condition goes to the part copies, and the source's lookups
        # get the source's expected bucket owner.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stub_multipart_copy(stubber)
            self._multipart_copy(fs, **MULTIPART_COPY_KWARGS)
            stubber.assert_no_pending_responses()

    def test_copy_object_with_multipart_upload_failed_listing(self):
        # GH-973: the annotations are listed before the upload is created, so
        # a caller without s3:ListObjectAnnotations fails before anything is
        # written.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stub_multipart_copy(stubber, fail_list=True)
            with pytest.raises(PermissionError):
                self._multipart_copy(fs, **MULTIPART_COPY_KWARGS)
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("abort_fails", [False, True])
    def test_copy_object_with_multipart_upload_failed_part(self, abort_fails):
        # A failed part copy aborts the upload; an abort that fails too does
        # not replace the error of the part.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stub_multipart_copy(stubber, fail_part=True, fail_abort=abort_fails)
            with pytest.raises(OSError, match="part failed"):
                self._multipart_copy(fs, **MULTIPART_COPY_KWARGS)
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("failed_part", [1, 2])
    def test_copy_object_with_multipart_upload_failed_part_stops_running_parts(self, failed_part):
        # GH-1203: a failed part copy stops the retries of the running ones
        # before the upload is aborted; their backoff wait would take at least
        # EVENT_TIMEOUT seconds. GH-1178: the failure is handled without
        # waiting for the parts before it, which used to be collected in
        # part-number order.
        fs = self._make_fs()
        plan = S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path("bucket", "dst"),
            size=3,
            ranges=((0, 1), (1, 2), (2, 3)),
        )
        fs.core.plan_multipart_copy = mock.MagicMock(return_value=plan)
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "id"})
        )
        fs.core.abort_multipart_upload = mock.MagicMock()
        operation = ThrottledOperation(operation_name="UploadPartCopy")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def upload_part_copy(part_number, **kwargs):
            if part_number == failed_part:
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            if part_number < 3:
                return throttled()
            return SimpleNamespace(etag='"e"', part_number=part_number)

        fs.core.upload_part_copy = upload_part_copy
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            fs._copy_object_with_multipart_upload(plan.source, plan.destination, max_workers=2)
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        fs.core.abort_multipart_upload.assert_called_once()

    def test_copy_object_with_multipart_upload_failed_annotation(self):
        # GH-973: a failed annotation copy is raised; the completed
        # destination is neither aborted nor deleted. GH-1520: the other
        # annotation is still copied; it used to be skipped.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stub_multipart_copy(stubber, fail_annotation=True)
            with pytest.raises(PermissionError):
                self._multipart_copy(fs, **MULTIPART_COPY_KWARGS)
            stubber.assert_no_pending_responses()

    def test_cp_file_failed_multipart_copy_invalidates_cache(self):
        # GH-973: a multipart copy that fails to copy an annotation has
        # written the destination, so its cached entries are removed.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("src"))
        fs._info_entry.return_value.size = S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1
        fs._copy_object_with_multipart_upload = mock.MagicMock(side_effect=PermissionError)
        fs._listing_cache.put_lookup(S3Path("bucket", "dst"), {}, self._file_object("dst"))

        with pytest.raises(PermissionError):
            fs.cp_file("s3://bucket/src", "s3://bucket/dst")
        assert fs._listing_cache.get_lookup(S3Path("bucket", "dst"), {}) is None

    @pytest.mark.parametrize(
        ("code", "lookup", "multipart"),
        [
            # A source that outgrew CopyObject since its size was cached is
            # looked up again, without the cache, and copied with parts,
            ("InvalidRequest", S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1, True),
            # while another InvalidRequest is raised, also when the lookup
            # fails, and another error is raised without a lookup.
            ("InvalidRequest", 1, False),
            ("InvalidRequest", FileNotFoundError("src"), False),
            (
                "InvalidRequest",
                botocore.exceptions.EndpointConnectionError(endpoint_url="x"),
                False,
            ),
            ("AccessDenied", None, False),
        ],
        ids=["outgrown", "small", "lookup_failed", "lookup_unreachable", "other_error"],
    )
    def test_cp_file_source_outgrown(self, code, lookup, multipart):
        # GH-1522: the size that chose CopyObject can come from the listing
        # cache and predate an overwrite of the source.
        fs = self._make_fs()
        cached = self._file_object("src")
        cached.size = 1
        lookups = [cached]
        if isinstance(lookup, int):
            lookups.append(self._file_object("src"))
            lookups[1].size = lookup
        elif lookup is not None:
            lookups.append(lookup)
        fs._info_entry = mock.MagicMock(side_effect=lookups)
        error = botocore.exceptions.ClientError(
            {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": 400}},
            "CopyObject",
        )

        def copy_object(*args, **kwargs):
            raise S3ClientError(error).os_error from error

        fs.core.copy_object = mock.MagicMock(side_effect=copy_object)
        fs._copy_object_with_multipart_upload = mock.MagicMock()

        if multipart:
            fs.cp_file("s3://bucket/src", "s3://bucket/dst", RequestPayer="requester")
            fs._copy_object_with_multipart_upload.assert_called_once_with(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                max_workers=None,
                block_size=None,
                RequestPayer="requester",
            )
        else:
            with pytest.raises(OSError, match=code) as raised:
                fs.cp_file("s3://bucket/src", "s3://bucket/dst", RequestPayer="requester")
            # CopyObject's own error, not one of the lookup.
            assert raised.value.__cause__ is error
            fs._copy_object_with_multipart_upload.assert_not_called()
        assert fs._info_entry.call_args_list[1:] == (
            [mock.call(S3Path("bucket", "src"), refresh=True, RequestPayer="requester")]
            if lookup is not None
            else []
        )

    @pytest.mark.parametrize("size", [0, 10])
    def test_copy_object_with_multipart_upload_small_head_object_size(self, size):
        # GH-973: when a cached size over 5 GiB is stale and HeadObject
        # reports a size that fits in a single CopyObject request, including
        # an empty object, the reported version is copied with CopyObject.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stubber.add_response("head_object", {"ContentLength": size, "VersionId": "v1"}, None)
            stubber.add_response(
                "copy_object",
                {},
                {
                    "CopySource": {"Bucket": "bucket", "Key": "src", "VersionId": "v1"},
                    "Bucket": "bucket",
                    "Key": "dst",
                    "ContentType": "text/csv",
                    "RequestPayer": "requester",
                },
            )
            self._multipart_copy(fs, ContentType="text/csv", RequestPayer="requester")
            stubber.assert_no_pending_responses()

    def test_copy_object_with_multipart_upload_replace_directives(self):
        # GH-973: REPLACE uses the values of the copy without reading the
        # source, and EXCLUDE skips the annotations.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            # Read only for the version, which a bucket without versioning
            # does not report.
            stubber.add_response(
                "head_object",
                {"ContentLength": MULTIPART_COPY_SIZE, "ContentType": "text/csv"},
                None,
            )
            stubber.add_response(
                "create_multipart_upload",
                {"Bucket": "bucket", "Key": "dst", "UploadId": "u"},
                {"Bucket": "bucket", "Key": "dst", "ContentType": "text/plain", "Tagging": "a=1"},
            )
            for _ in (1, 2):
                stubber.add_response("upload_part_copy", {"CopyPartResult": {"ETag": '"p"'}}, None)
            stubber.add_response("complete_multipart_upload", {"ETag": '"dst"'}, None)
            self._multipart_copy(
                fs,
                ContentType="text/plain",
                Tagging="a=1",
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
            stubber.assert_no_pending_responses()

    def test_copy_object_with_multipart_upload_unknown_parameter(self):
        # GH-1229: a parameter that CopyObject does not accept reaches
        # CreateMultipartUpload, so that botocore rejects it as it does for
        # CopyObject, instead of the copy dropping it. Nothing is written.
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client) as stubber:
            stubber.add_response("head_object", {"ContentLength": MULTIPART_COPY_SIZE}, None)
            # The Stubber checks the parameters before botocore validates
            # them, which then fails before the response would be returned.
            stubber.add_response(
                "create_multipart_upload",
                {"Bucket": "bucket", "Key": "dst", "UploadId": "u"},
                {"Bucket": "bucket", "Key": "dst", "ContentTyp": "text/csv"},
            )
            with pytest.raises(ValueError, match="ContentTyp"):
                self._multipart_copy(
                    fs,
                    ContentTyp="text/csv",
                    MetadataDirective="REPLACE",
                    TaggingDirective="REPLACE",
                    AnnotationDirective="EXCLUDE",
                )

    @pytest.mark.parametrize(
        "directive",
        [
            {"MetadataDirective": "EXCLUDE"},
            {"TaggingDirective": "copy"},
            {"AnnotationDirective": "REPLACE"},
        ],
    )
    def test_copy_object_with_multipart_upload_invalid_directive(self, directive):
        fs = self._stubbed_copy_fs()
        with Stubber(fs.core.client), pytest.raises(ValueError, match="Invalid"):
            self._multipart_copy(fs, **directive)

    def test_copy_object_with_multipart_upload_sse_c_source(self):
        # GH-973: the source's SSE-C key reaches its HeadObject, and an SSE-C
        # object, which cannot have annotations, is not listed for them.
        fs = self._stubbed_copy_fs()
        sse_c = {"CopySourceSSECustomerAlgorithm": "AES256", "CopySourceSSECustomerKey": "k" * 32}
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object",
                {"ContentLength": MULTIPART_COPY_SIZE, "ContentType": "text/csv"},
                {
                    "Bucket": "bucket",
                    "Key": "src",
                    "SSECustomerAlgorithm": "AES256",
                    "SSECustomerKey": "k" * 32,
                },
            )
            stubber.add_response(
                "create_multipart_upload",
                {"Bucket": "bucket", "Key": "dst", "UploadId": "u"},
                {"Bucket": "bucket", "Key": "dst", "ContentType": "text/csv", "Metadata": {}},
            )
            for _ in (1, 2):
                stubber.add_response("upload_part_copy", {"CopyPartResult": {"ETag": '"p"'}}, None)
            stubber.add_response("complete_multipart_upload", {"ETag": '"dst"'}, None)
            self._multipart_copy(fs, TaggingDirective="REPLACE", **sse_c)
            stubber.assert_no_pending_responses()

    def test_copy_object_with_multipart_upload_directory_bucket_source(self):
        # GH-973: objects in a directory bucket have neither tags nor
        # annotations, and the bucket supports neither GetObjectTagging nor
        # ListObjectAnnotations.
        fs = self._stubbed_copy_fs()
        bucket = "bucket--usw2-az1--x-s3"
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object",
                {"ContentLength": MULTIPART_COPY_SIZE, "ContentType": "text/csv"},
                {"Bucket": bucket, "Key": "src"},
            )
            stubber.add_response(
                "create_multipart_upload",
                {"Bucket": "bucket", "Key": "dst", "UploadId": "u"},
                {"Bucket": "bucket", "Key": "dst", "ContentType": "text/csv", "Metadata": {}},
            )
            for _ in (1, 2):
                stubber.add_response("upload_part_copy", {"CopyPartResult": {"ETag": '"p"'}}, None)
            stubber.add_response("complete_multipart_upload", {"ETag": '"dst"'}, None)
            self._multipart_copy(fs, source_bucket=bucket)
            stubber.assert_no_pending_responses()

    def test_pipe_file_invalid_path_raises(self):
        fs = self._make_fs()
        with pytest.raises(ValueError, match="Cannot write to a bucket"):
            fs.pipe_file("s3://bucket", b"data")
        with pytest.raises(ValueError, match="version"):
            fs.pipe_file("s3://bucket/key?versionId=12345abcde", b"data")

    def test_pipe_file_non_contiguous_memoryview(self):
        # A non-contiguous memoryview within the block size, 4 items of 2
        # bytes here, is uploaded with PutObject.
        fs = self._make_fs()
        # A block size of 8 bytes is valid for this core.
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 8
        fs.core.put_object = mock.MagicMock()
        value = memoryview(b"ab" * 8).cast("H")[::2]

        fs.pipe_file("s3://bucket/key", value, block_size=8)

        fs.core.put_object.assert_called_once_with(S3Path("bucket", "key"), b"ab" * 4)

    @pytest.mark.parametrize("intrans", [False, True])
    @pytest.mark.parametrize("size", [1, S3FileSystem.DEFAULT_BLOCK_SIZE + 1])
    @pytest.mark.parametrize(
        ("path", "key"),
        [
            ("s3://bucket/dir/key/", "dir/key/"),
            ("s3://bucket//", "/"),
            # An S3Path is written as it is, also a key that looks like a
            # version path.
            (S3Path("bucket", "key?versionId=v1"), "key?versionId=v1"),
        ],
    )
    def test_pipe_file_key_as_written(self, intrans, size, path, key):
        # GH-1511: the key is written as written, also one that ends in a
        # slash, whatever the size of the value. GH-1037 had made every path
        # write the key without the slash, as open() writes it, "bucket//"
        # raised ValueError, and an S3Path raised AttributeError.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)

        with fs.transaction if intrans else contextlib.nullcontext():
            fs.pipe_file(path, b"a" * size)
            # A write of a transaction is committed with it.
            assert objects == ({} if intrans else {key: b"a" * size})
        assert objects == {key: b"a" * size}

    @pytest.mark.parametrize("path", ["s3://bucket/new/", S3Path("bucket", "new/")])
    def test_pipe_file_key_as_written_drops_cached_listing(self, path):
        # GH-1511: a write of a key that ends in a slash drops the cached
        # listing of the bucket, in which its directory appears.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"a"})
        assert fs.ls("s3://bucket", detail=False) == ["bucket/a"]

        fs.pipe_file(path, b"")
        assert sorted(fs.ls("s3://bucket", detail=False)) == ["bucket/a", "bucket/new"]

    @pytest.mark.parametrize(
        ("path", "key"),
        [("s3://bucket/dir/", "dir/"), ("s3::bucket/dir/", "dir/"), ("s3://bucket//", "/")],
    )
    def test_put_file_key_as_written(self, tmp_path, path, key):
        # GH-1511: put_file() writes the key as written, also one that ends
        # in a slash, as pipe_file() and touch() write it. It wrote the key
        # without the slash, as open() does, and raised ValueError for
        # "bucket//".
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"dir"})
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a")

        fs.put_file(str(lpath), path)
        assert s3_request_targets(requests) == [("put_object", key, None)]
        assert store == {"dir", key}

    @pytest.mark.parametrize("method", ["pipe_file", "put_file"])
    def test_create_key_as_written(self, tmp_path, method):
        # GH-1511: mode="create" checks the key as written, so an object of
        # the name without the trailing slash does not exist at "dir/".
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store, requests = serve_s3_keys(fs, {"dir"})
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a")

        def create():
            if method == "pipe_file":
                fs.pipe_file("s3://bucket/dir/", b"a", mode="create")
            else:
                fs.put_file(str(lpath), "s3://bucket/dir/", mode="create")

        create()
        assert s3_request_targets(requests) == [
            ("head_object", "dir/", None),
            ("put_object", "dir/", None),
        ]
        assert store == {"dir", "dir/"}
        with pytest.raises(FileExistsError):
            create()

    @pytest.mark.parametrize(("source", "data"), [("dir", b"payload"), ("dir/", b"marker")])
    def test_get_paired_source_as_written(self, tmp_path, source, data):
        # GH-1511: a source in a list paired with a list of destinations is
        # downloaded at its key as written, as get_file() and paired copy()
        # read it: "dir/" is the folder marker, while "dir" is the object.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        store_s3_objects(fs, {"dir": b"payload", "dir/": b"marker"})
        out = tmp_path / "out"

        fs.get([f"s3://bucket/{source}"], [str(out)])
        assert out.read_bytes() == data

    def test_get_paired_marker_with_destination_below(self, tmp_path):
        # GH-1511: a paired source "dir/" is the folder marker also for the
        # check of the local destinations, as get_file() reads it, so a file
        # below its local path is rejected before any download. The check
        # looked up "dir", found a directory, and dropped the marker.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/", "dir/x"})
        out = tmp_path / "out"

        with pytest.raises(ValueError, match="below"):
            fs.get(["s3://bucket/dir/", "s3://bucket/dir/x"], [str(out), str(out / "x")])
        assert [name for name, _ in requests if name == "get_object"] == []
        assert not out.exists()

    def test_info_of_marker_keeps_the_listing_of_its_directory(self):
        # GH-1511: a missing marker "dir/" found to be the directory dir keeps
        # the cached listing of dir, which does not list dir itself; it
        # evicted it, so the next ls() listed the directory again.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir/child"})
        fs.ls("s3://bucket/dir")

        assert fs.info(S3Path("bucket", "dir/"))["type"] == "directory"
        listed = sum(1 for name, _ in requests if name == "list_objects_v2")
        fs.ls("s3://bucket/dir")
        assert sum(1 for name, _ in requests if name == "list_objects_v2") == listed

    def test_get_file_marker_missing_after_listing(self, tmp_path):
        # GH-1511: a folder marker that a cached listing of its directory
        # does not hold is looked up, so get_file() of "dir/" creates the
        # local directory with a cold or a warm cache. The cached listing
        # raised FileNotFoundError.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        serve_s3_keys(fs, {"dir/child"})
        assert fs.ls("s3://bucket/dir", detail=False) == ["bucket/dir/child"]

        fs.get_file("s3://bucket/dir/", str(tmp_path / "out"))
        assert (tmp_path / "out").is_dir()

    @pytest.mark.parametrize(
        ("path", "key"), [("s3://bucket/dir/", "dir/"), ("s3://bucket//", "/")]
    )
    def test_get_file_key_as_written(self, tmp_path, path, key):
        # GH-1511: get_file() reads the key as written, such as the folder
        # marker "dir/" while an object "dir" also exists. It read "dir", and
        # created a local directory for "bucket//".
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"dir", "dir/", "dir/a", "/"})
        lpath = tmp_path / "out"

        fs.get_file(path, str(lpath))
        assert lpath.read_bytes() == b"aa"
        assert {k for _, k, _ in s3_request_targets(requests)} == {key}

    def test_pipe_file_memoryview_routed_by_bytes(self):
        # A memoryview larger than the block size in bytes, but not in items,
        # is uploaded as a multipart upload. Its item count used to route it
        # to PutObject, which accepts at most 5 GiB.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.core.put_object = mock.MagicMock()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        data = b"a" * (S3FileSystem.DEFAULT_BLOCK_SIZE + 4)

        fs.pipe_file("s3://bucket/key", memoryview(data).cast("I"))

        fs.core.put_object.assert_not_called()
        assert b"".join(c.kwargs["body"] for c in fs.core.upload_part.call_args_list) == data
        fs.core.complete_multipart_upload.assert_called_once()

    def test_pipe_file_buffered_non_contiguous_memoryview(self):
        # GH-997: a non-contiguous memoryview larger than the block size is
        # uploaded as a multipart upload; the buffer of the file used to
        # raise BufferError for it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        size = S3FileSystem.DEFAULT_BLOCK_SIZE + 1

        fs.pipe_file("s3://bucket/key", memoryview(b"ab" * size)[::2])

        assert b"".join(c.kwargs["body"] for c in fs.core.upload_part.call_args_list) == b"a" * size
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("intrans", [False, True])
    def test_pipe_file_failed_write(self, intrans):
        # GH-997: a write that fails on the buffered path leaves the existing
        # object unchanged. The file used to be committed when the failure
        # left the with block of fsspec's pipe_file(), which replaced the
        # object with an empty one, also later in a transaction. GH-1211: a
        # transaction that commits the failed write raises.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.put_object = mock.MagicMock()

        with (
            mock.patch.object(S3File, "write", side_effect=RuntimeError("write failed")),
            pytest.raises(S3WriteStateError) if intrans else contextlib.nullcontext(),
            fs.transaction if intrans else contextlib.nullcontext(),
            pytest.raises(RuntimeError, match="write failed"),
        ):
            fs.pipe_file("s3://bucket/key", b"a" * (S3FileSystem.DEFAULT_BLOCK_SIZE + 1))

        fs.core.put_object.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "compression", "key"),
        [
            ("s3://bucket/key", "gzip", "key"),
            ("s3://bucket/key.gz", "infer", "key.gz"),
        ],
    )
    @pytest.mark.parametrize("intrans", [False, True])
    @pytest.mark.parametrize("size", [1, S3FileSystem.DEFAULT_BLOCK_SIZE + 1])
    def test_pipe_file_compression(self, path, compression, key, intrans, size):
        # GH-1037: the value is compressed before it is uploaded, on every
        # path. The single-request path used to send compression to
        # PutObject, which botocore rejects.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.put_object = mock.MagicMock()
        value = b"a" * size

        with fs.transaction if intrans else contextlib.nullcontext():
            fs.pipe_file(path, value, compression=compression)

        # The compressed value fits in one block.
        (((s3_path, body), kwargs),) = fs.core.put_object.call_args_list
        assert s3_path.key == key
        assert "compression" not in kwargs
        assert gzip.decompress(body) == value

    @pytest.mark.parametrize("intrans", [False, True])
    def test_pipe_file_compression_multipart(self, intrans):
        # Compressed data larger than the block size is uploaded as a
        # multipart upload.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        # Random bytes stay larger than the block size when compressed.
        value = os.urandom(S3FileSystem.DEFAULT_BLOCK_SIZE + 1)

        with fs.transaction if intrans else contextlib.nullcontext():
            fs.pipe_file("s3://bucket/key", value, compression="gzip")

        body = b"".join(c.kwargs["body"] for c in fs.core.upload_part.call_args_list)
        assert gzip.decompress(body) == value
        fs.core.complete_multipart_upload.assert_called_once()

    def test_pipe_file_compression_non_contiguous_memoryview(self):
        fs = self._make_fs()
        fs.core.put_object = mock.MagicMock()

        fs.pipe_file("s3://bucket/key", memoryview(b"ab" * 4)[::2], compression="gzip")

        assert gzip.decompress(fs.core.put_object.call_args.args[1]) == b"aaaa"

    @pytest.mark.parametrize(
        ("path", "key"),
        [
            ("s3://bucket/key.txt", "key.txt"),
            # GH-1511: the key as written, which ends in a slash, has no
            # extension. It was inferred from, and written to, the key
            # without the slash.
            ("s3://bucket/key.gz/", "key.gz/"),
        ],
    )
    def test_pipe_file_compression_inferred_none(self, path, key):
        # "infer" uploads the value as it is for a key without the extension
        # of a codec, as open() does.
        fs = self._make_fs()
        fs.core.put_object = mock.MagicMock()

        fs.pipe_file(path, b"a", compression="infer")

        (((s3_path, body), kwargs),) = fs.core.put_object.call_args_list
        assert s3_path.key == key
        assert "compression" not in kwargs
        assert body == b"a"

    def test_pipe_file_unsupported_compression(self):
        fs = self._make_fs()

        with pytest.raises(ValueError, match="not supported"):
            fs.pipe_file("s3://bucket/key", b"a", compression="unknown")
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("intrans", [False, True])
    def test_pipe_file_compression_failed_write(self, intrans):
        # GH-1037: a failed write of a compressed value leaves the existing
        # object unchanged. open() used to return a compression wrapper,
        # without _close_without_commit(), and the object was replaced with
        # an empty compressed one.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.put_object = mock.MagicMock()
        # Random bytes stay larger than the block size when compressed, so
        # that the buffered path also writes them outside a transaction.
        value = b"a" if intrans else os.urandom(S3FileSystem.DEFAULT_BLOCK_SIZE + 1)

        with (
            mock.patch.object(S3File, "write", side_effect=RuntimeError("write failed")),
            pytest.raises(S3WriteStateError) if intrans else contextlib.nullcontext(),
            fs.transaction if intrans else contextlib.nullcontext(),
            pytest.raises(RuntimeError, match="write failed"),
        ):
            fs.pipe_file("s3://bucket/key", value, compression="gzip")
        gc.collect()

        fs.core.put_object.assert_not_called()
        fs.core.call.assert_not_called()

    def test_pipe_file_failed_write_aborts_multipart_upload(self):
        # GH-997: a write that fails after its multipart upload has started
        # aborts the upload instead of completing it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(side_effect=PermissionError("upload failed"))
        fs.core.complete_multipart_upload = mock.MagicMock()

        with pytest.raises(PermissionError):
            fs.pipe_file("s3://bucket/key", b"a" * (3 * S3FileSystem.DEFAULT_BLOCK_SIZE))

        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.call.assert_called_once_with(
            fs.core.client.abort_multipart_upload, Bucket="bucket", Key="key", UploadId="uploadid"
        )

    @pytest.mark.parametrize("intrans", [False, True])
    @pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt, PermissionError])
    def test_put_file_failed_write(self, tmp_path, intrans, error):
        # GH-1014: a failure inside the write loop, or a local file that
        # cannot be read, leaves the existing object unchanged. The remote
        # file used to be committed when the failure left the with block,
        # which replaced the object with the data written so far or with an
        # empty one, also later in a transaction. GH-1211: a transaction that
        # commits the failed write raises. A local file that cannot be read
        # opens no remote file.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.put_object = mock.MagicMock()
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a")
        callback = Callback()
        if error is PermissionError:
            if os.geteuid() == 0:
                pytest.skip("root can read a file without read permission.")
            lpath.chmod(0)
        else:
            callback.relative_update = mock.MagicMock(side_effect=error("callback failed"))

        with (
            pytest.raises(S3WriteStateError)
            if intrans and error is not PermissionError
            else contextlib.nullcontext(),
            fs.transaction if intrans else contextlib.nullcontext(),
            pytest.raises(error),
        ):
            fs.put_file(str(lpath), "s3://bucket/key", callback=callback)

        fs.core.put_object.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("intrans", [False, True])
    def test_put_file_failed_write_aborts_multipart_upload(self, tmp_path, intrans):
        # GH-1014: a failure after the first block was uploaded aborts the
        # multipart upload instead of completing it with that block only.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._transaction = None
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        callback = Callback()
        callback.relative_update = mock.MagicMock(side_effect=RuntimeError("callback failed"))
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a" * (2 * S3FileSystem.DEFAULT_BLOCK_SIZE + 1))

        with (
            pytest.raises(S3WriteStateError) if intrans else contextlib.nullcontext(),
            fs.transaction if intrans else contextlib.nullcontext(),
            pytest.raises(RuntimeError, match="callback failed"),
        ):
            fs.put_file(str(lpath), "s3://bucket/key", callback=callback)

        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.call.assert_called_once_with(
            fs.core.client.abort_multipart_upload, Bucket="bucket", Key="key", UploadId="uploadid"
        )

    @pytest.mark.parametrize("kwargs", [{"block_size": 4}, {}])
    def test_put_file_exceeding_max_parts(self, tmp_path, kwargs):
        # GH-953: a file that does not fit in the maximum number of parts is
        # rejected before anything is uploaded.
        fs = self._make_fs()
        fs.core.MULTIPART_UPLOAD_MAX_PARTS = 3
        # A block size of 4 bytes is valid for this core.
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.default_block_size = 4
        fs.open = mock.MagicMock()
        lpath = tmp_path / "data"
        lpath.write_bytes(b"a" * 13)

        with pytest.raises(ValueError, match="in 3 parts with a block size of 4 bytes"):
            fs.put_file(str(lpath), "s3://bucket/key", **kwargs)
        fs.open.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("filesystem_kwargs", "kwargs", "expected"),
        [
            ({}, {}, {"ContentType": "text/csv"}),
            ({}, {"ContentType": "text/plain"}, {"ContentType": "text/plain"}),
            # An explicit ContentType of the filesystem takes precedence over
            # the one guessed from the file extension.
            ({"ContentType": "application/octet-stream"}, {}, {}),
        ],
    )
    def test_put_file_content_type(self, tmp_path, filesystem_kwargs, kwargs, expected):
        fs = self._make_fs()
        fs.s3_additional_kwargs = filesystem_kwargs
        fs._open_path = mock.MagicMock()
        lpath = tmp_path / "data.csv"
        lpath.write_bytes(b"a")

        fs.put_file(str(lpath), "s3://bucket/key", **kwargs)

        assert fs._open_path.call_args.kwargs["s3_additional_kwargs"] == expected

    @pytest.mark.parametrize(
        ("value", "kwargs"),
        [
            (b"a" * 13, {"block_size": 4}),
            (b"a" * 13, {}),
            # The size of a memoryview is counted in bytes, not items.
            (memoryview(b"a" * 16).cast("I"), {}),
        ],
    )
    def test_pipe_file_exceeding_max_parts(self, value, kwargs):
        # GH-953: data that does not fit in the maximum number of parts is
        # rejected before anything is uploaded.
        fs = self._make_fs()
        fs.core.MULTIPART_UPLOAD_MAX_PARTS = 3
        # A block size of 4 bytes is valid for this core.
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.default_block_size = 4
        fs.open = mock.MagicMock()
        fs.core.put_object = mock.MagicMock()

        with pytest.raises(ValueError, match="in 3 parts with a block size of 4 bytes"):
            fs.pipe_file("s3://bucket/key", value, **kwargs)
        fs.open.assert_not_called()
        fs.core.put_object.assert_not_called()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("method", "kwargs", "default_block_size"),
        [
            pytest.param("pipe_file", {"block_size": 0}, None, id="pipe_file-zero"),
            pytest.param("pipe_file", {"block_size": -1}, None, id="pipe_file-negative"),
            pytest.param(
                "pipe_file",
                {"block_size": S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1},
                None,
                id="pipe_file-below_min",
            ),
            pytest.param(
                "pipe_file",
                {"block_size": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1},
                None,
                id="pipe_file-above_max",
            ),
            # The default of the filesystem, as for open().
            pytest.param(
                "pipe_file",
                {},
                S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1,
                id="pipe_file-default_below_min",
            ),
            pytest.param("put_file", {"block_size": 0}, None, id="put_file-zero"),
        ],
    )
    def test_pipe_put_file_invalid_block_size(self, tmp_path, method, kwargs, default_block_size):
        # GH-1592: the block size of a write is checked before any request,
        # including the lookup of mode="create", as open() checks it, whatever
        # the size of the data. Data up to the block size used to be written
        # with PutObject outside a transaction with a block size of 0 or
        # outside the part size limits, and put_file() took 0 for the default
        # of the filesystem. (In a transaction, see the aio test.)
        fs = self._make_fs()
        if default_block_size is not None:
            fs.default_block_size = default_block_size
        requests = self._record_requests(fs, exists=False)
        lpath = tmp_path / "data"
        lpath.write_bytes(b"abc")
        if method == "pipe_file":
            write = functools.partial(fs.pipe_file, "s3://bucket/key", b"abc")
        else:
            write = functools.partial(fs.put_file, str(lpath), "s3://bucket/key")

        with pytest.raises(ValueError, match="Block size must be between"):
            write(mode="create", **kwargs)
        assert requests == []

    @pytest.mark.parametrize("max_workers", [0, -1])
    def test_pipe_file_invalid_max_workers(self, max_workers):
        # GH-1619: max_workers is checked before any request, including the
        # lookup of mode="create", as open() checks it, also for data that
        # one PutObject writes, which used to ignore it.
        fs = self._make_fs()
        requests = self._record_requests(fs, exists=False)

        with pytest.raises(ValueError, match="max_workers must be greater than 0"):
            fs.pipe_file("s3://bucket/key", b"abc", mode="create", max_workers=max_workers)
        assert requests == []

    def test_pipe_max_workers_zero(self):
        # GH-1619: pipe() of a single path takes a max_workers of 0 for the
        # default, as with a mapping and AioS3FileSystem. It used to reach
        # pipe_file(), which rejects it.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        fs.pipe("s3://bucket/key", b"x" * (fs.default_block_size + 1), max_workers=0)

        assert [n for n, _ in requests] == [
            "create_multipart_upload",
            "upload_part",
            "complete_multipart_upload",
        ]

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            pytest.param(
                {"block_size": -1}, "Block size must be between", id="block_size-negative"
            ),
            pytest.param(
                {"block_size": S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1},
                "Block size must be between",
                id="block_size-below_min",
            ),
            pytest.param(
                {"block_size": S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1},
                "Block size must be between",
                id="block_size-above_max",
            ),
            pytest.param(
                {"max_workers": -1}, "max_workers must not be negative", id="max_workers-negative"
            ),
        ],
    )
    def test_cp_file_invalid_multipart_options(self, kwargs, match):
        # GH-1619: the options of a multipart copy are checked before any
        # request, also for a source that one CopyObject copies, which used
        # to ignore them.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        with pytest.raises(ValueError, match=match):
            fs.cp_file("s3://bucket/src", "s3://bucket/dst", **kwargs)
        assert requests == []

    @pytest.mark.parametrize("kwargs", [{"block_size": 0}, {"max_workers": 0}])
    def test_cp_file_falsy_multipart_options(self, kwargs):
        # GH-1619: 0 selects the default of a multipart copy option, as None
        # does, also for a source that one CopyObject copies.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        fs.cp_file("s3://bucket/src", "s3://bucket/dst", **kwargs)

        assert [n for n, _ in requests] == ["head_object", "copy_object"]

    def test_open_max_workers(self):
        # GH-1158: a file opened without max_workers takes the default of the
        # filesystem, which a write compares with its parts in flight.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"

        with fs.open("s3://bucket/key", "wb") as f:
            assert f.max_workers == fs.max_workers

    @pytest.mark.parametrize(
        ("max_workers", "config_kwargs", "pool_size", "pool_connections"),
        [
            (None, {}, 10, 10),
            (None, {"max_pool_connections": 25}, 25, 25),
            (4, {}, 4, 4),
            (4, {"max_pool_connections": 25}, 4, 25),
        ],
    )
    def test_request_pool_size(self, max_workers, config_kwargs, pool_size, pool_connections):
        # GH-1332: the request pool defaults to the connection pool of the S3
        # client, and a client that the filesystem builds takes its
        # connection pool from max_workers unless config_kwargs sets it.
        # max_workers used to default to cpu_count() * 5.
        fs = S3FileSystem(
            max_workers=max_workers,
            config_kwargs=config_kwargs,
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            skip_instance_cache=True,
        )
        assert fs.max_workers == pool_size
        assert fs._request_pool.max_workers == pool_size
        assert fs.core.client.meta.config.max_pool_connections == pool_connections

    def test_request_pool_size_of_client(self):
        # GH-1332: with a given client, the request pool takes the connection
        # pool of the client.
        fs = S3FileSystem(client=mock_client(7), skip_instance_cache=True)
        assert fs.max_workers == 7

    def test_client(self):
        # GH-1363: the filesystem sends its requests with the given client and
        # retry policy, whose two attempts fail with SlowDown, and borrows the
        # client: close() does not close it.
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
        )
        retry_config = RetryConfig(exceptions=["SlowDown"], attempt=2, multiplier=0)
        fs = S3FileSystem(client=client, retry_config=retry_config, skip_instance_cache=True)
        with Stubber(client) as stubber:
            for _ in range(2):
                stubber.add_client_error(
                    "head_object", service_error_code="SlowDown", http_status_code=503
                )
            with pytest.raises(OSError, match="Errno 16"):
                fs.info("bucket/key")
            stubber.assert_no_pending_responses()
        with mock.patch.object(client, "close") as close:
            fs.close()
        close.assert_not_called()

    def test_s3_filesystem(self):
        # GH-1363: s3_filesystem() creates a filesystem with the S3 client and
        # retry policy of a connection.
        connection = mock.MagicMock()
        connection.s3_client = mock_client(7)
        fs = s3_filesystem(connection, skip_instance_cache=True)
        assert type(fs) is S3FileSystem
        assert fs.core.client is connection.s3_client
        assert fs.core.retry_config is connection.retry_config
        assert fs.max_workers == 7

    @pytest.mark.parametrize("given", ["connection", "none"])
    def test_connection_rejected(self, given):
        # GH-1386: connection= raises, also as None, instead of reaching fsspec as
        # an unknown argument, with which the filesystem would build a client of
        # its own.
        connection = mock.MagicMock()
        s3_client = mock.PropertyMock(return_value=mock_client())
        type(connection).s3_client = s3_client
        with pytest.raises(
            TypeError, match=r"pyathena\.fs\.s3_filesystem\(connection(, S3FileSystem)?\)"
        ):
            S3FileSystem(
                connection=connection if given == "connection" else None,
                skip_instance_cache=True,
            )
        s3_client.assert_not_called()

    def test_positional_args_rejected(self):
        # GH-1386: every argument is a keyword argument, so a connection passed
        # by position does not become default_block_size.
        with pytest.raises(TypeError, match="positional argument"):
            S3FileSystem(mock.MagicMock(), client=mock_client(), skip_instance_cache=True)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"key": "dummy"},
            {"username": "dummy"},
            {"secret": "dummy"},
            {"password": "dummy"},
            {"token": "dummy"},
            {"profile": "dummy"},
            {"profile_name": "dummy"},
            {"anon": True},
            {"use_ssl": False},
            {"endpoint_url": "http://localhost:4566"},
            {"connect_timeout": 1},
            {"read_timeout": 1},
            {"client_kwargs": {}},
            {"config_kwargs": {}},
            {"region_name": "us-east-1"},
            {"aws_access_key_id": "dummy"},
            {"aws_secret_access_key": "dummy"},
            {"aws_session_token": "dummy"},
            {"botocore_session": mock.sentinel.botocore_session},
        ],
        ids=lambda kwargs: next(iter(kwargs)),
    )
    def test_client_building_args_rejected(self, kwargs):
        # GH-1339: a client-building argument given with a client used to be
        # ignored silently.
        with pytest.raises(TypeError, match=f"{next(iter(kwargs))} cannot be combined"):
            S3FileSystem(client=mock_client(), **kwargs)

    def test_pickle_client_rejected(self):
        # GH-1339: a boto3 client cannot be pickled; the filesystem names the
        # arguments that can.
        fs = S3FileSystem(client=S3_CLIENT, default_cache_type="none", skip_instance_cache=True)
        with pytest.raises(TypeError, match=r"cannot be pickled.*profile="):
            pickle.dumps(fs)
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 4
        with fs.open("s3://bucket/key", "rb") as f, pytest.raises(TypeError, match="profile="):
            pickle.dumps(f)

    def test_pickle_s3fs_args(self):
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            default_block_size=2**20,
            skip_instance_cache=True,
        )
        unpickled = pickle.loads(pickle.dumps(fs))
        assert unpickled.default_block_size == 2**20
        assert unpickled.core.client.meta.region_name == "us-east-1"

    def test_client_ignores_fsspec_config(self, monkeypatch):
        # GH-1363: settings of fsspec's configuration, such as the
        # FSSPEC_S3_ENDPOINT_URL environment variable, apply to every filesystem,
        # including the ones of the result sets, and do not conflict with a
        # client. An explicit argument with another value still does.
        monkeypatch.setitem(fsspec.config.conf, "s3", {"endpoint_url": "http://localhost:9000"})
        client = mock_client()
        fs = S3FileSystem(client=client, skip_instance_cache=True)
        assert fs.core.client is client
        with pytest.raises(TypeError, match="endpoint_url cannot be combined"):
            S3FileSystem(
                client=client, endpoint_url="http://localhost:9001", skip_instance_cache=True
            )

    def test_files_share_request_pool(self):
        # GH-1332: the reads of the files of a filesystem run in its request
        # pool, which bounds them together. Each file used to have a pool of
        # max_workers threads of its own.
        fs = self._make_fs()
        fs._request_pool = S3ThreadPool(2)
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 64
        call, state = overlapping_calls(2)

        def get_object(path, range_, **kwargs):
            call()
            return bytes(range_[1] - range_[0])

        fs.core.get_object = get_object

        def read(_):
            with fs.open(
                "s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=2
            ) as f:
                return f.read()

        with ThreadPoolExecutor(max_workers=2) as readers:
            assert list(readers.map(read, range(2))) == [bytes(64)] * 2
        assert state["peak"] == 2
        # Closing the files leaves the pool running.
        assert fs._request_pool.submit(sum, [1, 2]).result(EVENT_TIMEOUT) == 3
        fs._request_pool.shutdown()

    def test_file_without_executor_shares_request_pool(self):
        # GH-1332 (F1): a file constructed without an executor or max_workers
        # takes the max_workers of the filesystem and runs its reads in the
        # request pool of the filesystem; it used to start a pool of
        # cpu_count() * 5 threads of its own.
        fs = self._make_fs()
        fs._request_pool = S3ThreadPool(2)
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 64
        call, state = overlapping_calls(2)

        def get_object(path, range_, **kwargs):
            call()
            return bytes(range_[1] - range_[0])

        fs.core.get_object = get_object
        with S3File(fs, "s3://bucket/key", "rb", cache_type="none", block_size=16) as f:
            assert f.max_workers == fs.max_workers
            assert f.read() == bytes(64)
        # The file's max_workers is 4, but the pool of the filesystem has 2.
        assert state["peak"] == 2
        fs._request_pool.shutdown()

    @pytest.mark.parametrize("exit_with", ["close", "with"])
    def test_close_releases_threads(self, exit_with):
        # GH-1332: close(), also at the end of a with block, ends the threads
        # of the request pool, and the filesystem stays usable with new ones.
        fs = self._make_fs()
        threads = []

        def record():
            threads.append(threading.current_thread())

        if exit_with == "close":
            fs._request_pool.submit(record).result(EVENT_TIMEOUT)
            fs.close()
        else:
            with fs:
                fs._request_pool.submit(record).result(EVENT_TIMEOUT)
        threads[0].join(EVENT_TIMEOUT)
        assert not threads[0].is_alive()

        fs._request_pool.submit(record).result(EVENT_TIMEOUT)
        assert threads[1] is not threads[0]
        fs.close()

    @forking
    @pytest.mark.parametrize("cleanup", ["close", "close_without_commit"])
    def test_file_inherited_across_fork(self, cleanup):
        # GH-1332: in a forked child, a file that the parent opened raises on
        # use, and closing it, also at garbage collection, only marks it
        # closed, without uploading or aborting anything: the upload belongs
        # to the parent. GH-1628: each close runs on a handle of its own, so
        # that neither hides a regression of the other.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(fs)
        f = fs.open("s3://bucket/key", "wb", block_size=fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE)
        # GH-1518: with a multipart upload, which the cleanup of a failed
        # write in the child must not abort.
        f.write(b"x" * (fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE + 1))

        def child():
            for use in (lambda: f.write(b"y"), f.flush, f.commit, f.discard, f.read):
                with pytest.raises(RuntimeError, match="parent of this forked process"):
                    use()
            sent = len(requests)
            if cleanup == "close":
                f.close()
            else:
                # As after a failed write, such as in a callback of put_file().
                f._close_without_commit()
            return f.closed and len(requests) == sent

        try:
            # Held across the fork, as by another thread of the parent, so
            # that a close that touches the write in the child hangs there.
            with f._session._lock:
                assert run_in_forked_child(child) == 0
        finally:
            f._close_without_commit()

    def test_open_version_id(self):
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 4

        with fs.open("s3://bucket/key", "rb", version_id="v1") as f:
            assert f.version_id == "v1"
            # The size is that of the requested version, not the latest one.
            assert f.size == 4
        fs._info_entry.assert_called_once_with(S3Path("bucket", "key", "v1"), version_id="v1")
        # The version is carried in the path, and a reopened (e.g.,
        # unpickled) file reads it.
        assert f.path == "bucket/key?versionId=v1"
        assert f.__reduce__()[1][1] == S3Path("bucket", "key", "v1")
        # The argument must match the version in the path.
        with pytest.raises(ValueError, match="do not match"):
            fs.open("s3://bucket/key?versionId=v2", "rb", version_id="v1")

    @staticmethod
    def _serve_object_version(fs, version, data=b"data"):
        # Answer HeadObject and GetObject with data at the given version of
        # s3://bucket/key and an empty current version, recording the
        # requests by operation name.
        requests = []

        def answer(name, request):
            requests.append((name, request))
            if request.get("VersionId") == version:
                if name == "get_object":
                    return {"Body": io.BytesIO(data)}
                return {"ContentLength": len(data), "ETag": '"v1"', "VersionId": version}
            return {"ContentLength": 0, "ETag": '"current"'}

        answer_s3_requests(fs, answer)
        return requests

    @pytest.mark.parametrize(
        ("path", "kwargs", "version"),
        [
            ("s3://bucket/key", {"VersionId": "v1"}, "v1"),
            ("s3://bucket/key", {"VersionId": "v1", "version_id": "v1"}, "v1"),
            ("s3://bucket/key?versionId=v1", {"VersionId": "v1"}, "v1"),
            ("s3://bucket/key", {"s3_additional_kwargs": {"VersionId": "v1"}}, "v1"),
            # A version that ends in a slash is looked up as it is read. The
            # lookup of the path string dropped the slash.
            ("s3://bucket/key", {"VersionId": "v1/"}, "v1/"),
            ("s3://bucket/key", {"version_id": "v1/"}, "v1/"),
            # GH-1469: also one that the path names.
            ("s3://bucket/key?versionId=v1/", {}, "v1/"),
        ],
    )
    def test_open_version_id_parameter(self, path, kwargs, version):
        # GH-1437: a VersionId parameter names the version that is looked up,
        # as version_id does. The lookup sized the file by the current
        # version, which is empty here, so the read returned b"".
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._serve_object_version(fs, version)

        with fs.open(path, "rb", **kwargs) as f:
            assert f.read() == b"data"
        assert requests == [
            ("head_object", {"Bucket": "bucket", "Key": "key", "VersionId": version}),
            (
                "get_object",
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "VersionId": version,
                    "IfMatch": '"v1"',
                    "Range": "bytes=0-3",
                },
            ),
        ]
        assert f.path == f"bucket/key?versionId={version}"

    def test_open_version_id_parameter_reopens_the_version(self):
        # GH-1437: a reopened (e.g., unpickled) file is given the VersionId
        # parameter again, which takes precedence over one of the filesystem
        # as when it was opened.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.s3_additional_kwargs = {"VersionId": "v0"}
        requests = self._serve_object_version(fs, "v1")

        with fs.open("s3://bucket/key", "rb", VersionId="v1") as f:
            reopen, args = f.__reduce__()
        requests.clear()
        with reopen(*args) as reopened:
            assert reopened.read() == b"data"
        assert {r["VersionId"] for _, r in requests} == {"v1"}

    @pytest.mark.parametrize(
        ("path", "kwargs"),
        [
            ("s3://bucket/key", {"version_id": "v1/"}),
            ("s3://bucket/key", {"VersionId": "v1/"}),
            ("s3://bucket/key?versionId=v1/", {}),
        ],
    )
    def test_open_version_ending_in_a_slash_reopens_the_version(self, path, kwargs):
        # GH-1469: fsspec reopens a file (e.g., when it is unpickled) by its
        # path, which keeps the slash that ends the version ID. The reopened
        # file looked up the version v1.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._serve_object_version(fs, "v1/")

        with fs.open(path, "rb", **kwargs) as f:
            reopen, args = f.__reduce__()
        requests.clear()
        with reopen(*args) as reopened:
            assert reopened.read() == b"data"
        assert {r["VersionId"] for _, r in requests} == {"v1/"}

    @pytest.mark.parametrize(
        ("method", "expected"),
        [
            ("cat", b"data"),
            ("exists", True),
            ("size", 4),
            ("ls", ["bucket/key?versionId=v1/"]),
            ("walk", [("bucket/key?versionId=v1/", [], [""])]),
        ],
    )
    def test_version_ending_in_a_slash(self, method, expected):
        # GH-1469: a path that ends in a slash after its version ID names
        # that version. The slash was stripped, and the version v1 was looked
        # up; walk() also named the file after the path instead of "".
        fs = self._make_fs()
        requests = self._serve_object_version(fs, "v1/")

        result = getattr(fs, method)("s3://bucket/key?versionId=v1/")
        assert (list(result) if method == "walk" else result) == expected
        assert {r["VersionId"] for _, r in requests} == {"v1/"}

    @pytest.mark.parametrize("method", ["get", "copy"])
    def test_version_ending_in_a_slash_is_paired_as_an_object(self, tmp_path, method):
        # GH-1469: the slash of a version ID is not one of a directory, so
        # the version is transferred into the destination directory, named
        # after its key, also one that is looked up because its path ends in
        # no slash.
        fs = self._make_fs()
        self._serve_object_version(fs, "v1/")
        fs.get_file = mock.MagicMock()
        fs.cp_file = mock.MagicMock()

        if method == "get":
            (tmp_path / "out").mkdir()
            fs.get("s3://bucket/key?versionId=v1/", f"{tmp_path}/out")
            pairs = [c.args[:2] for c in fs.get_file.call_args_list]
            expected = f"{tmp_path.as_posix()}/out/key"
        else:
            fs.copy("s3://bucket/key?versionId=v1/", "s3://bucket/out/")
            pairs = [c.args[:2] for c in fs.cp_file.call_args_list]
            expected = "bucket/out/key"
        assert [(str(p1), str(p2)) for p1, p2 in pairs] == [("bucket/key?versionId=v1/", expected)]

    def test_copy_listed_marker_that_looks_like_a_version(self):
        # GH-1469: a listed key is named after its key, whose trailing slash
        # names a directory even after what looks like a version ID query, so
        # the folder marker d/x?versionId=1/ is left out of a copy with a
        # maxdepth, as other directories are.
        fs = self._make_fs()
        self._serve_keys(fs, {"d/x?versionId=1/", "d/y"})
        fs.cp_file = mock.MagicMock()

        fs.copy("s3://bucket/d", "s3://bucket/out/", recursive=True, maxdepth=2)
        assert [(str(c.args[0]), str(c.args[1])) for c in fs.cp_file.call_args_list] == [
            ("bucket/d/y", "bucket/out/y")
        ]

    def test_glob_pattern_ending_in_a_slash_after_a_query(self):
        # GH-1469: in a glob pattern, "?" matches any character, and a
        # trailing slash after what looks like a version ID query selects the
        # directories, as fsspec selects them for a pattern that ends in a
        # slash, although the slash is kept by _strip_protocol().
        fs = self._make_fs()
        self._serve_keys(fs, {"abversionId=v1/x", "acversionId=v1"})

        assert fs.glob("s3://bucket/a?versionId=v1/") == ["bucket/abversionId=v1"]
        found = fs.glob("s3://bucket/a?versionId=v1/", detail=True)
        assert {name: info["type"] for name, info in found.items()} == {
            "bucket/abversionId=v1": "directory"
        }

    def test_open_empty_version_id_parameter_is_sent(self):
        # GH-1437: an empty VersionId parameter is sent as given, as
        # cat_file() sends it, instead of the version that version_aware
        # pins.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.version_aware = True
        requests = []

        def answer(name, request):
            requests.append((name, request))
            if "Range" in request:
                return {"Body": io.BytesIO(b"data")}
            return {"ContentLength": 4, "ETag": '"e"', "VersionId": "v2"}

        answer_s3_requests(fs, answer)

        with fs.open("s3://bucket/key", "rb", VersionId="") as f:
            f.read()
        assert f.path == "bucket/key"
        assert [r.get("VersionId") for name, r in requests if name == "get_object"] == [""]

    @pytest.mark.parametrize(
        ("path", "kwargs"),
        [
            ("s3://bucket/key", {"VersionId": "v1", "version_id": "v2"}),
            ("s3://bucket/key?versionId=v2", {"VersionId": "v1"}),
        ],
    )
    def test_open_version_id_parameter_mismatch(self, path, kwargs):
        # GH-1437: a VersionId parameter must match the other forms of the
        # version, as version_id must match the path; no request is sent.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"

        with pytest.raises(ValueError, match="do not match"):
            fs.open(path, "rb", **kwargs)
        fs.core.call.assert_not_called()

    def test_open_write_drops_version_id_parameter(self):
        # GH-1437: the write requests do not accept a VersionId parameter,
        # which a write drops, as before.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._serve_object_version(fs, "v1")

        with fs.open("s3://bucket/key", "wb", VersionId="v1") as f:
            f.write(b"x")
        assert [(name, "VersionId" in r) for name, r in requests] == [("put_object", False)]

    def test_open_version_aware_pins_version_in_path(self):
        # GH-979: the version observed at open time is carried in the path as
        # an explicit version is, so that the metadata, attributes and URL of
        # the file describe that version, not the latest one.
        fs = self._make_fs()
        fs.version_aware = True
        fs.default_cache_type = "bytes"
        fs.core.call.side_effect = lambda method, **request: (
            "https://signed"
            if method is fs.core.client.generate_presigned_url
            else {"ContentLength": 4, "ETag": '"e"', "VersionId": "v1", "Metadata": {"a": "1"}}
        )

        with fs.open("s3://bucket/key", "rb") as f:
            assert f.version_id == "v1"
            assert f.path == "bucket/key?versionId=v1"
            assert f.metadata()["a"] == "1"
            assert f.getxattr("a") == "1"
            assert f.url() == "https://signed"
        requests = [c.kwargs for c in fs.core.call.call_args_list]
        # The open-time lookup, then metadata(), getxattr() and url().
        assert requests[1:3] == [{"Bucket": "bucket", "Key": "key", "VersionId": "v1"}] * 2
        assert requests[3]["Params"] == {"Bucket": "bucket", "Key": "key", "VersionId": "v1"}
        # A reopened (e.g., unpickled) file reads the same version.
        assert f.__reduce__()[1][1] == S3Path("bucket", "key", "v1")

    def test_open_read_keeps_caller_if_match(self):
        # GH-1334: the caller's condition is sent as given, not replaced by
        # the ETag of the lookup, so that S3 rejects a read of another object.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(fs)

        with fs.open("s3://bucket/key", "rb", IfMatch='"stale"') as f:
            f.read()
        reads = [request for name, request in requests if name == "get_object"]
        assert [request["IfMatch"] for request in reads] == ['"stale"']

    def test_open_read_reopen_keeps_parameters_and_pin(self):
        # GH-1334: fsspec reopens an unpickled file with its kwargs, which
        # carry the parameters of the requests, including the SSE-C key, and
        # the ETag and size looked up when it was opened, so that a reopened
        # file reads the same object, or fails, instead of reading another
        # object with the old size.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        etag = ['"e"']
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {"ContentLength": 2, "ETag": etag[0]},
            },
        )
        f = fs.open("s3://bucket/key", "rb", **self.LOOKUP_KWARGS)
        reopen, args = f.__reduce__()
        f.close()
        assert args[-1] == {**self.LOOKUP_KWARGS, "IfMatch": '"e"'}

        # The object is replaced by a larger one before the file is reopened.
        etag[0] = '"new"'
        requests.clear()
        with reopen(*args) as g:
            assert g.size == 2
            g.read()
        reads = [request for name, request in requests if name == "get_object"]
        assert reads == [
            {
                "Bucket": "bucket",
                "Key": "key",
                "Range": "bytes=0-1",
                "IfMatch": '"e"',
                **self.LOOKUP_KWARGS,
            }
        ]

    def test_open_read_reopen_keeps_max_workers(self):
        # GH-1517: a reopened file keeps the max_workers of the file; it took
        # that of the filesystem.
        fs, _ = self._make_object_fs(b"0123456789")
        with fs.open("s3://bucket/key", "rb", block_size=4, max_workers=2) as f:
            f.read(3)
            reopen, args = f.__reduce__()
        # Unpickled by its class, which pickles by reference.
        assert pickle.loads(pickle.dumps(reopen)) == reopen
        with reopen(*args) as g:
            assert type(g) is S3File
            assert g.max_workers == 2
            assert g.tell() == 3
            assert g.read() == b"3456789"

    def test_file_metadata_methods_send_lookup_parameters(self):
        # GH-1334: the metadata methods of a file send its lookup parameters,
        # and setxattr() sends them for both the source and the destination
        # of the copy, so that an SSE-C object keeps its key.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(
            fs, responses={"generate_presigned_url": lambda request: "https://signed"}
        )

        with fs.open("s3://bucket/key", "rb", ContentType="text/plain", **self.LOOKUP_KWARGS) as f:
            requests.clear()
            f.metadata()
            f.getxattr("a")
            f.url()
            # Only the parameters that the signed operation accepts.
            f.url(client_method="delete_object")
            f.setxattr(a="1")
            # Another encryption replaces the key of the destination.
            f.setxattr(copy_kwargs={"ServerSideEncryption": "AES256"}, a="2")
        assert [request for name, request in requests if name == "head_object"] == [
            {"Bucket": "bucket", "Key": "key", **self.LOOKUP_KWARGS}
        ] * 4
        urls = [request["Params"] for name, request in requests if name == "generate_presigned_url"]
        assert urls == [
            {"Bucket": "bucket", "Key": "key", **self.LOOKUP_KWARGS},
            {
                "Bucket": "bucket",
                "Key": "key",
                "ExpectedBucketOwner": "111122223333",
                "RequestPayer": "requester",
            },
        ]
        copies = [
            {
                k: v
                for k, v in request.items()
                if k not in {"Metadata", "MetadataDirective", "StorageClass"}
            }
            for name, request in requests
            if name == "copy_object"
        ]
        source = {
            "CopySource": {"Bucket": "bucket", "Key": "key"},
            "Bucket": "bucket",
            "Key": "key",
            "ExpectedBucketOwner": "111122223333",
            "RequestPayer": "requester",
            "ExpectedSourceBucketOwner": "111122223333",
            "CopySourceSSECustomerAlgorithm": "AES256",
            "CopySourceSSECustomerKey": "k" * 32,
        }
        assert copies == [
            {
                **source,
                "SSECustomerAlgorithm": "AES256",
                "SSECustomerKey": "k" * 32,
            },
            {**source, "ServerSideEncryption": "AES256"},
        ]

    def test_open_append_pins_read_object(self):
        # GH-1334: an existing object read into the buffer is read on the
        # condition of the ETag looked up, so that an object replaced since
        # is not combined with the metadata of the one looked up.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(fs)

        with fs.open("s3://bucket/key", "ab") as f:
            f.write(b"bb")
        (read,) = [request for name, request in requests if name == "get_object"]
        assert read == {"Bucket": "bucket", "Key": "key", "IfMatch": '"e"'}

    @pytest.mark.parametrize("mode", ["wb", "ab", "xb", "pipe-create"])
    def test_write_prefix_key(self, mode):
        # GH-1334: a key that is only a prefix of other keys has no object,
        # as when reading, so an append writes a new object, and an
        # exclusive create, by open() or pipe_file(), creates it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(
            fs,
            exists=False,
            responses={
                "list_objects_v2": lambda request: {
                    "KeyCount": 1,
                    "Contents": [{"Key": "dir/x"}],
                }
            },
        )

        if mode == "pipe-create":
            fs.pipe_file("s3://bucket/dir", b"bb", mode="create")
        else:
            with fs.open("s3://bucket/dir", mode) as f:
                f.write(b"bb")
        names = [name for name, _ in requests]
        assert "get_object" not in names
        (put,) = [request for name, request in requests if name == "put_object"]
        assert (put["Key"], put["Body"], put.get("IfNoneMatch")) == (
            "dir",
            b"bb",
            None if mode in {"wb", "ab"} else "*",
        )

    @pytest.mark.parametrize("mode", ["wb", "ab", "xb"])
    @pytest.mark.parametrize(
        ("path", "kwargs"),
        [
            ("s3://bucket/key", {"version_id": "v1"}),
            ("s3://bucket/key?versionId=v1", {}),
        ],
    )
    def test_open_version_id_for_writing(self, mode, path, kwargs):
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.core.call.side_effect = AssertionError("No request is expected.")

        with pytest.raises(ValueError, match="version specified"):
            fs.open(path, mode, **kwargs)

    @pytest.mark.parametrize("mode", ["wb", "ab", "xb"])
    @pytest.mark.parametrize(
        ("path", "block_size", "match"),
        [
            # GH-926: the message states the accepted range.
            (
                "s3://bucket/key",
                S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1,
                r"between 5 MiB \(5242880 bytes\) and 5 GiB \(5368709120 bytes\), inclusive",
            ),
            # GH-952: a part cannot be larger than the maximum part size.
            ("s3://bucket/key", S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1, "between"),
            ("s3://bucket", S3FileSystem.DEFAULT_BLOCK_SIZE, "does not contain a key"),
        ],
    )
    def test_open_invalid_for_writing(self, monkeypatch, mode, path, block_size, match):
        # GH-976: an open() that fails validation sends no request and leaves
        # no half-initialized file, whose garbage collection would close it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs.core.call.side_effect = AssertionError("No request is expected.")
        unraisable = []
        monkeypatch.setattr(sys, "unraisablehook", unraisable.append)

        with pytest.raises(ValueError, match=match):
            fs.open(path, mode, block_size=block_size)
        gc.collect()

        assert unraisable == []

    def test_open_append_keeps_metadata_of_listed_object(self):
        # A cached listing entry lacks the metadata that the rewritten object
        # keeps, so the append looks up the object.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._listing_cache.put_listing("bucket", "/", [self._file_object("key")])
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {
                    "ContentLength": 2,
                    "ContentType": "text/plain",
                    "Metadata": {"k": "v"},
                }
            },
        )
        fs.cat_file = mock.MagicMock(return_value=b"aa")

        with fs.open("s3://bucket/key", "ab") as f:
            f.write(b"bb")
        (head_name, head), (put_name, put) = requests
        assert (head_name, head) == ("head_object", {"Bucket": "bucket", "Key": "key"})
        assert (put_name, put["Body"], put["ContentType"], put["Metadata"]) == (
            "put_object",
            b"aabb",
            "text/plain",
            {"k": "v"},
        )

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            # The attributes of the existing object, without its object lock.
            (
                {},
                {
                    "ContentType": "text/plain",
                    "Metadata": {"k": "v"},
                    "StorageClass": "STANDARD_IA",
                    "ServerSideEncryption": "aws:kms",
                    "SSEKMSKeyId": "key-1",
                },
            ),
            # Those that the caller gives take precedence; the encryption is
            # kept or replaced as a whole.
            (
                {
                    "ContentType": "text/csv",
                    "Metadata": {"a": "b"},
                    "StorageClass": "STANDARD",
                    "ServerSideEncryption": "AES256",
                    "ObjectLockMode": "GOVERNANCE",
                },
                {
                    "ContentType": "text/csv",
                    "Metadata": {"a": "b"},
                    "StorageClass": "STANDARD",
                    "ServerSideEncryption": "AES256",
                    "ObjectLockMode": "GOVERNANCE",
                },
            ),
        ],
        ids=["inherited", "caller"],
    )
    def test_open_append_caller_parameters_take_precedence(self, kwargs, expected):
        # GH-1373: the rewritten object keeps the attributes of the existing
        # object that the caller does not give, but not its object lock.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {
                    "ContentLength": 2,
                    "ContentType": "text/plain",
                    "Metadata": {"k": "v"},
                    "StorageClass": "STANDARD_IA",
                    "ServerSideEncryption": "aws:kms",
                    "SSEKMSKeyId": "key-1",
                    "ObjectLockMode": "COMPLIANCE",
                    "ObjectLockRetainUntilDate": datetime(2030, 1, 1, tzinfo=UTC),
                    "ObjectLockLegalHoldStatus": "ON",
                }
            },
        )
        fs.cat_file = mock.MagicMock(return_value=b"aa")

        with fs.open("s3://bucket/key", "ab", **kwargs) as f:
            f.write(b"bb")
        ((_, request),) = [(n, r) for n, r in requests if n == "put_object"]
        assert request["Body"] == b"aabb"
        assert {
            k: v for k, v in request.items() if k not in {"Bucket", "Key", "Body", "IfMatch"}
        } == expected

    def test_open_append_lookup_failure(self, monkeypatch):
        # GH-976: an append whose lookup of the existing object fails leaves
        # no half-initialized file, whose garbage collection would close it.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"

        def info(path, **kwargs):
            # A new exception each time: one kept by a mock would keep its
            # traceback, and the file, alive.
            raise PermissionError("denied")

        fs._info_entry = info
        unraisable = []
        monkeypatch.setattr(sys, "unraisablehook", unraisable.append)

        with pytest.raises(PermissionError, match="denied"):
            fs.open("s3://bucket/key", "ab")
        gc.collect()

        assert unraisable == []
        fs.core.call.assert_not_called()

    LOOKUP_KWARGS = {
        "ExpectedBucketOwner": "111122223333",
        "RequestPayer": "requester",
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": "k" * 32,
    }

    @pytest.mark.parametrize("mode", ["rb", "ab", "xb"])
    def test_open_lookup_parameters(self, mode):
        # GH-1004: the lookups made while opening a file did not send its
        # parameters, so an object encrypted with a customer-provided key, or
        # in a requester-pays bucket, could not be opened.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        requests = self._record_requests(fs, exists=mode != "xb")

        # A read sets its own range, so a Range parameter is given only for
        # writing.
        range_ = {} if mode == "rb" else {"Range": "bytes=0-0"}
        with fs.open(
            "s3://bucket/key", mode, ContentType="text/plain", **range_, **self.LOOKUP_KWARGS
        ) as f:
            if mode == "rb":
                assert f.read() == b"aa"
            else:
                f.write(b"bb")

        lookups = {name: request for name, request in requests if name != "put_object"}
        # Only the parameters on which the authorization of a lookup depends.
        assert lookups.pop("head_object") == {
            "Bucket": "bucket",
            "Key": "key",
            **self.LOOKUP_KWARGS,
        }
        if mode != "xb":
            get_object = lookups.pop("get_object")
            assert self.LOOKUP_KWARGS.items() <= get_object.items()
            if mode == "ab":
                # The whole existing object is read.
                assert "Range" not in get_object
        assert lookups == {}

    def test_cache_lookup_concurrent_parameters(self):
        # GH-1004: caching a lookup with some parameters does not replace a
        # result cached in the meantime for other parameters. The results
        # describe one object (GH-1525: results that contradict each other
        # are not both kept), and are told apart by their content types.
        fs = self._make_fs()
        content_types = iter(["text/stale", "text/other", "text/fresh"])
        fs.core.call.side_effect = lambda method, **request: {
            "ContentLength": 2,
            "ETag": '"e"',
            "ContentType": next(content_types),
        }
        path = "s3://bucket/key"
        lookup_kwargs = self.LOOKUP_KWARGS
        other_key = {**lookup_kwargs, "SSECustomerKey": "j" * 32}
        fs.info(path, **lookup_kwargs)

        class InterleavedDirCache(DirCache):
            first = None
            interleaved = False

            def get(self, key, default=None):
                value = super().get(key, default)
                if self.first is None:
                    # The read of the cached lookups by the lookup.
                    self.first = key
                elif key == self.first and not self.interleaved:
                    # Another thread refreshes the lookup between the read
                    # and the write of the cached lookups.
                    self.interleaved = True
                    fs.info(path, refresh=True, **lookup_kwargs)
                return value

        cache = InterleavedDirCache()
        cache.update(fs.dircache)
        fs.dircache = cache
        assert fs.info(path, **other_key).content_type == "text/other"

        fs.core.call.reset_mock()
        assert fs.info(path, **lookup_kwargs).content_type == "text/fresh"
        assert fs.info(path, **other_key).content_type == "text/other"
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        "interruption",
        [
            "invalidate_path",
            "invalidate_all",
            "replace_dircache",
            "evict_then_invalidate",
            "evict_then_delete_bucket",
        ],
    )
    def test_cache_lookup_invalidated_during_lookup(self, interruption):
        # GH-1459: a lookup with other parameters that stores the cached
        # lookups after an invalidation does not make the results cached
        # before the invalidation usable again. The results describe one
        # object, told apart by their content types (see
        # test_cache_lookup_concurrent_parameters).
        fs = self._make_fs()
        fs.allow_bucket_deletion = True
        content_types = iter(["text/old", "text/other", "text/new"])
        fs.core.call.side_effect = lambda method, **request: (
            {}
            if method is fs.core.client.delete_bucket
            else {"ContentLength": 2, "ETag": '"e"', "ContentType": next(content_types)}
        )
        path = "s3://bucket/key"
        other_key = {**self.LOOKUP_KWARGS, "SSECustomerKey": "j" * 32}

        class InterruptedDirCache(DirCache):
            armed = False
            first = None

            def get(self, key, default=None):
                value = super().get(key, default)
                if self.armed and interruption == "replace_dircache":
                    if self.first is None:
                        # The read of the cached lookups by the lookup.
                        self.first = key
                    elif key == self.first:
                        # The dircache is replaced between the read and the
                        # write of the cached lookups.
                        self.armed = False
                        fs.dircache = DirCache()
                return value

            def __setitem__(self, key, value):
                if self.armed and interruption != "replace_dircache":
                    # A write invalidates the object just before the lookup
                    # with other parameters stores the cached lookups again,
                    # its only assignment to the DirCache.
                    self.armed = False
                    if interruption == "invalidate_path":
                        fs.invalidate_cache(path)
                    elif interruption == "invalidate_all":
                        fs.invalidate_cache()
                    elif interruption == "evict_then_invalidate":
                        # The DirCache drops the entry, as on expiry or
                        # eviction, before the invalidation.
                        del self[key]
                        fs.invalidate_cache(path)
                    elif interruption == "evict_then_delete_bucket":
                        # GH-1460: the same, before the bucket is deleted.
                        del self[key]
                        fs.rmdir("s3://bucket")
                super().__setitem__(key, value)

        cache = InterruptedDirCache()
        fs.dircache = cache
        fs.info(path, **self.LOOKUP_KWARGS)
        fs.core.call.reset_mock()
        assert fs.info(path, **self.LOOKUP_KWARGS).content_type == "text/old"
        fs.core.call.assert_not_called()

        cache.armed = True
        fs.info(path, **other_key)
        assert not cache.armed

        fs.core.call.reset_mock()
        assert fs.info(path, **self.LOOKUP_KWARGS).content_type == "text/new"
        fs.core.call.assert_called_once()

    def test_cache_lookup_expiry(self, monkeypatch):
        # GH-1004: the cached lookups with parameters expire after the
        # listings_expiry_time of the dircache, each on its own.
        fs = self._make_fs()
        fs.dircache = DirCache(listings_expiry_time=60)
        now = [0.0]
        monkeypatch.setattr("fsspec.dircache.time.time", lambda: now[0])
        fs.core.call.return_value = {"ContentLength": 2, "ETag": '"e"'}
        path = "s3://bucket/key"
        other_key = {**self.LOOKUP_KWARGS, "SSECustomerKey": "j" * 32}

        fs.info(path, **self.LOOKUP_KWARGS)
        now[0] = 59.0
        fs.info(path, refresh=True, **self.LOOKUP_KWARGS)
        now[0] = 61.0
        fs.info(path, **self.LOOKUP_KWARGS)
        assert fs.core.call.call_count == 2

        # Each result expires on its own, also while the results of other
        # parameters keep renewing the entry of the path.
        fs.info(path, **other_key)
        now[0] = 120.0
        fs.info(path, **other_key)
        assert fs.core.call.call_count == 3
        fs.info(path, **self.LOOKUP_KWARGS)
        assert fs.core.call.call_count == 4

    def test_info_lookup_parameters_cache(self):
        # GH-1004: a cached result serves only lookups with the same lookup
        # parameters, on which the authorization of the requests depends.
        fs = self._make_fs()
        fs.core.call.return_value = {"ContentLength": 2, "ETag": '"e"', "ContentType": "text/plain"}
        # A listing of the same object, which has no content type (GH-1525:
        # a lookup that contradicts a listing removes it).
        fs._listing_cache.put_listing("bucket", "/", [self._looked_up_file("key")])
        path = "s3://bucket/key"
        other_key = {**self.LOOKUP_KWARGS, "SSECustomerKey": "j" * 32}

        for _ in range(2):
            assert fs.info(path).content_type is None
            assert fs.info(path, **self.LOOKUP_KWARGS).content_type == "text/plain"
            assert fs.info(path, IfMatch='"x"', **other_key).content_type == "text/plain"
            assert fs.exists(path, **self.LOOKUP_KWARGS)
        # The listing serves only the lookups without the parameters, and the
        # other parameters are not sent.
        assert [c.kwargs for c in fs.core.call.call_args_list] == [
            {"Bucket": "bucket", "Key": "key", **self.LOOKUP_KWARGS},
            {"Bucket": "bucket", "Key": "key", **other_key},
        ]
        # The cache does not keep the customer-provided keys.
        assert "k" * 32 not in repr(dict(fs.dircache))
        assert "j" * 32 not in repr(dict(fs.dircache))

        fs.invalidate_cache(path)
        fs.info(path, **self.LOOKUP_KWARGS)
        assert fs.core.call.call_count == 3

    def test_info_lookup_parameters_missing_object(self):
        # GH-1004: a missing object evicts the cached results of the lookups
        # with parameters, and the request that checks for a key prefix
        # receives those that ListObjectsV2 accepts.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {"ContentLength": 2, "ETag": '"e"'},
            *([FileNotFoundError("key"), {"KeyCount": 0}] * 2),
        ]
        path = "s3://bucket/key"

        fs.info(path, **self.LOOKUP_KWARGS)
        with pytest.raises(FileNotFoundError):
            fs.info(path, refresh=True, **self.LOOKUP_KWARGS)

        assert fs.core.call.call_args.kwargs == {
            "Bucket": "bucket",
            "Prefix": "key/",
            "Delimiter": "/",
            "MaxKeys": 1,
            "ExpectedBucketOwner": "111122223333",
            "RequestPayer": "requester",
        }
        # The next lookup sends its requests again.
        with pytest.raises(FileNotFoundError):
            fs.info(path, **self.LOOKUP_KWARGS)
        assert fs.core.call.call_count == 5

    def test_exists_bucket_lookup_parameters(self):
        # GH-1004: a bucket lookup with parameters uses neither the cached
        # bucket listing nor the result of a lookup without them.
        fs = self._make_fs()
        fs.core.call.return_value = {}
        fs._listing_cache.put_buckets([S3Object.directory("bucket")])

        for _ in range(2):
            assert fs.exists("s3://bucket")
            assert fs.exists("s3://bucket", **self.LOOKUP_KWARGS)
            assert fs.info("s3://bucket", **self.LOOKUP_KWARGS).type == (
                S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
            )
        fs.core.call.assert_called_once_with(
            fs.core.client.head_bucket, Bucket="bucket", ExpectedBucketOwner="111122223333"
        )

    def test_pipe_file_create_lookup_parameters(self):
        # GH-1004: the existence check of pipe_file(mode="create") sends the
        # lookup parameters of the write, as open() does in "xb" mode.
        fs = self._make_fs()
        requests = self._record_requests(fs, exists=False)

        fs.pipe_file("s3://bucket/key", b"a", mode="create", **self.LOOKUP_KWARGS)

        assert requests[0] == (
            "head_object",
            {"Bucket": "bucket", "Key": "key", **self.LOOKUP_KWARGS},
        )
        assert requests[-1][0] == "put_object"
        assert requests[-1][1]["IfNoneMatch"] == "*"

    def test_cat_file_range_lookup_parameters(self):
        # GH-1004: the lookup that resolves negative offsets sends the lookup
        # parameters of the read.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        assert fs.cat_file("s3://bucket/key", start=-2, end=-1, **self.LOOKUP_KWARGS) == b"aa"

        assert [(name, self.LOOKUP_KWARGS.items() <= r.items()) for name, r in requests] == [
            ("head_object", True),
            ("get_object", True),
        ]

    @pytest.mark.parametrize(
        "block_size",
        [S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE, S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE],
    )
    def test_open_block_size_limits_for_writing(self, block_size):
        fs = self._make_fs()
        fs.default_cache_type = "bytes"

        with fs.open("s3://bucket/key", "wb", block_size=block_size) as f:
            assert f.blocksize == block_size

    @pytest.mark.parametrize(
        ("path", "kwargs", "lookup", "expected"),
        [
            ("s3://bucket/key", {"version_id": "v1"}, ("key", "v1"), "v1"),
            # The version in the path takes precedence, as in info().
            ("s3://bucket/key?versionId=v2", {"version_id": "v1"}, ("key", "v2"), "v2"),
            # GH-1425: also the VersionId parameter selects the version that
            # sizes a negative offset. The current object was looked up.
            ("s3://bucket/key", {"VersionId": "v1"}, ("key", "v1"), "v1"),
            # GH-1425: an empty VersionId is sent as given instead of reading
            # the current object.
            ("s3://bucket/key", {"VersionId": ""}, ("key", None), ""),
        ],
    )
    def test_cat_file_version_id(self, path, kwargs, lookup, expected):
        fs = self._make_fs()
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {"ContentLength": 10, "ETag": '"e"'},
                "get_object": lambda request: {"Body": io.BytesIO(b"data")},
            },
        )
        fs.cat_file(path, **kwargs)
        # A negative offset is resolved against the size of the same version.
        fs.cat_file(path, start=-8, end=-6, **kwargs)
        assert [(name, r["Key"], r.get("VersionId"), r.get("Range")) for name, r in requests] == [
            ("get_object", "key", expected, None),
            ("head_object", *lookup, None),
            ("get_object", "key", expected, "bytes=2-3"),
        ]

    def test_cat_file_range_version_ending_in_slash(self):
        # GH-1425: a version of the path that ends in a slash sizes a
        # negative offset, as it is read. The name of the path, which drops
        # the slash, sized the range by another version.
        fs = self._make_fs()
        requests = self._record_requests(
            fs,
            responses={
                "head_object": lambda request: {
                    "ContentLength": 4 if request.get("VersionId") == "v1/" else 2,
                    "ETag": '"e"',
                }
            },
        )

        assert fs.cat_file("s3://bucket/key?versionId=v1/", start=-2, end=-1) == b"aa"
        assert [(name, r.get("VersionId"), r.get("Range")) for name, r in requests] == [
            ("head_object", "v1/", None),
            ("get_object", "v1/", "bytes=2-2"),
        ]

    @pytest.mark.parametrize(
        ("path", "key"), [("s3://bucket//", "/"), ("s3://bucket/dir/", "dir/")]
    )
    def test_cat_file_range_version_argument_ending_in_slash(self, path, key):
        # GH-1491: a version given by version_id sizes a negative offset of
        # the key as written, as a version in the path does. The name, which
        # drops the slash, named the bucket for "bucket//", whose version
        # raised ValueError.
        fs = self._make_fs()
        requests = self._record_requests(fs)

        fs.cat_file(path, start=-2, end=-1, version_id="v1")
        assert [
            (name, r["Bucket"], r["Key"], r.get("VersionId"), r.get("Range"))
            for name, r in requests
        ] == [
            ("head_object", "bucket", key, "v1", None),
            ("get_object", "bucket", key, "v1", "bytes=0-0"),
        ]

    def _make_object_fs(self, data):
        # A filesystem holding one object at s3://bucket/key whose client
        # answers GetObject like S3: the last bytes for a suffix range,
        # InvalidRange when the range starts at or past the end of the
        # object, and a failure on a range that S3 would answer with the
        # whole object (last byte before the first).
        # info() reports the given size, and the requested ranges are
        # recorded.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        # The real request function, on the client mock.
        del fs._core.call
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = len(data)
        ranges = []

        def get_object(**request):
            range_ = request.get("Range")
            ranges.append(range_)
            if range_ is None:
                return {"Body": io.BytesIO(data)}
            if suffix := re.fullmatch(r"bytes=-(\d+)", range_):
                return {"Body": io.BytesIO(data[-int(suffix[1]) :])}
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", range_)
            assert match, range_
            first = int(match[1])
            last = int(match[2]) if match[2] else len(data) - 1
            assert not match[2] or first <= last, range_
            if first >= len(data):
                raise botocore.exceptions.ClientError(
                    {
                        "Error": {"Code": "InvalidRange", "Message": "Not satisfiable"},
                        "ResponseMetadata": {"HTTPStatusCode": 416},
                    },
                    "GetObject",
                )
            return {"Body": io.BytesIO(data[first : last + 1])}

        fs.core.client.get_object.side_effect = get_object
        # Named as botocore names it, so that the core adds the parameters
        # that GetObject accepts.
        fs.core.client.get_object.__name__ = "get_object"
        return fs, ranges

    @pytest.mark.parametrize(
        ("start", "end"),
        [
            (None, 5),
            (5, None),
            (1, -1),
            (-5, None),
            (-10, None),
            (-100, None),
            (5, 100),
            (-100, 5),
            # Empty ranges.
            (0, 0),
            (5, 5),
            (7, 3),
            (10, None),
            (12, None),
            (12, 20),
            (None, -20),
            (-3, -5),
        ],
    )
    def test_cat_file_range(self, start, end):
        data = b"0123456789"
        fs, ranges = self._make_object_fs(data)

        # The range selects bytes like a slice.
        assert fs.cat_file("s3://bucket/key", start=start, end=end) == data[start:end]
        suffix = (start or 0) < 0 and end is None
        negative = (start or 0) < 0 or (end or 0) < 0
        empty = end is not None and 0 <= end <= (start or 0)
        # Only a negative offset with an end, a negative end, or an empty
        # range looks up the object.
        assert fs._info_entry.called == ((negative and not suffix) or empty)
        if suffix:
            assert ranges == [f"bytes={start}"]
        if empty:
            assert ranges == []

    def test_cat_file_range_stale_size(self):
        fs, ranges = self._make_object_fs(b"0123456789abcdefghij")
        # A cached entry from before the object grew.
        fs._info_entry.return_value.size = 10

        assert fs.cat_file("s3://bucket/key", start=10, end=20) == b"abcdefghij"
        assert fs.cat_file("s3://bucket/key", start=15) == b"fghij"
        assert fs.cat_file("s3://bucket/key", start=-5) == b"fghij"
        assert ranges == ["bytes=10-19", "bytes=15-", "bytes=-5"]

    def test_cat_file_suffix_range_key_ending_in_slash(self):
        fs, _ = self._make_object_fs(b"abc")
        # info() reports a key ending in "/" as a directory.
        fs._info_entry.return_value = S3Object.directory("bucket", "dir")

        assert fs.cat_file("s3://bucket/dir/", start=-2) == b"bc"
        fs.core.client.get_object.assert_called_once_with(
            Bucket="bucket", Key="dir/", Range="bytes=-2"
        )
        fs._info_entry.assert_not_called()

    def test_cat_file_range_errors(self):
        fs = self._make_fs()
        # The real request function, on the client mock.
        del fs._core.call
        fs.core.client.get_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "No such key"}}, "GetObject"
        )

        # Errors other than InvalidRange are raised.
        with pytest.raises(FileNotFoundError):
            fs.cat_file("s3://bucket/dir", start=0, end=5)
        fs.core.client.get_object.side_effect = botocore.exceptions.ClientError(
            {
                "Error": {"Code": "InvalidRange", "Message": "Not satisfiable"},
                "ResponseMetadata": {"HTTPStatusCode": 416},
            },
            "GetObject",
        )
        # InvalidRange without a range is not taken as an empty read.
        with pytest.raises(OSError, match="Not satisfiable"):
            fs.cat_file("s3://bucket/key")

    @pytest.mark.parametrize(("start", "end"), [(0, 0), (5, 3), (None, 0)])
    def test_cat_file_empty_range_missing(self, start, end):
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(side_effect=FileNotFoundError("bucket/missing"))

        # An empty range of a missing object is not read as empty.
        with pytest.raises(FileNotFoundError):
            fs.cat_file("s3://bucket/missing", start=start, end=end)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(("start", "end"), [(-5, 3), (0, -1), (5, 5)])
    def test_cat_file_range_directory(self, start, end):
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=S3Object.directory("bucket", "dir"))

        # A prefix is not read as an empty object.
        with pytest.raises(FileNotFoundError):
            fs.cat_file("s3://bucket/dir", start=start, end=end)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(("start", "end"), [(None, None), (-1, None), (0, 5)])
    def test_cat_file_bucket(self, start, end):
        fs = self._make_fs()

        with pytest.raises(FileNotFoundError):
            fs.cat_file("s3://bucket/", start=start, end=end)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "key"), [("s3://bucket//", "/"), ("s3://bucket/dir/", "dir/")]
    )
    @pytest.mark.parametrize(
        ("start", "end", "expected", "ranges"),
        [(-2, -1, b"a", ["bytes=0-0"]), (0, -1, b"a", ["bytes=0-0"]), (1, 1, b"", [])],
    )
    def test_cat_file_range_key_ending_in_slash(self, path, key, start, end, expected, ranges):
        # GH-1511: a range that needs the size of the object is sized by the
        # key as written, such as the folder marker "dir/", as it is read. It
        # was sized by the name without the slash, so that the range of a
        # marker raised FileNotFoundError and that of "bucket//" looked up
        # the bucket.
        fs = self._make_fs()
        # An object of 2 bytes, whose first byte the range reads.
        requests = self._record_requests(
            fs, responses={"get_object": lambda request: {"Body": io.BytesIO(b"a")}}
        )

        assert fs.cat_file(path, start=start, end=end) == expected
        assert [(name, r["Key"], r.get("Range")) for name, r in requests] == [
            ("head_object", key, None),
            *[("get_object", key, r) for r in ranges],
        ]

    @pytest.mark.parametrize("key", ["dir", None])
    def test_get_file_directory(self, tmp_path, key):
        # GH-974: recursive get() passes directories, including the bucket,
        # which become local directories as with fsspec's get_file().
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._info_entry = mock.MagicMock(return_value=S3Object.directory("bucket", key))
        rpath = f"s3://bucket/{key}" if key else "s3://bucket"
        lpath = tmp_path / "out" / "dir"

        fs.get_file(rpath, str(lpath))
        assert lpath.is_dir()
        # Existing directories are kept.
        fs.get_file(rpath, str(lpath))
        assert lpath.is_dir()
        fs.core.call.assert_not_called()

    def test_get_file_missing(self, tmp_path):
        # A missing object leaves no local file or parent directory.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        fs._info_entry = mock.MagicMock(side_effect=FileNotFoundError("bucket/key"))

        with pytest.raises(FileNotFoundError):
            fs.get_file("s3://bucket/key", str(tmp_path / "new" / "key"))
        assert list(tmp_path.iterdir()) == []

    def test_get_file_creates_parent_directories(self, tmp_path):
        # GH-974: the parent directories used to raise FileNotFoundError.
        fs, _ = self._make_object_fs(b"data")
        lpath = tmp_path / "new" / "dir" / "key"
        callback = Callback()

        fs.get_file("s3://bucket/key", str(lpath), callback=callback)
        assert lpath.read_bytes() == b"data"
        assert callback.size == callback.value == 4

    def test_get_file_parent_through_symlink(self, tmp_path):
        # The parent is created as open() resolves it: "link/.." is the
        # parent of the symlink's target, not tmp_path / "a".
        fs, _ = self._make_object_fs(b"data")
        (tmp_path / "b" / "sub").mkdir(parents=True)
        (tmp_path / "a").mkdir()
        (tmp_path / "a" / "link").symlink_to(tmp_path / "b" / "sub")
        (tmp_path / "a" / "out").touch()

        fs.get_file("s3://bucket/key", str(tmp_path / "a" / "link" / ".." / "out" / "key"))
        assert (tmp_path / "b" / "out" / "key").read_bytes() == b"data"

    @pytest.mark.parametrize(
        ("rpath", "kwargs"),
        [
            ("s3://bucket/key", {"version_id": "v1"}),
            ("s3://bucket/key?versionId=v1", {}),
        ],
    )
    def test_get_file_version_id(self, tmp_path, rpath, kwargs):
        # A requested version is looked up only by open(), not as a possible
        # directory: isdir() would look up the latest version, or the prefix
        # of the same name when the version does not exist.
        fs, _ = self._make_object_fs(b"data")
        lpath = tmp_path / "key"

        fs.get_file(rpath, str(lpath), **kwargs)
        assert lpath.read_bytes() == b"data"
        assert fs._info_entry.call_count == 1

    @pytest.mark.parametrize(
        ("rpath", "kwargs", "fs_params"),
        [
            # The suffix is kept when the source is opened.
            ("s3://bucket/key?versionId=v1", {}, {}),
            ("s3://bucket/key", {"version_id": "v1"}, {}),
            ("s3://bucket/key", {"VersionId": "v1"}, {}),
            ("s3://bucket/key", {"s3_additional_kwargs": {"VersionId": "v1"}}, {}),
            ("s3://bucket/key", {}, {"VersionId": "v1"}),
        ],
    )
    def test_get_file_version_of_a_prefix(self, tmp_path, rpath, kwargs, fs_params):
        # GH-1437: a requested version is downloaded, also one that a
        # VersionId parameter of the file names, as open() reads it, when the
        # latest name is a prefix. get_file() created a local directory.
        fs = self._make_version_of_a_prefix_fs(fs_params)
        lpath = tmp_path / "key"

        fs.get_file(rpath, str(lpath), **kwargs)
        assert lpath.read_bytes() == b"data"

    @pytest.mark.parametrize(
        ("kwargs", "fs_params"),
        [
            ({"version_id": "v1"}, {}),
            ({"VersionId": "v1"}, {}),
            ({"s3_additional_kwargs": {"VersionId": "v1"}}, {}),
            ({}, {"VersionId": "v1"}),
        ],
    )
    def test_get_version_of_a_prefix(self, tmp_path, kwargs, fs_params):
        # GH-1467: get() of a source whose version an argument requests
        # downloads it, as get_file() does, when the latest name is a prefix.
        # It left the source out as a directory, and downloaded nothing.
        fs = self._make_version_of_a_prefix_fs(fs_params)
        lpath = tmp_path / "key"

        fs.get("s3://bucket/key", str(lpath), **kwargs)
        assert lpath.read_bytes() == b"data"

    def _make_version_of_a_prefix_fs(self, fs_params):
        # A filesystem whose s3://bucket/key is the 4-byte object b"data" at
        # the version v1, which GetObject must request, and a directory at
        # the latest name and at any other version.
        fs, _ = self._make_object_fs(b"data")
        fs.s3_additional_kwargs = fs_params
        version = self._file_object("key")
        version.size = 4

        def info_entry(path, version_id=None, **_kwargs):
            if (version_id or S3Path.of(path).version_id) == "v1":
                return version
            return S3Object.directory("bucket", "key")

        fs._info_entry.side_effect = info_entry
        get_object = fs.core.client.get_object.side_effect

        def get_version(**request):
            assert request.get("VersionId") == "v1", request
            return get_object(**request)

        fs.core.client.get_object.side_effect = get_version
        return fs

    def test_get_file_file_like(self, tmp_path):
        # GH-974: a file-like lpath used to raise TypeError, and outfile was
        # ignored in favor of the local file lpath.
        fs, _ = self._make_object_fs(b"data")
        lpath = io.BytesIO()
        fs.get_file("s3://bucket/key", lpath)
        assert lpath.getvalue() == b"data"
        assert not lpath.closed

        outfile = io.BytesIO()
        fs.get_file("s3://bucket/key", str(tmp_path / "key"), outfile=outfile)
        assert outfile.getvalue() == b"data"
        assert not outfile.closed
        assert not (tmp_path / "key").exists()

        # As with fsspec, lpath may be omitted when outfile is given.
        outfile = io.BytesIO()
        fs.get_file("s3://bucket/key", outfile=outfile)
        assert outfile.getvalue() == b"data"

    @pytest.mark.parametrize(
        ("max_workers", "pool", "waves"),
        [
            # Waves of max_workers ranges of the block size, each written
            # before the next is read.
            (2, 4, [["0-3", "4-7"], ["8-9"]]),
            # One range at a time with one worker, not the whole object.
            (1, 4, [["0-3"], ["4-7"], ["8-9"]]),
            # No more ranges at once than the request pool runs.
            (8, 2, [["0-3", "4-7"], ["8-9"]]),
            (8, 4, [["0-3", "4-7", "8-9"]]),
        ],
    )
    def test_get_file_reads_waves_of_ranges(self, max_workers, pool, waves):
        # GH-1323: get_file() read one block at a time after the first, so a
        # download ran one range request at a time whatever max_workers was.
        fs, _ = self._make_object_fs(b"0123456789")
        fs._request_pool = S3ThreadPool(pool)
        events = []
        get_object = fs.core.client.get_object.side_effect

        def record(**request):
            events.append(("read", request["Range"].removeprefix("bytes=")))
            return get_object(**request)

        fs.core.client.get_object.side_effect = record

        class Outfile(io.BytesIO):
            def write(self, data):
                events.append(("write", None))
                return super().write(data)

        outfile = Outfile()
        callback = Callback()
        fs.get_file(
            "s3://bucket/key",
            outfile=outfile,
            callback=callback,
            block_size=4,
            max_workers=max_workers,
        )
        assert outfile.getvalue() == b"0123456789"
        observed = []
        for kind, group in itertools.groupby(events, key=lambda event: event[0]):
            ranges = [range_ for _, range_ in group]
            observed.append(sorted(ranges) if kind == "read" else len(ranges))
        assert observed == [part for wave in waves for part in (wave, len(wave))]
        assert callback.size == callback.value == 10

    @pytest.mark.parametrize("data", [b"", b"012", b"01234567", b"0123456789"])
    def test_get_file_contents(self, tmp_path, data):
        # GH-1323: an empty object, less than a block, an exact multiple of
        # the block size, and a remainder, with the progress of each body.
        fs, ranges = self._make_object_fs(data)
        lpath = tmp_path / "key"
        updates = []

        class Recording(Callback):
            def relative_update(self, inc=1):
                updates.append(inc)
                super().relative_update(inc)

        fs.get_file(
            "s3://bucket/key", str(lpath), callback=Recording(), block_size=4, max_workers=2
        )
        assert lpath.read_bytes() == data
        assert updates == [min(4, len(data) - start) for start in range(0, len(data), 4)]
        assert len(ranges) == len(updates)

    def test_get_file_constructs_no_data_cache(self):
        # GH-1323: the download reads each range once; a data cache, which
        # open() constructed, such as "all", read the whole object first.
        fs, ranges = self._make_object_fs(b"0123456789")
        outfile = io.BytesIO()
        fs.get_file(
            "s3://bucket/key",
            outfile=outfile,
            block_size=4,
            max_workers=4,
            cache_type="all",
            cache_options={"unused": True},
        )
        assert outfile.getvalue() == b"0123456789"
        assert sorted(ranges) == ["bytes=0-3", "bytes=4-7", "bytes=8-9"]

    @pytest.mark.parametrize("compressed", [False, True])
    @pytest.mark.parametrize("block_size", [0, -1])
    def test_get_file_non_positive_block_size(self, block_size, compressed):
        # GH-1323: a block size that is not positive reads the object in one
        # range, as read() reads the rest, and with compression takes a
        # positive default; the waves read nothing, and the block cache of
        # the decompressing path failed.
        data = b"0123456789"
        fs, ranges = self._make_object_fs(gzip.compress(data) if compressed else data)
        # Accepted by the constructor; DEFAULT_BLOCK_SIZE then applies.
        fs.default_block_size = -1
        outfile = io.BytesIO()
        fs.get_file(
            "s3://bucket/key",
            outfile=outfile,
            block_size=block_size,
            max_workers=1,
            compression="gzip" if compressed else None,
        )
        assert outfile.getvalue() == data
        if not compressed:
            assert ranges == ["bytes=0-9"]

    @forking
    @pytest.mark.parametrize("block_size", [0, -1, -2])
    def test_open_read_non_positive_block_size(self, block_size):
        # GH-1517: with more than one worker, a block size that is not
        # positive hung the read; a negative one also made the default
        # cache read short or divide by zero. Each read is one request,
        # and the cache reads ahead nothing.
        fs, ranges = self._make_object_fs(b"0123456789")

        def read():
            with fs.open("s3://bucket/key", "rb", block_size=block_size, max_workers=3) as f:
                assert f.read(3) == b"012"
                assert f.read() == b"3456789"
            assert ranges == ["bytes=0-2", "bytes=3-9"]
            return True

        # An endless split of the range also takes memory until it is
        # killed, which a thread cannot be.
        assert run_in_forked_child(read, timeout=5) == 0

    def test_open_read_default_block_size(self):
        # fsspec's "default" block size of a read is the default of the file.
        fs, ranges = self._make_object_fs(b"0123456789")
        fs.default_block_size = 4
        with fs.open("s3://bucket/key", "rb", block_size="default", max_workers=3) as f:
            assert f.blocksize == S3File.DEFAULT_BLOCK_SIZE
            assert f.read() == b"0123456789"
        assert ranges == ["bytes=0-9"]

    @pytest.mark.parametrize("compressed", [False, True])
    @pytest.mark.parametrize("returns", ["short", "none", "zero"])
    def test_get_file_short_writes(self, returns, compressed):
        # GH-1517: the rest of a body is written again after a write that
        # takes part of it, and the callback counts what each write takes;
        # the rest was dropped, and the callback counted all of it. A write
        # that returns None takes all of it, and one that takes nothing
        # fails the download.
        data = b"0123456789"
        fs, _ = self._make_object_fs(gzip.compress(data) if compressed else data)
        written = bytearray()
        taken = []

        class Sink:
            def write(self, b):
                if returns == "zero":
                    return 0
                count = len(b) if returns == "none" else min(3, len(b))
                written.extend(bytes(b)[:count])
                taken.append(count)
                return None if returns == "none" else count

        updates = []

        class Recording(Callback):
            def relative_update(self, inc=1):
                updates.append(inc)
                super().relative_update(inc)

        kwargs = {"compression": "gzip"} if compressed else {}
        call = functools.partial(
            fs.get_file,
            "s3://bucket/key",
            outfile=Sink(),
            callback=Recording(),
            block_size=4,
            max_workers=2,
            **kwargs,
        )
        if returns == "zero":
            with pytest.raises(OSError, match="wrote no bytes"):
                call()
            assert updates == []
        else:
            call()
            assert bytes(written) == data
            assert updates == taken
            assert max(updates) == (4 if returns == "none" else 3)

    def test_get_file_stopped_after_short_write(self):
        # GH-1517: once the stop scope is stopped, the rest of a body that a
        # write took part of is not written.
        fs, _ = self._make_object_fs(b"0123")
        stop = threading.Event()
        written = bytearray()

        class Sink:
            def write(self, b):
                written.extend(bytes(b)[:1])
                stop.set()
                return 1

        with stop_retries_on(stop), pytest.raises(CancelledError):
            fs.get_file("s3://bucket/key", outfile=Sink(), block_size=4, max_workers=1)
        assert bytes(written) == b"0"

    def test_open_readline_negative_block_size(self):
        # GH-1517: fsspec's readline() reads with the block size of the file,
        # which stays negative; the read did not end with 0.
        fs, _ = self._make_object_fs(b"a\nb")
        with fs.open("s3://bucket/key", "rb", block_size=-1, max_workers=3) as f:
            assert f.readline() == b"a\n"
            assert f.readline() == b"b"

    @pytest.mark.parametrize("mode", ["r+b", "rb+", "ab+"])
    def test_open_unsupported_mode_sends_no_request(self, mode):
        # GH-1517: an unsupported mode is rejected before the lookups, which
        # open_async() already did.
        fs = self._make_fs()
        fs.default_cache_type = "bytes"
        with pytest.raises(NotImplementedError, match="File mode not supported"):
            fs.open("s3://bucket/key", mode)
        fs.core.call.assert_not_called()

    def test_get_file_compression_ignores_cache_type(self):
        # GH-1323: the decompressed download reads one block at a time
        # through its own cache; the caller's "all" read the whole object
        # when the file was opened.
        data = bytes(range(256)) * 64
        compressed = gzip.compress(data, compresslevel=0)
        fs, ranges = self._make_object_fs(compressed)
        outfile = io.BytesIO()
        fs.get_file(
            "s3://bucket/key",
            outfile=outfile,
            compression="gzip",
            block_size=1024,
            # One worker, so that a whole-object read is one request.
            max_workers=1,
            cache_type="all",
        )
        assert outfile.getvalue() == data
        assert f"bytes=0-{len(compressed) - 1}" not in ranges

    def test_get_file_failed_range_reads_no_further_wave(self):
        # GH-1323: a failed range stops the download: no further wave is
        # read, and nothing of the failed wave is written.
        fs, _ = self._make_object_fs(b"0123456789")
        get_object = fs.core.client.get_object.side_effect
        ranges = []

        def failing(**request):
            ranges.append(request["Range"])
            if request["Range"] == "bytes=4-7":
                # Once the other range of the wave has been requested, which
                # would otherwise find the batch stopped.
                poll_until(lambda: "bytes=0-3" in ranges, "the first range was not requested")
                raise OSError("failed")
            return get_object(**request)

        fs.core.client.get_object.side_effect = failing
        outfile = io.BytesIO()
        with pytest.raises(OSError, match="failed"):
            fs.get_file("s3://bucket/key", outfile=outfile, block_size=4, max_workers=2)
        assert outfile.getvalue() == b""
        assert sorted(ranges) == ["bytes=0-3", "bytes=4-7"]

    def test_get_file_holds_one_wave(self):
        # GH-1323 (Q2): the bodies of a wave are dropped once written, so
        # that they are not kept while the next wave is read.
        fs, _ = self._make_object_fs(b"0123456789")
        refs: dict[int, weakref.ref] = {}
        held = []

        class Body(bytearray):
            # Unlike bytes, weakly referenceable.
            pass

        get_object = fs.core.get_object

        def read(path, range_, **kwargs):
            if range_[0] >= 8:
                # The second wave: no body of the first is alive, once the
                # threads that returned them have returned themselves.
                poll_until(
                    lambda: all(ref() is None for ref in refs.values()),
                    "a body of the first wave is held",
                    timeout=2,
                )
                held.append(range_)
            body = Body(get_object(path, range_, **kwargs))
            refs[range_[0]] = weakref.ref(body)
            return body

        fs.core.get_object = read
        gc.disable()
        try:
            fs.get_file("s3://bucket/key", outfile=io.BytesIO(), block_size=4, max_workers=2)
        finally:
            gc.enable()
        assert held == [(8, 10)]

    @pytest.mark.parametrize("failure", ["write", "wrapped_write", "callback", "interrupt"])
    def test_get_file_failure_while_writing_keeps_no_bodies(self, failure):
        # GH-1323 (F5): a failure while the bodies of a wave are written,
        # including one that a write wraps in another error, keeps none of
        # them in the traceback.
        fs, _ = self._make_object_fs(b"0123456789")
        refs = []

        class Body(bytearray):
            # Unlike bytes, weakly referenceable.
            pass

        get_object = fs.core.get_object

        def read(path, range_, **kwargs):
            body = Body(get_object(path, range_, **kwargs))
            refs.append(weakref.ref(body))
            return body

        fs.core.get_object = read

        class Outfile(io.BytesIO):
            def write(self, data):
                if failure == "write":
                    raise OSError("failed")
                if failure == "wrapped_write":
                    try:
                        self._write(data)
                    except ValueError as e:
                        raise OSError("failed") from e
                if failure == "interrupt":
                    raise KeyboardInterrupt
                return super().write(data)

            def _write(self, data):
                raise ValueError("inner")

        class Failing(Callback):
            def relative_update(self, inc=1):
                if failure == "callback":
                    raise OSError("failed")

        gc.disable()
        try:
            with pytest.raises((OSError, KeyboardInterrupt)) as info:
                fs.get_file(
                    "s3://bucket/key",
                    outfile=Outfile(),
                    callback=Failing(),
                    block_size=4,
                    max_workers=2,
                )
            assert info.value.__traceback__ is not None
            assert len(refs) == 2
            assert all(ref() is None for ref in refs)
        finally:
            gc.enable()

    def test_get_file_request_parameters(self):
        # GH-1323: every range of a download carries the version, the
        # condition on the ETag looked up when it starts, and the
        # parameters of the call, as the reads of open() do.
        fs, _ = self._make_object_fs(b"0123456789")
        fs._info_entry.return_value = S3Object(
            init={"Key": "key", "ETag": '"e"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        fs._info_entry.return_value.size = 10

        fs.get_file(
            "s3://bucket/key?versionId=v1",
            outfile=io.BytesIO(),
            block_size=4,
            max_workers=2,
            RequestPayer="requester",
        )
        requests = fs.core.client.get_object.call_args_list
        assert len(requests) == 3
        assert {
            (c.kwargs["VersionId"], c.kwargs["IfMatch"], c.kwargs["RequestPayer"]) for c in requests
        } == {("v1", '"e"', "requester")}

    @pytest.mark.parametrize(
        ("rpath", "compression", "compressed"),
        [
            ("s3://bucket/key", "gzip", True),
            # Inferred from the key, without the version.
            ("s3://bucket/key.gz?versionId=v1", "infer", True),
            # Nothing to infer: read in parallel ranges, with the size.
            ("s3://bucket/key", "infer", False),
        ],
    )
    def test_get_file_compression(self, rpath, compression, compressed):
        # GH-1323: with compression, the object is decompressed into the
        # destination; the size of the decompressed data is unknown. It
        # raised AttributeError, since the decompressor has no size.
        data = b"0123456789" * 100
        fs, _ = self._make_object_fs(gzip.compress(data) if compressed else data)
        outfile = io.BytesIO()
        callback = Callback()
        fs.get_file(rpath, outfile=outfile, callback=callback, compression=compression)
        assert outfile.getvalue() == data
        assert callback.size == (None if compressed else len(data))
        assert callback.value == len(data)

    def test_cat_ranges_range(self):
        fs, ranges = self._make_object_fs(b"0123456789")

        assert fs.cat_ranges(["s3://bucket/key"] * 4, [5, 0, -100, 12], [5, 3, 5, 20]) == [
            b"",
            b"012",
            b"01234",
            b"",
        ]
        assert sorted(ranges) == ["bytes=0-2", "bytes=0-4", "bytes=12-19"]

    @pytest.mark.parametrize(
        ("size", "offset", "open_kwargs"),
        [
            # FirstChunkCache fetches an empty range at the end of the object.
            (10, 10, {"cache_type": "first"}),
            # MMapCache fetches an empty last block.
            (32, 16, {"cache_type": "mmap", "block_size": 16}),
            # A read past the end is split into ranges for parallel requests.
            (40, 20, {"cache_type": "none", "block_size": 16, "max_workers": 4}),
        ],
    )
    def test_read_to_end(self, size, offset, open_kwargs):
        data = bytes(range(size))
        fs, _ = self._make_object_fs(data)

        with fs.open("s3://bucket/key", "rb", **open_kwargs) as f:
            assert f.read(offset) == data[:offset]
            assert f.read(size) == data[offset:]
            assert f.read(size) == b""

    @pytest.mark.parametrize(
        "cache_type", ["none", "bytes", "readahead", "blockcache", "background"]
    )
    def test_read_with_cache_type(self, cache_type):
        # The cache types named in the documentation read the object across
        # blocks, also after seeking back.
        data = bytes(range(256)) * 2
        fs, _ = self._make_object_fs(data)

        with fs.open("s3://bucket/key", "rb", cache_type=cache_type, block_size=16) as f:
            assert f.cache.name == cache_type
            assert f.read(10) == data[:10]
            assert f.read(40) == data[10:50]
            f.seek(5)
            assert f.read(20) == data[5:25]
            assert f.read() == data[25:]

    def test_open_default_cache_type(self, monkeypatch):
        # A file opened without cache_type uses the documented default,
        # "bytes", of a filesystem built without default_cache_type. fsspec's
        # configuration, which would supply one, is cleared.
        monkeypatch.setattr(fsspec.config, "conf", {})
        fs = S3FileSystem(client=S3_CLIENT, skip_instance_cache=True)
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 4

        with fs.open("s3://bucket/key", "rb") as f:
            assert f.cache.name == "bytes"

    def test_read_parallel_ranges_in_order(self):
        # The ranges of a parallel read are joined in their order, also when
        # the first range finishes last.
        data = bytes(range(64))
        fs, ranges = self._make_object_fs(data)
        get_object = fs.core.client.get_object.side_effect
        others_done = threading.Semaphore(0)

        def answer_first_range_last(**request):
            if request["Range"].startswith("bytes=0-"):
                for _ in range(3):
                    assert others_done.acquire(timeout=5)
                return get_object(**request)
            try:
                return get_object(**request)
            finally:
                others_done.release()

        fs.core.client.get_object.side_effect = answer_first_range_last
        with fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=4) as f:
            assert f.read() == data
        assert sorted(ranges) == ["bytes=0-15", "bytes=16-31", "bytes=32-47", "bytes=48-63"]

    def test_failed_read_frees_other_ranges(self):
        # GH-1186: a parallel read that fails frees the data of the other
        # ranges, also while its error is held. Their futures stayed in the
        # frame of the read, which the traceback of the error keeps.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 64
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

        fs.core.get_object = get_object
        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=4)
        with pytest.raises(PermissionError, match="Access Denied") as info:
            f.read()
        # Waits for the reads, whose threads may still set the results.
        f.close()
        assert len(read) == 3
        assert [ref() for ref in read] == [None] * 3
        assert info.value.__traceback__ is not None

    def test_failed_read_stops_running_reads(self):
        # GH-1203: a failed parallel read stops the retries of the running
        # reads, whose backoff wait would take at least EVENT_TIMEOUT seconds.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 32
        operation = ThrottledOperation()
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def get_object(path, range_, **kwargs):
            if range_[0] == 0:
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        fs.core.get_object = get_object
        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=2)
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            f.read()
        # Waits for the running read.
        f.close()
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1

    def test_failed_read_waits_for_running_reads(self):
        # GH-1332 (B6): a failed parallel read raises once its running reads
        # have ended, which used to run on after it raised.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 32
        ended = []
        both_started = threading.Barrier(2, timeout=EVENT_TIMEOUT)

        def get_object(path, range_, **kwargs):
            both_started.wait()
            if range_[0] == 0:
                raise PermissionError("Access Denied")
            time.sleep(0.2)
            ended.append(range_)
            return bytes(range_[1] - range_[0])

        fs.core.get_object = get_object
        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=2)
        with pytest.raises(PermissionError, match="Access Denied"):
            f.read()
        assert ended == [(16, 32)]
        f.close()

    def test_read_interrupted_submission_stops_running_reads(self):
        # GH-1203: an interrupt while the reads are being submitted stops the
        # running ones, whose backoff wait would take at least EVENT_TIMEOUT
        # seconds.
        # The read that is queued when the interrupt comes is not sent.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 48
        operation = ThrottledOperation()
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
        read = []
        # The two running reads and the third submission.
        reads_running = threading.Barrier(3, timeout=EVENT_TIMEOUT)

        def get_object(path, range_, **kwargs):
            read.append(range_[0])
            reads_running.wait()
            return throttled()

        fs.core.get_object = get_object
        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=2)
        executor = f._executor
        submit = executor.submit

        submitted = []

        def interrupted_submit(fn, *args, **kwargs):
            submitted.append(fn)
            if len(submitted) == 3:
                # The third read waits for the two threads of the running reads.
                reads_running.wait()
            future = submit(fn, *args, **kwargs)
            if len(submitted) == 3:
                # As an interrupt after the call is queued.
                raise KeyboardInterrupt
            return future

        executor.submit = interrupted_submit  # type: ignore[method-assign]
        started = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            f.read()
        # Waits for the running reads.
        f.close()
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert sorted(read) == [0, 16]
        assert operation.calls == 2

    def test_read_interrupted_at_each_opcode_frees_ranges(self):
        # GH-1332 (F5): an interrupt at any point of a parallel read, including
        # after its wait returns, cancels the reads that have not started and
        # frees the data of the others while the caller holds the interrupt.
        # The data used to stay in the frame that the traceback keeps after
        # the wait.
        def case(interrupt):
            fs = self._make_fs()
            fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
            fs._info_entry.return_value.size = 64
            read = []

            def get_object(path, range_, **kwargs):
                # Unlike bytes, an array can be weakly referenced.
                data = array.array("B", bytes(range_[1] - range_[0]))
                read.append(weakref.ref(data))
                return data

            fs.core.get_object = get_object
            f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=4)
            try:
                result = interrupt(f._fetch_range, 0, 64)
                f.close()
                if not interrupt.fired:
                    assert result == bytes(64)
                    return
                assert interrupt.error.__traceback__ is not None
                # The threads leave the frames of the reads right after the
                # close has waited for them.
                poll_until(
                    lambda: all(ref() is None for ref in read), "the data of a read was kept"
                )
            finally:
                f.close()
                fs._request_pool.shutdown()

        assert interrupt_each_opcode(S3File._fetch_range, case) > 0

    def test_read_interrupted_twice_frees_ranges(self):
        # GH-1332 (F5): a second interrupt at any point of the cleanup after
        # an interrupt of the wait, whose error then keeps the first as its
        # context, also frees the data of the ranges that were read. The
        # frame of the wait keeps the future that it waits for.
        entered = threading.Event()

        def interrupted_wait_for(future):
            entered.set()
            future.exception(timeout=EVENT_TIMEOUT)
            raise KeyboardInterrupt

        def case(interrupt):
            fs = self._make_fs()
            fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
            fs._info_entry.return_value.size = 64
            read = []

            def get_object(path, range_, **kwargs):
                # Ends once the read waits, so that its wait is interrupted.
                assert entered.wait(EVENT_TIMEOUT)
                # Unlike bytes, an array can be weakly referenced.
                data = array.array("B", bytes(range_[1] - range_[0]))
                read.append(weakref.ref(data))
                return data

            entered.clear()
            fs.core.get_object = get_object
            f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=4)
            try:
                with mock.patch.object(_S3Batch, "_wait_for", staticmethod(interrupted_wait_for)):
                    try:
                        interrupt(f._fetch_range, 0, 64)
                        error = interrupt.error
                    except KeyboardInterrupt as e:
                        error = e
                f.close()
                # Held, as a caller that handles the interrupt does.
                assert error.__traceback__ is not None
                poll_until(
                    lambda: all(ref() is None for ref in read), "the data of a read was kept"
                )
            finally:
                f.close()
                fs._request_pool.shutdown()

        assert interrupt_each_opcode(S3Executor.map, case) > 0

    @pytest.mark.skipif(
        threading.current_thread() is not threading.main_thread(),
        reason="SIGINT interrupts the main thread.",
    )
    def test_read_interrupted_by_signal_frees_ranges(self):
        # GH-1332 (F5): a real interrupt of a parallel read while it waits for
        # its ranges cancels those that have not started, and frees the data
        # of the others once they end, while the caller holds the interrupt.
        # concurrent.futures.wait() leaves its waiter on the futures when it
        # is interrupted, which forms a reference cycle with them, so the
        # data is freed by the cyclic garbage collector, not when they end.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 64
        read = []
        running = threading.Semaphore(0)
        release = threading.Event()

        def get_object(path, range_, **kwargs):
            running.release()
            release.wait(EVENT_TIMEOUT)
            # Unlike bytes, an array can be weakly referenced.
            data = array.array("B", bytes(range_[1] - range_[0]))
            read.append(weakref.ref(data))
            return data

        fs.core.get_object = get_object
        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=2)
        try:
            with (
                sigint_when(lambda: running._value >= 2),
                pytest.raises(KeyboardInterrupt) as info,
            ):
                f.read()
            release.set()
            f.close()
            assert info.value.__traceback__ is not None
            poll_until(
                lambda: all(ref() is None for ref in read),
                "the data of a read was kept",
                collect=True,
            )
            # The two ranges that had not started were cancelled.
            assert len(read) == 2
        finally:
            release.set()
            f.close()
            fs._request_pool.shutdown()

    def test_interrupted_read_frees_ranges(self):
        # GH-1186: an interrupted parallel read cancels the reads that have
        # not started and frees the data of the others, also while the
        # interrupt is held, as a failed read does.
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=self._file_object("key"))
        fs._info_entry.return_value.size = 64
        read = []

        entered = threading.Event()

        def get_object(path, range_, **kwargs):
            # Ends once the read waits, so that its wait is interrupted.
            assert entered.wait(EVENT_TIMEOUT)
            # Unlike bytes, an array can be weakly referenced.
            data = array.array("B", bytes(range_[1] - range_[0]))
            read.append(weakref.ref(data))
            return data

        fs.core.get_object = get_object

        def interrupted_wait_for(future):
            # Interrupted once the reads have finished, while its frame keeps
            # the future that it waits for.
            entered.set()
            future.exception(timeout=EVENT_TIMEOUT)
            raise KeyboardInterrupt

        f = fs.open("s3://bucket/key", "rb", cache_type="none", block_size=16, max_workers=4)
        with (
            mock.patch.object(_S3Batch, "_wait_for", staticmethod(interrupted_wait_for)),
            pytest.raises(KeyboardInterrupt) as info,
        ):
            f.read()
        f.close()
        assert len(read) == 4
        assert [ref() for ref in read] == [None] * 4
        assert info.value.__traceback__ is not None

    @pytest.mark.parametrize("cache_type", ["bytes", "all", "first"])
    def test_open_directory(self, cache_type):
        fs = self._make_fs()
        fs._info_entry = mock.MagicMock(return_value=S3Object.directory("bucket", "dir"))

        # A prefix is not read as an empty object.
        with pytest.raises(FileNotFoundError):
            fs.open("s3://bucket/dir", "rb", cache_type=cache_type)
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize("max_workers", [1, 4])
    def test_copy_object_with_multipart_upload_part_sizes(self, max_workers):
        # GH-951: the parts are within the S3 part size limits whatever the
        # number of workers; a single worker used to copy the whole object
        # as one part larger than 5 GiB.
        fs = self._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part_copy = mock.MagicMock(
            side_effect=lambda **kw: SimpleNamespace(etag='"e"', part_number=kw["part_number"])
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        # The HeadObject of the source.
        fs.core.call.return_value = {"ContentLength": 5 * 2**30 + 2**20}

        fs._copy_object_with_multipart_upload(
            S3Path("bucket", "src"),
            S3Path("bucket", "dst"),
            max_workers=max_workers,
            # Copy without reading the metadata, tags and annotations of the
            # source (GH-973).
            MetadataDirective="REPLACE",
            TaggingDirective="REPLACE",
            AnnotationDirective="EXCLUDE",
        )

        parts = sorted(
            (c.kwargs["part_number"], c.kwargs["range_"])
            for c in fs.core.upload_part_copy.call_args_list
        )
        assert parts == [
            (1, (0, 5 * 2**29 + 2**19)),
            (2, (5 * 2**29 + 2**19, 5 * 2**30 + 2**20)),
        ]

    @pytest.mark.skipif(
        threading.current_thread() is not threading.main_thread(),
        reason="SIGINT interrupts the main thread.",
    )
    def test_copy_object_with_multipart_upload_interrupted_creation(self):
        # An interrupt during CreateMultipartUpload waits for it, aborts the
        # upload that it created before any part is copied, and is re-raised.
        # The created upload used to be left incomplete.
        fs = self._make_fs()
        started = threading.Event()
        waiting = threading.Event()

        def create_multipart_upload(*args, **kw):
            started.set()
            # Still running when the interrupt arrives, which releases it.
            poll_until(lambda: signals, "the interrupt was not raised", timeout=30)
            return S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"})

        fs.core.create_multipart_upload = mock.MagicMock(side_effect=create_multipart_upload)
        fs.core.upload_part_copy = mock.MagicMock()
        # The HeadObject of the source.
        fs.core.call.return_value = {"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
        fs.core.abort_multipart_upload = mock.MagicMock()
        ready = S3WriteSession.ready

        def wait_for_ready(session):
            # The interrupt is sent once the copy waits for the creation.
            waiter = ready(session)
            waiting.set()
            return waiter

        with (
            mock.patch.object(S3WriteSession, "ready", wait_for_ready),
            # Sent only while the creation is running and the copy waits for
            # it, which the creation cannot stop doing before the interrupt.
            sigint_when(lambda: started.is_set() and waiting.is_set()) as signals,
            pytest.raises(KeyboardInterrupt),
        ):
            fs._copy_object_with_multipart_upload(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )

        fs.core.abort_multipart_upload.assert_called_once()
        (upload,) = fs.core.abort_multipart_upload.call_args.args
        assert (upload.bucket, upload.key, upload.upload_id) == ("bucket", "dst", "uploadid")
        assert fs.core.abort_multipart_upload.call_args.kwargs == {}
        fs.core.upload_part_copy.assert_not_called()

    def test_copy_object_with_multipart_upload_interrupted_cleanup(self, caplog):
        # GH-1120: an interrupt of the cleanup stops it, and the upload ID is
        # logged for a later abort.
        fs = self._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part_copy = mock.MagicMock(side_effect=RuntimeError("copy failed"))
        # The HeadObject of the source.
        fs.core.call.return_value = {"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=KeyboardInterrupt)

        with pytest.raises(KeyboardInterrupt):
            fs._copy_object_with_multipart_upload(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )

        fs.core.abort_multipart_upload.assert_called_once()
        assert any(
            record.levelname == "WARNING" and "uploadid" in record.getMessage()
            for record in caplog.records
        )

    def test_copy_object_with_multipart_upload_interrupted_part_wait(self, caplog):
        # An interrupt while the cleanup waits for the running part copies
        # stops it, without the abort, while the part still runs, and the
        # upload ID is logged for a later abort.
        fs = self._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "dst", "UploadId": "uploadid"}
            )
        )
        part_2_started = threading.Event()
        logged = threading.Event()
        interrupts = []
        logged_while_running = []

        class UploadIdLogged(logging.Handler):
            def emit(self, record):
                if record.levelno == logging.WARNING and "uploadid" in record.getMessage():
                    logged.set()

        def upload_part_copy(**kwargs):
            if kwargs["part_number"] == 1:
                # Fails while the second part copy is running.
                assert part_2_started.wait(EVENT_TIMEOUT)
                raise RuntimeError("copy failed")
            part_2_started.set()
            # Runs until the stopped cleanup logs the upload ID.
            logged_while_running.append(logged.wait(EVENT_TIMEOUT))
            return SimpleNamespace(etag='"e"', part_number=kwargs["part_number"])

        init = S3WriteSession.__init__

        def init_with_interrupt(session, *args, **kwargs):
            init(session, *args, **kwargs)

            class InterruptedCondition(threading.Condition):
                def wait(self, timeout=None):
                    # The first wait of the abort, for the running part copy.
                    if session.state is S3WriteState.ABORTING and not interrupts:
                        interrupts.append(part_2_started.is_set() and not logged.is_set())
                        raise KeyboardInterrupt
                    return super().wait(timeout)

            # The wait of the session for its requests; no public seam
            # observes it.
            session._changed = InterruptedCondition(session._lock)

        fs.core.upload_part_copy = mock.MagicMock(side_effect=upload_part_copy)
        # The HeadObject of the source.
        fs.core.call.return_value = {"ContentLength": 2 * S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE}
        fs.core.abort_multipart_upload = mock.MagicMock()
        handler = UploadIdLogged()
        # The logger of the session, whose abort_or_log() logs the upload ID.
        logger = logging.getLogger("pyathena.filesystem.s3_writer")
        logger.addHandler(handler)

        try:
            with (
                caplog.at_level(logging.WARNING, logger="pyathena.filesystem.s3_writer"),
                mock.patch.object(S3WriteSession, "__init__", init_with_interrupt),
                pytest.raises(KeyboardInterrupt),
            ):
                call_bounded(
                    fs._copy_object_with_multipart_upload,
                    S3Path("bucket", "src"),
                    S3Path("bucket", "dst"),
                    MetadataDirective="REPLACE",
                    TaggingDirective="REPLACE",
                    AnnotationDirective="EXCLUDE",
                )
        finally:
            logger.removeHandler(handler)
            logged.set()
            shutdown_bounded(fs._request_pool)

        assert interrupts == [True]
        assert logged_while_running == [True]
        assert [
            r.levelno
            for r in caplog.records
            if r.name == "pyathena.filesystem.s3_writer" and "uploadid" in r.getMessage()
        ] == [logging.WARNING]
        fs.core.abort_multipart_upload.assert_not_called()

    @pytest.mark.parametrize(
        "block_size",
        [
            S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE - 1,
            S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1,
        ],
    )
    def test_copy_object_with_multipart_upload_invalid_block_size(self, block_size):
        # GH-926: the message states the accepted range.
        fs = self._make_fs()

        with pytest.raises(
            ValueError,
            match=r"between 5 MiB \(5242880 bytes\) and 5 GiB \(5368709120 bytes\), inclusive",
        ):
            fs._copy_object_with_multipart_upload(
                S3Path("bucket", "src"), S3Path("bucket", "dst"), block_size=block_size
            )
        fs.core.call.assert_not_called()

    def test_ls_sparse_entries_keep_defaults(self):
        # Listed entries without Size or StorageClass get S3Object's defaults,
        # as they did when they were built from the response.
        fs = self._make_fs()
        fs.version_aware = True
        fs.core.call.side_effect = [
            {"Contents": [{"Key": "k"}]},
            {"Versions": [{"Key": "k", "VersionId": "v1"}]},
        ]

        for files in (
            fs.ls("s3://bucket", detail=True),
            fs.ls("s3://bucket", detail=True, versions=True),
        ):
            assert (files[0]["size"], files[0]["content_length"], files[0]["storage_class"]) == (
                0,
                0,
                S3StorageClass.S3_STORAGE_CLASS_STANDARD,
            )

    def test_object_version_info_paginates(self):
        # The versions of every page are returned.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {
                "Versions": [
                    {"Key": "key", "VersionId": "v2", "IsLatest": True, "Size": 4},
                ],
                "DeleteMarkers": [
                    {"Key": "key", "VersionId": "m1", "IsLatest": False},
                ],
                "IsTruncated": True,
                "NextKeyMarker": "key",
                "NextVersionIdMarker": "v2",
            },
            {
                "Versions": [
                    {"Key": "key", "VersionId": "v1", "IsLatest": False, "Size": 2},
                ],
                "IsTruncated": False,
            },
        ]

        actual = fs.object_version_info("s3://bucket/key")
        assert [(v.key, v.version_id, v.is_latest, v.size) for v in actual] == [
            ("key", "v2", True, 4),
            ("key", "v1", False, 2),
        ]
        assert all(not v.is_delete_marker for v in actual)

    def test_object_version_info_from_markers(self):
        # Explicit markers start the listing, and the next page follows the
        # returned markers instead of sending them twice.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {"IsTruncated": True, "NextKeyMarker": "m", "NextVersionIdMarker": "w"},
            {"IsTruncated": False},
        ]

        fs.object_version_info("s3://bucket", KeyMarker="k", VersionIdMarker="v")
        assert [c.kwargs for c in fs.core.call.call_args_list] == [
            {"Bucket": "bucket", "Prefix": "", "KeyMarker": "k", "VersionIdMarker": "v"},
            {"Bucket": "bucket", "Prefix": "", "KeyMarker": "m", "VersionIdMarker": "w"},
        ]

    def test_ls_buckets_follows_pages(self):
        # GH-1059: ListBuckets returns pages, which _ls_buckets() used to
        # ignore beyond the first.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {"Buckets": [{"Name": "a"}], "ContinuationToken": "t1"},
            {"Buckets": [{"Name": "b"}]},
        ]

        assert fs.ls("s3://") == ["a", "b"]

    def test_info_keeps_head_object_fields(self):
        # The entry built from the typed HeadObject result has the fields of
        # the response.
        fs = self._make_fs()
        retain_until = datetime(2027, 1, 1, tzinfo=UTC)
        fs.core.call.return_value = {
            "ContentLength": 4,
            "ETag": '"e"',
            "ObjectLockMode": "GOVERNANCE",
            "ObjectLockRetainUntilDate": retain_until,
            "ObjectLockLegalHoldStatus": "ON",
            "BucketKeyEnabled": False,
            "Metadata": {"a": "1"},
        }

        expected = {
            "content_length": 4,
            "size": 4,
            "etag": '"e"',
            "object_lock_mode": "GOVERNANCE",
            "object_lock_retain_until_date": retain_until,
            "object_lock_legal_hold_status": "ON",
            "bucket_key_enabled": False,
            "metadata": {"a": "1"},
            "storage_class": S3StorageClass.S3_STORAGE_CLASS_STANDARD,
            "type": S3ObjectType.S3_OBJECT_TYPE_FILE,
            "name": "bucket/key",
        }
        info = fs.info("s3://bucket/key")
        assert {field: info.get(field) for field in expected} == expected

    @pytest.mark.parametrize("version_aware", [False, True])
    def test_info_caches_each_version_separately(self, version_aware):
        fs = self._make_fs()
        fs.version_aware = version_aware
        responses = {
            None: {"ContentLength": 3, "ETag": '"e3"', "VersionId": "v3"},
            "v1": {"ContentLength": 1, "ETag": '"e1"', "VersionId": "v1"},
            "v2": {"ContentLength": 2, "ETag": '"e2"', "VersionId": "v2"},
        }
        fs.core.call.side_effect = lambda _, **kwargs: responses[kwargs.get("VersionId")]

        for _ in range(2):
            assert fs.info("s3://bucket/key", version_id="v1").size == 1
            assert fs.info("s3://bucket/key", version_id="v2").size == 2
            assert fs.info("s3://bucket/key?versionId=v1").size == 1
            assert fs.info("s3://bucket/key").size == 3
        # The second round is served from the cache.
        assert fs.core.call.call_count == 3

    @pytest.mark.parametrize("lookup", [False, True])
    def test_info_version_spellings_share_cache(self, lookup):
        # A version looked up with any spelling of the query is cached once,
        # so a missing version evicts it for every spelling.
        fs = self._make_fs()
        kwargs = self.LOOKUP_KWARGS if lookup else {}
        # A missing version is not looked up as a key prefix.
        fs.core.call.side_effect = [
            {"ContentLength": 4, "ETag": '"etag"', "VersionId": "v1"},
            FileNotFoundError("key"),
            FileNotFoundError("key"),
        ]

        assert fs.info("s3://bucket/key?versionId=v1", **kwargs).size == 4
        assert fs.info("s3://bucket/key?version_id=v1", **kwargs).size == 4
        assert fs.info("s3://bucket/key", version_id="v1", **kwargs).size == 4
        assert fs.core.call.call_count == 1
        with pytest.raises(FileNotFoundError):
            fs.info("s3://bucket/key?version_id=v1", refresh=True, **kwargs)
        with pytest.raises(FileNotFoundError):
            fs.info("s3://bucket/key?versionId=v1", **kwargs)
        assert fs.core.call.call_count == 3

    def test_info_does_not_cache_null_version(self):
        fs = self._make_fs()
        fs.core.call.return_value = {"ContentLength": 4, "ETag": '"etag"', "VersionId": "null"}

        for _ in range(2):
            assert fs.info("s3://bucket/key", version_id="null").size == 4
            assert fs.info("s3://bucket/key?versionId=null").size == 4
        # An overwrite can replace the null version, so it is looked up every time.
        assert fs.core.call.call_count == 4

    def test_object_version_info_with_delete_markers(self):
        fs = self._make_fs()
        fs.core.call.return_value = {
            "Versions": [{"Key": "key", "VersionId": "v1", "IsLatest": False}],
            "DeleteMarkers": [{"Key": "key", "VersionId": "m1", "IsLatest": True}],
            "IsTruncated": False,
        }

        actual = fs.object_version_info("s3://bucket/key", delete_markers=True)
        assert [(v.version_id, v.is_delete_marker) for v in actual] == [
            ("v1", False),
            ("m1", True),
        ]

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            # The key itself wins over the keys under it.
            ("s3://bucket/a.csv", ["a.csv"]),
            # Without an object, the keys under the path are returned.
            ("s3://bucket/dir", ["dir/", "dir/x"]),
            ("s3://bucket/dir/", ["dir/", "dir/x"]),
            # A trailing slash selects the keys under the path even if the
            # key without it exists.
            ("s3://bucket/a.csv/", ["a.csv/x"]),
            ("s3://bucket", ["a.csv", "a.csv.bak", "a.csv/x", "dir/", "dir/x", "dir2/y"]),
        ],
    )
    def test_object_version_info_excludes_sibling_keys(self, path, expected):
        fs = self._make_fs()
        keys = ["a.csv", "a.csv.bak", "a.csv/x", "dir/", "dir/x", "dir2/y"]
        # S3 matches Prefix as a plain string prefix.
        fs.core.call.side_effect = lambda _, **request: {
            "Versions": [
                {"Key": k, "VersionId": f"v-{k}", "IsLatest": True}
                for k in keys
                if k.startswith(request["Prefix"])
            ],
            "DeleteMarkers": [
                {"Key": k, "VersionId": f"m-{k}", "IsLatest": False}
                for k in keys
                if k.startswith(request["Prefix"])
            ],
            "IsTruncated": False,
        }

        actual = fs.object_version_info(path)
        assert [v.key for v in actual] == expected
        actual = fs.object_version_info(path, delete_markers=True)
        assert sorted(v.key for v in actual if not v.is_delete_marker) == expected
        assert sorted(v.key for v in actual if v.is_delete_marker) == expected

    @pytest.mark.parametrize(
        ("delete_markers", "expected"),
        [
            (False, []),
            (True, [("dir", "m1", True)]),
        ],
    )
    def test_object_version_info_chooses_key_with_only_delete_markers(
        self, delete_markers, expected
    ):
        fs = self._make_fs()
        # "dir" is both a deleted object, with only a delete marker left, and
        # a folder.
        fs.core.call.return_value = {
            "Versions": [{"Key": "dir/x", "VersionId": "v1", "IsLatest": True}],
            "DeleteMarkers": [{"Key": "dir", "VersionId": "m1", "IsLatest": True}],
            "IsTruncated": False,
        }

        actual = fs.object_version_info("s3://bucket/dir", delete_markers=delete_markers)
        assert [(v.key, v.version_id, v.is_delete_marker) for v in actual] == expected

    def test_object_version_info_matches_url_encoded_keys(self):
        fs = self._make_fs()
        # With an explicit EncodingType="url", botocore leaves the keys
        # encoded, and the core decodes them (GH-1529): the versions hold the
        # keys themselves.
        fs.core.call.return_value = {
            "Versions": [
                {"Key": "a%2Bb", "VersionId": "v1", "IsLatest": True},
                {"Key": "a%2Bb.bak", "VersionId": "v2", "IsLatest": True},
            ],
            "IsTruncated": False,
            "EncodingType": "url",
        }

        actual = fs.object_version_info("s3://bucket/a+b", EncodingType="url")
        assert [(v.key, v.path, v.version_id) for v in actual] == [
            ("a+b", S3Path("bucket", "a+b", "v1"), "v1")
        ]

    def test_ls_versions_requires_version_aware(self):
        fs = self._make_fs()
        with pytest.raises(ValueError, match="version aware"):
            fs.ls("s3://bucket/path", versions=True)

    def test_ls_versions(self):
        fs = self._make_fs()
        fs.version_aware = True
        fs.core.call.return_value = {
            "CommonPrefixes": [{"Prefix": "path/dir/"}],
            "Versions": [
                {"Key": "path/key", "VersionId": "v2", "IsLatest": True, "Size": 4},
                {"Key": "path/key", "VersionId": "v1", "IsLatest": False, "Size": 2},
                {"Key": "path/other", "VersionId": "null", "IsLatest": True, "Size": 1},
            ],
            "IsTruncated": False,
        }

        actual = fs.ls("s3://bucket/path", detail=True, versions=True)
        fs.core.call.assert_called_once_with(
            fs.core.client.list_object_versions, Bucket="bucket", Prefix="path/", Delimiter="/"
        )
        # GH-979: each version is named so that it can be addressed, except
        # the "null" version, which a write to the key replaces.
        assert [(f.name, f.version_id, f.is_latest) for f in actual] == [
            ("bucket/path/dir", None, None),
            ("bucket/path/key?versionId=v2", "v2", True),
            ("bucket/path/key?versionId=v1", "v1", False),
            ("bucket/path/other", "null", True),
        ]
        assert actual[1].size == 4
        assert actual[2].size == 2
        assert fs.ls("s3://bucket/path", versions=True) == [f.name for f in actual]

    def test_rm_file_key_with_trailing_slash_drops_cached_listing(self):
        # GH-1335: the object "dir//" is listed in the directory "bucket/dir/",
        # whose cached listing a deletion of it invalidates.
        fs = self._make_fs()
        self._serve_keys(fs, ("dir//", "dir//live"))
        assert fs.find("s3://bucket/dir", maxdepth=2) == ["bucket/dir//", "bucket/dir//live"]

        fs.rm_file("s3://bucket/dir//")
        assert fs.find("s3://bucket/dir", maxdepth=2) == ["bucket/dir//live"]

    def test_ls_versions_empty_segment(self):
        # GH-1335: the common prefix "path/dir//" is the directory
        # "bucket/path/dir/", as in a listing without versions.
        fs = self._make_fs()
        fs.version_aware = True
        fs.core.call.return_value = {
            "CommonPrefixes": [{"Prefix": "path/dir//"}],
            "IsTruncated": False,
        }

        assert fs.ls("s3://bucket/path/dir", versions=True) == ["bucket/path/dir/"]

    def test_ls_versions_missing_path(self):
        fs = self._make_fs()
        fs.version_aware = True
        fs.core.call.return_value = {"IsTruncated": False}

        with pytest.raises(FileNotFoundError):
            fs.ls("s3://bucket/path/missing", versions=True)

    def test_ls_versions_object_path_falls_back_to_the_key(self):
        fs = self._make_fs()
        fs.version_aware = True
        fs.core.call.side_effect = [
            # The prefix listing returns nothing: the path is an object.
            {"IsTruncated": False},
            {
                "Versions": [
                    {"Key": "path/key", "VersionId": "v2", "IsLatest": True, "Size": 4},
                    {"Key": "path/key", "VersionId": "v1", "IsLatest": False, "Size": 2},
                    # A sibling key sharing the prefix is excluded.
                    {"Key": "path/key2", "VersionId": "x1", "IsLatest": True, "Size": 1},
                ],
                "IsTruncated": False,
            },
        ]

        actual = fs.ls("s3://bucket/path/key", detail=True, versions=True)
        fs.core.call.assert_any_call(
            fs.core.client.list_object_versions, Bucket="bucket", Prefix="path/key", Delimiter="/"
        )
        assert [(f.name, f.version_id, f.size) for f in actual] == [
            ("bucket/path/key?versionId=v2", "v2", 4),
            ("bucket/path/key?versionId=v1", "v1", 2),
        ]

    def test_dir_filesystem(self):
        # DirFileSystem copies every entry with copy() before renaming it.
        fs = self._make_fs()
        fs.core.call.return_value = {
            "CommonPrefixes": [{"Prefix": "path/dir/"}],
            "Contents": [{"Key": "path/key", "Size": 4}],
            "IsTruncated": False,
        }
        dir_fs = DirFileSystem(path="bucket/path", fs=fs)

        actual = dir_fs.ls("", detail=True)
        assert [(f["name"], f["type"]) for f in actual] == [("dir", "directory"), ("key", "file")]
        assert all(isinstance(f, S3Object) for f in actual)
        actual = dir_fs.info("key")
        assert isinstance(actual, S3Object)
        assert (actual.name, actual.size) == ("key", 4)
        # The cached entries keep their full names.
        assert [f.name for f in fs.ls("bucket/path", detail=True)] == [
            "bucket/path/dir",
            "bucket/path/key",
        ]
        assert fs.info("bucket/path/key").name == "bucket/path/key"
        # info() answers from the cached listing.
        fs.core.call.assert_called_once()

    def test_metadata_with_version_id(self):
        fs = self._make_fs()
        fs.core.call.return_value = {"Metadata": {}}

        assert fs.metadata("s3://bucket/key?versionId=12345abcde") == {}
        fs.core.call.assert_called_once_with(
            fs.core.client.head_object, Bucket="bucket", Key="key", VersionId="12345abcde"
        )

    def test_chmod_object(self):
        fs = self._make_fs()

        fs.chmod("s3://bucket/key", "bucket-owner-full-control")
        fs.core.call.assert_called_once_with(
            fs.core.client.put_object_acl,
            Bucket="bucket",
            Key="key",
            ACL="bucket-owner-full-control",
        )

    def test_chmod_bucket(self):
        fs = self._make_fs()

        fs.chmod("s3://bucket", "private")
        fs.core.call.assert_called_once_with(
            fs.core.client.put_bucket_acl, Bucket="bucket", ACL="private"
        )

    @pytest.mark.parametrize(
        ("keys", "path", "expected"),
        [
            # GH-1335: the key is an object and the prefix of other objects.
            (
                {"a", "a/x", "a/y/z", "ab"},
                "s3://bucket/a",
                [("a", None), ("a/x", None), ("a/y/z", None)],
            ),
            ({"a/x", "ab"}, "s3://bucket/a", [("a/x", None)]),
            ({"a", "ab"}, "s3://bucket/a", [("a", None)]),
            ({"ab"}, "s3://bucket/a", []),
            ({"a", "a/x", "ab"}, "s3://bucket", [("a", None), ("a/x", None), ("ab", None)]),
            ({"a", "a/x"}, "s3://bucket//", [("a", None), ("a/x", None)]),
            # A version path names one version, also the null version.
            ({"a", "a/x"}, "s3://bucket/a?versionId=v1", [("a", "v1")]),
            ({"a", "a/x"}, "s3://bucket/a?versionId=null", [("a", "null")]),
        ],
    )
    def test_chmod_recursive(self, keys, path, expected):
        fs = self._make_fs()
        self._serve_keys(fs, keys)

        fs.chmod(path, "private", recursive=True)
        # The (key, version ID) of the objects updated.
        updated = [
            (c.kwargs["Key"], c.kwargs.get("VersionId"))
            for c in fs.core.call.call_args_list
            if c.args[0] is fs.core.client.put_object_acl and c.kwargs["Key"] in keys
        ]
        assert sorted(updated) == expected
        assert all(
            (c.kwargs["Bucket"], c.kwargs["ACL"]) == ("bucket", "private")
            for c in fs.core.call.call_args_list
            if c.args[0] is fs.core.client.put_object_acl
        )

    def test_chmod_recursive_failure_stops_running_requests(self):
        # GH-1203: a failed ACL update stops the retries of the running ones,
        # whose backoff wait would take at least EVENT_TIMEOUT seconds.
        fs = self._make_fs()
        fs._find_paths = mock.MagicMock(
            return_value=[(self._file_object(k), S3Path("bucket", k)) for k in ("key1", "key2")]
        )
        operation = ThrottledOperation(operation_name="PutObjectAcl")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def put_object_acl(path, acl, **kwargs):
            if path.key == "key1":
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        fs.core.put_object_acl = put_object_acl
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            fs.chmod("s3://bucket", "private", recursive=True)
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1

    def test_chmod_recursive_interrupted_submission_stops_running_requests(self):
        # GH-1203: an interrupt while the updates are being submitted stops
        # the running ones, whose backoff wait would take at least
        # EVENT_TIMEOUT seconds.
        # The update that is queued when the interrupt comes is not sent.
        fs = self._make_fs()
        fs._find_paths = mock.MagicMock(
            return_value=[(self._file_object(k), S3Path("bucket", k)) for k in ("key1", "key2")]
        )
        operation = ThrottledOperation(operation_name="PutObjectAcl")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))
        updated = []

        def put_object_acl(path, acl, **kwargs):
            updated.append(path.key)
            return throttled()

        fs.core.put_object_acl = put_object_acl
        executor = S3ThreadPool(max_workers=1)
        submit = executor.submit

        submitted = []

        def interrupted_submit(fn, *args, **kwargs):
            submitted.append(fn)
            if len(submitted) == 2:
                # The second update waits for the only thread.
                assert operation.started.wait(EVENT_TIMEOUT)
            future = submit(fn, *args, **kwargs)
            if len(submitted) == 2:
                # As an interrupt after the call is queued.
                raise KeyboardInterrupt
            return future

        executor.submit = interrupted_submit  # type: ignore[method-assign]
        fs._create_executor = mock.MagicMock(return_value=executor)
        started = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            fs.chmod("s3://bucket", "private", recursive=True)
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert updated == ["key1"]
        assert operation.calls == 1

    def test_put_tags_merge(self):
        # The tags of the given version are read and replaced.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {"TagSet": [{"Key": "a", "Value": "1"}, {"Key": "b", "Value": "2"}]},
            {},
        ]

        fs.put_tags("s3://bucket/key?versionId=v1", {"b": "3", "c": "4"}, mode="m")
        request = {"Bucket": "bucket", "Key": "key", "VersionId": "v1"}
        assert fs.core.call.call_args_list == [
            mock.call(fs.core.client.get_object_tagging, **request),
            mock.call(
                fs.core.client.put_object_tagging,
                **request,
                Tagging={
                    "TagSet": [
                        {"Key": "a", "Value": "1"},
                        {"Key": "b", "Value": "3"},
                        {"Key": "c", "Value": "4"},
                    ]
                },
            ),
        ]

    def test_list_multipart_uploads_paginates(self):
        # The uploads of every page are returned.
        fs = self._make_fs()
        fs.core.call.side_effect = [
            {
                "Uploads": [{"Key": "key1", "UploadId": "upload1"}],
                "IsTruncated": True,
                "NextKeyMarker": "key1",
                "NextUploadIdMarker": "upload1",
            },
            {
                "Uploads": [{"Key": "key2", "UploadId": "upload2"}],
                "IsTruncated": False,
            },
        ]

        actual = fs.list_multipart_uploads("s3://bucket")
        assert [(u.bucket, u.key, u.upload_id) for u in actual] == [
            ("bucket", "key1", "upload1"),
            ("bucket", "key2", "upload2"),
        ]

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("s3://bucket/data", ["data", "data/part.csv"]),
            ("s3://bucket/data/", ["data/part.csv"]),
            ("s3://bucket", ["data", "data.csv", "data/part.csv", "data2/other.csv"]),
        ],
    )
    def test_list_and_clear_multipart_uploads_exclude_sibling_keys(self, path, expected):
        fs = self._make_fs()
        keys = ["data", "data.csv", "data/part.csv", "data2/other.csv"]
        aborted = []

        def call(method, **request):
            if method is fs.core.client.abort_multipart_upload:
                aborted.append(request["Key"])
                return {}
            # S3 matches Prefix as a plain string prefix.
            return {
                "Uploads": [
                    {"Key": k, "UploadId": f"u-{k}"}
                    for k in keys
                    if k.startswith(request.get("Prefix", ""))
                ],
                "IsTruncated": False,
            }

        fs.core.call.side_effect = call

        assert [u.key for u in fs.list_multipart_uploads(path)] == expected
        fs.clear_multipart_uploads(path)
        assert sorted(aborted) == expected

    @pytest.mark.parametrize(
        ("path", "prefix", "expected"),
        [
            ("s3://b--usw2-az1--x-s3/data", None, ["data", "data/part.csv"]),
            ("s3://b--usw2-az1--x-s3/dir/data", "dir/", ["dir/data", "dir/data/part.csv"]),
            ("s3://b--usw2-az1--x-s3/dir/data/", "dir/data/", ["dir/data/part.csv"]),
            # The key /data starts with the delimiter.
            ("s3://b--usw2-az1--x-s3//data", "/", ["/data"]),
        ],
    )
    def test_list_multipart_uploads_directory_bucket_prefix(self, path, prefix, expected):
        # GH-1527: a directory bucket accepts only a prefix that ends with
        # "/", so the uploads under the directory of the key are requested
        # and filtered as in a general purpose bucket.
        fs = self._make_fs()
        keys = [
            "/data",
            "data",
            "data.csv",
            "data/part.csv",
            "dir/data",
            "dir/data.csv",
            "dir/data/part.csv",
        ]
        prefixes = []

        def call(method, **request):
            prefixes.append(request.get("Prefix"))
            return {
                "Uploads": [
                    {"Key": k, "UploadId": f"u-{k}"}
                    for k in keys
                    if k.startswith(request.get("Prefix", ""))
                ],
                "IsTruncated": False,
            }

        fs.core.call.side_effect = call

        assert [u.key for u in fs.list_multipart_uploads(path)] == expected
        assert prefixes == [prefix]

    @pytest.mark.parametrize(
        ("bucket", "evicted"), [("b--usw2-az1--x-s3", True), ("bucket", False)]
    )
    def test_upload_invalidates_directory_bucket_listing(self, bucket, evicted):
        # GH-1527: a delimited listing of a directory bucket shows the prefix
        # of a multipart upload in progress, which the creation adds and the
        # abort removes, so the listings above the upload are invalidated:
        # after the creation of a file's upload, after its discard, and after
        # clear_multipart_uploads(). Those of a general purpose bucket do not
        # show uploads and are kept.
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1,
            retry_config=RetryConfig(attempt=1),
            skip_instance_cache=True,
        )
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        listing = [S3Object.directory(bucket, "dir/upload")]

        def call(method, **request):
            if method.__name__ == "list_multipart_uploads":
                return {"Uploads": [{"Key": "dir/upload/key", "UploadId": "u1"}]}
            if method.__name__ == "create_multipart_upload":
                return {"Bucket": bucket, "Key": request["Key"], "UploadId": "u2"}
            if method.__name__ == "upload_part":
                return {"ETag": '"e"'}
            return {}

        fs.core.call = mock.MagicMock(side_effect=call)

        def run():
            for abort in ("clear", "discard"):
                fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
                if abort == "clear":
                    fs.clear_multipart_uploads(f"s3://{bucket}/dir/upload/key")
                    assert (fs._listing_cache.get_listing(f"{bucket}/dir", "/") is None) is evicted
                else:
                    file = fs.open(f"s3://{bucket}/dir/upload/key", "wb", block_size=4)
                    file.write(b"abcdefgh")
                    file.flush()
                    assert (fs._listing_cache.get_listing(f"{bucket}/dir", "/") is None) is evicted
                    fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
                    file.discard()
                    assert (fs._listing_cache.get_listing(f"{bucket}/dir", "/") is None) is evicted
                    # Discarding again aborts nothing and keeps the listings.
                    fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
                    file.discard()
                    assert fs._listing_cache.get_listing(f"{bucket}/dir", "/") == listing
                    # GH-1518: the discard closes the file, whose close then
                    # commits nothing.
                    assert file.closed
                    file.close()
            aborted = [
                c.kwargs["UploadId"]
                for c in fs.core.call.call_args_list
                if c.args[0].__name__ == "abort_multipart_upload"
            ]
            assert aborted == ["u1", "u2"]
            # A committed write keeps the listings when it is discarded, as the
            # discard aborts nothing.
            with fs.open(f"s3://{bucket}/dir/upload/key", "wb", block_size=4) as file:
                file.write(b"abcdefgh")
            fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
            file.discard()
            assert fs._listing_cache.get_listing(f"{bucket}/dir", "/") == listing

        # Bounded, so that a regression that blocks a discard fails the test.
        call_bounded(run)

    @pytest.mark.parametrize(
        ("code", "exception"),
        [
            (None, None),
            ("NoSuchUpload", None),
            ("NoSuchBucket", FileNotFoundError),
            ("AccessDenied", PermissionError),
            ("InternalError", OSError),
        ],
    )
    def test_clear_multipart_uploads_race(self, code, exception):
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1,
            retry_config=RetryConfig(attempt=1),
            skip_instance_cache=True,
        )
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "list_multipart_uploads",
                {
                    "Uploads": [
                        {"Key": "prefix/gone", "UploadId": "gone"},
                        {
                            "Key": "prefix/pending",
                            "UploadId": "pending",
                            "ChecksumAlgorithm": "CRC32",
                            "ChecksumType": "FULL_OBJECT",
                        },
                    ],
                    "IsTruncated": False,
                },
                {"Bucket": "bucket", "Prefix": "prefix/"},
            )
            request = {"Bucket": "bucket", "Key": "prefix/gone", "UploadId": "gone"}
            if code:
                stubber.add_client_error(
                    "abort_multipart_upload",
                    service_error_code=code,
                    http_status_code=404 if code.startswith("NoSuch") else 500,
                    expected_params=request,
                )
            else:
                stubber.add_response("abort_multipart_upload", {}, request)
            stubber.add_response(
                "abort_multipart_upload",
                {},
                {"Bucket": "bucket", "Key": "prefix/pending", "UploadId": "pending"},
            )
            expected = pytest.raises(exception) if exception else contextlib.nullcontext()
            with expected:
                fs.clear_multipart_uploads("s3://bucket/prefix/")
            stubber.assert_no_pending_responses()

    def test_clear_multipart_uploads_preserves_unclassified_file_not_found(self):
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs.list_multipart_uploads = mock.MagicMock(
            return_value=[
                S3MultipartUpload({"Bucket": "bucket", "Key": "prefix/key", "UploadId": "u"})
            ]
        )
        error = FileNotFoundError("unclassified missing resource")
        fs.core.abort_multipart_upload = mock.MagicMock(side_effect=error)
        with pytest.raises(FileNotFoundError) as raised:
            fs.clear_multipart_uploads("s3://bucket/prefix/")
        assert raised.value is error

    @pytest.mark.parametrize(
        ("algorithm", "checksum_type"),
        [(None, None), ("SHA256", None), ("CRC32", None), ("CRC32", "FULL_OBJECT")],
    )
    def test_multipart_copy_uses_creation_algorithm(self, algorithm, checksum_type):
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1,
            skip_instance_cache=True,
        )
        block_size = 5 * 2**30
        size = 2 * block_size
        checksum_kwargs = {"ChecksumAlgorithm": algorithm} if algorithm else {}
        if checksum_type:
            checksum_kwargs["ChecksumType"] = checksum_type
        expected_parts = []
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object", {"ContentLength": size}, {"Bucket": "bucket", "Key": "src"}
            )
            stubber.add_response(
                "create_multipart_upload",
                {"Bucket": "bucket", "Key": "dst", "UploadId": "u", **checksum_kwargs},
                {"Bucket": "bucket", "Key": "dst", **checksum_kwargs},
            )
            for number, range_ in (
                (1, f"bytes=0-{block_size - 1}"),
                (2, f"bytes={block_size}-{size - 1}"),
            ):
                result = {"ETag": f'"p{number}"', f"Checksum{algorithm or 'CRC32'}": "checksum"}
                stubber.add_response(
                    "upload_part_copy",
                    {"CopyPartResult": result},
                    {
                        "Bucket": "bucket",
                        "Key": "dst",
                        "UploadId": "u",
                        "PartNumber": number,
                        "CopySource": {"Bucket": "bucket", "Key": "src"},
                        "CopySourceRange": range_,
                    },
                )
                expected_parts.append(
                    {
                        "ETag": result["ETag"],
                        "PartNumber": number,
                        **({f"Checksum{algorithm}": "checksum"} if algorithm else {}),
                    }
                )
            stubber.add_response(
                "complete_multipart_upload",
                {"ETag": '"done"'},
                {
                    "Bucket": "bucket",
                    "Key": "dst",
                    "UploadId": "u",
                    "MultipartUpload": {"Parts": expected_parts},
                    **({"ChecksumType": checksum_type} if checksum_type else {}),
                },
            )
            kwargs = {
                "source": S3Path("bucket", "src"),
                "destination": S3Path("bucket", "dst"),
                "block_size": block_size,
                "MetadataDirective": "REPLACE",
                "TaggingDirective": "REPLACE",
                "AnnotationDirective": "EXCLUDE",
                **checksum_kwargs,
            }
            fs._copy_object_with_multipart_upload(**kwargs)
            stubber.assert_no_pending_responses()

    @pytest.fixture(scope="class")
    def fs(self, request, aws_test_schema):
        if not hasattr(request, "param"):
            request.param = {}
        return s3_filesystem(connect(), **request.param)

    @pytest.mark.parametrize(
        ("algorithm", "checksum_type"),
        [("SHA256", None), ("CRC32", None), ("CRC32", "FULL_OBJECT")],
    )
    def test_open_multipart_with_checksum(self, fs, algorithm, checksum_type):
        block_size = 5 * 2**20
        data = b"x" * (block_size + 1)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_open_multipart_with_checksum/{uuid.uuid4()}"
        )
        kwargs = {"ChecksumAlgorithm": algorithm}
        if checksum_type:
            kwargs["ChecksumType"] = checksum_type
        try:
            with fs.open(path, "wb", block_size=block_size, s3_additional_kwargs=kwargs) as file:
                file.write(data)
            assert fs.cat_file(path) == data
            assert not fs.list_multipart_uploads(path)
        finally:
            fs.clear_multipart_uploads(path)
            if fs.exists(path):
                fs.rm(path)

    @pytest.mark.parametrize(
        ("algorithm", "checksum_type"),
        [("SHA256", None), ("CRC32", None), ("CRC32", "FULL_OBJECT")],
    )
    def test_append_multipart_with_checksum(self, fs, algorithm, checksum_type):
        block_size = 5 * 2**20
        data = b"x" * (block_size + 1)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_append_multipart_with_checksum/{uuid.uuid4()}"
        )
        kwargs = {"ChecksumAlgorithm": algorithm}
        if checksum_type:
            kwargs["ChecksumType"] = checksum_type
        try:
            original = b"y" * block_size
            fs.pipe_file(path, original)
            with fs.open(path, "ab", block_size=block_size, s3_additional_kwargs=kwargs) as file:
                file.write(data)
            assert fs.cat_file(path) == original + data
            assert not fs.list_multipart_uploads(path)
        finally:
            fs.clear_multipart_uploads(path)
            if fs.exists(path):
                fs.rm(path)

    @pytest.mark.parametrize(("algorithm", "checksum_type"), [("CRC32", "FULL_OBJECT")])
    @pytest.mark.parametrize("copy", [False, True])
    def test_core_multipart_upload_with_checksum(self, fs, algorithm, checksum_type, copy):
        # The full-object CRC of the completed upload is that of the data,
        # with a first part written or copied.
        prefix = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_core_multipart_with_checksum/{uuid.uuid4()}/"
        )
        destination = S3Path.parse(f"{prefix}destination")
        source = S3Path.parse(f"{prefix}source")
        data = b"x" * S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        kwargs = {"ChecksumAlgorithm": algorithm, "ChecksumType": checksum_type}
        try:
            if copy:
                fs.pipe_file(source.uri, data)
            upload = fs.core.create_multipart_upload(destination, **kwargs)
            assert upload.checksum_algorithm == algorithm
            assert upload.checksum_type == checksum_type
            listed = fs.list_multipart_uploads(destination.uri)
            assert len(listed) == 1
            assert listed[0].upload_id == upload.upload_id
            assert listed[0].checksum_algorithm == upload.checksum_algorithm
            assert listed[0].checksum_type == upload.checksum_type
            if copy:
                first = fs.core.upload_part_copy(upload, 1, source)
            else:
                first = fs.core.upload_part(upload, 1, data)
            last = fs.core.upload_part(upload, 2, b"end")
            fs.core.complete_multipart_upload(upload, [first, last])
            metadata = fs.core.call(
                "head_object", Bucket=upload.bucket, Key=upload.key, ChecksumMode="ENABLED"
            )
            assert metadata["ChecksumType"] == checksum_type
            assert (
                metadata["ChecksumCRC32"]
                == b64encode(crc32(data + b"end").to_bytes(4, "big")).decode()
            )
            fs.invalidate_cache(destination.uri)
            assert fs.cat_file(destination.uri) == data + b"end"
            assert fs.list_multipart_uploads(destination.uri) == []
        finally:
            fs.clear_multipart_uploads(prefix)
            for path in (source, destination):
                if fs.exists(path.uri):
                    fs.rm(path.uri)

    @pytest.mark.parametrize(
        ("fs", "start", "end", "target_data"),
        list(
            chain(
                *[
                    [
                        ({"default_block_size": x}, 0, 5, b"01234"),
                        ({"default_block_size": x}, 2, 7, b"23456"),
                        ({"default_block_size": x}, 0, 10, b"0123456789"),
                    ]
                    for x in (S3FileSystem.DEFAULT_BLOCK_SIZE, 3)
                ]
            )
        ),
        indirect=["fs"],
    )
    def test_read(self, fs, start, end, target_data):
        # lowest level access: use the core
        data = fs.core.get_object(
            S3Path(ENV.s3_staging_bucket, ENV.s3_filesystem_test_file_key), (start, end)
        )
        assert data == target_data, data
        with fs.open(
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}", "rb"
        ) as file:
            # mid-level access: use _fetch_range
            data = file._fetch_range(start, end)
            assert data == target_data, data
            # high-level: use fileobj seek and read
            file.seek(start)
            data = file.read(end - start)
            assert data == target_data, data

    def test_write_multiple_blocks_then_more(self, fs):
        # GH-942: a single write() of more than two blocks with a short tail,
        # followed by more data, must not leave a part smaller than the
        # minimum part size before the last part.
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_write_multiple_blocks_then_more/{uuid.uuid4()}"
        )
        size = 2 * fs.default_block_size + 2**20
        with fs.open(path, "wb") as f:
            f.write(b"a" * size)
            f.write(b"b")
        assert fs.info(path).get("size") == size + 1

    @pytest.mark.parametrize(
        "size",
        [
            2**10,  # < block size: one-shot PutObject path (the GH-719 regression)
            10 * 2**20,  # > block size (5 MiB): multipart CompleteMultipartUpload path
        ],
    )
    def test_write_transaction(self, fs, size):
        # Regression test for GH-719: files written inside an fsspec transaction
        # (autocommit=False) must round-trip with their real content (small files
        # were previously committed as empty objects).
        data = b"a" * size
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_write_transaction/{uuid.uuid4()}"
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
            2**10,  # < block size: small-file discard() is a no-op
            10 * 2**20,  # > block size: discard() aborts the multipart upload
        ],
    )
    def test_write_transaction_rollback(self, fs, size):
        # Raising inside the transaction must leave no object behind.
        data = b"a" * size
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_write_transaction_rollback/{uuid.uuid4()}"
        )

        files = []

        def write_then_fail():
            with fs.transaction:
                f = fs.open(path, "wb")
                files.append(f)
                f.write(data)
                f.close()
                raise RuntimeError("rollback")

        with pytest.raises(RuntimeError):
            write_then_fail()
        fs.invalidate_cache(path)
        assert not fs.exists(path)
        # The multipart upload, if any, was aborted, and GH-1211: the
        # discarded write cannot be committed afterwards.
        assert not fs.list_multipart_uploads(path)
        with pytest.raises(S3WriteStateError, match="has been discarded"):
            files[0].commit()
        assert not fs.exists(path)

    # The object stays smaller than the block size (5 MiB) after each append,
    # so each close writes it with a single request.
    @pytest.mark.parametrize(("base", "exp"), [(1, 2**10)])
    def test_append(self, fs, base, exp):
        # TODO: Check the metadata is kept.
        data = b"a" * (base * exp)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_append/{uuid.uuid4()}"
        )
        with fs.open(path, "ab") as f:
            f.write(data)
        extra = b"extra"
        with fs.open(path, "ab") as f:
            f.write(extra)
        with fs.open(path, "rb") as f:
            actual = f.read()
            assert len(actual) == len(data + extra)
            assert actual == data + extra

    def test_reopen_replaced_object(self, fs):
        # GH-1334: fsspec reopens an unpickled file with its __reduce__()
        # arguments. The reopened file reads on the condition of the ETag
        # looked up when the file was opened, so S3 rejects the read of an
        # object replaced since (412), instead of the file reading the
        # replacement with the size of the replaced object.
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_reopen_replaced_object/{uuid.uuid4()}"
        )
        fs.pipe(path, b"abcd")
        with fs.open(path, "rb", cache_type="none") as f:
            reopen, args = f.__reduce__()
        fs.pipe(path, b"efghijkl")

        with reopen(*args) as g, pytest.raises(OSError, match="pre-conditions") as e:
            g.read()
        assert e.value.errno == errno.EINVAL

    @pytest.mark.parametrize(
        ("size", "extra_size", "block_size"),
        [
            # GH-921: an existing object of at least 5 MiB, appended within a
            # larger block size, is copied with UploadPartCopy.
            (6 * 2**20, 5, 16 * 2**20),
            # An existing object smaller than 5 MiB is rewritten from the
            # buffer, not copied as well, when the append crosses the block size.
            (2**10, 5 * 2**20, None),
        ],
    )
    def test_append_with_block_size(self, fs, size, extra_size, block_size):
        data = b"a" * size
        extra = b"b" * extra_size
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_append_with_block_size/{uuid.uuid4()}"
        )
        fs.pipe_file(path, data)
        with fs.open(path, "ab", block_size=block_size) as f:
            f.write(extra)
        # Check the size and the bytes at the ends and around the boundary
        # instead of reading the whole object back, to keep the transfer small.
        assert fs.info(path, refresh=True).size == size + extra_size
        assert fs.cat_file(path, start=0, end=1) == b"a"
        assert fs.cat_file(path, start=size - 1, end=size + 1) == b"ab"
        assert fs.cat_file(path, start=-1) == b"b"

    @pytest.mark.parametrize("block_size", [None, 16 * 2**20])
    def test_append_transaction_rollback(self, fs, block_size):
        # Raising inside the transaction aborts the multipart upload that
        # copies the existing object and leaves the object unchanged.
        data = b"a" * (6 * 2**20)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_append_transaction_rollback/{uuid.uuid4()}"
        )
        fs.pipe_file(path, data)
        before = fs.info(path, refresh=True)

        def append_then_fail():
            with fs.transaction:
                f = fs.open(path, "ab", block_size=block_size)
                f.write(b"b" * 5)
                f.close()
                raise RuntimeError("rollback")

        with pytest.raises(RuntimeError):
            append_then_fail()
        # A committed append (a multipart upload, or the appended bytes alone)
        # would change the ETag and the size, so the object is not read back.
        after = fs.info(path, refresh=True)
        assert (after.etag, after.last_modified, after.size) == (
            before.etag,
            before.last_modified,
            before.size,
        )
        assert not fs.list_multipart_uploads(path)

    def test_ls_buckets(self, fs):
        fs.invalidate_cache()
        actual = fs.ls("s3://")
        assert ENV.s3_staging_bucket in actual, actual

        fs.invalidate_cache()
        actual = fs.ls("s3:///")
        assert ENV.s3_staging_bucket in actual, actual

        fs.invalidate_cache()
        ls = fs.ls("s3://", detail=True)
        actual = next(filter(lambda x: x.name == ENV.s3_staging_bucket, ls), None)
        assert actual
        assert actual.name == ENV.s3_staging_bucket

        fs.invalidate_cache()
        ls = fs.ls("s3:///", detail=True)
        actual = next(filter(lambda x: x.name == ENV.s3_staging_bucket, ls), None)
        assert actual
        assert actual.name == ENV.s3_staging_bucket

    def test_ls_dirs(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_ls_dirs"
        )
        for i in range(5):
            fs.pipe(f"{dir_}/prefix/test_{i}", bytes(i))
        fs.touch(f"{dir_}/prefix2")

        assert len(fs.ls(f"{dir_}/prefix")) == 5
        assert len(fs.ls(f"{dir_}/prefix/")) == 5
        # The start of an object's key is neither an object nor a directory.
        with pytest.raises(FileNotFoundError):
            fs.ls(f"{dir_}/prefix/test_")
        assert len(fs.ls(f"{dir_}/prefix2")) == 1

        test_1 = fs.ls(f"{dir_}/prefix/test_1")
        assert len(test_1) == 1
        assert test_1[0] == fs._strip_protocol(f"{dir_}/prefix/test_1")

        test_1_detail = fs.ls(f"{dir_}/prefix/test_1", detail=True)
        assert len(test_1_detail) == 1
        assert test_1_detail[0].name == fs._strip_protocol(f"{dir_}/prefix/test_1")
        assert test_1_detail[0].size == 1

    def test_ls_and_find_reflect_changes_through_the_filesystem(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_ls_and_find_reflect_changes/{uuid.uuid4()}"
        )
        path = fs._strip_protocol(dir_)
        fs.touch(f"{dir_}/a.txt")
        fs.touch(f"{dir_}/b.txt")
        assert sorted(fs.ls(dir_)) == [f"{path}/a.txt", f"{path}/b.txt"]
        assert sorted(fs.find(dir_)) == [f"{path}/a.txt", f"{path}/b.txt"]

        fs.rm(f"{dir_}/a.txt")
        assert fs.ls(dir_) == [f"{path}/b.txt"]
        assert fs.find(dir_) == [f"{path}/b.txt"]

        fs.touch(f"{dir_}/c.txt")
        assert sorted(fs.ls(dir_)) == [f"{path}/b.txt", f"{path}/c.txt"]
        assert sorted(fs.find(dir_)) == [f"{path}/b.txt", f"{path}/c.txt"]
        # A prefixed find must not be served from the unprefixed listing.
        assert fs.find(dir_, prefix="c") == [f"{path}/c.txt"]

        fs.rm(dir_, recursive=True)

    def test_info_bucket(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}"
        s3_path = S3Path.parse(dir_)
        info = fs.info(dir_)

        assert info.name == fs._strip_protocol(dir_)
        assert info.bucket == s3_path.bucket
        assert info.key is None
        assert info.last_modified is None
        assert info.size == 0
        assert info.etag is None
        assert info.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_BUCKET
        assert info.version_id == s3_path.version_id

        dir_ = f"s3://{ENV.s3_staging_bucket}/"
        s3_path = S3Path.parse(dir_)
        info = fs.info(dir_)

        assert info.name == fs._strip_protocol(dir_)
        assert info.bucket == s3_path.bucket
        assert info.key is None
        assert info.last_modified is None
        assert info.size == 0
        assert info.etag is None
        assert info.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_BUCKET
        assert info.version_id == s3_path.version_id

    def test_info_dir(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_info_dir"
        )
        file = f"{dir_}/{uuid.uuid4()}"

        fs.invalidate_cache()
        with pytest.raises(FileNotFoundError):
            fs.info(f"s3://{uuid.uuid4()}")

        fs.pipe(file, b"a")
        s3_path = S3Path.parse(dir_)
        fs.invalidate_cache()
        info = fs.info(dir_)
        fs.invalidate_cache()

        assert info.name == fs._strip_protocol(dir_)
        assert info.bucket == s3_path.bucket
        assert info.key == s3_path.key.rstrip("/")
        assert info.last_modified is None
        assert info.size == 0
        assert info.etag is None
        assert info.type == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_DIRECTORY
        assert info.version_id == s3_path.version_id

    def test_info_file(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_info_file"
        )
        file = f"{dir_}/{uuid.uuid4()}"

        fs.invalidate_cache()
        with pytest.raises(FileNotFoundError):
            fs.info(file)

        # LastModified is in whole seconds.
        now = datetime.now(UTC).replace(microsecond=0)
        fs.pipe(file, b"a")
        s3_path = S3Path.parse(file)
        fs.invalidate_cache()
        info = fs.info(file)
        fs.invalidate_cache()
        ls_info = fs.ls(file, detail=True)[0]

        assert info == ls_info
        assert info.name == fs._strip_protocol(file)
        assert info.bucket == s3_path.bucket
        assert info.key == s3_path.key
        assert info.last_modified >= now
        assert info.size == 1
        assert info.etag is not None
        assert info.type == S3ObjectType.S3_OBJECT_TYPE_FILE
        assert info.storage_class == S3StorageClass.S3_STORAGE_CLASS_STANDARD
        # GH-1529: the version that HeadObject reports, if the bucket is
        # versioned.
        assert info.version_id == fs.core.client.head_object(
            Bucket=s3_path.bucket, Key=s3_path.key
        ).get("VersionId")

    def test_find(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_find"
        for i in range(5):
            fs.pipe(f"{dir_}/prefix/test_{i}", bytes(i))
        fs.touch(f"{dir_}/prefix2")

        assert len(fs.find(f"{dir_}/prefix")) == 5
        assert len(fs.find(f"{dir_}/prefix/")) == 5
        assert len(fs.find(dir_, prefix="prefix")) == 6
        assert len(fs.find(f"{dir_}/prefix/test_")) == 0
        assert len(fs.find(f"{dir_}/prefix", prefix="test_")) == 5
        assert len(fs.find(f"{dir_}/prefix/", prefix="test_")) == 5

        test_1 = fs.find(f"{dir_}/prefix/test_1")
        assert len(test_1) == 1
        assert test_1[0] == fs._strip_protocol(f"{dir_}/prefix/test_1")

        test_1_detail = fs.find(f"{dir_}/prefix/test_1", detail=True)
        assert len(test_1_detail) == 1
        assert test_1_detail[
            fs._strip_protocol(f"{dir_}/prefix/test_1")
        ].name == fs._strip_protocol(f"{dir_}/prefix/test_1")
        assert test_1_detail[fs._strip_protocol(f"{dir_}/prefix/test_1")].size == 1

    def test_find_maxdepth(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_find_maxdepth"
        # Create files at different depths
        fs.touch(f"{dir_}/file0.txt")
        fs.touch(f"{dir_}/level1/file1.txt")
        fs.touch(f"{dir_}/level1/level2/file2.txt")
        fs.touch(f"{dir_}/level1/level2/level3/file3.txt")

        # maxdepth must be at least 1, as in fsspec
        with pytest.raises(ValueError, match="maxdepth must be at least 1"):
            fs.find(dir_, maxdepth=0)

        # Test maxdepth=1 (only files in the root)
        result = fs.find(dir_, maxdepth=1)
        assert len(result) == 1
        assert fs._strip_protocol(f"{dir_}/file0.txt") in result

        # Test maxdepth=2 (files in root and level1)
        result = fs.find(dir_, maxdepth=2)
        assert len(result) == 2
        assert fs._strip_protocol(f"{dir_}/file0.txt") in result
        assert fs._strip_protocol(f"{dir_}/level1/file1.txt") in result

        # Test maxdepth=3 (files in root, level1, and level2)
        result = fs.find(dir_, maxdepth=3)
        assert len(result) == 3
        assert fs._strip_protocol(f"{dir_}/level1/level2/file2.txt") in result

        # Test no maxdepth (all files)
        result = fs.find(dir_)
        assert len(result) == 4

        # Each slash in the prefix counts as one level
        assert fs.find(dir_, maxdepth=1, prefix="level1/") == []
        assert fs.find(dir_, maxdepth=2, prefix="level1/") == [
            fs._strip_protocol(f"{dir_}/level1/file1.txt")
        ]

        # An object path returns the object itself
        assert fs.find(f"{dir_}/file0.txt", maxdepth=1) == [fs._strip_protocol(f"{dir_}/file0.txt")]

    def test_find_withdirs(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_find_withdirs"
        # Create directory structure with files
        fs.touch(f"{dir_}/file1.txt")
        fs.touch(f"{dir_}/subdir1/file2.txt")
        fs.touch(f"{dir_}/subdir1/subdir2/file3.txt")
        fs.touch(f"{dir_}/subdir3/file4.txt")

        # Test default behavior (withdirs=False)
        result = fs.find(dir_)
        assert len(result) == 4  # Only files
        for r in result:
            assert r.endswith(".txt")

        # Test withdirs=True
        result = fs.find(dir_, withdirs=True)
        assert len(result) > 4  # Files and directories
        assert fs._strip_protocol(dir_) in result
        assert fs._strip_protocol(dir_) in fs.find(dir_, maxdepth=1, withdirs=True)

        # Verify directories are included
        dirs = [r for r in result if not r.endswith(".txt")]
        assert len(dirs) > 0
        assert any("subdir1" in d for d in dirs)
        assert any("subdir2" in d for d in dirs)
        assert any("subdir3" in d for d in dirs)

        # Test withdirs=False explicitly
        result = fs.find(dir_, withdirs=False)
        assert len(result) == 4  # Only files

    def test_du(self, fs):
        """Disk usage reports file sizes, their total, and the requested depth."""
        directory = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_du"
        )
        first = f"{directory}/first"
        second = f"{directory}/nested/second"
        try:
            fs.pipe_file(first, b"abc")
            fs.pipe_file(second, b"12345")
            assert fs.du(directory) == 8
            assert fs.du(directory, total=False) == {
                fs._strip_protocol(first): 3,
                fs._strip_protocol(second): 5,
            }
            assert fs.du(directory, maxdepth=1) == 3
            assert fs.du(first) == 3
        finally:
            with contextlib.suppress(FileNotFoundError):
                fs.rm(directory, recursive=True)

    def test_glob(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_glob"
        path = f"{dir_}/nested/test_{uuid.uuid4()}"
        fs.touch(path)

        assert fs._strip_protocol(path) not in fs.glob(f"{dir_}/")
        assert fs._strip_protocol(path) not in fs.glob(f"{dir_}/*")
        assert fs._strip_protocol(path) not in fs.glob(f"{dir_}/nested")
        assert fs._strip_protocol(path) not in fs.glob(f"{dir_}/nested/")
        assert fs._strip_protocol(path) in fs.glob(f"{dir_}/nested/*")
        assert fs._strip_protocol(path) in fs.glob(f"{dir_}/nested/test_*")
        assert fs._strip_protocol(path) in fs.glob(f"{dir_}/*/*")
        assert fs._strip_protocol(f"{dir_}/nested") in fs.glob(f"{dir_}/nested/**")

        with pytest.raises(ValueError):  # noqa: PT011
            fs.glob("*")

    def test_exists_bucket(self, fs):
        assert fs.exists("s3://")
        assert fs.exists("s3:///")

        path = f"s3://{ENV.s3_staging_bucket}"
        assert fs.exists(path)

        not_exists_path = f"s3://{uuid.uuid4()}"
        assert not fs.exists(not_exists_path)

    def test_exists_object(self, fs):
        path = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}"
        assert fs.exists(path)

        not_exists_path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_exists/{uuid.uuid4()}"
        )
        assert not fs.exists(not_exists_path)

    def test_rm_file(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_rm_rile"
        )
        file = f"{dir_}/{uuid.uuid4()}"
        fs.touch(file)
        fs.rm_file(file)

        assert not fs.exists(file)
        assert not fs.exists(dir_)

    def test_rm(self, fs):
        dir_ = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/filesystem/test_rm"
        file = f"{dir_}/{uuid.uuid4()}"
        fs.touch(file)
        fs.rm(file)

        assert not fs.exists(file)
        assert not fs.exists(dir_)

    def test_rm_recursive(self, fs):
        dir_ = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_rm_recursive"
        )

        files = [f"{dir_}/{uuid.uuid4()}" for _ in range(10)]
        for f in files:
            fs.touch(f)

        fs.rm(dir_)
        for f in files:
            assert fs.exists(f)
        assert fs.exists(dir_)

        fs.rm(dir_, recursive=True)
        for f in files:
            assert not fs.exists(f)
        assert not fs.exists(dir_)

    def test_touch(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_touch/{uuid.uuid4()}"
        )
        assert not fs.exists(path)
        fs.touch(path)
        assert fs.exists(path)
        assert fs.size(path) == 0

        with fs.open(path, "wb") as f:
            f.write(b"data")
        assert fs.size(path) == 4
        fs.touch(path, truncate=True)
        assert fs.size(path) == 0

        with fs.open(path, "wb") as f:
            f.write(b"data")
        assert fs.size(path) == 4
        with pytest.raises(ValueError, match="Cannot touch"):
            fs.touch(path, truncate=False)
        assert fs.size(path) == 4

    @pytest.mark.parametrize(
        ("base", "exp"),
        [
            (1, 2**10),  # < block size (5 MiB): single PutObject
            (6, 2**20),  # > block size (5 MiB): parallel multipart upload
        ],
    )
    def test_pipe_cat(self, fs, base, exp):
        data = b"a" * (base * exp)
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_pipe_file/{uuid.uuid4()}"
        )
        fs.pipe(path, data)
        assert fs.cat(path) == data

    def test_exclusive_create(self, fs, tmp_path):
        # GH-972: "xb" and put_file(mode="create") used to replace an
        # existing object.
        prefix = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_exclusive_create/{uuid.uuid4()}"
        )
        path = f"{prefix}/existing"
        with fs.open(path, "xb") as f:
            f.write(b"old")
        lpath = tmp_path / "data"
        lpath.write_bytes(b"new")
        with pytest.raises(FileExistsError):
            fs.open(path, "xb")
        with pytest.raises(FileExistsError):
            fs.put_file(str(lpath), path, mode="create")
        assert fs.cat(path) == b"old"

        # S3 rejects the conditional write of an object created after the
        # file was opened.
        path = f"{prefix}/created_since"
        f = fs.open(path, "xb")
        f.write(b"new")
        fs.pipe_file(path, b"old")
        with pytest.raises(FileExistsError):
            f.close()
        assert fs.cat(path) == b"old"

    def test_pipe_file_create_mode_and_kwargs(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_pipe_file_create/{uuid.uuid4()}"
        )
        data = b"0123456789"
        fs.pipe_file(path, data, ContentType="text/plain")
        assert fs.cat(path) == data
        assert fs.metadata(path).content_type == "text/plain"

        with pytest.raises(FileExistsError):
            fs.pipe_file(path, data, mode="create")

    def test_pipe_file_transaction(self, fs):
        # Inside an fsspec transaction the write is deferred to the commit.
        data = b"0123456789"
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_pipe_file_transaction/{uuid.uuid4()}"
        )
        with fs.transaction:
            fs.pipe_file(path, data)
        assert fs.cat(path) == data

        # Raising inside the transaction must leave no object behind.
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_pipe_file_transaction/{uuid.uuid4()}"
        )

        def write_then_fail():
            with fs.transaction:
                fs.pipe_file(path, data)
                raise RuntimeError("rollback")

        with pytest.raises(RuntimeError):
            write_then_fail()
        fs.invalidate_cache(path)
        assert not fs.exists(path)

    def test_cat_ranges(self, fs):
        data = b"1234567890abcdefghijklmnopqrstuvwxyz"
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_cat_ranges/{uuid.uuid4()}"
        )
        fs.pipe(path, data)

        assert fs.cat_file(path) == data
        assert fs.cat_file(path, start=5) == data[5:]
        assert fs.cat_file(path, end=5) == data[:5]
        assert fs.cat_file(path, start=1, end=-1) == data[1:-1]
        assert fs.cat_file(path, start=-5) == data[-5:]

    # Smaller than the block size (5 MiB), so a single request writes the
    # object, as for any other size below the block size.
    @pytest.mark.parametrize(("base", "exp"), [(1, 2**10)])
    def test_put(self, fs, base, exp):
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            data = b"a" * (base * exp)
            tmp.write(data)
            tmp.flush()

            # put
            rpath = (
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_put/{uuid.uuid4()}"
            )
            fs.put(lpath=tmp.name, rpath=rpath)
            tmp.seek(0)
            assert fs.cat(rpath) == tmp.read()

    # Smaller than the block size (5 MiB), so a single request writes the
    # object, as for any other size below the block size.
    @pytest.mark.parametrize(("base", "exp"), [(1, 2**10)])
    def test_put_with_callback(self, fs, base, exp):
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            data = b"a" * (base * exp)
            tmp.write(data)
            tmp.flush()

            # put_file
            rpath = (
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_put_with_callback/{uuid.uuid4()}"
            )
            callback = Callback()
            fs.put_file(lpath=tmp.name, rpath=rpath, callback=callback)
            tmp.seek(0)
            assert fs.cat(rpath) == tmp.read()
            assert callback.size == os.stat(tmp.name).st_size
            assert callback.value == callback.size

    # Smaller than the block size (5 MiB), so a single request writes the
    # object, as for any other size below the block size.
    @pytest.mark.parametrize(("base", "exp"), [(1, 2**10)])
    def test_upload_cp_file(self, fs, base, exp):
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            data = b"a" * (base * exp)
            tmp.write(data)
            tmp.flush()

            rpath = (
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_upload_copy_file/{uuid.uuid4()}"
            )
            fs.upload(lpath=tmp.name, rpath=rpath)

            rpath_copy = (
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_put_file_copy_file/{uuid.uuid4()}"
            )
            fs.cp_file(path1=rpath, path2=rpath_copy)
            tmp.seek(0)
            assert fs.cat(rpath_copy) == tmp.read()
            assert fs.cat(rpath_copy) == fs.cat(rpath)

    @pytest.mark.skipif(
        os.getenv("AWS_ATHENA_S3_VERSIONING_TESTS") != "1",
        reason="Set AWS_ATHENA_S3_VERSIONING_TESTS=1 to create versioning test buckets.",
    )
    @pytest.mark.parametrize(
        "status",
        [
            pytest.param(None, id="sync-None"),
            pytest.param("Enabled", id="sync-Enabled"),
            pytest.param("Suspended", id="sync-Suspended"),
        ],
    )
    def test_move_null_version_onto_key(self, fs, versioning_buckets, status):
        client, buckets = versioning_buckets
        bucket = buckets[status]
        key = "sync"
        path = f"s3://{bucket}/{key}"
        before = [
            v
            for v in client.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]
            if v["Key"] == key
        ]
        assert any(v["VersionId"] == "null" for v in before)
        if status:
            assert not next(v for v in before if v["VersionId"] == "null")["IsLatest"]

        fs.mv(f"{path}?versionId=null", path)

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

    def test_move(self, fs):
        path1 = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_move/{uuid.uuid4()}"
        )
        path2 = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_move/{uuid.uuid4()}"
        )
        data = b"a"
        fs.pipe(path1, data)
        fs.move(path1, path2)
        assert fs.cat(path2) == data
        assert not fs.exists(path1)

    @pytest.mark.parametrize(
        ("files", "path1", "path2", "expected", "kwargs"),
        [
            # GH-974: the directory entries used to make mv() fail.
            (
                ["src/a", "src/sub/b"],
                "src",
                "dst",
                {"dst/a": "src/a", "dst/sub/b": "src/sub/b"},
                {},
            ),
            # GH-1008: mv() removed the source by expanding it again, which
            # also removed the copies made under it.
            (
                ["src/a", "src/sub/b"],
                "src",
                "src/archive",
                {"src/archive/a": "src/a", "src/archive/sub/b": "src/sub/b"},
                {},
            ),
            (
                ["src/a", "src/b"],
                "src/*",
                "src/archive/",
                {"src/archive/a": "src/a", "src/archive/b": "src/b"},
                {},
            ),
            # Files whose destination is the file itself are kept.
            (
                ["data/x.csv", "data/y.csv"],
                "data/*.csv",
                "data/",
                {"data/x.csv": "data/x.csv", "data/y.csv": "data/y.csv"},
                {},
            ),
            # Files below maxdepth are neither copied nor deleted.
            (
                ["src/a", "src/sub/b"],
                "src",
                "dst/",
                {"dst/a": "src/a", "src/sub/b": "src/sub/b"},
                {"maxdepth": 1},
            ),
        ],
    )
    def test_move_recursive(self, fs, files, path1, path2, expected, kwargs):
        base = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_move_recursive/{uuid.uuid4()}"
        )
        for f in files:
            fs.pipe(f"{base}/{f}", f.encode())
        fs.mv(f"{base}/{path1}", f"{base}/{path2}", recursive=True, **kwargs)
        fs.invalidate_cache(base)
        prefix = f"{fs._strip_protocol(base)}/"
        assert {p.removeprefix(prefix): fs.cat(p).decode() for p in fs.find(base)} == expected

    def test_get_recursive(self, fs, tmp_path):
        # GH-974: the directory entries used to be written as empty files.
        base = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_get_recursive/{uuid.uuid4()}"
        )
        fs.pipe(f"{base}/a", b"a")
        fs.pipe(f"{base}/sub/b", b"b")
        fs.get(base, str(tmp_path / "out"), recursive=True)
        assert (tmp_path / "out" / "a").read_bytes() == b"a"
        assert (tmp_path / "out" / "sub" / "b").read_bytes() == b"b"

    def test_get_file(self, fs):
        with tempfile.TemporaryDirectory() as tmp:
            rpath = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}"
            lpath = Path(f"{tmp}/{uuid.uuid4()}")
            callback = Callback()
            fs.get_file(rpath=rpath, lpath=str(lpath), callback=callback)

            assert lpath.open("rb").read() == fs.cat(rpath)
            assert callback.size == os.stat(lpath).st_size
            assert callback.value == callback.size

    def test_checksum(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_checksum/{uuid.uuid4()}"
        )
        s3_path = S3Path.parse(path)

        fs.pipe_file(path, b"foo")
        checksum = fs.checksum(path)
        fs.ls(path)  # caching
        fs.core.put_object(s3_path, b"bar")
        assert checksum == fs.checksum(path)
        assert checksum != fs.checksum(path, refresh=True)

        fs.pipe_file(path, b"foo")
        checksum = fs.checksum(path)
        fs.ls(path)  # caching
        fs.core.delete_object(s3_path)
        assert checksum == fs.checksum(path)
        with pytest.raises(FileNotFoundError):
            fs.checksum(path, refresh=True)

    def test_sign(self, fs):
        path = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}"
        requested = time.time()
        url = fs.sign(path, expiration=100)
        signed = time.time()
        parsed = urllib.parse.urlparse(url)
        query = urllib.parse.parse_qs(parsed.query)
        with urllib.request.urlopen(url, timeout=60) as r:
            data = r.read()

        assert "https" in url
        # The URL expires the given number of seconds after it was signed, in
        # the fields of the client's signature version.
        if "X-Amz-Expires" in query:
            assert query["X-Amz-Expires"] == ["100"]
        else:
            assert int(requested) + 100 <= int(query["Expires"][0]) <= signed + 100
        assert data == b"0123456789"

    def test_mkdir_and_rmdir(self, fs):
        # The bucket already exists; raised regardless of the flags.
        with pytest.raises(FileExistsError):
            fs.mkdir(f"s3://{ENV.s3_staging_bucket}")
        # exist_ok suppresses the error.
        fs.makedirs(f"s3://{ENV.s3_staging_bucket}", exist_ok=True)
        with pytest.raises(FileExistsError):
            fs.makedirs(f"s3://{ENV.s3_staging_bucket}", exist_ok=False)
        # Creating a key prefix under an existing bucket requires no operation.
        fs.mkdir(
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_mkdir/{uuid.uuid4()}"
        )

        # Bucket creation/deletion are disabled by default.
        nonexistent = f"s3://pyathena-test-{uuid.uuid4()}"
        with pytest.raises(PermissionError, match="Bucket creation is disabled"):
            fs.mkdir(nonexistent)
        with pytest.raises(PermissionError, match="Bucket deletion is disabled"):
            fs.rmdir(f"s3://{ENV.s3_staging_bucket}")
        # The bucket does not exist, and it is not requested to be created.
        with pytest.raises(FileNotFoundError):
            fs.mkdir(f"{nonexistent}/dir", create_parents=False)

        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_rmdir/{uuid.uuid4()}"
        )
        fs.pipe(path, b"data")
        # Only bucket paths can be removed.
        with pytest.raises(FileExistsError):
            fs.rmdir(path)
        with pytest.raises(FileNotFoundError):
            fs.rmdir(f"{path}/nonexistent")

    def test_metadata_getxattr_setxattr(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_metadata/{uuid.uuid4()}"
        )
        data = b"0123456789"
        fs.pipe(path, data, ContentType="text/csv", CacheControl="max-age=60")
        assert fs.metadata(path) == {}

        # The keys are stored as-is; hyphenated names can be passed by
        # unpacking a dictionary.
        fs.setxattr(path, attr1="value1", **{"attr-2": "value2"})
        assert fs.metadata(path) == {"attr1": "value1", "attr-2": "value2"}
        # GH-975: the system-defined metadata is kept.
        assert fs.metadata(path).content_type == "text/csv"
        assert fs.metadata(path).cache_control == "max-age=60"
        assert fs.getxattr(path, "attr1") == "value1"
        assert fs.getxattr(path, "attr-2") == "value2"
        assert fs.getxattr(path, "missing") is None

        # Setting a field to None deletes it, and the content is preserved.
        fs.setxattr(path, attr3="value3", **{"attr-2": None})
        assert fs.metadata(path) == {"attr1": "value1", "attr3": "value3"}
        assert fs.cat(path) == data

        # copy_kwargs are passed to the underlying CopyObject API. The system
        # metadata is exposed as typed properties on the returned S3Metadata,
        # and the user-defined metadata through its mapping interface.
        fs.setxattr(path, copy_kwargs={"ContentType": "text/plain"}, attr4="value4")
        metadata = fs.metadata(path)
        assert metadata.content_type == "text/plain"
        assert metadata["attr4"] == "value4"
        assert metadata.user_metadata == {"attr1": "value1", "attr3": "value3", "attr4": "value4"}
        assert metadata.content_length == len(data)
        assert metadata.etag
        assert fs.getxattr(path, "attr4") == "value4"

        with pytest.raises(FileNotFoundError):
            fs.metadata(
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_metadata/nonexistent-{uuid.uuid4()}"
            )
        with pytest.raises(ValueError, match="Cannot get metadata"):
            fs.metadata(f"s3://{ENV.s3_staging_bucket}")
        with pytest.raises(ValueError, match="Cannot set metadata"):
            fs.setxattr(f"s3://{ENV.s3_staging_bucket}", attr1="value1")

    @staticmethod
    def _stubbed_fs():
        return S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )

    def test_setxattr_omits_unset_system_metadata(self):
        # S3 omits StorageClass for STANDARD objects; unset headers are not sent.
        fs = self._stubbed_fs()
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object", {"ContentLength": 1}, {"Bucket": "bucket", "Key": "key"}
            )
            stubber.add_response(
                "copy_object",
                {},
                {
                    "CopySource": {"Bucket": "bucket", "Key": "key"},
                    "Bucket": "bucket",
                    "Key": "key",
                    "Metadata": {"a": "1"},
                    "MetadataDirective": "REPLACE",
                    "StorageClass": "STANDARD",
                },
            )
            fs.setxattr("s3://bucket/key", a="1")
            stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        "path",
        ["s3://bucket/key?versionId=OLD", "s3://bucket/key?version_id=OLD"],
    )
    def test_setxattr_version_path(self, path):
        # GH-975: copying a version onto the key would replace the current
        # object with it, so a version path is rejected without requests.
        fs = self._stubbed_fs()
        with (
            Stubber(fs.core.client),
            pytest.raises(ValueError, match="Cannot set metadata of a version"),
        ):
            fs.setxattr(path, a="1")

    COPY_SOURCE_SSE_C = {
        "CopySourceSSECustomerAlgorithm": "AES256",
        "CopySourceSSECustomerKey": "k" * 32,
    }
    SOURCE_SSE_C = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}

    @pytest.mark.parametrize(
        ("copy_params", "lookup_params"),
        [
            (COPY_SOURCE_SSE_C, SOURCE_SSE_C),
            (
                {"RequestPayer": "requester", "ExpectedSourceBucketOwner": "111111111111"},
                {"RequestPayer": "requester", "ExpectedBucketOwner": "111111111111"},
            ),
        ],
    )
    def test_cp_file_source_lookup_params(self, copy_params, lookup_params):
        # GH-1333: the source is looked up with the parameters that
        # authorize the access to it; S3 answers 400 to a HeadObject of an
        # SSE-C object without its key, and 403 to one of a requester-pays
        # object without RequestPayer.
        fs = self._stubbed_fs()
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object",
                {"ContentLength": 1},
                {"Bucket": "bucket", "Key": "src", **lookup_params},
            )
            stubber.add_response(
                "copy_object",
                {},
                {
                    "CopySource": {"Bucket": "bucket", "Key": "src"},
                    "Bucket": "bucket",
                    "Key": "dst",
                    **copy_params,
                },
            )
            fs.cp_file("s3://bucket/src", "s3://bucket/dst", **copy_params)
            stubber.assert_no_pending_responses()

    def test_mv_source_lookup_and_delete_params(self):
        # GH-1333: see stub_move_with_source_params.
        fs = self._stubbed_fs()
        with Stubber(fs.core.client) as stubber:
            stub_move_with_source_params(stubber)
            # One copy at a time, in the order of the stubbed responses.
            fs.mv(
                ["s3://bucket/a", "s3://bucket/a/x"],
                ["s3://bucket/c", "s3://bucket/c"],
                batch_size=1,
                **MOVE_SOURCE_PARAMS,
            )
            stubber.assert_no_pending_responses()

    def test_setxattr_source_lookup_params(self):
        # GH-1333: the object is looked up with the source's SSE-C parameters
        # of the copy, which S3 requires to read an SSE-C object.
        fs = self._stubbed_fs()
        copy_kwargs = {**self.COPY_SOURCE_SSE_C, **self.SOURCE_SSE_C}
        with Stubber(fs.core.client) as stubber:
            stubber.add_response(
                "head_object",
                {"ContentLength": 1},
                {"Bucket": "bucket", "Key": "key", **self.SOURCE_SSE_C},
            )
            stubber.add_response(
                "copy_object",
                {},
                {
                    "CopySource": {"Bucket": "bucket", "Key": "key"},
                    "Bucket": "bucket",
                    "Key": "key",
                    "Metadata": {"a": "1"},
                    "MetadataDirective": "REPLACE",
                    "StorageClass": "STANDARD",
                    **copy_kwargs,
                },
            )
            fs.setxattr("s3://bucket/key", copy_kwargs=copy_kwargs, a="1")
            stubber.assert_no_pending_responses()

    def test_get_and_put_tags(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_tags/{uuid.uuid4()}"
        )
        fs.pipe(path, b"data")
        assert fs.get_tags(path) == {}

        fs.put_tags(path, {"tag1": "value1", "tag2": "old"})
        assert fs.get_tags(path) == {"tag1": "value1", "tag2": "old"}

        # Merge mode keeps the existing tags and replaces those given.
        fs.put_tags(path, {"tag2": "value2", "tag3": "value3"}, mode="m")
        assert fs.get_tags(path) == {"tag1": "value1", "tag2": "value2", "tag3": "value3"}

        # Overwrite mode replaces the existing tags.
        fs.put_tags(path, {"tag4": "value4"}, mode="o")
        assert fs.get_tags(path) == {"tag4": "value4"}

        with pytest.raises(ValueError, match="Mode must be"):
            fs.put_tags(path, {"tag5": "value5"}, mode="x")

    def test_chmod_validation(self):
        # Canned ACLs are validated before any API call; applying ACLs is
        # not integration-tested because the test bucket has ACLs disabled.
        fs = self._make_fs()
        fs.core.call.side_effect = AssertionError("No request is expected.")
        with pytest.raises(ValueError, match="ACL not in"):
            fs.chmod("s3://bucket/key", "invalid-acl")
        with pytest.raises(ValueError, match="ACL not in"):
            # A valid object ACL that is not valid for buckets.
            fs.chmod("s3://bucket", "bucket-owner-full-control")
        with pytest.raises(ValueError, match="ACL not in"):
            # A recursive call must validate before applying any ACL.
            fs.chmod("s3://bucket", "bucket-owner-full-control", recursive=True)

    @pytest.mark.usefixtures("aws_test_schema")
    def test_error_translation_permission_error(self):
        # Unsigned access to a private object: 403 -> PermissionError.
        anon_fs = S3FileSystem(anon=True, skip_instance_cache=True)
        with pytest.raises(PermissionError):
            anon_fs.info(f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}")

    @pytest.mark.parametrize(
        ("algorithm", "checksum_type"),
        [(None, None), ("SHA256", "COMPOSITE"), ("CRC32", "FULL_OBJECT")],
    )
    def test_list_and_clear_multipart_uploads(self, fs, algorithm, checksum_type):
        # Scope the list/clear to a unique prefix so that parallel test
        # workers' in-flight multipart uploads in the shared bucket are
        # not aborted.
        bucket = ENV.s3_staging_bucket
        prefix = (
            f"{ENV.s3_staging_key}{ENV.schema}/filesystem/test_multipart_uploads/{uuid.uuid4()}"
        )
        prefix_path = f"s3://{bucket}/{prefix}"
        key = f"{prefix}/file"
        kwargs = (
            {"ChecksumAlgorithm": algorithm, "ChecksumType": checksum_type} if algorithm else {}
        )
        upload = fs.core.create_multipart_upload(S3Path(bucket, key), **kwargs)
        # A sibling key that starts with the same characters as the prefix.
        sibling = fs.core.create_multipart_upload(S3Path(bucket, f"{prefix}2/file"))
        try:
            uploads = fs.list_multipart_uploads(prefix_path)
            listed = next((u for u in uploads if u.upload_id == upload.upload_id), None)
            assert listed
            assert listed.bucket == bucket
            assert listed.key == key
            assert listed.initiated
            assert listed.checksum_algorithm == upload.checksum_algorithm
            assert listed.checksum_type == upload.checksum_type
            assert not any(u.upload_id == sibling.upload_id for u in uploads)

            fs.clear_multipart_uploads(prefix_path)
            uploads = fs.list_multipart_uploads(prefix_path)
            assert not any(u.upload_id == upload.upload_id for u in uploads)
            uploads = fs.list_multipart_uploads(f"{prefix_path}2")
            assert any(u.upload_id == sibling.upload_id for u in uploads)
        finally:
            fs.clear_multipart_uploads(prefix_path)
            fs.clear_multipart_uploads(f"{prefix_path}2")

    def test_object_version_info(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_object_version_info/{uuid.uuid4()}"
        )
        fs.pipe(path, b"data")
        # A sibling key that starts with the same characters as the path.
        fs.pipe(f"{path}.bak", b"backup")

        versions = fs.object_version_info(path)
        assert len(versions) == 1
        version = versions[0]
        s3_path = S3Path.parse(path)
        assert version.bucket == s3_path.bucket
        assert version.key == s3_path.key
        assert version.name == s3_path.name
        assert version.is_latest
        assert not version.is_delete_marker
        assert version.size == 4
        # An unversioned bucket reports the "null" version.
        assert version.version_id

    def test_read_version_id(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_read_version_id/{uuid.uuid4()}"
        )
        data = b"0123456789"
        fs.pipe(path, data)
        # An unversioned bucket reports the "null" version, which can be
        # read explicitly.
        version_id = fs.object_version_info(path)[0].version_id

        assert fs.cat_file(path, version_id=version_id) == data
        assert fs.cat_file(path, start=2, end=5, version_id=version_id) == data[2:5]
        with fs.open(path, "rb", version_id=version_id) as f:
            assert f.read() == data
        # The version reaches S3, which rejects an unknown one.
        with pytest.raises(OSError, match="Invalid version id"):
            fs.cat_file(path, version_id="invalid")

    @pytest.mark.parametrize("fs", [{"version_aware": True}], indirect=True)
    def test_version_aware_read(self, fs):
        # On an unversioned bucket, the version-aware mode is a no-op for
        # reads: HeadObject returns no version to pin.
        path = f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}"
        with fs.open(path, "rb") as f:
            assert f.read() == b"0123456789"

    def test_read_null_version(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_read_null_version/{uuid.uuid4()}"
        )
        # An unversioned bucket stores each object as the "null" version,
        # which an overwrite replaces.
        for data in (b"1", b"22"):
            fs.pipe(path, data)
            for _ in range(2):
                with fs.open(f"{path}?versionId=null", "rb") as f:
                    assert f.read() == data

    def test_question_mark_keys_and_null_version(self, fs, tmp_path):
        # GH-979: keys containing "?" can be written, listed, read and
        # deleted, and a version path, here the "null" version of an
        # unversioned bucket, is copied and downloaded under its key.
        base = (
            f"{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_question_mark_keys/{uuid.uuid4()}"
        )
        fs.pipe(f"s3://{base}/what?.txt", b"1")
        assert fs.ls(f"s3://{base}") == [f"{base}/what?.txt"]
        assert fs.info(f"s3://{base}/what?.txt")["size"] == 1
        assert fs.cat(f"s3://{base}/what?.txt") == b"1"

        fs.copy(f"s3://{base}/what?.txt?versionId=null", f"s3://{base}/copy/")
        assert fs.cat(f"s3://{base}/copy/what?.txt") == b"1"
        fs.get(f"s3://{base}/what?.txt?versionId=null", f"{tmp_path}/")
        assert (tmp_path / "what?.txt").read_bytes() == b"1"

        fs.rm(f"s3://{base}", recursive=True)
        assert not fs.exists(f"s3://{base}/what?.txt")
        assert not fs.exists(f"s3://{base}/copy/what?.txt")

    def test_file_url_metadata_getxattr_setxattr(self, fs):
        path = (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/test_file_helpers/{uuid.uuid4()}"
        )
        data = b"0123456789"
        fs.pipe(path, data)
        fs.setxattr(path, attr1="value1")

        with fs.open(path, "rb") as f:
            assert f.metadata() == {"attr1": "value1"}
            assert f.getxattr("attr1") == "value1"
            url = f.url(expiration=100)
            with urllib.request.urlopen(url) as r:
                assert r.read() == data

        with fs.open(path, "wb") as f:
            with pytest.raises(NotImplementedError):
                f.setxattr(attr2="value2")
            f.write(data)

    @pytest.mark.usefixtures("aws_test_schema")
    def test_pandas_read_csv(self):
        import pandas

        df = pandas.read_csv(
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_filesystem_test_file_key}",
            header=None,
            names=["col"],
        )
        assert [(row["col"],) for _, row in df.iterrows()] == [(123456789,)]

    @pytest.mark.parametrize(
        "line_count",
        [
            # TODO: Comment out some test cases because of the high cost of AWS for testing.
            1 * 2**20,  # Generates files of about 2 MB.
            # (2 * (2**20),),  # 4MB
            # (3 * (2**20),),  # 6MB
            # (4 * (2**20),),  # 8MB
            # (5 * (2**20),),  # 10MB
            # (6 * (2**20),),  # 12MB
        ],
    )
    @pytest.mark.usefixtures("aws_test_schema")
    def test_pandas_write_csv(self, line_count):
        import pandas

        with tempfile.NamedTemporaryFile("w+t") as tmp:
            tmp.write("col1")
            tmp.write("\n")
            for _ in range(line_count):
                tmp.write("a")
                tmp.write("\n")
            tmp.flush()

            tmp.seek(0)
            df = pandas.read_csv(tmp.name)
            path = (
                f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
                f"filesystem/test_pandas_write_csv/{uuid.uuid4()}.csv"
            )
            df.to_csv(path, index=False)

            actual = pandas.read_csv(path)
            pandas.testing.assert_frame_equal(actual, df)


@pytest.mark.skipif(
    not ENV.emulator, reason="Large objects cost money on AWS; run `just test emulator`."
)
class TestS3FileSystemLargeObject:
    """Multipart uploads and objects over 5 GiB, on AWS Emulator only (GH-1759).

    The emulator refuses request bodies over 16 MiB and keeps about 1 GiB of
    uploaded data, which server-side copies do not count toward.
    """

    # Larger than one CopyObject or UploadPartCopy can copy (5 GiB).
    LARGE_SIZE = 5 * 2**30 + 2**20

    @pytest.fixture(params=[S3FileSystem, AioS3FileSystem])
    def fs(self, request, aws_test_schema):
        with contextlib.closing(connect()) as conn:
            yield s3_filesystem(conn, request.param, skip_instance_cache=True)

    @pytest.fixture
    def path(self):
        return (
            f"s3://{ENV.s3_staging_bucket}/{ENV.s3_staging_key}{ENV.schema}/"
            f"filesystem/large_object/{uuid.uuid4()}"
        )

    @pytest.fixture(scope="class")
    def large_object(self, aws_test_schema):
        """Compose an object of ``LARGE_SIZE`` bytes from copies of one upload.

        Each MiB of the upload starts with its index, and the last MiB of the
        object is ``T``.
        The upload is small because every pytest-xdist worker makes its own,
        and together they must fit in the emulator.

        Returns:
            The object's path.
        """
        client = boto3.client("s3")
        bucket = ENV.s3_staging_bucket
        prefix = f"{ENV.s3_staging_key}{ENV.schema}/filesystem/large_object"
        seed, key = f"{prefix}/seed", f"{prefix}/source"
        fs = S3FileSystem(skip_instance_cache=True)
        fs.pipe_file(
            f"s3://{bucket}/{seed}",
            b"".join(i.to_bytes(8, "big").ljust(2**20, b"\0") for i in range(32)),
        )
        upload_id = client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
        upload = {"Bucket": bucket, "Key": key, "UploadId": upload_id}
        etags = [
            client.upload_part_copy(
                **upload, PartNumber=number, CopySource={"Bucket": bucket, "Key": seed}
            )["CopyPartResult"]["ETag"]
            for number in range(1, 161)
        ]
        etags.append(client.upload_part(**upload, PartNumber=161, Body=b"T" * 2**20)["ETag"])
        client.complete_multipart_upload(
            **upload,
            MultipartUpload={
                "Parts": [{"PartNumber": i, "ETag": etag} for i, etag in enumerate(etags, 1)]
            },
        )
        return f"s3://{bucket}/{key}"

    def _assert_large_object(self, fs, path, tail=b""):
        fs.invalidate_cache()
        assert fs.info(path)["size"] == self.LARGE_SIZE + len(tail)
        # The first and last MiB of a seed, and those around the middle and
        # the 5 GiB boundary, where the parts of a copy can meet.
        for index in (0, 31, 32, 2559, 2560, 2561, 5119):
            offset = index * 2**20
            assert fs.cat_file(path, start=offset, end=offset + 8) == (index % 32).to_bytes(
                8, "big"
            )
        offset = 5 * 2**30
        assert fs.cat_file(path, start=offset - 4, end=offset + 4) == b"\0" * 4 + b"T" * 4
        assert fs.cat_file(path, start=self.LARGE_SIZE - 4) == b"T" * 4 + tail

    def test_put_file_parts(self, fs, path, tmp_path):
        block_size = 8 * 2**20
        data = os.urandom(16 * block_size + 6 * 2**20)
        source, destination = tmp_path / "source", tmp_path / "destination"
        source.write_bytes(data)

        fs.put_file(str(source), path, block_size=block_size)

        client = boto3.client("s3")
        s3_path = S3Path.parse(path)
        for number in range(1, 18):
            part = client.get_object(Bucket=s3_path.bucket, Key=s3_path.key, PartNumber=number)
            assert part["PartsCount"] == 17
            with part["Body"] as body:
                assert body.read() == data[(number - 1) * block_size : number * block_size]
        assert not fs.list_multipart_uploads(path)
        fs.get_file(path, str(destination))
        assert destination.read_bytes() == data

    def test_cp_file(self, fs, path, large_object):
        fs.cp_file(large_object, path)
        self._assert_large_object(fs, path)
        assert not fs.list_multipart_uploads(path)

    def test_mv(self, fs, path, large_object):
        source = f"{path}-source"
        fs.cp_file(large_object, source)
        fs.mv(source, path)
        self._assert_large_object(fs, path)
        assert not fs.exists(source)

    @pytest.mark.parametrize("fs", [S3FileSystem], indirect=True)
    def test_append(self, fs, path, large_object):
        fs.cp_file(large_object, path)
        with fs.open(path, "ab") as f:
            f.write(b"appended")
        self._assert_large_object(fs, path, tail=b"appended")

    @pytest.mark.parametrize("fs", [AioS3FileSystem], indirect=True)
    async def test_open_async_append(self, fs, path, large_object):
        fs.cp_file(large_object, path)
        async with await fs.open_async(path, "ab") as f:
            await f.write(b"appended")
        self._assert_large_object(fs, path, tail=b"appended")


class TestS3FileTarget:
    @staticmethod
    def _target(size=None):
        # The resolved target of an object of the size in s3://bucket/key.
        return S3FileTarget(
            path="bucket/key",
            bucket="bucket",
            key="key",
            version_id=None,
            request_kwargs={},
            size=size,
        )

    def test_write_session_refuses_a_version(self):
        # GH-1455: a write session of a target that names a version is
        # refused before any request, as a write cannot replace a version.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        target = S3FileTarget(
            path="bucket/key?versionId=v1",
            bucket="bucket",
            key="key",
            version_id="v1",
            request_kwargs={},
        )
        with pytest.raises(ValueError, match="version"):
            target.write_session(
                fs.core,
                mock.MagicMock(),
                block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                max_workers=1,
            )

    @pytest.mark.parametrize(("size", "whole"), [(8, True), (9, False)])
    def test_iter_append_copies(self, size, whole):
        # GH-1455: an appended object of exactly the maximum part size is
        # copied whole, without a range; a larger one is copied in ranges
        # that cover it.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        target = S3FileTarget(
            path="bucket/key",
            bucket="bucket",
            key="key",
            version_id=None,
            request_kwargs={},
            appended=S3Object(
                init={"ContentLength": size},
                type=S3ObjectType.S3_OBJECT_TYPE_FILE,
                bucket="bucket",
                key="key",
            ),
        )
        session = target.write_session(fs.core, mock.MagicMock(), block_size=4, max_workers=1)
        copies = list(target.iter_append_copies(session))
        if whole:
            assert copies == [(1, None)]
        else:
            assert [number for number, _ in copies] == list(range(1, len(copies) + 1))
            assert len(copies) > 1
            ranges = [range_ for _, range_ in copies]
            assert ranges[0][0] == 0
            assert ranges[-1][1] == size
            assert all(a[1] == b[0] for a, b in itertools.pairwise(ranges))

    def test_commit_withdraws_a_reservation_that_it_did_not_take(self):
        # GH-1455: a commit that fails before the session takes the reserved
        # commit, such as on a closed buffer, withdraws the reservation, so
        # that the write fails instead of waiting for a commit that nothing
        # sends.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        target = self._target()
        session = target.write_session(
            fs.core,
            mock.MagicMock(),
            block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
            max_workers=1,
        )
        session.reserve_commit()
        buffer = io.BytesIO(b"data")
        buffer.close()
        with pytest.raises(ValueError, match="closed"):
            target.commit(fs, session, buffer)
        assert session.state is S3WriteState.FAILED

    @pytest.mark.parametrize(
        ("start", "end", "block_size", "max_workers", "size", "ranges"),
        [
            (42, 1337, 999, 1, None, [(42, 1337)]),  # single worker
            (42, 1337, 999, 2, None, [(42, 42 + 999), (42 + 999, 1337)]),  # more workers
            (
                42,
                1337,
                333,
                2,
                None,
                [
                    (42, 42 + 333),
                    (42 + 333, 42 + 666),
                    (42 + 666, 42 + 999),
                    (42 + 999, 1337),
                ],
            ),
            (42, 1337, 1295, 2, None, [(42, 1337)]),  # single block
            (42, 1337, 1296, 2, None, [(42, 1337)]),  # single block
            (42, 1337, 1294, 2, None, [(42, 1336), (1336, 1337)]),  # single block too small
            # The size is an exact multiple of the block size:
            # no empty trailing range is generated.
            (0, 10, 5, 2, None, [(0, 5), (5, 10)]),
            (42, 2632, 1295, 2, None, [(42, 1337), (1337, 2632)]),
            # GH-1517: a block size that is not positive reads one range; the
            # split used to never end with more than one worker.
            (0, 10, 0, 2, None, [(0, 10)]),
            (0, 10, -1, 2, None, [(0, 10)]),
            # Clamped to the size of the object.
            (4, 20, 4, 2, 10, [(4, 8), (8, 10)]),
            (10, 12, 4, 2, 10, []),
            (3, 3, 4, 2, 10, []),
        ],
    )
    def test_read_ranges(self, start, end, block_size, max_workers, size, ranges):
        assert self._target(size).read_ranges(start, end, block_size, max_workers) == ranges

    def test_read_range_stopped_sends_no_request(self):
        # GH-1322 (B2): a range read whose scope has stopped, such as one that
        # waited behind other requests of a stopped batch, sends no GetObject.
        fs = mock.MagicMock()
        stop = threading.Event()
        stop.set()
        with stop_retries_on(stop), pytest.raises(CancelledError):
            self._target(10).read_range(fs, fs.core, (0, 1))
        fs.core.get_object.assert_not_called()


class TestS3File:
    def test_append_to_path_as_it_is(self):
        # GH-1404: a file opened in append mode with an S3Path looks up,
        # reads and writes the key as it is.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"a/x", "a/x?versionId=null"})
        with S3File(fs, S3Path("bucket", "a/x?versionId=null"), "ab") as f:
            f.write(b"bb")
        assert s3_request_targets(requests) == [
            ("get_object", "a/x?versionId=null", None),
            ("head_object", "a/x?versionId=null", None),
            ("put_object", "a/x?versionId=null", None),
        ]

    @pytest.mark.parametrize(
        ("call", "sent"),
        [
            pytest.param(
                lambda f: f.url(),
                [("generate_presigned_url", S3Path("bucket", "a/x?versionId=null"))],
                id="url",
            ),
            pytest.param(
                lambda f: f.metadata(), [("head_object", "a/x?versionId=null")], id="metadata"
            ),
            pytest.param(
                lambda f: f.getxattr("m"), [("head_object", "a/x?versionId=null")], id="getxattr"
            ),
            pytest.param(
                lambda f: f.setxattr(n="2"),
                [("head_object", "a/x?versionId=null"), ("copy_object", "a/x?versionId=null")],
                id="setxattr",
            ),
        ],
    )
    def test_path_methods_address_path_as_it_is(self, call, sent):
        # GH-1404: the methods of a file opened with an S3Path address its
        # bucket, key and version, not its path string, which would name the
        # null version of a/x.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        _, requests = serve_s3_keys(fs, {"a/x", "a/x?versionId=null"})
        with S3File(fs, S3Path("bucket", "a/x?versionId=null"), "rb") as f:
            del requests[:]
            call(f)
        assert [
            (name, request["args"][0] if "args" in request else request.get("Key"))
            for name, request in requests
            if request.get("VersionId") is None and name != "list_objects_v2"
        ] == sent

    @pytest.mark.parametrize("mode", ["wb", "ab"])
    def test_repeated_creation_interrupt(self, mode):
        # GH-1077: an interrupt of the write's wait for the creation of its
        # multipart upload lets the creation finish, and its upload is
        # aborted before the interrupt is re-raised, even if the wait for the
        # creation is interrupted again. GH-1526: that second interrupt is
        # raised once the upload is aborted, after the first.
        fs = self._make_append_fs(b"a" * 6 if mode == "ab" else b"")
        started = threading.Event()
        release = threading.Event()
        upload = fs.core.create_multipart_upload.return_value

        def create(*args, **kwargs):
            started.set()
            assert release.wait(EVENT_TIMEOUT)
            return upload

        fs.core.create_multipart_upload.side_effect = create
        executor = S3ThreadPool(max_workers=1)
        ready = S3WriteSession.ready

        def interrupt_ready(session):
            # The wait of the write for the creation is interrupted.
            waiter = ready(session)

            def interrupt_result(timeout=None):
                assert started.wait(EVENT_TIMEOUT)
                raise KeyboardInterrupt("first interrupt")

            waiter.result = interrupt_result  # type: ignore[method-assign]
            return waiter

        file = S3File(fs, "s3://bucket/key.txt", mode=mode, block_size=4, executor=executor)
        closed_at_recovery = []

        def interrupt_recovery(futures):
            # The wait for the creation, which no public object can
            # interrupt, is interrupted once.
            if not release.is_set():
                closed_at_recovery.append(file.closed and file.buffer is None)
                release.set()
                raise KeyboardInterrupt("second interrupt")
            result = wait(futures, timeout=EVENT_TIMEOUT)
            assert not result.not_done
            return result

        try:
            with (
                mock.patch.object(S3WriteSession, "ready", interrupt_ready),
                mock.patch("pyathena.filesystem.s3_writer.wait", side_effect=interrupt_recovery),
                pytest.raises(KeyboardInterrupt) as info,
            ):
                file.write(b"x" * 8)
        finally:
            release.set()
            executor.shutdown()

        assert closed_at_recovery == [True]
        assert str(info.value) == "second interrupt"
        assert file.closed
        assert file.buffer is None
        assert file.multipart_upload is None
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload,
            Bucket="bucket",
            Key="key.txt",
            UploadId="uploadid",
        )
        file.close()
        # GH-1211: the discarded write is not committed.
        with pytest.raises(S3WriteStateError):
            file.commit()
        fs.core.call.assert_called_once()
        fs.core.upload_part.assert_not_called()
        fs.core.upload_part_copy.assert_not_called()
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()

    def test_creation_cancelled_before_start(self):
        fs = self._make_append_fs(b"")
        executor = mock.MagicMock()

        file = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4, executor=executor)
        ready = S3WriteSession.ready

        def interrupt_ready(session):
            # The creation is never started, and the wait for it is interrupted.
            waiter = ready(session)
            waiter.result = mock.MagicMock(side_effect=KeyboardInterrupt)  # type: ignore[method-assign]
            return waiter

        with (
            mock.patch.object(S3WriteSession, "ready", interrupt_ready),
            pytest.raises(KeyboardInterrupt),
        ):
            file.write(b"x" * 8)

        creation = executor.submit_to.call_args.args[0]
        assert creation.cancelled()
        assert file.closed
        assert file.buffer is None
        assert file.multipart_upload is None
        executor.shutdown.assert_called_once()
        fs.core.create_multipart_upload.assert_not_called()
        fs.core.call.assert_not_called()
        with pytest.raises(S3WriteStateError):
            file.commit()
        fs.core.put_object.assert_not_called()

    @pytest.mark.parametrize("operation", ["creation", "write", "append"])
    def test_part_scheduling_interrupted(self, operation):
        # GH-1118, GH-1120: an interrupt while the creation or a part is being
        # scheduled, after its request started, waits for that request before
        # the upload is aborted. The request was not tracked, so the upload
        # used to be left without an abort, or the part could be stored after
        # the abort.
        fs = self._make_append_fs(b"a" * 6 if operation == "append" else b"")
        events = []
        fs.core.call.side_effect = lambda *args, **kwargs: events.append("abort")
        executor = S3ThreadPool(max_workers=2)
        submit = executor.submit
        submitted = []

        def submit_and_interrupt(fn, *args, **kwargs):
            future = submit(fn, *args, **kwargs)
            submitted.append(future)
            # The creation is submitted first, then the first part.
            if len(submitted) == (1 if operation == "creation" else 2):
                # Interrupted once the request started.
                assert started.wait(EVENT_TIMEOUT)
                raise KeyboardInterrupt
            return future

        executor.submit = submit_and_interrupt  # type: ignore[method-assign]
        mode = "ab" if operation == "append" else "wb"
        file = S3File(fs, "s3://bucket/key.txt", mode=mode, block_size=4, executor=executor)
        if operation == "creation":
            started = threading.Event()
            waited_for = []
            upload = fs.core.create_multipart_upload.return_value
            release = threading.Event()

            def create(*args, **kwargs):
                started.set()
                try:
                    # Running until the file waits for it.
                    waited_for.append(release.wait(EVENT_TIMEOUT))
                finally:
                    events.append("creation ended")
                return upload

            fs.core.create_multipart_upload.side_effect = create

            def wait_for_creation(futures):
                # The wait for the creation; no public object observes it.
                release.set()
                result = wait(futures, timeout=EVENT_TIMEOUT)
                assert not result.not_done
                return result

            waiting = mock.patch(
                "pyathena.filesystem.s3_writer.wait", side_effect=wait_for_creation
            )
            ended = "creation ended"
        else:
            # Appends copy the existing object as the first part.
            part_request = (
                fs.core.upload_part_copy if operation == "append" else fs.core.upload_part
            )
            started, waited_for, part_request.side_effect = self._part_held_until_waited_for(
                file, events
            )
            waiting = contextlib.nullcontext()
            ended = "part 1 ended"

        try:
            with waiting, pytest.raises(KeyboardInterrupt):
                file.write(b"x" * 8)
        finally:
            if operation == "creation":
                release.set()
            executor.shutdown()

        assert waited_for == [True]
        assert events == [ended, "abort"]
        assert file.closed
        assert file.buffer is None
        assert file.multipart_upload is None
        with pytest.raises(S3WriteStateError):
            file.commit()
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()

    def test_creation_failure(self):
        fs = self._make_append_fs(b"")
        fs.core.create_multipart_upload.side_effect = PermissionError("create failed")
        file = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)

        with pytest.raises(PermissionError, match="create failed"):
            file.write(b"x" * 8)

        assert file.closed
        assert file.buffer is None
        assert file.multipart_upload is None
        fs.core.call.assert_not_called()
        with pytest.raises(S3WriteStateError, match="The first failure: PermissionError"):
            file.commit()
        fs.core.put_object.assert_not_called()

    async def test_cancelled_async_write_finishes(self):
        # Cancelling to_thread does not interrupt the buffered writer's thread.
        fs = self._make_append_fs(b"")
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()
        upload = fs.core.create_multipart_upload.return_value

        def create(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return upload

        fs.core.create_multipart_upload.side_effect = create
        file = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="wb",
            block_size=4,
            executor=S3ThreadPool(max_workers=1),
        )

        def write():
            try:
                file._write_and_close(b"x" * 8)
            finally:
                finished.set()

        task = asyncio.create_task(asyncio.to_thread(write))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            release.set()
            assert await asyncio.to_thread(finished.wait, 5)
        fs.core.complete_multipart_upload.assert_called_once()
        fs.core.call.assert_not_called()
        assert file.closed

    @staticmethod
    def _make_mock_fs():
        # A mocked filesystem that selects the request parameters of each
        # operation as the real one does.
        fs = mock.MagicMock(spec=S3FileSystem)
        # A file converts a path string with the entry of the filesystem.
        fs._written_path.side_effect = S3FileSystem._written_path
        fs.core = S3Core(S3_CLIENT)
        # The requests of the core go to a mock, and the uploads whose
        # results the tests build are mocked.
        fs.core.call = mock.MagicMock()
        for name in (
            "put_object",
            "create_multipart_upload",
            "upload_part",
            "upload_part_copy",
            "complete_multipart_upload",
        ):
            setattr(fs.core, name, mock.MagicMock())
        # The requests of a file are sent through a copy of the core with the
        # file's parameters as its request_kwargs (GH-1436), which reach the
        # mocks above and are recorded with those request_kwargs.
        fs.core_requests = record_core_requests(fs.core)
        # The request pool, whose scopes the files take by default.
        fs.max_workers = 4
        fs._request_pool = S3ThreadPool(fs.max_workers)
        fs._create_executor.side_effect = lambda max_workers: _S3PoolScope(
            fs._request_pool, max_workers
        )
        # The defaults that the files take, as those of a filesystem
        # created without arguments.
        fs.default_block_size = S3FileSystem.DEFAULT_BLOCK_SIZE
        fs.default_cache_type = "bytes"
        fs.s3_additional_kwargs = {}
        return fs

    @staticmethod
    def _make_write_file(data: bytes, autocommit: bool, *, block_size=None, executor=None):
        # Build a minimal write-mode S3File without touching AWS, bypassing
        # __init__ which would require a real connection.
        file = S3File.__new__(S3File)
        file.fs = TestS3File._make_mock_fs()
        file.path = "s3://bucket/key.txt"
        file.bucket = "bucket"
        file.key = "key.txt"
        file.s3_additional_kwargs = {}
        file.autocommit = autocommit
        file.blocksize = block_size or S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file.fs.core.MULTIPART_UPLOAD_MAX_PARTS = S3Core.MULTIPART_UPLOAD_MAX_PARTS
        file.append_block = False
        file.buffer = io.BytesIO(data)
        file.loc = len(data)  # tell() returns self.loc
        file.max_workers = S3Core.MULTIPART_UPLOAD_MAX_PARTS
        file._executor = executor or mock.MagicMock()
        if block_size is not None:
            file.fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = block_size
            file.fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 2 * block_size
        file._target = S3FileTarget(
            path=file.path, bucket=file.bucket, key=file.key, version_id=None, request_kwargs={}
        )
        file._session = file._target.write_session(
            file.fs.core, file._executor, block_size=file.blocksize, max_workers=file.max_workers
        )
        return file

    @staticmethod
    def _make_multipart_write_file(data: bytes, autocommit: bool, executor=None):
        # A write-mode S3File set up to take the multipart branch (blocksize <
        # len(data)), whose multipart upload has been created, with the S3
        # requests mocked so no AWS access is needed.
        file = TestS3File._make_write_file(
            data,
            autocommit=autocommit,
            block_size=4,
            executor=executor or S3ThreadPool(max_workers=1),
        )
        file.fs.core.create_multipart_upload.return_value = S3MultipartUpload(
            {"Bucket": "bucket", "Key": "key.txt", "UploadId": "uploadid"}
        )
        file.fs.core.upload_part.side_effect = lambda **kw: SimpleNamespace(
            etag=f'"e{kw["part_number"]}"', part_number=kw["part_number"]
        )
        file._session.start()
        assert file._session.ready().result(5) is None
        return file

    @staticmethod
    def _part_held_until_waited_for(file, events):
        # A part request that runs until the session waits for its requests,
        # such as the abort for the running parts, so that an abort that does
        # not wait for it comes first. It records when it ends, and whether
        # the session waited for it, which the test asserts.
        waiting = threading.Event()

        class SignallingCondition(threading.Condition):
            def wait(self, timeout=None):
                waiting.set()
                return super().wait(timeout)

        # The wait of the session; no public seam observes it.
        file._session._changed = SignallingCondition(file._session._lock)
        started = threading.Event()
        waited_for = []

        def request(**kwargs):
            started.set()
            try:
                waited_for.append(waiting.wait(5))
            finally:
                events.append(f"part {kwargs['part_number']} ended")
            return SimpleNamespace(etag='"e"', part_number=kwargs["part_number"])

        return started, waited_for, request

    @staticmethod
    def _retrying_part(events):
        # A part request that throttles and then waits a minute to retry,
        # unless the abort stops its retries first (GH-1203). It records when
        # it ends.
        operation = ThrottledOperation(operation_name="UploadPart")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=60, max_delay=60))

        def request(**kwargs):
            try:
                return throttled()
            finally:
                events.append(f"part {kwargs['part_number']} ended")

        return operation, request

    @staticmethod
    def _make_append_fs(existing: bytes):
        # A mocked filesystem holding an existing object, with a minimum part
        # size of 4 bytes so that the write and append paths can be exercised
        # with tiny data and no AWS access.
        fs = TestS3File._make_mock_fs()
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 64
        fs.core.MULTIPART_UPLOAD_MAX_PARTS = S3Core.MULTIPART_UPLOAD_MAX_PARTS
        fs._info_entry.return_value = S3Object(
            init={"ContentLength": len(existing)},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key.txt",
        )
        fs.cat_file.return_value = existing
        fs.core.create_multipart_upload.return_value = S3MultipartUpload(
            {"Bucket": "bucket", "Key": "key.txt", "UploadId": "uploadid"}
        )

        def part(**kw):
            return SimpleNamespace(etag=f'"e{kw["part_number"]}"', part_number=kw["part_number"])

        fs.core.upload_part.side_effect = part
        fs.core.upload_part_copy.side_effect = part
        return fs

    def test_append_keeps_a_copy_of_the_object(self):
        # GH-1382: the details of an appending file and the metadata that it
        # sends are copies of the looked up entry, apart from each other.
        fs = self._make_append_fs(b"abc")
        looked_up = fs._info_entry.return_value
        looked_up["metadata"] = {"k": "v"}

        with S3File(fs, "s3://bucket/key.txt", mode="ab", block_size=16) as f:
            f.details["size"] = 999
            f.details["metadata"]["k"] = "details"
            assert f.s3_additional_kwargs["Metadata"] == {"k": "v"}
            f.s3_additional_kwargs["Metadata"]["k"] = "sent"
            assert f.details["metadata"] == {"k": "details"}
            f.write(b"d")
        assert [r["Metadata"] for name, r in fs.core_requests if name == "put_object"] == [
            {"k": "sent"}
        ]
        assert looked_up["size"] == 3
        assert looked_up["metadata"] == {"k": "v"}

    @staticmethod
    def _uploaded_object(fs, existing: bytes) -> bytes:
        # Rebuild the object S3 would store from the mocked upload calls.
        # A part copy without a range copies the whole existing object.
        if fs.core.put_object.called:
            fs.core.create_multipart_upload.assert_not_called()
            return fs.core.put_object.call_args.args[1]
        fs.core.complete_multipart_upload.assert_called_once()
        parts = TestS3File._parts(fs, existing)
        assert [n for n, _ in parts] == list(range(1, len(parts) + 1))
        # The completion lists every uploaded part, in order.
        completed = fs.core.complete_multipart_upload.call_args.args[1]
        assert [part.part_number for part in completed] == [n for n, _ in parts]
        return b"".join(body for _, body in parts)

    @staticmethod
    def _parts(fs, existing: bytes) -> list[tuple[int, bytes]]:
        # The part numbers and bodies of the mocked part uploads and copies,
        # in part order.
        parts = []
        for c in fs.core.upload_part_copy.call_args_list:
            start, end = c.kwargs.get("range_") or (0, len(existing))
            parts.append((c.kwargs["part_number"], existing[start:end]))
        parts += [
            (c.kwargs["part_number"], c.kwargs["body"]) for c in fs.core.upload_part.call_args_list
        ]
        return sorted(parts)

    @pytest.mark.parametrize(
        ("existing", "appended", "multipart", "part_copy"),
        [
            # Smaller than the minimum part size: read into the buffer.
            (b"aa", b"bb", False, False),
            # GH-921: an existing object of at least the minimum part size is
            # copied with UploadPartCopy even when the block size is larger
            # than the whole object.
            (b"a" * 6, b"bb", True, True),
            (b"a" * 6, b"", True, True),
            # An existing object read into the buffer is not copied again
            # when the append crosses the block size.
            (b"aa", b"b" * 16, True, False),
            # GH-951: an existing object larger than the maximum part size is
            # copied in parts within the part size limits. A short remainder
            # used to be copied as its own part, which is not the last one
            # when data is appended.
            (b"a" * 129, b"b", True, True),
        ],
    )
    def test_append(self, existing, appended, multipart, part_copy):
        fs = self._make_append_fs(existing)

        with S3File(fs, "s3://bucket/key.txt", mode="ab", block_size=16) as f:
            f.write(appended)

        assert self._uploaded_object(fs, existing) == existing + appended
        assert fs.core.create_multipart_upload.called is multipart
        assert fs.core.upload_part_copy.called is part_copy
        sizes = [len(body) for _, body in self._parts(fs, existing)]
        assert all(size >= fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE for size in sizes[:-1])
        assert all(size <= fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE for size in sizes)

    @pytest.mark.parametrize(
        "existing",
        [
            # Copied whole with one part copy.
            b"a" * 6,
            # Larger than the maximum part size: copied in ranges.
            b"a" * 129,
        ],
    )
    def test_append_part_copies_pin_object(self, existing):
        # GH-1334: the part copies read the object looked up when the file
        # was opened, on the condition of its ETag and with the parameters
        # that authorize the access to it under the names of the copy
        # source, and their ranges come from its size looked up then, not
        # from another lookup that could see a replaced object.
        fs = self._make_append_fs(existing)
        fs._info_entry.return_value = S3Object(
            init={"ContentLength": len(existing), "ETag": '"e"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key.txt",
        )
        lookup_kwargs = {
            "ExpectedBucketOwner": "111122223333",
            "SSECustomerAlgorithm": "AES256",
            "SSECustomerKey": "k" * 32,
        }

        with S3File(fs, "s3://bucket/key.txt", mode="ab", block_size=16, **lookup_kwargs) as f:
            f.write(b"b")

        assert self._uploaded_object(fs, existing) == existing + b"b"
        fs._info_entry.assert_called_once()
        copies = fs.core.upload_part_copy.call_args_list
        assert copies
        # The ranges cover the object looked up, and nothing beyond it.
        ranges = [
            c.kwargs.get("range_") for c in sorted(copies, key=lambda c: c.kwargs["part_number"])
        ]
        if ranges != [None]:
            assert ranges[0][0] == 0
            assert ranges[-1][1] == len(existing)
            assert all(a[1] == b[0] for a, b in itertools.pairwise(ranges))
        # Each copy is sent with the parameters of the file, which the core
        # adds to the request (GH-1436).
        inherited = [r for name, r in fs.core_requests if name == "upload_part_copy"]
        assert len(inherited) == len(copies)
        for r in inherited:
            assert {
                k: r[k]
                for k in (
                    "CopySourceIfMatch",
                    "ExpectedSourceBucketOwner",
                    "CopySourceSSECustomerAlgorithm",
                    "CopySourceSSECustomerKey",
                )
            } == {
                "CopySourceIfMatch": '"e"',
                "ExpectedSourceBucketOwner": "111122223333",
                "CopySourceSSECustomerAlgorithm": "AES256",
                "CopySourceSSECustomerKey": "k" * 32,
            }

    def test_commit_read_mode(self):
        # GH-1334: as discard() does, commit() does nothing for a file opened
        # for reading; it raised AttributeError.
        fs = self._make_append_fs(b"aa")
        fs.version_aware = False
        with S3File(fs, "s3://bucket/key.txt", mode="rb") as f:
            f.commit()
        fs.core.call.assert_not_called()

    @pytest.mark.parametrize(
        ("writes", "block_size"),
        [
            # GH-942: a single write() that leaves more than two blocks with a
            # short tail in the buffer, followed by more data.
            ([b"a" * 11, b"b"], 4),
            ([b"a" * 9, b"b"], 4),
            ([b"a" * 11], 4),
            ([b"a" * 12, b"b" * 3], 4),
            ([b"a" * 3, b"b" * 10, b"c" * 2, b"d"], 4),
            # A merged tail that reaches the maximum part size is split in half.
            ([b"a" * 127, b"b"], 62),
        ],
    )
    def test_write_part_sizes(self, writes, block_size):
        fs = self._make_append_fs(b"")

        with S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=block_size) as f:
            for data in writes:
                f.write(data)

        assert self._uploaded_object(fs, b"") == b"".join(writes)
        parts = sorted(
            (c.kwargs["part_number"], len(c.kwargs["body"]))
            for c in fs.core.upload_part.call_args_list
        )
        sizes = [size for _, size in parts]
        assert all(size >= fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE for size in sizes[:-1])
        assert all(size <= fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE for size in sizes)

    @staticmethod
    def _write_and_close(f, writes: list[bytes]) -> None:
        with f:
            for data in writes:
                f.write(data)

    @pytest.mark.parametrize(
        ("existing", "mode", "writes"),
        [
            # The data fills the maximum number of parts.
            (b"", "wb", [b"a" * 4] * 3),
            (b"", "wb", [b"a" * 14]),
            # The parts copied from the existing object in an append count
            # toward the maximum.
            (b"a" * 6, "ab", [b"b" * 4] * 2),
        ],
    )
    def test_write_max_parts(self, existing, mode, writes):
        # The parts flushed by the writes reach the maximum, and the final
        # flush when the file is closed finds no more data.
        fs = self._make_append_fs(existing)
        fs.core.MULTIPART_UPLOAD_MAX_PARTS = 3

        f = S3File(fs, "s3://bucket/key.txt", mode=mode, block_size=4)
        self._write_and_close(f, writes)

        assert self._uploaded_object(fs, existing) == existing + b"".join(writes)
        assert fs.core.upload_part_copy.call_count + fs.core.upload_part.call_count == 3

    @pytest.mark.parametrize(
        ("existing", "mode", "writes", "closing"),
        [
            # GH-953: the part after the maximum is not uploaded, whether it is
            # flushed by a write()
            (b"", "wb", [b"a" * 4] * 4, True),
            # or by close(),
            (b"", "wb", [b"a" * 12, b"b" * 3], True),
            # including after the parts copied in an append.
            (b"a" * 6, "ab", [b"b" * 4] * 3, True),
            # A failed write() closes the file without close().
            (b"", "wb", [b"a" * 4] * 4, False),
        ],
    )
    @pytest.mark.parametrize("autocommit", [True, False])
    def test_write_exceeding_max_parts(self, existing, mode, writes, closing, autocommit):
        fs = self._make_append_fs(existing)
        fs.core.MULTIPART_UPLOAD_MAX_PARTS = 3
        executor = S3ThreadPool(max_workers=1)
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode=mode,
            block_size=4,
            autocommit=autocommit,
            executor=executor,
        )

        if closing:
            with pytest.raises(ValueError, match="block_size"):
                self._write_and_close(f, writes)
        else:
            for data in writes[:-1]:
                f.write(data)
            with pytest.raises(ValueError, match="block_size"):
                f.write(writes[-1])

        assert f.closed
        # The executor is shut down, as fsspec does not close a closed file
        # again when it is garbage collected.
        with pytest.raises(RuntimeError):
            executor.submit(lambda: None)
        # The upload is aborted, and committing a deferred write afterwards
        # raises instead of uploading anything.
        if not autocommit:
            with pytest.raises(S3WriteStateError):
                f.commit()
        assert [n for n, _ in self._parts(fs, existing) if n > 3] == []
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()

    @pytest.mark.parametrize(
        ("existing", "mode", "writes"),
        [
            # One part flushed by each write(),
            (b"", "wb", [b"b" * 4] * 6),
            # several parts flushed by one write(),
            (b"", "wb", [b"b" * 24]),
            # and after the part copied in an append, which counts until it
            # finishes.
            (b"a" * 6, "ab", [b"b" * 4] * 6),
        ],
    )
    @pytest.mark.parametrize("max_workers", [1, 2])
    def test_write_parts_in_flight(self, existing, mode, writes, max_workers):
        # GH-1158: a write keeps at most max_workers parts in flight, so that
        # the data of the parts waiting for a worker does not pile up in
        # memory. Every part used to be submitted without waiting.
        fs = self._make_append_fs(existing)
        gates: dict[int, threading.Event] = {}
        respond = fs.core.upload_part.side_effect

        def upload_part(**kwargs):
            # Uploading until the test releases the part.
            assert gates[kwargs["part_number"]].wait(5)
            return respond(**kwargs)

        fs.core.upload_part.side_effect = upload_part
        # More threads than parts, so that only the write limits the parts
        # in flight.
        executor = S3ThreadPool(max_workers=8)
        submit_to = executor.submit_to
        uploads: dict[int, Future] = {}
        in_flight = []

        def record_upload(future, fn, *args, **kwargs):
            if "body" not in kwargs:
                submit_to(future, fn, *args, **kwargs)
                return
            gates[kwargs["part_number"]] = threading.Event()
            uploads[kwargs["part_number"]] = future
            in_flight.append(sum(not upload.done() for upload in uploads.values()))
            submit_to(future, fn, *args, **kwargs)
            if in_flight[-1] >= max_workers:
                # Only the newest part in flight finishes, so a write that
                # waits for an older one times out.
                gates[kwargs["part_number"]].set()

        executor.submit_to = record_upload  # type: ignore[method-assign]
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode=mode,
            block_size=4,
            max_workers=max_workers,
            executor=executor,
        )
        for data in writes:
            f.write(data)
        for gate in gates.values():
            gate.set()
        f.close()

        assert self._uploaded_object(fs, existing) == existing + b"".join(writes)
        # Each part was submitted once fewer than max_workers were in flight.
        assert in_flight == [min(n, max_workers) for n in range(1, len(uploads) + 1)]

    @pytest.mark.parametrize("autocommit", [True, False])
    @pytest.mark.parametrize("max_workers", [1, 2])
    def test_write_failed_part_while_waiting(self, autocommit, max_workers):
        # GH-1173: a part found failed before the write submits another part
        # stops the write with its error and closes the file without
        # committing it, also inside a transaction (autocommit=False). The
        # write used to upload the rest of the data, and the failed parts kept
        # their data until commit().
        fs = self._make_append_fs(b"")
        release = threading.Event()

        def upload_part(**kwargs):
            # Uploading until the writes have filled max_workers parts.
            assert release.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.upload_part.side_effect = upload_part
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="wb",
            block_size=4,
            autocommit=autocommit,
            max_workers=max_workers,
            executor=S3ThreadPool(max_workers=max_workers),
        )
        try:
            for _ in range(max_workers):
                f.write(b"a" * 4)
            release.set()
            with pytest.raises(PermissionError):
                f.write(b"a" * 4)
        finally:
            release.set()

        # Only the parts submitted before the failure were requested.
        assert all(
            c.kwargs["part_number"] <= max_workers for c in fs.core.upload_part.call_args_list
        )
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        assert f.closed
        assert f.buffer is None
        assert f.multipart_upload is None
        assert f.completed_parts == ()
        f.close()
        with pytest.raises(S3WriteStateError):
            f.commit()
        fs.core.call.assert_called_once()
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize("autocommit", [True, False])
    def test_write_failed_part_after_last_wait(self, autocommit):
        # GH-1158: a part that fails after the last write is reported by
        # commit(), which aborts the upload.
        fs = self._make_append_fs(b"")
        respond = fs.core.upload_part.side_effect
        release = threading.Event()

        def upload_part(**kwargs):
            if kwargs["part_number"] == 1:
                # Failing after the last write.
                assert release.wait(5)
                raise RuntimeError("part failed")
            return respond(**kwargs)

        fs.core.upload_part.side_effect = upload_part
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="wb",
            block_size=4,
            autocommit=autocommit,
            max_workers=3,
        )
        try:
            for _ in range(3):
                f.write(b"a" * 4)
        finally:
            release.set()
        if autocommit:
            with pytest.raises(RuntimeError, match="part failed"):
                f.close()
        else:
            f.close()
            with pytest.raises(RuntimeError, match="part failed"):
                f.commit()

        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        fs.core.complete_multipart_upload.assert_not_called()
        assert f.multipart_upload is None

    @pytest.mark.parametrize("max_workers", [1, 2])
    def test_append_failed_part_copy(self, max_workers):
        # GH-1178: a failed part copy of an append stops the write before it
        # uploads another part, whether or not the write waits for the copy.
        # The write used to upload the rest of the data. GH-1211: the part
        # copies count toward max_workers.
        fs = self._make_append_fs(b"a" * 6)
        events = []
        # The part uploaded while the copy is in flight, which runs until the
        # abort stops its retries.
        part, fs.core.upload_part.side_effect = self._retrying_part(events)

        def upload_part_copy(**kwargs):
            if max_workers > 1:
                # Failing once the part is in flight.
                assert part.started.wait(EVENT_TIMEOUT)
            raise PermissionError("Access Denied")

        fs.core.upload_part_copy.side_effect = upload_part_copy
        executor = S3ThreadPool(max_workers=max_workers)
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="ab",
            block_size=4,
            max_workers=max_workers,
            executor=executor,
        )
        try:
            if max_workers > 1:
                # The write uploads a part while the copy is in flight, and
                # the next one waits for the copy or the part to finish.
                f.write(b"b" * 4)
            with pytest.raises(PermissionError):
                f.write(b"b" * 4)
        finally:
            executor.shutdown()

        assert [c.kwargs["part_number"] for c in fs.core.upload_part.call_args_list] == (
            [] if max_workers == 1 else [2]
        )
        assert events == ([] if max_workers == 1 else ["part 2 ended"])
        # The abort stopped the retries of the part.
        assert part.calls == (0 if max_workers == 1 else 1)
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        fs.core.complete_multipart_upload.assert_not_called()
        assert f.closed

    def test_multipart_write_request_parameters(self):
        # GH-946: the parts receive the parameters of the file that they
        # accept, such as RequestPayer and SSE-C, as does the completion.
        fs = self._make_append_fs(b"")
        kwargs = {
            "ContentType": "text/csv",
            "RequestPayer": "requester",
            "SSECustomerAlgorithm": "AES256",
            "SSECustomerKey": "key",
        }

        with S3File(
            fs,
            "s3://bucket/key.txt",
            mode="wb",
            block_size=4,
            s3_additional_kwargs={**kwargs, "ContentType": "text/plain"},
        ) as f:
            # The requests read the parameters of the file when they are sent.
            f.s3_additional_kwargs["ContentType"] = "text/csv"
            f.write(b"x" * 8)

        # GH-1436: each request is sent through a core whose request_kwargs
        # are the parameters of the file, as they are when it is sent; the
        # core adds those that the operation accepts, under the fields of
        # the request.
        fs.core.create_multipart_upload.assert_called_once_with(S3Path("bucket", "key.txt"))
        assert fs.core.upload_part.call_count == 2
        for c in fs.core.upload_part.call_args_list:
            assert {k for k in c.kwargs if k[0].isupper()} == set()
        assert fs.core.complete_multipart_upload.call_args.kwargs == {}
        assert [name for name, _ in fs.core_requests] == [
            "create_multipart_upload",
            "upload_part",
            "upload_part",
            "complete_multipart_upload",
        ]
        assert all(r == kwargs for _, r in fs.core_requests)

    def test_multipart_write_parameters_when_sent(self):
        # GH-1436: a part request takes the parameters of the file as they are
        # when it is sent, also after it waited behind another request.
        fs = self._make_append_fs(b"")
        started = threading.Event()
        release = threading.Event()

        def part(**kw):
            if kw["part_number"] == 1:
                started.set()
                assert release.wait(EVENT_TIMEOUT)
            return SimpleNamespace(etag=f'"e{kw["part_number"]}"', part_number=kw["part_number"])

        fs.core.upload_part.side_effect = part
        # One thread, so that part 2 waits behind part 1.
        executor = S3ThreadPool(max_workers=1)
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="wb",
            block_size=4,
            max_workers=2,
            executor=executor,
            ExpectedBucketOwner="111111111111",
        )
        try:
            # Two parts in flight: part 1 runs, and part 2 waits.
            f.write(b"x" * 8)
            assert started.wait(EVENT_TIMEOUT)
            assert fs.core.upload_part.call_count == 1
            f.s3_additional_kwargs["ExpectedBucketOwner"] = "222222222222"
            release.set()
            f.close()
        finally:
            release.set()
            executor.shutdown()

        assert [
            (name, r["ExpectedBucketOwner"])
            for name, r in fs.core_requests
            if name in ("create_multipart_upload", "upload_part")
        ] == [
            ("create_multipart_upload", "111111111111"),
            ("upload_part", "111111111111"),
            ("upload_part", "222222222222"),
        ]

    def test_download_parameters_per_wave(self):
        # GH-1436: each wave of a download is read with the parameters of the
        # file as they are when it is read.
        fs = self._make_mock_fs()
        fs.version_aware = False
        fs._info_entry.return_value = S3Object(
            init={"ContentLength": 4, "ETag": '"e"'},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key.txt",
        )
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="rb",
            block_size=2,
            max_workers=1,
            ExpectedBucketOwner="111111111111",
        )

        def get_object(path, range_):
            f.s3_additional_kwargs["ExpectedBucketOwner"] = "222222222222"
            return b"a" * (range_[1] - range_[0])

        fs.core.get_object = mock.MagicMock(side_effect=get_object)
        outfile = io.BytesIO()
        # Closed, so that no unclosed file is left to a later collection.
        with f:
            f._download(outfile, Callback())

        assert outfile.getvalue() == b"aaaa"
        assert [
            r["ExpectedBucketOwner"] for name, r in fs.core_requests if name == "get_object"
        ] == [
            "111111111111",
            "222222222222",
        ]

    def test_append_discard(self):
        # Rolling back an append aborts its multipart upload without the
        # existing object's metadata, which AbortMultipartUpload rejects,
        # but with the request parameters it accepts.
        fs = self._make_append_fs(b"a" * 6)
        f = S3File(
            fs,
            "s3://bucket/key.txt",
            mode="ab",
            block_size=16,
            autocommit=False,
            s3_additional_kwargs={"RequestPayer": "requester", "ExpectedBucketOwner": "123"},
        )
        f.write(b"bb")
        f.close()

        f.discard()

        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        # GH-1436: through a core whose request_kwargs are the parameters of
        # the file, of which the core adds those that AbortMultipartUpload
        # accepts, and not the existing object's metadata.
        assert [name for name, _ in fs.core_requests][-1] == "call"
        assert (
            fs.core_requests[-1][1].items()
            >= {
                "RequestPayer": "requester",
                "ExpectedBucketOwner": "123",
            }.items()
        )
        fs.core.complete_multipart_upload.assert_not_called()
        fs.core.put_object.assert_not_called()

    @pytest.mark.parametrize("autocommit", [True, False])
    def test_upload_chunk_small_file(self, autocommit):
        # A file smaller than the block size is uploaded with one PutObject
        # request when it is committed. GH-719: inside a transaction
        # (autocommit=False), the data is kept until commit() runs, instead
        # of an empty object being uploaded.
        fs = self._make_append_fs(b"")
        data = b"hello world"
        f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=16, autocommit=autocommit)
        with f:
            f.write(data)
        if not autocommit:
            fs.core.put_object.assert_not_called()
            f.commit()
        # GH-1211: discarding or committing a committed file again sends no
        # request.
        f.discard()
        f.commit()
        fs.core.put_object.assert_called_once_with(S3Path("bucket", "key.txt"), data)
        fs.core.create_multipart_upload.assert_not_called()
        fs.core.call.assert_not_called()

    def test_upload_chunk_empty_file(self):
        # An intentionally empty file (tell() == 0) is created with a
        # PutObject request without a body.
        file = self._make_write_file(b"", autocommit=True)

        assert file._upload_chunk(final=True) is False
        file.fs.core.put_object.assert_called_once_with(S3Path("bucket", "key.txt"), None)

    @pytest.mark.parametrize("multipart", [False, True])
    def test_discard(self, multipart):
        # Rollback (Transaction.complete(commit=False)) never creates the object:
        # a single small file is a no-op, while a multipart upload is aborted.
        if multipart:
            file = self._make_multipart_write_file(b"x" * 16, autocommit=False)
        else:
            file = self._make_write_file(b"hello world", autocommit=False)
        assert file._upload_chunk(final=True) is False

        file.discard()

        if multipart:
            file.fs.core.call.assert_called_once()
            assert file.fs.core.call.call_args.args[0] == S3_CLIENT.abort_multipart_upload
        else:
            file.fs.core.call.assert_not_called()
        assert file.multipart_upload is None
        assert file.completed_parts == ()
        # GH-1211: a discarded write is not committed afterwards. The buffered
        # data used to be uploaded with PutObject.
        with pytest.raises(S3WriteStateError, match="has been discarded"):
            file.commit()
        file.fs.core.put_object.assert_not_called()
        file.fs.core.complete_multipart_upload.assert_not_called()
        # Discarding again does nothing.
        file.discard()
        assert file.fs.core.call.call_count == int(multipart)

    def test_discard_waits_for_running_parts(self):
        # GH-976: a part that is still uploading when the upload is aborted
        # may be stored after the abort, so the abort waits for it. The
        # parts that have not started are cancelled.
        file = self._make_multipart_write_file(b"x" * 8, autocommit=False)
        events = []
        file.fs.core.call.side_effect = lambda *args, **kwargs: events.append("abort")
        started, waited_for, file.fs.core.upload_part.side_effect = (
            self._part_held_until_waited_for(file, events)
        )
        try:
            # The executor of the file has one thread, so the second part
            # waits for the first one.
            assert file._upload_chunk(final=True) is False
            assert started.wait(EVENT_TIMEOUT)
            file.discard()
        finally:
            file._executor.shutdown()

        assert waited_for == [True]
        assert events == ["part 1 ended", "abort"]
        file.fs.core.upload_part.assert_called_once()

    @pytest.mark.parametrize(
        ("mode", "existing", "writes", "autocommit"),
        [
            pytest.param("wb", b"", [b"ab"], False, id="buffered"),
            # The tail after the first part stays in the buffer until the
            # final flush.
            pytest.param("wb", b"", [b"abcd", b"Z"], False, id="tail"),
            pytest.param("ab", b"a" * 6, [], False, id="append"),
            pytest.param("wb", b"", [b"abcd", b"Z"], True, id="autocommit"),
        ],
    )
    def test_commit_open_file(self, mode, existing, writes, autocommit):
        # GH-1518: commit() of a file that was still open committed what had
        # been uploaded so far: an object opened for appending and committed
        # at once was replaced with an empty object, and the buffered tail of
        # a multipart write was left out. It closes the file first, so that
        # the final flush uploads the rest, and commits all the data once.
        fs = self._make_append_fs(existing)
        file = S3File(fs, "s3://bucket/key.txt", mode=mode, block_size=4, autocommit=autocommit)
        for data in writes:
            file.write(data)

        file.commit()

        assert file.closed
        assert self._uploaded_object(fs, existing) == existing + b"".join(writes)
        # A later close or commit sends nothing.
        file.close()
        file.commit()
        assert fs.core.put_object.call_count + fs.core.complete_multipart_upload.call_count == 1

    def test_failed_put_closes_file(self):
        # GH-1518: as a failed completion does, a failed PutObject closes the
        # file without committing it. The file used to stay open with its
        # buffer, although its write could not be committed again.
        fs = self._make_append_fs(b"")
        fs.core.put_object.side_effect = OSError("put failed")
        file = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4, autocommit=False)
        file.write(b"ab")
        file.flush(force=True)

        with pytest.raises(OSError, match="put failed"):
            file.commit()
        assert file.closed
        assert file.buffer is None
        with pytest.raises(S3WriteStateError):
            file.commit()
        fs.core.put_object.assert_called_once()

    @pytest.mark.parametrize(
        "data", [pytest.param(b"ab", id="buffered"), pytest.param(b"x" * 9, id="multipart")]
    )
    def test_discard_open_file(self, data):
        # GH-1518: discard() left the file open, so that its close, also at the
        # end of a with block, raised S3WriteStateError. It closes the file
        # now, and the close commits nothing.
        fs = self._make_append_fs(b"")
        with S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4) as file:
            file.write(data)
            file.discard()
            assert file.closed
            assert file.buffer is None

        fs.core.put_object.assert_not_called()
        fs.core.complete_multipart_upload.assert_not_called()
        assert [c.args[0] for c in fs.core.call.call_args_list] == [
            S3_CLIENT.abort_multipart_upload
        ] * (len(data) >= 4)
        # The type is the contract; the message is fsspec's.
        with pytest.raises(ValueError):  # noqa: PT011
            file.write(b"y")

    def test_discard_open_file_abort_retry(self):
        # GH-1518: a failed abort of an open file is raised, and the file is
        # closed with its upload kept, so that discarding again retries the
        # abort.
        fs = self._make_append_fs(b"")
        fs.core.call.side_effect = [PermissionError("abort failed"), None]
        file = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)
        file.write(b"x" * 9)

        with pytest.raises(PermissionError, match="abort failed"):
            file.discard()
        assert file.closed
        assert file.multipart_upload is not None
        file.discard()

        assert [c.args[0] for c in fs.core.call.call_args_list] == [
            S3_CLIENT.abort_multipart_upload
        ] * 2
        assert file.multipart_upload is None
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize(
        ("cleanup", "size", "caller"),
        [
            pytest.param("discard", 3, S3File._discard_write, id="discard"),
            pytest.param("open_discard", 3, S3File._discard_write, id="open_discard"),
            pytest.param(
                "open_discard",
                S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE + 3,
                S3File._discard_write,
                id="open_discard_multipart",
            ),
            pytest.param("failed_put_file", 3, S3File._close_without_commit, id="failed_put_file"),
        ],
    )
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_interrupted_discard(self, cleanup, size, caller, tmp_path):
        # GH-1628: discard(), and the cleanup of a failed write, dropped the
        # buffered data before the abort changed the state of the write, so
        # that after an interrupt on entry to the abort, a later commit(),
        # such as the one of a transaction, sent PutObject without a body and
        # replaced the object with an empty one. Wherever the discard is
        # interrupted, a later commit either raises, or commits all the data
        # of a write that was not discarded yet. The end of a with block
        # closes a file whose write was discarded without committing it, and
        # the interrupt reaches the caller.
        data = b"x" * size
        local = tmp_path / "local"
        local.write_bytes(data)

        class Failing(Callback):
            def relative_update(self, inc=1):
                raise OSError("callback failed")

        def put_file(fs):
            with contextlib.suppress(OSError):
                fs.put_file(str(local), "s3://bucket/key", callback=Failing())

        def write_and_discard(file):
            with file:
                # One block at a time, so that a multipart write keeps a
                # buffered tail after its first part.
                for start in range(0, len(data), file.blocksize):
                    file.write(data[start : start + file.blocksize])
                file.discard()

        def case(interrupt):
            fs = S3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, _ = store_s3_objects(fs)
            try:
                raised = False
                try:
                    if cleanup == "discard":
                        file = S3File(fs, "s3://bucket/key", "wb", autocommit=False)
                        file.write(data)
                        file.close()
                        interrupt(file.discard)
                        file.commit()
                    elif cleanup == "open_discard":
                        file = S3File(
                            fs,
                            "s3://bucket/key",
                            "wb",
                            block_size=S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE,
                        )
                        interrupt(write_and_discard, file)
                    else:
                        with fs.transaction:
                            interrupt(put_file, fs)
                except S3WriteStateError:
                    raised = True
                # The interrupt reaches the caller.
                assert not interrupt.fired or interrupt.error is not None
                # None if nothing was committed.
                committed = objects.get("key")
                if cleanup == "open_discard":
                    assert not raised
                    assert file.closed
                    assert committed in (None, data)
                else:
                    assert committed == (None if raised else data)
            finally:
                fs.close()
                # The traceback of the interrupt holds the file in a cycle,
                # which a later collection would finalize in another test.
                interrupt.error = None
                gc.collect()

        for target in (caller, S3WriteSession.begin_abort, S3FileTarget.abort):
            assert interrupt_each_opcode(target, case) > 0

    @pytest.mark.parametrize("operation", ["commit", "force_flush", "append", "write"])
    def test_interrupted_flush(self, operation):
        # GH-1638: fsspec marks the file closed also when its final flush is
        # interrupted, and a forced flush marks the file forced before it
        # uploads the data, so that an interrupt of the flush outside the
        # cleanup of its steps left the write committable without the data
        # that the flush did not upload: a retried commit() completed the
        # upload without the buffered tail, or replaced an appended object
        # with the appended bytes only. An interrupt after a write submitted
        # a part and before fsspec reset the buffer uploaded the data again,
        # and one after a write added its data to the buffer and before
        # fsspec counted it made a later flush drop the buffer. Wherever the
        # write or the flush is interrupted, a later commit either raises, or
        # commits all the data.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        existing = b"e" * (block_size + 1) if operation == "append" else None
        if operation == "write":
            written = [b"x" * (block_size - 5)]
        elif operation == "append":
            # Less than a block, so that the final flush copies the object.
            written = [b"new"]
        else:
            written = [b"x" * (block_size + 3), b"y" * 10]
        extra = b"z" * 10 if operation == "write" else b""

        def case(interrupt):
            fs = S3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, _ = store_s3_objects(fs, {"key": existing} if existing else None)
            try:
                file = S3File(
                    fs,
                    "s3://bucket/key",
                    "ab" if operation == "append" else "wb",
                    block_size=block_size,
                    autocommit=False,
                )
                for data in written:
                    file.write(data)
                if operation == "force_flush":
                    interrupt(file.flush, force=True)
                elif operation == "write":
                    interrupt(file.write, extra)
                else:
                    interrupt(file.commit)
                # The interrupt reaches the caller.
                assert not interrupt.fired or interrupt.error is not None
                raised = False
                try:
                    if operation == "write" and not file.closed:
                        file.flush()
                    file.close()
                    file.commit()
                except S3WriteStateError:
                    raised = True
                data = (existing or b"") + b"".join(written)
                committed = objects.get("key", None)
                if raised:
                    assert committed == existing
                else:
                    assert committed in (data, data + extra)
            finally:
                fs.close()

        targets = (
            AbstractBufferedFile.write,
            AbstractBufferedFile.flush,
            AbstractBufferedFile.close,
            S3File._initiate_upload,
            S3File._upload_chunk,
        )
        # Each operation reaches some of them.
        assert sum(interrupt_each_opcode(target, case) for target in targets) > 0

    def test_interrupted_discard_close_stops_waiting(self):
        # GH-1628: the close of a file that an interrupt of discard() left
        # open with its write discarded aborts the write as discard() does.
        # An interrupt of its wait for a running part stops the wait, and the
        # close returns without waiting for the part again; the upload is
        # kept, and a later discard() aborts it.
        fs = TestS3FileSystem._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "id"})
        )
        fs.core.abort_multipart_upload = mock.MagicMock()
        running = threading.Event()
        release = threading.Event()
        ended = threading.Event()

        def upload_part(part_number, **kwargs):
            running.set()
            release.wait(EVENT_TIMEOUT)
            ended.set()
            return S3MultipartUploadPart({"PartNumber": part_number, "ETag": '"e"'})

        fs.core.upload_part = upload_part
        begin_abort = S3WriteSession.begin_abort

        def interrupted_begin_abort(session):
            begin_abort(session)
            raise KeyboardInterrupt

        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file = fs.open("s3://bucket/key", "wb", block_size=block_size, cache_type="none")
        try:
            file.write(b"x" * (block_size + 1))
            assert running.wait(EVENT_TIMEOUT)
            with (
                mock.patch.object(S3WriteSession, "begin_abort", interrupted_begin_abort),
                pytest.raises(KeyboardInterrupt),
            ):
                file.discard()
            assert not file.closed

            with (
                pytest.raises(KeyboardInterrupt) as info,
                # Once the abort of the close waits for the part.
                sigint_when(lambda: bool(file._session._changed._waiters)),
            ):
                file.close()
            # Raised in the wait of the abort, and the close returned while
            # the part still runs.
            assert any(
                entry.frame.code.raw.co_qualname == "S3WriteSession.abort"
                for entry in info.traceback
            )
            assert not ended.is_set()
            assert file.closed
            fs.core.abort_multipart_upload.assert_not_called()
            release.set()
            call_bounded(file.discard)
            fs.core.abort_multipart_upload.assert_called_once()
        finally:
            release.set()
            shutdown_bounded(fs._request_pool)

    @pytest.mark.parametrize("operation", ["commit", "discard", "force_flush"])
    @pytest.mark.parametrize("during", ["write", "commit_close", "commit_flush"])
    def test_collected_end_of_write_during_operation_is_refused(self, operation, during):
        # GH-1638: a finalizer that commits, discards, or force-flushes the
        # file during a collection that interrupted a flush of a write, or a
        # commit before its final flush, in the same thread raced that
        # operation: a commit during the flush of a write completed the
        # upload with the parts uploaded so far. It raises, and the
        # interrupted operation goes on.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)
        refused = []

        class Ender:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                try:
                    if operation == "force_flush":
                        self.file.flush(force=True)
                    else:
                        getattr(self.file, operation)()
                except RuntimeError as e:
                    refused.append(e)

        submit_part = S3WriteSession.submit_part
        close = S3File.close
        collected = []

        def collect_and_submit_part(session, part_number, body):
            # A collection while the flush of part 2 reads the buffer.
            if part_number == 2 and not collected:
                collected.append(part_number)
                gc.collect()
            return submit_part(session, part_number, body)

        def collect_and_close(file):
            # A collection on entry to the close of the commit, before its
            # final flush.
            if not collected:
                collected.append(file)
                gc.collect()
            close(file)

        close_later = S3File._close_later
        handed_over = []

        def record_close_later(file):
            handed_over.append(file)
            close_later(file)

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
            file.write(b"x" * block_size)
            Ender(file)
            with mock.patch.object(S3File, "_close_later", record_close_later):
                if during == "write":
                    with mock.patch.object(S3WriteSession, "submit_part", collect_and_submit_part):
                        file.write(b"y" * block_size)
                    file.write(b"z" * 3)
                    file.commit()
                elif during == "commit_close":
                    file.write(b"y" * 3)
                    with mock.patch.object(S3File, "close", collect_and_close):
                        file.commit()
                else:
                    # The final flush of the commit submits part 2, once
                    # fsspec has marked the flush forced.
                    file.write(b"y" * 3)
                    with mock.patch.object(S3WriteSession, "submit_part", collect_and_submit_part):
                        file.commit()
        finally:
            gc.enable()
            fs.close()
        assert len(refused) == 1
        # Refused before the nested operation handed the close over.
        assert not handed_over
        tail = b"y" * block_size + b"z" * 3 if during == "write" else b"y" * 3
        assert objects["key"] == b"x" * block_size + tail

    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_collected_commit_of_idle_file_is_handed_over(self):
        # GH-1638: a finalizer that commits an open file outside any of its
        # operations hands its close over, and raises, as the collection
        # cannot wait for it; it commits nothing without the final flush.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)
        refused = []

        class Committer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                try:
                    self.file.commit()
                except RuntimeError as e:
                    refused.append(e)

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
            file.write(b"x" * block_size)
            file.write(b"y" * 3)
            Committer(file)
            gc.collect()
            # The handed-over close ends without committing the file.
            poll_until(lambda: file.closed, "the handed-over close did not end")
            assert "key" not in objects
            file.commit()
        finally:
            gc.enable()
            fs.close()
        assert len(refused) == 1
        assert objects["key"] == b"x" * block_size + b"y" * 3

    def test_put_file_interrupted_after_its_close_stays_committable(self, tmp_path):
        # GH-1638: put_file() closes the file without committing it for an
        # interrupt on entry to its write, but not after the close of the
        # file ended, as when an interrupt stops the wait for the parts
        # after it: the write is complete, and the transaction commits it,
        # instead of aborting the upload, whose abort would wait for the
        # parts again.
        local = tmp_path / "local"
        local.write_bytes(b"data")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs, {"key": b"old"})
        close = S3File.close

        def close_then_interrupted(file):
            # As an interrupt of the shutdown's wait for the parts.
            close(file)
            raise KeyboardInterrupt

        def put_in_transaction():
            with fs.transaction, contextlib.suppress(KeyboardInterrupt):
                fs.put_file(str(local), "s3://bucket/key")

        try:
            with mock.patch.object(S3File, "close", close_then_interrupted):
                put_in_transaction()
        finally:
            fs.close()
        assert objects["key"] == b"data"

    @pytest.mark.usefixtures("handed_over_closes_end")
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_unstarted_close_interrupted_on_entry_stays_pending(self):
        # GH-1638: a close() that ran a handed-over close for which no
        # thread could be started dropped that close before it ran it, so
        # that an interrupt on entry to the run left the file open with no
        # close to run, and a finalizer's commit() completed the upload
        # without the final flush. The close stays pending until it has run,
        # so that the finalizer's commit raises.
        fs = self._make_append_fs(b"")
        close_collected = S3File._close_collected
        interrupted = []

        def interrupted_once(file, complete, attempt):
            if not interrupted:
                interrupted.append(file)
                raise KeyboardInterrupt
            close_collected(file, complete, attempt)

        class Closer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over.
                self.file.close()

        refused = []

        class Committer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                try:
                    self.file.commit()
                except RuntimeError as e:
                    refused.append(e)

        gc.disable()
        try:
            with mock.patch.object(
                _thread,
                "start_new_thread",
                self._start_new_thread_unless_closing(_thread.start_new_thread),
            ):
                f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4, autocommit=False)
                f.write(b"abcde")
                f.write(b"fg")
                Closer(f)
                gc.collect()
            with (
                mock.patch.object(S3File, "_close_collected", interrupted_once),
                pytest.raises(KeyboardInterrupt),
            ):
                f.close()
            assert not f.closed
            Committer(f)
            gc.collect()
            assert len(refused) == 1
            fs.core.complete_multipart_upload.assert_not_called()
            f.commit()
        finally:
            gc.enable()
            shutdown_bounded(fs._request_pool)
        assert self._uploaded_object(fs, b"") == b"abcdefg"

    def test_close_handed_over_whose_failed_start_started_runs_once(self):
        # GH-1638: a start of the thread of a handed-over close that raised
        # although the thread started, such as a MemoryError after the
        # start, let the thread and the fallback claim the close with the
        # same token, so that both ran it: the thread, and the later close()
        # that runs the close that the fallback marked unstarted. It runs
        # once.
        fs = self._make_append_fs(b"")
        start_new_thread = _thread.start_new_thread
        release = threading.Event()
        thread_ended = threading.Event()

        def start_and_raise(function, args):
            if not isinstance(getattr(function, "__self__", None), contextvars.Context):
                return start_new_thread(function, args)

            def run_once_released(*args):
                # After the fallback has claimed the close.
                assert release.wait(EVENT_TIMEOUT)
                try:
                    function(*args)
                finally:
                    thread_ended.set()

            start_new_thread(run_once_released, args)
            raise MemoryError

        close_collected = S3File._close_collected
        claim_close = S3File._claim_close
        running = threading.local()
        runs = []

        def record_close_collected(file, complete, attempt):
            running.close = True
            try:
                close_collected(file, complete, attempt)
            finally:
                running.close = False

        def record_claim(file, attempt):
            claimed = claim_close(file, attempt)
            if getattr(running, "close", False) and claimed:
                runs.append(threading.get_ident())
            return claimed

        class Closer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over.
                self.file.close()

        gc.disable()
        try:
            with (
                mock.patch.object(_thread, "start_new_thread", start_and_raise),
                mock.patch.object(S3File, "_close_collected", record_close_collected),
                mock.patch.object(S3File, "_claim_close", record_claim),
            ):
                f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)
                f.write(b"abcde")
                Closer(f)
                gc.collect()
                release.set()
                # The thread has tried to claim the close, which the
                # fallback holds, so that it did not close the file.
                assert thread_ended.wait(EVENT_TIMEOUT)
                assert not f.closed
                call_bounded(f.close)
        finally:
            release.set()
            gc.enable()
            shutdown_bounded(fs._request_pool)
        assert len(runs) == 1

    def test_put_file_closed_by_its_callback_commits_nothing(self, tmp_path):
        # GH-1638: a progress callback that closes the destination after the
        # first block, inside a transaction, makes the next write raise. The
        # transfer closes the file without committing it, so that the
        # transaction does not publish the first block.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        local = tmp_path / "local"
        local.write_bytes(b"x" * (2 * block_size))
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs, {"key": b"old"})

        class ClosingDestination(Callback):
            def relative_update(self, inc=1):
                fs.transaction.files[-1].close()

        def put_in_transaction():
            with fs.transaction, contextlib.suppress(ValueError):
                fs.put_file(
                    str(local),
                    "s3://bucket/key",
                    callback=ClosingDestination(),
                    block_size=block_size,
                )

        try:
            with pytest.raises(S3WriteStateError):
                put_in_transaction()
        finally:
            fs.close()
        assert objects["key"] == b"old"

    def test_interrupted_put_file_in_transaction_commits_nothing(self, tmp_path):
        # GH-1638: put_file() adds the remote file to the transaction before
        # it writes the file. An interrupt on entry to that write left an
        # empty file, which the transaction committed in place of the object
        # when the caller caught the interrupt inside it. The file is closed
        # without committing it, and the transaction fails.
        local = tmp_path / "local"
        local.write_bytes(b"data")
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs, {"key": b"old"})

        def interrupted_on_entry(file, local, callback):
            raise KeyboardInterrupt

        def put_in_transaction():
            with fs.transaction, contextlib.suppress(KeyboardInterrupt):
                fs.put_file(str(local), "s3://bucket/key")

        try:
            with (
                mock.patch.object(S3File, "_write_file_and_close", interrupted_on_entry),
                pytest.raises(S3WriteStateError),
            ):
                put_in_transaction()
        finally:
            fs.close()
        assert objects["key"] == b"old"

    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_interrupted_close_run_by_discard_is_not_committed(self):
        # GH-1638: discard() runs a handed-over close for which no thread
        # could be started in the calling thread. An interrupt on entry to
        # its final flush left the file closed and its multipart write
        # committable, so that a commit(), as that of a transaction,
        # completed the upload with the uploaded part only. The file is
        # closed without committing it.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)
        upload_chunk = S3File._upload_chunk

        def final_flush_interrupted(file, final=False):
            if final:
                raise KeyboardInterrupt
            return upload_chunk(file, final)

        class Closer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over.
                self.file.close()

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
            file.write(b"x" * (block_size + 3))
            file.write(b"y" * 10)
            with mock.patch.object(
                _thread,
                "start_new_thread",
                self._start_new_thread_unless_closing(_thread.start_new_thread),
            ):
                Closer(file)
                gc.collect()
            with (
                mock.patch.object(S3File, "_upload_chunk", final_flush_interrupted),
                pytest.raises(KeyboardInterrupt),
            ):
                file.discard()
            with pytest.raises(S3WriteStateError):
                file.commit()
        finally:
            gc.enable()
            fs.close()
        assert "key" not in objects

    @pytest.mark.parametrize("cleanup", ["with", "failed_put_file", "failed_close"])
    def test_interrupted_abort_wait_is_not_repeated(self, cleanup, tmp_path):
        # GH-1638: discard() and the cleanup of a failed write close the
        # file before the abort waits for a running part. After an interrupt
        # of that wait, the cleanup of the failed write shut its executor
        # down waiting for the part, and so did the close of the closed file
        # at the end of a with block, and a close whose final flush failed:
        # the interrupt was raised only once the part ended. None waits
        # again.
        fs = TestS3FileSystem._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "id"})
        )
        fs.core.abort_multipart_upload = mock.MagicMock()
        running = threading.Event()
        release = threading.Event()
        ended = threading.Event()
        aborting = threading.Event()

        def upload_part(part_number, **kwargs):
            running.set()
            release.wait(EVENT_TIMEOUT)
            ended.set()
            return S3MultipartUploadPart(part_number, {"ETag": '"e"'})

        fs.core.upload_part = upload_part
        abort = S3WriteSession.abort

        def observed_abort(session):
            aborting.set()
            abort(session)

        class Failing(Callback):
            def relative_update(self, inc=1):
                # Once part 1 runs, which the abort then waits for.
                assert running.wait(EVENT_TIMEOUT)
                raise OSError("callback failed")

        submit_part = S3WriteSession.submit_part

        def fail_part_2(session, part_number, body):
            if part_number == 2:
                raise OSError("part 2 failed")
            return submit_part(session, part_number, body)

        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        local = tmp_path / "local"
        local.write_bytes(b"x" * (2 * block_size))

        def write_and_clean_up():
            if cleanup == "with":
                with fs.open("s3://bucket/key", "wb", block_size=block_size) as file:
                    file.write(b"x" * block_size)
                    assert running.wait(EVENT_TIMEOUT)
                    file.discard()
            elif cleanup == "failed_put_file":
                fs.put_file(str(local), "s3://bucket/key", callback=Failing())
            else:
                # The final flush submits part 2 while part 1 runs.
                file = fs.open("s3://bucket/key", "wb", block_size=block_size, max_workers=2)
                file.write(b"x" * block_size)
                assert running.wait(EVENT_TIMEOUT)
                file.write(b"y" * 3)
                with mock.patch.object(S3WriteSession, "submit_part", fail_part_2):
                    file.close()

        try:
            with (
                mock.patch.object(S3WriteSession, "abort", observed_abort),
                pytest.raises(KeyboardInterrupt),
                # Once the abort, which waits for the running part, began.
                sigint_when(aborting.is_set),
            ):
                write_and_clean_up()
            # The part still runs.
            assert not ended.is_set()
        finally:
            release.set()
            shutdown_bounded(fs._request_pool)

    @pytest.mark.parametrize("retry", ["discard", "close"])
    def test_interrupted_listing_invalidation_after_abort(self, retry):
        # GH-1638: an interrupt of the invalidation of the cached listings
        # after the abort of a multipart write of a directory bucket, whose
        # listings show the prefix of the upload, left them stale, as a later
        # discard() found the write discarded and skipped the invalidation,
        # and the close of the closed file did nothing. Both invalidate them.
        bucket = "b--usw2-az1--x-s3"
        fs = S3FileSystem(
            key="dummy",
            secret="dummy",
            region_name="us-east-1",
            max_workers=1,
            retry_config=RetryConfig(attempt=1),
            skip_instance_cache=True,
        )
        fs.core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        fs.core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        listing = [S3Object.directory(bucket, "dir/upload")]

        def call(method, **request):
            if method.__name__ == "create_multipart_upload":
                return {"Bucket": bucket, "Key": request["Key"], "UploadId": "u1"}
            if method.__name__ == "upload_part":
                return {"ETag": '"e"'}
            return {}

        fs.core.call = mock.MagicMock(side_effect=call)
        invalidate = fs._invalidate_upload_listings
        invalidations = []

        def interrupted_once(path):
            invalidations.append(path)
            if len(invalidations) == 1:
                raise KeyboardInterrupt
            invalidate(path)

        try:
            file = fs.open(f"s3://{bucket}/dir/upload/key", "wb", block_size=4)
            file.write(b"abcdefgh")
            file.flush()
            fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
            with mock.patch.object(fs, "_invalidate_upload_listings", interrupted_once):
                with pytest.raises(KeyboardInterrupt):
                    file.discard()
                # Stale: S3 has aborted the upload.
                assert fs._listing_cache.get_listing(f"{bucket}/dir", "/") == listing
                if retry == "discard":
                    file.discard()
                else:
                    file.close()
            assert fs._listing_cache.get_listing(f"{bucket}/dir", "/") is None
            # Once invalidated, a later discard keeps the listings.
            fs._listing_cache.put_listing(f"{bucket}/dir", "/", listing)
            file.discard()
            assert fs._listing_cache.get_listing(f"{bucket}/dir", "/") == listing
        finally:
            fs.close()
        aborts = [
            c for c in fs.core.call.call_args_list if c.args[0].__name__ == "abort_multipart_upload"
        ]
        assert len(aborts) == 1

    @pytest.mark.parametrize("abort_fails", [False, True])
    def test_commit_failure_and_discard(self, abort_fails):
        # GH-1014: an interrupted completion is aborted by commit(), so a
        # later discard(), such as a transaction rollback, does not abort the
        # upload again. GH-945: if the abort also fails, the upload is kept so
        # that discard() retries the abort.
        file = self._make_multipart_write_file(b"x" * 16, autocommit=False)
        file._upload_chunk(final=True)
        file.fs.core.complete_multipart_upload.side_effect = KeyboardInterrupt("complete failed")
        if abort_fails:
            file.fs.core.call.side_effect = [PermissionError("abort failed"), None]

        # The original error propagates, not the failure of the abort.
        with pytest.raises(KeyboardInterrupt, match="complete failed"):
            file.commit()
        assert (file.multipart_upload is not None) is abort_fails
        assert bool(file.completed_parts) is abort_fails
        # GH-1186: the file is closed without the buffer, which holds only the
        # data of the last part. GH-1211: a later commit() raises instead of
        # completing the upload or uploading that data alone with PutObject.
        assert file.closed
        assert file.buffer is None
        with pytest.raises(S3WriteStateError):
            file.commit()
        file.fs.core.complete_multipart_upload.assert_called_once()
        file.fs.core.put_object.assert_not_called()
        file.discard()

        assert file.fs.core.call.call_args_list == [
            mock.call(
                S3_CLIENT.abort_multipart_upload,
                Bucket="bucket",
                Key="key.txt",
                UploadId="uploadid",
            )
        ] * (2 if abort_fails else 1)
        assert file.multipart_upload is None
        assert file.completed_parts == ()

    @staticmethod
    def _offline_write_fs():
        # A filesystem with its own cache whose write requests are mocked.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload(
                {"Bucket": "bucket", "Key": "key", "UploadId": "uploadid"}
            )
        )
        fs.core.upload_part = mock.MagicMock(
            side_effect=lambda **kw: S3MultipartUploadPart(kw["part_number"], {"ETag": '"e"'})
        )
        fs.core.complete_multipart_upload = mock.MagicMock()
        fs.core.abort_multipart_upload = mock.MagicMock()
        fs.core.put_object = mock.MagicMock()
        return fs

    def test_failed_commit_invalidates_after_the_abort(self):
        # GH-1455: a commit whose completion fails invalidates the cache of
        # the path after the abort of the upload, so that an entry cached
        # while the abort runs, which a completion that took effect despite
        # its failure makes stale, does not survive the commit.
        fs = self._offline_write_fs()
        path = S3Path("bucket", "key")
        cached = S3Object(
            init={"ContentLength": 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="key",
        )
        fs.core.complete_multipart_upload.side_effect = RuntimeError("complete failed")
        # A lookup that caches the object while the abort runs.
        fs.core.abort_multipart_upload.side_effect = lambda *args, **kwargs: (
            fs._listing_cache.put_lookup(path, {}, cached)
        )
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file = fs.open("s3://bucket/key", "wb", block_size=block_size)
        file.write(b"x" * block_size * 2)
        with pytest.raises(RuntimeError, match="complete failed"):
            file.close()
        fs.core.abort_multipart_upload.assert_called_once()
        assert fs._listing_cache.get_lookup(path, {}) is None

    @pytest.mark.parametrize("cached", ["before the commit", "during the abort"])
    def test_missing_bucket_of_a_failed_commit_is_evicted(self, cached):
        # GH-1455: a completion that finds the bucket missing evicts the
        # bucket's entries before the cleanup aborts the upload, also when an
        # interrupt ends that abort, and again once the abort has run, for an
        # entry cached meanwhile.
        fs = self._offline_write_fs()
        sibling = S3Path("bucket", "other")
        entry = S3Object(
            init={"ContentLength": 1},
            type=S3ObjectType.S3_OBJECT_TYPE_FILE,
            bucket="bucket",
            key="other",
        )
        fs.core.complete_multipart_upload.side_effect = s3_client_error(
            "NoSuchBucket", 404, bucket_name="bucket"
        )
        if cached == "before the commit":
            fs._listing_cache.put_lookup(sibling, {}, entry)
            fs.core.abort_multipart_upload.side_effect = KeyboardInterrupt
            raised = KeyboardInterrupt
        else:
            fs.core.abort_multipart_upload.side_effect = lambda *args, **kwargs: (
                fs._listing_cache.put_lookup(sibling, {}, entry)
            )
            raised = FileNotFoundError
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file = fs.open("s3://bucket/key", "wb", block_size=block_size)
        file.write(b"x" * block_size * 2)
        with pytest.raises(raised):
            file.close()
        fs.core.abort_multipart_upload.assert_called_once()
        assert fs._listing_cache.get_lookup(sibling, {}) is None

    def test_interrupted_invalidation_keeps_a_committed_file_open(self):
        # GH-1455: an interrupt while the cache is invalidated after a
        # successful commit of a force-flushed file is raised without closing
        # the file, and a later commit sends no other request.
        fs = self._offline_write_fs()
        file = fs.open("s3://bucket/key", "wb", autocommit=False)
        file.write(b"data")
        file.flush(force=True)
        invalidate = fs._invalidate
        interrupts = [KeyboardInterrupt()]

        def interrupted_invalidate(path):
            if interrupts:
                raise interrupts.pop()
            invalidate(path)

        with mock.patch.object(fs, "_invalidate", side_effect=interrupted_invalidate):
            with pytest.raises(KeyboardInterrupt):
                file.commit()
            assert not file.closed
            file.commit()
        file.close()
        fs.core.put_object.assert_called_once()

    def test_commit_stops_at_failed_part(self):
        # GH-1178: commit() raises a failed part without waiting for the parts
        # before it, so that the parts queued after it, such as the part
        # copies of a large append, are cancelled. The parts used to be
        # collected in part-number order.
        file = self._make_multipart_write_file(
            b"x" * 16, autocommit=False, executor=S3ThreadPool(max_workers=2)
        )
        events = []
        file.fs.core.call.side_effect = lambda *args, **kwargs: events.append("abort")
        first, retrying_first = self._retrying_part(events)
        third, retrying_third = self._retrying_part(events)
        fail = threading.Event()

        def upload_part(**kwargs):
            if kwargs["part_number"] == 2:
                assert fail.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return (retrying_first if kwargs["part_number"] == 1 else retrying_third)(**kwargs)

        file.fs.core.upload_part.side_effect = upload_part
        try:
            file._upload_chunk(final=True)
            assert first.started.wait(EVENT_TIMEOUT)
            fail.set()
            # The thread of the failed part has taken the third part, and the
            # fourth one waits for a thread.
            assert third.started.wait(EVENT_TIMEOUT)
            with pytest.raises(PermissionError, match="Access Denied"):
                file.commit()
        finally:
            fail.set()
            file._executor.shutdown()

        # The running parts were stopped during their first backoff, so the
        # commit did not wait for them, and the fourth part was cancelled.
        assert (first.calls, third.calls) == (1, 1)
        assert sorted(events) == ["abort", "part 1 ended", "part 3 ended"]
        assert events[-1] == "abort"
        assert sorted(c.kwargs["part_number"] for c in file.fs.core.upload_part.call_args_list) == [
            1,
            2,
            3,
        ]
        file.fs.core.complete_multipart_upload.assert_not_called()
        assert file.multipart_upload is None

    def test_commit_failure_and_interrupted_abort(self):
        # GH-945, GH-997: if the abort after a failed completion is
        # interrupted, the interrupt propagates, the executor is shut down,
        # and the upload is kept so that discard() retries the abort; a later
        # commit() raises instead of completing it.
        executor = S3ThreadPool(max_workers=1)
        file = self._make_multipart_write_file(b"x" * 16, autocommit=False, executor=executor)
        file._upload_chunk(final=True)
        file.fs.core.complete_multipart_upload.side_effect = RuntimeError("complete failed")
        file.fs.core.call.side_effect = [KeyboardInterrupt, None]

        with pytest.raises(KeyboardInterrupt):
            file.commit()
        assert file.multipart_upload is not None
        assert file.completed_parts
        with pytest.raises(RuntimeError):
            executor.submit(lambda: None)
        with pytest.raises(S3WriteStateError):
            file.commit()
        file.fs.core.complete_multipart_upload.assert_called_once()
        file.discard()

        assert file.fs.core.call.call_count == 2
        assert file.multipart_upload is None
        assert file.completed_parts == ()

    def test_discard_stops_running_parts(self):
        # GH-1203: a failed part stops the retries of the running parts before
        # the upload is aborted; their backoff wait would take at least
        # EVENT_TIMEOUT seconds.
        fs = TestS3FileSystem._make_fs()
        fs.core.create_multipart_upload = mock.MagicMock(
            return_value=S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "id"})
        )
        fs.core.abort_multipart_upload = mock.MagicMock()
        operation = ThrottledOperation(operation_name="UploadPart")
        throttled = retried(operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT))

        def upload_part(part_number, **kwargs):
            if part_number == 1:
                assert operation.started.wait(EVENT_TIMEOUT)
                raise PermissionError("Access Denied")
            return throttled()

        fs.core.upload_part = upload_part
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        f = fs.open(
            "s3://bucket/key", "wb", block_size=block_size, cache_type="none", max_workers=2
        )
        f.write(b"x" * (2 * block_size))
        started = time.monotonic()
        with pytest.raises(PermissionError, match="Access Denied"):
            f.close()
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        fs.core.abort_multipart_upload.assert_called_once()

    def test_interrupted_creation_stops_retries(self):
        # GH-1203: an interrupted write stops the retries of the creation of
        # its multipart upload, which the cleanup waits for; their backoff
        # wait would take at least EVENT_TIMEOUT seconds.
        fs = TestS3FileSystem._make_fs()
        operation = ThrottledOperation(operation_name="CreateMultipartUpload")
        fs.core.create_multipart_upload = retried(
            operation, RetryConfig(attempt=2, multiplier=EVENT_TIMEOUT)
        )
        executor = S3ThreadPool(max_workers=1)
        ready = S3WriteSession.ready

        def interrupt_ready(session):
            # The wait of the write for the creation is interrupted.
            waiter = ready(session)

            def interrupted(timeout=None):
                # As SIGINT interrupts the writer's wait.
                assert operation.started.wait(EVENT_TIMEOUT)
                raise KeyboardInterrupt

            waiter.result = interrupted  # type: ignore[method-assign]
            return waiter

        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        file = S3File(fs, "s3://bucket/key", mode="wb", block_size=block_size, executor=executor)
        started = time.monotonic()
        with (
            mock.patch.object(S3WriteSession, "ready", interrupt_ready),
            pytest.raises(KeyboardInterrupt),
        ):
            file.write(b"x" * block_size)
        assert time.monotonic() - started < EVENT_TIMEOUT
        assert operation.calls == 1
        assert file.closed

    @pytest.fixture
    def handed_over_closes_end(self):
        # Each close that the test hands over ends; one that does not fails
        # the test instead of leaving an exit to wait for it forever.
        yield
        pending = list(_handed_over_closes)
        _handed_over_closes.clear()
        assert all(closed.wait(EVENT_TIMEOUT) for closed in pending)

    @staticmethod
    def _finalize_unclosed_file(fs, where, *, text=False, compressed=False):
        # Write a multipart file without closing it, and finalize it in the
        # given place, using the only thread of the request pool:
        # - "last reference": its last reference is dropped in a user thread;
        # - "collection": the cyclic garbage collector runs in a user thread;
        # - "queued part": the collector runs in the thread of the pool,
        #   while the first part of the file is queued behind it;
        # - "own part": the collector runs inside that first part;
        # - "last reference in pool": its last reference is dropped in the
        #   thread of the pool, while the first part is queued behind it.
        # With `compressed`, the file is written through a gzip
        # S3CompressedFile, which is finalized instead.
        # The user thread is a daemon, so that a finalizer that waits forever
        # fails the test instead of hanging it. Checks that a close handed
        # over during a collection starts once the collection has ended, and
        # that the finalization starts no thread through `threading`, whose
        # locks the finalizing thread may hold. Returns once each handed-over
        # close has started or failed to start: the files closed by
        # `_close_collected`, and the threads that finalized the file.
        holder = []
        ready = threading.Event()
        finalized = threading.Event()
        finalizers = []
        finalizing = set()

        def finalize():
            assert ready.wait(EVENT_TIMEOUT)
            finalizers.append(threading.current_thread())
            finalizing.add(threading.current_thread())
            if where.startswith("last reference"):
                holder.clear()
            else:
                gc.collect()
            finalizing.discard(threading.current_thread())
            finalized.set()

        if where in ("queued part", "last reference in pool"):
            upload = fs.core.create_multipart_upload.return_value

            def create(*args, **kwargs):
                # Queued ahead of the first part of the file.
                fs._request_pool.submit(finalize)
                return upload

            fs.core.create_multipart_upload.side_effect = create
        elif where == "own part":
            part = fs.core.upload_part.side_effect

            def upload_part(**kwargs):
                if kwargs["part_number"] == 1:
                    finalize()
                return part(**kwargs)

            fs.core.upload_part.side_effect = upload_part

        close_collected = S3File._close_collected
        start_close = S3File._start_close
        start = threading.Thread.start
        closes = []
        started_in_collection = []
        started_by_finalizer = []
        resolved = threading.Semaphore(0)

        def count_close(file, complete, attempt):
            closes.append(file)
            resolved.release()
            close_collected(file, complete, attempt)

        def record_start(file, complete):
            started_in_collection.append(S3File._in_collection())
            start_close(file, complete)
            if file not in closes and file._closed_later not in _handed_over_closes:
                # No thread could be started.
                resolved.release()

        def record_thread_start(thread):
            # Except a worker of the request pool, which the wrapper of a
            # text-mode file may start when it writes to the file.
            if threading.current_thread() in finalizing and not thread.name.startswith(
                "ThreadPoolExecutor"
            ):
                started_by_finalizer.append(thread)
            start(thread)

        gc.disable()
        try:
            with (
                mock.patch.object(S3File, "_close_collected", count_close),
                mock.patch.object(S3File, "_start_close", record_start),
                mock.patch.object(threading.Thread, "start", record_thread_start),
            ):
                file = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)
                if text:
                    holder.append(io.TextIOWrapper(file, encoding="utf-8"))
                    holder[0].write("abcde")
                elif compressed:
                    holder.append(S3CompressedFile.open(file, "gzip"))
                    holder[0].write(b"abcde")
                else:
                    holder.append(file)
                    file.write(b"abcde")
                if not where.startswith("last reference"):
                    # A reference cycle, as the read caches of fsspec make,
                    # leaves the file to the cyclic garbage collector.
                    holder[0].cycle = holder[0]
                    holder.clear()
                del file
                ready.set()
                if where in ("last reference", "collection"):
                    threading.Thread(target=finalize, daemon=True).start()
                assert finalized.wait(EVENT_TIMEOUT)
                for _ in started_in_collection:
                    assert resolved.acquire(timeout=EVENT_TIMEOUT)
        finally:
            gc.enable()
        assert not any(started_in_collection)
        assert not started_by_finalizer
        return SimpleNamespace(closes=closes, finalizers=finalizers)

    @pytest.mark.parametrize(
        ("where", "text"),
        [
            ("last reference", False),
            ("collection", False),
            ("collection", True),
            ("queued part", False),
            ("own part", False),
            ("last reference in pool", False),
        ],
    )
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_finalized_unclosed_file(self, where, text):
        # GH-1364: an unclosed file is committed when it is finalized. Only a
        # file whose last reference is dropped in a user thread is committed
        # by the finalizer itself. One that the cyclic garbage collector
        # finalizes, or that is finalized in a thread of the request pool, is
        # committed from a new thread, with the data that it had buffered,
        # although the collector closes its buffer, so that the finalizer
        # does not wait forever for a part queued behind it, or for the part
        # in which it runs.
        fs = self._make_append_fs(b"")
        fs._request_pool = S3ThreadPool(1)
        completed = threading.Event()
        committers = []

        def complete(*args, **kwargs):
            committers.append((threading.current_thread(), fs._request_pool.owns_current_thread()))
            completed.set()
            return mock.DEFAULT

        fs.core.complete_multipart_upload.side_effect = complete
        try:
            finalization = self._finalize_unclosed_file(fs, where, text=text)
            assert completed.wait(EVENT_TIMEOUT)
        finally:
            shutdown_bounded(fs._request_pool)
        assert self._uploaded_object(fs, b"") == b"abcde"
        # A sync file commits in the thread that closes it.
        ((committer, in_pool),) = committers
        assert (committer is finalization.finalizers[0]) == (where == "last reference")
        assert not in_pool
        # The close is handed over once, also when the finalizer of a text
        # wrapper closes the file before the finalizer of the file runs.
        assert len(finalization.closes) == (0 if where == "last reference" else 1)

    @pytest.mark.parametrize("where", ["last reference", "last reference in pool"])
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_finalized_unclosed_compressed_file(self, where):
        # GH-1518: an unclosed compressed file that is finalized writes the end
        # of the compressed data and leaves its S3 file to the finalizer of
        # that file, which commits it from a new thread when it is finalized
        # in a thread of the request pool. Closing the S3 file in that thread
        # would wait forever for a part queued behind it.
        fs = self._make_append_fs(b"")
        fs._request_pool = S3ThreadPool(1)
        completed = threading.Event()

        def complete(*args, **kwargs):
            completed.set()
            return mock.DEFAULT

        fs.core.complete_multipart_upload.side_effect = complete
        try:
            self._finalize_unclosed_file(fs, where, compressed=True)
            assert completed.wait(EVENT_TIMEOUT)
        finally:
            shutdown_bounded(fs._request_pool)
        assert gzip.decompress(self._uploaded_object(fs, b"")) == b"abcde"

    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_finalized_unclosed_file_with_finalized_buffer(self, caplog):
        # GH-1364: an unclosed file whose buffer the collector finalized
        # first is discarded, instead of committed without the buffered data.
        fs = self._make_append_fs(b"")
        aborted = threading.Event()
        fs.core.call.side_effect = lambda *args, **kwargs: aborted.set()
        gc.disable()
        try:
            f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)
            f.write(b"abcde")
            # As the collector closes a buffer that it finalizes first.
            f.buffer.close()
            f.cycle = f
            del f
            with caplog.at_level(logging.WARNING, logger="pyathena.filesystem.s3"):
                gc.collect()
                assert aborted.wait(EVENT_TIMEOUT)
        finally:
            gc.enable()
            shutdown_bounded(fs._request_pool)
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        fs.core.complete_multipart_upload.assert_not_called()
        assert "buffer was finalized" in caplog.text

    @staticmethod
    def _start_new_thread_unless_closing(start_new_thread):
        # Fails to start the thread of a handed-over close, as when no more
        # threads can be started.
        def start(function, args):
            if isinstance(getattr(function, "__self__", None), contextvars.Context):
                raise RuntimeError("can't start new thread")
            return start_new_thread(function, args)

        return start

    @pytest.mark.usefixtures("handed_over_closes_end")
    @pytest.mark.parametrize("when", ["running", "finalizing", "exiting"])
    def test_finalized_unclosed_file_without_thread(self, caplog, when):
        # GH-1364: if no thread can be started for the close of a finalized
        # file, it is left unclosed, and its data uncommitted, rather than
        # closed where it would wait forever, here in the thread of the
        # request pool with its first part queued behind it. During
        # interpreter finalization, when no other thread runs requests, and
        # once the exit has waited for the handed-over closes, which it would
        # not wait for again, it is closed in the finalizing thread instead,
        # without starting a thread.
        finalizing = when != "running"
        fs = self._make_append_fs(b"")
        fs._request_pool = S3ThreadPool(1)
        committers = []
        fs.core.complete_multipart_upload.side_effect = lambda *args, **kwargs: (
            committers.append(threading.current_thread()),
            mock.DEFAULT,
        )[1]
        try:
            with (
                mock.patch.object(
                    _thread,
                    "start_new_thread",
                    self._start_new_thread_unless_closing(_thread.start_new_thread),
                ),
                mock.patch.object(sys, "is_finalizing", return_value=when == "finalizing"),
                mock.patch("pyathena.filesystem.s3._handed_over_closes_waited", False),
                caplog.at_level(logging.WARNING, logger="pyathena.filesystem.s3"),
            ):
                if when == "exiting":
                    S3File._wait_for_handed_over_closes()
                finalization = self._finalize_unclosed_file(
                    fs, "collection" if finalizing else "queued part"
                )
        finally:
            shutdown_bounded(fs._request_pool)
        if finalizing:
            assert self._uploaded_object(fs, b"") == b"abcde"
            assert committers == finalization.finalizers
        else:
            fs.core.complete_multipart_upload.assert_not_called()
            assert "no thread could be started" in caplog.text

    @pytest.mark.parametrize(
        ("method", "autocommit"),
        [("close", True), ("close", False), ("commit", False), ("discard", False)],
    )
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_close_handed_over_is_waited_for(self, method, autocommit):
        # GH-1364: a close of a file that the finalizer of its text wrapper
        # hands over during a collection is waited for by a later close(),
        # commit(), or discard() of the file, as at the end of a transaction,
        # which would otherwise complete the upload without the text that
        # the wrapper wrote when it was finalized, or race with the close.
        fs = self._make_append_fs(b"")
        release = threading.Event()
        waiting = threading.Event()
        close_collected = S3File._close_collected

        def close_when_released(file, complete, attempt):
            assert release.wait(EVENT_TIMEOUT)
            close_collected(file, complete, attempt)

        gc.disable()
        try:
            with mock.patch.object(S3File, "_close_collected", close_when_released):
                f = S3File(
                    fs, "s3://bucket/key.txt", mode="wb", block_size=4, autocommit=autocommit
                )
                wrapper = io.TextIOWrapper(f, encoding="utf-8")
                wrapper.write("abcde")
                wrapper.flush()
                wrapper.write("fg")
                wrapper.cycle = wrapper
                del wrapper
                gc.collect()
                # Observes the wait for the handed-over close, which ends when
                # it is released.
                closed_later = f._closed_later
                wait = closed_later.wait

                def observed_wait(timeout=None):
                    waiting.set()
                    return wait(timeout)

                closed_later.wait = observed_wait
                waiter = threading.Thread(target=getattr(f, method), daemon=True)
                waiter.start()
                assert waiting.wait(EVENT_TIMEOUT)
                release.set()
                waiter.join(EVENT_TIMEOUT)
                assert not waiter.is_alive()
                assert f.closed
                if method == "close" and not autocommit:
                    f.commit()
        finally:
            gc.enable()
            release.set()
            shutdown_bounded(fs._request_pool)
        if method == "discard":
            fs.core.call.assert_called_once_with(
                S3_CLIENT.abort_multipart_upload,
                Bucket="bucket",
                Key="key.txt",
                UploadId="uploadid",
            )
            fs.core.complete_multipart_upload.assert_not_called()
        else:
            assert self._uploaded_object(fs, b"") == b"abcdefg"

    @pytest.mark.parametrize("where", ["collection", "pool"])
    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_close_handed_over_is_not_waited_for(self, where):
        # GH-1364: where a handed-over close of a file cannot be waited for,
        # during a collection, whose end starts it, or in the thread of the
        # request pool that one of its parts may be queued behind, close()
        # returns and commit() raises, instead of waiting forever or
        # completing the upload without the data that the close uploads. A
        # commit() once the close has ended commits all of the data.
        fs = self._make_append_fs(b"")
        fs._request_pool = S3ThreadPool(1)
        release = threading.Event()
        closed = []
        errors = []
        close_collected = S3File._close_collected

        def close_when_released(file, complete, attempt):
            assert release.wait(EVENT_TIMEOUT)
            close_collected(file, complete, attempt)

        def close_and_commit(file):
            try:
                file.close()
                # The close is left to the thread that runs it.
                closed.append(file.closed)
                try:
                    file.commit()
                except RuntimeError as e:
                    errors.append(e)
            finally:
                release.set()

        class Closer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over.
                self.file.close()
                if where == "collection":
                    close_and_commit(self.file)

        gc.disable()
        try:
            with mock.patch.object(S3File, "_close_collected", close_when_released):
                f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4, autocommit=False)
                f.write(b"abcde")
                f.write(b"fg")
                Closer(f)
                # A daemon thread, so that a collection that waits forever
                # does not keep the process alive.
                collector = threading.Thread(target=gc.collect, daemon=True)
                collector.start()
                collector.join(EVENT_TIMEOUT)
                assert not collector.is_alive()
                if where == "pool":
                    fs._request_pool.submit(close_and_commit, f).result(EVENT_TIMEOUT)
                assert closed == [False]
                assert len(errors) == 1
                fs.core.complete_multipart_upload.assert_not_called()

                def close_and_commit_later():
                    # Waits for the handed-over close.
                    f.close()
                    f.commit()

                # A daemon thread, so that a close that waits forever does
                # not keep the process alive.
                committer = threading.Thread(target=close_and_commit_later, daemon=True)
                committer.start()
                committer.join(EVENT_TIMEOUT)
                assert not committer.is_alive()
        finally:
            gc.enable()
            release.set()
            shutdown_bounded(fs._request_pool)
        assert self._uploaded_object(fs, b"") == b"abcdefg"

    @pytest.mark.usefixtures("handed_over_closes_end")
    @pytest.mark.parametrize(
        ("method", "waiting"),
        [("close", False), ("commit", False), ("commit", True), ("close in pool", False)],
    )
    def test_close_handed_over_not_started(self, method, waiting):
        # GH-1364: when no thread could be started for a handed-over close,
        # a later close() or commit() of the file closes it first, also one
        # that already waits for it, instead of waiting forever, or
        # completing the upload, as at the end of a transaction, without the
        # data that the close uploads. In a thread of the request pool, where
        # the close could wait for a part queued behind it, close() leaves
        # the file open and commit() raises.
        fs = self._make_append_fs(b"")
        fs._request_pool = S3ThreadPool(1)
        errors = []

        def close_and_commit_in_pool(file):
            file.close()
            assert not file.closed
            try:
                file.commit()
            except RuntimeError as e:
                errors.append(e)

        handed_over = threading.Event()
        waited = threading.Event()
        start_new_thread = self._start_new_thread_unless_closing(_thread.start_new_thread)

        def start_new_thread_once_waited(function, args):
            if isinstance(getattr(function, "__self__", None), contextvars.Context):
                handed_over.set()
                if waiting:
                    assert waited.wait(EVENT_TIMEOUT)
            return start_new_thread(function, args)

        class Closer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over.
                self.file.close()

        gc.disable()
        try:
            with mock.patch.object(_thread, "start_new_thread", start_new_thread_once_waited):
                f = S3File(
                    fs,
                    "s3://bucket/key.txt",
                    mode="wb",
                    block_size=4,
                    autocommit=method != "commit",
                )
                f.write(b"abcde")
                f.write(b"fg")
                Closer(f)
                # Daemon threads, so that a call that waits forever does not
                # keep the process alive.
                collector = threading.Thread(target=gc.collect, daemon=True)
                collector.start()
                assert handed_over.wait(EVENT_TIMEOUT)
                caller = threading.Thread(target=getattr(f, method.split()[0]), daemon=True)
                if waiting:
                    # The caller waits for the close before its start fails.
                    closed_later = f._closed_later
                    wait = closed_later.wait

                    def observed_wait(timeout=None):
                        waited.set()
                        return wait(timeout)

                    closed_later.wait = observed_wait
                    caller.start()
                collector.join(EVENT_TIMEOUT)
                assert not collector.is_alive()
            if method == "close in pool":
                fs._request_pool.submit(close_and_commit_in_pool, f).result(EVENT_TIMEOUT)
                assert len(errors) == 1
            if not waiting:
                assert not f.closed
                caller.start()
            caller.join(EVENT_TIMEOUT)
            assert not caller.is_alive()
        finally:
            gc.enable()
            waited.set()
            shutdown_bounded(fs._request_pool)
        assert f.closed
        assert self._uploaded_object(fs, b"") == b"abcdefg"

    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_close_handed_over_failed_write_is_discarded(self):
        # GH-1364: when a write fails during the collection that handed over
        # the close of its file, as a text wrapper writes when it is
        # finalized, the handed-over close discards the write, which the
        # failing write cannot wait for. GH-1638: the write during the
        # collection takes no lock of the session; it finds the write failed
        # without it.
        fs = self._make_append_fs(b"")
        failed = threading.Event()
        aborted = threading.Event()
        errors = []

        def fail_part(**kwargs):
            failed.set()
            raise OSError("part failed")

        fs.core.upload_part.side_effect = fail_part
        fs.core.call.side_effect = lambda *args, **kwargs: aborted.set()
        written = []

        class Writer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                # Hands the close over, then writes another part.
                self.file.close()
                try:
                    written.append(self.file.write(b"fghij"))
                except S3WriteStateError as e:
                    errors.append(e)

        gc.disable()
        try:
            f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4)
            f.write(b"abcde")
            assert failed.wait(EVENT_TIMEOUT)
            # Once the session has recorded the failure.
            session = f._session
            poll_until(lambda: session.state is S3WriteState.FAILED, "the part did not fail")
            Writer(f)
            del f
            gc.collect()
            assert aborted.wait(EVENT_TIMEOUT)
        finally:
            gc.enable()
            shutdown_bounded(fs._request_pool)
        assert len(errors) == 1
        assert not written
        fs.core.call.assert_called_once_with(
            S3_CLIENT.abort_multipart_upload, Bucket="bucket", Key="key.txt", UploadId="uploadid"
        )
        fs.core.complete_multipart_upload.assert_not_called()

    @pytest.mark.parametrize("operation", ["commit", "discard", "write"])
    @pytest.mark.usefixtures("handed_over_closes_end")
    # The refused writes, also to a sealed write, raise in the finalizer; any
    # other error there fails the test. The outer mark takes precedence.
    @pytest.mark.filterwarnings(
        r"ignore:(?s).*\n(ValueError|pyathena\.filesystem\.s3_writer\.S3WriteStateError)\b"
        ":pytest.PytestUnraisableExceptionWarning"
    )
    @pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
    def test_collected_text_wrapper_writes_to_busy_file(self, operation):
        # GH-1638: a text wrapper of the file that the collector finalizes
        # writes its remaining text to the file in the thread that runs the
        # collection. When the collection ran while that thread held the
        # lock of the write session, such as in commit() of a file flushed
        # with flush(force=True), or in discard(), which seals the write
        # first, the write took the lock again and waited for itself; when
        # it ran while a write of the file uploaded the buffer, the text was
        # written into the part being read. During a collection, the write
        # takes no lock of the session, and is refused while the buffer is
        # uploaded, which discards the write of the file.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)
        take_waiters = S3WriteSession._take_waiters
        submit_part = S3WriteSession.submit_part

        def collect_and_take_waiters(session):
            # A collection while the session holds its lock, in a state in
            # which a write takes the lock to raise.
            if session.state in (S3WriteState.COMMITTING, S3WriteState.ABORTING):
                gc.collect()
            return take_waiters(session)

        def collect_and_submit_part(session, part_number, body):
            # A collection while the buffer is read for the parts.
            gc.collect()
            return submit_part(session, part_number, body)

        close_later = S3File._close_later
        handed_over = []

        def record_close_later(file):
            handed_over.append(file)
            close_later(file)

        write = S3File.write
        refused = []

        def record_refusal(file, data):
            try:
                return write(file, data)
            except (ValueError, S3WriteStateError) as e:
                if S3File._in_collection():
                    refused.append(type(e))
                raise

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
            if operation == "commit":
                file.write(b"abc")
            elif operation == "discard":
                file.write(b"x" * block_size)
            wrapper = io.TextIOWrapper(file, encoding="utf-8")
            wrapper.write("text")
            wrapper.cycle = wrapper
            del wrapper
            if operation == "commit":
                file.flush(force=True)
                with (
                    mock.patch.object(S3WriteSession, "_take_waiters", collect_and_take_waiters),
                    mock.patch.object(S3File, "write", record_refusal),
                ):
                    call_bounded(file.commit)
            elif operation == "discard":
                with (
                    mock.patch.object(S3WriteSession, "_take_waiters", collect_and_take_waiters),
                    mock.patch.object(S3File, "write", record_refusal),
                ):
                    call_bounded(file.discard)
            else:
                with (
                    mock.patch.object(S3WriteSession, "submit_part", collect_and_submit_part),
                    mock.patch.object(S3File, "_close_later", record_close_later),
                    mock.patch.object(S3File, "write", record_refusal),
                    pytest.raises(ValueError, match="garbage collection"),
                ):
                    call_bounded(file.write, b"x" * block_size)
                # The close of the wrapper is left to the flush, which closed
                # the file, instead of to another thread meanwhile.
                assert not handed_over
                with pytest.raises(S3WriteStateError):
                    file.commit()
        finally:
            gc.enable()
            fs.close()
        # The text was written after the forced flush, to a discarded write,
        # or while the buffer was uploaded, and refused.
        assert refused == [S3WriteStateError if operation == "discard" else ValueError]
        assert objects.get("key") == (b"abc" if operation == "commit" else None)

    def test_flush_after_final_flush_uploads_nothing(self):
        # GH-1638: a flush without force after flush(force=True), which keeps
        # the buffer for commit(), uploaded the buffer again when it held a
        # block, as a write during a garbage collection, which only buffers
        # its data, can leave it: the object held that data twice. It does
        # nothing.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)

        class Writer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                self.file.write(b"y" * 10)

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
            file.write(b"x" * (block_size - 5))
            Writer(file)
            gc.collect()
            file.flush(force=True)
            file.flush()
            file.commit()
        finally:
            gc.enable()
            fs.close()
        assert objects["key"] == b"x" * (block_size - 5) + b"y" * 10

    # The injected interrupts, which finalizers report as unraisable; any
    # other error there fails the test. The outer mark takes precedence.
    @pytest.mark.filterwarnings(
        r"ignore:(?s).*\nKeyboardInterrupt\b:pytest.PytestUnraisableExceptionWarning"
    )
    @pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
    def test_interrupted_collected_write_is_discarded(self):
        # GH-1638: a write during a garbage collection, which only buffers
        # its data, interrupted after it added the data to the buffer and
        # before it counted it, made a later flush drop the buffer, as for a
        # write outside a collection. The next flush closes the file without
        # committing it, outside the collection.
        block_size = S3Core.MULTIPART_UPLOAD_MIN_PART_SIZE
        data = b"x" * (block_size - 1)

        class Writer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                self.file.write(b"y")

        def case(interrupt):
            fs = S3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, _ = store_s3_objects(fs)
            gc.disable()
            try:
                file = S3File(fs, "s3://bucket/key", "wb", block_size=block_size, autocommit=False)
                file.write(data)
                Writer(file)
                interrupt(gc.collect)
                raised = False
                try:
                    file.flush()
                    file.close()
                    file.commit()
                except (S3WriteStateError, ValueError):
                    raised = True
                assert objects.get("key") in ((None,) if raised else (data, data + b"y"))
            finally:
                gc.collect()
                gc.enable()
                fs.close()

        assert interrupt_each_opcode(S3File.write, case) > 0

    def test_interrupted_append_open_keeps_object(self):
        # GH-1638: opening an object of less than a block for appending
        # writes it to the buffer of the file. An interrupt on entry to that
        # write left an open file with an empty buffer, which its close at
        # its finalization committed in place of the object. Wherever the
        # write is interrupted, the file is closed without committing it.
        def case(interrupt):
            fs = S3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, _ = store_s3_objects(fs, {"key": b"old"})
            try:
                file = interrupt(S3File, fs, "s3://bucket/key", "ab")
                if file is not None:
                    file.close()
                else:
                    # The traceback holds the file; finalizes it.
                    assert interrupt.error is not None
                    interrupt.error = None
                    gc.collect()
                assert objects["key"] == b"old"
            finally:
                fs.close()

        assert interrupt_each_opcode(S3File.write, case) > 0

    @pytest.mark.usefixtures("handed_over_closes_end")
    def test_close_handed_over_in_another_thread_waits_for_its_collection(self):
        # GH-1638: a later close(), commit(), or discard() of a file whose
        # close a collection in another thread handed over starts the close
        # itself only if nothing has started it after a recheck, so that the
        # later finalizers of that collection still write to the file first.
        fs = S3FileSystem(
            key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
        )
        objects, _ = store_s3_objects(fs)
        handed_over = threading.Event()

        class Writer:
            def __init__(self, file):
                self.file = file
                self.cycle = self

            def __del__(self):
                self.file.close()
                handed_over.set()
                # As a later finalizer of the collection.
                time.sleep(0.3)
                self.file.write(b"more")

        gc.disable()
        try:
            file = S3File(fs, "s3://bucket/key", "wb", autocommit=False)
            file.write(b"abc")
            Writer(file)
            # A daemon thread, so that a collection that waits forever fails
            # the test instead of hanging it.
            collector = threading.Thread(target=gc.collect, daemon=True)
            collector.start()
            assert handed_over.wait(EVENT_TIMEOUT)
            call_bounded(file.commit)
            collector.join(EVENT_TIMEOUT)
            assert not collector.is_alive()
        finally:
            gc.enable()
            fs.close()
        assert objects["key"] == b"abcmore"

    @pytest.mark.parametrize("held", ["write", "read", None], ids=["held", "held_read", "garbage"])
    @pytest.mark.usefixtures("handed_over_closes_end")
    # The injected interrupts, which finalizers and callbacks of the collector
    # report as unraisable; any other error there fails the test. The outer
    # mark takes precedence.
    @pytest.mark.filterwarnings(
        r"ignore:(?s).*\nKeyboardInterrupt\b:pytest.PytestUnraisableExceptionWarning"
    )
    @pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
    def test_interrupted_close_hand_over(self, held):
        # GH-1638: an interrupt while a collection handed over the close of
        # a file, or while its end started the handed-over closes, left a
        # close that nothing started, which the exit, and a later close of a
        # file that the caller still holds, waited for forever. They start
        # it, and it runs once. An interrupt in a finalizer or in a callback
        # of the collector does not reach the caller, and one on entry to
        # the callback that ends the collection leaves the next close of the
        # thread to the exit.
        def case(interrupt):
            fs = S3FileSystem(
                key="dummy", secret="dummy", region_name="us-east-1", skip_instance_cache=True
            )
            objects, requests = store_s3_objects(fs, {"key": b"old"} if held == "read" else None)
            gc.disable()
            try:
                if held == "read":
                    file = S3File(fs, "s3://bucket/key", "rb")
                    # Its text wrapper closes the file when it is finalized.
                    wrapper = io.TextIOWrapper(file, encoding="utf-8")
                elif held:
                    file = S3File(fs, "s3://bucket/key", "wb")
                    wrapper = io.TextIOWrapper(file, encoding="utf-8")
                    wrapper.write("abc")
                else:
                    file = S3File(fs, "s3://bucket/key", "wb")
                    file.write(b"abc")
                    file.cycle = file
                    del file
                if held:
                    wrapper.cycle = wrapper
                    del wrapper
                with mock.patch("pyathena.filesystem.s3._handed_over_closes_waited", False):
                    interrupt(gc.collect)
                    if held:
                        call_bounded(file.close)
                    call_bounded(S3File._wait_for_handed_over_closes)
                if held == "read":
                    assert objects["key"] == b"old"
                elif held:
                    # Its buffer is not finalized, so its data is complete.
                    assert objects["key"] == b"abc"
                else:
                    assert objects.get("key") in (None, b"abc")
                assert requests.count("put_object") <= 1
                if held:
                    assert file.closed
            finally:
                # Ends a collection that the interrupt left running.
                gc.collect()
                gc.enable()
                fs.close()

        for target in (S3File._close_later, S3File._track_collection, S3File._start_close):
            assert interrupt_each_opcode(target, case) > 0

    @pytest.mark.parametrize("autocommit", [True, False])
    def test_upload_chunk_multipart(self, autocommit):
        # A file larger than the block size is uploaded in parts and completed
        # when it is committed, without a PutObject request. Each part is
        # uploaded once, as the uploaded data is dropped from the buffer.
        fs = self._make_append_fs(b"")
        writes = [b"a" * 6, b"b" * 6, b"c" * 4]
        f = S3File(fs, "s3://bucket/key.txt", mode="wb", block_size=4, autocommit=autocommit)
        with f:
            for data in writes:
                f.write(data)
        if not autocommit:
            fs.core.complete_multipart_upload.assert_not_called()
            f.commit()
        # GH-1211: discarding or committing a committed file again sends no
        # request.
        f.discard()
        f.commit()
        assert self._uploaded_object(fs, b"") == b"".join(writes)
        fs.core.put_object.assert_not_called()
        fs.core.call.assert_not_called()


class TestCompressedBuffer:
    @pytest.mark.parametrize(
        ("compression", "decompress"),
        [("gzip", gzip.decompress), ("bz2", bz2.decompress), ("xz", lzma.decompress)],
    )
    def test_compress(self, compression, decompress):
        assert decompress(CompressedBuffer.compress(b"a" * 100, compression)) == b"a" * 100

    @pytest.mark.parametrize("compression", ["unknown", "infer"])
    def test_compress_unsupported(self, compression):
        # "infer" is resolved from a path by the caller, as open() does.
        with pytest.raises(ValueError, match="not supported"):
            CompressedBuffer.compress(b"a", compression)

    def test_compress_codec_closing_its_file(self):
        # GH-1037: some codecs, such as the zstandard stream writer, close the
        # file that they write to when they are closed.
        def closing_gzip(f, mode):
            g = gzip.GzipFile(fileobj=f, mode=mode)
            close = g.close
            g.close = lambda: (close(), f.close())
            return g

        with mock.patch.dict(compr, {"closing": closing_gzip}):
            assert gzip.decompress(CompressedBuffer.compress(b"a", "closing")) == b"a"


def test_file_target_repr_leaves_out_keys_and_data():
    # GH-1527: the representation, which logs may show, leaves out the
    # request parameters, which can hold a customer-provided key, and the
    # buffered data of an append.
    target = S3FileTarget(
        path="s3://bucket/key",
        bucket="bucket",
        key="key",
        version_id=None,
        request_kwargs={"SSECustomerKey": "secret-key"},
        append_data=b"secret-data",
    )
    assert "secret" not in repr(target)
    assert target.request_kwargs == {"SSECustomerKey": "secret-key"}
