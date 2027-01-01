# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pytest
from fsspec.dircache import DirCache

from pyathena.filesystem.s3_cache import S3ListingCache
from pyathena.filesystem.s3_object import S3Object, S3ObjectType
from pyathena.filesystem.s3_path import S3Path

PARAMS = {"RequestPayer": "requester"}


def _file(key, bucket="b", size=1, version_id=None):
    return S3Object(
        init={"Key": key, "Size": size},
        type=S3ObjectType.S3_OBJECT_TYPE_FILE,
        bucket=bucket,
        key=key,
        version_id=version_id,
    )


def _directory(key):
    return S3Object.directory("b", key)


class TestS3ListingCache:
    # The entries of _filled(), which agree with each other, by the method
    # that reads each of them.
    ENTRIES = {
        "buckets": lambda c: c.get_buckets(),
        "listing b": lambda c: c.get_listing("b", "/"),
        "listing b/d": lambda c: c.get_listing("b/d", "/"),
        "recursive b/d": lambda c: c.get_listing("b/d", ""),
        "listing b/d/s": lambda c: c.get_listing("b/d/s", "/"),
        "lookup b": lambda c: c.get_lookup(S3Path("b"), {}),
        "lookup a": lambda c: c.get_lookup(S3Path("b", "d/a"), {}),
        "params a": lambda c: c.get_lookup(S3Path("b", "d/a"), PARAMS),
        "version a": lambda c: c.get_lookup(S3Path("b", "d/a", "v1"), {}),
        "lookup x": lambda c: c.get_lookup(S3Path("b", "d/s/x"), {}),
        "listing b2/d": lambda c: c.get_listing("b2/d", "/"),
        "lookup b2": lambda c: c.get_lookup(S3Path("b2", "d/a"), {}),
    }

    @staticmethod
    def _filled():
        # A cache of the keys d/a, whose current version is v1, and d/s/x.
        cache = S3ListingCache(DirCache())
        a = _file("d/a", version_id="v1")
        cache.put_buckets([S3Object.directory("b"), S3Object.directory("b2")])
        cache.listed("b", "/", [_directory("d")])
        cache.listed("b/d", "/", [_directory("d/s"), _file("d/a")])
        cache.listed("b/d", "", [_file("d/a"), _file("d/s/x")])
        cache.listed("b/d/s", "/", [_file("d/s/x")])
        cache.put_lookup(S3Path("b"), {}, S3Object.directory("b"))
        cache.put_lookup(S3Path("b", "d/a"), {}, a)
        cache.put_lookup(S3Path("b", "d/a"), PARAMS, a)
        cache.put_lookup(S3Path("b", "d/a", "v1"), {}, a)
        cache.put_lookup(S3Path("b", "d/s/x"), {}, _file("d/s/x"))
        cache.listed("b2/d", "/", [_file("d/a", "b2")])
        cache.put_lookup(S3Path("b2", "d/a"), {}, _file("d/a", "b2"))
        return cache

    def _evicted(self, cache):
        return {name for name, get in self.ENTRIES.items() if get(cache) is None}

    @pytest.mark.parametrize(
        ("observe", "evicted"),
        [
            pytest.param(
                lambda c: c.written(S3Path("b", "d/a")),
                {"listing b", "listing b/d", "recursive b/d", "lookup a", "params a"},
                id="written_key",
            ),
            pytest.param(
                lambda c: c.written(S3Path("b", "d/a", "v1")),
                {"listing b", "listing b/d", "recursive b/d", "lookup a", "params a", "version a"},
                id="written_version",
            ),
            pytest.param(
                lambda c: c.written(S3Path("b")),
                set(ENTRIES) - {"listing b2/d", "lookup b2"},
                id="written_bucket",
            ),
            pytest.param(
                lambda c: c.object_missing(S3Path("b", "d/a")),
                {"listing b/d", "recursive b/d", "lookup a", "params a"},
                id="object_missing",
            ),
            # The absence of an object says nothing of the keys below its name.
            pytest.param(
                lambda c: c.object_missing(S3Path("b", "d/s")), set(), id="object_missing_directory"
            ),
            pytest.param(
                lambda c: c.object_missing(S3Path("b", "d/a", "v1")),
                {"lookup a", "params a", "version a"},
                id="object_missing_current_version",
            ),
            pytest.param(
                lambda c: c.object_missing(S3Path("b", "d/a", "v0")),
                set(),
                id="object_missing_other_version",
            ),
            pytest.param(
                lambda c: c.bucket_missing("b"),
                set(ENTRIES) - {"listing b2/d", "lookup b2"},
                id="bucket_missing",
            ),
            # ListBuckets lists only the buckets that the caller owns.
            pytest.param(lambda c: c.bucket_missing("b3"), set(), id="bucket_missing_unlisted"),
            pytest.param(
                lambda c: c.listed("b/d", "/", [_directory("d/s"), _file("d/a", size=2)]),
                {"recursive b/d", "lookup a", "params a"},
                id="listed_changed",
            ),
            pytest.param(
                lambda c: c.listed("b/d", "/", []),
                {
                    "listing b",
                    "listing b/d",
                    "recursive b/d",
                    "listing b/d/s",
                    "lookup a",
                    "params a",
                    "lookup x",
                },
                id="listed_empty",
            ),
            pytest.param(
                lambda c: c.directory_found(
                    S3Path("b", "d/s"), "b/d/s", [_file("d/s/x")], complete=True
                ),
                set(),
                id="directory_found_listed",
            ),
            pytest.param(
                lambda c: c.directory_found(S3Path("b", "d/n"), "b/d/n", [], complete=False),
                {"listing b/d", "recursive b/d"},
                id="directory_found_unlisted",
            ),
            # The lookups below the directory are not compared.
            pytest.param(
                lambda c: c.prefix_empty("b/d/s"),
                {"listing b/d", "recursive b/d", "listing b/d/s"},
                id="prefix_empty",
            ),
            pytest.param(lambda c: c.prefix_empty("b/d/n"), set(), id="prefix_empty_unlisted"),
            # A bucket invalidated by the caller keeps what lies below it.
            pytest.param(
                lambda c: c.forget_path(S3Path("b")), {"listing b", "lookup b"}, id="forget_path"
            ),
            pytest.param(lambda c: c.forget("b"), {"listing b", "lookup b"}, id="forget_bucket"),
            pytest.param(lambda c: c.forget(""), {"buckets"}, id="forget_root"),
        ],
    )
    def test_observation_evicts(self, observe, evicted):
        cache = self._filled()
        assert self._evicted(cache) == set()
        observe(cache)
        assert self._evicted(cache) == evicted

    def test_directory_found_by_slashes(self):
        # The key "/" names the directory of the bucket, whose name lies not
        # below the listing that holds the key.
        cache = S3ListingCache(DirCache())
        cache.listed("b/", "/", [_file("/x")])
        cache.directory_found(S3Path("b", "/"), "b", [], complete=False)
        assert cache.get_listing("b/", "/") is None

    @pytest.mark.parametrize(
        ("observe", "cached"),
        [
            pytest.param(lambda c: c.written(S3Path("b", "other")), False, id="written"),
            pytest.param(lambda c: c.written(S3Path("b")), False, id="written_bucket"),
            pytest.param(lambda c: c.forget("b/other"), False, id="forget"),
            pytest.param(lambda c: c.forget_path(S3Path("b", "other")), False, id="forget_path"),
            pytest.param(lambda c: c.clear(), False, id="clear"),
            pytest.param(lambda c: c.written(S3Path("b2", "other")), True, id="other_bucket"),
            # A result of S3 is no change of the bucket by this filesystem.
            pytest.param(lambda c: c.object_missing(S3Path("b", "other")), True, id="missing"),
            pytest.param(lambda c: c.bucket_missing("b"), True, id="bucket_missing"),
            pytest.param(lambda c: c.prefix_empty("b/other"), True, id="prefix_empty"),
        ],
    )
    def test_result_requested_before_observation(self, observe, cached):
        # A result whose request started before an invalidation of its bucket
        # may not show the change, so it is not cached.
        cache = S3ListingCache(DirCache())
        path = S3Path("b", "d/a")
        since = cache.generation("b")
        observe(cache)
        cache.put_lookup(path, {}, _file("d/a"), since)
        cache.listed("b/d", "/", [_file("d/a")], since)
        assert (cache.get_lookup(path, {}) is not None) is cached
        assert (cache.get_listing("b/d", "/") is not None) is cached

    @pytest.mark.parametrize(
        ("listing", "path", "expected"),
        [
            pytest.param([_file("k")], S3Path("b", "k"), _file("k"), id="file"),
            pytest.param([_directory("k")], S3Path("b", "k"), _directory("k"), id="directory"),
            # A key can be both an object and a key prefix.
            pytest.param(
                [_directory("k"), _file("k")], S3Path("b", "k"), _file("k"), id="file_last"
            ),
            pytest.param(
                [_file("k"), _directory("k")], S3Path("b", "k"), _file("k"), id="file_first"
            ),
            # Listings describe the current versions.
            pytest.param([_file("k")], S3Path("b", "k", "v1"), None, id="version"),
            # A marker is not listed with the directory that it names.
            pytest.param([_file("k/x")], S3Path("b", "k/"), None, id="unlisted_marker"),
        ],
    )
    def test_get_entry_of_listing(self, listing, path, expected):
        cache = S3ListingCache(DirCache())
        cache.listed(path.name.rpartition("/")[0], "/", listing)
        assert cache.get_entry(path) == expected

    def test_get_entry_missing_from_listing(self):
        # A complete listing of the directory shows that the key does not
        # exist, while ListBuckets does not list the buckets of others.
        cache = S3ListingCache(DirCache())
        cache.listed("b", "/", [_file("k")])
        cache.put_buckets([S3Object.directory("b")])
        with pytest.raises(FileNotFoundError):
            cache.get_entry(S3Path("b", "missing"))
        assert cache.get_entry(S3Path("other")) is None

    def test_get_entry_prefers_lookup(self):
        # The lookup knows more of the object, such as its version.
        cache = self._filled()
        assert cache.get_entry(S3Path("b", "d/a"))["version_id"] == "v1"
        cache.forget("b/d/a")
        cache.put_lookup(S3Path("b", "d/a"), PARAMS, _file("d/a"))
        # The result of a lookup with parameters answers only those.
        assert cache.get_entry(S3Path("b", "d/a")) is None

    @pytest.mark.parametrize(
        ("name", "trailing", "forgotten"),
        [
            pytest.param(
                "b/k?versionId=v1",
                0,
                [
                    S3Path("b", "k", "v1"),
                    S3Path("b", "k"),
                    S3Path("b", "k?versionId=v1"),
                    S3Path("b", "k?version_id=v1"),
                ],
                id="version",
            ),
            pytest.param("b/k", 2, [S3Path("b", "k"), S3Path("b", "k//")], id="trailing_slashes"),
        ],
    )
    def test_forget_spellings(self, name, trailing, forgotten):
        # A path string can name each of these objects.
        cache = S3ListingCache(DirCache())
        kept = [S3Path("b", "k", "v2"), S3Path("b", "other")]
        for path in forgotten + kept:
            cache.put_lookup(path, {}, _file(path.key, version_id=path.version_id))
        cache.forget(name, trailing)
        assert [p for p in forgotten + kept if cache.get_lookup(p, {})] == kept
