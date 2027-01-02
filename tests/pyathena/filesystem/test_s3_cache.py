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
        cache.put_listing("b", "/", [_directory("d")])
        cache.put_listing("b/d", "/", [_directory("d/s"), _file("d/a")])
        cache.put_listing("b/d", "", [_file("d/a"), _file("d/s/x")])
        cache.put_listing("b/d/s", "/", [_file("d/s/x")])
        cache.put_lookup(S3Path("b"), {}, S3Object.directory("b"))
        cache.put_lookup(S3Path("b", "d/a"), {}, a)
        cache.put_lookup(S3Path("b", "d/a"), PARAMS, a)
        cache.put_lookup(S3Path("b", "d/a", "v1"), {}, a)
        cache.put_lookup(S3Path("b", "d/s/x"), {}, _file("d/s/x"))
        cache.put_listing("b2/d", "/", [_file("d/a", "b2")])
        cache.put_lookup(S3Path("b2", "d/a"), {}, _file("d/a", "b2"))
        return cache

    def _evicted(self, cache):
        return {name for name, get in self.ENTRIES.items() if get(cache) is None}

    @pytest.mark.parametrize(
        ("observe", "evicted"),
        [
            pytest.param(
                lambda c: c.invalidate_path(S3Path("b", "d/a")),
                {"listing b", "listing b/d", "recursive b/d", "lookup a", "params a"},
                id="invalidate_path_key",
            ),
            pytest.param(
                lambda c: c.invalidate_path(S3Path("b", "d/a", "v1")),
                {"listing b", "listing b/d", "recursive b/d", "lookup a", "params a", "version a"},
                id="invalidate_path_version",
            ),
            pytest.param(
                lambda c: c.invalidate_bucket("b"),
                set(ENTRIES) - {"listing b2/d", "lookup b2"},
                id="invalidate_bucket",
            ),
            pytest.param(
                lambda c: c.evict_missing_object(S3Path("b", "d/a")),
                {"listing b/d", "recursive b/d", "lookup a", "params a"},
                id="missing_object",
            ),
            # The absence of an object says nothing of the keys below its name.
            pytest.param(
                lambda c: c.evict_missing_object(S3Path("b", "d/s")),
                set(),
                id="missing_object_directory",
            ),
            pytest.param(
                lambda c: c.evict_missing_object(S3Path("b", "d/a", "v1")),
                {"lookup a", "params a", "version a"},
                id="missing_object_current_version",
            ),
            pytest.param(
                lambda c: c.evict_missing_object(S3Path("b", "d/a", "v0")),
                set(),
                id="missing_object_other_version",
            ),
            pytest.param(
                lambda c: c.evict_missing_bucket("b"),
                set(ENTRIES) - {"listing b2/d", "lookup b2"},
                id="missing_bucket",
            ),
            # ListBuckets lists only the buckets that the caller owns.
            pytest.param(
                lambda c: c.evict_missing_bucket("b3"), set(), id="missing_bucket_unlisted"
            ),
            pytest.param(
                lambda c: c.put_listing("b/d", "/", [_directory("d/s"), _file("d/a", size=2)]),
                {"recursive b/d", "lookup a", "params a"},
                id="listed_changed",
            ),
            pytest.param(
                lambda c: c.put_listing("b/d", "/", []),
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
                lambda c: c.evict_contradicted_by_directory(
                    "b/d/s", [_file("d/s/x")], complete=True
                ),
                set(),
                id="directory_found_listed",
            ),
            pytest.param(
                lambda c: c.evict_contradicted_by_directory("b/d/n", [], complete=False),
                {"listing b/d", "recursive b/d"},
                id="directory_found_unlisted",
            ),
            # The lookups below the directory are not compared.
            pytest.param(
                lambda c: c.evict_empty_prefix("b/d/s"),
                {"listing b/d", "recursive b/d", "listing b/d/s"},
                id="empty_prefix",
            ),
            pytest.param(
                lambda c: c.evict_empty_prefix("b/d/n"), set(), id="empty_prefix_unlisted"
            ),
            # A bucket invalidated by the caller keeps what lies below it.
            pytest.param(
                lambda c: c.invalidate_path(S3Path("b")),
                {"listing b", "lookup b"},
                id="invalidate_path_bucket",
            ),
            pytest.param(
                lambda c: c.invalidate_name("b"),
                {"listing b", "lookup b"},
                id="invalidate_name_bucket",
            ),
            pytest.param(lambda c: c.invalidate_name(""), {"buckets"}, id="invalidate_name_root"),
        ],
    )
    def test_observation_evicts(self, observe, evicted):
        cache = self._filled()
        assert self._evicted(cache) == set()
        observe(cache)
        assert self._evicted(cache) == evicted

    @pytest.mark.parametrize(
        ("observe", "cached"),
        [
            pytest.param(lambda c: c.invalidate_bucket("b"), False, id="invalidate_bucket"),
            pytest.param(lambda c: c.invalidate_name("b/other"), False, id="invalidate_name"),
            pytest.param(
                lambda c: c.invalidate_path(S3Path("b", "other")), False, id="invalidate_path"
            ),
            pytest.param(lambda c: c.clear(), False, id="clear"),
            pytest.param(
                lambda c: c.invalidate_path(S3Path("b2", "other")), True, id="other_bucket"
            ),
            # A result of S3 is no change of the bucket by this filesystem.
            pytest.param(
                lambda c: c.evict_missing_object(S3Path("b", "other")), True, id="missing"
            ),
            pytest.param(lambda c: c.evict_missing_bucket("b"), True, id="missing_bucket"),
            pytest.param(lambda c: c.evict_empty_prefix("b/other"), True, id="empty_prefix"),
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
        cache.put_listing("b/d", "/", [_file("d/a")], since)
        assert (cache.get_lookup(path, {}) is not None) is cached
        assert (cache.get_listing("b/d", "/") is not None) is cached

    def test_get_entry_of_listing(self):
        cache = S3ListingCache(DirCache())
        # A key that is both an object and a key prefix is the object, also
        # when the listing continues with the prefix on a later page.
        cache.put_listing("b", "/", [_file("k"), _directory("k")])
        assert cache.get_entry(S3Path("b", "k")) == _file("k")
        # Listings describe the current versions, not whether another exists.
        assert cache.get_entry(S3Path("b", "k", "v1")) is None

    def test_get_entry_of_recursive_listing(self):
        # GH-1765: a recursive listing answers only for the files it lists.
        cache = S3ListingCache(DirCache())
        cache.put_listing("b/d", "", [_file("d/a"), _file("d/s/x")])
        assert cache.get_entry(S3Path("b", "d/a")) == _file("d/a")
        assert cache.get_entry(S3Path("b", "d/s/x")) == _file("d/s/x")
        assert cache.get_entry(S3Path("b", "d/s/x", "v1")) is None
        # A directory, or a missing file, is looked up.
        assert cache.get_entry(S3Path("b", "d/s")) is None
        assert cache.get_entry(S3Path("b", "d/none")) is None
        # The listing of the parent, and then the nearest recursive listing,
        # are used first.
        nearest, parent = _file("d/s/x"), _file("d/s/x")
        cache.put_listing("b/d/s", "", [nearest])
        assert cache.get_entry(S3Path("b", "d/s/x")) is nearest
        cache.put_listing("b/d/s", "/", [parent])
        assert cache.get_entry(S3Path("b", "d/s/x")) is parent

    def test_get_entry_prefers_lookup(self):
        # The lookup knows more of the object, such as its version.
        cache = self._filled()
        assert cache.get_entry(S3Path("b", "d/a"))["version_id"] == "v1"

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
        cache.invalidate_name(name, trailing)
        assert [p for p in forgotten + kept if cache.get_lookup(p, {})] == kept
