# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

from pathlib import Path

import pytest

from pyathena.filesystem.s3_path import S3Path


class TestS3Path:
    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("s3://bucket", S3Path("bucket")),
            ("s3://bucket/", S3Path("bucket")),
            ("s3a://bucket", S3Path("bucket")),
            ("s3a://bucket/", S3Path("bucket")),
            ("bucket", S3Path("bucket")),
            ("bucket/", S3Path("bucket")),
            ("s3://bucket/path/to/obj", S3Path("bucket", "path/to/obj")),
            ("s3a://bucket/path/to/obj", S3Path("bucket", "path/to/obj")),
            ("bucket/path/to/obj", S3Path("bucket", "path/to/obj")),
            ("bucket/path/to/dir/", S3Path("bucket", "path/to/dir/")),
            ("bucket//", S3Path("bucket", "/")),
            ("s3://bucket/obj?versionId=v1", S3Path("bucket", "obj", "v1")),
            ("s3a://bucket/obj?versionId=v1", S3Path("bucket", "obj", "v1")),
            ("bucket/obj?versionId=v1", S3Path("bucket", "obj", "v1")),
            ("bucket/obj?versionID=v1", S3Path("bucket", "obj", "v1")),
            ("bucket/obj?versionid=v1", S3Path("bucket", "obj", "v1")),
            ("bucket/obj?version_id=v1", S3Path("bucket", "obj", "v1")),
            # GH-1491: a version ID may end in a slash, and one that has only
            # slashes names no version: the query is part of the key.
            ("bucket/obj?versionId=v1/", S3Path("bucket", "obj", "v1/")),
            ("bucket/obj?versionId=/v1", S3Path("bucket", "obj", "/v1")),
            ("bucket/obj?versionId=/", S3Path("bucket", "obj?versionId=/")),
            ("bucket/obj?version_id=//", S3Path("bucket", "obj?version_id=//")),
            ("bucket/?versionId=/", S3Path("bucket", "?versionId=/")),
            # GH-1491: the key "/" may have a version.
            ("bucket//?versionId=v1", S3Path("bucket", "/", "v1")),
            # Only a trailing version ID query is a version; any other "?" is
            # part of the key.
            ("bucket/dir/what?.txt", S3Path("bucket", "dir/what?.txt")),
            ("bucket/obj?x=1", S3Path("bucket", "obj?x=1")),
            ("s3://bucket/obj?foo=bar", S3Path("bucket", "obj?foo=bar")),
            ("s3a://bucket/obj?foo=bar", S3Path("bucket", "obj?foo=bar")),
            ("bucket/a?b?versionId=v1", S3Path("bucket", "a?b", "v1")),
            ("bucket/obj?versionId=", S3Path("bucket", "obj?versionId=")),
            ("bucket/obj?versionId=a?versionId=b", S3Path("bucket", "obj?versionId=a", "b")),
            ("bucket/?", S3Path("bucket", "?")),
            # Keys may contain newlines, also at the end.
            ("bucket/a\nb", S3Path("bucket", "a\nb")),
            ("bucket/a\n", S3Path("bucket", "a\n")),
            ("bucket/a\n?versionId=v1", S3Path("bucket", "a\n", "v1")),
            # GH-1491: the protocol of fsspec's chained URLs.
            ("s3::bucket", S3Path("bucket")),
            ("s3::bucket/obj", S3Path("bucket", "obj")),
            ("s3a::bucket/dir/", S3Path("bucket", "dir/")),
            ("s3::bucket/obj?versionId=v1", S3Path("bucket", "obj", "v1")),
        ],
    )
    def test_parse(self, path, expected):
        assert S3Path.parse(path) == expected
        # The public pattern reads the same parts.
        match = S3Path.PATTERN.search(path)
        assert (match["bucket"], match["key"] or None, match["version_id"]) == (
            expected.bucket,
            expected.key,
            expected.version_id,
        )

    def test_of(self):
        # GH-1403: a string is parsed, and an S3Path, such as a listed key
        # that ends in what looks like a version ID query, is kept as it is.
        listed = S3Path("bucket", "a/x?versionId=null")
        assert S3Path.of(listed) is listed
        assert S3Path.of("s3://bucket/a/x?versionId=null") == S3Path("bucket", "a/x", "null")

    @pytest.mark.parametrize(
        ("path", "suffix", "expected"),
        [
            (S3Path("bucket", "up"), "/x?versionId=v1", S3Path("bucket", "up/x?versionId=v1")),
            (S3Path("bucket"), "/x?versionId=v1", S3Path("bucket", "x?versionId=v1")),
            (S3Path("bucket", "up"), "", S3Path("bucket", "up")),
        ],
    )
    def test_with_key_suffix(self, path, suffix, expected):
        # GH-1404: the suffix is added to the key as it is, never parsed.
        assert path.with_key_suffix(suffix) == expected

    def test_with_key_suffix_of_version(self):
        with pytest.raises(ValueError, match="versioned"):
            S3Path("bucket", "up", "v1").with_key_suffix("/x")

    def test_empty_key_is_the_bucket(self):
        # GH-1401: an empty key names the bucket, which the path prints as.
        assert S3Path("bucket", "") == S3Path("bucket")

    def test_empty_version_id_is_no_version(self):
        # GH-1509: an empty version ID names the key, which the path prints as.
        assert S3Path("bucket", "k", "") == S3Path("bucket", "k")
        assert S3Path("bucket", "k", "v1").with_version_id("") == S3Path("bucket", "k")

    @pytest.mark.parametrize(
        "path",
        [
            "",
            "s3://",
            "http://bucket",
            "bucket?x=1",
            "s3://bucket?",
            "s3://bucket?foo=bar",
            "s3a://bucket?",
            "s3a://bucket?foo=bar",
            # GH-1491: a version ID query is read only after a key. A bucket
            # path with one parsed as a version of the bucket.
            "bucket?versionId=v1",
            "s3://bucket?versionId=v1",
            "s3://bucket/?versionId=v1",
            "bucket/?versionId=v1/",
            "bucket?versionId=/",
            # GH-1491: one protocol is removed; another one after it names no
            # bucket.
            "s3://s3://bucket/key",
            "s3::s3://bucket/key",
            "s3a://s3://bucket/key",
            "s3://s3a://bucket/key",
            "s3://s3::bucket/key",
            "s3::",
        ],
    )
    def test_parse_invalid(self, path):
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            S3Path.parse(path)

    def test_parse_protocols(self):
        # GH-1491: the protocols of a filesystem class may differ from the
        # default ones.
        assert S3Path.parse("other://bucket/key", ("other",)) == S3Path("bucket", "key")
        assert S3Path.parse("other::bucket/key", "other") == S3Path("bucket", "key")
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            S3Path.parse("s3://bucket/key", ("other",))
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            S3Path.parse("other://s3://bucket/key", ("other", "s3"))

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("s3://bucket/key", "bucket/key"),
            ("s3a::bucket/key", "bucket/key"),
            ("bucket/key/", "bucket/key/"),
            ("s3://", ""),
            # A protocol after the key's first character is part of the key.
            ("s3://bucket/s3://key", "bucket/s3://key"),
            ("http://bucket/key", "http://bucket/key"),
        ],
    )
    def test_remove_protocol(self, path, expected):
        # GH-1491: at most one protocol is removed, and nothing else.
        assert S3Path.remove_protocol(path) == expected

    @pytest.mark.parametrize(
        "path", ["s3://s3://bucket/key", "s3://s3a://bucket/key", "s3a::s3://bucket/key"]
    )
    def test_remove_protocol_doubled(self, path):
        # GH-1491: another protocol after the removed one raises here, so
        # that a method that removes a protocol twice cannot reach the key.
        with pytest.raises(ValueError, match="Invalid S3 path format"):
            S3Path.remove_protocol(path)

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("bucket/key", "s3://bucket/key"),
            ("s3://bucket/key", "s3://bucket/key"),
            ("s3a://bucket/key", "s3a://bucket/key"),
            # GH-1491: was s3://s3::bucket/key.
            ("s3::bucket/key", "s3://bucket/key"),
            ("s3a::bucket/key", "s3a://bucket/key"),
        ],
    )
    def test_unstrip_protocol(self, name, expected):
        assert S3Path.unstrip_protocol(name) == expected

    @pytest.mark.parametrize("key", [None, ""])
    def test_version_without_key(self, key):
        # GH-1491: a version names an object, which a bucket path does not;
        # S3Path("bucket", None, "v1") named the bucket.
        with pytest.raises(ValueError, match="needs a key"):
            S3Path("bucket", key, "v1")
        with pytest.raises(ValueError, match="needs a key"):
            S3Path("bucket", key).with_version_id("v1")

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            (S3Path("bucket"), True),
            (S3Path("bucket", "/"), True),
            (S3Path("bucket", "//"), True),
            # GH-1491: a version of the key "/" is an object.
            (S3Path("bucket", "/", "v1"), False),
            (S3Path("bucket", "key"), False),
            (S3Path("bucket", "dir/"), False),
        ],
    )
    def test_is_bucket(self, path, expected):
        assert path.is_bucket is expected

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            (S3Path("bucket--usw2-az1--x-s3", "key"), True),
            (S3Path("bucket--usw2-az1--x-s3"), True),
            (S3Path("bucket", "key--x-s3"), False),
            (S3Path("bucket--x-s3-other"), False),
            # GH-1529: an access point of a directory bucket.
            (S3Path("ap--usw2-az1--xa-s3", "key"), True),
            (S3Path("bucket--xa-s3-other"), False),
        ],
    )
    def test_is_directory_bucket(self, path, expected):
        assert path.is_directory_bucket is expected

    @pytest.mark.parametrize(
        ("path", "name", "string", "uri"),
        [
            (S3Path("bucket"), "bucket", "bucket", "s3://bucket"),
            (S3Path("bucket", "dir/"), "bucket/dir/", "bucket/dir/", "s3://bucket/dir/"),
            (
                S3Path("bucket", "key", "v1"),
                "bucket/key",
                "bucket/key?versionId=v1",
                "s3://bucket/key?versionId=v1",
            ),
        ],
    )
    def test_names(self, path, name, string, uri):
        assert path.name == name
        assert str(path) == string
        assert path.uri == uri

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("bucket/key", ("bucket/key", None)),
            ("s3://bucket/key?versionId=v1", ("s3://bucket/key", "v1")),
            ("bucket/dir/?version_id=v1", ("bucket/dir/", "v1")),
            ("bucket/what?.txt", ("bucket/what?.txt", None)),
            ("bucket/a?b?versionID=v1", ("bucket/a?b", "v1")),
            # Not an S3 path, which parse() would reject.
            ("", ("", None)),
            ("name?versionid=v1", ("name", "v1")),
        ],
    )
    def test_split_version_id(self, path, expected):
        assert S3Path.split_version_id(path) == expected

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("bucket/dir//", ("bucket/dir", "//")),
            ("bucket/key", ("bucket/key", "")),
            # GH-1469: the slashes of a version ID are not split.
            ("s3://bucket/key?versionId=v1/", ("s3://bucket/key?versionId=v1/", "")),
            ("bucket/key?version_id=x/y//", ("bucket/key?version_id=x/y//", "")),
            # Without the slash, the query names no version: it is a key.
            ("bucket/key?versionId=/", ("bucket/key?versionId=", "/")),
        ],
    )
    def test_split_trailing_separators(self, path, expected):
        assert S3Path.split_trailing_separators(path) == expected

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("bucket/key", False),
            ("bucket/key?versionId=v1", True),
            ("bucket/what?.txt", False),
            # GH-1491: an ID of only slashes names no version.
            ("bucket/key?versionId=/", False),
            ("bucket/key?versionId=v1/", True),
            (Path("bucket/key"), False),
            (Path("bucket/key?version_id=v1"), True),
        ],
    )
    def test_has_version_id(self, path, expected):
        assert S3Path.has_version_id(path) is expected

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("bucket/key*", True),
            ("bucket/key?", True),
            ("bucket/key?versionId=?", True),
            ("bucket/key", False),
            ("bucket/key?versionId=v1", False),
            # GH-1491: nor is a path that ends in a query that names no
            # version, whose "?" is a character of the key.
            ("bucket/key?versionId=", False),
            ("bucket/key?versionId=/", False),
            ("bucket/a*/key?version_id=", False),
        ],
    )
    def test_is_glob(self, path, expected):
        assert S3Path.is_glob(path) is expected

    def test_with_version_id(self):
        path = S3Path("bucket", "key", "v1")
        assert path.with_version_id("v2") == S3Path("bucket", "key", "v2")
        assert path.with_version_id(None) == S3Path("bucket", "key")
        # The path is a frozen value.
        assert path == S3Path("bucket", "key", "v1")
        with pytest.raises(AttributeError):
            path.key = "other"  # type: ignore[misc]

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            # A write to the key replaces its "null" version.
            (S3Path("bucket", "key", "null"), S3Path("bucket", "key")),
            # Any other path is its own target.
            (S3Path("bucket", "key", "v1"), S3Path("bucket", "key", "v1")),
            (S3Path("bucket", "key"), S3Path("bucket", "key")),
            (S3Path("bucket"), S3Path("bucket")),
        ],
    )
    def test_target(self, path, expected):
        assert path.target == expected
