# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pytest

from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_path_pairing import S3PathPairing


def _pairing(pairs):
    # The pairing of a move of the paths as lists.
    return S3PathPairing([p1 for p1, _ in pairs], [p2 for _, p2 in pairs])


class TestS3PathPairing:
    @pytest.mark.parametrize(
        ("path1", "path2", "expected"),
        [
            ("s3://bucket/a", "s3://bucket/b", True),
            (["s3://bucket/a"], "s3://bucket/b", True),
            ("s3://bucket/a", ["s3://bucket/b"], True),
            # Lists are paired as given.
            (["s3://bucket/a"], ["s3://bucket/b"], False),
        ],
    )
    def test_expands(self, path1, path2, expected):
        assert S3PathPairing(path1, path2).expands is expected

    @pytest.mark.parametrize(
        ("path1", "recursive", "maxdepth", "expected"),
        [
            ("s3://bucket/d", False, None, True),
            ("s3://bucket/d", True, None, False),
            ("s3://bucket/d", True, 1, True),
            (["s3://bucket/d"], False, None, False),
        ],
    )
    def test_skips_directories(self, path1, recursive, maxdepth, expected):
        assert (
            S3PathPairing(path1, "s3://bucket/out", recursive, maxdepth).skips_directories
            is expected
        )

    @pytest.mark.parametrize(
        ("path1", "path2", "expected"),
        [
            ("s3://bucket/a", "s3://bucket/b", True),
            # A version ID query is not a glob pattern.
            ("s3://bucket/a?versionId=v1", "s3://bucket/b", True),
            # A trailing slash decides the pairing without a lookup.
            ("s3://bucket/a/", "s3://bucket/b", False),
            ("s3://bucket/a", "s3://bucket/b/", False),
            # So does a glob pattern.
            ("s3://bucket/a*", "s3://bucket/b", False),
            (["s3://bucket/a"], "s3://bucket/b", False),
            ("s3://bucket/a", ["s3://bucket/b"], False),
            # GH-1469: nor is the slash that ends a version ID a separator,
            # unless the query names no version without it.
            ("s3://bucket/a?versionId=v1/", "s3://bucket/b", True),
            ("s3://bucket/a?versionId=/", "s3://bucket/b", False),
        ],
    )
    def test_looks_up_destination(self, path1, path2, expected):
        assert S3PathPairing(path1, path2).looks_up_destination is expected

    @pytest.mark.parametrize(
        ("path1", "path2", "sources", "destination_is_dir", "expected"),
        [
            # The directory and the objects below it, as fsspec's copy()
            # pairs them.
            (
                "s3://bucket/d",
                "s3://bucket/out",
                ["bucket/d", "bucket/d/a", "bucket/d/b"],
                False,
                [
                    ("bucket/d", "s3://bucket/out"),
                    ("bucket/d/a", "s3://bucket/out/a"),
                    ("bucket/d/b", "s3://bucket/out/b"),
                ],
            ),
            # A version is copied into a directory under its key,
            (
                "s3://bucket/b?versionId=v1",
                "s3://bucket/d",
                ["bucket/b?versionId=v1"],
                True,
                [("bucket/b?versionId=v1", "s3://bucket/d/b")],
            ),
            # or to the destination itself.
            (
                "s3://bucket/b?versionId=v1",
                "s3://bucket/c",
                ["bucket/b?versionId=v1"],
                False,
                [("bucket/b?versionId=v1", "s3://bucket/c")],
            ),
            # A trailing slash needs no lookup.
            (
                "s3://bucket/b?versionId=v1",
                "s3://bucket/d/",
                ["bucket/b?versionId=v1"],
                None,
                [("bucket/b?versionId=v1", "s3://bucket/d/b")],
            ),
            # A list of sources is copied into the destination by name.
            (
                ["s3://bucket/b?versionId=v1"],
                "s3://bucket/d",
                ["bucket/b?versionId=v1"],
                None,
                [("bucket/b?versionId=v1", "s3://bucket/d/b")],
            ),
            # Lists are paired as given, up to the end of the shorter one.
            (
                ["s3://bucket/a", "s3://bucket/b", "s3://bucket/c"],
                ["s3://bucket/x", "s3://bucket/y"],
                (),
                None,
                [("s3://bucket/a", "s3://bucket/x"), ("s3://bucket/b", "s3://bucket/y")],
            ),
            # Nothing to copy.
            ("s3://bucket/d", "s3://bucket/out", [], None, []),
        ],
    )
    def test_copy_pairs(self, path1, path2, sources, destination_is_dir, expected):
        assert S3PathPairing(path1, path2).copy_pairs(sources, destination_is_dir) == expected

    @pytest.mark.parametrize(
        ("recursive", "maxdepth", "sources", "destination_is_dir", "expected"),
        [
            # GH-1655: the object that a path ending with a separator names is
            # copied into a destination directory by its name, as the source
            # that the directories were left out of,
            (False, None, ["bucket/src"], True, [("bucket/src", "dir/src")]),
            (
                True,
                1,
                ["bucket/src", "bucket/src/a"],
                True,
                [
                    ("bucket/src", "dir/src"),
                    ("bucket/src/a", "dir/a"),
                ],
            ),
            # or as the only source of a recursive copy,
            (True, None, [S3Path("bucket", "src")], True, [(S3Path("bucket", "src"), "dir/src")]),
            # and onto a destination that is no directory, also when that is
            # not given, as before GH-1655.
            (False, None, ["bucket/src"], False, [("bucket/src", "dir")]),
            (False, None, ["bucket/src"], None, [("bucket/src", "dir")]),
            # A recursive copy that lists keys below it copies the directory
            # and its contents.
            (
                True,
                None,
                [S3Path("bucket", "src"), S3Path("bucket", "src/a")],
                True,
                [(S3Path("bucket", "src"), "dir"), (S3Path("bucket", "src/a"), "dir/a")],
            ),
            # The contents are named below the directory, also when one is
            # left within maxdepth; it was paired with the destination itself.
            (True, 1, [S3Path("bucket", "src/a")], True, [(S3Path("bucket", "src/a"), "dir/a")]),
        ],
    )
    def test_copy_pairs_of_contents(
        self, recursive, maxdepth, sources, destination_is_dir, expected
    ):
        pairing = S3PathPairing("s3://bucket/src/", "dir", recursive, maxdepth)
        assert pairing.copy_pairs(sources, destination_is_dir) == expected

    @pytest.mark.parametrize(
        ("path1", "path2", "recursive", "sources", "expected"),
        [
            # GH-1655: the object that a path ending with a separator names
            # is copied into a destination directory by its name.
            ("s3://bucket/src/", "s3://bucket/dir", False, ["bucket/src"], True),
            ("s3://bucket/src/", "s3://bucket/dir", True, [S3Path("bucket", "src")], True),
            # A trailing slash of the destination names a directory.
            ("s3://bucket/src/", "s3://bucket/dir/", False, ["bucket/src"], False),
            # The directory and its contents are copied onto the destination.
            (
                "s3://bucket/src/",
                "s3://bucket/dir",
                True,
                [S3Path("bucket", "src"), S3Path("bucket", "src/a")],
                False,
            ),
            # A source without a separator, as looks_up_destination.
            ("s3://bucket/src", "s3://bucket/dir", False, ["bucket/src"], True),
        ],
    )
    def test_looks_up_destination_for(self, path1, path2, recursive, sources, expected):
        pairing = S3PathPairing(path1, path2, recursive)
        assert pairing.looks_up_destination_for(sources) is expected

    @pytest.mark.parametrize(
        ("path1", "path2", "recursive", "maxdepth", "sources", "destination_is_dir", "expected"),
        [
            # GH-1706: the directory of a literal source is named below the
            # destination directory, as that of a path without glob
            # characters; as a glob pattern that matches several paths, it
            # was left out,
            (
                "s3://bucket/r[1]",
                "out/",
                True,
                None,
                ["bucket/r[1]", "bucket/r[1]/q", "bucket/r[1]/q/a"],
                None,
                [
                    ("bucket/r[1]", "out/r[1]"),
                    ("bucket/r[1]/q", "out/r[1]/q"),
                    ("bucket/r[1]/q/a", "out/r[1]/q/a"),
                ],
            ),
            # and the contents of a literal source ending with a separator
            # are named after their keys below it, which the common prefix of
            # a glob pattern's matches left out.
            (
                "s3://bucket/r[1]/",
                "out/",
                True,
                2,
                ["bucket/r[1]/q/a", "bucket/r[1]/q/b"],
                None,
                [("bucket/r[1]/q/a", "out/q/a"), ("bucket/r[1]/q/b", "out/q/b")],
            ),
            # A single literal source is copied onto a destination that is no
            # directory, as a single match of a glob pattern is not,
            (
                "s3://bucket/a[1].csv",
                "out/a.csv",
                False,
                None,
                ["bucket/a[1].csv"],
                False,
                [("bucket/a[1].csv", "out/a.csv")],
            ),
            # and into a destination directory by its name.
            (
                "s3://bucket/a[1].csv",
                "out",
                False,
                None,
                ["bucket/a[1].csv"],
                True,
                [("bucket/a[1].csv", "out/a[1].csv")],
            ),
        ],
    )
    def test_copy_pairs_of_literal_source(
        self, path1, path2, recursive, maxdepth, sources, destination_is_dir, expected
    ):
        pairing = S3PathPairing(path1, path2, recursive, maxdepth, assume_literal=True)
        assert pairing.copy_pairs(sources, destination_is_dir) == expected

    def test_looks_up_destination_of_literal_source(self):
        # GH-1706: whether a literal source is copied into the destination
        # depends on the destination, as for a path without glob characters.
        assert S3PathPairing("s3://bucket/a[1]", "out", assume_literal=True).looks_up_destination

    def test_copy_pairs_names_path_sources_by_key(self):
        # GH-1403: an S3Path source, such as a listed key, is named after its
        # bucket and key as they are, while a source string with a version ID
        # is named after its key.
        listed = S3Path("bucket", "d/x?versionId=null")
        pairing = S3PathPairing("s3://bucket/d", "out", recursive=True)
        assert pairing.copy_pairs(["bucket/d", listed], False) == [
            ("bucket/d", "out"),
            (listed, "out/x?versionId=null"),
        ]

    @pytest.mark.parametrize(
        ("path1", "path2", "sources", "destination_is_dir", "expected"),
        [
            # The destination root parsed, with the suffix of the listed key.
            (
                "s3://bucket/d",
                "s3://bucket/out",
                ["bucket/d", S3Path("bucket", "d/x?versionId=null")],
                False,
                [
                    ("bucket/d", "s3://bucket/out"),
                    (
                        S3Path("bucket", "d/x?versionId=null"),
                        S3Path("bucket", "out/x?versionId=null"),
                    ),
                ],
            ),
            # A bucket root, given with a trailing slash.
            (
                "s3://bucket/d/*",
                "s3://other/",
                [S3Path("bucket", "d/x?versionId=null")],
                None,
                [(S3Path("bucket", "d/x?versionId=null"), S3Path("other", "x?versionId=null"))],
            ),
            # A list of sources, copied into the destination by name.
            (
                ["s3://bucket/d"],
                "s3://bucket/out",
                ["bucket/d", S3Path("bucket", "d/x?versionId=null")],
                None,
                [
                    ("bucket/d", "s3://bucket/out/d"),
                    (
                        S3Path("bucket", "d/x?versionId=null"),
                        S3Path("bucket", "out/x?versionId=null"),
                    ),
                ],
            ),
            # GH-1491: a string source copied into a directory whose name ends
            # in a query that names no version; the destination string was
            # parsed as the version "/k" of "key".
            (
                "s3://bucket/k",
                "s3://bucket/key?versionId=/",
                ["bucket/k"],
                True,
                [("bucket/k", S3Path("bucket", "key?versionId=/k"))],
            ),
            # GH-1491: also at the bucket root, where the joined string is no
            # S3 path, since its query follows the bucket.
            (
                "s3://bucket/k",
                "s3://bucket/?versionId=/",
                ["bucket/k"],
                True,
                [("bucket/k", S3Path("bucket", "?versionId=/k"))],
            ),
            # GH-1491: a version of a key that ends in a query, named after
            # that key, which was parsed as the version v1 of "out/a".
            (
                "s3://bucket/a?versionId=v1?versionId=v2",
                "s3://bucket/out/",
                ["bucket/a?versionId=v1?versionId=v2"],
                None,
                [("bucket/a?versionId=v1?versionId=v2", S3Path("bucket", "out/a?versionId=v1"))],
            ),
        ],
    )
    def test_s3_copy_pairs(self, path1, path2, sources, destination_is_dir, expected):
        # GH-1403: the destination of an S3Path source is an S3Path, never a
        # string that parsing would read as a version.
        pairing = S3PathPairing(path1, path2, recursive=True)
        assert pairing.s3_copy_pairs(sources, destination_is_dir) == expected

    @pytest.mark.parametrize(
        ("path1", "sources", "recursive", "expected"),
        [
            # Left out after the destinations are named after the bucket, so
            # its only object is copied below the destination.
            (
                "s3://bucket",
                ["bucket", S3Path("bucket", "a")],
                True,
                [(S3Path("bucket", "a"), S3Path("bucket", "dst/a"))],
            ),
            # A list of sources without recursion keeps the bucket, which
            # cp_file() rejects.
            (["s3://bucket"], ["bucket"], False, [("bucket", "s3://bucket/dst/bucket")]),
        ],
    )
    def test_s3_copy_pairs_bucket(self, path1, sources, recursive, expected):
        # GH-1510: a recursive copy leaves out the bucket that its sources
        # expand to, which has no object to copy.
        pairing = S3PathPairing(path1, "s3://bucket/dst", recursive=recursive)
        assert pairing.s3_copy_pairs(sources, False) == expected

    def test_s3_copy_pairs_bucket_with_version(self):
        # GH-1491: a bucket path with a version is no source; it was paired,
        # and cp_file() rejected it.
        pairing = S3PathPairing(
            ["s3://bucket?versionId=v1", "s3://bucket/a"], "s3://bucket/dst", recursive=True
        )
        with pytest.raises(ValueError):  # noqa: PT011
            pairing.s3_copy_pairs(["bucket/a", "bucket?versionId=v1"], False)

    def test_s3_copy_pairs_bucket_destination_with_version(self):
        # GH-1491: a destination named below a bucket path with a version is
        # rejected, as the bucket path is. The source was named below it as
        # the key "?versionId=v1/key?versionId=".
        pairing = S3PathPairing(["s3://bucket/key?versionId="], "s3://bucket/?versionId=v1")
        with pytest.raises(ValueError):  # noqa: PT011
            pairing.s3_copy_pairs(["bucket/key?versionId="])

    def test_s3_copy_pairs_contents_into_versioned_destination(self):
        # GH-1491: a source copied to path2 itself, without a suffix, is
        # paired as copy_pairs() names it; cp_file() checks the destination
        # when it copies. GH-1655: the only source of a recursive copy of a
        # path that ends with a separator is the object of its key, copied to
        # a destination that is no directory.
        pairing = S3PathPairing("s3://src/k/", "s3://dst/out?versionId=v1", recursive=True)
        assert pairing.s3_copy_pairs(["src/k"], False) == [("src/k", "s3://dst/out?versionId=v1")]

    def test_s3_copy_pairs_versioned_destination(self):
        pairing = S3PathPairing("s3://bucket/d", "s3://bucket/out?versionId=v1", recursive=True)
        with pytest.raises(ValueError, match="versioned"):
            pairing.s3_copy_pairs([S3Path("bucket", "d/x")], False)

    def test_copy_pairs_needs_destination_lookup(self):
        with pytest.raises(ValueError, match="destination_is_dir"):
            S3PathPairing("s3://bucket/a", "s3://bucket/b").copy_pairs(["bucket/a"])

    def test_copy_pairs_needs_sources(self):
        # Not passing the expansion is not the same as expanding to nothing.
        with pytest.raises(ValueError, match="sources"):
            S3PathPairing("s3://bucket/a/", "s3://bucket/b/").copy_pairs()

    @pytest.mark.parametrize(
        ("enabled_buckets", "expected"),
        [
            # The "null" version of a key moved onto the key stays in place.
            ((), []),
            (("enabled",), [("enabled/key?versionId=null", "enabled/key")]),
            (("other",), [("other/key?versionId=null", "other/key")]),
        ],
    )
    def test_move_pairs_null_version_bucket_state(self, enabled_buckets, expected):
        moved = ("enabled/d/a", "s3://enabled/z")
        pairs = [
            ("enabled/key?versionId=null", "enabled/key"),
            ("other/key?versionId=null", "other/key"),
            ("enabled/unchanged?versionId=null", "s3://enabled/unchanged?versionID=null"),
            # An ordinary move.
            moved,
        ]
        pairing = _pairing(pairs)

        assert pairing.conflict_candidates(pairs, versioning_enabled_buckets=enabled_buckets) == []
        assert pairing.move_pairs(pairs, versioning_enabled_buckets=enabled_buckets) == [
            *expected,
            moved,
        ]
        assert pairing.move_pairs(pairs) == [moved]

    def test_move_pairs_distinguishes_null_version_source(self):
        pairs = [
            ("bucket/key?versionId=null", "bucket/out"),
            ("bucket/other", "bucket/key"),
        ]
        pairing = _pairing(pairs)

        with pytest.raises(ValueError, match="another path"):
            pairing.move_pairs(pairs, missing=set())
        assert pairing.move_pairs(pairs, versioning_enabled_buckets={"bucket"}) == pairs

    @pytest.mark.parametrize("method", ["conflict_candidates", "move_pairs"])
    def test_move_bucket_names_are_a_collection(self, method):
        pairs = [("logs/key?versionId=null", "logs/key")]
        with pytest.raises(TypeError, match="collection of bucket names"):
            getattr(_pairing(pairs), method)(pairs, versioning_enabled_buckets="logs-archive")

    @pytest.mark.parametrize(
        ("pairs", "match"),
        [
            (
                [("s3://bucket/b", "s3://bucket/o"), ("s3://bucket/z", "s3://bucket/o")],
                "same destination",
            ),
            (
                [("s3://bucket/b", "s3://bucket/z"), ("s3://bucket/z", "s3://bucket/n")],
                "another path that is moved",
            ),
            # GH-1509: a path with an empty version ID names its key.
            (
                [
                    (S3Path("bucket", "a"), S3Path("bucket", "k", "")),
                    (S3Path("bucket", "b"), S3Path("bucket", "k")),
                ],
                "same destination",
            ),
        ],
    )
    def test_move_pairs_conflicts(self, pairs, match):
        with pytest.raises(ValueError, match=match):
            _pairing(pairs).move_pairs(pairs, missing=set())

    def test_move_pairs_directory_through_access_point(self):
        # GH-1763: the candidates keep the name that they are looked up by,
        # and a missing one is the same path under either name.
        pairs = [("s3://ap-s3alias/d", "s3://bucket/e"), ("s3://bucket/x", "s3://ap-s3alias/e")]
        names = {"ap-s3alias": "bucket"}
        pairing = _pairing(pairs)

        assert pairing.conflict_candidates(pairs, bucket_names=names) == [
            "ap-s3alias/d",
            "bucket/x",
        ]
        for missing in ("ap-s3alias/d", "bucket/d"):
            assert pairing.move_pairs(pairs, missing={missing}, bucket_names=names) == pairs

    def test_move_pairs_directory_without_object(self):
        # A source without a version may be a directory, with or without
        # another source below it; one without an object at its key is not
        # copied, so its destination does not conflict.
        pairs = [
            ("s3://bucket/d", "s3://bucket/e"),
            ("s3://bucket/d/x", "s3://bucket/e"),
            ("s3://bucket/e/y", "s3://bucket/out"),
        ]

        assert _pairing(pairs).conflict_candidates(pairs) == ["bucket/d", "bucket/d/x"]
        with pytest.raises(ValueError, match="missing"):
            _pairing(pairs).move_pairs(pairs)
        with pytest.raises(ValueError, match="same destination"):
            _pairing(pairs).move_pairs(pairs, missing=set())
        assert _pairing(pairs).move_pairs(pairs, missing={"bucket/d"}) == pairs
        assert _pairing(pairs).move_pairs(pairs, missing={"bucket/d/x"}) == pairs
        # The missing sources can be given in any form that names them.
        assert _pairing(pairs).move_pairs(pairs, missing={"s3://bucket/d"}) == pairs

    def test_move_pairs_keeps_listed_keys_apart_from_versions(self):
        # GH-1403: the S3Path of a key that ends in a null version query is
        # compared as that key, not as the null version, which is the key
        # without the query.
        pairs = [
            (S3Path("bucket", "a/x"), S3Path("bucket", "b/x")),
            (S3Path("bucket", "a/x?versionId=null"), S3Path("bucket", "b/x?versionId=null")),
        ]
        assert _pairing(pairs).move_pairs(pairs) == pairs

    def test_move_pairs_path_conflict_candidates(self):
        # GH-1403: the candidates of S3Path sources are S3Path objects, and
        # missing ones may be given as such; a key that ends in what looks
        # like a version ID query is no version.
        directory = S3Path("bucket", "d?versionId=v1")
        listed = S3Path("bucket", "d?versionId=v1/x")
        pairs = [(directory, S3Path("bucket", "e")), (listed, S3Path("bucket", "e"))]
        assert _pairing(pairs).conflict_candidates(pairs) == [directory, listed]
        assert _pairing(pairs).move_pairs(pairs, missing={directory}) == pairs

    def test_move_pairs_missing_is_a_collection(self):
        pairs = [("s3://bucket/d", "s3://bucket/e"), ("s3://bucket/d/x", "s3://bucket/e")]
        with pytest.raises(TypeError, match="collection"):
            _pairing(pairs).move_pairs(pairs, missing="bucket/d")

    def test_conflict_candidates_one_per_pair(self):
        # A source given twice is looked up twice, as each pair is checked.
        pairs = [
            ("s3://bucket/d", "s3://bucket/out"),
            ("s3://bucket/d", "s3://bucket/out"),
            ("s3://bucket/d/x", "s3://bucket/x"),
        ]
        assert _pairing(pairs).conflict_candidates(pairs) == ["bucket/d", "bucket/d"]

    def test_move_pairs_version_names_an_object(self):
        # A version is never taken for a directory, even with another source
        # below its key, so it is not looked up.
        pairs = [
            ("s3://bucket/d?versionId=null", "s3://bucket/out"),
            ("s3://bucket/d/x", "s3://bucket/x"),
            ("s3://bucket/a", "s3://bucket/out"),
        ]

        assert _pairing(pairs).conflict_candidates(pairs) == ["bucket/a"]
        with pytest.raises(ValueError, match="same destination"):
            _pairing(pairs).move_pairs(pairs, missing=set())

    def test_move_pairs_version_of_missing_directory_key(self):
        # The "null" version of a key without a current object still names an
        # object, so it writes its destination although the key is missing.
        pairs = [
            ("src/d", "dst/out"),
            ("src/d?versionId=null", "dst/out"),
            ("src/a", "dst/out"),
            ("src/d/x", "dst/x"),
        ]

        assert _pairing(pairs).conflict_candidates(pairs) == ["src/d", "src/a"]
        with pytest.raises(ValueError, match="same destination"):
            _pairing(pairs).move_pairs(pairs, missing={"src/d"})

    def test_delete_paths(self):
        assert S3PathPairing.delete_paths(
            ["s3://bucket/d", "s3://bucket/b?versionId=v1", "s3://bucket/c"]
        ) == (["s3://bucket/b?versionId=v1"], ["s3://bucket/d", "s3://bucket/c"])

    @pytest.mark.parametrize("path", ["s3://bucket", "s3://bucket/", "s3://bucket//"])
    def test_delete_paths_bucket(self, path):
        with pytest.raises(ValueError, match="Cannot delete the bucket"):
            S3PathPairing.delete_paths(path)

    def test_delete_paths_s3path(self):
        # GH-1491: an S3Path names its key as written: the key "/" of
        # S3Path("bucket", "/") is deleted, while "bucket//" is the bucket.
        versioned = S3Path("bucket", "k", "v1")
        assert S3PathPairing.delete_paths([S3Path("bucket", "/"), versioned]) == (
            [versioned],
            [S3Path("bucket", "/")],
        )
        with pytest.raises(ValueError, match="Cannot delete the bucket"):
            S3PathPairing.delete_paths(S3Path("bucket"))

    @pytest.mark.parametrize(
        ("path1", "path2", "sources", "destination_is_dir", "expected"),
        [
            # GH-1491: a single S3Path source is paired as a single path
            # string, named after its key, also one that ends in a slash.
            (
                S3Path("bucket", "dir/"),
                "s3://bucket/dst",
                [S3Path("bucket", "dir/")],
                False,
                [(S3Path("bucket", "dir/"), S3Path("bucket", "dst"))],
            ),
            (
                S3Path("bucket", "a"),
                "s3://bucket/dst",
                [S3Path("bucket", "a")],
                True,
                [(S3Path("bucket", "a"), S3Path("bucket", "dst/a"))],
            ),
            # An S3Path destination is the object of its key as written, or,
            # as a directory, the directory of its key without the slashes.
            (
                "s3://bucket/a",
                S3Path("bucket", "out/"),
                ["bucket/a"],
                False,
                [("bucket/a", S3Path("bucket", "out/"))],
            ),
            (
                "s3://bucket/a",
                S3Path("bucket", "out/"),
                ["bucket/a"],
                True,
                [("bucket/a", S3Path("bucket", "out/a"))],
            ),
        ],
    )
    def test_s3_copy_pairs_single_s3path(self, path1, path2, sources, destination_is_dir, expected):
        pairing = S3PathPairing(path1, path2)
        assert pairing.looks_up_destination
        assert pairing.s3_copy_pairs(sources, destination_is_dir) == expected

    def test_s3_copy_pairs_into_versioned_s3path(self):
        # GH-1491: nothing is written below a version.
        pairing = S3PathPairing("s3://bucket/a", S3Path("bucket", "out", "v1"))
        with pytest.raises(ValueError, match="versioned"):
            pairing.s3_copy_pairs(["bucket/a"], True)
