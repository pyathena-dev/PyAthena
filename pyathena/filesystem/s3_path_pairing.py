# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The pairing of the paths that the S3 filesystem copies, moves and deletes."""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, cast

from fsspec.implementations.local import trailing_sep
from fsspec.utils import other_paths

from pyathena.filesystem.s3_object import S3Object
from pyathena.filesystem.s3_path import S3Path


@dataclass(frozen=True)
class S3PathPairing:
    """The pairing of the paths of one ``copy()``, ``get()`` or ``mv()``.

    The sources are paired with their destinations as fsspec's ``copy()``
    pairs them, except that a path with a version ID names that version of an
    object: it is not a glob pattern, and its destination is named after its
    key without the version, that a string ``path1`` that ends with a
    separator is paired as :meth:`copy_pairs` describes, and that a string
    ``path1`` with glob characters is no glob pattern with
    :attr:`assume_literal`. A source may also be an
    :class:`~pyathena.filesystem.s3_path.S3Path`, such as a key that a listing
    returns, which names its bucket and key as they are, also when the key
    ends in what looks like a version ID query, and which is never parsed
    again (see :meth:`s3_copy_pairs`). ``path1`` and ``path2`` may each be a
    single ``S3Path`` too, which is paired as a single path string is,
    except that it is never a glob pattern and that its trailing slash is
    part of its key, not a separator: it names the object of its key as
    written and, as a destination that is a directory, the directory of its
    key without the trailing slashes. A move compares the paths by what they
    name (see :attr:`~pyathena.filesystem.s3_path.S3Path.target`), keeping
    ``null`` versions distinct from their keys in the caller's
    versioning-enabled buckets.
    :meth:`delete_paths` splits the paths of an ``rm()``.

    The pairing is a frozen dataclass of the paths as given, and holds no
    filesystem. The caller makes the lookups that it asks for
    (:attr:`expands`, :attr:`skips_directories`,
    :meth:`looks_up_destination_for` and :meth:`conflict_candidates`) with
    its own requests and cache: it
    expands the sources, leaves out the directories when
    :attr:`skips_directories` says so, and passes the results in. A
    ``sources``, ``destination_is_dir`` or ``missing`` that a rule needs and
    that is not passed raises ``ValueError``.

    Attributes:
        path1: The source path, glob pattern, ``S3Path``, or list of them,
            as given to the copy.
        path2: The destination path or ``S3Path``, or list of them.
        recursive: Whether the copy includes the contents of directories.
        maxdepth: The maximum depth of the expansion.
        assume_literal: Whether the expansion takes a string ``path1`` as a
            path, as the expansion with ``assume_literal=True`` does, so that
            one with glob characters, such as ``bucket/reports[2025]``, is
            paired as a path without them is. A trailing separator and a
            version ID keep their meaning.

    Example:
        >>> pairing = S3PathPairing("s3://bucket/dir/", "s3://bucket/copy/", recursive=True)
        >>> sources = fs.expand_path(pairing.path1, recursive=True)
        >>> pairing.copy_pairs(sources)
    """

    path1: str | S3Path | list[str | S3Path]
    path2: str | S3Path | list[str | S3Path]
    recursive: bool = False
    maxdepth: int | None = None
    assume_literal: bool = False

    @property
    def expands(self) -> bool:
        """Whether the sources are expanded.

        False if both paths are lists, which are paired as given, without
        expansion or lookups.
        """
        return not (isinstance(self.path1, list) and isinstance(self.path2, list))

    @property
    def skips_directories(self) -> bool:
        """Whether the directories among the expanded sources are left out.

        True for a single source, a string or an ``S3Path``, copied without
        ``recursive``, or with a ``maxdepth``. A directory is a source that
        the filesystem reports as a directory, or a string source or listed
        entry that ends with a slash; the caller's ``S3Path`` names the object
        of its key as written.
        """
        return isinstance(self.path1, (str, S3Path)) and (
            not self.recursive or self.maxdepth is not None
        )

    @property
    def looks_up_destination(self) -> bool:
        """Whether the pairing depends on the destination being a directory.

        True for an ``S3Path`` source or a string source that is neither a
        glob pattern nor ends with a slash, copied to an ``S3Path`` or a
        string destination that does not end with a slash. :meth:`copy_pairs`
        then needs ``destination_is_dir``, also in the cases that
        :meth:`looks_up_destination_for` adds.
        """
        return (
            isinstance(self.path1, S3Path)
            or (
                isinstance(self.path1, str)
                and not self._is_glob
                and not self.ends_with_separator(self.path1)
            )
        ) and self._is_destination_without_separator

    @property
    def _is_glob(self) -> bool:
        """Whether ``path1`` is a glob pattern.

        True for a string with glob characters (see
        :meth:`~pyathena.filesystem.s3_path.S3Path.is_glob`), unless
        :attr:`assume_literal`.
        """
        return (
            isinstance(self.path1, str) and not self.assume_literal and S3Path.is_glob(self.path1)
        )

    @property
    def _is_destination_without_separator(self) -> bool:
        """Whether ``path2`` is a single path that does not end with a slash.

        True for an ``S3Path`` or a string that does not end with a slash,
        which may name a directory.
        """
        return isinstance(self.path2, S3Path) or (
            isinstance(self.path2, str) and not trailing_sep(self.path2)
        )

    def looks_up_destination_for(self, sources: Sequence[str | S3Path]) -> bool:
        """Return whether the pairing of the sources depends on the destination being a directory.

        As :attr:`looks_up_destination`, and also true for a ``path1`` that
        ends with a separator and whose expansion names the object of its key
        (see :meth:`copy_pairs`), which is paired as a ``path1`` without the
        separator is. :meth:`copy_pairs` then takes ``destination_is_dir``
        into account, and pairs the object as with a destination that is no
        directory without it.

        Args:
            sources: The expansion of ``path1``, as for :meth:`copy_pairs`.

        Returns:
            Whether :meth:`copy_pairs` of the sources needs
            ``destination_is_dir``.
        """
        return self.looks_up_destination or (
            self._is_destination_without_separator and self._contents_index(sources) is not None
        )

    def copy_pairs(
        self,
        sources: Sequence[str | S3Path] | None = None,
        destination_is_dir: bool | None = None,
    ) -> list[tuple[str | S3Path, Any]]:
        """Pair the sources with their destinations as fsspec's ``copy()`` does.

        A source string with a version ID is named after its key without the
        version, and an ``S3Path`` source after its bucket and key (its
        ``name``), whose suffix the destination keeps as it is.

        A string ``path1`` that ends with a separator, such as
        ``bucket/src/``, names the contents of the directory ``src``, whose
        destinations are named after their keys below ``src``, also when a
        single one is left, such as when ``maxdepth`` leaves out the
        directories. Where the expansion names the object ``src`` instead,
        the object is paired as ``bucket/src`` would be: into a destination
        directory by its name. It does so for a source that
        :attr:`skips_directories` keeps, and for the only source of a
        recursive copy; a recursive copy that lists keys below ``src`` copies
        the directory ``src``.

        Args:
            sources: The expansion of ``path1``, without the directories that
                :attr:`skips_directories` leaves out; needed when
                :attr:`expands`.
            destination_is_dir: Whether ``path2`` is a directory, which
                decides the pairing when :meth:`looks_up_destination_for` the
                sources is true. Needed when :attr:`looks_up_destination` is
                true and there are sources; None is taken as False otherwise.

        Returns:
            The sources and their destinations, which keep the form of
            ``path2``: an ``S3Path`` ``path2`` is returned as it is where it is
            the destination, and the destinations named below it are strings
            (see :meth:`s3_copy_pairs`). When both paths are lists, they are
            paired as given, up
            to the end of the shorter list, as in fsspec's ``copy()``. Empty
            if there are no sources.

        Raises:
            ValueError: If ``sources`` or ``destination_is_dir`` is needed and
                None.
        """
        path1, path2 = self.path1, self.path2
        if not self.expands:
            # Both are lists, as expands checks.
            return list(
                zip(
                    cast(list[str | S3Path], path1),
                    cast(list[Any], path2),
                    strict=False,
                )
            )
        if sources is None:
            raise ValueError("sources is needed to pair the paths.")
        if not sources:
            return []
        if destination_is_dir is None and self.looks_up_destination:
            raise ValueError("destination_is_dir is needed to pair the paths.")
        source_is_str = isinstance(path1, (str, S3Path))
        glob = self._is_glob
        # As in fsspec's copy(); destination_is_dir is None only when
        # looks_up_destination is false, where the other terms decide.
        dest_is_dir = (isinstance(path2, str) and trailing_sep(path2)) or (
            isinstance(path2, (str, S3Path)) and bool(destination_is_dir)
        )
        # A trailing separator names the contents of a directory.
        contents = isinstance(path1, str) and self.ends_with_separator(path1)
        exists = source_is_str and (
            (glob and len(sources) == 1) or (not glob and dest_is_dir and not contents)
        )
        names = [
            p.name if isinstance(p, S3Path) else S3Path._split_version_id(p)[0] for p in sources
        ]
        # The destinations of a single S3Path source that are named below the
        # destination are named after its directory, the key without the
        # trailing slashes: fsspec names them after the common prefix of the
        # names. A version names one object, which a recursive copy to a
        # new path writes at that path.
        directory = self._contents_path()
        if (
            isinstance(path1, S3Path)
            and isinstance(path2, (str, S3Path))
            and (exists or (self.recursive and not path1.version_id))
        ):
            root = [S3Object.directory_of(path1).to_path().name]
        elif directory is not None and isinstance(path2, (str, S3Path)):
            # Likewise, the contents of a directory are named after their keys
            # below it, not after the common prefix of the sources.
            root = [directory.name]
        else:
            root = []
        target = self._destination_name(path2) if isinstance(path2, S3Path) else path2
        destinations = other_paths(root + names, target, exists=exists, flatten=not source_is_str)[
            len(root) :
        ]
        if dest_is_dir and (i := self._contents_index(sources)) is not None:
            # Into the directory by its name, as a path1 without the separator.
            destinations[i] = other_paths([names[i]], target, exists=True)[0]
        if isinstance(path2, S3Path):
            # The destination that is path2 itself is its key as written.
            destinations = [path2 if d == target else d for d in destinations]
        return list(zip(sources, destinations, strict=True))

    def s3_copy_pairs(
        self,
        sources: Sequence[str | S3Path] | None = None,
        destination_is_dir: bool | None = None,
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Pair the sources with their S3 destinations, as :meth:`copy_pairs` does.

        A recursive copy whose sources are expanded leaves out the pair of a
        bucket without a version, which has no object to copy, as
        ``cp_file()`` skips the other directories that it pairs. The pair is
        left out after :meth:`copy_pairs` has named the destinations from all
        the sources, the bucket included.

        A destination that :meth:`copy_pairs` names below ``path2``, when
        ``path2`` is a string, is ``path2`` parsed, with the suffix that
        :meth:`copy_pairs` appends to it added to its key as it is (see
        :meth:`~pyathena.filesystem.s3_path.S3Path.with_key_suffix`). It is an
        ``S3Path`` for an ``S3Path`` source, so that a key such as
        ``a/x?versionId=null`` is copied to the key ``b/x?versionId=null``
        instead of being parsed as a version, and for a string source whose
        named destination would be parsed as another path, such as
        ``k`` copied into ``b?versionId=/``, whose destination is the key
        ``b?versionId=/k``. The other destinations are strings, as
        :meth:`copy_pairs` returns them.

        Args:
            sources: As for :meth:`copy_pairs`.
            destination_is_dir: As for :meth:`copy_pairs`.

        Returns:
            The sources and their destinations.

        Raises:
            ValueError: If ``sources`` or ``destination_is_dir`` is needed and
                None, or if a destination is named below ``path2`` or is
                that of an ``S3Path`` source, and ``path2`` is not an S3 path
                or names a version, which cannot be written. The destination
                of a string source that is ``path2`` itself, without a
                suffix, is not parsed here.
        """
        pairs = self.copy_pairs(sources, destination_is_dir)
        if self.recursive and self.expands:
            pairs = [(p1, p2) for p1, p2 in pairs if (s := S3Path.of(p1)).key or s.version_id]
        path2 = self.path2
        if isinstance(path2, S3Path):
            return self._s3_path_destinations(pairs, path2)
        if not isinstance(path2, str):
            return list(pairs)
        # Every destination that copy_pairs() names after a source starts with
        # path2 without its trailing slashes, followed by the suffix.
        root_name = path2.rstrip("/")

        def below(p1: str | S3Path, p2: str) -> bool:
            """Return whether a destination is named below ``path2`` or is that of an ``S3Path``.

            Args:
                p1: The source.
                p2: The destination that copy_pairs() names.

            Returns:
                False for a string source whose destination is ``path2``,
                with or without its trailing slashes.
            """
            return isinstance(p1, S3Path) or p2 not in (path2, root_name)

        if not any(below(p1, p2) for p1, p2 in pairs):
            return list(pairs)
        root = S3Path.parse(root_name)
        if root.version_id:
            raise ValueError("Cannot copy to a versioned file.")

        def destination(p1: str | S3Path, p2: str) -> str | S3Path:
            """Return the destination of a source, as the class docstring describes.

            Args:
                p1: The source.
                p2: The destination that copy_pairs() names.

            Returns:
                The destination string, or the parsed destination path.
            """
            if not below(p1, p2):
                return p2
            named = root.with_key_suffix(p2[len(root_name) :])
            if isinstance(p1, S3Path):
                return named
            try:
                return p2 if S3Path.parse(p2) == named else named
            except ValueError:
                return named

        return [(p1, destination(p1, p2)) for p1, p2 in pairs]

    def _contents_path(self) -> S3Path | None:
        """Return the directory whose contents a ``path1`` that ends with a separator names.

        Returns:
            The path of a string ``path1`` that ends with a separator and is
            no glob pattern, without the trailing slashes, such as a bucket,
            or None for other ``path1`` forms.
        """
        path1 = self.path1
        if not (isinstance(path1, str) and not self._is_glob and self.ends_with_separator(path1)):
            return None
        return S3Path.parse(S3Path.strip_protocol(path1))

    def _contents_index(self, sources: Sequence[str | S3Path]) -> int | None:
        """Return the index of the source naming the object of a ``path1`` ending with a separator.

        The sources left after :attr:`skips_directories` has left out the
        directories are no directories. A recursive expansion that lists keys
        below the key lists the key as their directory; alone, it is the
        object that the expansion found.

        Args:
            sources: The expansion of ``path1``, as for :meth:`copy_pairs`.

        Returns:
            The index of the source, or None if ``path1`` does not end with a
            separator, or its expansion names no such object.
        """
        directory = self._contents_path()
        # A bucket names no object.
        if (
            directory is None
            or not directory.key
            or (not self.skips_directories and len(sources) != 1)
        ):
            return None
        return next((i for i, s in enumerate(sources) if S3Path.of(s) == directory), None)

    @staticmethod
    def _destination_name(path2: S3Path) -> str:
        """Return the name below which :meth:`copy_pairs` names the destinations in an ``S3Path``.

        Args:
            path2: The destination.

        Returns:
            The name of the directory of its key without the trailing slashes
            (see :meth:`S3Object.directory_of`).
        """
        return S3Object.directory_of(path2).to_path().name

    @classmethod
    def _s3_path_destinations(
        cls, pairs: list[tuple[str | S3Path, Any]], path2: S3Path
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Return the S3 destinations of the pairs whose ``path2`` is an ``S3Path``.

        Args:
            pairs: The pairs, as :meth:`copy_pairs` names their destinations.
            path2: The destination.

        Returns:
            The pairs whose destination is ``path2`` itself, the object of its
            key as written, or the path named below its directory, with the
            suffix that :meth:`copy_pairs` appends added to the key as it is.

        Raises:
            ValueError: If a destination is named below ``path2`` and
                ``path2`` names a version, which cannot be written.
        """
        directory = S3Object.directory_of(path2)
        root_name = cls._destination_name(path2)
        out: list[tuple[str | S3Path, str | S3Path]] = []
        for p1, p2 in pairs:
            if isinstance(p2, S3Path) or p2 == root_name:
                out.append((p1, path2))
                continue
            if path2.version_id:
                raise ValueError("Cannot copy to a versioned file.")
            out.append((p1, directory.path_below(p2[len(root_name) :])))
        return out

    def conflict_candidates(
        self,
        pairs: Sequence[tuple[str | S3Path, str | S3Path]],
        *,
        versioning_enabled_buckets: Collection[str] = (),
        bucket_names: Mapping[str, str] | None = None,
    ) -> list[str | S3Path]:
        """Return the sources of a move or a copy whose conflicts depend on an object at their key.

        A source without a version may be a directory, such as a prefix given
        in a list or one with other sources below it. If no object exists at
        its key, it is not copied, so it writes no destination and is left
        out of the conflict checks of :meth:`move_pairs` and
        :meth:`check_copy_pairs`. A path with a version always names an
        object.

        Args:
            pairs: The sources and destinations of the move or the copy, as
                :meth:`copy_pairs` or :meth:`s3_copy_pairs` of this pairing
                returns them. A string is parsed; an ``S3Path`` is used as
                it is.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
                Their ``null`` versions are distinct from their unversioned
                keys. Use the same collection for :meth:`move_pairs` or
                :meth:`check_copy_pairs`.
            bucket_names: The bucket of each access point in the pairs, by
                the name of the access point, so that a path through the
                access point and the path of the bucket compare as one.
                Use the same mapping for :meth:`move_pairs` or
                :meth:`check_copy_pairs`.

        Returns:
            The sources without a version whose destination conflicts, one
            per pair in the order of the pairs, as their
            :attr:`~pyathena.filesystem.s3_path.S3Path.target`: in
            ``bucket/key`` form for a source string, and as an ``S3Path`` for
            an ``S3Path`` source. Empty if nothing needs to be looked up.

        Raises:
            TypeError: If ``versioning_enabled_buckets`` is a string.
        """
        return [
            pair.path1 if isinstance(pair.path1, S3Path) else str(S3Path.of(pair.path1))
            for pair in self._moves(pairs, versioning_enabled_buckets, bucket_names)[2]
        ]

    def move_pairs(
        self,
        pairs: Sequence[tuple[str | S3Path, str | S3Path]],
        missing: Collection[str | S3Path] | None = None,
        *,
        versioning_enabled_buckets: Collection[str] = (),
        bucket_names: Mapping[str, str] | None = None,
    ) -> list[tuple[str | S3Path, str | S3Path]]:
        """Check the pairs of a move and leave out the sources that stay in place.

        Args:
            pairs: The sources and destinations of the move, as
                :meth:`copy_pairs` or :meth:`s3_copy_pairs` of this pairing
                returns them.
            missing: The :meth:`conflict_candidates` without an object at their
                key, as strings in any form that names them or as ``S3Path``
                objects; needed when there are candidates.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
                Their ``null`` versions are distinct from their unversioned
                keys. Use the same collection for :meth:`conflict_candidates`.
            bucket_names: The bucket of each access point in the pairs, by
                the name of the access point, so that a path through the
                access point and the path of the bucket compare as one.
                Use the same mapping for :meth:`conflict_candidates`.

        Returns:
            The pairs, except those whose destination is the source itself or,
            for a ``null`` version in a bucket without enabled versioning,
            the key of the source.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, including one left in place,
                except for a source without a version in ``missing``, which
                writes no destination. Also if ``missing`` is needed and None.
            TypeError: If ``missing`` is a string instead of a collection.
                Also if ``versioning_enabled_buckets`` is a string.
        """
        named = self._check(pairs, missing, versioning_enabled_buckets, bucket_names, "move")
        return [(pair.path1, pair.path2) for pair in named if pair.source != pair.destination]

    def check_copy_pairs(
        self,
        pairs: Sequence[tuple[str | S3Path, str | S3Path]],
        missing: Collection[str | S3Path] | None = None,
        *,
        versioning_enabled_buckets: Collection[str] = (),
        bucket_names: Mapping[str, str] | None = None,
    ) -> None:
        """Check the pairs of a copy whose objects are copied in parallel.

        A copy has the conflicts of a move (see :meth:`move_pairs`), since a
        parallel copy has no order in which one pair would overwrite another
        or read a source after another pair has written it. A pair whose
        destination is its own source is no conflict: it rewrites the object
        in place, such as with ``MetadataDirective="REPLACE"``.

        Args:
            pairs: The sources and destinations of the copy, as
                :meth:`copy_pairs` or :meth:`s3_copy_pairs` of this pairing
                returns them.
            missing: The :meth:`conflict_candidates` without an object at their
                key, as strings in any form that names them or as ``S3Path``
                objects; needed when there are candidates.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
                Use the same collection for :meth:`conflict_candidates`.
            bucket_names: The bucket of each access point in the pairs, by
                the name of the access point, so that a path through the
                access point and the path of the bucket compare as one.
                Use the same mapping for :meth:`conflict_candidates`.

        Raises:
            ValueError: If two sources have the same destination, or a
                destination is another source, except for a source without a
                version in ``missing``, which writes no destination. Also if
                ``missing`` is needed and None.
            TypeError: If ``missing`` is a string instead of a collection.
                Also if ``versioning_enabled_buckets`` is a string.
        """
        self._check(pairs, missing, versioning_enabled_buckets, bucket_names, "copy")

    def _check(
        self,
        pairs: Sequence[tuple[str | S3Path, str | S3Path]],
        missing: Collection[str | S3Path] | None,
        versioning_enabled_buckets: Collection[str],
        bucket_names: Mapping[str, str] | None,
        operation: str,
    ) -> list[_NamedPair]:
        """Raise for the conflicts of a move or a copy.

        Args:
            pairs: The sources and destinations.
            missing: The conflict candidates without an object at their key.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
            bucket_names: The bucket of each access point, by its name.
            operation: ``"move"`` or ``"copy"``, for the error messages.

        Returns:
            The pairs as :meth:`_moves` names them.

        Raises:
            ValueError: If the pairs conflict, or ``missing`` is needed and
                None.
            TypeError: If ``missing`` or ``versioning_enabled_buckets`` is a
                string.
        """
        if isinstance(missing, str):
            raise TypeError("missing is a collection of paths, not a path.")
        named, sources, candidates = self._moves(pairs, versioning_enabled_buckets, bucket_names)
        if missing is None and candidates:
            raise ValueError("missing is needed to check the pairs.")
        # A source without an object at its key, such as a directory, writes
        # no destination.
        skipped = {
            self._target(path, versioning_enabled_buckets, bucket_names) for path in missing or ()
        }
        # A path with a version always names an object, so it writes its
        # destination even when the key has no current object.
        writers = Counter(
            pair.destination
            for pair in named
            if pair.source != pair.destination and (pair.versioned or pair.source not in skipped)
        )
        for dest in writers:
            if writers[dest] > 1:
                raise ValueError(f"Cannot {operation} several paths to the same destination.")
            if dest in sources:
                done = "moved" if operation == "move" else "copied"
                raise ValueError(f"Cannot {operation} a path onto another path that is {done}.")
        return named

    @classmethod
    def delete_paths(
        cls, path: str | S3Path | list[str | S3Path]
    ) -> tuple[list[str | S3Path], list[str | S3Path]]:
        """Split the paths that ``rm()`` deletes into those deleted as given and those expanded.

        Args:
            path: S3 path or ``S3Path``, or list of them. An ``S3Path`` names
                its key as written: ``S3Path("bucket", "/")`` is the key
                ``/``, while the string ``bucket//`` is the bucket.

        Returns:
            The paths with a version ID, which are deleted as given, and the
            other paths, which the filesystem expands, each list in the order
            of the paths.

        Raises:
            ValueError: If a path is a bucket or is not an S3 path.
        """
        paths = [path] if isinstance(path, (str, S3Path)) else list(path)
        versions: list[str | S3Path] = []
        others: list[str | S3Path] = []
        for p in paths:
            s3_path = S3Path.of(p)
            # expand_path strips the slashes of "bucket//" to the bucket, while
            # a version, such as one of the key "/", is deleted as given.
            if s3_path.is_bucket if isinstance(p, str) else not s3_path.key:
                raise ValueError("Cannot delete the bucket.")
            (versions if s3_path.version_id else others).append(p)
        return versions, others

    @staticmethod
    def ends_with_separator(path: str) -> bool:
        """Return whether a source path string ends with a separator, which names a directory.

        As fsspec's ``trailing_sep()``, except that the slashes that end a
        version ID, such as those of ``key?versionId=v1/``, are not
        separators.

        Args:
            path: The path string.

        Returns:
            Whether the path ends with a separator.
        """
        return bool(
            S3Path._split_trailing_separators(path)[1] if path.endswith("/") else trailing_sep(path)
        )

    @classmethod
    def names_directory(cls, name: str, source: str | S3Path) -> bool:
        """Return whether the name of an expanded source ends with a directory separator.

        A listed entry (an ``S3Path``) is named after its key, whose trailing
        slash names a directory; a path string as
        :meth:`ends_with_separator` tells.

        Args:
            name: The name of the source, as the expansion names it.
            source: The source: the path string, or the listed entry.

        Returns:
            Whether the name ends with a separator.
        """
        if isinstance(source, S3Path):
            return bool(trailing_sep(name))
        return cls.ends_with_separator(name)

    @staticmethod
    def _target(
        path: str | S3Path,
        versioning_enabled_buckets: Collection[str],
        bucket_names: Mapping[str, str] | None,
    ) -> S3Path:
        """Return what a path of a move or a copy names, in the bucket itself.

        Args:
            path: The path.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
            bucket_names: The bucket of each access point, by its name.

        Returns:
            The target of the path (see :meth:`S3Path.target_for`).
        """
        s3_path = S3Path.of(path)
        if bucket_names and s3_path.bucket in bucket_names:
            s3_path = replace(s3_path, bucket=bucket_names[s3_path.bucket])
        return s3_path.target_for(versioning_enabled_buckets)

    @classmethod
    def _moves(
        cls,
        pairs: Sequence[tuple[str | S3Path, str | S3Path]],
        versioning_enabled_buckets: Collection[str] = (),
        bucket_names: Mapping[str, str] | None = None,
    ) -> tuple[list[_NamedPair], set[S3Path], list[_NamedPair]]:
        """Compare the paths of a move or a copy by what they name.

        Args:
            pairs: The sources and destinations of the move or the copy.
            versioning_enabled_buckets: Buckets whose versioning is enabled.
            bucket_names: The bucket of each access point, by its name.

        Returns:
            Each pair with whether its source has a version and the targets
            of its source and destination; the targets of all sources,
            including those left in place; and the pairs of the conflict
            candidates (see :meth:`conflict_candidates`).

        Raises:
            TypeError: If ``versioning_enabled_buckets`` is a string.
        """
        if isinstance(versioning_enabled_buckets, str):
            raise TypeError(
                "versioning_enabled_buckets is a collection of bucket names, not a bucket name."
            )
        named = []
        for p1, p2 in pairs:
            named.append(
                _NamedPair(
                    p1,
                    p2,
                    bool(S3Path.of(p1).version_id),
                    cls._target(p1, versioning_enabled_buckets, bucket_names),
                    cls._target(p2, versioning_enabled_buckets, bucket_names),
                )
            )
        # The sources left in place count too; a copy onto one overwrites it.
        sources = {pair.source for pair in named}
        counts = Counter(pair.destination for pair in named if pair.source != pair.destination)
        candidates = [
            pair
            for pair in named
            if pair.source != pair.destination
            and (counts[pair.destination] > 1 or pair.destination in sources)
            and not pair.versioned
        ]
        return named, sources, candidates


@dataclass(frozen=True)
class _NamedPair:
    """A pair of a move or a copy with the paths that it names.

    Attributes:
        path1: The source, as given in the pairs.
        path2: The destination, as given in the pairs.
        versioned: Whether the source has a version.
        source: The target of the source (see :meth:`S3PathPairing._target`).
        destination: The target of the destination.
    """

    path1: str | S3Path
    path2: str | S3Path
    versioned: bool
    source: S3Path
    destination: S3Path
