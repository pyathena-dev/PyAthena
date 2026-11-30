# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The S3 path model of the S3 filesystem."""

from __future__ import annotations

import os
import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass, replace
from functools import lru_cache
from glob import has_magic
from re import Pattern
from typing import ClassVar

from pyathena.filesystem.util import override


@dataclass(frozen=True)
class S3Path:
    """An S3 path: a bucket, optionally a key, and optionally a version ID.

    Paths are parsed from strings such as ``s3://bucket/key``,
    ``s3a://bucket/key``, ``s3::bucket/key`` or ``bucket/key``, optionally
    followed by a version ID query (``?versionId=``, ``?versionID=``,
    ``?versionid=`` or ``?version_id=``). Only a query at the end of the path that follows a key
    is a version ID; any other ``?`` is part of the key, as is a query whose
    ID is empty or has only slashes (``key?versionId=/`` names the key
    ``key?versionId=/``). A bucket path with a version ID query, such as
    ``bucket?versionId=v1`` or ``bucket/?versionId=v1``, is not an S3 path,
    while ``bucket//?versionId=v1`` names the version ``v1`` of the key
    ``/``. The root path, which names no bucket, is not an ``S3Path``, and
    neither is a version without a key.

    Attributes:
        bucket: The name of the bucket.
        key: The key, or None for a bucket path. An empty key is stored as
            None. A trailing slash is kept, and a key of only slashes
            (``bucket//``) names the bucket (see ``is_bucket``).
        version_id: The version ID, or None for a path without a version.
            An empty version ID is stored as None.

    Example:
        >>> path = S3Path.parse("s3://bucket/dir/key?versionId=v1")
        >>> path.bucket, path.key, path.version_id
        ('bucket', 'dir/key', 'v1')
        >>> path.name
        'bucket/dir/key'
        >>> str(path)  # The name, with a version ID query if there is one.
        'bucket/dir/key?versionId=v1'
        >>> path.uri
        's3://bucket/dir/key?versionId=v1'
    """

    # The protocols that parse() removes from a path.
    PROTOCOLS: ClassVar[tuple[str, ...]] = ("s3", "s3a")
    # The names of the query that gives a version ID.
    VERSION_QUERY_NAMES: ClassVar[tuple[str, ...]] = (
        "versionId",
        "versionID",
        "versionid",
        "version_id",
    )
    # The alternatives of the query name after "version".
    _VERSION_QUERY_SUFFIXES: ClassVar[str] = "|".join(
        n.removeprefix("version") for n in VERSION_QUERY_NAMES
    )
    # Version IDs do not contain "?", so only the last query can be one. A
    # version ID has a character other than a slash; a query whose ID is
    # empty or only slashes names no version and is part of the key. Group 1,
    # the suffix of the query name after "version", is kept for callers of
    # this public pattern.
    VERSION_QUERY: ClassVar[Pattern[str]] = re.compile(
        rf"\?version({_VERSION_QUERY_SUFFIXES})=(?P<version_id>/*[^?/][^?]*)\Z"
    )
    # The form of a version ID query at the end of a path, with any ID.
    _VERSION_QUERY_FORM: ClassVar[Pattern[str]] = re.compile(
        rf"\?version(?:{_VERSION_QUERY_SUFFIXES})=[^?]*\Z"
    )
    # A path without a protocol. Keys may contain any character, including
    # newlines. A bare "/" is tried before a key so that "bucket/?versionId=..."
    # is the bucket path with a version, which parse() rejects.
    _NAME: ClassVar[str] = (
        rf"(?P<bucket>[a-zA-Z0-9.\-_]+)(/|/(?P<key>.+?))?(\Z|{VERSION_QUERY.pattern})"
    )
    _NAME_PATTERN: ClassVar[Pattern[str]] = re.compile(rf"\A{_NAME}", re.DOTALL)
    # A path with one of the default protocols, or without one.
    PATTERN: ClassVar[Pattern[str]] = re.compile(
        "("
        + "".join(f"^{re.escape(p)}{sep}|" for p in PROTOCOLS for sep in ("://", "::"))
        + "^)"
        + _NAME,
        re.DOTALL,
    )

    bucket: str
    key: str | None = None
    version_id: str | None = None

    def __post_init__(self) -> None:
        """Store an empty key or version ID as None, as the path prints without them.

        Raises:
            ValueError: If the path has a version ID but no key.
        """
        if self.key == "":
            object.__setattr__(self, "key", None)
        if self.version_id == "":
            object.__setattr__(self, "version_id", None)
        if self.version_id and not self.key:
            raise ValueError(
                f"Invalid S3 path: the version {self.version_id} needs a key in {self.bucket}."
            )

    @classmethod
    def parse(cls, path: str, protocols: str | tuple[str, ...] = PROTOCOLS) -> S3Path:
        """Parse a string into an S3 path.

        One protocol is removed from the string, as :meth:`remove_protocol`
        removes it.

        Args:
            path: The S3 path (e.g., "s3://bucket/key?versionId=...").
            protocols: The protocols that the string may start with.

        Returns:
            The path. The key is None for a bucket path (``bucket`` or
            ``bucket/``), and keeps a trailing slash otherwise.

        Raises:
            ValueError: If the string is not a valid S3 path, such as a
                bucket path with a version ID query or a path with two
                protocols.
        """
        match = cls._NAME_PATTERN.match(cls.remove_protocol(path, protocols))
        # A version ID query is read only after a key. __post_init__() also
        # rejects a version without a key; this check reports the string.
        if not match or (match.group("version_id") and not match.group("key")):
            raise ValueError(f"Invalid S3 path format {path}.")
        return cls(match.group("bucket"), match.group("key"), match.group("version_id"))

    @classmethod
    def remove_protocol(cls, path: str, protocols: str | tuple[str, ...] = PROTOCOLS) -> str:
        """Remove the protocol from the start of a path string.

        At most one protocol is removed, written with ``://`` (``s3://``) or,
        as fsspec chains it, with ``::`` (``s3::``). A path without one is
        returned as it is.

        Args:
            path: The path string.
            protocols: The protocols that the string may start with.

        Returns:
            The string without the protocol.

        Raises:
            ValueError: If another of the protocols follows the one removed,
                as in ``s3://s3://bucket/key``, which names no bucket.
        """
        prefixes = cls._protocol_prefixes(protocols)
        for prefix in prefixes:
            if path.startswith(prefix):
                name = path[len(prefix) :]
                if name.startswith(prefixes):
                    raise ValueError(f"Invalid S3 path format {path}.")
                return name
        return path

    @classmethod
    def strip_protocol(cls, path: str, protocols: str | tuple[str, ...] = PROTOCOLS) -> str:
        """Remove the protocol and the trailing slashes from a path string, as fsspec does.

        The protocol is removed as :meth:`remove_protocol` removes it. Unlike
        fsspec, the slashes that end a version ID are kept (see
        :meth:`split_trailing_separators`), so that
        ``s3://bucket/key?versionId=v1/`` names the version ``v1/``, also
        when fsspec reopens a file of that version by its path.

        Args:
            path: The path string.
            protocols: The protocols that the string may start with.

        Returns:
            The string without the protocol and the trailing slashes, or
            ``""`` for the root path.

        Raises:
            ValueError: If the string starts with two of the protocols.
        """
        return cls.split_trailing_separators(cls.remove_protocol(path, protocols))[0]

    @classmethod
    def parent_name(cls, name: str) -> str:
        """Return the parent of a path string without a protocol, as fsspec's ``_parent()`` does.

        A path with a version ID is split at the last slash before its version
        ID query, also when the version ID contains slashes:
        ``bucket/a/key?versionId=x/y`` is in ``bucket/a``, and the version
        ``bucket/a/dir/?versionId=v1`` of a folder marker in ``bucket/a/dir``,
        as fsspec splits it.

        Args:
            name: The path string, as :meth:`strip_protocol` returns it.

        Returns:
            The parent, or ``""`` for the root path.
        """
        return cls.split_version_id(name)[0].rpartition("/")[0]

    @classmethod
    def unstrip_protocol(cls, name: str, protocols: str | tuple[str, ...] = PROTOCOLS) -> str:
        """Add the protocol to a path string, as fsspec's ``unstrip_protocol()`` does.

        A path that starts with one of the protocols keeps it, written with
        ``://``: ``s3a://bucket/key`` is returned as it is, and
        ``s3::bucket/key`` becomes ``s3://bucket/key``. Any other path gets
        the first protocol.

        Args:
            name: The path string.
            protocols: The protocols, the first of which is added.

        Returns:
            The path with a protocol.
        """
        protos = (protocols,) if isinstance(protocols, str) else protocols
        for protocol in protos:
            if name.startswith(f"{protocol}://"):
                return name
            if name.startswith(f"{protocol}::"):
                return f"{protocol}://{name[len(protocol) + 2 :]}"
        return f"{protos[0]}://{name}"

    @staticmethod
    @lru_cache(maxsize=16)
    def _protocol_prefixes(protocols: str | tuple[str, ...]) -> tuple[str, ...]:
        """Return the prefixes that start a path with one of the protocols.

        Args:
            protocols: A protocol, or several, as fsspec gives a class one or
                several.

        Returns:
            Each protocol followed by ``://`` and by ``::``.
        """
        protos = (protocols,) if isinstance(protocols, str) else protocols
        return tuple(f"{p}{sep}" for p in protos for sep in ("://", "::"))

    @classmethod
    def of(cls, path: str | S3Path) -> S3Path:
        """Return a path string parsed, or an S3 path as it is.

        An ``S3Path``, such as a key that a listing returns, is never parsed
        again, so that a key that ends in what looks like a version ID query
        keeps naming that key.

        Args:
            path: The S3 path string, as for :meth:`parse`, or an ``S3Path``.

        Returns:
            The path.

        Raises:
            ValueError: If the string is not a valid S3 path.
        """
        return path if isinstance(path, S3Path) else cls.parse(path)

    @classmethod
    def split_version_id(cls, path: str) -> tuple[str, str | None]:
        """Split the version ID query from the end of a path string.

        Unlike :meth:`parse`, any string is accepted, such as the names that
        fsspec builds.

        Args:
            path: The path string.

        Returns:
            Tuple of the string without the version ID query and the version
            ID, or of the string itself and None if it ends with no version
            ID query.
        """
        match = cls.VERSION_QUERY.search(path)
        if not match:
            return path, None
        return path[: match.start()], match.group("version_id")

    @classmethod
    def has_version_id(cls, path: str | os.PathLike[str]) -> bool:
        """Return whether a path string ends with a version ID query.

        Unlike :meth:`parse`, any string is accepted, as with
        :meth:`split_version_id`.

        Args:
            path: The path.

        Returns:
            Whether the path ends with a version ID query.
        """
        return cls.split_version_id(os.fspath(path))[1] is not None

    @classmethod
    def split_trailing_separators(cls, path: str) -> tuple[str, str]:
        """Split the trailing slashes that end the name of a directory from a path string.

        Slashes that follow a version ID query belong to the version ID, which
        may end in slashes: ``bucket/key?versionId=v1/`` names the version
        ``v1/`` of ``bucket/key``, and its slashes are not split. A query that
        names no version without the slashes, such as ``?versionId=/``, is
        part of the key, whose slashes are split. As with
        :meth:`split_version_id`, any string is accepted.

        Args:
            path: The path string.

        Returns:
            Tuple of the string without the trailing slashes and the slashes,
            or of the string itself and ``""`` if it ends in no slash or in
            the slashes of a version ID.
        """
        name = path.rstrip("/")
        if name != path and cls.has_version_id(name):
            return path, ""
        return name, path[len(name) :]

    @classmethod
    def is_glob(cls, path: str) -> bool:
        """Return whether a path string is a glob pattern.

        A path that ends in the form of a version ID query is not one, also
        when its ID is empty or has only slashes and the query is part of the
        key: the ``?`` of ``key?versionId=`` names that character of the key,
        not any character.

        Args:
            path: The path string.

        Returns:
            True if the path has glob characters and does not end in the form
            of a version ID query.
        """
        return has_magic(path) and not cls._VERSION_QUERY_FORM.search(path)

    @classmethod
    def partition_by_version(cls, paths: Iterable[str]) -> tuple[list[str], list[str]]:
        """Split path strings into those with a version ID query and the others.

        Each list keeps the order of the paths. As with
        :meth:`has_version_id`, any string is accepted.

        Args:
            paths: The path strings.

        Returns:
            Tuple of the paths with a version ID query and the other paths.
        """
        versions: list[str] = []
        others: list[str] = []
        for path in paths:
            (versions if cls.has_version_id(path) else others).append(path)
        return versions, others

    @property
    def is_bucket(self) -> bool:
        """Whether the path names the bucket.

        It has no key, or a key of only slashes and no version: a version of
        the key ``/`` (``bucket//?versionId=v1``) names an object.
        """
        return not self.key or (not self.key.strip("/") and not self.version_id)

    @property
    def is_directory_bucket(self) -> bool:
        """Whether the bucket is a directory bucket or an access point of one."""
        return self.bucket.endswith(("--x-s3", "--xa-s3"))

    @property
    def name(self) -> str:
        """The path without a scheme or version, in ``bucket/key`` form, or the bucket."""
        return f"{self.bucket}/{self.key}" if self.key else self.bucket

    @property
    def uri(self) -> str:
        """The path as an ``s3://`` URI, with its version ID query, if any."""
        return f"s3://{self}"

    @property
    def target(self) -> S3Path:
        """The default move target, assuming bucket versioning is not enabled.

        A ``null`` version is taken to name the key itself: in a bucket without
        versioning, or with versioning suspended, a write to the key replaces
        its ``null`` version. With versioning enabled, a write adds a new
        version instead, so callers with that state must keep the ``null``
        version distinct from its key. Any other path is its own target.
        """
        return self.with_version_id(None) if self.version_id == "null" else self

    def target_for(self, versioning_enabled_buckets: Collection[str]) -> S3Path:
        """Return the move target of the path for a known bucket versioning state.

        As :attr:`target`, except that a ``null`` version in a bucket whose
        versioning is enabled stays distinct from its key.

        Args:
            versioning_enabled_buckets: The names of the buckets whose
                versioning is enabled: a collection, not a single name, which
                ``in`` would match as a substring.

        Returns:
            The path, keeping a ``null`` version only when its bucket has
            versioning enabled.
        """
        return self if self.bucket in versioning_enabled_buckets else self.target

    @property
    def subtree_prefix(self) -> str:
        """The key prefix that selects the keys under the path.

        ``""`` for a path without a key, and otherwise the key without its
        trailing slashes, followed by ``/``: ``a/`` for both ``a`` and
        ``a//``, and ``/`` for the key ``/`` of ``bucket//``. S3 matches a
        ``Prefix`` as a plain string, so a listing by the key also returns
        sibling keys that merely start with the same characters (e.g.,
        ``key.bak``), which this prefix excludes. For a listed directory,
        whose key is taken as it is, see :meth:`S3Object.listing_prefix`.
        """
        return f"{self.key.rstrip('/')}/" if self.key else ""

    def covers(self, key: str) -> bool:
        """Return whether a key is the key of the path or a key under it.

        Args:
            key: The key.

        Returns:
            True for the key of the path and for the keys that start with
            :attr:`subtree_prefix`; any key for a path without a key.
        """
        return key == self.key or key.startswith(self.subtree_prefix)

    def with_key_suffix(self, suffix: str) -> S3Path:
        """Return the path that a suffix names below this one, with the suffix as it is.

        The suffix, such as ``/x?versionId=null`` taken from a listed key or
        a local file name, is appended to the key without being parsed, so
        that it names a key that ends in what looks like a version ID query.
        A bucket path takes the suffix without its leading slash as its key,
        and an empty suffix names this path.

        Args:
            suffix: The suffix of the key, such as ``/x``.

        Returns:
            The path.

        Raises:
            ValueError: If this path has a version, which names an object
                and no paths below it.
        """
        if self.version_id:
            raise ValueError(f"Cannot name a path below the versioned path {self}.")
        key = f"{self.key}{suffix}" if self.key else suffix.removeprefix("/")
        return S3Path(self.bucket, key)

    def with_version_id(self, version_id: str | None) -> S3Path:
        """Return the path with another version ID.

        Args:
            version_id: The version ID, or None or an empty string for the
                path without a version.

        Returns:
            The path with the version ID.

        Raises:
            ValueError: If the path has no key and a version ID is given.
        """
        return replace(self, version_id=version_id)

    @override
    def __str__(self) -> str:
        if self.version_id:
            return f"{self.name}?versionId={self.version_id}"
        return self.name
