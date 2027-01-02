# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The listing cache of the S3 filesystems."""

from __future__ import annotations

import bisect
import contextlib
import hashlib
import re
import time
import weakref
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, cast

from pyathena.filesystem.s3_object import S3ObjectType
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.util import override

if TYPE_CHECKING:
    from fsspec.dircache import DirCache

    from pyathena.filesystem.s3_object import S3Object

# The bucket of an access point ARN, which includes the name of the access
# point: arn:partition:service:region:account:accesspoint/name, with ":" or
# "/" before the name, and the Outposts form ...:outpost/id/accesspoint/name.
_ACCESS_POINT_ARN = re.compile(
    r"arn:[^:/]+:[^:/]+:[^:/]*:[^:/]*:(?:outpost[:/][^:/]+[:/])?accesspoint[:/][^:/]+"
)

# What an observation tells of a file: its entry, that it is missing, or
# nothing.
_MISSING: Any = object()
_UNKNOWN: Any = object()


def _child(prefix: str, delimiter: str, name: str) -> str | None:
    """Return the directory directly below a listed one that holds a name deeper in it.

    Names are cut at their first slash below the listed directory, without
    parsing them, as a listing with the delimiter ``/`` names its
    directories.

    Args:
        prefix: The name of the listed directory and ``/``.
        delimiter: The delimiter of the listing; ``""`` for a recursive one.
        name: A name below the listed directory.

    Returns:
        The name of the directory, or None if the name lies directly in the
        listed directory or the listing is recursive.
    """
    rest = name[len(prefix) :]
    if delimiter and "/" in rest:
        return prefix + rest.partition("/")[0]
    return None


class _ListingIndex:
    """The entries of a listing by name, and their names in order.

    Attributes:
        files: The file entries by name; the first one of a name.
        directories: The names of the directory entries.
    """

    __slots__ = ("_sorted", "directories", "files")

    def __init__(self, entries: list[S3Object]) -> None:
        """Index the entries of a listing.

        Args:
            entries: The listed directories and files, in any order, such as
                the unsorted listing of a directory bucket.
        """
        self.files: dict[str, S3Object] = {}
        self.directories: set[str] = set()
        for entry in entries:
            name = entry["name"]
            if entry.get("type") == S3ObjectType.S3_OBJECT_TYPE_DIRECTORY:
                self.directories.add(name)
            else:
                self.files.setdefault(name, entry)
        # The sorted names of the files and of the directories, sorted when
        # a prefix is first looked up.
        self._sorted: tuple[list[str], list[str]] | None = None

    def file_names_below(self, prefix: str) -> Iterator[str]:
        """Iterate the names of the files that start with a prefix.

        Args:
            prefix: The prefix, such as the name of a directory and ``/``.

        Returns:
            The names, in order.
        """
        return self._below(self._sorted_names()[0], prefix)

    def directory_names_below(self, prefix: str) -> Iterator[str]:
        """Iterate the names of the directories that start with a prefix.

        Args:
            prefix: The prefix, such as the name of a directory and ``/``.

        Returns:
            The names, in order.
        """
        return self._below(self._sorted_names()[1], prefix)

    def has_file_below(self, prefix: str) -> bool:
        """Tell whether the name of a file starts with a prefix.

        Args:
            prefix: The prefix, such as the name of a directory and ``/``.

        Returns:
            True if a listed file is named with the prefix.
        """
        names = self._sorted_names()[0]
        i = bisect.bisect_left(names, prefix)
        return i < len(names) and names[i].startswith(prefix)

    def _sorted_names(self) -> tuple[list[str], list[str]]:
        """Return the sorted names of the files and of the directories.

        Returns:
            The two sorted lists, built on the first call.
        """
        if self._sorted is None:
            self._sorted = (sorted(self.files), sorted(self.directories))
        return self._sorted

    @staticmethod
    def _below(names: list[str], prefix: str) -> Iterator[str]:
        """Iterate the names of a sorted list that start with a prefix.

        Args:
            names: The sorted names.
            prefix: The prefix.

        Yields:
            The names that start with the prefix, in order.
        """
        i = bisect.bisect_left(names, prefix)
        while i < len(names) and names[i].startswith(prefix):
            yield names[i]
            i += 1


class _Listing(list["S3Object"]):
    """A cached listing, which indexes its entries when it is first compared.

    The cache never changes a stored listing (see :class:`S3ListingCache`),
    so the index stays valid as long as the listing.
    """

    __slots__ = ("_index",)

    def __init__(self, entries: list[S3Object]) -> None:
        """Create the listing of entries.

        Args:
            entries: The listed directories and files.
        """
        super().__init__(entries)
        self._index: _ListingIndex | None = None

    @staticmethod
    def index_of(entries: list[S3Object]) -> _ListingIndex:
        """Return the index of a listing, built once for a cached listing.

        Args:
            entries: The listing, which can be a plain list, such as one
                assigned to the ``dircache`` directly; that one is indexed on
                each call.

        Returns:
            The index of the entries.
        """
        if not isinstance(entries, _Listing):
            return _ListingIndex(entries)
        if entries._index is None:
            entries._index = _ListingIndex(entries)
        return entries._index


class _Observation:
    """What a fresh result shows of the keys, compared with the cached entries.

    A file is described by its entry, as missing, or not at all
    (``_UNKNOWN``), and a directory, a name that keys start with followed by
    ``/``, as having keys (True), as having none (False), or not at all
    (None). Names are compared as strings, cut at slashes without parsing
    them, as listings name the entries.

    Attributes:
        name: The name of the file or the directory that the result
            describes.
        weak_directories: Whether the bucket is a directory bucket, whose
            listings with the delimiter ``/`` also show the key prefixes of
            the multipart uploads in progress: a directory that they show may
            have no key, so it does not require a key in a recursive listing,
            and an empty listing of it does not refute a listing above that
            shows it.
    """

    __slots__ = ("name", "weak_directories")

    def __init__(self, name: str) -> None:
        """Create the observation of a name.

        Args:
            name: The name of the file or the directory, as listed.
        """
        self.name = name
        self.weak_directories = S3Path(S3ListingCache._bucket_of(name)).is_directory_bucket

    def keys(self, stored: dict[Any, Any]) -> list[Any]:
        """Return the keys of the cached entries that the result may contradict.

        Args:
            stored: The entries of the ``DirCache`` by key (see
                :meth:`S3ListingCache._stored`).

        Returns:
            The keys of the listings of the directories above the name, and
            of the lookups of the name.
        """
        return [*self._listings_above(), self.name, (self.name, S3ListingCache._LOOKUPS_KEY)]

    def _listings_above(self) -> list[tuple[str, str]]:
        """Return the keys of the listings of the directories above the name.

        Returns:
            The keys of both delimiters, from the directory that holds the
            name up to the bucket.
        """
        keys: list[tuple[str, str]] = []
        above = self.name
        while "/" in above:
            above = above.rpartition("/")[0]
            keys.extend(((above, "/"), (above, "")))
        return keys

    def contradicts_file(self, name: str, cached: S3Object) -> bool:
        """Tell whether the result describes a cached file otherwise.

        Args:
            name: The name of the file.
            cached: The cached entry of the file.

        Returns:
            True if the result shows the file missing, or with another
            ``etag``, ``size`` or ``version_id``, each where both entries
            have it.
        """
        shown = self.file(name)
        if shown is _UNKNOWN:
            return False
        if shown is _MISSING:
            return True
        for field in ("etag", "size", "version_id"):
            fresh, old = shown.get(field), cached.get(field)
            if fresh is not None and old is not None and fresh != old:
                return True
        return False

    def file(self, name: str) -> Any:
        """Tell what the result shows of a file.

        Args:
            name: The name of the file.

        Returns:
            Its entry, ``_MISSING``, or ``_UNKNOWN``.
        """
        return _UNKNOWN

    def directory(self, name: str) -> bool | None:
        """Tell what the result shows of a directory that a cached listing lists.

        Called for the names that :meth:`listed_directories` yields.

        Args:
            name: The name of the directory.

        Returns:
            True if it has keys, False if it has none, None if unknown.
        """
        return None

    def listed_files(self, index: _ListingIndex) -> Iterator[str]:
        """Iterate the files of a cached listing that the result may describe.

        Args:
            index: The index of the cached listing.

        Yields:
            The names of its files to compare.
        """
        return iter(())

    def listed_directories(self, index: _ListingIndex) -> Iterator[str]:
        """Iterate the directories of a cached listing that the result may show to have no keys.

        Args:
            index: The index of the cached listing.

        Yields:
            The names of its directories to compare.
        """
        return iter(())

    def found(self, prefix: str, delimiter: str) -> Iterator[tuple[str, bool]]:
        """Iterate what the result shows to exist below the directory of a cached listing.

        Args:
            prefix: The name of the listed directory and ``/``.
            delimiter: The delimiter of the cached listing; ``""`` for a
                recursive one.

        Yields:
            The name and whether it is a file (True) or a directory (False).
        """
        return iter(())


class _FoundObject(_Observation):
    """An object found with HeadObject, as it currently is."""

    __slots__ = ("entry",)

    def __init__(self, name: str, entry: S3Object) -> None:
        """Create the observation.

        Args:
            name: The name of the object.
            entry: Its entry.
        """
        super().__init__(name)
        self.entry = entry

    @override
    def file(self, name: str) -> Any:
        return self.entry if name == self.name else _UNKNOWN

    @override
    def listed_files(self, index: _ListingIndex) -> Iterator[str]:
        if self.name in index.files:
            yield self.name

    @override
    def found(self, prefix: str, delimiter: str) -> Iterator[tuple[str, bool]]:
        if self.name.startswith(prefix):
            yield self.name, True


class _MissingObject(_Observation):
    """An object found missing: it says nothing of the keys below its name and ``/``."""

    __slots__ = ()

    @override
    def file(self, name: str) -> Any:
        return _MISSING if name == self.name else _UNKNOWN

    @override
    def listed_files(self, index: _ListingIndex) -> Iterator[str]:
        if self.name in index.files:
            yield self.name


class _MissingVersion(_Observation):
    """An explicit version found missing, which the current entry of its object may name.

    Listings describe no versions, so only the lookups of the object are
    compared.

    Attributes:
        version_id: The missing version.
    """

    __slots__ = ("version_id",)

    def __init__(self, name: str, version_id: str) -> None:
        """Create the observation.

        Args:
            name: The name of the object, without the version.
            version_id: The missing version.
        """
        super().__init__(name)
        self.version_id = version_id

    @override
    def keys(self, stored: dict[Any, Any]) -> list[Any]:
        return [self.name, (self.name, S3ListingCache._LOOKUPS_KEY)]

    @override
    def contradicts_file(self, name: str, cached: S3Object) -> bool:
        return bool(cached.get("version_id") == self.version_id)


class _FoundDirectory(_Observation):
    """A key prefix found to have keys, such as by the prefix probe of ``info()``.

    Attributes:
        entries: The entries directly below the directory that the probe
            listed: files, and directories named after common prefixes,
            which in a directory bucket can be those of uploads in
            progress.
    """

    __slots__ = ("_files", "entries")

    def __init__(self, name: str, entries: list[S3Object]) -> None:
        """Create the observation.

        Args:
            name: The name of the directory.
            entries: The entries that the probe listed below it.
        """
        super().__init__(name)
        self.entries = entries
        self._files = {
            e["name"]: e
            for e in self.entries
            if e.get("type") != S3ObjectType.S3_OBJECT_TYPE_DIRECTORY
        }

    @override
    def keys(self, stored: dict[Any, Any]) -> list[Any]:
        # Also the listings of the directory, and the lookups of the listed
        # files.
        lookups_key = S3ListingCache._LOOKUPS_KEY
        keys = [*super().keys(stored), (self.name, "/"), (self.name, "")]
        for name in self._files:
            keys.extend((name, (name, lookups_key)))
        return keys

    @override
    def file(self, name: str) -> Any:
        return self._files.get(name, _UNKNOWN)

    @override
    def listed_files(self, index: _ListingIndex) -> Iterator[str]:
        return (name for name in self._files if name in index.files)

    @override
    def found(self, prefix: str, delimiter: str) -> Iterator[tuple[str, bool]]:
        if self.name.startswith(prefix):
            yield self.name, False
        for entry in self.entries:
            if entry["name"].startswith(prefix):
                yield entry["name"], entry["name"] in self._files


class _Listed(_Observation):
    """A complete listing of a directory.

    A listing with the delimiter ``/`` shows the files directly in the
    directory and the directories below it that have keys, so that a
    directory it does not show has none, while what lies in one that it
    shows is unknown. A recursive listing shows every file below the
    directory. A listing that shows nothing shows that the directory has no
    keys.
    """

    __slots__ = ("below", "delimiter", "entries", "prefix")

    def __init__(self, name: str, delimiter: str, entries: _Listing, below: bool = True) -> None:
        """Create the observation.

        Args:
            name: The name of the directory or the bucket, as listed.
            delimiter: The delimiter of the listing; ``""`` for a recursive
                one.
            entries: The listed directories and files.
            below: Whether to compare the cached entries below the
                directory, which takes a scan of the cached keys.
        """
        super().__init__(name)
        self.delimiter = delimiter
        self.entries = entries
        self.prefix = name + "/"
        self.below = below

    @property
    def index(self) -> _ListingIndex:
        """The index of the listing, built when it is first needed."""
        return _Listing.index_of(self.entries)

    @override
    def keys(self, stored: dict[Any, Any]) -> list[Any]:
        # The listings above, its own listings, which the listing replaces,
        # and the lookups and listings below the listed directory. The
        # lookups of explicit versions are not compared.
        lookups_key = S3ListingCache._LOOKUPS_KEY
        keys: list[Any] = [*self._listings_above(), (self.name, "/"), (self.name, "")]
        if not self.below:
            # The lookups of the listed files, which take no scan.
            for name in self.index.files:
                keys.extend((name, (name, lookups_key)))
            return keys
        prefix = self.prefix
        for key in list(stored):
            if isinstance(key, str):
                below = key.startswith(prefix)
            elif key[1] in ("/", "", lookups_key) and isinstance(key[0], str):
                below = key[0].startswith(prefix)
            else:
                below = False
            if below:
                keys.append(key)
        return keys

    @override
    def file(self, name: str) -> Any:
        if not name.startswith(self.prefix):
            return _UNKNOWN
        child = _child(self.prefix, self.delimiter, name)
        if child is None:
            return self.index.files.get(name, _MISSING)
        return _UNKNOWN if child in self.index.directories else _MISSING

    @override
    def directory(self, name: str) -> bool | None:
        # In a directory bucket, a directory that a listing with the
        # delimiter "/" shows can have only the prefixes of uploads, which
        # neither an empty listing of it nor a recursive listing shows.
        if name == self.name:
            if self.entries:
                return True
            return None if self.weak_directories else False
        if not self.delimiter:
            if self.index.has_file_below(name + "/"):
                return True
            return None if self.weak_directories else False
        child = _child(self.prefix, self.delimiter, name)
        if child is None:
            return name in self.index.directories
        return None if child in self.index.directories else False

    @override
    def listed_files(self, index: _ListingIndex) -> Iterator[str]:
        return index.file_names_below(self.prefix)

    @override
    def listed_directories(self, index: _ListingIndex) -> Iterator[str]:
        if self.name in index.directories:
            yield self.name
        yield from index.directory_names_below(self.prefix)

    @override
    def found(self, prefix: str, delimiter: str) -> Iterator[tuple[str, bool]]:
        if not self.entries:
            return
        if prefix.startswith(self.prefix):
            names = prefix
        elif self.prefix.startswith(prefix):
            # A listing above the listed directory shows it, or a directory
            # above it. In a directory bucket, a directory that shows only
            # the prefixes of uploads is shown by the listings with the
            # delimiter "/" alone (see _contradicts_listing()).
            yield self.name, False
            if delimiter:
                # The keys below the listed directory lie in the directory
                # that the listing above shows for it.
                return
            names = self.prefix
        else:
            return
        for name in self.index.file_names_below(names):
            yield name, True
        for name in self.index.directory_names_below(names):
            yield name, False


class _Lookups(dict[tuple[tuple[str, Any], ...], tuple[float, "S3Object"]]):
    """The lookups of a path made with lookup request parameters.

    Each set of parameters, as :meth:`S3ListingCache._lookup_id` identifies
    it, maps to the time at which its result was cached and the result. The
    dictionary can be referenced weakly, so that :class:`S3ListingCache` can
    tell which one is current without keeping it alive.
    """

    __slots__ = ("__weakref__",)


class S3ListingCache:
    """The lookups and listings that an S3 filesystem caches in its ``dircache``.

    The cache holds the fsspec ``DirCache`` that the filesystem exposes as its
    ``dircache``, and owns the keys under which it stores the entries, which
    are private to it:

    - the bucket listing (ListBuckets) under ``""``;
    - a listing (ListObjectsV2) under ``(name, delimiter)``, with the name of
      the directory, as :meth:`_parent_listing_key` names it;
    - the lookup (HeadObject or HeadBucket) of a path without a version under
      its name, and that of an explicit version under
      ``(name, "versionId", version_id)``;
    - the lookups made with lookup request parameters under
      ``(lookup key, "lookups")``, each with the time at which it was cached.

    The ``use_listings_cache`` and ``listings_expiry_time`` of the
    ``DirCache`` apply. With ``max_paths``, an entry stays usable while it is
    among the ``max_paths`` + 1 entries that were stored or read last. A
    lookup of a path that has no entry, or a scan or comparison of the
    entries, does not count. Reading an entry that has left them counts, as
    in fsspec, since the ``DirCache`` keeps it until it is read; that read
    finds nothing and can push out another entry. The cache returns the
    stored entries without copying them, so callers must not change them,
    and copy those that they return.

    A fresh result removes the cached entries that describe a key or a
    directory differently from it, as far as both describe it: the lookups
    of the same path with other lookup parameters, the lookups and the
    listings of the paths below a listed directory, and the listings of the
    directories above. A file is compared by its ``etag``, ``size`` and
    ``version_id``, each where both entries have it. The lookups of explicit
    versions describe no current object and are compared with none.

    The cache also keeps, outside the ``DirCache``, a weak reference to the
    current dictionary of lookups with parameters of each lookup key, and
    uses a dictionary from the ``DirCache`` only if it is that one. An
    invalidation through this cache drops the reference, so a lookup that
    starts after it returns does not return a result with parameters cached
    before it, even if a lookup that was running stores the dictionary
    again.

    The ``invalidate`` methods remove the entries that a change makes stale,
    and change the generation of the bucket (see :meth:`generation`). The
    ``evict`` methods remove the entries that a result of S3 contradicts, and
    do not change it.

    The cache adds no lock. A result whose request started before an
    invalidation of its bucket through the cache (see :meth:`generation`)
    does not stay cached if the invalidation changes the generation before
    the result is checked after its store. It can still be read between its
    store and its removal, and, if an interrupt stops that removal, until it
    is invalidated or expires. No other order is kept: of the results of
    overlapping requests, an older one can stay cached until it is
    invalidated, a later result contradicts it, or it expires. The probe of
    ``info()`` compares only the listings of the directory and those above
    it, and the lookups of the files that it lists, not the other entries
    below the directory (see :meth:`evict_contradicted_by_directory`).

    Attributes:
        dircache: The ``DirCache`` that stores the entries, which the
            filesystem replaces when its ``dircache`` is assigned.
    """

    # The second element of the key, ``(lookup key, _LOOKUPS_KEY)``, of the
    # lookup results of a path made with lookup request parameters.
    _LOOKUPS_KEY: ClassVar[str] = "lookups"
    # The second element of the lookup key, ``(name, _VERSION_KEY, version_id)``,
    # of an explicit version, which no key of an unversioned path, a name
    # string, can equal.
    _VERSION_KEY: ClassVar[str] = "versionId"

    __slots__ = ("_invalidations", "_registry", "dircache")

    def __init__(self, dircache: DirCache) -> None:
        """Create a cache that stores its entries in a ``DirCache``.

        Args:
            dircache: The ``DirCache`` that stores the entries.
        """
        self.dircache = dircache
        # The current dictionary of lookups with parameters of each lookup
        # key. An entry normally goes away when the dictionary is no longer
        # referenced, such as after the DirCache drops it. If garbage
        # collection cleared the weak reference that the WeakValueDictionary
        # keeps to itself for its removal callbacks, and a finalizer
        # resurrected it, the keys of dead dictionaries stay until a lookup
        # replaces them, they are invalidated, or the cache is cleared.
        self._registry: weakref.WeakValueDictionary[str | tuple[str, str, str], _Lookups] = (
            weakref.WeakValueDictionary()
        )
        # A token of the last invalidation of each invalidated bucket, by
        # bucket name ("" for the bucket listing), compared by identity, so
        # that one never comes back. clear() replaces the dictionary, whose
        # identity is part of every generation (see generation()).
        self._invalidations: dict[str, object] = {}

    def generation(self, bucket: str) -> tuple[object, object]:
        """Return the generation of the cached entries of a bucket, taken before a request.

        It changes with every invalidation of the bucket through the cache, by
        an ``invalidate`` method or :meth:`clear`, also when nothing was
        cached, before the entries are removed. A result passed with the
        generation taken before its request (``since``) is not cached if it has
        changed, since the write may have followed the answer to the request;
        it still removes the entries that it contradicts. Results of S3 do not
        change it, so the order of overlapping requests is not kept (see the
        class docstring).

        Args:
            bucket: The name of the bucket, or ``""`` for the bucket listing.

        Returns:
            An opaque value to pass as ``since``.
        """
        invalidations = self._invalidations
        return invalidations, invalidations.get(bucket)

    def _invalidating(self, bucket: str) -> None:
        """Change the generation of a bucket before its entries are invalidated.

        Args:
            bucket: The name of the bucket, or ``""`` for the bucket listing.
        """
        self._invalidations[bucket] = object()

    def _store(
        self, key: Any, value: Any, bucket: str, since: tuple[object, object] | None
    ) -> None:
        """Store an entry, and remove it again if its bucket has been invalidated meanwhile.

        Args:
            key: The ``dircache`` key of the entry.
            value: The entry.
            bucket: The bucket of the entry, or ``""`` for the bucket listing.
            since: The generation taken before the request of the entry (see
                :meth:`generation`), or None.
        """
        try:
            self.dircache[key] = value
        finally:
            # Also when an interrupt follows the store.
            if not self._kept(since, bucket) and self._stored(self.dircache).get(key) is value:
                self._evict(key)

    @staticmethod
    def _bucket_of(key: Any) -> str:
        """Return the bucket of a cache key.

        Args:
            key: A ``dircache`` key or a lookup key, whose name is the key,
                or its first element, nested in the key of a version lookup
                with parameters.

        Returns:
            The bucket, or ``""`` for the bucket listing.
        """
        while isinstance(key, tuple):
            key = key[0]
        name = cast(str, key)
        arn = _ACCESS_POINT_ARN.match(name)
        if arn:
            return arn.group(0)
        return name.partition("/")[0]

    def _kept(self, since: tuple[object, object] | None, bucket: str) -> bool:
        """Tell whether a result can be cached, or stays cached.

        Args:
            since: The generation taken before the request, or None for a
                result that is cached regardless.
            bucket: The bucket of the result.

        Returns:
            True if the bucket has not been invalidated since.
        """
        if since is None:
            return True
        invalidations, invalidation = self.generation(bucket)
        return invalidations is since[0] and invalidation is since[1]

    @staticmethod
    def _stored(dircache: DirCache) -> dict[Any, Any]:
        """Return the dictionary in which a ``DirCache`` stores its entries.

        fsspec's ``DirCache`` passes each key that it reads or lists through
        the least recently used set of ``max_paths`` (see the class
        docstring). This is the only place that reads the dictionary itself.

        Args:
            dircache: The ``DirCache``.

        Returns:
            The entries of the ``DirCache`` by key, expired or not.
        """
        return cast("dict[Any, Any]", dircache._cache)  # type: ignore[attr-defined]

    @classmethod
    def _get(cls, dircache: DirCache, key: Any) -> Any:
        """Get a ``DirCache`` entry, reading only a key that is stored.

        Args:
            dircache: The ``DirCache``.
            key: The key of the entry.

        Returns:
            The entry, or None if it is not stored, has expired, or has left
            the entries that ``max_paths`` keeps.
        """
        if key not in cls._stored(dircache):
            return None
        return dircache.get(key)

    @staticmethod
    def _parent_listing_key(path: S3Path) -> str | tuple[str, str]:
        """Return the key of the listing that holds a path.

        The directory of a key is named by cutting the name of the key at its
        last slash, without parsing it, so that it is named as its listing
        names it: ``bucket/a`` for the key ``a/x``, ``bucket/a/`` for
        ``a//x``, and ``bucket/a/dir?versionId=v1`` for
        ``a/dir?versionId=v1/x``.

        Args:
            path: The path of the bucket or the object.

        Returns:
            The key of the bucket listing for a bucket, and otherwise that of
            the listing of the directory that holds the key.
        """
        return (path.name.rpartition("/")[0], "/") if path.key else ""

    @classmethod
    def _lookup_key(cls, path: S3Path) -> str | tuple[str, str, str]:
        """Return the key of the lookup of a path.

        A path without a version is cached under its name, so that a key that
        ends in a query such as ``?versionId=v1`` is cached under its own
        name. An explicit version is cached under
        ``(name, "versionId", version_id)``, which no name equals.

        Args:
            path: The path of the bucket or the object.

        Returns:
            The key of the lookup.
        """
        if path.version_id:
            return path.name, cls._VERSION_KEY, path.version_id
        return path.name

    @staticmethod
    def _lookup_id(lookup_kwargs: Mapping[str, Any]) -> tuple[tuple[str, Any], ...]:
        """Identify a set of lookup parameters in the cache.

        Args:
            lookup_kwargs: The lookup parameters.

        Returns:
            The sorted parameters, with ``SSECustomerKey`` replaced by its
            SHA-256 digest so that the cache does not keep the key.
        """
        return tuple(
            sorted(
                (
                    k,
                    hashlib.sha256(v if isinstance(v, bytes) else str(v).encode()).hexdigest()
                    if k == "SSECustomerKey"
                    else v,
                )
                for k, v in lookup_kwargs.items()
            )
        )

    def get_lookup(self, path: S3Path, lookup_kwargs: Mapping[str, Any]) -> S3Object | None:
        """Get the cached HeadObject or HeadBucket result of a lookup.

        A lookup without lookup parameters uses the result of a lookup
        without them. A lookup with them uses only the result of a lookup
        with the same values, because the authorization of the request
        depends on them. Each of these results expires on its own after the
        ``listings_expiry_time`` of the ``dircache``.

        Args:
            path: The path of the bucket or the object, with its version, if
                any.
            lookup_kwargs: The lookup parameters of the lookup.

        Returns:
            The cached object, or None if there is none.
        """
        dircache = self.dircache
        key = self._lookup_key(path)
        if not lookup_kwargs:
            return cast("S3Object | None", self._get(dircache, key))
        lookups = self._current_lookups(dircache, key)
        cached = lookups.get(self._lookup_id(lookup_kwargs)) if lookups is not None else None
        if cached is None:
            return None
        cached_at, file = cached
        expiry_time = dircache.listings_expiry_time
        if expiry_time and time.time() - cached_at > expiry_time:
            # Caching the result of any parameters renews the dircache entry
            # of the path, so each result expires on its own.
            return None
        return file

    def put_lookup(
        self,
        path: S3Path,
        lookup_kwargs: Mapping[str, Any],
        file: S3Object,
        since: tuple[object, object] | None = None,
    ) -> None:
        """Cache the HeadObject or HeadBucket result of a lookup.

        The ``"null"`` version is not cached: writes invalidate only the path
        without the version, and an overwrite replaces the ``"null"`` version
        of a bucket without versioning, so that version is looked up every
        time. Caching a result with parameters drops the results of the path
        with other parameters that have expired, so that a path looked up
        with ever new parameters, such as a rotated customer-provided key,
        does not keep them.

        The object of a key path without a version, as it currently is,
        removes the cached entries that it contradicts (see the class
        docstring): the lookups of the path with other parameters, and the
        listings of the directories above it that do not list it with its
        values or do not list the directories that lead to it. Its result is
        cached only for the parameters it was made with.

        Args:
            path: The path of the bucket or the object as it was looked up,
                with its version, if any.
            lookup_kwargs: The lookup parameters that the request was made
                with.
            file: The object to cache.
            since: The generation of the bucket taken before the request
                (see :meth:`generation`), which decides whether the result
                is cached. None caches it regardless.
        """
        if path.version_id == "null":
            return
        if path.key and not path.version_id:
            self._evict_contradicted(_FoundObject(path.name, file))
        if self._kept(since, path.bucket):
            self._store_lookup(path, lookup_kwargs, file, since)

    def _store_lookup(
        self,
        path: S3Path,
        lookup_kwargs: Mapping[str, Any],
        file: S3Object,
        since: tuple[object, object] | None,
    ) -> None:
        """Store the result of a lookup as :meth:`_store` stores an entry.

        Args:
            path: The path as it was looked up, with its version, if any.
            lookup_kwargs: The lookup parameters of the request.
            file: The object to cache.
            since: The generation of the bucket taken before the request, or
                None.
        """
        dircache = self.dircache
        key = self._lookup_key(path)
        bucket = path.bucket
        if not lookup_kwargs:
            self._store(key, file, bucket, since)
            return
        lookups = self._current_lookups(dircache, key)
        if lookups is None:
            # Only a new, empty dictionary becomes current, and only once, so
            # that one that an invalidation has replaced is never current
            # again, even if this or another lookup stores it again.
            lookups = _Lookups()
            self._registry[key] = lookups
        # Updated in place: a copy written back could replace a result that
        # another thread has cached since for other parameters. A result
        # that another thread renews just before it is dropped costs only a
        # new lookup.
        now = time.time()
        expiry_time = dircache.listings_expiry_time
        if expiry_time:
            for lookup_id, cached in list(lookups.items()):
                if now - cached[0] > expiry_time and lookups.get(lookup_id) is cached:
                    lookups.pop(lookup_id, None)
        lookup_id = self._lookup_id(lookup_kwargs)
        entry = (now, file)
        try:
            lookups[lookup_id] = entry
            # Set again so that the expiry time of the entry is renewed.
            dircache[(key, self._LOOKUPS_KEY)] = lookups
        finally:
            # Also when an interrupt follows the store.
            if not self._kept(since, bucket) and lookups.get(lookup_id) is entry:
                lookups.pop(lookup_id, None)
                if not lookups:
                    self._evict_lookups_with_parameters(key)

    def _current_lookups(
        self, dircache: DirCache, key: str | tuple[str, str, str]
    ) -> _Lookups | None:
        """Get the current cached lookups with parameters of a lookup key.

        Args:
            dircache: The ``DirCache`` to read, read once by the caller so
                that a lookup stores into the cache that it read.
            key: The lookup key (see :meth:`_lookup_key`).

        Returns:
            The dictionary of lookups with parameters in the ``DirCache``,
            or None if there is none or it is not the current one, such as
            one that an invalidation removed and a lookup stored again.
        """
        lookups = self._get(dircache, (key, self._LOOKUPS_KEY))
        if lookups is None or self._registry.get(key) is not lookups:
            return None
        return cast("_Lookups", lookups)

    def evict_missing_object(self, path: S3Path) -> None:
        """Remove the cached entries that an object found missing makes stale.

        The lookups of the path are removed, with and without lookup
        parameters. A missing object also removes the cached listings of the
        directories above it that list it as a file, but not a listing that
        lists only a directory of the same name, since its absence says
        nothing about the keys below its name and ``/``. A missing explicit version
        removes, instead of listings, the cached lookups of the object that
        name that version as its current one, such as those of a
        version-aware filesystem.

        Args:
            path: The path of the object, with its version, if any.
        """
        self._evict_lookup(self._lookup_key(path))
        observation: _Observation
        if path.version_id:
            observation = _MissingVersion(path.name, path.version_id)
        else:
            observation = _MissingObject(path.name)
        self._evict_contradicted(observation)

    def evict_missing_bucket(self, bucket: str) -> None:
        """Remove the cached entries that a bucket found missing makes stale.

        Every entry of the bucket and below it is removed. The bucket listing
        is removed only if it lists the bucket, since it lists only the
        buckets that the caller owns. Like other results of S3, and unlike
        :meth:`invalidate_bucket`, this does not change the generation.

        Args:
            bucket: The name of the bucket.
        """
        self._evict_entries_of(bucket)
        buckets = self._stored(self.dircache).get("")
        if buckets and any(b.name == bucket for b in buckets):
            self._evict("")

    def evict_contradicted_by_directory(
        self, name: str, entries: list[S3Object], complete: bool
    ) -> None:
        """Remove the cached entries that a path found to be a directory contradicts.

        For the probe of ``info()``, a single page of the keys below the path.
        The listings of the directories above it are removed unless they show
        it: one with the delimiter ``/`` lists the directory that leads
        to it, and a recursive one lists a key below it, and the entries that
        the probe listed, files as they are. The other entries cached below
        the directory are not compared, since each probe would scan the cache
        for them. In a directory bucket, whose listings with the delimiter
        ``/`` also show the key prefixes of multipart uploads in progress, a
        directory found only as a common prefix does not require a key in a
        recursive listing. Nothing is cached.

        Args:
            name: The name of the directory that the path was found to be.
            entries: The entries that the probe listed directly below the
                directory: files, and directories named after common
                prefixes. Empty if S3 counted keys without listing them.
            complete: Whether the probe's page lists the whole directory,
                which is then compared as a listing with the delimiter
                ``/`` is.
        """
        observation: _Observation
        if complete:
            observation = _Listed(name, "/", _Listing(entries), below=False)
        else:
            observation = _FoundDirectory(name, entries)
        self._evict_contradicted(observation)

    def evict_empty_prefix(self, name: str) -> None:
        """Remove the cached entries that a key prefix found to have no keys contradicts.

        For the probe of ``info()``, as
        :meth:`evict_contradicted_by_directory`: the listings of the
        directory and of those above it are compared, and the other entries
        cached below it are not.

        Args:
            name: The name of the directory that the probe looked for.
        """
        self._evict_contradicted(_Listed(name, "/", _Listing([]), below=False))

    def _evict_contradicted(self, observation: _Observation) -> None:
        """Remove the cached entries that a fresh result contradicts.

        The entries that the result may describe (see
        :meth:`_Observation.keys`) are read without passing their keys
        through the ``max_paths`` set (see :meth:`_stored`).

        Args:
            observation: What the fresh result shows.
        """
        stored = self._stored(self.dircache)
        for key in observation.keys(stored):
            value = stored.get(key)
            if value is None:
                continue
            if isinstance(key, tuple) and key[1] == self._LOOKUPS_KEY:
                # Only the results that the fresh one contradicts; those of
                # other parameters that agree stay.
                for lookup_id, entry in list(value.items()):
                    if observation.contradicts_file(key[0], entry[1]) and (
                        value.get(lookup_id) is entry
                    ):
                        value.pop(lookup_id, None)
                if not value:
                    self._evict_lookups_with_parameters(key[0])
            elif self._contradicts(observation, key, value):
                self._evict(key)

    def _contradicts(self, observation: _Observation, key: Any, value: Any) -> bool:
        """Tell whether a fresh result contradicts a cached entry.

        Args:
            observation: What the fresh result shows.
            key: The ``dircache`` key of the entry: a listing or a lookup.
            value: The stored entry.

        Returns:
            True if the entry describes a key or a directory otherwise.
        """
        if isinstance(key, str):
            # A lookup of a file; a bucket lookup is a directory.
            return (
                isinstance(value, dict)
                and value.get("type") == S3ObjectType.S3_OBJECT_TYPE_FILE
                and observation.contradicts_file(key, cast("S3Object", value))
            )
        return self._contradicts_listing(observation, key[0], key[1], value)

    @staticmethod
    def _contradicts_listing(
        observation: _Observation, name: str, delimiter: str, entries: list[S3Object]
    ) -> bool:
        """Tell whether a fresh result contradicts a cached listing.

        Args:
            observation: What the fresh result shows.
            name: The name of the listed directory.
            delimiter: The delimiter of the listing.
            entries: The cached listing.

        Returns:
            True if the listing shows a file or a directory that the result
            shows otherwise, or misses one that the result shows below the
            listed directory.
        """
        index = _Listing.index_of(entries)
        for file_name in observation.listed_files(index):
            if observation.contradicts_file(file_name, index.files[file_name]):
                return True
        for directory in observation.listed_directories(index):
            if observation.directory(directory) is False:
                return True
        prefix = name + "/"
        for found, is_file in observation.found(prefix, delimiter):
            child = _child(prefix, delimiter, found)
            if child is not None:
                listed = child in index.directories
            elif is_file:
                listed = found in index.files
            elif delimiter:
                listed = found in index.directories
            else:
                listed = observation.weak_directories or index.has_file_below(found + "/")
            if not listed:
                return True
        return False

    def get_buckets(self) -> list[S3Object] | None:
        """Get the cached bucket listing.

        Returns:
            The buckets, or None if the listing is not cached.
        """
        return cast("list[S3Object] | None", self._get(self.dircache, ""))

    def put_buckets(
        self, buckets: list[S3Object], since: tuple[object, object] | None = None
    ) -> None:
        """Cache the bucket listing.

        Args:
            buckets: The buckets that ListBuckets listed.
            since: The generation of ``""`` taken before the request (see
                :meth:`generation`); a listing whose request started before
                an invalidation of the bucket listing is not cached, and
                removes the cached one, which it would have replaced. None
                caches it regardless.
        """
        if self._kept(since, ""):
            self._store("", buckets, "", since)
        else:
            self._evict("")

    def invalidate_bucket(self, bucket: str) -> None:
        """Remove the cached entries of a bucket that has been created or deleted.

        The bucket holds none of the entries cached below it, so every entry
        of the bucket is removed, also the dictionaries of lookups with
        parameters whose ``DirCache`` entry has expired or been evicted, and
        the bucket listing. :meth:`invalidate_path` of the bucket path
        removes only the entries of the bucket itself.

        Args:
            bucket: The name of the bucket.
        """
        self._invalidating(bucket)
        self._invalidate_buckets()
        self._evict_entries_of(bucket)

    def _invalidate_buckets(self) -> None:
        """Invalidate the cached bucket listing."""
        self._invalidating("")
        self._evict("")

    def _evict_entries_of(self, bucket: str) -> None:
        """Remove every cached entry of a bucket or below it, except the bucket listing.

        Args:
            bucket: The name of the bucket.
        """
        for key in list(self._stored(self.dircache)):
            if self._in_bucket(key, bucket):
                self._evict(key)
        # The current dictionaries of lookups with parameters, including
        # those whose DirCache entry is gone, are known only to the registry.
        # The keys of its underlying dictionary are listed with list(), which
        # takes each key present when the listing starts. Iterating the
        # WeakValueDictionary can skip a key that another thread changes
        # meanwhile, and dict.copy() can compare keys.
        registry: dict[Any, Any] = self._registry.data  # type: ignore[attr-defined]
        for lookup_key in list(registry):
            if self._in_bucket(lookup_key, bucket):
                self._evict_lookup(lookup_key)

    @staticmethod
    def _in_bucket(key: Any, bucket: str) -> bool:
        """Tell whether a key of the cache belongs to a bucket or a path below it.

        Args:
            key: A ``dircache`` key or a lookup key (see :meth:`_bucket_of`).
            bucket: The name of the bucket, which can contain slashes, as an
                access point ARN does.

        Returns:
            True if the name is the bucket or starts with ``bucket/``.
        """
        while isinstance(key, tuple):
            key = key[0]
        return bool(key == bucket or key.startswith(bucket + "/"))

    def get_listing(self, name: str, delimiter: str) -> list[S3Object] | None:
        """Get the cached listing of a directory.

        Args:
            name: The name of the bucket or the directory, as a listing names
                it.
            delimiter: The delimiter of the listing; ``""`` for a recursive
                one.

        Returns:
            The listed directories and files, or None if the listing is not
            cached.
        """
        return cast("list[S3Object] | None", self._get(self.dircache, (name, delimiter)))

    def put_listing(
        self,
        name: str,
        delimiter: str,
        files: list[S3Object],
        since: tuple[object, object] | None = None,
    ) -> None:
        """Cache the complete listing of a directory, and remove the entries that it contradicts.

        An empty listing is not cached, and removes the cached one, so that a
        cached listing shows that the directory exists. The listing, empty or
        not, removes the cached entries that it contradicts (see the class
        docstring): the lookups and the listings below the directory, its
        listing with the other delimiter, and the listings of the
        directories above it.

        Args:
            name: The name of the bucket or the directory, as a listing names
                it.
            delimiter: The delimiter of the listing; ``""`` for a recursive
                one.
            files: The complete listing of the directory.
            since: The generation of the bucket taken before the request
                (see :meth:`generation`), which decides whether the listing
                is cached. None caches it regardless.
        """
        bucket = self._bucket_of(name)
        listing = _Listing(files)
        self._evict_contradicted(_Listed(name, delimiter, listing))
        key = (name, delimiter)
        if not files:
            self._evict(key)
        elif self._kept(since, bucket):
            self._store(key, listing, bucket, since)

    def get_entry(self, path: S3Path) -> S3Object | None:
        """Get the cached entry of a path: its lookup, or its entry in a listing that holds it.

        Args:
            path: The path of the bucket or the object.

        Returns:
            The cached lookup of the path without lookup parameters, or else
            the entry of the cached parent listing named as the path, a file
            before a directory, since a key can be both an object and a key
            prefix. Without a cached parent listing, the file named as the
            path in the nearest cached recursive listing of a directory above
            it, which does not tell that a path is missing or a directory.
            None if no cached entry describes the path. A listing of
            the path itself is not used, because it cannot tell whether an
            object of the same name exists. A path with a version uses only
            its own lookup, because listings describe the current versions.

        Raises:
            FileNotFoundError: If a cached listing of the parent directory of
                a key path does not contain the path, unless the key ends in
                a slash.
        """
        dircache = self.dircache
        lookup = self._get(dircache, self._lookup_key(path))
        if lookup is not None:
            return cast("S3Object", lookup)
        if path.version_id:
            return None
        listing = self._get(dircache, self._parent_listing_key(path))
        name = path.name
        if listing is None:
            above = name
            while "/" in above:
                above = above.rpartition("/")[0]
                recursive = self._get(dircache, (above, ""))
                if recursive is not None:
                    return _Listing.index_of(recursive).files.get(name)
            return None
        directory = None
        for entry in listing:
            if entry["name"] == name:
                if entry.type == S3ObjectType.S3_OBJECT_TYPE_FILE:
                    return cast("S3Object", entry)
                directory = directory or entry
        if directory is None and path.key and not path.key.endswith("/"):
            raise FileNotFoundError(str(path))
        # A key that ends in a slash, such as the folder marker dir/, is
        # missing from the listing of its own key prefix, bucket/dir, when
        # only keys below it exist; a lookup then finds the directory, so it
        # is looked up. The bucket listing holds only the buckets that the
        # caller owns, so a bucket missing from it is looked up with
        # HeadBucket.
        return cast("S3Object | None", directory)

    def clear(self) -> None:
        """Remove every cached entry."""
        # A new dictionary of tokens, which no generation taken before
        # matches, replaces the old one in a single assignment.
        self._invalidations = {}
        self._registry.clear()
        self.dircache.clear()

    def invalidate_name(self, name: str, trailing: int = 0) -> None:
        """Remove the cached entries of a path string and of the directories above it.

        For the public ``invalidate_cache()`` of a string; a change of an
        object calls :meth:`invalidate_path`.

        The bucket listing is removed only by the root, ``""``, and the lookup
        of a bucket only by the bucket path. A path with a
        version invalidates the lookup of the version, and also the object
        path without the version, because deleting or copying a version can
        change the current version of the object. It also invalidates the
        keys that end in its query, in each spelling that names the version,
        such as the keys ``a/x?versionId=v1`` and ``a/x?version_id=v1`` of
        ``bucket/a/x?versionId=v1``, which a listing names as the paths. Only
        the path itself is parsed for a version: the directories above it are
        named as they are listed, such as ``bucket/a/dir?versionId=v1`` for
        the key ``a/dir?versionId=v1/x``. A path that ends in slashes is
        invalidated both with and without them, since lookups strip them
        while a key such as ``dir//`` is listed in the directory
        ``bucket/dir/``. The slashes after a version ID are part of the
        ID instead, and stay in ``name``.

        Args:
            name: The path without the protocol and its trailing slashes.
            trailing: The number of trailing slashes that the path was given
                with.
        """
        if not name:
            self._invalidate_buckets()
            return
        self._invalidating(self._bucket_of(name))
        for spelling in (name, name + "/" * trailing) if trailing else (name,):
            base, version_id = S3Path._split_version_id(spelling)
            if not version_id or not base.partition("/")[2]:
                # Also the directory of a trailing slash. A version ID query
                # is read only after a key, so that of a bucket path, such as
                # the listed name bucket/?versionId=v1 of a key at the root,
                # is part of the name.
                self._evict_name(spelling)
                continue
            # The lookup of the version, the keys that end in the query in
            # each spelling that names the version, and the object path
            # without the version.
            self._evict_lookup((base, self._VERSION_KEY, version_id))
            for query in S3Path.VERSION_QUERY_NAMES:
                self._evict_name(f"{base}?{query}={version_id}")
            self._evict_name(base)

    def invalidate_path(self, path: S3Path) -> None:
        """Remove the cached entries of a path and of the directories above it.

        For a written, copied or deleted object, or version of one, also if
        the outcome of the request is unknown, and for the public
        ``invalidate_cache()`` of an ``S3Path``. The lookups of the path, and
        the listings and the lookups of the directories above it are removed.
        A path with a version removes the lookup of that version, and then
        the entries of its key. The lookup of the bucket is removed only for
        the bucket itself, since writing an object does not change it. A
        bucket path removes only the lookups and the listings of the bucket
        itself; :meth:`invalidate_bucket` also removes the entries cached
        below it and the bucket listing.

        Args:
            path: The path of the bucket or the object.
        """
        self._invalidating(path.bucket)
        if path.version_id:
            self._evict_lookup(self._lookup_key(path))
        self._evict_name(path.name)

    def _evict_name(self, name: str) -> None:
        """Remove the cached entries of a name and of the directories above it.

        The names of the directories are cut at their last slash without
        parsing them, so that a directory named with a version ID query or
        an empty segment is invalidated as it is listed. The listings of the
        bucket are removed, and its lookup only if the name is the bucket.

        Args:
            name: The name of the bucket, the directory or the object.
        """
        given = name
        # The walk ends at the bucket, whose name can contain slashes, as an
        # access point ARN does.
        bucket = self._bucket_of(name)
        while name:
            parent = name.rpartition("/")[0]
            self._evict((name, "/"))
            self._evict((name, ""))
            if name != bucket or name == given:
                self._evict_lookup(name)
            if name == bucket:
                break
            name = parent

    def _evict_lookup(self, key: str | tuple[str, str, str]) -> None:
        """Remove the cached lookups under a lookup key, with and without parameters.

        The dictionary of lookups with parameters stops being current, so
        that a lookup that read it before and stores it again does not make
        its results usable again.

        Args:
            key: The lookup key (see :meth:`_lookup_key`).
        """
        self._evict(key)
        self._evict_lookups_with_parameters(key)

    def _evict_lookups_with_parameters(self, key: str | tuple[str, str, str]) -> None:
        """Remove the cached lookups with parameters under a lookup key.

        The dictionary stops being current (see :meth:`_evict_lookup`).

        Args:
            key: The lookup key (see :meth:`_lookup_key`).
        """
        self._registry.pop(key, None)
        self._evict((key, self._LOOKUPS_KEY))

    def _evict(self, key: str | tuple[Any, ...]) -> None:
        """Remove a ``dircache`` entry if it exists.

        ``DirCache.pop()`` reads and then deletes the entry, so it raises
        KeyError when another thread removes the same entry in between,
        such as the request threads of ``rm()`` invalidating a shared parent
        at once. A single ``del`` raises KeyError only when the entry is
        already gone, which this ignores.

        Args:
            key: The key of the entry.
        """
        with contextlib.suppress(KeyError):
            del self.dircache[key]
