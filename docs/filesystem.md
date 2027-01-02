<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

(filesystem)=

# S3 filesystem

PyAthena ships its own [fsspec](https://filesystem-spec.readthedocs.io/en/latest/)-compatible
filesystem implementation for Amazon S3 (`S3FileSystem`), built on boto3, with an API
surface compatible with [s3fs](https://github.com/fsspec/s3fs) for users migrating from it.

The filesystem is used internally by the pandas, Polars, and S3FS result sets to read query results
from S3, and can also be used independently for S3 file operations.

(filesystem-fsspec-registration)=

## fsspec registration

Importing `pyathena.pandas` or `pyathena.polars` registers `S3FileSystem` as the fsspec
`s3` / `s3a` protocols via `pyathena.filesystem.register_s3_filesystem`. This replaces
fsspec's default lazy mapping of the `s3` protocol to s3fs, which means
`fsspec.filesystem("s3")` returns PyAthena's implementation and s3fs-specific settings
(such as the `S3FS_LOGGING_LEVEL` environment variable) have no effect.
The registered class is the synchronous `S3FileSystem`, whose `async_impl` is `False`.
Like fsspec's other synchronous filesystems, it accepts and ignores `asynchronous=True`,
so `fsspec.filesystem("s3", asynchronous=True)` returns a synchronous filesystem; libraries
such as zarr check `async_impl` and wrap it. For a native asynchronous filesystem, use
{ref}`AioS3FileSystem <aio-s3-filesystem>`.

A filesystem class that has already been registered explicitly is also overwritten,
with a warning log, so that the replacement is diagnosable. To restore another
implementation, re-register it afterwards:

```python
import fsspec
import s3fs

import pyathena.pandas  # Registers PyAthena's S3FileSystem.

fsspec.register_implementation("s3", s3fs.S3FileSystem, clobber=True)
```

## Basic usage

The filesystem can be created from a PyAthena connection with `s3_filesystem()`, which
gives it the S3 client and the retry policy of the connection (see "S3 client" in
[Usage](usage.md)), with a boto3 S3 client, or with s3fs-compatible credential
arguments:

```python
import boto3

from pyathena import connect
from pyathena.filesystem.s3 import S3FileSystem
from pyathena.fs import s3_filesystem

fs = s3_filesystem(connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/",
                           region_name="us-west-2"))

# Or with a boto3 S3 client, and optionally a retry policy (see "Retries").
fs = S3FileSystem(client=boto3.client("s3", region_name="us-west-2"))

# Or with direct credentials (s3fs-compatible arguments).
fs = S3FileSystem(key="YOUR_ACCESS_KEY", secret="YOUR_SECRET_KEY")

# Or with a named profile.
fs = S3FileSystem(profile="YOUR_PROFILE")

# Or anonymously for public buckets.
fs = S3FileSystem(anon=True)
```

The filesystem uses a given client as it is and does not close it. Combining `client`
with an argument from which the filesystem builds a client, such as `key`, `secret`,
`token`, `profile`, `anon`, `endpoint_url`, `client_kwargs`, `config_kwargs`, or
`region_name`, raises `TypeError`; such settings from fsspec's configuration, such as
the `FSSPEC_S3_ENDPOINT_URL` environment variable, are ignored. `requester_pays`, `max_workers`, the cache options,
and the arguments of fsspec can be combined with it. `s3_filesystem()` takes the other
arguments of the filesystem, and `AioS3FileSystem` as its second argument.

The arguments of `S3FileSystem` and `AioS3FileSystem` are keyword arguments. A
`connection` argument raises `TypeError`; create the filesystem of a connection with
`pyathena.fs.s3_filesystem(connection)`, or `pyathena.fs.s3_filesystem(connection,
AioS3FileSystem)`, or pass `client=connection.s3_client` and
`retry_config=connection.retry_config`.

The S3 client computes checksums of uploads and validates those of downloads by
botocore's `request_checksum_calculation` and `response_checksum_validation` options,
set with `s3_config` of the connection, with `config_kwargs`, or in the configuration of
a given client; see "Checksums" under "S3 client" in [Usage](usage.md) for their
settings and their effect on data integrity.

Standard fsspec operations work as expected:

```python
fs.ls("s3://YOUR_S3_BUCKET/path/to/")
fs.find("s3://YOUR_S3_BUCKET/path/to/")
fs.exists("s3://YOUR_S3_BUCKET/path/to/object")
fs.info("s3://YOUR_S3_BUCKET/path/to/object")

with fs.open("s3://YOUR_S3_BUCKET/path/to/object", "rb") as f:
    data = f.read()

fs.pipe("s3://YOUR_S3_BUCKET/path/to/object", b"data")
fs.cat("s3://YOUR_S3_BUCKET/path/to/object")
fs.cp("s3://YOUR_S3_BUCKET/src", "s3://YOUR_S3_BUCKET/dst")
fs.rm("s3://YOUR_S3_BUCKET/path/to/", recursive=True)
```

`cat`, `cat_ranges`, `get`, `put`, `pipe` with a mapping of values, `cp`, and `mv`
transfer their objects in parallel, `batch_size` objects at a time:

```python
fs.get("s3://YOUR_S3_BUCKET/path/to/", "local/dir/", recursive=True, batch_size=16)
```

`batch_size` is an argument of these methods, of `rm`, and of `S3FileSystem`. By default,
and with `-1`, it is the filesystem's `max_workers`. The transfers of a batch run in
threads of their own. With several transfers at once, each object sends at most
`max(1, max_workers // n)` range reads, parts, or part copies at once, `n` being the
smaller of `batch_size` and the number of paired paths (for `put`, of the local files),
so that a batch keeps about `max_workers` requests in the request pool and as many parts
in memory; a smaller positive `max_workers` given to the method is kept. A single paired
path keeps the filesystem's `max_workers` by default. `cat`, `cat_ranges`, and a small `pipe` send their
single request from the transfer's thread, so a `batch_size` larger than `max_workers`
sends that many requests at once.
As with fsspec's `AsyncFileSystem`, the mapping of `pipe` may be any object other than a
string with an `items()` method, such as a `dict` or a `types.MappingProxyType`, and the
starts and ends of `cat_ranges` may be lists, tuples, or other sequences with one offset
per path, or one offset for all of them.
`cat` of a single path whose expansion names only that path returns its bytes and raises
the error of its read whatever `on_error` is; otherwise, such as for a list of one path,
it returns a dict.

When a transfer fails, no further transfer starts, the retries of the running ones stop,
and the error is raised once they have ended. A running multipart upload or copy sends
no further part and is aborted instead of being completed, and a running download reads
and writes no further block. A request already sent, such as the PutObject of a small
object, runs to its end, and a CompleteMultipartUpload request that has been sent keeps
its retries; a multipart copy that has been completed still attempts every annotation. The transfers that ended before the failure stay done, and their number is
not bounded by `batch_size`. `mv` deletes the sources only once every copy has
succeeded. `on_error` of `cat` and `cat_ranges` keeps its fsspec meaning; `cp` skips a
missing source with `on_error="ignore"` and raises it with any other value, as fsspec's
`AsyncFileSystem` and s3fs do. With `on_error="omit"` or `"return"` of `cat`, `"return"`
of `cat_ranges`, or `"ignore"` of `cp` for a missing source, those errors do not stop
the batch.

Pairs whose result would depend on the order of the transfers raise `ValueError` before
anything is transferred: two sources of `get`, `put`, `cp`, or `pipe` with the same
destination, including two paths of one existing local file or one file-like object,
and a `cp` destination that is another source. A local directory, which `put` skips,
does not conflict, and neither do two directories that `get` creates at one local path.
A source of `get` that writes a file at a local path that another destination lies below,
such as the object `key` with the key `key/child`, or that is an existing local directory,
conflicts; a directory does not. A listed key that ends in a slash, such as a folder
marker, is a local directory when `get` pairs it with a local path, so `get` creates the
directory instead of downloading the key; into a file-like destination or `outfile`, the
key is downloaded. The other sources of `get` are looked up for these checks only when
their local paths are the same, are existing directories, or another destination lies
below them; a lookup that fails, such as that of a missing source, raises its error, such
as `FileNotFoundError`, before any download. `get` creates the directories among them
without looking them up again. Local paths that do not exist yet are
compared as strings, after `os.path.normcase`, so on a case-insensitive filesystem other
than Windows, such as the default one of macOS, give `get` destinations that differ by
more than case. A `cp` of an object onto itself, such as with
`MetadataDirective="REPLACE"`, is no conflict. `mv` raises for the same pairs as `cp`.
A source of `cp` or `mv` without an object at its key, such as a key prefix given in a
list, writes no destination and does not conflict; the sources without a version whose
destinations conflict are looked up with HeadObject before anything is copied. `get`
with `outfile` writes the objects into it one after another, in order.
`get` and `put` advance the progress of their callback by one for each pair as its
transfer ends, also when it fails; `put` transfers only the local files, not the
directories. Before uploading anything, `put` raises `ValueError` if the destination of
a local file is not an S3 path, names a version, or names the object of another file; a
destination without a key, to which `put_file` writes nothing, is not checked. `copy`,
`get` and `put` pass their paths to `cp_file`, `get_file` and `put_file` without the
protocol, also those of two lists, `mv` copies its paths in the same form, and `get`
names the branch of its callback for a source the same way. `pipe` passes each path to
`pipe_file` as an `S3Path`.

`rm` deletes up to 1,000 objects per DeleteObjects request, `batch_size` requests at a
time. Its `max_workers` argument is a deprecated alias of `batch_size`. Unlike the
transfers, `rm` sends every request, also after one fails, and raises once they have
ended: the first exception that a request raised, in the order of the requests, or else
an `OSError` that lists the objects that S3 did not delete.

`mv` deletes the copied sources with DeleteObjects requests as `rm` sends them, and
deletes a source without a `?versionId=` suffix only if it still has the ETag of the
object that was copied, so a replacement with another ETag is kept. Such a source is
copied with `CopySourceIfMatch` on the ETag of its lookup, which can come from the
cache. If that condition fails with 412, the source is looked up again without the cache
and copied once more on the ETag of that lookup. The source is then deleted on the ETag
that it was copied with. If another client replaces a source after its copy with an
object of another ETag, S3 keeps the replacement, and once every request has ended, `mv`
raises an `OSError` that lists it with `PreconditionFailed`. A source that another
client deleted after its copy, including one whose current version is a delete marker,
is no error. A source that more than one pair copies is deleted on the ETag of the last
of those copies in the order of the pairs. A `CopySourceIfMatch` given as a keyword
argument is sent instead, and the source is deleted on that ETag. With a
`CopySourceIfUnmodifiedSince` given as a keyword argument, and no `CopySourceIfMatch`,
no `CopySourceIfMatch` is added to a CopyObject request, and the source is looked up
without the cache and deleted on the ETag of that lookup, which that request is not
bound to (the parts of a multipart copy are bound to the ETag of its HeadObject). Once
every copy has succeeded, a source that no longer has the ETag of that lookup fails the
deletion with `PreconditionFailed`, and one that has it again is deleted. A 412 of
another condition, such as `IfNoneMatch="*"` on the destination, fails the move without
another copy. A source with a `?versionId=` suffix, including `null`, is deleted by its
version ID without an ETag, which S3 does not accept together with a version ID, so a
write that replaces a `null` version after its copy is deleted. In a bucket with
versioning enabled, the deletion of a key adds a delete marker. Deleting on an ETag
needs `s3:GetObject` on the source in addition to `s3:DeleteObject`.

`get` and `get_file` download each object in waves of parallel range reads of the block
size: at most `max_workers` ranges at a time, and no more than the request pool runs at
once. The ranges of a wave are written in order before the next wave is read, so a
download holds at most one wave of data, `max_workers` × the block size, apart from a
range that a thread of the request pool has just read until its call returns. Without
`compression`, a block size that is not positive reads an object in one range and holds
it whole. A
destination whose `write()` takes part of the data is given the rest again, and the
callback counts what each write takes; a `write()` that returns 0 fails the download
with `OSError`. A `write()` that returns `None` counts as having taken all of the data,
so a non-blocking raw file, whose `write()` returns `None` when it would block, is not
supported as a destination. `cache_type`
and `cache_options` do not apply: no data cache reads the object. The range reads are
conditional on the ETag, and the version, if any, of the object looked up when the
download starts, which can come from the listing cache, as with `open` below: an object
replaced during the download fails it with `OSError`, unless the download reads a version
other than `null`, which a replacement does not change. An `IfMatch` given is sent
instead. A
failed download leaves the part written so far in the local file, as fsspec's
`get_file` does. With `compression`, the object is decompressed into the destination,
read in order through a block cache, which reads ahead of the decompressor; a block size
that is not positive takes the filesystem's.

Writes with `pipe`/`pipe_file` issue a single PutObject request for data up to the
block size (5 MiB by default); larger data is uploaded as a parallel multipart upload
through the buffered file path. Inside an
[fsspec transaction](https://filesystem-spec.readthedocs.io/en/latest/features.html#transactions),
writes are deferred until the transaction commits and are discarded on rollback.
There, data of exactly the block size is also uploaded as a multipart upload, which the
commit completes.
With the `compression` argument (a codec of fsspec, or `"infer"` from the extension of
the path), `pipe`/`pipe_file` compress the data before uploading it, and the sizes in
this section apply to the compressed data.

A binary file that `open` returns with a codec, given as `compression` or inferred from
the extension of the path, is an `S3CompressedFile`, which reads or writes the object
through the codec, and a text file wraps one. Its close also closes the file of the
object, so that a written file is committed when it is closed, unless `autocommit` is
False, as inside a transaction, which commits it.

A multipart write of a file returned by `open` keeps at most `max_workers` parts in
flight, counting the parts of the written data and the parts copied from the existing
object in an append, and waits for one of them to finish before it submits another. The
parts take about `max_workers` × the block size of memory, in addition to the buffered
data of the file. If a part has failed before the write submits another part, the write
raises its error instead of uploading the rest of the data, and aborts the multipart
upload after the parts being uploaded or copied finish. A part that fails after the last
write raises its error at the next write, when the file is closed, or when the
transaction commits, and the multipart upload is aborted.
`max_workers` is an argument of `S3FileSystem`, `AioS3FileSystem`, `open`, and the
transfer methods, such as `get`, `put`, `pipe`, `cp`, and `mv`. `open`, `get_file`,
`put_file`, and `pipe_file` raise `ValueError` for a `max_workers` that is not positive
when they transfer a file, whatever its size, before transferring anything; `get`,
`put`, and `pipe` take 0 for the default, as `None`.

The requests that the files and operations of a filesystem run in parallel (range
reads, parts, part copies, the ACLs of a recursive `chmod`, the DeleteObjects batches of
`rm`, and the aborts of `clear_multipart_uploads`) share one request pool of the
filesystem, with `max_workers` threads. Each file or operation runs at most its own
`max_workers` requests at once in that pool. A request submitted from a thread of the
pool runs in that thread without counting toward the limit, so that the thread does not
wait for a place that it holds. The `max_workers` of the filesystem
defaults to the `max_pool_connections` of its S3 client: 10 unless configured, or that
of the given `client`, such as the client of the connection. A client that the
filesystem builds takes its `max_pool_connections` from `max_workers` unless
`config_kwargs` sets it; `max_workers` does not change the connection pool of a given
client. For more parallel requests, raise `max_workers`, and with a given client, also
its `max_pool_connections`, such as with the `s3_config` of the connection. `close()`, or the end of a `with` block, releases the threads of the pool once they
are idle, and the filesystem stays usable.

(filesystem-pickling)=

### Pickling and processes

A filesystem created with s3fs-compatible arguments can be pickled, as for Dask, Ray, or
`multiprocessing` workers: the unpickled filesystem builds its own client from the same
arguments. A filesystem created with `client` or `s3_filesystem()`, and
the files that it opens for reading, raise `TypeError` when they are pickled, as a boto3
client cannot be pickled; as in fsspec, a file opened for writing cannot be pickled. To use a filesystem in such workers, create it with s3fs-compatible
arguments, such as `profile` or `region_name`, or create a filesystem in each worker.

In a forked child process, create a new filesystem. A file that the parent opened raises
`RuntimeError` there from its reads, writes, and flushes, `commit()`, and `discard()`,
and closing it only marks it closed, without uploading or aborting anything.

Close a file returned by `open` explicitly or with a `with` block. A file that is not
closed is closed when it is finalized, which commits its written data unless
`autocommit` is False:

- When it is finalized during a pass of the cyclic garbage collector, it is closed in a
  new thread that starts once the collection has ended. When it is finalized in a
  thread of an `S3ThreadPool`, such as the request pool of a filesystem, it is closed
  in a new thread. The interpreter waits for these closes when it exits, and starts
  one that an interrupt kept from starting once it was handed over. If no thread can
  be started, the file is left unclosed and its multipart upload incomplete.
- When its last reference is dropped elsewhere, it is closed before that returns.
- During interpreter finalization, or after the exit has waited for the closes in new
  threads, it is closed in the finalizing thread instead of a new thread. The request
  pools take no more calls then, so a file with data left to upload as a part is not
  committed, and its multipart upload is aborted.

If the garbage collector finalizes the write buffer of a file before the file, the data
of the file is not committed, and its multipart upload is aborted.

`close()` called during a pass of the cyclic garbage collector, such as by another
finalizer, closes the file in the same way, in a new thread that starts once the
collection has ended, and returns before the file is closed. A later `close()`,
`commit()`, or `discard()` of the file waits for that close to end, and starts it if an
interrupt kept it from starting. One in another thread also starts it once it is still
not started after a second, so a collection whose finalizers take longer than that can
see the file closed before it ends. A `close()` during a collection that interrupted a
flush, commit, or discard of the file in the same thread is left to that operation
instead, and the file stays open if the operation leaves it open, until it is closed or
finalized; a `commit()`, `discard()`, or `flush(force=True)` then raises `RuntimeError`.
During a collection
or in a thread of an `S3ThreadPool`, `close()` returns without waiting instead, and
`commit()` and `discard()` raise `RuntimeError`. If no thread could be started for that
close, a later `close()`, `commit()`, or `discard()` of the file elsewhere closes it
first.

A file opened in text mode is closed by its text wrapper when the wrapper is finalized.
The wrapper writes its remaining text to the file in the thread that finalizes it, and
then closes the file there, or as above during a collection. During a collection, that
write only adds the text to the buffer of the file, which the close that the collection
hands over uploads; if the collection runs while a flush of the same file that is not
its final flush uploads the buffer, the text is refused, and that flush closes the file
without committing it. Text written once the final flush has begun raises `ValueError`,
as fsspec does after `flush(force=True)`, and is not committed.
Otherwise, the write waits as any write does, so in a thread of an `S3ThreadPool` it can
wait forever for a part of the file that is queued behind that thread.

An interrupt, such as Ctrl+C, or a failure while a file reads ranges in parallel
cancels the range reads that have not started, and the running ones make no further
attempt. The interrupt or the error is raised once they have ended, and their data is
released. A second interrupt stops that wait, and the reads still finish. `rm` and
`clear_multipart_uploads` send every request also after one fails; an interrupt cancels
those that have not started and is raised once the running ones have ended. An interrupt of
a batch operation, such as `get` or `cp`, does the same as a failed transfer. Closing
the file waits for its running requests; an interrupt of that wait stops it, and the
requests still finish. An interrupt while a
request is being submitted can let one more request than `max_workers` run at once
until the request pool is idle. These guarantees hold for one interrupt at a time. If another interrupt arrives while the cleanup of an interrupt or
an error runs, the call still does not wait forever, but the cleanup may stop early:
the data of finished requests can stay referenced until the garbage collector frees it,
and a multipart upload can be left incomplete. `clear_multipart_uploads` removes such
uploads. An interrupt that arrives right after Python's standard library has acquired one
of its own locks, such as while a request is submitted to the request pool, can leave that
lock held, and the operation or the shutdown of the request pool can then wait forever.

A file returned by `open` whose write, flush, or commit has failed, also in the final
flush of `close()`, or which has been discarded, cannot be committed: its `commit()`
raises `S3WriteStateError`, or first an error of the write that has not been raised yet,
such as that of a failed request. An interrupt that stops a flush, also the final flush of
`close()` or `commit()`, or a write after it added data to the buffer, does the same as
a failure. Inside a
transaction, a write error that the caller catches therefore makes the transaction fail
when it commits, and fsspec discards the files of the transaction that are not
committed yet.

`commit()` of an `S3File` opened for writing that is still open, and not flushed with
`flush(force=True)`, closes it first, which uploads the rest of the written data, and
then commits it once; a transaction commits a
file that was not closed in this way. A text or compressed file that wraps the `S3File`
keeps data of its own until it is closed, so close it before the transaction commits.

`discard()` of an `S3File` opened for writing drops the buffered data, closes the file,
and aborts the multipart upload of an uncommitted write, so that a later `close()`, also
at the end of a `with` block, commits nothing. A write that is already committed, such
as by `flush(force=True)` with autocommit, or by a close handed over to another thread
that `discard()` waits for first, stays committed, and `discard()` aborts nothing. A file
that an interrupt of `discard()` leaves open after it discarded the write raises
`S3WriteStateError` from `write()`, and its `close()` commits nothing. Closing a file again does not wait again for the
running requests whose wait an interrupt stopped.

The block size for writing, given by the `block_size` argument of `open`, `put`, and
`pipe` or, if it is omitted or `None`, by the filesystem's `default_block_size`, must be
between 5 MiB and 5 GiB, inclusive, the part size limits of a multipart upload.
Otherwise, `open`, `put`, and `pipe` raise `ValueError` before uploading anything,
whatever the size of the data and also in a transaction. For these writes, a block size
of 0 or a negative one is not valid.

A multipart upload consists of at most 10,000 parts. `put` and `pipe` upload one part
per block, so with the default block size they can upload up to about 48.8 GiB
(10,000 × 5 MiB). To upload a larger object, use a block size of at least its size
divided by 10,000, either with the `block_size` argument of `put`, `pipe`, and `open`
or with the `default_block_size` argument of `S3FileSystem`. `put` and `pipe` check
the size before uploading anything and raise `ValueError` with the minimum block size
if the data needs more parts. A file written with `open` can take more parts, because
each write that fills the buffer uploads the data beyond its last full block as a
separate part when that data is at least 5 MiB. In an append, the parts copied from
the existing object also count toward the limit. A write with `open` that reaches the
limit raises `ValueError` and aborts its multipart upload. Multipart copies with `cp`
use parts large enough to stay within the limit.

`cp` copies an object larger than 5 GiB with a multipart upload instead of a single
CopyObject request, with the same result as CopyObject. Its `block_size` (5 GiB by
default) is the target size of the copied parts (see `part_ranges()` below), and its
`max_workers` the number of part copies at once; 0 or `None` selects the default. Once
they have paired a source with a destination, including a directory that they skip,
`cp` and `mv` raise `ValueError` for a `block_size` outside 5 MiB to 5 GiB or a negative
`max_workers` before copying anything, whatever the size of the source. If HeadObject reports a size
of at most 5 GiB when the copy starts, for example because the size that `cp` found
came from a cached listing, the object is copied with CopyObject instead. If CopyObject
rejects a source with `InvalidRequest` because it has grown past 5 GiB since its size
was cached, `cp` looks it up again and copies it with a multipart upload. CopyObject parameters given as
keyword arguments are sent to the multipart requests that accept them, such as
`CopySourceIfMatch` to each part copy. With the default `COPY` value of
`MetadataDirective`, `TaggingDirective`, and `AnnotationDirective`, the content headers
(such as `ContentType`) and user-defined metadata, the tags, and the annotations of the
source are copied, and the values given for them are ignored, as CopyObject does. A
`REPLACE` directive uses the given values instead, and `AnnotationDirective="EXCLUDE"`
skips the annotations. Copying the tags needs `s3:GetObjectTagging` on the source, and
copying the annotations needs `s3:ListObjectAnnotations` and `s3:GetObjectAnnotation` on
the source and `s3:PutObjectAnnotation` on the destination. A source without a
`?versionId=` suffix whose HeadObject reports a version ID other than `null` is copied
from that version, which needs `s3:GetObjectVersion` and, to copy the tags,
`s3:GetObjectVersionTagging` on the source. A source without a version, or with the
`null` version, is copied on the condition of the ETag that HeadObject reported: each
part copy is sent with `CopySourceIfMatch`, and a part copy that finds the source
replaced fails the copy and aborts its multipart upload. A `CopySourceIfMatch` given
as a keyword argument is sent instead. HeadObject receives a given `CopySourceIfMatch`
as `IfMatch` and a given `CopySourceIfUnmodifiedSince` as `IfUnmodifiedSince`, so a
source that fails them fails the copy with 412 before anything is written; with a
`CopySourceIfUnmodifiedSince`, the parts are also bound to the ETag of the object that
HeadObject read. The tags are
read and the annotations listed before anything is written; each annotation is read from
the source and copied after the upload completes, so the destination exists without them until the last one is
written. Once the upload has completed, every annotation is attempted, at most
`max_workers` at once, also after another has failed, and the first failure in the order of the annotations is raised once all of them have
ended; the destination is kept. A stop of an enclosing batch, or the cancellation of an
`AioS3FileSystem` copy, that reaches a copy whose upload has completed is raised once its
annotations, if any, have ended, with their failures logged by name; an interrupt, such as Ctrl+C, stops the annotation
copies that have not started and is raised with the failures logged. A failed part
copy aborts the multipart upload. So does a stop of an enclosing batch, or the
cancellation of an `AioS3FileSystem` copy, including one by the shutdown of the event
loop at the end of `asyncio.run()`, unless the CompleteMultipartUpload request has been
sent, and so does an interrupt of the thread that runs the copy, such as Ctrl+C, also
during that request or its retries, unless S3 has already completed the upload, which
then stays committed without its annotations. A CreateMultipartUpload request and the part copies
in flight finish first, without a further attempt, and the requests that have not been
sent are not sent. A CompleteMultipartUpload request that has been sent when a stop or
a cancellation arrives finishes first, with its retries, as the commit of a file does. A further interrupt while the CreateMultipartUpload request
is waited for does not stop that wait, and it is raised once the upload is aborted. One
while the part copies are waited for or the upload is aborted stops the cleanup without
waiting for the part copies that still run, and the upload ID is logged.

Every method of the filesystems also accepts paths as `os.PathLike` objects, such as
`pathlib.PurePosixPath("YOUR_S3_BUCKET/dir/key")`, and uses them as their strings.
`rm`, `cp`, `mv`, `get`, and `put` use a tuple of paths as a list, so a tuple of sources
is paired in order with a list or tuple of destinations.
`pathlib` removes a trailing slash and collapses `//`, so a path with the `s3://`
protocol or a trailing slash needs to be a string. On Windows, `pathlib.Path` joins
its parts with backslashes, so S3 paths need `PurePosixPath`.

A trailing slash names a key, a directory, or a destination directory, depending on
the method, as described under Trailing slashes in Path addressing.

A directory is named after its key prefix without the last slash. A key with an empty
segment, such as `dir//x`, therefore lies in the directory `dir/`, which `ls` of `dir`
lists and `find`, `walk`, and `tree` descend into. Since `ls` drops a trailing slash,
`ls` of `dir/` lists `dir`. `walk` yields the directory under its name `dir/`, and names
it `""` among the directories of `dir`. `find`, `walk`, and `tree` also descend into a
directory whose name ends in a version ID query, such as `dir?versionId=v1` for the key
`dir?versionId=v1/x`, while `ls` of that name looks up version `v1` of `dir`.

S3 request parameters, such as `ContentType`, `ServerSideEncryption`, or `RequestPayer`,
can be given to `open`, `pipe`, and `put` as keyword arguments or in
`s3_additional_kwargs`, and to all of them through the `s3_additional_kwargs` argument
of `S3FileSystem`. The parameters of a call take precedence over those of the
filesystem. A file sends each of its requests only the parameters that the S3 operation
accepts, so, for example, `ServerSideEncryption` for writes is not sent with reads, and
a parameter that a request sets itself, such as the `Range` of a read, takes precedence.
`ContentMD5`, `ContentLength` and the checksum values, such as `ChecksumCRC32`, describe
the whole object: a single PutObject sends them, and a multipart write sends the
checksum values only with the completion of a `FULL_OBJECT` upload, not with its parts.
A `pipe` of data up to the block size outside a transaction sends a single PutObject
request with the `s3_additional_kwargs` that PutObject accepts and its keyword arguments
as given, except that `mode="create"` sends `IfNoneMatch="*"`. `put` sets `ContentType`
from the file extension unless the call or the filesystem gives one.

The parameters in the `s3_additional_kwargs` argument of `S3FileSystem` that authorize
the access to the objects, `RequestPayer`, `ExpectedBucketOwner`, and the `SSECustomer*`
parameters, are sent with every request of the filesystem whose operation accepts them,
listings and copies included. A copy also sends them for its source, as
`ExpectedSourceBucketOwner` and the `CopySourceSSECustomer*` parameters. The parameters
of a call take precedence. With an `SSECustomerKey` there, every object that the
filesystem reads or copies must be encrypted with that key, and every object that it
writes is: a call that asks for another encryption with `ServerSideEncryption` sends both,
which S3 rejects. `sign` signs only the parameters given to it.

```python
sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": YOUR_32_BYTE_KEY}
fs = S3FileSystem(s3_additional_kwargs={"RequestPayer": "requester", **sse_c})
data = fs.cat_file("s3://YOUR_S3_BUCKET/path/to/encrypted.csv")
```

```python
fs = S3FileSystem(s3_additional_kwargs={"ServerSideEncryption": "AES256"})
with fs.open("s3://YOUR_S3_BUCKET/path/to/data.csv", "wb", ContentType="text/csv") as f:
    f.write(b"col1\n1\n")
```

`info` and `exists` accept `ExpectedBucketOwner`, `RequestPayer`, and the
`SSECustomer*` parameters of an object encrypted with a customer-provided key (SSE-C)
as keyword arguments, and ignore other request parameters. The lookups of the object
by `open`, the lookups by which `get_file`, and the check of `get` before its downloads,
find a source to be a directory, and the existence checks of `"xb"`, `mode="create"` and
`touch(truncate=False)`, send these parameters of the file or the write. A lookup
whose parameters, over those of `s3_additional_kwargs` and `requester_pays`, are the
filesystem's own uses the cached results of lookups without them. It also uses the cached
listings, except that a lookup that gives the `SSECustomer*` parameters does not use the
listings of objects, which do not check a customer-provided key, and a bucket lookup that
gives `ExpectedBucketOwner` does not use the bucket listing (ListBuckets), which does not
check it.
A lookup with other values uses only the cached results of lookups with the same values,
not cached listings. HeadBucket sends only `ExpectedBucketOwner`, so a bucket lookup uses
the cached results of lookups with the same `ExpectedBucketOwner`. The existence checks
do not use the listing cache.

```python
sse_c = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": YOUR_32_BYTE_KEY}
with fs.open("s3://YOUR_S3_BUCKET/path/to/encrypted.csv", "rb", **sse_c) as f:
    data = f.read()
```

The lookups of the sources of `cp_file`, `copy`, and `mv`, and of the object of
`setxattr`, send the source's parameters of the copy: `RequestPayer`,
`ExpectedSourceBucketOwner` as `ExpectedBucketOwner`, and the `CopySourceSSECustomer*`
parameters as `SSECustomer*`. `mv` deletes the copied sources with `RequestPayer` and
that expected bucket owner. The requests that `copy` and `mv` send to expand and pair
their paths, such as the listings and the directory checks of the sources and of the
destination, do not send these parameters of the call, but those of the filesystem
described above. `copy` and `mv` with lists of both sources and destinations pair the
paths as given, without these requests.

```python
fs.cp_file(
    "s3://YOUR_S3_BUCKET/path/to/encrypted.csv",
    "s3://YOUR_S3_BUCKET/path/to/copy.csv",
    CopySourceSSECustomerAlgorithm="AES256",
    CopySourceSSECustomerKey=YOUR_32_BYTE_KEY,
    **sse_c,
)
```

A file opened for reading sends its reads on the condition of the ETag looked up when it
was opened (`IfMatch`), so reading an object replaced since raises `OSError`; an
`IfMatch` given to `open` is sent instead. The lookup can answer from the listing cache,
and a read that fails on the ETag looked up evicts the cached entry, so a file opened
afterwards without `IfMatch` reads the object that replaced it. An unpickled file is reopened as a file of
the same class, with the same `max_workers`, and keeps the request parameters of the
file, including the `SSECustomerKey` of an SSE-C object, and this condition. `metadata()`, `getxattr()`,
`url()`, and `setxattr()` of a file send its lookup parameters; `setxattr()` sends them
also under the names of the copy source. In an append, the existing object is read when
the file is opened, or copied as parts when its upload starts, on the condition of the
ETag looked up when the file was opened. If the object was replaced before it is read or
copied, the append raises `OSError`, and its multipart upload, if any, is aborted. The
write of the appended object is not conditional, so it replaces an object written after
the existing object was read or copied. The appended object keeps the attributes of the
existing object that neither the call nor the `s3_additional_kwargs` of the filesystem
give: its system-defined metadata, such as `ContentType`, its user-defined metadata, its
storage class, and its encryption, unless they give any encryption parameter, such as
`ServerSideEncryption`. It does not keep the object lock of the existing object, nor an
`Expires` value that botocore cannot parse as a date, which `S3Metadata.expires_string`
holds, since botocore sends `Expires` as a date. A key that is only a prefix of other keys has no object: reading it raises
`FileNotFoundError`, and appending, exclusive creation (`"xb"`), and `pipe`/`put` with
`mode="create"` write a new object.

(filesystem-read-caching)=

## Read caching

A file opened for reading fetches its data through an fsspec cache, chosen by the
`cache_type` argument of `open` or by the `default_cache_type` argument of
`S3FileSystem`, and `"bytes"` by default. The value is the name of a cache registered in
`fsspec.caching.caches`, so the available names depend on the installed fsspec version.
The common ones are:

- `"none"`: keeps nothing; each read requests the bytes it reads.
- `"bytes"`: reads one block beyond each read and keeps one contiguous range, which
  later reads extend.
- `"readahead"`: reads one block beyond each read and keeps only the last range read,
  which suits many small sequential reads.
- `"blockcache"`: requests whole blocks and keeps the most recently used ones, up to
  `maxblocks` (32 by default).
- `"background"`: like `"blockcache"`, and also reads the next block in a thread while
  the current one is consumed.

The block size is the `block_size` argument of `open` or the filesystem's
`default_block_size` (5 MiB by default). With a block size that is not positive, each
range that the cache requests is read in one request, and `"bytes"` and `"readahead"`
read nothing beyond each read; `"blockcache"`, `"mmap"`, and `"background"` need a
positive block size. Options of the cache, such as `maxblocks`, are
given in the `cache_options` argument of `open`. See
[Read Buffering](https://filesystem-spec.readthedocs.io/en/latest/api.html#read-buffering)
in the fsspec documentation for the other cache types.

```python
fs = S3FileSystem(default_cache_type="readahead")
with fs.open(
    "s3://YOUR_S3_BUCKET/path/to/data.csv",
    "rb",
    block_size=32 * 2**20,
    cache_type="background",
    cache_options={"maxblocks": 2},
) as f:
    data = f.read()
```

The `cache_type` option of PandasCursor and PolarsCursor sets the `default_cache_type`
of the filesystem that reads their results; see {ref}`pandas-s3-read-options` and
{ref}`polars-s3-read-options`. For the cache that S3FSCursor uses, see
{ref}`s3fs-s3-read-options`.

(filesystem-listing-cache)=

## Listing cache

The filesystem caches what it learns from S3 about paths:

- the listings of directories (ListObjectsV2), and the bucket listing (ListBuckets);
- the lookups of objects (HeadObject) and buckets (HeadBucket).

`ls`, `find`, `walk`, `glob`, `du`, `info`, `exists`, `isfile`, `isdir` and `open` answer
from these entries without a request where they can. The cached listing of a directory that
`ls` made also answers the lookups of the paths directly in the directory, and shows that a
key it does not list does not exist; the recursive listing that `find` made answers only
`find` and the methods that use it. A listing that `find` makes with a `prefix` is never
answered from the cache, and is cached only if the prefix ends in `/`, as that of the
directory it lists. Empty directory listings and missing paths are not cached. Lookups with
request parameters such as `SSECustomerKey` or `ExpectedBucketOwner` are cached apart; see
the description of `info` and `exists` above.

Cached entries do not expire by default. These arguments of `S3FileSystem` and
`AioS3FileSystem` configure the cache:

- `use_listings_cache`: `False` caches nothing; `True` by default.
- `listings_expiry_time`: the time in seconds after which an entry is no longer used;
  `None`, no expiry, by default.
- `max_paths`: an entry is used only while it is among the `max_paths` + 1 entries stored or
  read last; `None`, no limit, by default. It does not bound the memory of the cache.

```python
fs = S3FileSystem(listings_expiry_time=60)
```

The changes that the filesystem makes remove the cached entries that they affect: writing,
copying, moving or deleting an object, or replacing its metadata with `setxattr`, removes
the lookups of the object and the listings of the directories above it, also when the
request fails; creating or deleting a bucket removes the entries of the bucket and the
bucket listing. A lookup, including that of the source of a multipart copy, or a listing of
a whole directory, that S3 answers differently from cached entries, such as with another
size of an object, removes those entries.

A change that another client or another filesystem instance makes is not seen while a cached
entry answers, until the entry expires or is removed. To see it, pass `refresh=True` to
`ls`, `find`, `walk`, `glob`, `info` or `exists`, which requests the given path again, or
remove the entries with `invalidate_cache`:

```python
fs.ls("s3://YOUR_S3_BUCKET/path/to/", refresh=True)
fs.invalidate_cache("s3://YOUR_S3_BUCKET/path/to/data.csv")  # The path and its parents.
fs.invalidate_cache()  # Everything.
```

`invalidate_cache` of a path removes the lookup of the path, and the listings and lookups of
the path and of the directories above it, but not the entries below the path. The bucket
listing is removed only by the root path (`""` or `"s3://"`), and the lookup of a bucket
only by the path of the bucket.

## Error translation

S3 error responses are translated into standard Python exceptions, so filesystem
operations raise natural errors instead of botocore's `ClientError`:

| S3 error | Python exception |
| --- | --- |
| `404` / `NoSuchKey` / `NoSuchBucket` | `FileNotFoundError` |
| `405` of a version that is a delete marker (`x-amz-delete-marker: true`) | `FileNotFoundError` |
| `403` / `AccessDenied` | `PermissionError` |
| `BucketAlreadyExists` / `BucketAlreadyOwnedByYou` | `FileExistsError` |
| `PreconditionFailed` of an `If-None-Match` condition | `FileExistsError` |
| `RequestTimeout` | `TimeoutError` |
| Others | `OSError` with the matching `errno` |

`S3ClientError.code_of()` returns the S3 error code of a translated error, or `None` for
an error that is not translated from an S3 error response. `S3ClientError.of()` returns
the `S3ClientError` of that response, or `None`; its `bucket_name` is the bucket that the
response names, such as the missing bucket of `NoSuchBucket`:

```python
from pyathena.filesystem.s3_errors import S3ClientError

try:
    fs.pipe_file("s3://YOUR_S3_BUCKET/path/to/object", b"data")
except OSError as e:
    if S3ClientError.code_of(e) == "SlowDown":
        ...
```

Request parameters that botocore rejects before sending the request
(`ParamValidationError`), such as a misspelled parameter name, raise `ValueError`.

`exists()` returns `True` for a bucket that HeadBucket answers with `403`. For an object,
a `403` raises `PermissionError`: without the `s3:ListBucket` permission on the bucket,
S3 also answers `403` for a key that does not exist.

## Retries

Each request is sent with a retry policy: the `retry_config` of the filesystem, the
retry policy of the connection for `s3_filesystem()`, or `S3RetryConfig()`
(`pyathena.filesystem.s3_retry`). A `pyathena.util.RetryConfig` is accepted as a policy
too, with the same arguments. If the `exceptions` of the policy are the default codes
(`THROTTLING_ERROR_CODES`), the requests also retry the S3 error codes `SlowDown`,
`ServiceUnavailable`, `InternalError`, and `RequestTimeout`
(`S3Core.RETRY_ERROR_CODES`), with the attempts and waits of the policy. That includes a
policy that gives the default codes explicitly. A policy with other `exceptions` is used
as given:

```python
from pyathena.filesystem.s3_retry import S3RetryConfig

# Retries only SlowDown, in up to 3 attempts.
fs = S3FileSystem(retry_config=S3RetryConfig(exceptions=["SlowDown"], attempt=3))
```

botocore also retries these errors within each attempt, as the retry mode of the S3
client sets (`retries` in its `botocore.config.Config`, or the `AWS_RETRY_MODE` and
`AWS_MAX_ATTEMPTS` settings). Unless the maximum attempts are set, botocore sends a
request up to 3 times in `standard` mode, its default, and up to 5 times in `legacy`
mode. So with the default policy (8 attempts) and botocore's default settings, a request
whose error persists is sent up to 24 times before the operation raises the error. The
waits of the policy, which add up to 127 seconds plus jitter, come on top of botocore's
own.

A request body given as a stream, such as `S3Core.put_object(path, Body=file)` or the
`AnnotationPayload` of a PutObjectAnnotation sent with `S3Core.call()`, is sent from
the position where the call found it on each attempt of the policy. A stream whose
position cannot be read with `tell()` and restored with `seek()` is sent without the
retries of the policy.

## Object metadata, tags, and ACLs

```python
# User-defined metadata (x-amz-meta-*).
fs.setxattr("s3://YOUR_S3_BUCKET/path/to/object", attr1="value1")
metadata = fs.metadata("s3://YOUR_S3_BUCKET/path/to/object")
metadata["attr1"]        # User-defined metadata via the mapping interface.
metadata.content_type    # System-defined metadata as typed properties.
fs.getxattr("s3://YOUR_S3_BUCKET/path/to/object", "attr1")

# Object tagging.
fs.put_tags("s3://YOUR_S3_BUCKET/path/to/object", {"tag1": "value1"})
fs.put_tags("s3://YOUR_S3_BUCKET/path/to/object", {"tag2": "value2"}, mode="m")  # Merge.
fs.get_tags("s3://YOUR_S3_BUCKET/path/to/object")

# Canned ACLs.
fs.chmod("s3://YOUR_S3_BUCKET/path/to/object", "bucket-owner-full-control")
fs.chmod("s3://YOUR_S3_BUCKET/path/to/", "private", recursive=True)
```

A recursive `chmod` updates the object at the path, if any, and the objects below it in
parallel. A path with a version ID updates that version only. Once an update fails, the
updates that have not started are cancelled, the running ones make no further attempt,
and the error is raised once they have ended.

Note that `setxattr` rewrites the object by copying it onto itself (S3 does not allow
updating the metadata of an existing object in place), which updates its last-modified
time. The copy keeps the system-defined metadata (such as `ContentType` and
`CacheControl`), the storage class, and the server-side encryption algorithm and KMS
key of the object; parameters given in `copy_kwargs` take precedence over them, and any
encryption parameter replaces all of the kept encryption settings. HeadObject does not
return the KMS encryption context, so pass it in `copy_kwargs` together with the other
encryption parameters. An `Expires` value that botocore cannot parse as a date, which
`S3Metadata.expires_string` holds, is not kept. A path with a version ID raises `ValueError`, since the metadata of an
existing version cannot be changed.

## Multipart upload management

Incomplete multipart uploads continue to accrue storage costs until they are completed
or aborted. The filesystem can discover and abort them:

```python
uploads = fs.list_multipart_uploads("s3://YOUR_S3_BUCKET")
for upload in uploads:
    print(upload.key, upload.upload_id, upload.initiated)

# Abort all incomplete uploads to a key and the keys under it.
fs.clear_multipart_uploads("s3://YOUR_S3_BUCKET/path/to/")
```

## Versioning

With `version_aware=True`, reads pin the object version observed at open time, so a
file handle keeps returning consistent data even if the object is overwritten while
reading. The file path carries the pinned version as a `?versionId=` suffix, which
`metadata()`, `getxattr()` and `url()` of the file also use. Explicit versions can
always be read with the `?versionId=` suffix or the `version_id` argument.
`open()` in read mode, `get_file()` and `cat_file()` also read the version that a
non-empty `VersionId` parameter names when the suffix and `version_id` name none;
`open()` and `get_file()` raise `ValueError` if they name another version. When neither
names a version, an empty `VersionId` is sent as given, also instead of the version
that `version_aware` pins. A file opened for writing drops the parameter, which its
requests do not accept. `get()` passes `version_id` and the parameter to `get_file()`
for each source that it downloads, also each one that a glob pattern or `maxdepth` expands, so a source
whose current name is a prefix downloads that version, and one without that version
raises as `get_file()` does. A listed name that ends in a slash, such as a folder marker,
names a local directory: when one string source is expanded without recursion or with
`maxdepth`, it is left out, and otherwise `get()` creates its local directory without
`get_file()` when it pairs it with a local path.
Only a
`?versionId=` (or `?versionID=`, `?versionid=`, `?version_id=`) query at the end of a
path, after a key, is a version; any other `?` is part of the key. A query whose ID is
empty or has only slashes, such as `?versionId=` or `?versionId=/`, names no version:
it is part of the key. As a path with a version, a path that ends in such a query is
not a glob pattern for `rm()`, `copy()`, `mv()`, `cat()`, `get()` and `expand_path()`,
also where `*`, `?` or `[` occur before the query: `rm("s3://YOUR_S3_BUCKET/key?versionId=")`
deletes only the key `key?versionId=`.
A bucket path with a version, such as `s3://YOUR_S3_BUCKET?versionId=v1` or
`s3://YOUR_S3_BUCKET/?versionId=v1`, is not an S3 path: as for any invalid path, the
methods that read it as a path raise `ValueError`, while `glob()` reads it as a
pattern. `invalidate_cache()` invalidates
`s3://YOUR_S3_BUCKET/?versionId=v1` as the listed name of the key `?versionId=v1` at the
root of the bucket. In contrast,
`s3://YOUR_S3_BUCKET//?versionId=v1` is version `v1` of the key `/`. A version ID may end in
slashes, which a path string keeps after it: `s3://YOUR_S3_BUCKET/key?versionId=v1/`
is version `v1/` of `key`, also when a file of that version is reopened (e.g., when it is
unpickled). In a `glob()` pattern, where `?` matches any character, a trailing
slash after such a query still selects directories. A path with a version is not a
glob pattern: `copy()`, `mv()` and `get()` copy that version to a destination named
after its key. `ls()` and `find()` of a key path with a version return only that
version, named as `ls(versions=True)` names it, without listing the keys under the
path. They look the version up as `info()` does: if HeadObject reports it missing,
`ls()` raises `FileNotFoundError` and `find()` returns nothing, and other errors, such
as the `400 Bad Request` of a version ID that the bucket rejects, are raised.
`info()` of a version other than `null` that the path or `version_id` names gives the
entry the name `bucket/key?versionId=<id>`, as `ls(versions=True)` names a version, and
`du("s3://YOUR_S3_BUCKET/key?versionId=<id>", total=False)` names its size the same
way; an entry looked up without a version, or with the `null` version, is named after
its key. The `version_id` of an entry looked up with HeadObject is the version that
HeadObject reports, or else the requested one, also without `version_aware`, which
alone pins reads to it. An entry listed with
ListObjectsV2, such as one that `info()` answers from a cached listing, has none.

```python
fs = s3_filesystem(
    connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/", region_name="us-west-2"),
    version_aware=True,
)

with fs.open("s3://YOUR_S3_BUCKET/path/to/object", "rb") as f:
    data = f.read()  # Pinned to the version observed at open time.

# List all versions of the objects under a prefix. Each version is named
# "bucket/key?versionId=<id>", except the "null" version, which is named by its key.
fs.ls("s3://YOUR_S3_BUCKET/path/to/", versions=True)

# Typed version information, including delete markers if requested.
versions = fs.object_version_info("s3://YOUR_S3_BUCKET/path/to/object")
for version in versions:
    print(version.version_id, version.is_latest, version.last_modified)
```

Version-aware operations require the `s3:GetObjectVersion` and
`s3:ListBucketVersions` permissions.

Moving a `?versionId=null` source onto its own key copies that version and
deletes the source version when bucket versioning is enabled. If versioning has
never been enabled or is suspended, the move leaves the source in place: copying
onto the key would replace the null version that the subsequent deletion removes.
The same distinction applies to move conflict checks.

A move compares a null version with its unversioned key using `GetBucketVersioning`,
which requires `s3:GetBucketVersioning`. Each relevant bucket is looked up once
during planning; other moves do not make this request. The result is not cached
between moves. A failed lookup stops the move before any copy or deletion.
Directory buckets and their access points do not support versioning, so their null
versions are treated as the key itself without a versioning lookup.

The opt-in S3 versioning integration tests create dedicated temporary buckets and
check unversioned, enabled, and suspended states. See [Testing](testing.md) for the
command and required test permissions.

### Moves and copies through access points

An access point alias, which ends with `-s3alias`, is another name of a bucket, and so
is the name of an access point of a directory bucket, which ends with `--xa-s3`.
`mv()` and `copy()` compare the paths of the bucket and of its access points as the same
objects: an object or a directory moved onto itself through the other name stays in
place, and
conflicting paths raise `ValueError` before anything is copied.

For this, they look up the bucket of an access point with `HeadBucket` when a
destination has the same key as another path under another bucket name and one of the
two names is an access point. The lookup requires `s3:ListBucket`, or
`s3express:CreateSession` for an access point of a directory bucket. A version ID other
than `null` is distinct from its key. The copy of one object onto itself needs no
lookup, unless another copied path has the same key. If the lookup fails or returns no
bucket, the operation raises before anything is copied.

## Path addressing

### Protocols

A path passed to a method of the filesystem may start with `s3://` or `s3a://`, with
`s3::` or `s3a::` as fsspec chains a protocol, or with no protocol:
`s3::YOUR_S3_BUCKET/key` names what `s3://YOUR_S3_BUCKET/key` names. fsspec's own
functions, such as `fsspec.open_files()` and `fsspec.get_mapper()`, read `::` as the
separator of a chained URL, so pass them `s3://` paths. One protocol is removed, so a
method that reads a path that starts with two, such as `s3://s3://YOUR_S3_BUCKET/key`,
raises `ValueError`, as for any invalid path. `unstrip_protocol()` writes
`s3::YOUR_S3_BUCKET/key` as `s3://YOUR_S3_BUCKET/key`, and does not check the path.

A subclass that sets `protocol` reads the paths of every method with its own protocols:
with `protocol = ("myfs",)`, the methods accept `myfs://YOUR_S3_BUCKET/key`,
`myfs::YOUR_S3_BUCKET/key` and `YOUR_S3_BUCKET/key`, and raise `ValueError` for
`s3://YOUR_S3_BUCKET/key` and `myfs://s3://YOUR_S3_BUCKET/key`. A subclass of
`AioS3FileSystem` reads them with its protocols before its internal `S3FileSystem`
receives them.

The methods that read a path as an S3 path check it before their first request: `isfile()`
raises `ValueError` for a path that is not an S3 path, and of the errors of its lookup it
catches only an `OSError`, such as that of a missing object, for which it returns `False`;
`cat_ranges()` raises the
`ValueError` of an invalid path also with `on_error="return"`; and `copy()`, `mv()`,
`get()`, `put()`, `pipe()`, `rm()` and `cat()` raise it for a source or a destination,
also for an entry of a list that they do not pair. Because `get_mapper()` checks a key
with `isfile()`, `key in fs.get_mapper(root)` raises `ValueError` for a key that makes
no S3 path.

### Keys that look like version paths

A path string that ends in a version ID query names that version:
`s3://YOUR_S3_BUCKET/a/x?versionId=v1` is version `v1` of the key `a/x`. A key that
itself ends in such a query, such as `a/x?versionId=v1`, cannot be named by a path
string, and there is no escape syntax. An `S3Path` names it by its bucket, key and
version as they are:

```python
from pyathena.filesystem.s3_path import S3Path

path = S3Path("YOUR_S3_BUCKET", "a/x?versionId=v1")
fs.info(path)
fs.cat_file(path)
fs.cp_file(path, S3Path("YOUR_S3_BUCKET", "b/x?versionId=v1"))
fs.get_file(path, "local-file")
fs.put_file("local-file", path)
```

Every method of `S3FileSystem` and `AioS3FileSystem` that takes a path, and `S3File`,
`S3Core` and `S3PathPairing`, accept an `S3Path`. An `S3Path` is never parsed again or
read as a glob pattern: it names the object of its key as written, also a key that ends
in a slash, such as the folder marker `dir/`, and the directory of its key without the
trailing slashes. `fs.ls(S3Path("YOUR_S3_BUCKET", "dir/"))` lists the directory `dir`,
as `fs.ls("s3://YOUR_S3_BUCKET/dir/")` does, while `fs.open()`, and `rm()`, `cat()`,
`copy()` and `get()` without `recursive`, address the object `dir/`; with `recursive`,
they address it, if it exists, and what is listed below the directory `dir`, but not the
object `dir`. `fs.glob()` returns the name of an `S3Path`, `str()` of it, if
`fs.info()` finds it, as the object or as the directory. A single `S3Path` source that
`get()` writes into a local directory is named after its key without the trailing slash.
`S3Path("YOUR_S3_BUCKET", "/")` is the key `/`, and its directory holds the keys that
start with `/`. `S3Path.of()` parses a path string and returns an `S3Path` as it is. `S3Path("YOUR_S3_BUCKET", "")` is the bucket path, as
`S3Path("YOUR_S3_BUCKET")` is, and `S3Path("YOUR_S3_BUCKET", "a/x", "")` names the key
`a/x` without a version, as `S3Path("YOUR_S3_BUCKET", "a/x")` does.

`find()`, `walk()`, `tree()`, `glob()` and `expand_path()` list such keys by their
buckets and keys, and `rm()`, `chmod()`, `cat()`, `du()`, `copy()`, `mv()` and `get()`
act on the keys that they list in the same way. `put()` writes a local file to the key
named after the file, also when its name ends in such a query. The names that these
methods return are strings, so the name of such a key, passed back to a method as a
path string, names the version, or raises `ValueError` for a key at the root of the
bucket, such as `?versionId=v1`, whose name is a bucket path with a version. The same
holds for an fsspec composition that passes the path string to a method, such as
`fsspec.open(url, expand=False)` or `get_mapper()` (`FSMap`). Where fsspec expands a path
itself, such as `fsspec.open_files()` with a list of paths in a read or append mode, it
reads the path as a glob pattern, whose `?` matches any character. The methods and
`fsspec.open(url, expand=False)` name the version, and an `S3Path` names its bucket, key
and version as they are.
`FSMap` removes a trailing slash from its keys, so a version ID that ends in a slash
cannot be named through `get_mapper()`. The directory of a listed entry, such as the
directory `bucket/dir/` of the keys `dir//x`, is named by its bucket and key, whose
`to_path()` is `S3Path("bucket", "dir/")`; passed back to a method, that path addresses
the directory `dir`. `get_mapper()` takes the root of an `S3Path` as `str()` of it, which
fsspec reads as a path string: the root `S3Path("YOUR_S3_BUCKET", "/")` is the bucket
there.

A file opened with an `S3Path` of such a key, without a version, has the name of the
key as its `path`. Its `url()`, `metadata()`, `getxattr()` and `setxattr()` address its
bucket, key and version, and a pickled copy of the file reopens the same bucket, key
and version: that of its path or `version_id`, or, with `version_aware=True`, the version
pinned when it was opened. A file names its path as `str()` of the `S3Path` that it was opened with,
so `fs.open("s3://YOUR_S3_BUCKET/a/x?versionID=v1").path` is
`YOUR_S3_BUCKET/a/x?versionId=v1`. `open()` infers a `compression` of `"infer"` from the
key, so `s3://YOUR_S3_BUCKET/a/x.gz?versionId=v1` is read as gzip.

### Trailing slashes

What a trailing slash of a path string names depends on the method; an `S3Path` is read
as described under Keys that look like version paths:

| Methods | `s3://YOUR_S3_BUCKET/dir/` | `s3://YOUR_S3_BUCKET//` |
| --- | --- | --- |
| Single-object methods: `cat_file`, `get_file`, `pipe_file`, `put_file`, `rm_file`, `touch`, `cp_file` (source and destination), `sign`, `metadata`, `getxattr`, `setxattr`, `get_tags`, `put_tags`, and a non-recursive `chmod` | The key `dir/`, such as a folder marker | The key `/` |
| Lookups and listings: `info`, `exists`, `isfile`, `isdir`, `size`, `checksum`, `created`, `modified`, `open`, `ls`, `find`, `walk`, `du`, `tree`, `mkdir`, and `rmdir` | `dir`: `info` describes the object `dir` if it exists, and otherwise the directory `dir`; `isfile` and `open` take only the object `dir`; the listings list the directory `dir`, and `ls` returns the object `dir`, if it exists, when no key starts with `dir/` | The bucket |
| Batch methods: `cat`, `rm`, `copy`, `mv`, `get`, `put`, `pipe`, `expand_path`, `glob`, and a recursive `chmod` | As in fsspec: a source that the method expands is `dir`, as for the lookups, and a single destination of `copy`, `mv`, `get`, or `put` is the directory `dir`; a source in a list paired with a list of destinations is the key `dir/`, and so is a destination of `put` in a list paired with a list of local files, as below | The bucket, except in the lists of `copy`, `mv`, `get`, and `put` described below, where it is the key `/` |

The lookups and listings normalize paths as fsspec does, dropping the trailing slashes
(except the slashes that end a version ID, as described under Versioning). An object
whose key ends in a slash, such as a folder marker, is therefore not a file for them:
opening `dir/` for reading reads the object `dir` or raises `FileNotFoundError`, and
opening it for writing, and `pipe`, write the object `dir`, while `pipe_file` and
`put_file` write the object `dir/`. A path with a `?versionId=` suffix keeps the slash
and refers to the object. `find`, and `ls` of the directory, list the object as a file
entry, and `copy`, `mv`, and `get` with lists of both sources and destinations copy or
download it at its key as written, as `cp_file` and `get_file` do, and `copy` and `mv`
write each destination given in a list, and paired with an object, at its key as written:
`get(["s3://YOUR_S3_BUCKET/dir/"], ["out"])` downloads the folder marker `dir/`, and
`get(["s3://YOUR_S3_BUCKET/dir"], ["out"])` the object `dir`. `put` with lists of both
local files and destinations writes each destination at its key as written, as `put_file`
does: `put(["local-file"], ["s3://YOUR_S3_BUCKET/dir/"])` writes the object `dir/`.
`cat_file` sizes a range that needs the size of the object, such as one with a negative
`end`, by the key as written. `get_file` creates a local directory only when no object
has the key as written and the path is a directory: `get_file` of `dir/` downloads a
folder marker `dir/`.

A single source string of `copy`, `mv`, or `get` that ends in a slash, such as
`s3://YOUR_S3_BUCKET/src/`, names the contents of the directory `src`, as in fsspec.
The contents are written below the destination under their keys below `src`. Unlike
fsspec, this also holds when `maxdepth` leaves a single key, or keys that share a longer
prefix.

Such a source names the object `src` instead when `src` is an object and the call has
no `recursive`, or has `maxdepth`. With `recursive` alone, it names the object when no
key starts with `src/`. The object is then copied as `s3://YOUR_S3_BUCKET/src` would be:
into a destination that ends in a slash or is an existing directory, as `src` in it,
and otherwise to the destination itself.

A recursive copy of `src/` when keys start with `src/` copies the directory `src`. The
object `src`, if it exists, goes to the destination itself.

A recursive `chmod()` of `s3://YOUR_S3_BUCKET//` changes the ACLs of the objects that
`find()` lists, including the key `/`, and not the ACL of the bucket. With a `version_id`
argument, `cat_file()` and `get_file()` read that version of the key `/`, while `info()`
of `s3://YOUR_S3_BUCKET//` looks up the bucket and raises `ValueError`, because a bucket
has no versions. A version in the path, as in `s3://YOUR_S3_BUCKET//?versionId=v1`, is a
version of the key `/`, also for `info()`, as described under Versioning.

## Bucket lifecycle

Bucket creation and deletion are infrastructure-level changes and are disabled by
default: `mkdir`/`makedirs` and `rmdir` raise `PermissionError` when they would
create or delete a bucket. Pass the opt-in flags to enable them:

```python
fs = s3_filesystem(
    connect(s3_staging_dir="s3://YOUR_S3_BUCKET/path/to/", region_name="us-west-2"),
    allow_bucket_creation=True,
    allow_bucket_deletion=True,
)
fs.mkdir("s3://YOUR_NEW_BUCKET")
fs.rmdir("s3://YOUR_NEW_BUCKET")  # The bucket must be empty.
```

Creating a key prefix under an existing bucket requires no operation (S3 has no real
directories below the bucket level) and is always a no-op.
`mkdir` of a bucket, and `mkdir` of a key prefix on a filesystem with
`allow_bucket_creation=True`, check whether the bucket exists with a HeadBucket request,
not with the listing cache; `mkdir` of a key prefix otherwise checks it as `exists` does,
from the cache if it holds the bucket. A bucket that HeadBucket denies access to (403)
exists, as for `exists`, so `mkdir` of it raises `FileExistsError` and `mkdir` of a key
prefix under it does nothing.

## Typed S3 operations

### Parse an S3 path

Use `S3Path.parse()` to obtain the bucket, key and version ID of a path:

```python
from pyathena.filesystem.s3_path import S3Path

path = S3Path.parse("s3://bucket/key?versionId=v1")
print(path.bucket, path.key, path.version_id)
```

In 4.0, `S3FileSystem.PATTERN_PATH` and the `parse_path()` methods of
`S3FileSystem` and `AioS3FileSystem` are removed.
`S3Path.parse()` returns an `S3Path` object; access its attributes instead of
unpacking the tuple returned by `parse_path()`.
For direct access to the regular expression, use `S3Path.PATTERN` instead of
`S3FileSystem.PATTERN_PATH`.

### Send S3 requests

`S3FileSystem.core` is an `S3Core`, the typed operations that the filesystem sends
its listing, lookup, read, write, delete, multipart upload, copy, tagging, ACL and
metadata replacement requests with. It can also be built on a boto3 S3 client. Each
operation sends one request (one per page for the iterators and
`list_object_annotations()`); `plan_multipart_copy()` and `copy_object_annotation()`,
described below, send several, and `generate_presigned_url()` signs a URL locally
without a request of its own (signing can refresh the credentials, such as the S3 Express
session of a directory bucket). The requests are sent with the retry policy (see "Retries" above). An
operation raises `FileNotFoundError` for a missing bucket or multipart upload, or for a
missing object or version that it reads, and caches nothing. `copy_object()` and
`upload_part_copy()` with a source version that is a delete marker raise `OSError` with
`EINVAL`, while the filesystem's `cp_file()` raises `FileNotFoundError` for it, as for a
missing file.
Requests sent through `fs.core` do not invalidate the filesystem's cache: call
`fs.invalidate_cache()` after a change, or make it through the filesystem.
`fs.invalidate_cache(path)` of a key keeps the cached lookup of its bucket; call
`fs.exists(bucket, refresh=True)` to check a bucket again.
The keyword parameters of an operation are sent with the fields that it sets from its
other arguments, such as the `Bucket` and `Key` of a path; a field given in both raises
`TypeError`, except for the `CreateBucketConfiguration` of `create_bucket()`, the
checksum configuration of a multipart upload, described below, the retained fields of
`replace_object_metadata()`, which the parameters replace, and the `Key` of
`generate_presigned_url()` for a bucket path.
The `request_kwargs` of a core are added to each request whose operation accepts them,
under the fields of the request and its keyword parameters; `with_request_kwargs()`
returns a copy of the core with other `request_kwargs`, such as
`core.with_request_kwargs({**core.request_kwargs, "RequestPayer": "requester"})`.
`ContentMD5`, `ContentLength` and the checksum values of `request_kwargs`, such as
`ChecksumCRC32`, describe the object that they are given for: `put_object()` sends them,
`complete_multipart_upload()` sends the checksum values for a `FULL_OBJECT` upload, and
other requests, such as the parts and the tagging requests, do not. `create_bucket()`,
`put_object_acl()` and `put_bucket_acl()` take the ACL and the grants only from the
call, not from `request_kwargs`.

```python
import boto3

from pyathena.filesystem.s3_core import S3Core
from pyathena.filesystem.s3_path import S3Path

core = fs.core  # or S3Core(boto3.client("s3"))

metadata = core.head_object(S3Path.parse("s3://YOUR_S3_BUCKET/path/to/object"))
print(metadata.content_length, metadata.version_id)

for page in core.list_objects("YOUR_S3_BUCKET", prefix="path/to/", delimiter="/"):
    print([o.key for o in page.objects], [p.prefix for p in page.common_prefixes])
```

`list_object_versions()`, `list_multipart_uploads()` and `list_buckets()` return pages in
the same way. The core sends the prefix of `list_multipart_uploads()` as given, and S3
matches it as a plain string prefix, so it also lists the uploads to sibling keys that
start with it, which `fs.list_multipart_uploads()` excludes. With an explicit
`EncodingType="url"`, given to the call or in the core's `request_kwargs`, the listings
decode the keys, prefixes and next key markers that S3 encodes when the response echoes
the encoding, as botocore does for the listings of objects and versions when it sets the
encoding itself, so the pages hold the keys themselves. The next key marker of a
directory bucket's upload listing, which S3 obfuscates, is kept as given.

`get_object()` reads an object, a version of it, or a byte range and returns the bytes.
A range has an exclusive end; `None` as the end reads to the end of the object, and a
negative start without an end reads the last bytes. The response body is closed after
the read; a failure to read it raises the botocore exception and is not retried.
`put_object()` writes bytes and returns an `S3PutObject`. `copy_object()` returns an
`S3CopyObject` with the version IDs of the copy and of its source, and `delete_object()`
an `S3DeleteObject` with the deleted or created version ID and whether it is a delete
marker. The version IDs are those of the response: None where S3 returns none, as for a
bucket that has never been versioned, and `null` for a version without an ID.

```python
data = core.get_object(S3Path.parse("s3://YOUR_S3_BUCKET/path/to/object"), (0, 1024))
result = core.put_object(S3Path("YOUR_S3_BUCKET", "path/to/copy"), data)
print(result.etag, result.version_id)
```

`delete_objects()` deletes an `S3DeleteBatch`, the objects of one bucket that one
DeleteObjects request accepts. `S3DeleteBatch.from_paths()` groups paths into batches
of up to 1,000 objects per bucket. The objects that S3 could not delete are in the
`errors` of the returned `S3DeleteResult`, not raised; as in S3, deleting a key that
does not exist without an ETag is not an error. With `quiet=False`, its
`deleted_objects` holds the deleted objects with the delete marker fields of the
response, and `deleted` their paths; a quiet batch, the default, returns neither.
The `etags` of a batch, or of `from_paths()` by path, delete an object only if it still
has that ETag. S3 evaluates the ETag on the current version, and reports
`PreconditionFailed` for an object with another ETag, `NoSuchKey` for a key that does
not exist or whose current version is a delete marker, and `NotImplemented` for an
object with both a version ID and an ETag. `S3DeleteResult.raise_for_errors()` leaves
out the `NoSuchKey` errors.

```python
from pyathena.filesystem.s3_object import S3DeleteBatch

paths = [
    S3Path.parse("s3://YOUR_S3_BUCKET/path/to/a"),
    S3Path.parse("s3://YOUR_S3_BUCKET/path/to/b"),
]
for batch in S3DeleteBatch.from_paths(paths):
    result = core.delete_objects(batch)
    for error in result.errors:
        print(error)  # path (code: message)
```

`get_object_tagging()` returns the tags of an object as a dictionary, and
`put_object_tagging()` replaces all of its tags with the given ones. Both act on the
version ID of the path, if any, including `null`. `put_object_acl()` and
`put_bucket_acl()` apply a canned ACL, which must be in `S3Core.OBJECT_ACLS` or
`S3Core.BUCKET_ACLS`, respectively; another value raises `ValueError`, and an object
ACL also applies to the version ID of the path.

`replace_object_metadata()` replaces the user-defined metadata of an object, given the
`head_object()` result of the same path, by copying the object onto itself. The copy
rewrites the object, or creates a new version in a versioned bucket, so the path must
not have a version ID. The copy retains the content headers (`CacheControl`,
`ContentDisposition`, `ContentEncoding`, `ContentLanguage`, `ContentType`), `Expires`,
`WebsiteRedirectLocation`, `StorageClass`, and the `ServerSideEncryption`,
`SSEKMSKeyId` and `BucketKeyEnabled` of the object. Additional CopyObject parameters
take precedence over the retained fields, and any encryption parameter replaces all of
the retained encryption fields. An `Expires` value that botocore cannot parse as a date,
which `S3Metadata.expires_string` holds, is not retained. It returns the `S3CopyObject`
of the copy.

```python
path = S3Path.parse("s3://YOUR_S3_BUCKET/path/to/object")
core.put_object_tagging(path, {**core.get_object_tagging(path), "tag2": "value2"})

head = core.head_object(path)
core.replace_object_metadata(path, head, {**head, "attr1": "value1"})
```

`generate_presigned_url()` signs a URL locally, for `get_object` unless another client
method is given, and sends no request of its own; signing can refresh the credentials,
such as the S3 Express session of a directory bucket. The `request_kwargs` of the core, such as
`RequestPayer`, are not included in the signed parameters; pass them as parameters
of `generate_presigned_url()` to sign them.

```python
url = core.generate_presigned_url(path, expires_in=600)
upload_url = core.generate_presigned_url(path, "put_object", ContentType="text/csv")
```

`create_bucket()` and `delete_bucket()` create and delete a bucket when called. The
`allow_bucket_creation` and `allow_bucket_deletion` options apply only to the
filesystem's `mkdir`/`makedirs` and `rmdir`, not to calls through the core.
`get_bucket_versioning()` returns the versioning state of a bucket, `Enabled` or
`Suspended`, or `None` if versioning has never been enabled on it.
`S3Path.is_directory_bucket` tells whether the bucket of a path is a directory bucket
or an access point of one (a name that ends with `--x-s3` or `--xa-s3`). The listing
cache keys its entries by the name in the path, so the entries cached through an access
point and through its bucket are separate.

`create_bucket()` sends a `LocationConstraint` for the `region_name` argument, or for
the client's region by default, except in `us-east-1`. The fields of a
`CreateBucketConfiguration` passed as a parameter, or else in the `request_kwargs` of
the core, are kept, and the `LocationConstraint` is added to it only if it has none of
`LocationConstraint`, `Location` and `Bucket`; an empty or `None` configuration is
treated as not passed. To create a directory bucket, pass its `Location` and `Bucket` in
`CreateBucketConfiguration`; no `LocationConstraint` is added.

### Multipart writer

`S3MultipartWriter` provides synchronous multipart requests and part planning without fsspec.
It plans the parts of the write session (`S3WriteSession`, see [Write session](filesystem-write-session)) of `S3File` and `AioS3StreamedFile`, which sends them through `S3Core`; applications can also construct it on an `S3Core`.
The constructor validates the destination and block size without sending a request.
The caller owns the buffer and executor, collects part results in number order, and waits for running requests before completing or aborting.
Serialize initiation and finalization; part requests can run in parallel after initiation.

```python
from io import BytesIO

from pyathena.filesystem.s3_writer import S3MultipartWriter

writer = S3MultipartWriter(
    core,
    S3Path("YOUR_S3_BUCKET", "path/to/object"),
    block_size=5 * 2**20,
    request_kwargs={"ChecksumAlgorithm": "SHA256"},
)
writer.initiate()
try:
    parts = [
        writer.upload_part(number, body)
        for number, body in writer.iter_parts(BytesIO(b"your data"))
    ]
    result = writer.complete(parts)
except BaseException:
    writer.abort()
    raise
```

`iter_parts()` consumes a blocking binary stream from its current position and produces numbered part bodies without sending requests.
It merges a short tail into the preceding block and splits the result if it exceeds the maximum part size.
A stream shorter than the minimum part size must be the final part.
`iter_copy_parts(size)` produces numbered source ranges for copying an existing object before appending data.
A source smaller than the minimum part size must be the final part; `S3File` reads a small existing object into its buffer when appending.
Both planners accept `first_part_number` to include previously copied or uploaded parts in the 10,000-part limit.
`upload_part_copy()` sends a planned range with an exclusive end; `None` sends no range of its own, as with the core primitive.

The writer's `request_kwargs` are added to each request whose operation accepts them, under the fields that the request sets, such as its part number, and under its per-request parameters, which the writer filters by operation.
It retains the upload identity after completion and after an abort failure, and clears it only after a successful abort.
The caller can therefore retry a failed abort.
The writer does not invalidate the filesystem cache; call `fs.invalidate_cache()` after a direct write.

When an `S3File` wait for multipart creation is interrupted, it waits for any creation that has already started and recovers the successful response before aborting.
It drops the buffer and closes the file before waiting, so a later close cannot upload the interrupted write, and a deferred commit raises `S3WriteStateError`.
A Ctrl-C during the blocking recovery wait does not stop it; it is raised once the upload is aborted, and otherwise the original error is re-raised.
An additional interruption outside that wait can stop cleanup; once the upload identity is known, `discard()` can retry the abort.
An abort failure retains the upload identity for `discard()` to retry.
An abort answered with `NoSuchUpload` discards the write, since the upload no longer exists; after a completion that took effect although it failed, such as one whose response was lost, the object holds the written data.
A failed `commit()` also closes the file without its buffered data and aborts the multipart upload, if any; a later `commit()` raises `S3WriteStateError`.
Cancelling a `write()` of a file from `open_async()` while it waits to submit a part closes the file without committing and aborts its multipart upload after the running part requests finish; a commit that `close()` or `flush(force=True)` has already queued still completes.

(filesystem-write-session)=

### Write session

`S3WriteSession` in `pyathena.filesystem.s3_writer` sends the requests of one write of an object and keeps its state; `S3File`, `AioS3StreamedFile`, and the multipart copies of `S3FileSystem` write through it.
It commits a write with a single PutObject request, or with a multipart upload whose parts it uploads or copies on an `S3Executor`, at most `max_workers` at once.
The constructor sends no request.

```python
from pyathena.filesystem.s3_executor import S3ThreadPool
from pyathena.filesystem.s3_writer import S3WriteSession

with S3ThreadPool(max_workers=4) as executor:
    session = S3WriteSession(
        core,
        S3Path("YOUR_S3_BUCKET", "path/to/object"),
        executor,
        block_size=5 * 2**20,
        max_workers=4,
    )
    try:
        if size >= 5 * 2**20:
            session.start()
            for part_number, body in session.iter_parts(stream):
                session.wait_ready()
                session.submit_part(part_number, body)
            result = session.commit()
        else:
            result = session.commit(stream.read())
    except BaseException:
        session.abort_or_log()
        raise
```

`start()` creates the multipart upload, which needs at least one part before `commit()`; without it, `commit(body)` writes `body` with PutObject, and `None` or empty bytes send no body of their own, as with `S3Core.put_object()`, so a `Body` among the parameters of that PutObject request is sent instead: the prepared parameters of `put_object`, which replace the `request_kwargs` of the session when the session has them, also as an empty mapping, and the `request_kwargs` of the core.
After `start()`, `commit()` completes the upload once its parts have been uploaded, and rejects a non-empty `body`.
A successful commit returns its result again without another request.
`ready()` returns a future, and `wait_ready()` blocks, until another part may be submitted.
An interrupt in the thread that changes the session can leave a future of `ready()` unresolved; wait for it with a timeout and call `ready()` again, as `wait_ready()` does.
`check()` raises the first failure of a request; after it, the operations that the failure prevents raise `S3WriteStateError`, which is also available under its former name `S3MultipartStateError`.
`state` returns an `S3WriteState`, such as `ACTIVE`, `COMMITTING`, `COMMITTED`, or `ABORT_FAILED`.

`abort()` cancels the part requests that have not started, waits for the running ones, and aborts the upload; it raises a failure of the abort and keeps the upload, so that a later `abort()` retries.
`abort_or_log()` logs such a failure, with the upload ID, instead of raising it, for a caller that raises the error that ended the write.
A driver that cannot block reserves the commit with `reserve_commit()` before it queues the call to `commit()`, withdraws the reservation with `withdraw_commit()` if that call never runs, and begins an abort with `begin_abort()`.
`commit_attempts` counts the commit requests that have started to be sent, including failed ones, which may have committed the object.

The `request_kwargs` of the session are added to each request whose operation accepts them, except those that describe the payload of the object, such as `ContentMD5`, which `S3Core` sends with PutObject only, and, as the checksums of a `FULL_OBJECT` upload, with its completion (see `S3Core.call()`).
`prepared_params` gives the parameters of the requests of an operation by client method name, such as `create_multipart_upload`; they are sent as given, must not give the fields that `S3Core` sets from the path, the upload, and the part, such as `Bucket` or `UploadId`, yield to those that it sets from the upload, such as its checksum algorithm, and replace the `request_kwargs` of the session for that operation.
The session does not invalidate the filesystem cache; call `fs.invalidate_cache()` after a direct write.

### Multipart requests

`create_multipart_upload()`, `upload_part()`, `upload_part_copy()`,
`complete_multipart_upload()` and `abort_multipart_upload()` send the requests of a
multipart upload. `part_ranges()` sends no request: it splits an object into the byte
ranges of the parts that copy it, by the part limits `MULTIPART_UPLOAD_MIN_PART_SIZE` (5 MiB),
`MULTIPART_UPLOAD_MAX_PART_SIZE` (5 GiB) and `MULTIPART_UPLOAD_MAX_PARTS` (10,000) of
`S3Core`. `check_multipart_upload_size()` sends no request either: it raises
`ValueError` with the minimum block size if data of the given size takes more than
`MULTIPART_UPLOAD_MAX_PARTS` parts of the block size, the check that `put` and `pipe`
make before uploading.

`copy_object()` copies an object with one CopyObject request, which accepts objects up
to `MULTIPART_UPLOAD_MAX_PART_SIZE`. For a larger object, `plan_multipart_copy()` reads
the source and returns an `S3MultipartCopyPlan`: the version to copy, the byte ranges of
the parts, the parameters of each multipart upload request (with `CopySourceIfMatch` on
the ETag of a source without a version to pin, and the given `CopySourceIfMatch` and
`CopySourceIfUnmodifiedSince` also sent to HeadObject), and the annotations to copy, so
that the multipart upload writes the metadata, tags and annotations that CopyObject
would. It sends HeadObject, then GetObjectTagging and ListObjectAnnotations unless the
directives or the source exclude them, and writes nothing. If HeadObject reports a size
that fits in one CopyObject request, nothing else is read, and the plan's
`fits_single_request` says to copy with `copy_object()` instead. The plan's
`source_metadata` is the HeadObject result.
`copy_object_annotation()` copies one annotation onto the destination after the upload
completes, with GetObjectAnnotation and PutObjectAnnotation. As with `get_object()`, the
payload is closed after the read, and a failure to read it raises the botocore exception
and is not retried. The filesystems' `cp_file()`, `copy()` and `mv()` run these plans.

The plan reads the directives from the parameters of the copy and the `request_kwargs`
of the core together, as CopyObject would receive them, and reads the source with their
copy-source parameters (`ExpectedSourceBucketOwner`, `CopySourceSSECustomer*` and
`RequestPayer`, under the names of the reads) only. Its `request_kwargs` are those of
the core without the fields that a `COPY` directive takes from the source; send the
requests of the plan through `core.with_request_kwargs(plan.request_kwargs)`.

The multipart primitives take the `S3MultipartUpload` returned by creation,
keeping its bucket, key, upload ID and checksum configuration together.
The core retains no upload state.
`upload_part()` passes the upload's checksum algorithm to the SDK;
completion selects the matching part checksum and sends the upload's
`ChecksumType` when present, including `FULL_OBJECT`.
They replace a `ChecksumAlgorithm` or `ChecksumType` parameter, such as one that a
write inherits.
Without a creation algorithm, completion sends the ETag and part number without
checksums that the SDK may add to part uploads.
`abort_multipart_upload()` also accepts uploads returned by
`list_multipart_uploads()`.

```python
upload = core.create_multipart_upload(
    S3Path("YOUR_S3_BUCKET", "path/to/object"), ChecksumAlgorithm="SHA256"
)
try:
    part = core.upload_part(upload, 1, b"data")
    result = core.complete_multipart_upload(upload, [part])
except Exception:
    core.abort_multipart_upload(upload)
    raise
```

## Path pairing

`S3PathPairing` pairs the paths of one `copy()`, `get()` or `mv()`. Its `delete_paths()`
splits the paths of an `rm()` into those deleted as given and those expanded. The
pairing is fsspec's, except that a path with a version ID names that version, and its
destination is named after its key, and that a source string that ends in a slash is
paired as described under Trailing slashes.

`get()` passes its `assume_literal` keyword argument to the expansion of the sources,
as fsspec's `get()` does, and also to the pairing. With `assume_literal=True`, a source
string with glob characters, such as `s3://YOUR_S3_BUCKET/reports[2025]`, names that
path, and its destinations are named as those of a path without glob characters:
`get("s3://YOUR_S3_BUCKET/reports[2025]", "out/", recursive=True, assume_literal=True)`
downloads the key `reports[2025]/q1/a.csv` to `out/reports[2025]/q1/a.csv`, and
`get("s3://YOUR_S3_BUCKET/a[1].csv", "out/a.csv", assume_literal=True)` downloads the
object to `out/a.csv` when `out/a.csv` is no directory. A trailing slash and a version ID
keep their meaning. `copy()` and `mv()` pass their keyword arguments to the copies,
which do not take `assume_literal`: a source string with glob characters is a glob
pattern for them, and an `S3Path` source names such a key as written.

A source may also be an `S3Path`, as the filesystems pass the keys that their listings
return. It names its bucket and key as they are, also a key that ends in what looks
like a version ID query, such as `a/x?versionId=null`, and its destination is named
after that key. `s3_copy_pairs()` pairs the sources as `copy_pairs()` does, leaves out
the bucket that the sources of a recursive copy expand to, and, when `path2` is a string,
returns the S3 destination of an `S3Path` source as an `S3Path`, as well as that of a
string source whose destination string would name another path, such as `k` copied into
the directory `b?versionId=/`, whose destination is the key `b?versionId=/k`.
`conflict_candidates()` returns
the candidates of `S3Path` sources as `S3Path` objects, and `missing` accepts them.
`path1` and `path2` may each be a single `S3Path`, which is paired as a single path
string is, except that it is no glob pattern and its trailing slash is part of its key:
as a destination that is a directory, it names the directory of its key without the
trailing slashes, and otherwise its key as written. `delete_paths()` accepts an
`S3Path` too, and `S3Path("YOUR_S3_BUCKET", "/")` is the key `/` there, while the string
`YOUR_S3_BUCKET//` is the bucket.

A pairing is a frozen dataclass of `path1`, `path2`, `recursive`, `maxdepth` and
`assume_literal`, and holds no filesystem. The filesystems read from it what to look up
(`expands`, `skips_directories`, `looks_up_destination_for()` and `conflict_candidates()`),
expand the sources, leave out the directories when `skips_directories` is true, look up
the paths, and pass the results to `copy_pairs()` and `move_pairs()`. A `sources`,
`destination_is_dir` or `missing` that a rule needs and that is not passed raises
`ValueError`.

For moves that compare a null version with its unversioned key, the caller also
looks up bucket versioning and passes the names of the versioning-enabled buckets
as `versioning_enabled_buckets` to both `conflict_candidates()` and `move_pairs()`.
Pass a collection of bucket names, such as a set, rather than a single string.
The default empty collection treats null versions as their keys, as in unversioned
or suspended buckets. The model makes no AWS requests.

For paths that name one bucket by several names, such as its own and that of an access
point, the caller passes the bucket of each access point as `bucket_names`, a mapping of
the name of the access point to that of the bucket, to the same methods.

```python
from pyathena.filesystem.s3_path_pairing import S3PathPairing

pairing = S3PathPairing("s3://YOUR_S3_BUCKET/src/", "s3://YOUR_S3_BUCKET/dst/", recursive=True)
sources = fs.expand_path(pairing.path1, recursive=pairing.recursive)
for source, destination in pairing.copy_pairs(sources):
    print(source, "->", destination)
```

## Async filesystem

`AioS3FileSystem` provides the same functionality on top of fsspec's
`AsyncFileSystem`, running its blocking calls in a thread pool sized by `max_workers`,
and its parallel requests in the request pool of its internal `S3FileSystem`.
Its `open_async()` returns a file whose reads and writes are coroutines.
See {ref}`aio-s3-filesystem` for details.
