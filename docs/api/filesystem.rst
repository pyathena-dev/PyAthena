..
   Copyright 2025 The PyAthena authors

   Licensed under the MIT License.
   See LICENSE or https://opensource.org/licenses/MIT.

   SPDX-License-Identifier: MIT

.. _api_filesystem:

File System Integration
=======================

This section covers S3 filesystem integration and object management.

S3 FileSystem
-------------

.. autofunction:: pyathena.fs.s3_filesystem

.. autoclass:: pyathena.filesystem.s3.S3FileSystem
   :members:

.. autoclass:: pyathena.filesystem.s3.S3File
   :members:

.. autoclass:: pyathena.filesystem.s3.S3FileTarget
   :members:

.. autoclass:: pyathena.filesystem.s3.S3CompressedFile
   :members:

Async S3 FileSystem
-------------------

.. autoclass:: pyathena.filesystem.s3_async.AioS3FileSystem
   :members:

.. autoclass:: pyathena.filesystem.s3_async.AioS3File
   :members:

.. autoclass:: pyathena.filesystem.s3_async.AioS3StreamedFile
   :members:

Retries
-------

.. autoclass:: pyathena.filesystem.s3_retry.S3RetryConfig
   :members:

.. autoclass:: pyathena.filesystem.s3_retry.RetryPolicy

.. autofunction:: pyathena.filesystem.s3_retry.retry_api_call

.. autofunction:: pyathena.filesystem.s3_retry.stop_retries_on

.. autofunction:: pyathena.filesystem.s3_retry.unstoppable_retries

.. autofunction:: pyathena.filesystem.s3_retry.retries_stopped

.. autofunction:: pyathena.filesystem.s3_retry.raise_if_stopped

.. autofunction:: pyathena.filesystem.s3_retry.retry_stop_events

Read-ahead Stream
-----------------

.. autoclass:: pyathena.filesystem.reader.ReadAheadStream
   :members:

S3 Executor
-----------

.. autoclass:: pyathena.filesystem.s3_executor.S3Executor
   :members:

.. autoclass:: pyathena.filesystem.s3_executor.S3ThreadPool
   :members:

.. autoclass:: pyathena.filesystem.s3_executor.S3MapResult
   :members:

.. autodata:: pyathena.filesystem.s3_executor.S3ThreadPoolExecutor

.. autodata:: pyathena.filesystem.s3_executor.S3AioThreadPool

.. autoclass:: pyathena.filesystem.s3_executor.S3AioExecutor
   :members:

S3 Paths
--------

.. autoclass:: pyathena.filesystem.s3_path.S3Path
   :members:

.. autoclass:: pyathena.filesystem.s3_path_pairing.S3PathPairing
   :members:

S3 Core
-------

.. autoclass:: pyathena.filesystem.s3_core.S3Core
   :members:

.. autoclass:: pyathena.filesystem.s3_core.S3MultipartCopyPlan
   :members:

S3 Objects
----------

.. autoclass:: pyathena.filesystem.s3_object.S3Object
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ObjectType
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3StorageClass
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3Metadata
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ObjectVersion
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ObjectSummary
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3RestoreStatus
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3Owner
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3CommonPrefix
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3Bucket
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ListObjectsPage
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ListObjectVersionsPage
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ListBucketsPage
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3ListMultipartUploadsPage
   :members:

S3 Operation Results
--------------------

.. autoclass:: pyathena.filesystem.s3_object.S3PutObject
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3MultipartUpload
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3MultipartUploadPart
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3CompleteMultipartUpload
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3CopyObject
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3DeleteObject
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3DeleteResult
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3DeletedObject
   :members:

.. autoclass:: pyathena.filesystem.s3_object.S3DeleteError
   :members:

S3 Requests
-----------

.. autoclass:: pyathena.filesystem.s3_object.S3DeleteBatch
   :members:

Multipart Writer and Write Session
----------------------------------

.. autoclass:: pyathena.filesystem.s3_writer.S3MultipartWriter
   :members:

.. autoclass:: pyathena.filesystem.s3_writer.S3WriteSession
   :members:

.. autoclass:: pyathena.filesystem.s3_writer.S3WriteState
   :members:

.. autoclass:: pyathena.filesystem.s3_writer.S3WriteStateError

.. autodata:: pyathena.filesystem.s3_writer.S3MultipartStateError

S3 Errors
---------

.. autoclass:: pyathena.filesystem.s3_errors.S3ClientError
   :members:
