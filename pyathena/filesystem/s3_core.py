# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""The typed S3 operations under the S3 filesystem."""

from __future__ import annotations

import contextlib
import copy
import functools
import logging
import math
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar, cast
from urllib.parse import unquote_plus, urlencode

import botocore.exceptions
from botocore.client import BaseClient
from botocore.model import OperationModel

from pyathena.filesystem.s3_errors import S3ClientError

# The response models that moved to s3_object stay importable from here.
from pyathena.filesystem.s3_object import S3Bucket as S3Bucket
from pyathena.filesystem.s3_object import S3CommonPrefix as S3CommonPrefix
from pyathena.filesystem.s3_object import (
    S3CompleteMultipartUpload,
    S3CopyObject,
    S3DeleteObject,
    S3Metadata,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3PutObject,
)
from pyathena.filesystem.s3_object import S3DeleteBatch as S3DeleteBatch
from pyathena.filesystem.s3_object import S3DeleteError as S3DeleteError
from pyathena.filesystem.s3_object import S3DeleteResult as S3DeleteResult
from pyathena.filesystem.s3_object import S3ListBucketsPage as S3ListBucketsPage
from pyathena.filesystem.s3_object import S3ListMultipartUploadsPage as S3ListMultipartUploadsPage
from pyathena.filesystem.s3_object import S3ListObjectsPage as S3ListObjectsPage
from pyathena.filesystem.s3_object import S3ListObjectVersionsPage as S3ListObjectVersionsPage
from pyathena.filesystem.s3_object import S3ObjectSummary as S3ObjectSummary
from pyathena.filesystem.s3_object import S3ObjectVersion as S3ObjectVersion
from pyathena.filesystem.s3_path import S3Path
from pyathena.filesystem.s3_retry import (
    THROTTLING_ERROR_CODES,
    RetryPolicy,
    S3RetryConfig,
    _PolicyT,
    raise_if_stopped,
    retry_api_call,
    unstoppable_retries,
    with_exceptions,
)

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class S3MultipartCopyPlan:
    """The requests of a copy with a multipart upload, as CopyObject copies.

    :meth:`S3Core.plan_multipart_copy` reads the source and builds the plan;
    the caller schedules the requests, through
    ``core.with_request_kwargs(plan.request_kwargs)``: CreateMultipartUpload
    with ``create_params``, one UploadPartCopy per range with
    ``part_params``, then CompleteMultipartUpload with ``complete_params``,
    or AbortMultipartUpload with ``abort_params`` after a failure, and
    finally the copy of each annotation with
    :meth:`S3Core.copy_object_annotation`.
    If ``fits_single_request`` is true, the source is copied with
    :meth:`S3Core.copy_object` instead, and ``ranges``, the parameters and
    ``annotations`` are empty; ``request_kwargs`` are those of the core.

    Attributes:
        source: The object to copy, with the version that HeadObject
            reported unless the path has one or the version is ``null``.
        destination: The object that the copy writes.
        size: The size in bytes of the source, from HeadObject.
        ranges: The ``(start, end)`` byte ranges of the source that the parts
            copy, with an exclusive end, in part-number order.
        create_params: The parameters of CreateMultipartUpload, with the
            metadata and the tags that CopyObject would write.
        part_params: The parameters of each UploadPartCopy. For a source
            without a pinned version whose HeadObject reported an ETag, they
            include ``CopySourceIfMatch`` on that ETag unless one is given
            (see :meth:`S3Core.plan_multipart_copy`).
        complete_params: The parameters of CompleteMultipartUpload.
        abort_params: The parameters of AbortMultipartUpload.
        annotations: The names of the annotations to copy; empty if the
            directive excludes them or the source cannot have any.
        fits_single_request: Whether the source fits in a single CopyObject
            request.
        request_kwargs: The ``request_kwargs`` of the core that planned the
            copy, without the fields that the directives copy from the
            source, for the core that sends the requests of the plan, which
            adds those that each operation accepts.
        source_metadata: The HeadObject result of the source, whose ``path``
            is the source as it was given, without a version that only
            HeadObject reported. None if the plan was not built by
            :meth:`S3Core.plan_multipart_copy`. It is left out of the
            representation and of comparisons.
    """

    source: S3Path
    destination: S3Path
    size: int
    ranges: tuple[tuple[int, int], ...] = ()
    # The parameters are left out of the representation, which logs may
    # show, as they can hold customer-provided keys (SSECustomerKey,
    # CopySourceSSECustomerKey).
    create_params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    part_params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    complete_params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    abort_params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    annotations: tuple[str, ...] = ()
    fits_single_request: bool = False
    request_kwargs: Mapping[str, Any] = field(default_factory=dict, repr=False)
    # Left out of comparisons, since S3Metadata compares only the user-defined
    # metadata.
    source_metadata: S3Metadata | None = field(default=None, repr=False, compare=False)


# The parameters of a copy that authorize the access to its source, and their
# names in the requests that read the source.
_COPY_SOURCE_PARAMS = {
    "RequestPayer": "RequestPayer",
    "ExpectedSourceBucketOwner": "ExpectedBucketOwner",
    "CopySourceSSECustomerAlgorithm": "SSECustomerAlgorithm",
    "CopySourceSSECustomerKey": "SSECustomerKey",
    "CopySourceSSECustomerKeyMD5": "SSECustomerKeyMD5",
}

# The request parameters that authorize the access to an object or a bucket.
_AUTHORIZATION_PARAMS = frozenset(
    {
        "ExpectedBucketOwner",
        "RequestPayer",
        "SSECustomerAlgorithm",
        "SSECustomerKey",
        "SSECustomerKeyMD5",
    }
)


class S3Core:
    """Typed S3 operations on a boto3 S3 client.

    Each operation sends one request, or one per page for the iterators,
    except those that say otherwise, such as :meth:`plan_multipart_copy`,
    :meth:`copy_object_annotation` and :meth:`generate_presigned_url`. The
    requests are sent with the retry policy, and S3 errors are translated
    into ``OSError`` subclasses (see
    :class:`~pyathena.filesystem.s3_errors.S3ClientError`): a missing bucket
    or multipart upload, or a missing object or version that an operation
    reads, raises ``FileNotFoundError``, and a denied request
    ``PermissionError``. :meth:`copy_object` and :meth:`upload_part_copy`
    with a source version that is a delete marker raise ``OSError`` with
    ``EINVAL``.
    As in S3, deleting a missing key is not an error. Nothing is cached.

    The ``**params`` of an operation are sent with the fields that the
    operation sets from its other arguments; a field given in both raises
    ``TypeError``, except where a method says otherwise: the
    ``CreateBucketConfiguration`` of :meth:`create_bucket`, the checksum
    configuration of a multipart upload, the retained fields of
    :meth:`replace_object_metadata`, which ``params`` replace, and the
    ``Key`` of :meth:`generate_presigned_url` for a bucket path.
    ``request_kwargs`` yield to both.

    Example:
        >>> core = S3Core(boto3.client("s3"))
        >>> core.head_object(S3Path.parse("s3://bucket/key")).content_length
        >>> for page in core.list_objects("bucket", prefix="dir/", delimiter="/"):
        ...     print([o.key for o in page.objects])
    """

    # https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html
    # The minimum size of a part in a multipart upload is 5MiB.
    MULTIPART_UPLOAD_MIN_PART_SIZE: int = 5 * 2**20  # 5MiB
    # The maximum size of a part in a multipart upload is 5GiB.
    MULTIPART_UPLOAD_MAX_PART_SIZE: int = 5 * 2**30  # 5GiB
    # The maximum number of parts per multipart upload is 10,000.
    MULTIPART_UPLOAD_MAX_PARTS: int = 10_000
    # https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    # The metadata that CopyObject copies from the source with the COPY
    # metadata directive, which ignores the values given in the request.
    _COPY_METADATA_PARAMS: ClassVar[tuple[str, ...]] = (
        "CacheControl",
        "ContentDisposition",
        "ContentEncoding",
        "ContentLanguage",
        "ContentType",
        "Expires",
        "Metadata",
    )
    # https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    # The CopyObject parameters that set the encryption of the copy.
    _SSE_COPY_PARAMS: ClassVar[frozenset[str]] = frozenset(
        {
            "ServerSideEncryption",
            "SSEKMSKeyId",
            "SSEKMSEncryptionContext",
            "BucketKeyEnabled",
            "SSECustomerAlgorithm",
            "SSECustomerKey",
            "SSECustomerKeyMD5",
        }
    )
    # https://docs.aws.amazon.com/AmazonS3/latest/userguide/acl-overview.html#canned-acl
    # The canned ACLs that an object accepts.
    OBJECT_ACLS: ClassVar[frozenset[str]] = frozenset(
        {
            "private",
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
            "bucket-owner-read",
            "bucket-owner-full-control",
        }
    )
    # The canned ACLs that a bucket accepts.
    BUCKET_ACLS: ClassVar[frozenset[str]] = frozenset(
        {"private", "public-read", "public-read-write", "authenticated-read"}
    )
    # https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html
    #: The S3 error codes of transient failures (status 503, 500, and 400),
    #: which botocore's retry modes also retry. A retry policy with the
    #: default codes retries them too.
    RETRY_ERROR_CODES: ClassVar[tuple[str, ...]] = (
        "SlowDown",
        "ServiceUnavailable",
        "InternalError",
        "RequestTimeout",
    )

    def __init__(
        self,
        client: BaseClient,
        retry_config: RetryPolicy | None = None,
        request_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Create the operations on a client.

        Args:
            client: The boto3 S3 client to send the requests with.
            retry_config: The retry policy of the requests, such as an
                :class:`~pyathena.filesystem.s3_retry.S3RetryConfig` or a
                :class:`pyathena.util.RetryConfig`; defaults to
                ``S3RetryConfig()``. The requests are sent with the policy that
                :meth:`resolve_retry_config` returns for it.
            request_kwargs: Parameters sent with every operation that accepts
                them, such as ``{"RequestPayer": "requester"}``.
        """
        self._client = client
        self._retry_config: RetryPolicy = self.resolve_retry_config(
            retry_config if retry_config else S3RetryConfig()
        )
        self._request_kwargs = dict(request_kwargs) if request_kwargs else {}
        # The members of the operations by kind and client method, which the
        # copies of the core share.
        self._members: dict[tuple[str, str], frozenset[str]] = {}

    @classmethod
    def resolve_retry_config(cls, retry_config: _PolicyT) -> _PolicyT:
        """Resolve the retry policy that S3 requests are sent with.

        A policy whose ``exceptions`` are the default codes
        (``THROTTLING_ERROR_CODES``), in any order, also retries
        ``RETRY_ERROR_CODES``. A policy with other ``exceptions`` is used as
        given.

        Args:
            retry_config: The retry policy.

        Returns:
            A copy of the policy, of the same type, that also retries
            ``RETRY_ERROR_CODES`` with the same attempts and waits, or the
            policy itself.
        """
        if set(retry_config.exceptions) == set(THROTTLING_ERROR_CODES):
            return with_exceptions(retry_config, (*retry_config.exceptions, *cls.RETRY_ERROR_CODES))
        return retry_config

    @property
    def client(self) -> BaseClient:
        """The boto3 S3 client."""
        return self._client

    @property
    def retry_config(self) -> RetryPolicy:
        """The retry policy of the requests, with ``RETRY_ERROR_CODES`` if they were added."""
        return self._retry_config

    @property
    def request_kwargs(self) -> dict[str, Any]:
        """A copy of the parameters sent with every operation that accepts them."""
        return dict(self._request_kwargs)

    def with_request_kwargs(self, request_kwargs: Mapping[str, Any]) -> S3Core:
        """Return a copy of the core whose ``request_kwargs`` are the given ones.

        The copy sends its requests with the same client and retry policy,
        and with the multipart limits of this core. Its ``request_kwargs``
        replace those of this core; to add to them, pass
        ``{**core.request_kwargs, **request_kwargs}``. As with those of the
        constructor, they yield to the fields that a request sets.

        Args:
            request_kwargs: The parameters of the copy, which keeps a copy of
                the mapping.

        Returns:
            The copy of the core.
        """
        core = copy.copy(self)
        core._request_kwargs = dict(request_kwargs)
        return core

    def operation_params(self, method: str, params: Mapping[str, Any]) -> dict[str, Any]:
        """Select the parameters that an S3 operation accepts.

        Parameters inherited by several requests are filtered by the input
        shape of each operation, so that, e.g., ``ServerSideEncryption`` for
        writes is not sent with GetObject.

        Args:
            method: The name of the client method, such as ``get_object``.
            params: The parameters to select from.

        Returns:
            The parameters that the operation accepts. Empty for a method
            that is not an S3 API operation, such as
            ``generate_presigned_url``.
        """
        model = self._operation_model(method) if params else None
        if model is None:
            return {}
        members = model.input_shape.members
        return {k: v for k, v in params.items() if k in members}

    def _operation_model(self, method: str) -> OperationModel | None:
        """Return the model of the S3 operation of a client method.

        Args:
            method: The name of the client method, such as ``get_object``.

        Returns:
            The operation model, or None for a method that is not an S3 API
            operation, such as ``generate_presigned_url``.
        """
        operation = self._client.meta.method_to_api_mapping.get(method)
        if operation is None:
            return None
        return self._client.meta.service_model.operation_model(operation)

    def call(self, method: str | Callable[..., Any], **request) -> dict[str, Any]:
        """Send a request with the retry policy and translate its errors.

        ``request_kwargs`` that the operation accepts are added; a parameter
        of the request takes precedence. Those that describe a payload (see
        :meth:`_payload_members`), such as ``ContentMD5``, describe the object
        that the defaults were given for, and are not added: :meth:`put_object`
        sends them, and :meth:`complete_multipart_upload` sends their checksums
        for a ``FULL_OBJECT`` upload. The operation is identified by the name
        of the method; a ``functools.partial`` is identified by the method it
        wraps, and its bound keywords are parameters of the request. A
        callable whose ``__name__`` is not that of a client method is sent
        without them.

        The streamed payload of the operation, if given as a stream to the
        call or bound by a ``functools.partial``, is sent from the position
        where the call found it on each attempt of the policy: the ``Body``
        of PutObject and UploadPart, the ``AnnotationPayload`` of
        PutObjectAnnotation, or the ``Body`` of a callable that is not a
        client method. One whose
        position cannot be read with ``tell()`` and restored with ``seek()``
        is sent once, without the retries of the policy, since a retry would
        send only the rest of the stream.

        Args:
            method: The name of the client method, or the method itself.
            **request: The request parameters, sent as given.

        Returns:
            The response.

        Raises:
            ValueError: If botocore rejects the parameters of the request
                (``ParamValidationError``), which is not sent.
            OSError: The translation of an S3 error response (see
                :class:`~pyathena.filesystem.s3_errors.S3ClientError`).

        Note:
            The frames of a raised error below this method, those of the
            retries and of botocore, have no local variables, so that they
            keep neither the request, such as the body of a part, nor the
            retry state, which keeps the error in a reference cycle.
        """
        func = getattr(self._client, method) if isinstance(method, str) else method
        # The keywords that the partials bind; those of an outer one win.
        target = func
        bound: dict[str, Any] = {}
        while isinstance(target, functools.partial):
            bound = {**target.keywords, **bound}
            target = target.func
        name = getattr(target, "__name__", "")
        if self._request_kwargs:
            params = self.operation_params(name, self._request_kwargs)
            excluded = request.keys() | bound.keys() | self._payload_members(name)
            request.update({k: v for k, v in params.items() if k not in excluded})
        config, send = self._retry_config, func
        payload = self._streamed_payload_name(name)
        body = request[payload] if payload in request else bound.get(payload)
        if body is not None and hasattr(body, "read"):
            try:
                position = body.tell()
                body.seek(position)
            except (AttributeError, OSError, ValueError):
                config = with_exceptions(config, ())
            else:
                # Each attempt calls the client again, which sends the stream
                # from its current position, where the last attempt left it.
                send = functools.partial(self._send_rewound, func, body, position)
        try:
            response = retry_api_call(send, config=config, logger=_logger, **request)
        except BaseException as e:
            # clear_frames() skips this frame, which is still executing.
            traceback.clear_frames(e.__traceback__)
            if isinstance(e, botocore.exceptions.ClientError):
                raise S3ClientError(e).os_error from e
            if isinstance(e, botocore.exceptions.ParamValidationError):
                raise ValueError(str(e)) from e
            raise
        return cast(dict[str, Any], response)

    def _payload_members(self, method: str) -> frozenset[str]:
        """Return the input members of an S3 operation that describe its payload.

        They are the members that botocore's model serializes as the
        ``Content-MD5`` or ``Content-Length`` header, or as the checksum
        header of an algorithm of ``ChecksumAlgorithm``, such as
        ``x-amz-checksum-crc32``; not ``ChecksumAlgorithm``,
        ``ChecksumType`` or ``ChecksumMode``.

        Args:
            method: The name of the client method, such as ``upload_part``.

        Returns:
            The names of the members, such as ``ContentMD5`` and
            ``ChecksumCRC32``; empty for a callable that is not a client
            method.
        """
        algorithms = self._client.meta.service_model.shape_for("ChecksumAlgorithm").enum
        headers = {
            "content-md5",
            "content-length",
            *(f"x-amz-checksum-{a.lower()}" for a in algorithms),
        }
        return self._select_input_members("payload", method, lambda name, header: header in headers)

    def _access_control_members(self, method: str) -> frozenset[str]:
        """Return the input members of an S3 operation that set access control.

        They are the members that botocore's model serializes as the
        ``x-amz-acl`` header or an ``x-amz-grant-*`` header, and
        ``AccessControlPolicy``.

        Args:
            method: The name of the client method, such as ``put_object_acl``.

        Returns:
            The names of the members, such as ``ACL`` and ``GrantRead``.
        """
        return self._select_input_members(
            "access_control",
            method,
            lambda name, header: name == "AccessControlPolicy"
            or header.startswith(("x-amz-acl", "x-amz-grant-")),
        )

    def _select_input_members(
        self, kind: str, method: str, selects: Callable[[str, str], bool]
    ) -> frozenset[str]:
        """Select input members of an S3 operation from botocore's model.

        Each member is selected by its name and by the header that it is
        serialized as. The result is computed once for each kind and method,
        for this core and its copies.

        Args:
            kind: The name of the selection, which keys the cache.
            method: The name of the client method.
            selects: Tells whether a member is selected, from its name and
                the lowercased name of the header that it is serialized as,
                or an empty string for a member that is not a header.

        Returns:
            The names of the members; empty for a callable that is not a
            client method.
        """
        members = self._members.get((kind, method))
        if members is None:
            model = self._operation_model(method)
            members = frozenset(
                name
                for name, shape in (model.input_shape.members.items() if model else ())
                if selects(
                    name,
                    str(shape.serialization.get("name", "")).lower()
                    if shape.serialization.get("location") == "header"
                    else "",
                )
            )
            self._members[(kind, method)] = members
        return members

    def _payload_defaults(self, method: str, params: Mapping[str, Any]) -> dict[str, Any]:
        """Select the request_kwargs that describe the payload of a request.

        Args:
            method: The name of the client method of a request that writes
                the object that ``request_kwargs`` describe.
            params: The parameters of the request, which take precedence.

        Returns:
            The ``request_kwargs`` among :meth:`_payload_members` that
            ``params`` do not set.
        """
        members = self._payload_members(method)
        return {k: v for k, v in self._request_kwargs.items() if k in members and k not in params}

    def _with_copy_source_params(self, params: Mapping[str, Any]) -> S3Core:
        """Return a copy of the core with the copy-source parameters as its request_kwargs.

        For the requests that read the source of a copy, which take neither
        the destination's expected bucket owner nor its SSE-C parameters.

        Args:
            params: The CopyObject parameters of the copy.

        Returns:
            A copy of the core whose ``request_kwargs`` are the copy-source
            parameters of ``params`` and of this core's ``request_kwargs``,
            under the names of the reads (see :meth:`copy_source_params`),
            and not those of the destination.
        """
        return self.with_request_kwargs(self.copy_source_params({**self._request_kwargs, **params}))

    def _without_request_kwargs(self, names: frozenset[str] | set[str]) -> S3Core:
        """Return a copy of the core without some of its request_kwargs.

        For a request that takes those fields only from its own arguments,
        such as the access control of an ACL request.

        Args:
            names: The names of the request_kwargs to leave out.

        Returns:
            The copy, or this core if its ``request_kwargs`` have none of them.
        """
        if names.isdisjoint(self._request_kwargs):
            return self
        return self.with_request_kwargs(
            {k: v for k, v in self._request_kwargs.items() if k not in names}
        )

    def _streamed_payload_name(self, method: str) -> str:
        """Return the name of the streamed payload of a client method.

        Args:
            method: The name of the client method, such as ``put_object``.

        Returns:
            The member of the operation's input that botocore streams, such
            as ``AnnotationPayload`` for PutObjectAnnotation, or ``Body`` for
            an operation without one or a callable that is not a client
            method.
        """
        model = self._operation_model(method)
        if model is None or not model.has_streaming_input:
            return "Body"
        return cast(str, model.input_shape.serialization["payload"])

    @staticmethod
    def _send_rewound(func: Callable[..., Any], body: Any, position: int, **request) -> Any:
        """Rewind the streamed payload of a request and send the request.

        Args:
            func: The client method.
            body: The stream that the request sends as its streamed payload,
                such as its ``Body``.
            position: The position to rewind the stream to.
            **request: The request parameters.

        Returns:
            The response.
        """
        body.seek(position)
        return func(**request)

    def head_object(self, path: S3Path, **params) -> S3Metadata:
        """Look up an object, or a version of it, with HeadObject.

        Args:
            path: The path of the object, with the version ID to look up, if
                any.
            **params: Additional request parameters, sent as given.

        Returns:
            The metadata of the object.

        Raises:
            ValueError: If the path has no key.
            FileNotFoundError: If the object or version does not exist.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        response = self.call(self._client.head_object, **request, **params)
        return S3Metadata(response, path=path)

    def head_bucket(self, bucket: str, **params) -> S3Bucket:
        """Look up a bucket with HeadBucket.

        Args:
            bucket: The name of the bucket.
            **params: Additional request parameters, sent as given.

        Returns:
            The bucket, with the fields that HeadBucket returned, such as its
            region.

        Raises:
            FileNotFoundError: If the bucket does not exist.
        """
        response = self.call(self._client.head_bucket, Bucket=bucket, **params)
        return S3Bucket.from_head_response(bucket, response)

    def get_object(
        self, path: S3Path, range_: tuple[int, int | None] | None = None, **params
    ) -> bytes:
        """Read an object, a version of it, or a byte range of it with GetObject.

        The body of the response is read whole and then closed, also when
        the read fails. A failure to read the body is neither translated nor
        retried: the botocore exception, such as ``ReadTimeoutError`` or
        ``IncompleteReadError``, propagates.

        Args:
            path: The path of the object, with the version ID to read, if
                any.
            range_: The ``(start, end)`` byte range to read, with an exclusive
                end, or None as the end to read to the end of the object. A
                negative start without an end reads the last ``-start``
                bytes, or the whole object if it is shorter. None sends no
                range of its own, so the whole object is read unless
                ``params`` or ``request_kwargs`` have ``Range``.
            **params: Additional request parameters, sent as given.

        Returns:
            The bytes read.

        Raises:
            ValueError: If the path has no key, or the range is empty or has
                both a negative start and an end, which S3 would ignore and
                return the whole object for.
            FileNotFoundError: If the object or version does not exist.
            OSError: If the range starts at or past the end of the object.
                Its ``__cause__`` is the ``ClientError`` with the
                ``InvalidRange`` code.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        if range_ is not None:
            start, end = range_
            if end is None:
                request.update({"Range": f"bytes={start}" if start < 0 else f"bytes={start}-"})
            elif start < 0 or start >= end:
                raise ValueError(f"Invalid range: {range_}.")
            else:
                request.update({"Range": f"bytes={start}-{end - 1}"})
        request = dict(**request, **params)
        _logger.debug(f"Get object: {path.uri} range={request.get('Range')}")
        response = self.call(self._client.get_object, **request)
        # Read through the StreamingBody, which verifies the length and the
        # checksum of the data; entering it would return the raw stream.
        with contextlib.closing(response["Body"]) as body:
            return cast(bytes, body.read())

    def put_object(self, path: S3Path, body: bytes | None = None, **params) -> S3PutObject:
        """Write an object with PutObject.

        Args:
            path: The path of the object to write, without a version ID.
            body: The data to write. None or empty bytes send no body of
                their own, so an empty object is written unless ``params`` or
                ``request_kwargs`` have ``Body``.
            **params: Additional request parameters, sent as given.

        Returns:
            The result of the write.

        Raises:
            ValueError: If the path has no key, or has a version ID, which a
                write cannot replace.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        if path.version_id:
            raise ValueError(f"Cannot write to a version: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if body:
            request.update({"Body": body})
        _logger.debug(f"Put object: {path.uri}")
        response = self.call(
            self._client.put_object,
            **request,
            # The values of request_kwargs that describe a payload, such as
            # ContentMD5, describe the object that PutObject writes.
            **self._payload_defaults("put_object", params),
            **params,
        )
        return S3PutObject(response)

    def create_bucket(
        self,
        bucket: str,
        acl: str | None = None,
        region_name: str | None = None,
        **params,
    ) -> None:
        """Create a bucket with CreateBucket.

        A call creates the bucket; the ``allow_bucket_creation`` option of
        the filesystem applies only to the filesystem's methods.

        Args:
            bucket: The name of the bucket.
            acl: The canned ACL of the bucket, one of ``BUCKET_ACLS``. None
                or an empty string sends no ACL. The bucket takes its access
                control only from the call: the ``ACL`` and the grants of
                ``request_kwargs`` are not sent.
            region_name: The region to create the bucket in. None or an
                empty string uses the region of the client. A location
                constraint is sent for every region except ``us-east-1``,
                which does not accept one.
            **params: Additional request parameters, sent as given, except
                ``CreateBucketConfiguration``, or that of ``request_kwargs``
                when ``params`` have none. Its fields are kept, and the
                ``LocationConstraint`` of ``region_name`` is added unless
                the region is ``us-east-1`` or the configuration has a
                ``LocationConstraint``, ``Location`` or ``Bucket``. A
                directory bucket is created with ``Location`` and
                ``Bucket``, so no ``LocationConstraint`` is added to its
                configuration. An empty or None configuration is treated as
                not given. The given configuration is not modified.

        Raises:
            ValueError: If the ACL is not a canned ACL of buckets.
        """
        if acl and acl not in self.BUCKET_ACLS:
            raise ValueError(f"ACL not in {self.BUCKET_ACLS}.")
        request: dict[str, Any] = {"Bucket": bucket}
        if acl:
            request.update({"ACL": acl})
        configuration = dict(
            params.pop("CreateBucketConfiguration", None)
            or self._request_kwargs.get("CreateBucketConfiguration")
            or {}
        )
        region_name = region_name or self._client.meta.region_name
        if (
            region_name
            and region_name != "us-east-1"
            # LocationConstraint is not supported for directory buckets,
            # which are configured with Location and Bucket instead.
            and not configuration.keys() & {"LocationConstraint", "Location", "Bucket"}
        ):
            configuration.update({"LocationConstraint": region_name})
        if configuration:
            request.update({"CreateBucketConfiguration": configuration})
        _logger.debug(f"Create bucket: s3://{bucket}")
        # The configuration composed above replaces that of request_kwargs.
        self._without_request_kwargs(
            self._access_control_members("create_bucket") | {"CreateBucketConfiguration"}
        ).call(self._client.create_bucket, **request, **params)

    def delete_bucket(self, bucket: str, **params) -> None:
        """Delete a bucket, which must be empty, with DeleteBucket.

        A call deletes the bucket; the ``allow_bucket_deletion`` option of
        the filesystem applies only to the filesystem's methods.

        Args:
            bucket: The name of the bucket.
            **params: Additional request parameters, sent as given.

        Raises:
            FileNotFoundError: If the bucket does not exist.
        """
        _logger.debug(f"Delete bucket: s3://{bucket}")
        self.call(self._client.delete_bucket, Bucket=bucket, **params)

    def get_bucket_versioning(self, bucket: str, **params) -> str | None:
        """Get the versioning state of a bucket with GetBucketVersioning.

        Args:
            bucket: The name of the bucket.
            **params: Additional request parameters, sent as given.

        Returns:
            ``Enabled`` or ``Suspended``, or None if versioning has never
            been enabled on the bucket.

        Raises:
            FileNotFoundError: If the bucket does not exist.
        """
        response = self.call(self._client.get_bucket_versioning, Bucket=bucket, **params)
        return cast(str | None, response.get("Status"))

    def delete_object(self, path: S3Path, **params) -> S3DeleteObject:
        """Delete an object, or a version of it, with DeleteObject.

        Args:
            path: The path of the object, with the version ID to delete, if
                any.
            **params: Additional request parameters, sent as given.

        Returns:
            The result, with the version ID that the request deleted or
            created, if the bucket is versioned.

        Raises:
            ValueError: If the path has no key.
            FileNotFoundError: If the bucket does not exist.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        response = self.call(self._client.delete_object, **request, **params)
        return S3DeleteObject(response)

    def delete_objects(self, batch: S3DeleteBatch, **params) -> S3DeleteResult:
        """Delete the objects of a batch with one DeleteObjects request.

        Args:
            batch: The objects to delete, with their ETag conditions, if any.
            **params: Additional request parameters, sent as given.

        Returns:
            The result, with the objects that S3 could not delete in its
            ``errors``, such as an object whose ETag condition failed.

        Raises:
            FileNotFoundError: If the bucket does not exist.
        """
        etags = batch.etags or (None,) * len(batch.objects)
        objects = []
        for path, etag in zip(batch.objects, etags, strict=True):
            object_ = {"Key": path.key}
            if path.version_id:
                object_.update({"VersionId": path.version_id})
            if etag is not None:
                object_.update({"ETag": etag})
            objects.append(object_)
        response = self.call(
            self._client.delete_objects,
            Bucket=batch.bucket,
            Delete={"Objects": objects, "Quiet": batch.quiet},
            **params,
        )
        return S3DeleteResult.from_response(batch.bucket, response)

    def create_multipart_upload(self, path: S3Path, **params) -> S3MultipartUpload:
        """Start a multipart upload to an object with CreateMultipartUpload.

        Args:
            path: The path of the object to write, without a version ID.
            **params: Additional request parameters, sent as given.

        Returns:
            The upload retaining the path's bucket and key, including an
            access point alias or ARN, and the response's upload ID and
            checksum configuration.

        Raises:
            ValueError: If the path has no key, or has a version ID, which a
                write cannot replace.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        if path.version_id:
            raise ValueError(f"Cannot write to a version: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        _logger.debug(f"Create multipart upload to {path.uri}.")
        response = self.call(self._client.create_multipart_upload, **request, **params)
        # S3 returns the bucket name even when creation uses an access point.
        # Keep the request identity for every subsequent upload operation.
        return S3MultipartUpload({**response, "Bucket": path.bucket, "Key": path.key})

    def upload_part(
        self, upload: S3MultipartUpload, part_number: int, body: bytes, **params
    ) -> S3MultipartUploadPart:
        """Upload a part of a multipart upload with UploadPart.

        Args:
            upload: The multipart upload returned by creation. Its checksum
                algorithm is passed to the SDK to calculate the part checksum,
                instead of a ``ChecksumAlgorithm`` of ``params``.
            part_number: The number of the part, from 1.
            body: The data of the part.
            **params: Additional request parameters, sent as given.

        Returns:
            The uploaded part.

        Raises:
            ValueError: If the upload has no upload ID.
        """
        request: dict[str, Any] = {
            **upload.request_identity(),
            "PartNumber": part_number,
            "Body": body,
        }
        if upload.checksum_algorithm is not None:
            # S3 requires the algorithm of the upload, which replaces an
            # inherited one.
            params = {**params, "ChecksumAlgorithm": upload.checksum_algorithm}
        _logger.debug(f"Upload part of {upload.upload_id} as part {part_number}.")
        response = self.call(self._client.upload_part, **request, **params)
        return S3MultipartUploadPart(part_number, response)

    def upload_part_copy(
        self,
        upload: S3MultipartUpload,
        part_number: int,
        source: S3Path,
        range_: tuple[int, int] | None = None,
        **params,
    ) -> S3MultipartUploadPart:
        """Copy a part of a multipart upload from an object with UploadPartCopy.

        Args:
            upload: The multipart upload returned by creation.
            part_number: The number of the part, from 1.
            source: The path of the object to copy, with the version ID to
                copy, if any.
            range_: The ``(start, end)`` byte range of the source to copy,
                with an exclusive end. None sends no range of its own, so the
                whole source is copied unless ``params`` or ``request_kwargs``
                have ``CopySourceRange``.
            **params: Additional request parameters, sent as given.

        Returns:
            The copied part.

        Raises:
            ValueError: If the upload has no upload ID, or the
                source has no key.
            FileNotFoundError: If the upload, or the source object or version,
                does not exist.
            OSError: With ``EINVAL`` for an invalid request, such as a source
                version that is a delete marker.
        """
        request = upload.request_identity()
        if not source.key:
            raise ValueError(f"The source has no key: {source.uri}.")
        copy_source: dict[str, Any] = {"Bucket": source.bucket, "Key": source.key}
        if source.version_id:
            copy_source.update({"VersionId": source.version_id})
        request.update(
            {
                "CopySource": copy_source,
                "PartNumber": part_number,
            }
        )
        if range_:
            request.update({"CopySourceRange": f"bytes={range_[0]}-{range_[1] - 1}"})
        _logger.debug(
            f"Copy part from {source.uri} to upload {upload.upload_id} as part {part_number}."
        )
        response = self.call(self._client.upload_part_copy, **request, **params)
        return S3MultipartUploadPart(part_number, response)

    def complete_multipart_upload(
        self,
        upload: S3MultipartUpload,
        parts: Sequence[S3MultipartUploadPart],
        **params,
    ) -> S3CompleteMultipartUpload:
        """Complete a multipart upload with CompleteMultipartUpload.

        Args:
            upload: The multipart upload returned by creation. Its checksum
                algorithm selects the matching part checksum, and its checksum
                type is sent when present, instead of a ``ChecksumType`` of
                ``params``. Without an algorithm, only the ETag and part
                number are sent, even if the SDK added a part checksum. For a
                ``FULL_OBJECT`` upload, the checksums of ``request_kwargs``,
                which describe the whole object, are sent too; for another
                upload they are not.
            parts: The uploaded parts, in part-number order.
            **params: Additional request parameters, sent as given.

        Returns:
            The completed upload.

        Raises:
            ValueError: If the upload has no upload ID.
        """
        request = upload.request_identity()
        if upload.checksum_type is not None:
            # S3 requires the type of the upload, which replaces an inherited
            # one.
            params = {**params, "ChecksumType": upload.checksum_type}
        if upload.checksum_type == "FULL_OBJECT":
            # A checksum of request_kwargs describes the whole object, which
            # S3 verifies on the completion of a full-object upload.
            params = {**self._payload_defaults("complete_multipart_upload", params), **params}
        request["MultipartUpload"] = {
            "Parts": [part.to_api_repr(upload.checksum_algorithm) for part in parts]
        }
        _logger.debug(f"Complete multipart upload {upload.upload_id}.")
        response = self.call(self._client.complete_multipart_upload, **request, **params)
        return S3CompleteMultipartUpload(response)

    def abort_multipart_upload(self, upload: S3MultipartUpload, **params) -> None:
        """Abort a multipart upload with AbortMultipartUpload.

        An abort cleans up, so the stop scopes of the caller do not stop its
        retries (see :func:`~pyathena.filesystem.s3_retry.unstoppable_retries`).

        Args:
            upload: The multipart upload returned by creation or listing.
            **params: Additional request parameters, sent as given.

        Raises:
            ValueError: If the upload has no upload ID.
            FileNotFoundError: If the upload does not exist, for example
                because it was completed or aborted.
        """
        request = upload.request_identity()
        with unstoppable_retries():
            self.call(self._client.abort_multipart_upload, **request, **params)

    def check_block_size(self, block_size: int) -> None:
        """Check that a block size is a valid size of the parts of a multipart upload.

        Args:
            block_size: The size in bytes.

        Raises:
            ValueError: If the size is not between
                ``MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``MULTIPART_UPLOAD_MAX_PART_SIZE``, inclusive.
        """
        if (
            not self.MULTIPART_UPLOAD_MIN_PART_SIZE
            <= block_size
            <= self.MULTIPART_UPLOAD_MAX_PART_SIZE
        ):
            raise ValueError(
                "Block size must be between "
                f"5 MiB ({self.MULTIPART_UPLOAD_MIN_PART_SIZE} bytes) and "
                f"5 GiB ({self.MULTIPART_UPLOAD_MAX_PART_SIZE} bytes), "
                f"inclusive: {block_size}."
            )

    def part_ranges(self, size: int, block_size: int) -> list[tuple[int, int]]:
        """Split an object into the source ranges of the parts that copy it.

        The object is split into ranges of ``block_size`` bytes, or of a
        larger size that splits it into at most
        ``MULTIPART_UPLOAD_MAX_PARTS`` ranges. A last range shorter than
        ``MULTIPART_UPLOAD_MIN_PART_SIZE`` is merged into the previous one,
        which is split in half if the result exceeds
        ``MULTIPART_UPLOAD_MAX_PART_SIZE``. Every range is then within the
        S3 part size limits, including the last one unless the whole object
        is smaller than the minimum part size, so that more parts can follow
        the copied ones, as in an append.

        Args:
            size: The size of the source object in bytes.
            block_size: The size in bytes to split the object by, between
                ``MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``MULTIPART_UPLOAD_MAX_PART_SIZE``. It is raised to
                ``size`` divided by ``MULTIPART_UPLOAD_MAX_PARTS``, rounded
                up, if smaller. The range that a short last range is merged
                into can be longer, up to ``MULTIPART_UPLOAD_MAX_PART_SIZE``.

        Returns:
            The ``(start, end)`` byte ranges, with an exclusive end, that
            cover the whole object in order; empty for an empty object.
        """
        if size == 0:
            return []
        block_size = max(block_size, math.ceil(size / self.MULTIPART_UPLOAD_MAX_PARTS))
        starts = list(range(0, size, block_size))
        if len(starts) > 1 and size - starts[-1] < self.MULTIPART_UPLOAD_MIN_PART_SIZE:
            starts.pop()
            if size - starts[-1] > self.MULTIPART_UPLOAD_MAX_PART_SIZE:
                starts.append(starts[-1] + (size - starts[-1]) // 2)
        return list(zip(starts, [*starts[1:], size], strict=True))

    def check_multipart_upload_size(self, size: int, block_size: int) -> None:
        """Check that data fits in a multipart upload before it is uploaded.

        Sends no request.

        Args:
            size: The size of the data in bytes.
            block_size: The size in bytes of the parts that upload the data.

        Raises:
            ValueError: If the data takes more than
                ``MULTIPART_UPLOAD_MAX_PARTS`` blocks. The message gives the
                minimum block size, which is at least
                ``MULTIPART_UPLOAD_MIN_PART_SIZE``.
        """
        if size > block_size * self.MULTIPART_UPLOAD_MAX_PARTS:
            min_block_size = max(
                math.ceil(size / self.MULTIPART_UPLOAD_MAX_PARTS),
                self.MULTIPART_UPLOAD_MIN_PART_SIZE,
            )
            raise ValueError(
                f"Cannot upload {size} bytes in {self.MULTIPART_UPLOAD_MAX_PARTS} parts "
                f"with a block size of {block_size} bytes. "
                f"Use a block size of at least {min_block_size} bytes."
            )

    def copy_object(self, source: S3Path, destination: S3Path, **params) -> S3CopyObject:
        """Copy an object, or a version of it, with CopyObject.

        Args:
            source: The path of the object to copy, with the version ID to
                copy, if any.
            destination: The path of the object to write, without a version
                ID.
            **params: Additional request parameters, sent as given.

        Returns:
            The result of the copy.

        Raises:
            ValueError: If the source or the destination has no key, or the
                destination has a version ID, which a write cannot replace.
            FileNotFoundError: If a bucket, or the source object or version,
                does not exist.
            OSError: With ``EINVAL`` for an invalid request, such as a source
                version that is a delete marker.
        """
        if not source.key:
            raise ValueError(f"The source has no key: {source.uri}.")
        if not destination.key:
            raise ValueError(f"The path has no key: {destination.uri}.")
        if destination.version_id:
            raise ValueError(f"Cannot write to a version: {destination.uri}.")
        copy_source: dict[str, Any] = {"Bucket": source.bucket, "Key": source.key}
        if source.version_id:
            copy_source.update({"VersionId": source.version_id})
        request: dict[str, Any] = {
            "CopySource": copy_source,
            "Bucket": destination.bucket,
            "Key": destination.key,
        }
        _logger.debug(f"Copy object from {source.uri} to {destination.uri}.")
        response = self.call(self._client.copy_object, **request, **params)
        return S3CopyObject(response)

    def plan_multipart_copy(
        self,
        source: S3Path,
        destination: S3Path,
        block_size: int | None = None,
        **params,
    ) -> S3MultipartCopyPlan:
        """Plan a copy with a multipart upload that copies as CopyObject does.

        The source is read with HeadObject. Without a version in the path, a
        version ID other than ``null`` that it reports is the version to
        copy, so that the parts, the tags and the annotations come from the
        same object even if the source is replaced during the copy. Otherwise,
        including for a ``null`` version, which a write can replace, each part
        is copied with ``CopySourceIfMatch`` on the ETag that HeadObject
        reported, so that a part copy that finds the source replaced fails
        the copy. A ``CopySourceIfMatch`` of ``params`` or ``request_kwargs``
        is sent instead. HeadObject receives a given ``CopySourceIfMatch`` as
        ``IfMatch`` and a given ``CopySourceIfUnmodifiedSince`` as
        ``IfUnmodifiedSince``, so that the plan reads an object that these two
        conditions accept, and fails with 412 for one that they reject; other
        conditions on the source, such as ``CopySourceIfNoneMatch``, are
        checked only by the requests that copy it. With a
        ``CopySourceIfUnmodifiedSince``, the parts are still bound to the ETag
        of the object that HeadObject read. The tags are read and the annotations listed now;
        :meth:`copy_object_annotation` reads each annotation after the upload
        completes. If the reported size fits in a single
        CopyObject request, nothing else is read and the plan says so.

        No multipart request accepts the directives of CopyObject, so the
        plan applies them as CopyObject does. With the COPY metadata
        directive (the default), the content headers and the user-defined
        metadata of the source are used, and the values of ``params`` are
        ignored. With the COPY tagging directive (the default), the tags are
        read with GetObjectTagging, and the ``Tagging`` of ``params`` is
        ignored. REPLACE uses the values of ``params`` instead. With the COPY
        annotation directive (the default), the annotations are listed with
        ListObjectAnnotations, unless the source is encrypted with SSE-C. A
        source in a directory bucket or an access point of one has neither
        tags nor annotations, and neither request is sent. The requests that read the
        source receive ``RequestPayer``, and the source's expected bucket
        owner and SSE-C parameters (``ExpectedSourceBucketOwner`` and
        ``CopySourceSSECustomer*``) under their names in those requests.

        Args:
            source: The path of the object to copy, with the version ID to
                copy, if any.
            destination: The path of the object to write, without a version
                ID.
            block_size: The size in bytes of the copied ranges, between
                ``MULTIPART_UPLOAD_MIN_PART_SIZE`` and
                ``MULTIPART_UPLOAD_MAX_PART_SIZE`` (the default); see
                :meth:`part_ranges`.
            **params: The CopyObject parameters of the copy. Each request
                receives those that it accepts; CreateMultipartUpload also
                receives those that neither it nor CopyObject accepts, which
                botocore rejects as it would for CopyObject. One that
                CreateMultipartUpload accepts and CopyObject does not, such
                as ``ChecksumType``, reaches CreateMultipartUpload, while
                :meth:`copy_object` of a smaller source rejects it.

        Returns:
            The plan.

        Raises:
            ValueError: If the source or the destination has no key, the
                destination has a version ID, ``block_size`` is out of the
                part size limits, a directive has a value that CopyObject
                does not accept, or HeadObject reports no size.
        """
        if not source.key:
            raise ValueError(f"The source has no key: {source.uri}.")
        if not destination.key:
            raise ValueError(f"The path has no key: {destination.uri}.")
        if destination.version_id:
            raise ValueError(f"Cannot write to a version: {destination.uri}.")
        block_size = block_size if block_size else self.MULTIPART_UPLOAD_MAX_PART_SIZE
        self.check_block_size(block_size)
        # The parameters of the copy, and the request_kwargs added to them,
        # as CopyObject would receive them.
        given = {**self._request_kwargs, **params}
        metadata_directive = given.get("MetadataDirective", "COPY")
        tagging_directive = given.get("TaggingDirective", "COPY")
        annotation_directive = given.get("AnnotationDirective", "COPY")
        if metadata_directive not in ("COPY", "REPLACE"):
            raise ValueError(f"Invalid MetadataDirective: {metadata_directive}.")
        if tagging_directive not in ("COPY", "REPLACE"):
            raise ValueError(f"Invalid TaggingDirective: {tagging_directive}.")
        if annotation_directive not in ("COPY", "EXCLUDE"):
            raise ValueError(f"Invalid AnnotationDirective: {annotation_directive}.")

        source_core = self._with_copy_source_params(params)
        _logger.debug(f"Head object to copy: {source.uri}")
        # The size and the metadata come from an object that the conditions
        # of the parts accept.
        head = source_core.head_object(
            source,
            **{
                name: given[f"CopySource{name}"]
                for name in ("IfMatch", "IfUnmodifiedSince")
                if f"CopySource{name}" in given
            },
        )
        if head.content_length is None:
            raise ValueError(f"HeadObject reported no size for {source.uri}.")
        if not source.version_id and head.version_id and head.version_id != "null":
            source = source.with_version_id(head.version_id)
        if head.content_length <= self.MULTIPART_UPLOAD_MAX_PART_SIZE:
            # Copied with CopyObject instead, which applies the directives.
            return S3MultipartCopyPlan(
                source=source,
                destination=destination,
                size=head.content_length,
                fits_single_request=True,
                request_kwargs=dict(self._request_kwargs),
                source_metadata=head,
            )

        request = dict(params)
        # The defaults of the requests, without the fields that a COPY
        # directive takes from the source.
        defaults = dict(self._request_kwargs)
        if metadata_directive == "COPY":
            for name in self._COPY_METADATA_PARAMS:
                request.pop(name, None)
                defaults.pop(name, None)
            copied = {
                "CacheControl": head.cache_control,
                "ContentDisposition": head.content_disposition,
                "ContentEncoding": head.content_encoding,
                "ContentLanguage": head.content_language,
                "ContentType": head.content_type,
                "Expires": head.expires,
                "Metadata": head.user_metadata,
            }
            request.update({k: v for k, v in copied.items() if v is not None})
        if tagging_directive == "COPY":
            request.pop("Tagging", None)
            defaults.pop("Tagging", None)
            # Directory buckets do not support GetObjectTagging, and their
            # objects have no tags.
            if not source.is_directory_bucket:
                # A stop during an earlier lookup sends no further one.
                raise_if_stopped(f"read the tags of {source.uri}")
                tags = source_core.get_object_tagging(source)
                if tags:
                    request.update({"Tagging": urlencode(tags)})
        copy_params = self.operation_params("copy_object", request)
        create_params = {
            **self.operation_params("create_multipart_upload", request),
            # A parameter that neither request accepts is sent as is, so
            # that botocore rejects it as it does for CopyObject.
            **{k: v for k, v in request.items() if k not in copy_params},
        }
        ranges = tuple(self.part_ranges(head.content_length, block_size))
        # The annotations are listed before the caller writes anything, so
        # that a missing permission fails first.
        annotations: tuple[str, ...] = ()
        if (
            annotation_directive == "COPY"
            and "CopySourceSSECustomerAlgorithm" not in given
            and not source.is_directory_bucket
        ):
            # A stop during an earlier lookup sends no further one.
            raise_if_stopped(f"list the annotations of {source.uri}")
            annotations = tuple(source_core.list_object_annotations(source))
        part_params = self.operation_params("upload_part_copy", params)
        if source.version_id in (None, "null") and head.etag and "CopySourceIfMatch" not in given:
            # HeadObject has checked a CopySourceIfUnmodifiedSince of the
            # caller on this object, so the parts are bound to it as well.
            part_params["CopySourceIfMatch"] = head.etag
        return S3MultipartCopyPlan(
            source=source,
            destination=destination,
            size=head.content_length,
            ranges=ranges,
            create_params=create_params,
            part_params=part_params,
            complete_params=self.operation_params("complete_multipart_upload", params),
            abort_params=self.operation_params("abort_multipart_upload", params),
            annotations=annotations,
            request_kwargs=defaults,
            source_metadata=head,
        )

    def list_object_annotations(self, path: S3Path, **params) -> list[str]:
        """List the names of the annotations of an object with ListObjectAnnotations.

        Sends one request per page.

        Args:
            path: The path of the object, with the version ID to list, if
                any.
            **params: Additional request parameters, sent as given.

        Returns:
            The annotation names, across all pages.

        Raises:
            TypeError: If ``params`` has ``ContinuationToken``: the method
                returns the names of all pages, from the first one.
            ValueError: If the path has no key.
            concurrent.futures.CancelledError: If an enclosing stop scope has
                been stopped before a further page is requested (see
                :func:`~pyathena.filesystem.s3_retry.raise_if_stopped`).
        """
        if "ContinuationToken" in params:
            raise TypeError("The annotations are listed from the first page.")
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        request = dict(**request, **params)
        names: list[str] = []
        while True:
            _logger.debug(f"List object annotations: {path.uri}")
            response = self.call(self._client.list_object_annotations, **request)
            names.extend(a["AnnotationName"] for a in response.get("Annotations", []))
            token = response.get("NextContinuationToken")
            if not token:
                return names
            request.update({"ContinuationToken": token})
            # A stop during a page sends no further one.
            raise_if_stopped(f"list the annotations of {path.uri}")

    def copy_object_annotation(
        self,
        name: str,
        source: S3Path,
        destination: S3Path,
        version_id: str | None,
        etag: str | None,
        **params,
    ) -> None:
        """Copy an annotation of an object onto the object that a copy wrote.

        Reads the annotation with GetObjectAnnotation and writes it with
        PutObjectAnnotation. The annotation is written to the version that
        the copy created, if the bucket is versioned, and only if the
        destination still has the ETag of the copy, so that it is not
        attached to an object written over the copy.

        The payload of the annotation is read whole and then closed, also
        when the read fails. As for :meth:`get_object`, a failure to read it
        is neither translated nor retried: the botocore exception propagates.

        Args:
            name: The annotation name.
            source: The path of the copied object, with the version ID that
                was copied, if any.
            destination: The path of the object that the copy wrote, without
                a version ID.
            version_id: The version ID that the copy created, if any.
            etag: The ETag of the object that the copy wrote, if any.
            **params: The CopyObject parameters of the copy.
                GetObjectAnnotation receives those of the source, mapped as
                for :meth:`plan_multipart_copy`, and PutObjectAnnotation
                those that it accepts.

        Raises:
            ValueError: If the source or the destination has no key.
        """
        if not source.key:
            raise ValueError(f"The source has no key: {source.uri}.")
        if not destination.key:
            raise ValueError(f"The path has no key: {destination.uri}.")
        get_request: dict[str, Any] = {
            "Bucket": source.bucket,
            "Key": source.key,
            "AnnotationName": name,
        }
        if source.version_id:
            get_request.update({"VersionId": source.version_id})
        _logger.debug(f"Copy object annotation {name} from {source.uri} to {destination.uri}.")
        source_core = self._with_copy_source_params(params)
        response = source_core.call(source_core.client.get_object_annotation, **get_request)
        put_request: dict[str, Any] = {
            "Bucket": destination.bucket,
            "Key": destination.key,
            "AnnotationName": name,
        }
        with contextlib.closing(response["AnnotationPayload"]) as payload:
            put_request.update({"AnnotationPayload": payload.read()})
        if version_id:
            put_request.update({"VersionId": version_id})
        if etag:
            put_request.update({"ObjectIfMatch": etag})
        self.call(
            self._client.put_object_annotation,
            **put_request,
            **self.operation_params("put_object_annotation", params),
        )

    def get_object_tagging(self, path: S3Path, **params) -> dict[str, str]:
        """Get the tags of an object, or of a version of it, with GetObjectTagging.

        Args:
            path: The path of the object, with the version ID to read, if
                any, including ``null``.
            **params: Additional request parameters, sent as given.

        Returns:
            The tags, mapping each key to its value, in the order of the
            response.

        Raises:
            ValueError: If the path has no key.
            FileNotFoundError: If the object or version does not exist.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        _logger.debug(f"Get object tagging: {path.uri}")
        response = self.call(self._client.get_object_tagging, **request, **params)
        return {t["Key"]: t["Value"] for t in response["TagSet"]}

    def put_object_tagging(self, path: S3Path, tags: Mapping[str, str], **params) -> None:
        """Replace the tags of an object, or of a version of it, with PutObjectTagging.

        Args:
            path: The path of the object, with the version ID to tag, if any,
                including ``null``.
            tags: The tags, mapping each key to its value. They replace all
                the existing tags.
            **params: Additional request parameters, sent as given.

        Raises:
            ValueError: If the path has no key.
            FileNotFoundError: If the object or version does not exist.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        request: dict[str, Any] = {
            "Bucket": path.bucket,
            "Key": path.key,
            "Tagging": {"TagSet": [{"Key": k, "Value": v} for k, v in tags.items()]},
        }
        if path.version_id:
            request.update({"VersionId": path.version_id})
        _logger.debug(f"Put object tagging: {path.uri}")
        self.call(self._client.put_object_tagging, **request, **params)

    def put_object_acl(self, path: S3Path, acl: str, **params) -> None:
        """Apply a canned ACL to an object, or to a version of it, with PutObjectAcl.

        Args:
            path: The path of the object, with the version ID to apply the
                ACL to, if any, including ``null``.
            acl: The canned ACL, one of ``OBJECT_ACLS``. The grants and the
                ACL of ``request_kwargs`` are not sent with it.
            **params: Additional request parameters, sent as given.

        Raises:
            ValueError: If the path has no key, or the ACL is not in
                ``OBJECT_ACLS``.
            FileNotFoundError: If the object or version does not exist.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        if acl not in self.OBJECT_ACLS:
            raise ValueError(f"ACL not in {self.OBJECT_ACLS}.")
        request: dict[str, Any] = {"Bucket": path.bucket, "Key": path.key, "ACL": acl}
        if path.version_id:
            request.update({"VersionId": path.version_id})
        _logger.debug(f"Put object acl: {path.uri}")
        self._without_request_kwargs(self._access_control_members("put_object_acl")).call(
            self._client.put_object_acl, **request, **params
        )

    def put_bucket_acl(self, bucket: str, acl: str, **params) -> None:
        """Apply a canned ACL to a bucket with PutBucketAcl.

        Args:
            bucket: The name of the bucket.
            acl: The canned ACL, one of ``BUCKET_ACLS``. The grants and the
                ACL of ``request_kwargs`` are not sent with it.
            **params: Additional request parameters, sent as given.

        Raises:
            ValueError: If the ACL is not in ``BUCKET_ACLS``.
            FileNotFoundError: If the bucket does not exist.
        """
        if acl not in self.BUCKET_ACLS:
            raise ValueError(f"ACL not in {self.BUCKET_ACLS}.")
        _logger.debug(f"Put bucket acl: s3://{bucket}")
        self._without_request_kwargs(self._access_control_members("put_bucket_acl")).call(
            self._client.put_bucket_acl, Bucket=bucket, ACL=acl, **params
        )

    def replace_object_metadata(
        self, path: S3Path, head: S3Metadata, metadata: Mapping[str, str], **params
    ) -> S3CopyObject:
        """Replace the user-defined metadata of an object by copying it onto itself.

        S3 does not update the metadata of an object in place, so the object
        is copied onto itself with CopyObject and the REPLACE metadata
        directive, which writes a new object, or a new version in a
        versioned bucket. With that directive, S3 does not copy what the
        request omits, so the request also sends the content headers,
        ``Expires``, ``WebsiteRedirectLocation`` and ``StorageClass`` of
        ``head``, and, unless ``params`` or ``request_kwargs`` set an
        encryption parameter, its ``ServerSideEncryption``, ``SSEKMSKeyId``
        and ``BucketKeyEnabled``.
        Fields that are None in ``head`` are not sent; note that
        :class:`~pyathena.filesystem.s3_object.S3Metadata` reports
        ``STANDARD`` when HeadObject omits the storage class. HeadObject does
        not return the KMS encryption context, so it is not retained.

        Args:
            path: The path of the object, without a version ID.
            head: The HeadObject result of ``path`` (see :meth:`head_object`),
                whose fields are retained.
            metadata: The user-defined metadata of the copy, which replaces
                all the existing user-defined metadata.
            **params: Additional CopyObject parameters. They take precedence
                over the retained fields; one that the copy itself sets,
                such as ``Metadata``, ``MetadataDirective`` or ``Key``,
                raises ``TypeError``.

        Returns:
            The result of the copy.

        Raises:
            ValueError: If the path has no key or has a version ID, which a
                write cannot replace.
        """
        if not path.key:
            raise ValueError(f"The path has no key: {path.uri}.")
        if path.version_id:
            raise ValueError(f"Cannot write to a version: {path.uri}.")
        _logger.debug(f"Replace object metadata: {path.uri}")
        retained: dict[str, Any] = {
            "CacheControl": head.cache_control,
            "ContentDisposition": head.content_disposition,
            "ContentEncoding": head.content_encoding,
            "ContentLanguage": head.content_language,
            "ContentType": head.content_type,
            "Expires": head.expires,
            "WebsiteRedirectLocation": head.website_redirect_location,
            "StorageClass": head.storage_class,
        }
        if self._SSE_COPY_PARAMS.isdisjoint(self._request_kwargs.keys() | params.keys()):
            retained.update(
                {
                    "ServerSideEncryption": head.server_side_encryption,
                    "SSEKMSKeyId": head.sse_kms_key_id,
                    "BucketKeyEnabled": head.bucket_key_enabled,
                }
            )
        return self.copy_object(
            path,
            path,
            # botocore accepts only a dict, not another mapping such as an
            # S3Metadata.
            Metadata=dict(metadata),
            MetadataDirective="REPLACE",
            **{
                **{k: v for k, v in retained.items() if v is not None},
                **params,
            },
        )

    def generate_presigned_url(
        self,
        path: S3Path,
        client_method: str = "get_object",
        expires_in: int = 3600,
        **params,
    ) -> str:
        """Generate a presigned URL for a request on an object.

        The URL is signed locally with the client's credentials, without an
        S3 request of its own; signing can still refresh the credentials,
        such as the S3 Express session of a directory bucket (CreateSession).
        ``request_kwargs`` are not added to the signed parameters.

        Args:
            path: The path of the object, with the version ID to sign for,
                if any. A path without a key is not rejected; botocore
                validates the parameters of the method.
            client_method: The name of the client method to sign, such as
                ``get_object`` or ``put_object``.
            expires_in: The number of seconds for which the URL is valid.
            **params: Parameters of the method to sign, with the bucket, key
                and version ID of the path.

        Returns:
            The presigned URL.
        """
        request: dict[str, Any] = {"Bucket": path.bucket}
        if path.key:
            request.update({"Key": path.key})
        if path.version_id:
            request.update({"VersionId": path.version_id})
        _logger.debug(f"Generate signed url: {path.uri}")
        return cast(
            str,
            self.call(
                self._client.generate_presigned_url,
                ClientMethod=client_method,
                Params=dict(**request, **params),
                ExpiresIn=expires_in,
            ),
        )

    @staticmethod
    def authorization_params(params: Mapping[str, Any]) -> dict[str, Any]:
        """Select the request parameters that authorize the access to an object or a bucket.

        Args:
            params: The parameters to select from.

        Returns:
            ``ExpectedBucketOwner``, ``RequestPayer`` and the SSE-C
            parameters (``SSECustomer*``), where given.
        """
        return {k: v for k, v in params.items() if k in _AUTHORIZATION_PARAMS}

    @staticmethod
    def copy_source_params(params: Mapping[str, Any]) -> dict[str, Any]:
        """Map the parameters of a copy to those of the requests that read its source.

        The source of a copy is looked up, read, or deleted (by a move) with
        the parameters that authorize the access to it, which CopyObject
        names apart from those of the destination.

        Args:
            params: The CopyObject parameters of the copy.

        Returns:
            ``RequestPayer``, and the source's expected bucket owner and SSE-C
            parameters under the names of the requests that read the source
            (``ExpectedBucketOwner`` and ``SSECustomer*``), where given.
        """
        return {
            read: params[copy]
            for copy, read in _COPY_SOURCE_PARAMS.items()
            if params.get(copy) is not None
        }

    @staticmethod
    def copy_from_source_params(params: Mapping[str, Any]) -> dict[str, Any]:
        """Map the parameters of the requests that read an object to those of a copy from it.

        The inverse of :meth:`copy_source_params`, for a copy whose source is
        read with ``params``, such as the part copies of an append.

        Args:
            params: The parameters of the requests that read the object.

        Returns:
            ``RequestPayer``, and the expected bucket owner and SSE-C
            parameters under the names of the copy source
            (``ExpectedSourceBucketOwner`` and ``CopySourceSSECustomer*``),
            where given.
        """
        return {
            copy: params[read]
            for copy, read in _COPY_SOURCE_PARAMS.items()
            if params.get(read) is not None
        }

    def _decode_listing(
        self,
        response: dict[str, Any],
        params: Mapping[str, Any],
        *entries: tuple[str, str],
        markers: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Decode the fields of a listing that S3 encoded for an explicit ``EncodingType="url"``.

        botocore decodes the listings of objects and versions only when it
        sets ``EncodingType`` itself, and never those of uploads. With an
        explicit one, given to the call or in ``request_kwargs``, a response
        that echoes ``EncodingType="url"`` has its keys, prefixes and key
        markers encoded; they are decoded in place with ``unquote_plus``, as
        botocore decodes them, so that the page holds the keys themselves
        and a next key marker is sent as the key it names. A response that
        does not echo the encoding, such as that of a store that ignores it,
        is left as it is.

        Args:
            response: The parsed response of the listing, which this call owns.
            params: The request parameters of the call.
            *entries: The ``(list, field)`` pairs to decode, such as
                ``("Contents", "Key")``.
            markers: The top-level fields to decode, such as ``NextKeyMarker``.

        Returns:
            The response.
        """
        explicit = {**self._request_kwargs, **params}.get("EncodingType") == "url"
        if not explicit or response.get("EncodingType") != "url":
            return response
        for name in markers:
            if response.get(name):
                response[name] = unquote_plus(response[name])
        for name, member in entries:
            for entry in response.get(name, []):
                if member in entry:
                    entry[member] = unquote_plus(entry[member])
        return response

    def list_objects_page(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str | None = None,
        max_keys: int | None = None,
        continuation_token: str | None = None,
        **params,
    ) -> S3ListObjectsPage:
        """List one page of objects with ListObjectsV2.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list.
            delimiter: The delimiter to group keys by; None or ``""`` lists
                recursively.
            max_keys: The maximum number of keys of the page.
            continuation_token: The token of the page to list.
            **params: Additional request parameters, sent as given.

        Returns:
            The page. With an explicit ``EncodingType="url"``, the keys and
            common prefixes that S3 encoded are decoded.
        """
        request: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if delimiter is not None:
            request.update({"Delimiter": delimiter})
        if continuation_token:
            request.update({"ContinuationToken": continuation_token})
        if max_keys is not None:
            request.update({"MaxKeys": max_keys})
        response = self.call(self._client.list_objects_v2, **request, **params)
        response = self._decode_listing(
            response, params, ("Contents", "Key"), ("CommonPrefixes", "Prefix")
        )
        return S3ListObjectsPage.from_response(bucket, response)

    def list_objects(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str | None = None,
        max_keys: int | None = None,
        continuation_token: str | None = None,
        **params,
    ) -> Iterator[S3ListObjectsPage]:
        """List the pages of objects with ListObjectsV2, one request each.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list.
            delimiter: The delimiter to group keys by; None or ``""`` lists
                recursively.
            max_keys: The maximum number of keys per page.
            continuation_token: The token of the first page to list.
            **params: Additional request parameters, sent as given.

        Yields:
            The pages, until one has no continuation token.

        Raises:
            TypeError: If ``params`` has ``ContinuationToken``, which the
                iterator advances; pass ``continuation_token`` instead.
        """
        if "ContinuationToken" in params:
            raise TypeError("Pass the first page's token as continuation_token.")
        while True:
            page = self.list_objects_page(
                bucket,
                prefix=prefix,
                delimiter=delimiter,
                max_keys=max_keys,
                continuation_token=continuation_token,
                **params,
            )
            yield page
            continuation_token = page.next_continuation_token
            if not continuation_token:
                return

    def list_object_versions_page(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str | None = None,
        key_marker: str | None = None,
        version_id_marker: str | None = None,
        **params,
    ) -> S3ListObjectVersionsPage:
        """List one page of versions with ListObjectVersions.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list.
            delimiter: The delimiter to group keys by; None or ``""`` lists
                recursively.
            key_marker: The key marker of the page to list.
            version_id_marker: The version ID marker of the page to list. S3
                accepts it only with a key marker.
            **params: Additional request parameters, sent as given.

        Returns:
            The page. With an explicit ``EncodingType="url"``, the keys,
            common prefixes and next key marker that S3 encoded are decoded.
        """
        request: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if delimiter is not None:
            request.update({"Delimiter": delimiter})
        if key_marker is not None:
            request.update({"KeyMarker": key_marker})
        if version_id_marker is not None:
            request.update({"VersionIdMarker": version_id_marker})
        response = self.call(self._client.list_object_versions, **request, **params)
        response = self._decode_listing(
            response,
            params,
            ("Versions", "Key"),
            ("DeleteMarkers", "Key"),
            ("CommonPrefixes", "Prefix"),
            markers=("NextKeyMarker",),
        )
        return S3ListObjectVersionsPage.from_response(bucket, response)

    def list_object_versions(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str | None = None,
        key_marker: str | None = None,
        version_id_marker: str | None = None,
        **params,
    ) -> Iterator[S3ListObjectVersionsPage]:
        """List the pages of versions with ListObjectVersions, one request each.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list.
            delimiter: The delimiter to group keys by; None or ``""`` lists
                recursively.
            key_marker: The key marker of the first page to list.
            version_id_marker: The version ID marker of the first page to
                list, sent with ``key_marker``.
            **params: Additional request parameters, sent as given.

        Yields:
            The pages, until one is not truncated or has no key marker. With
            ``EncodingType="url"``, in ``params`` or in the core's
            ``request_kwargs``, the pages hold the keys and next key marker
            decoded (see :meth:`list_object_versions_page`), and the marker
            is sent as the key it names.

        Raises:
            TypeError: If ``params`` has ``KeyMarker`` or ``VersionIdMarker``,
                which the iterator advances; pass ``key_marker`` and
                ``version_id_marker`` instead.
        """
        if "KeyMarker" in params or "VersionIdMarker" in params:
            raise TypeError("Pass the first page's markers as key_marker and version_id_marker.")
        while True:
            page = self.list_object_versions_page(
                bucket,
                prefix=prefix,
                delimiter=delimiter,
                key_marker=key_marker,
                version_id_marker=version_id_marker,
                **params,
            )
            yield page
            if not page.is_truncated or not page.next_key_marker:
                return
            key_marker = page.next_key_marker
            version_id_marker = page.next_version_id_marker or ""

    def list_multipart_uploads_page(
        self,
        bucket: str,
        prefix: str | None = None,
        key_marker: str | None = None,
        upload_id_marker: str | None = None,
        **params,
    ) -> S3ListMultipartUploadsPage:
        """List one page of in-progress multipart uploads with ListMultipartUploads.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list, which S3 matches as a plain string
                prefix of the keys. None sends no prefix.
            key_marker: The key marker of the page to list.
            upload_id_marker: The upload ID marker of the page to list. S3
                accepts it only with a key marker.
            **params: Additional request parameters, sent as given.

        Returns:
            The page. With an explicit ``EncodingType="url"``, the keys and
            common prefixes that S3 encoded are decoded, and the next key
            marker of a general purpose bucket; a directory bucket's, which
            S3 obfuscates, is kept as given.

        Raises:
            FileNotFoundError: If the bucket does not exist.
        """
        request: dict[str, Any] = {"Bucket": bucket}
        if prefix is not None:
            request.update({"Prefix": prefix})
        if key_marker is not None:
            request.update({"KeyMarker": key_marker})
        if upload_id_marker is not None:
            request.update({"UploadIdMarker": upload_id_marker})
        response = self.call(self._client.list_multipart_uploads, **request, **params)
        response = self._decode_listing(
            response,
            params,
            ("Uploads", "Key"),
            ("CommonPrefixes", "Prefix"),
            # A directory bucket obfuscates its key marker, which is sent as
            # given; a general purpose bucket encodes the key.
            markers=() if S3Path(bucket).is_directory_bucket else ("NextKeyMarker",),
        )
        return S3ListMultipartUploadsPage.from_response(bucket, response)

    def list_multipart_uploads(
        self,
        bucket: str,
        prefix: str | None = None,
        key_marker: str | None = None,
        upload_id_marker: str | None = None,
        **params,
    ) -> Iterator[S3ListMultipartUploadsPage]:
        """List the pages of in-progress multipart uploads, one request each.

        Args:
            bucket: The bucket to list.
            prefix: The key prefix to list, which S3 matches as a plain string
                prefix of the keys. None sends no prefix.
            key_marker: The key marker of the first page to list.
            upload_id_marker: The upload ID marker of the first page to list,
                sent with ``key_marker``.
            **params: Additional request parameters, sent as given.

        Yields:
            The pages, until one is not truncated or has no next key marker.
            A page with a next key marker but no next upload ID marker, as a
            directory bucket answers, is followed by the key marker alone,
            which a directory bucket obfuscates and which is sent as given.

        Raises:
            TypeError: If ``params`` has ``KeyMarker`` or ``UploadIdMarker``,
                which the iterator advances; pass ``key_marker`` and
                ``upload_id_marker`` instead.
            FileNotFoundError: If the bucket does not exist.
        """
        if "KeyMarker" in params or "UploadIdMarker" in params:
            raise TypeError("Pass the first page's markers as key_marker and upload_id_marker.")
        while True:
            page = self.list_multipart_uploads_page(
                bucket,
                prefix=prefix,
                key_marker=key_marker,
                upload_id_marker=upload_id_marker,
                **params,
            )
            yield page
            if not page.is_truncated or not page.next_key_marker:
                return
            key_marker = page.next_key_marker
            # None sends no upload ID marker.
            upload_id_marker = page.next_upload_id_marker or None

    def list_buckets_page(
        self, continuation_token: str | None = None, **params
    ) -> S3ListBucketsPage:
        """List one page of the buckets of the caller with ListBuckets.

        Args:
            continuation_token: The token of the page to list.
            **params: Additional request parameters, sent as given.

        Returns:
            The page.
        """
        request: dict[str, Any] = {}
        if continuation_token:
            request.update({"ContinuationToken": continuation_token})
        response = self.call(self._client.list_buckets, **request, **params)
        return S3ListBucketsPage.from_response(response)

    def list_buckets(
        self, continuation_token: str | None = None, **params
    ) -> Iterator[S3ListBucketsPage]:
        """List the pages of the buckets of the caller, one request each.

        Args:
            continuation_token: The token of the first page to list.
            **params: Additional request parameters, sent as given.

        Yields:
            The pages, until one has no continuation token.

        Raises:
            TypeError: If ``params`` has ``ContinuationToken``, which the
                iterator advances; pass ``continuation_token`` instead.
        """
        if "ContinuationToken" in params:
            raise TypeError("Pass the first page's token as continuation_token.")
        while True:
            page = self.list_buckets_page(continuation_token=continuation_token, **params)
            yield page
            continuation_token = page.continuation_token
            if not continuation_token:
                return
