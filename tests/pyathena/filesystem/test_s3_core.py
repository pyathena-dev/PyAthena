# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import copy
import functools
import gc
import io
import re
import threading
import time
import weakref
from concurrent.futures import Future
from datetime import UTC, datetime
from itertools import pairwise
from typing import Any
from urllib.parse import parse_qs, urlsplit

import boto3
import botocore.exceptions
import pytest
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.response import StreamingBody
from botocore.stub import Stubber

from pyathena.filesystem import s3_core, s3_object
from pyathena.filesystem.s3_core import S3Core, S3DeleteBatch, S3MultipartCopyPlan
from pyathena.filesystem.s3_executor import S3ThreadPool
from pyathena.filesystem.s3_object import (
    S3Bucket,
    S3CommonPrefix,
    S3CopyObject,
    S3DeletedObject,
    S3DeleteError,
    S3DeleteObject,
    S3DeleteResult,
    S3ListBucketsPage,
    S3ListMultipartUploadsPage,
    S3ListObjectsPage,
    S3ListObjectVersionsPage,
    S3Metadata,
    S3MultipartUpload,
    S3MultipartUploadPart,
    S3ObjectSummary,
)
from pyathena.filesystem.s3_path import S3Path
from pyathena.util import RetryConfig, stop_retries_on
from tests.pyathena.util import (
    MULTIPART_COPY_BLOCK_SIZE,
    MULTIPART_COPY_KWARGS,
    MULTIPART_COPY_SIZE,
    RawBody,
    ThrottledOperation,
    retried,
)

MODIFIED = datetime(2026, 10, 4, tzinfo=UTC)
TAGS = [{"Key": "team", "Value": "data"}]
DIRECTORY_LOCATION = {"Type": "AvailabilityZone", "Name": "apne1-az4"}
DIRECTORY_BUCKET = {"Type": "Directory", "DataRedundancy": "SingleAvailabilityZone"}


class _UnseekableStream(io.RawIOBase):
    """A stream that can be read but cannot seek, such as a pipe."""

    def __init__(self, data: bytes) -> None:
        self._data = io.BytesIO(data)

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        return self._data.readinto(buffer)


def _make_core(region_name="us-east-1", **kwargs):
    client = boto3.client(
        "s3", region_name=region_name, aws_access_key_id="dummy", aws_secret_access_key="dummy"
    )
    return S3Core(client, retry_config=RetryConfig(attempt=1), **kwargs), Stubber(client)


class TestS3Core:
    @pytest.mark.parametrize(
        ("method", "params", "expected"),
        [
            (
                "get_object",
                {"ServerSideEncryption": "AES256", "RequestPayer": "requester", "IfMatch": '"e"'},
                {"RequestPayer": "requester", "IfMatch": '"e"'},
            ),
            ("head_bucket", {"RequestPayer": "requester"}, {}),
            (
                "upload_part",
                {"ContentType": "text/csv", "SSECustomerAlgorithm": "AES256"},
                {"SSECustomerAlgorithm": "AES256"},
            ),
            # Not an S3 API operation.
            ("generate_presigned_url", {"RequestPayer": "requester"}, {}),
        ],
    )
    def test_operation_params(self, method, params, expected):
        core, _ = _make_core()
        assert core.operation_params(method, params) == expected

    def test_with_request_kwargs(self):
        # GH-1436: the copy sends with the same client, retry policy and
        # multipart limits, with the given request_kwargs instead of the
        # core's, which yield to the fields of the request as the core's do.
        core, stubber = _make_core(request_kwargs={"RequestPayer": "requester"})
        core.MULTIPART_UPLOAD_MAX_PART_SIZE = 8
        given = {"ExpectedBucketOwner": "111122223333", "Range": "bytes=0-0"}
        derived = core.with_request_kwargs(given)
        given.clear()

        assert derived.client is core.client
        assert derived.retry_config is core.retry_config
        assert derived.MULTIPART_UPLOAD_MAX_PART_SIZE == 8
        assert derived.request_kwargs == {
            "ExpectedBucketOwner": "111122223333",
            "Range": "bytes=0-0",
        }
        assert core.request_kwargs == {"RequestPayer": "requester"}
        stubber.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(b"ab"), 2)},
            {
                "Bucket": "bucket",
                "Key": "key",
                "Range": "bytes=1-2",
                "ExpectedBucketOwner": "111122223333",
            },
        )
        with stubber:
            assert derived.get_object(S3Path("bucket", "key"), (1, 3)) == b"ab"
        stubber.assert_no_pending_responses()

    def test_request_kwargs_is_a_copy(self):
        core, _ = _make_core(request_kwargs={"RequestPayer": "requester"})
        # A copy, so a caller that changes it leaves the core's parameters.
        core.request_kwargs.clear()
        assert core.request_kwargs == {"RequestPayer": "requester"}

    def test_call_params_are_sent_as_given(self):
        # A per-call parameter is not filtered, so botocore rejects a
        # misspelled one instead of the core dropping it.
        core, _ = _make_core()
        with pytest.raises(ValueError, match="RequestPayers") as exc_info:
            core.head_object(S3Path("bucket", "key"), RequestPayers="requester")
        assert isinstance(exc_info.value.__cause__, botocore.exceptions.ParamValidationError)

    @pytest.mark.parametrize(
        ("status", "code", "error"),
        [
            (404, "404", FileNotFoundError),
            (404, "NoSuchKey", FileNotFoundError),
            (403, "403", PermissionError),
            (500, "InternalError", OSError),
            (416, "InvalidRange", OSError),
        ],
    )
    def test_call_translates_errors(self, status, code, error):
        core, stubber = _make_core()
        stubber.add_client_error("head_object", service_error_code=code, http_status_code=status)
        with stubber, pytest.raises(error) as e:
            core.head_object(S3Path("bucket", "key"))
        # The ClientError is the cause, whose code callers such as reads of
        # an InvalidRange read.
        assert isinstance(e.value.__cause__, botocore.exceptions.ClientError)
        assert e.value.__cause__.response["Error"]["Code"] == code

    @pytest.mark.parametrize(
        ("status", "code"),
        [
            (503, "SlowDown"),
            (503, "ServiceUnavailable"),
            (500, "InternalError"),
            (400, "RequestTimeout"),
        ],
    )
    @pytest.mark.parametrize(
        ("exceptions", "attempts"),
        [
            (["ThrottlingException", "TooManyRequestsException"], 2),
            (["TooManyRequestsException", "ThrottlingException"], 2),
            (["ThrottlingException"], 1),
        ],
        ids=["default", "default-reordered", "configured"],
    )
    def test_call_retries_s3_errors(self, status, code, exceptions, attempts):
        # GH-1375: a policy with the default codes also retries the transient
        # S3 errors, in the attempts of the policy; one with other codes is
        # used as given.
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
        )
        core = S3Core(
            client, retry_config=RetryConfig(exceptions=exceptions, attempt=2, multiplier=0)
        )
        with Stubber(client) as stubber:
            for _ in range(attempts):
                stubber.add_client_error(
                    "head_object",
                    service_error_code=code,
                    service_message="Try again",
                    http_status_code=status,
                )
            with pytest.raises(OSError, match="Try again"):
                core.head_object(S3Path("bucket", "key"))
            stubber.assert_no_pending_responses()

    @pytest.mark.usefixtures("isolated_aws_config")
    @pytest.mark.parametrize("bound", [False, True], ids=["request", "partial"])
    @pytest.mark.parametrize("seekable", [True, False], ids=["seekable", "unseekable"])
    @pytest.mark.parametrize(
        ("method_name", "payload", "params"),
        [
            ("put_object", "Body", {}),
            # GH-1522: the streamed payload of the operation, whatever its name.
            ("put_object_annotation", "AnnotationPayload", {"AnnotationName": "a"}),
        ],
        ids=["body", "annotation_payload"],
    )
    def test_call_retries_stream_body(self, method_name, payload, params, seekable, bound):
        # GH-1375: each attempt of the policy sends a stream body, given to the
        # call or bound by a partial, from where the call found it, after the
        # previous attempt has read it to its end; a stream that cannot seek
        # is sent once.
        # A session of its own does not reuse a configuration that the default
        # session loaded before the environment was isolated.
        client = boto3.Session().client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="dummy",
            aws_secret_access_key="dummy",
            # With checksums when supported, botocore sends a stream in
            # aws-chunked encoding, which also sends one that cannot seek.
            config=Config(
                retries={"total_max_attempts": 1}, request_checksum_calculation="when_supported"
            ),
        )
        sent = []

        def send(request, **kwargs):
            # The request is answered here instead of over HTTP, after its
            # body has been read as a send would. The body is a single chunk.
            size, _, chunk = request.body.read().partition(b"\r\n")
            sent.append(chunk[: int(size, 16)])
            if len(sent) == 1:
                error = b"<Error><Code>InternalError</Code><Message>Try again</Message></Error>"
                return AWSResponse(request.url, 500, {}, RawBody(error))
            return AWSResponse(request.url, 200, {"ETag": '"e"'}, RawBody(b""))

        operation = client.meta.method_to_api_mapping[method_name]
        client.meta.events.register(f"before-send.s3.{operation}", send)
        core = S3Core(client, retry_config=RetryConfig(attempt=2, multiplier=0))
        body = io.BytesIO(b"--data") if seekable else _UnseekableStream(b"--data")
        body.read(2)
        request = {"Bucket": "bucket", "Key": "key", payload: body, **params}
        if bound:
            method = functools.partial(getattr(client, method_name), **request)
            request = {}
        else:
            method = method_name
        if seekable:
            core.call(method, **request)
            assert sent == [b"data", b"data"]
        else:
            with pytest.raises(OSError, match="Try again"):
                core.call(method, **request)
            assert sent == [b"data"]

    def test_default_retry_config(self):
        # GH-1375: without a policy, the requests retry the default codes and
        # the transient S3 errors, with the attempts and waits of RetryConfig().
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="dummy", aws_secret_access_key="dummy"
        )
        config = S3Core(client).retry_config
        assert config.exceptions == (
            "ThrottlingException",
            "TooManyRequestsException",
            "SlowDown",
            "ServiceUnavailable",
            "InternalError",
            "RequestTimeout",
        )
        assert (config.attempt, config.multiplier, config.max_delay, config.exponential_base) == (
            8,
            1,
            100,
            2,
        )

    def test_call_partial(self):
        # GH-1338: a functools.partial of a client method has no __name__; it
        # is sent with the request_kwargs of the method it wraps, and its
        # bound keywords take precedence as parameters of the request.
        core, stubber = _make_core(
            request_kwargs={"RequestPayer": "requester", "ExpectedBucketOwner": "111122223333"}
        )
        stubber.add_response(
            "head_object",
            {"ContentLength": 1},
            expected_params={
                "Bucket": "bucket",
                "Key": "key",
                "RequestPayer": "requester",
                "ExpectedBucketOwner": "444455556666",
            },
        )
        head_object = functools.partial(
            core.client.head_object, Bucket="bucket", ExpectedBucketOwner="444455556666"
        )
        with stubber:
            response = core.call(head_object, Key="key")
        stubber.assert_no_pending_responses()
        assert response["ContentLength"] == 1

    @pytest.mark.parametrize("translated", [True, False])
    def test_call_failure_frees_request(self, translated):
        # GH-1186: the frames of the retries and of botocore below call() in
        # the traceback of a raised error, also of the ClientError that the
        # error is translated from, have no local variables. tenacity's retry
        # state in them used to keep the error, and so the request, such as
        # the body of a part, in a reference cycle until the garbage collector
        # ran.
        class Body:
            pass

        def send(**params):
            if translated:
                raise botocore.exceptions.ClientError(
                    {
                        "Error": {"Code": "AccessDenied"},
                        "ResponseMetadata": {"HTTPStatusCode": 403},
                    },
                    "PutObject",
                )
            raise ConnectionError("Connection lost")

        core, _ = _make_core()
        body = Body()
        body_ref = weakref.ref(body)
        gc.disable()
        try:
            with pytest.raises(PermissionError if translated else ConnectionError) as info:
                core.call(send, Body=body)
            del body
            if translated:
                assert isinstance(info.value.__cause__, botocore.exceptions.ClientError)
            del info
            assert body_ref() is None
        finally:
            gc.enable()

    def test_call_failure_through_executor_frees_request(self):
        # GH-1186: through S3Executor.submit_to(), which clears the frames
        # below it, the request of a failed call is freed while its error is
        # still held.
        class Body:
            pass

        def send(**params):
            raise botocore.exceptions.ClientError(
                {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                "UploadPart",
            )

        core, _ = _make_core()
        body = Body()
        body_ref = weakref.ref(body)
        future: Future[dict[str, Any]] = Future()
        gc.disable()
        try:
            with S3ThreadPool(max_workers=1) as executor:
                executor.submit_to(future, core.call, send, Body=body)
                del body
            assert isinstance(future.exception(), PermissionError)
            assert body_ref() is None
        finally:
            gc.enable()

    def test_head_object(self):
        core, stubber = _make_core()
        stubber.add_response(
            "head_object",
            {
                "ContentLength": 4,
                "ETag": '"e"',
                "VersionId": "v1",
                "ObjectLockMode": "GOVERNANCE",
                "ObjectLockRetainUntilDate": MODIFIED,
                "ObjectLockLegalHoldStatus": "ON",
                "Metadata": {"a": "1"},
            },
            {"Bucket": "bucket", "Key": "key", "VersionId": "v1", "IfMatch": '"e"'},
        )
        with stubber:
            path = S3Path("bucket", "key", "v1")
            metadata = core.head_object(path, IfMatch='"e"')
        assert metadata.path == path
        assert (metadata.content_length, metadata.version_id, dict(metadata)) == (
            4,
            "v1",
            {"a": "1"},
        )
        assert (
            metadata.object_lock_mode,
            metadata.object_lock_retain_until_date,
            metadata.object_lock_legal_hold_status,
        ) == ("GOVERNANCE", MODIFIED, "ON")

    def test_head_bucket(self):
        # GH-1527: the bucket keeps the fields that HeadBucket returns.
        core, stubber = _make_core()
        response = {
            "BucketRegion": "us-west-2",
            "BucketArn": "arn:aws:s3:::bucket",
            "BucketLocationType": "AvailabilityZone",
            "BucketLocationName": "usw2-az1",
            "AccessPointAlias": False,
        }
        stubber.add_response("head_bucket", response, {"Bucket": "bucket"})
        stubber.add_client_error("head_bucket", service_error_code="404", http_status_code=404)
        with stubber:
            assert core.head_bucket("bucket") == S3Bucket(
                "bucket",
                bucket_region="us-west-2",
                bucket_arn="arn:aws:s3:::bucket",
                bucket_location_type="AvailabilityZone",
                bucket_location_name="usw2-az1",
                access_point_alias=False,
            )
            with pytest.raises(FileNotFoundError):
                core.head_bucket("bucket")

    @pytest.mark.parametrize(
        ("version_id", "range_", "expected"),
        [
            (None, None, {}),
            ("null", None, {"VersionId": "null"}),
            ("v1", (0, 100), {"VersionId": "v1", "Range": "bytes=0-99"}),
            (None, (100, None), {"Range": "bytes=100-"}),
            (None, (-8, None), {"Range": "bytes=-8"}),
        ],
    )
    def test_get_object(self, version_id, range_, expected):
        core, stubber = _make_core(
            request_kwargs={"ServerSideEncryption": "AES256", "ExpectedBucketOwner": "111122223333"}
        )
        # ServerSideEncryption, which GetObject does not accept, is not sent,
        # and a parameter of the call takes precedence over request_kwargs.
        stubber.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(b"data"), 4)},
            {
                "Bucket": "bucket",
                "Key": "key",
                "IfMatch": '"e"',
                "ExpectedBucketOwner": "444455556666",
                **expected,
            },
        )
        with stubber:
            data = core.get_object(
                S3Path("bucket", "key", version_id),
                range_,
                IfMatch='"e"',
                ExpectedBucketOwner="444455556666",
            )
        stubber.assert_no_pending_responses()
        assert data == b"data"

    def test_get_object_range_parameter(self):
        core, stubber = _make_core()
        # Without a range of the call, the parameter is sent.
        stubber.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(b"ab"), 2)},
            {"Bucket": "bucket", "Key": "key", "Range": "bytes=1-2"},
        )
        with stubber:
            core.get_object(S3Path("bucket", "key"), Range="bytes=1-2")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("path", "range_"),
        [
            (S3Path("bucket"), None),
            # S3 would ignore these ranges and return the whole object.
            (S3Path("bucket", "key"), (5, 5)),
            (S3Path("bucket", "key"), (6, 5)),
            (S3Path("bucket", "key"), (-8, 5)),
        ],
        ids=[
            "path0-None-no key",
            "path1-range_1-Invalid range",
            "path2-range_2-Invalid range",
            "path3-range_3-Invalid range",
        ],
    )
    def test_get_object_invalid(self, path, range_):
        core, stubber = _make_core()
        # No request is stubbed, so one that is sent fails the test.
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            core.get_object(path, range_)

    def test_get_object_closes_body(self):
        core, stubber = _make_core()
        raws = [io.BytesIO(b"data"), io.BytesIO(b"da")]
        stubber.add_response("get_object", {"Body": StreamingBody(raws[0], 4)})
        # The body is shorter than its length, which the read verifies.
        stubber.add_response("get_object", {"Body": StreamingBody(raws[1], 4)})
        with stubber:
            assert core.get_object(S3Path("bucket", "key")) == b"data"
            # The failure is neither translated nor retried.
            with pytest.raises(botocore.exceptions.IncompleteReadError):
                core.get_object(S3Path("bucket", "key"))
        stubber.assert_no_pending_responses()
        assert [raw.closed for raw in raws] == [True, True]

    @pytest.mark.parametrize(
        ("body", "params", "expected"),
        [
            (b"data", {}, {"Body": b"data"}),
            # An empty body sends no body of its own.
            (None, {}, {}),
            (b"", {}, {}),
            (None, {"Body": b"x"}, {"Body": b"x"}),
        ],
    )
    def test_put_object(self, body, params, expected):
        core, stubber = _make_core(request_kwargs={"ServerSideEncryption": "AES256"})
        stubber.add_response(
            "put_object",
            {"ETag": '"e"', "VersionId": "v1"},
            {"Bucket": "bucket", "Key": "key", "ServerSideEncryption": "AES256", **expected},
        )
        with stubber:
            result = core.put_object(S3Path("bucket", "key"), body, **params)
        stubber.assert_no_pending_responses()
        assert (result.etag, result.version_id) == ('"e"', "v1")

    @pytest.mark.parametrize(
        ("client_region", "kwargs", "expected"),
        [
            ("us-east-1", {}, {"Bucket": "bucket"}),
            # A location constraint is sent for every region except
            # us-east-1, which does not accept one.
            (
                "ap-northeast-1",
                {},
                {
                    "Bucket": "bucket",
                    "CreateBucketConfiguration": {"LocationConstraint": "ap-northeast-1"},
                },
            ),
            (
                "us-east-1",
                {"region_name": "eu-west-1"},
                {
                    "Bucket": "bucket",
                    "CreateBucketConfiguration": {"LocationConstraint": "eu-west-1"},
                },
            ),
            ("ap-northeast-1", {"region_name": "us-east-1"}, {"Bucket": "bucket"}),
            # An empty region uses the region of the client.
            (
                "ap-northeast-1",
                {"region_name": ""},
                {
                    "Bucket": "bucket",
                    "CreateBucketConfiguration": {"LocationConstraint": "ap-northeast-1"},
                },
            ),
            ("us-east-1", {"acl": "public-read"}, {"Bucket": "bucket", "ACL": "public-read"}),
            # An empty ACL sends no ACL.
            ("us-east-1", {"acl": ""}, {"Bucket": "bucket"}),
            (
                "us-east-1",
                {"ObjectOwnership": "BucketOwnerEnforced"},
                {"Bucket": "bucket", "ObjectOwnership": "BucketOwnerEnforced"},
            ),
        ],
    )
    def test_create_bucket(self, client_region, kwargs, expected):
        core, stubber = _make_core(region_name=client_region)
        stubber.add_response("create_bucket", {}, expected)
        with stubber:
            core.create_bucket("bucket", **kwargs)
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("client_region", "region_name", "configuration", "expected"),
        [
            # The fields of a given configuration are kept, and no location
            # constraint is added in us-east-1,
            ("us-east-1", None, {"Tags": TAGS}, {"Tags": TAGS}),
            ("us-east-1", None, {}, None),
            # but in another region, the constraint of the region is added,
            (
                "ap-northeast-1",
                None,
                {"Tags": TAGS},
                {"Tags": TAGS, "LocationConstraint": "ap-northeast-1"},
            ),
            (
                "us-east-1",
                "eu-west-1",
                {"Tags": TAGS},
                {"Tags": TAGS, "LocationConstraint": "eu-west-1"},
            ),
            ("ap-northeast-1", None, {}, {"LocationConstraint": "ap-northeast-1"}),
            # unless the configuration has its own location constraint,
            (
                "ap-northeast-1",
                "eu-west-1",
                {"LocationConstraint": "ap-southeast-2", "Tags": TAGS},
                {"LocationConstraint": "ap-southeast-2", "Tags": TAGS},
            ),
            # or the location or bucket of a directory bucket.
            (
                "ap-northeast-1",
                None,
                {"Location": DIRECTORY_LOCATION, "Bucket": DIRECTORY_BUCKET},
                {"Location": DIRECTORY_LOCATION, "Bucket": DIRECTORY_BUCKET},
            ),
            (
                "us-east-1",
                "eu-west-1",
                {"Location": DIRECTORY_LOCATION},
                {"Location": DIRECTORY_LOCATION},
            ),
            (
                "ap-northeast-1",
                "eu-west-1",
                {"Bucket": DIRECTORY_BUCKET},
                {"Bucket": DIRECTORY_BUCKET},
            ),
        ],
    )
    def test_create_bucket_configuration(self, client_region, region_name, configuration, expected):
        core, stubber = _make_core(region_name=client_region)
        request = {"Bucket": "bucket", "ACL": "private"}
        if expected is not None:
            request.update({"CreateBucketConfiguration": expected})
        stubber.add_response("create_bucket", {}, request)
        given = copy.deepcopy(configuration)
        with stubber:
            core.create_bucket(
                "bucket", acl="private", region_name=region_name, CreateBucketConfiguration=given
            )
        stubber.assert_no_pending_responses()
        # The given configuration is not modified.
        assert given == configuration

    def test_delete_bucket(self):
        core, stubber = _make_core()
        stubber.add_response(
            "delete_bucket", {}, {"Bucket": "bucket", "ExpectedBucketOwner": "123456789012"}
        )
        stubber.add_client_error(
            "delete_bucket", service_error_code="NoSuchBucket", http_status_code=404
        )
        with stubber:
            core.delete_bucket("bucket", ExpectedBucketOwner="123456789012")
            with pytest.raises(FileNotFoundError):
                core.delete_bucket("bucket")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("response", "expected"),
        [
            ({"Status": "Enabled"}, "Enabled"),
            ({"Status": "Suspended", "MFADelete": "Disabled"}, "Suspended"),
            # A bucket whose versioning has never been enabled.
            ({}, None),
        ],
    )
    def test_get_bucket_versioning(self, response, expected):
        core, stubber = _make_core(request_kwargs={"RequestPayer": "requester"})
        # RequestPayer, which GetBucketVersioning does not accept, is not sent.
        stubber.add_response(
            "get_bucket_versioning",
            response,
            {"Bucket": "bucket", "ExpectedBucketOwner": "123456789012"},
        )
        with stubber:
            status = core.get_bucket_versioning("bucket", ExpectedBucketOwner="123456789012")
        stubber.assert_no_pending_responses()
        assert status == expected

    def test_list_objects(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_objects_v2",
            {
                "Contents": [
                    {
                        "Key": "dir/a",
                        "Size": 1,
                        "ETag": '"a"',
                        "LastModified": MODIFIED,
                        "StorageClass": "STANDARD_IA",
                    }
                ],
                "CommonPrefixes": [{"Prefix": "dir/sub/"}],
                "KeyCount": 2,
                "IsTruncated": True,
                "NextContinuationToken": "t1",
            },
            {"Bucket": "bucket", "Prefix": "dir/", "Delimiter": "/", "MaxKeys": 2},
        )
        stubber.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": "dir/b", "Size": 2}], "KeyCount": 1, "IsTruncated": False},
            {
                "Bucket": "bucket",
                "Prefix": "dir/",
                "Delimiter": "/",
                "MaxKeys": 2,
                "ContinuationToken": "t1",
            },
        )
        with stubber:
            pages = list(core.list_objects("bucket", prefix="dir/", delimiter="/", max_keys=2))
        stubber.assert_no_pending_responses()
        assert pages == [
            S3ListObjectsPage(
                bucket="bucket",
                objects=(
                    S3ObjectSummary(
                        bucket="bucket",
                        key="dir/a",
                        size=1,
                        etag='"a"',
                        last_modified=MODIFIED,
                        storage_class="STANDARD_IA",
                    ),
                ),
                common_prefixes=(S3CommonPrefix("bucket", "dir/sub/"),),
                key_count=2,
                is_truncated=True,
                next_continuation_token="t1",
            ),
            S3ListObjectsPage(
                bucket="bucket",
                objects=(S3ObjectSummary(bucket="bucket", key="dir/b", size=2),),
                key_count=1,
            ),
        ]
        assert pages[0].objects[0].path == S3Path("bucket", "dir/a")

    def test_list_objects_without_delimiter(self):
        # A recursive listing sends no Delimiter.
        core, stubber = _make_core()
        stubber.add_response("list_objects_v2", {}, {"Bucket": "bucket", "Prefix": ""})
        with stubber:
            assert core.list_objects_page("bucket") == S3ListObjectsPage(bucket="bucket")

    def test_list_object_versions(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_object_versions",
            {
                "Versions": [{"Key": "k", "VersionId": "v2", "IsLatest": True, "Size": 2}],
                "DeleteMarkers": [{"Key": "j", "VersionId": "d1", "IsLatest": True}],
                "CommonPrefixes": [{"Prefix": "p/"}],
                "IsTruncated": True,
                "NextKeyMarker": "k",
            },
            {"Bucket": "bucket", "Prefix": "", "Delimiter": "/", "EncodingType": "url"},
        )
        # A missing NextVersionIdMarker is sent as "".
        stubber.add_response(
            "list_object_versions",
            {
                "Versions": [{"Key": "k", "VersionId": "v1", "IsLatest": False, "Size": 1}],
                "IsTruncated": False,
            },
            {
                "Bucket": "bucket",
                "Prefix": "",
                "Delimiter": "/",
                "EncodingType": "url",
                "KeyMarker": "k",
                "VersionIdMarker": "",
            },
        )
        with stubber:
            pages = list(core.list_object_versions("bucket", delimiter="/", EncodingType="url"))
        stubber.assert_no_pending_responses()
        assert [type(p) for p in pages] == [S3ListObjectVersionsPage] * 2
        assert [(v.key, v.version_id, v.is_delete_marker) for v in pages[0].versions] == [
            ("k", "v2", False)
        ]
        assert [(m.key, m.is_delete_marker) for m in pages[0].delete_markers] == [("j", True)]
        assert pages[0].common_prefixes == (S3CommonPrefix("bucket", "p/"),)
        assert [v.version_id for v in pages[1].versions] == ["v1"]

    def test_list_object_versions_stops_without_key_marker(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_object_versions", {"IsTruncated": True}, {"Bucket": "bucket", "Prefix": "k"}
        )
        with stubber:
            assert len(list(core.list_object_versions("bucket", prefix="k"))) == 1

    def test_list_objects_page_zero_max_keys(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_objects_v2", {"KeyCount": 0}, {"Bucket": "bucket", "Prefix": "", "MaxKeys": 0}
        )
        with stubber:
            assert core.list_objects_page("bucket", max_keys=0).key_count == 0

    def test_list_object_versions_page_key_marker_only(self):
        # A key marker alone is a valid request, without a VersionIdMarker.
        core, stubber = _make_core()
        stubber.add_response(
            "list_object_versions", {}, {"Bucket": "bucket", "Prefix": "", "KeyMarker": "k"}
        )
        with stubber:
            core.list_object_versions_page("bucket", key_marker="k")
        stubber.assert_no_pending_responses()

    def test_list_object_versions_from_markers(self):
        # The iterator starts at the given markers and then follows the pages.
        core, stubber = _make_core()
        stubber.add_response(
            "list_object_versions",
            {"IsTruncated": True, "NextKeyMarker": "m", "NextVersionIdMarker": "w"},
            {"Bucket": "bucket", "Prefix": "", "KeyMarker": "k", "VersionIdMarker": "v"},
        )
        stubber.add_response(
            "list_object_versions",
            {"IsTruncated": False},
            {"Bucket": "bucket", "Prefix": "", "KeyMarker": "m", "VersionIdMarker": "w"},
        )
        with stubber:
            pages = list(core.list_object_versions("bucket", key_marker="k", version_id_marker="v"))
        stubber.assert_no_pending_responses()
        assert len(pages) == 2

    def test_list_buckets_from_token(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_buckets", {"Buckets": [], "ContinuationToken": "t1"}, {"ContinuationToken": "t0"}
        )
        stubber.add_response("list_buckets", {"Buckets": []}, {"ContinuationToken": "t1"})
        with stubber:
            assert len(list(core.list_buckets(continuation_token="t0"))) == 2
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("method", "params"),
        [
            ("list_objects", {"ContinuationToken": "t0"}),
            ("list_object_versions", {"KeyMarker": "k"}),
            ("list_object_versions", {"VersionIdMarker": "v"}),
            ("list_buckets", {"ContinuationToken": "t0"}),
            ("list_multipart_uploads", {"KeyMarker": "k"}),
            ("list_multipart_uploads", {"UploadIdMarker": "u"}),
        ],
    )
    def test_iterators_reject_api_cursors(self, method, params):
        # The iterator advances the cursor, so it is passed as an argument;
        # in params it would be sent twice from the second page on.
        core, stubber = _make_core()
        args = () if method == "list_buckets" else ("bucket",)
        with stubber, pytest.raises(TypeError):
            next(getattr(core, method)(*args, **params))
        stubber.assert_no_pending_responses()

    def test_list_buckets(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_buckets",
            {
                "Buckets": [
                    {
                        "Name": "a",
                        "CreationDate": MODIFIED,
                        "BucketRegion": "us-east-1",
                        "BucketArn": "arn:aws:s3:::a",
                    }
                ],
                "ContinuationToken": "t1",
            },
            {},
        )
        stubber.add_response(
            "list_buckets", {"Buckets": [{"Name": "b"}]}, {"ContinuationToken": "t1"}
        )
        with stubber:
            pages = list(core.list_buckets())
        stubber.assert_no_pending_responses()
        assert pages == [
            S3ListBucketsPage(
                buckets=(
                    S3Bucket(
                        "a",
                        creation_date=MODIFIED,
                        bucket_region="us-east-1",
                        bucket_arn="arn:aws:s3:::a",
                    ),
                ),
                continuation_token="t1",
            ),
            S3ListBucketsPage(buckets=(S3Bucket("b"),)),
        ]

    def test_list_multipart_uploads(self):
        core, stubber = _make_core()
        # No prefix is sent by default.
        stubber.add_response(
            "list_multipart_uploads",
            {
                "Bucket": "bucket",
                "Uploads": [
                    {"Key": "a", "UploadId": "u1", "Initiated": MODIFIED, "VersionId": "v1"}
                ],
                "IsTruncated": True,
                "NextKeyMarker": "a",
                "NextUploadIdMarker": "u1",
            },
            {"Bucket": "bucket", "RequestPayer": "requester"},
        )
        stubber.add_response(
            "list_multipart_uploads",
            {
                "Uploads": [
                    {"Key": "b", "UploadId": "u2"},
                    {"Key": "c", "UploadId": "u3", "VersionId": "v3"},
                ],
                "IsTruncated": False,
            },
            {
                "Bucket": "bucket",
                "RequestPayer": "requester",
                "KeyMarker": "a",
                "UploadIdMarker": "u1",
            },
        )
        with stubber:
            pages = list(core.list_multipart_uploads("bucket", RequestPayer="requester"))
        stubber.assert_no_pending_responses()
        assert [type(p) for p in pages] == [S3ListMultipartUploadsPage] * 2
        assert (
            pages[0].is_truncated,
            pages[0].next_key_marker,
            pages[0].next_upload_id_marker,
        ) == (
            True,
            "a",
            "u1",
        )
        # GH-1660: each upload keeps the VersionId of its own entry, and None
        # without one.
        assert [
            (u.bucket, u.key, u.upload_id, u.initiated, u.version_id)
            for p in pages
            for u in p.uploads
        ] == [
            ("bucket", "a", "u1", MODIFIED, "v1"),
            ("bucket", "b", "u2", None, None),
            ("bucket", "c", "u3", None, "v3"),
        ]

    @pytest.mark.parametrize("prefix", ["", "dir/"])
    def test_list_multipart_uploads_page_prefix(self, prefix):
        # A given prefix is sent, even an empty one.
        core, stubber = _make_core()
        stubber.add_response("list_multipart_uploads", {}, {"Bucket": "bucket", "Prefix": prefix})
        with stubber:
            assert core.list_multipart_uploads_page("bucket", prefix=prefix).uploads == ()
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("markers", [{}, {"NextUploadIdMarker": "u1"}])
    def test_list_multipart_uploads_stops_without_markers(self, markers):
        # A truncated page without a next key marker is the last one.
        core, stubber = _make_core()
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": True, **markers},
            {"Bucket": "bucket", "Prefix": "k"},
        )
        with stubber:
            assert len(list(core.list_multipart_uploads("bucket", prefix="k"))) == 1
        stubber.assert_no_pending_responses()

    def test_list_multipart_uploads_key_marker_only(self):
        # GH-1527: a directory bucket pages with NextKeyMarker alone, which
        # the next request sends without an upload ID marker.
        core, stubber = _make_core()
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": True, "NextKeyMarker": "a/1"},
            {"Bucket": "bucket--usw2-az1--x-s3", "Prefix": "a/"},
        )
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": False},
            {"Bucket": "bucket--usw2-az1--x-s3", "Prefix": "a/", "KeyMarker": "a/1"},
        )
        with stubber:
            pages = list(core.list_multipart_uploads("bucket--usw2-az1--x-s3", prefix="a/"))
        assert len(pages) == 2
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("given_to", "echoed", "decoded"),
        [
            (None, False, False),
            ("call", True, True),
            ("core", True, True),
            # A store that ignores the encoding returns the keys themselves.
            ("call", False, False),
        ],
    )
    def test_list_objects_page_decodes_keys(self, given_to, echoed, decoded):
        # GH-1529: with an explicit EncodingType="url", given to the call or in
        # the core's request_kwargs, botocore leaves the keys and prefixes
        # that S3 encoded, and the page holds them decoded when the response
        # echoes the encoding. Otherwise a key that looks encoded is kept.
        if given_to == "core":
            core, stubber = _make_core(request_kwargs={"EncodingType": "url"})
        else:
            core, stubber = _make_core()
        params = {"EncodingType": "url"} if given_to == "call" else {}
        stubber.add_response(
            "list_objects_v2",
            {
                "Contents": [{"Key": "d/a%20b%2B%25"}],
                "CommonPrefixes": [{"Prefix": "d/s+t/"}],
                "KeyCount": 2,
                **({"EncodingType": "url"} if echoed else {}),
            },
            {
                "Bucket": "bucket",
                "Prefix": "d/",
                "Delimiter": "/",
                **({"EncodingType": "url"} if given_to else {}),
            },
        )
        with stubber:
            page = core.list_objects_page("bucket", prefix="d/", delimiter="/", **params)
        expected = (["d/a b+%"], ["d/s t/"]) if decoded else (["d/a%20b%2B%25"], ["d/s+t/"])
        assert ([o.key for o in page.objects], [p.prefix for p in page.common_prefixes]) == (
            expected
        )

    def test_list_objects_page_leaves_botocore_decoding(self):
        # GH-1529: without an explicit EncodingType, botocore sets it, decodes
        # the response itself, and the page keeps what botocore returned:
        # the key "d/a%2Fb", sent as "d/a%252Fb", is not decoded twice.
        core, stubber = _make_core()
        stubber.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": "d/a%252Fb"}], "KeyCount": 1, "EncodingType": "url"},
            {"Bucket": "bucket", "Prefix": "d/"},
        )
        with stubber:
            page = core.list_objects_page("bucket", prefix="d/")
        assert [o.key for o in page.objects] == ["d/a%2Fb"]

    @pytest.mark.parametrize(
        ("bucket", "next_key_marker"),
        [
            # A general purpose bucket encodes the key of its marker.
            ("bucket", "a b+%"),
            # A directory bucket, or an access point of one, obfuscates its
            # marker, which is sent as given.
            ("b--usw2-az1--x-s3", "a%20b%2B%25"),
            ("ap--usw2-az1--xa-s3", "a%20b%2B%25"),
        ],
    )
    def test_list_multipart_uploads_decodes_keys(self, bucket, next_key_marker):
        # GH-1529: the keys of the uploads are decoded, and the next key marker
        # of a general purpose bucket.
        core, stubber = _make_core()
        stubber.add_response(
            "list_multipart_uploads",
            {
                "Uploads": [{"Key": "a%20b%2B%25", "UploadId": "u1"}],
                "CommonPrefixes": [{"Prefix": "s+t/"}],
                "IsTruncated": True,
                "NextKeyMarker": "a%20b%2B%25",
                "EncodingType": "url",
            },
            {"Bucket": bucket, "Delimiter": "/", "EncodingType": "url"},
        )
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": False},
            {
                "Bucket": bucket,
                "Delimiter": "/",
                "EncodingType": "url",
                "KeyMarker": next_key_marker,
            },
        )
        with stubber:
            pages = list(core.list_multipart_uploads(bucket, Delimiter="/", EncodingType="url"))
        stubber.assert_no_pending_responses()
        # The page holds the marker that the next request sends.
        assert pages[0].next_key_marker == next_key_marker
        assert [u.key for u in pages[0].uploads] == ["a b+%"]
        assert [c.prefix for c in pages[0].common_prefixes] == ["s t/"]

    @pytest.mark.parametrize("given_to", ["call", "core"])
    def test_list_object_versions_sends_decoded_key_marker(self, given_to):
        # GH-1527: with an explicit EncodingType="url", given to the call or
        # in the core's request_kwargs, S3 encodes the next key marker as it
        # encodes the keys, and botocore leaves it encoded; the next request
        # sends the key itself.
        if given_to == "core":
            core, stubber = _make_core(request_kwargs={"EncodingType": "url"})
            params = {}
        else:
            core, stubber = _make_core()
            params = {"EncodingType": "url"}
        stubber.add_response(
            "list_object_versions",
            {
                "Versions": [{"Key": "a%20b%2B%25", "VersionId": "v1"}],
                "DeleteMarkers": [{"Key": "c%2Bd", "VersionId": "m1"}],
                "CommonPrefixes": [{"Prefix": "s+t/"}],
                "IsTruncated": True,
                "NextKeyMarker": "a%20b%2B%25",
                "NextVersionIdMarker": "v1",
                "EncodingType": "url",
            },
            {"Bucket": "bucket", "Prefix": "", "Delimiter": "/", "EncodingType": "url"},
        )
        stubber.add_response(
            "list_object_versions",
            {"IsTruncated": False},
            {
                "Bucket": "bucket",
                "Prefix": "",
                "Delimiter": "/",
                "EncodingType": "url",
                "KeyMarker": "a b+%",
                "VersionIdMarker": "v1",
            },
        )
        with stubber:
            pages = list(core.list_object_versions("bucket", delimiter="/", **params))
        stubber.assert_no_pending_responses()
        # The page holds the marker that the next request sends.
        assert pages[0].next_key_marker == "a b+%"
        # GH-1529: the keys of the versions and delete markers are decoded too.
        assert [v.key for v in pages[0].versions] == ["a b+%"]
        assert [m.key for m in pages[0].delete_markers] == ["c+d"]
        assert [c.prefix for c in pages[0].common_prefixes] == ["s t/"]

    def test_list_multipart_uploads_from_markers(self):
        # The iterator starts at the given markers and then follows the pages.
        core, stubber = _make_core()
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": True, "NextKeyMarker": "m", "NextUploadIdMarker": "w"},
            {"Bucket": "bucket", "KeyMarker": "k", "UploadIdMarker": "u"},
        )
        stubber.add_response(
            "list_multipart_uploads",
            {"IsTruncated": False},
            {"Bucket": "bucket", "KeyMarker": "m", "UploadIdMarker": "w"},
        )
        with stubber:
            pages = list(
                core.list_multipart_uploads("bucket", key_marker="k", upload_id_marker="u")
            )
        stubber.assert_no_pending_responses()
        assert len(pages) == 2

    def test_delete_object(self):
        core, stubber = _make_core()
        stubber.add_response("delete_object", {}, {"Bucket": "bucket", "Key": "key"})
        # A versioned bucket creates a delete marker for a path without a
        # version.
        stubber.add_response(
            "delete_object",
            {"VersionId": "m1", "DeleteMarker": True},
            {"Bucket": "bucket", "Key": "key"},
        )
        stubber.add_response(
            "delete_object",
            {"VersionId": "v1", "DeleteMarker": False},
            {
                "Bucket": "bucket",
                "Key": "key",
                "VersionId": "v1",
                "BypassGovernanceRetention": True,
            },
        )
        with stubber:
            # GH-1383: the version that the request created or deleted.
            unversioned = core.delete_object(S3Path("bucket", "key"))
            marker = core.delete_object(S3Path("bucket", "key"))
            deleted = core.delete_object(
                S3Path("bucket", "key", "v1"), BypassGovernanceRetention=True
            )
        stubber.assert_no_pending_responses()
        assert type(unversioned) is S3DeleteObject
        assert (unversioned.version_id, unversioned.delete_marker) == (None, False)
        assert (marker.version_id, marker.delete_marker) == ("m1", True)
        assert (deleted.version_id, deleted.delete_marker) == ("v1", False)

    def test_delete_objects(self):
        core, stubber = _make_core()
        stubber.add_response(
            "delete_objects",
            {
                "Deleted": [{"Key": "a", "DeleteMarker": True, "DeleteMarkerVersionId": "m1"}],
                "Errors": [
                    {"Key": "b", "VersionId": "v1", "Code": "AccessDenied", "Message": "Denied"}
                ],
            },
            {
                "Bucket": "bucket",
                "Delete": {
                    "Objects": [{"Key": "a"}, {"Key": "b", "VersionId": "v1"}],
                    "Quiet": False,
                },
                "ExpectedBucketOwner": "111122223333",
            },
        )
        batch = S3DeleteBatch(
            "bucket", (S3Path("bucket", "a"), S3Path("bucket", "b", "v1")), quiet=False
        )
        with stubber:
            result = core.delete_objects(batch, ExpectedBucketOwner="111122223333")
        # A 200 response with errors is a result, not an exception. GH-1527:
        # the deleted objects keep their delete marker fields.
        assert result == S3DeleteResult(
            "bucket",
            deleted_objects=(S3DeletedObject(S3Path("bucket", "a"), True, "m1"),),
            errors=(S3DeleteError(S3Path("bucket", "b", "v1"), "AccessDenied", "Denied"),),
        )

    def test_delete_objects_etags(self):
        # GH-1521: an object with an ETag is deleted on that condition.
        core, stubber = _make_core()
        stubber.add_response(
            "delete_objects",
            {},
            {
                "Bucket": "bucket",
                "Delete": {
                    "Objects": [
                        {"Key": "a", "ETag": '"e"'},
                        {"Key": "b", "VersionId": "v1"},
                        # An empty ETag is sent as given, for S3 to judge.
                        {"Key": "c", "ETag": ""},
                    ],
                    "Quiet": True,
                },
            },
        )
        batch = S3DeleteBatch(
            "bucket",
            (S3Path("bucket", "a"), S3Path("bucket", "b", "v1"), S3Path("bucket", "c")),
            etags=('"e"', None, ""),
        )
        with stubber:
            core.delete_objects(batch)
        stubber.assert_no_pending_responses()

    def test_delete_objects_quiet(self):
        core, stubber = _make_core()
        stubber.add_response(
            "delete_objects",
            {},
            {"Bucket": "bucket", "Delete": {"Objects": [{"Key": "a"}], "Quiet": True}},
        )
        with stubber:
            result = core.delete_objects(S3DeleteBatch("bucket", (S3Path("bucket", "a"),)))
        assert result == S3DeleteResult("bucket")

    def test_create_multipart_upload(self):
        core, stubber = _make_core()
        stubber.add_response(
            "create_multipart_upload",
            {"Bucket": "bucket", "Key": "key", "UploadId": "u"},
            {"Bucket": "bucket", "Key": "key", "ContentType": "text/csv"},
        )
        with stubber:
            upload = core.create_multipart_upload(S3Path("bucket", "key"), ContentType="text/csv")
        assert upload.upload_id == "u"

    @pytest.mark.parametrize(
        "bucket", ["myap-abc123-s3alias", "arn:aws:s3:us-east-1:123456789012:accesspoint/myap"]
    )
    def test_multipart_upload_preserves_access_point_identity(self, bucket):
        core, stubber = _make_core()
        identity = {"Bucket": bucket, "Key": "key", "UploadId": "u"}
        checksum = {"ChecksumAlgorithm": "SHA256", "ChecksumType": "COMPOSITE"}
        first = {"ETag": '"first"', "ChecksumSHA256": "sha1"}
        copied = {"ETag": '"copy"', "ChecksumSHA256": "sha2"}
        stubber.add_response(
            "create_multipart_upload",
            {"Bucket": "underlying-bucket", "Key": "key", "UploadId": "u", **checksum},
            {"Bucket": bucket, "Key": "key", **checksum},
        )
        stubber.add_response(
            "upload_part",
            first,
            {**identity, "PartNumber": 1, "Body": b"data", "ChecksumAlgorithm": "SHA256"},
        )
        stubber.add_response(
            "upload_part_copy",
            {"CopyPartResult": copied},
            {**identity, "PartNumber": 2, "CopySource": {"Bucket": "source", "Key": "object"}},
        )
        stubber.add_response(
            "complete_multipart_upload",
            {"ETag": '"done"'},
            {
                **identity,
                "ChecksumType": "COMPOSITE",
                "MultipartUpload": {
                    "Parts": [{**first, "PartNumber": 1}, {**copied, "PartNumber": 2}]
                },
            },
        )
        stubber.add_client_error(
            "abort_multipart_upload",
            service_error_code="NoSuchUpload",
            http_status_code=404,
            expected_params=identity,
        )
        with stubber:
            upload = core.create_multipart_upload(S3Path(bucket, "key"), **checksum)
            assert (upload.bucket, upload.key, upload.upload_id) == (bucket, "key", "u")
            parts = [
                core.upload_part(upload, 1, b"data"),
                core.upload_part_copy(upload, 2, S3Path("source", "object")),
            ]
            core.complete_multipart_upload(upload, parts)
            with pytest.raises(FileNotFoundError):
                core.abort_multipart_upload(upload)
        stubber.assert_no_pending_responses()

    def test_upload_part_copy(self):
        core, stubber = _make_core()
        stubber.add_response(
            "upload_part_copy",
            {"CopyPartResult": {"ETag": '"p2"'}, "CopySourceVersionId": "v1", "VersionId": "dst-v"},
            {
                "Bucket": "bucket",
                "Key": "dst",
                "CopySource": {"Bucket": "src-bucket", "Key": "src", "VersionId": "v1"},
                "UploadId": "u",
                "PartNumber": 2,
                "CopySourceRange": "bytes=10-19",
                "CopySourceIfMatch": '"src"',
            },
        )
        # Without a range, the whole source is copied.
        stubber.add_response(
            "upload_part_copy",
            {"CopyPartResult": {"ETag": '"p1"'}},
            {
                "Bucket": "bucket",
                "Key": "dst",
                "CopySource": {"Bucket": "bucket", "Key": "dst"},
                "UploadId": "u",
                "PartNumber": 1,
            },
        )
        with stubber:
            part = core.upload_part_copy(
                S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "u"}),
                2,
                S3Path("src-bucket", "src", "v1"),
                range_=(10, 20),
                CopySourceIfMatch='"src"',
            )
            whole = core.upload_part_copy(
                S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "u"}),
                1,
                S3Path("bucket", "dst"),
            )
        stubber.assert_no_pending_responses()
        # GH-1660: the VersionId of the destination is outside CopyPartResult
        # and apart from the CopySourceVersionId of the source; a part without
        # one has None.
        assert (part.part_number, part.etag) == (2, '"p2"')
        assert (part.copy_source_version_id, part.version_id) == ("v1", "dst-v")
        assert (whole.part_number, whole.etag, whole.version_id) == (1, '"p1"', None)

    def test_complete_multipart_upload(self):
        core, stubber = _make_core()
        stubber.add_response(
            "complete_multipart_upload",
            {"ETag": '"dst"', "VersionId": "v-dst"},
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "MultipartUpload": {
                    "Parts": [{"ETag": '"e1"', "PartNumber": 1}, {"ETag": '"e2"', "PartNumber": 2}]
                },
                "RequestPayer": "requester",
            },
        )
        parts = [S3MultipartUploadPart(n, {"ETag": f'"e{n}"'}) for n in (1, 2)]
        with stubber:
            completed = core.complete_multipart_upload(
                S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"}),
                parts,
                RequestPayer="requester",
            )
        assert (completed.etag, completed.version_id) == ('"dst"', "v-dst")

    def test_payload_request_kwargs(self):
        # GH-1436: request_kwargs that describe a payload describe the whole
        # object that they were given for, so they reach PutObject and the
        # completion of a full-object upload, and not the parts or a tagging
        # request, whose payloads differ; a parameter of a request is sent.
        defaults = {
            "ContentMD5": "whole==",
            "ChecksumCRC32": "AAAAAA==",
            "RequestPayer": "requester",
        }
        core, stubber = _make_core(request_kwargs=defaults)
        stubber.add_response(
            "put_object",
            {},
            {"Bucket": "bucket", "Key": "key", "Body": b"x", **defaults},
        )
        stubber.add_response(
            "put_object",
            {},
            {"Bucket": "bucket", "Key": "key", "Body": b"y", "RequestPayer": "requester"},
        )
        stubber.add_response(
            "upload_part",
            {"ETag": '"e1"'},
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "PartNumber": 1,
                "Body": b"x",
                "ContentMD5": "part==",
                "RequestPayer": "requester",
            },
        )
        stubber.add_response(
            "put_object_tagging",
            {},
            {
                "Bucket": "bucket",
                "Key": "key",
                "Tagging": {"TagSet": [{"Key": "t", "Value": "1"}]},
                "RequestPayer": "requester",
            },
        )
        part = {"ETag": '"e1"', "PartNumber": 1, "ChecksumCRC32": "AAAAAQ=="}
        for checksum_type, checksum in [
            ("FULL_OBJECT", {"ChecksumCRC32": "AAAAAA=="}),
            ("COMPOSITE", {}),
        ]:
            stubber.add_response(
                "complete_multipart_upload",
                {},
                {
                    "Bucket": "bucket",
                    "Key": "key",
                    "UploadId": "u",
                    "MultipartUpload": {"Parts": [part]},
                    "ChecksumType": checksum_type,
                    "RequestPayer": "requester",
                    **checksum,
                },
            )
        with stubber:
            core.put_object(S3Path("bucket", "key"), b"x")
            # call() itself adds none of them, also to a PutObject.
            core.call(core.client.put_object, Bucket="bucket", Key="key", Body=b"y")
            upload = S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"})
            core.upload_part(upload, 1, b"x", ContentMD5="part==")
            core.put_object_tagging(S3Path("bucket", "key"), {"t": "1"})
            for checksum_type in ("FULL_OBJECT", "COMPOSITE"):
                core.complete_multipart_upload(
                    S3MultipartUpload(
                        {
                            "Bucket": "bucket",
                            "Key": "key",
                            "UploadId": "u",
                            "ChecksumAlgorithm": "CRC32",
                            "ChecksumType": checksum_type,
                        }
                    ),
                    [S3MultipartUploadPart(1, part)],
                )
        stubber.assert_no_pending_responses()

    def test_access_control_request_kwargs(self):
        # GH-1436: a bucket and an ACL request take their access control from
        # the call, without the ACL and the grants of request_kwargs, which
        # S3 rejects with a canned ACL; the other request_kwargs are sent, and
        # a CreateBucketConfiguration of request_kwargs gets the region.
        core, stubber = _make_core(
            region_name="eu-west-1",
            request_kwargs={
                "ACL": "bucket-owner-full-control",
                "GrantRead": "id=abc",
                "ExpectedBucketOwner": "111122223333",
                "ObjectOwnership": "BucketOwnerEnforced",
                "CreateBucketConfiguration": {"Tags": [{"Key": "t", "Value": "1"}]},
            },
        )
        stubber.add_response(
            "create_bucket",
            {},
            {
                "Bucket": "bucket",
                "ObjectOwnership": "BucketOwnerEnforced",
                "CreateBucketConfiguration": {
                    "Tags": [{"Key": "t", "Value": "1"}],
                    "LocationConstraint": "eu-west-1",
                },
            },
        )
        stubber.add_response(
            "put_object_acl",
            {},
            {
                "Bucket": "bucket",
                "Key": "key",
                "ACL": "private",
                "ExpectedBucketOwner": "111122223333",
            },
        )
        stubber.add_response(
            "put_bucket_acl",
            {},
            {"Bucket": "bucket", "ACL": "private", "ExpectedBucketOwner": "111122223333"},
        )
        with stubber:
            core.create_bucket("bucket")
            core.put_object_acl(S3Path("bucket", "key"), "private")
            core.put_bucket_acl("bucket", "private")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize("configuration", [None, {}])
    def test_create_bucket_empty_configuration_request_kwargs(self, configuration):
        # GH-1436: an empty or None configuration of request_kwargs is not
        # sent, as with one passed to the call.
        core, stubber = _make_core(request_kwargs={"CreateBucketConfiguration": configuration})
        stubber.add_response("create_bucket", {}, {"Bucket": "bucket"})
        with stubber:
            core.create_bucket("bucket")
        stubber.assert_no_pending_responses()

    def test_plan_multipart_copy_fits_single_request_request_kwargs(self):
        # GH-1436: the plan of a copy that fits in one CopyObject request also
        # gives the defaults of its request.
        core, stubber = _make_core(request_kwargs={"RequestPayer": "requester"})
        stubber.add_response(
            "head_object",
            {"ContentLength": 1},
            {"Bucket": "bucket", "Key": "src", "RequestPayer": "requester"},
        )
        with stubber:
            plan = core.plan_multipart_copy(S3Path("bucket", "src"), S3Path("bucket", "dst"))
        assert plan.fits_single_request
        assert plan.request_kwargs == {"RequestPayer": "requester"}

    def test_abort_multipart_upload(self):
        core, stubber = _make_core()
        stubber.add_response(
            "abort_multipart_upload",
            {},
            {"Bucket": "bucket", "Key": "key", "UploadId": "u", "RequestPayer": "requester"},
        )
        # Unlike the callers that log a failed abort, the core raises it.
        stubber.add_client_error(
            "abort_multipart_upload", service_error_code="NoSuchUpload", http_status_code=404
        )
        with stubber:
            core.abort_multipart_upload(
                S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"}),
                RequestPayer="requester",
            )
            with pytest.raises(FileNotFoundError):
                core.abort_multipart_upload(
                    S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"})
                )

    def test_abort_multipart_upload_in_stopped_scope(self):
        # GH-1203: an abort cleans up, so a stop scope of the caller, such as
        # that of a cancelled AioS3FileSystem call, does not stop its retries.
        core, _ = _make_core()
        operation = ThrottledOperation(failures=1, operation_name="AbortMultipartUpload")
        core.call = retried(operation, RetryConfig(attempt=3, multiplier=0))
        stop = threading.Event()
        stop.set()
        with stop_retries_on(stop):
            core.abort_multipart_upload(
                S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"})
            )
        assert operation.calls == 2

    @pytest.mark.parametrize(
        ("method", "args", "missing"),
        [
            # GH-1529: botocore does not check an empty UploadId, while it
            # reports a missing bucket or key itself.
            ("upload_part", (1, b"data"), "UploadId"),
            ("upload_part_copy", (1, S3Path("source", "key")), "UploadId"),
            ("complete_multipart_upload", ([],), "UploadId"),
            ("abort_multipart_upload", (), "UploadId"),
        ],
        ids=[
            "upload_part-UploadId",
            "upload_part_copy-UploadId",
            "complete_multipart_upload-UploadId",
            "abort_multipart_upload-UploadId",
        ],
    )
    def test_multipart_upload_requires_identity(self, method, args, missing):
        core, stubber = _make_core()
        # An empty upload ID, which botocore would send.
        response = {"Bucket": "bucket", "Key": "key", "UploadId": "u", missing: ""}
        upload = S3MultipartUpload(response)
        # Rejected before a request: the stub has no response to send.
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            getattr(core, method)(upload, *args)

    def test_upload_part_uses_creation_algorithm_and_identity(self):
        core, stubber = _make_core()
        upload = S3MultipartUpload(
            {"Bucket": "bucket", "Key": "key", "UploadId": "u", "ChecksumAlgorithm": "SHA256"}
        )
        stubber.add_response(
            "upload_part",
            {"ETag": '"part"', "ChecksumSHA256": "sha"},
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "PartNumber": 1,
                "Body": b"data",
                "ChecksumAlgorithm": "SHA256",
                "ChecksumSHA256": "c2hh",
                "SSECustomerAlgorithm": "AES256",
            },
        )
        with stubber:
            # The algorithm of the upload replaces a parameter, such as an
            # inherited one, and the other parameters, such as the checksum
            # of the part, are sent.
            part = core.upload_part(
                upload,
                1,
                b"data",
                ChecksumAlgorithm="CRC32",
                ChecksumSHA256="c2hh",
                SSECustomerAlgorithm="AES256",
            )
        stubber.assert_no_pending_responses()
        assert (part.part_number, part.etag) == (1, '"part"')
        assert part.to_api_repr("SHA256")["ChecksumSHA256"] == "sha"

    @pytest.mark.parametrize(
        ("size", "block_size", "ranges"),
        [
            # GH-1338: an empty object has no ranges.
            (0, 5 * 2**20, []),
            # A single range.
            (5 * 2**20, 5 * 2**20, [(0, 5 * 2**20)]),
            # The size is an exact multiple of the block size.
            (10 * 2**30, 5 * 2**30, [(0, 5 * 2**30), (5 * 2**30, 10 * 2**30)]),
            # A last range of the minimum part size is kept.
            (
                5 * 2**30 + 5 * 2**20,
                5 * 2**30,
                [(0, 5 * 2**30), (5 * 2**30, 5 * 2**30 + 5 * 2**20)],
            ),
            # GH-951: a last range shorter than the minimum part size is
            # merged into the previous one,
            (15 * 2**20 - 1, 5 * 2**20, [(0, 5 * 2**20), (5 * 2**20, 15 * 2**20 - 1)]),
            # which is split in half if it exceeds the maximum part size.
            (
                5 * 2**30 + 2**20,
                5 * 2**30,
                [(0, 5 * 2**29 + 2**19), (5 * 2**29 + 2**19, 5 * 2**30 + 2**20)],
            ),
        ],
    )
    def test_part_ranges(self, size, block_size, ranges):
        core, _ = _make_core()
        assert core.part_ranges(size, block_size) == ranges

    @pytest.mark.parametrize(
        ("size", "num_ranges"),
        [
            # The block size splits the object into the maximum number of parts.
            (10_000 * 5 * 2**20, 10_000),
            # GH-953: a larger object is split by a larger size instead of
            # into more parts than the maximum,
            (10_000 * 5 * 2**20 + 1, 9_999),
            (50 * 2**30, 10_000),
            # including the maximum object size.
            (5 * 2**40, 10_000),
        ],
    )
    def test_part_ranges_max_parts(self, size, num_ranges):
        core, _ = _make_core()
        ranges = core.part_ranges(size, 5 * 2**20)

        assert len(ranges) == num_ranges
        assert ranges[0][0] == 0
        assert ranges[-1][1] == size
        assert all(end == start for (_, end), (start, _) in pairwise(ranges))
        assert all(
            core.MULTIPART_UPLOAD_MIN_PART_SIZE
            <= end - start
            <= core.MULTIPART_UPLOAD_MAX_PART_SIZE
            for start, end in ranges
        )

    @pytest.mark.parametrize(
        ("size", "block_size", "min_block_size"),
        [
            # The data fits in the maximum number of parts.
            (12, 4, None),
            # GH-953: more data is rejected with the minimum block size,
            (13, 4, 5),
            # which is at least the minimum part size.
            (5, 1, 4),
        ],
    )
    def test_check_multipart_upload_size(self, size, block_size, min_block_size):
        core, _ = _make_core()
        core.MULTIPART_UPLOAD_MIN_PART_SIZE = 4
        core.MULTIPART_UPLOAD_MAX_PARTS = 3

        if min_block_size is None:
            core.check_multipart_upload_size(size, block_size)
        else:
            message = (
                f"Cannot upload {size} bytes in 3 parts with a block size of {block_size} "
                f"bytes. Use a block size of at least {min_block_size} bytes."
            )
            with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
                core.check_multipart_upload_size(size, block_size)

    def test_copy_object(self):
        core, stubber = _make_core()
        response = {
            "VersionId": "v-dst",
            "CopySourceVersionId": "v1",
            "CopyObjectResult": {"ETag": '"e"', "LastModified": MODIFIED},
        }
        stubber.add_response(
            "copy_object",
            response,
            {
                "CopySource": {"Bucket": "src-bucket", "Key": "src", "VersionId": "v1"},
                "Bucket": "bucket",
                "Key": "dst",
                "MetadataDirective": "REPLACE",
            },
        )
        stubber.add_response(
            "copy_object",
            {},
            {"CopySource": {"Bucket": "bucket", "Key": "src"}, "Bucket": "bucket", "Key": "dst"},
        )
        with stubber:
            copied = core.copy_object(
                S3Path("src-bucket", "src", "v1"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
            )
            core.copy_object(S3Path("bucket", "src"), S3Path("bucket", "dst"))
        stubber.assert_no_pending_responses()
        # GH-1383: the result of the copy.
        assert type(copied) is S3CopyObject
        assert (
            copied.version_id,
            copied.copy_source_version_id,
            copied.etag,
            copied.last_modified,
        ) == ("v-dst", "v1", '"e"', MODIFIED)

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            ("copy_object", (S3Path("bucket"), S3Path("bucket", "dst"))),
            ("copy_object", (S3Path("bucket", "src"), S3Path("bucket"))),
            (
                "copy_object",
                (S3Path("bucket", "src"), S3Path("bucket", "dst", "v1")),
            ),
            ("plan_multipart_copy", (S3Path("bucket"), S3Path("bucket", "dst"))),
            ("plan_multipart_copy", (S3Path("bucket", "src"), S3Path("bucket"))),
            (
                "plan_multipart_copy",
                (S3Path("bucket", "src"), S3Path("bucket", "dst", "v1")),
            ),
            ("list_object_annotations", (S3Path("bucket"),)),
            (
                "copy_object_annotation",
                ("a", S3Path("bucket"), S3Path("bucket", "dst"), None, None),
            ),
            (
                "copy_object_annotation",
                ("a", S3Path("bucket", "src"), S3Path("bucket"), None, None),
            ),
        ],
        ids=[
            "copy_object-args0-has no key",
            "copy_object-args1-has no key",
            "copy_object-args2-Cannot write to a version",
            "plan_multipart_copy-args3-has no key",
            "plan_multipart_copy-args4-has no key",
            "plan_multipart_copy-args5-Cannot write to a version",
            "list_object_annotations-args6-has no key",
            "copy_object_annotation-args7-has no key",
            "copy_object_annotation-args8-has no key",
        ],
    )
    def test_copy_rejects_paths(self, method, args):
        core, stubber = _make_core()
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            getattr(core, method)(*args)

    @staticmethod
    def _stub_head(stubber, response, version_id=None, **params):
        expected = {"Bucket": "bucket", "Key": "src", **params}
        if version_id:
            expected.update({"VersionId": version_id})
        stubber.add_response("head_object", response, expected)

    def test_plan_multipart_copy(self):
        # The source is read as CopyObject would read it: the version that
        # HeadObject reports is pinned, its metadata and tags replace those of
        # the parameters, and its annotations are listed on every page. The
        # source's expected owner reaches the reads under their own names.
        core, stubber = _make_core()
        size = MULTIPART_COPY_SIZE
        source_params = {"RequestPayer": "requester", "ExpectedBucketOwner": "222222222222"}
        self._stub_head(
            stubber,
            {
                "ContentLength": size,
                "ContentType": "text/csv",
                "Metadata": {"owner": "etl"},
                "VersionId": "v-src",
            },
            # GH-1521: the source condition reaches HeadObject, so that the
            # plan reads the object that the parts copy.
            IfMatch='"src"',
            **source_params,
        )
        source = {"Bucket": "bucket", "Key": "src", "VersionId": "v-src", **source_params}
        stubber.add_response("get_object_tagging", {"TagSet": [{"Key": "t", "Value": "1"}]}, source)
        stubber.add_response(
            "list_object_annotations",
            {
                "Annotations": [{"AnnotationName": "a1", "LastModified": MODIFIED, "Size": 1}],
                "NextContinuationToken": "next",
            },
            source,
        )
        stubber.add_response(
            "list_object_annotations",
            {"Annotations": [{"AnnotationName": "a2", "LastModified": MODIFIED, "Size": 1}]},
            {**source, "ContinuationToken": "next"},
        )
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MULTIPART_COPY_BLOCK_SIZE,
                **MULTIPART_COPY_KWARGS,
            )
        stubber.assert_no_pending_responses()

        destination_params = {"RequestPayer": "requester", "ExpectedBucketOwner": "111111111111"}
        assert plan == S3MultipartCopyPlan(
            source=S3Path("bucket", "src", "v-src"),
            destination=S3Path("bucket", "dst"),
            size=size,
            ranges=((0, MULTIPART_COPY_BLOCK_SIZE), (MULTIPART_COPY_BLOCK_SIZE, size)),
            create_params={
                **destination_params,
                "ContentType": "text/csv",
                "Metadata": {"owner": "etl"},
                "Tagging": "t=1",
                "StorageClass": "STANDARD_IA",
            },
            part_params={
                **destination_params,
                "ExpectedSourceBucketOwner": "222222222222",
                "CopySourceIfMatch": '"src"',
            },
            complete_params=destination_params,
            abort_params=destination_params,
            annotations=("a1", "a2"),
        )

    @pytest.mark.parametrize(
        ("version_id", "head_version_id", "expected"),
        [
            # The version that HeadObject reports is pinned,
            (None, "v1", "v1"),
            # except a "null" version, which a write can replace,
            (None, "null", None),
            # and a version given with the path is kept.
            ("null", "null", "null"),
            ("v0", "v0", "v0"),
        ],
    )
    @pytest.mark.parametrize("size", [0, S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1])
    def test_plan_multipart_copy_source_version(self, version_id, head_version_id, expected, size):
        # GH-1522: a source that has no version to pin is copied on the
        # condition of the ETag that HeadObject reported, so that a source
        # replaced during the copy fails it instead of mixing two objects.
        core, stubber = _make_core()
        self._stub_head(
            stubber,
            {"ContentLength": size, "VersionId": head_version_id, "ETag": '"e"'},
            version_id,
        )
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src", version_id),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        stubber.assert_no_pending_responses()
        assert plan.source == S3Path("bucket", "src", expected)
        assert plan.fits_single_request is (size == 0)
        pinned = expected not in (None, "null")
        assert plan.part_params == ({} if size == 0 or pinned else {"CopySourceIfMatch": '"e"'})

    @pytest.mark.parametrize("given_by", ["params", "request_kwargs"])
    @pytest.mark.parametrize(
        ("condition", "added"),
        [
            ({"CopySourceIfMatch": '"e"'}, {}),
            # GH-1521: HeadObject checks CopySourceIfUnmodifiedSince, so the
            # parts are bound to the object that it read as well.
            ({"CopySourceIfUnmodifiedSince": MODIFIED}, {"CopySourceIfMatch": '"e"'}),
            ({"CopySourceIfNoneMatch": '"other"'}, {"CopySourceIfMatch": '"e"'}),
            ({"CopySourceIfModifiedSince": MODIFIED}, {"CopySourceIfMatch": '"e"'}),
        ],
    )
    def test_plan_multipart_copy_source_condition(self, condition, added, given_by):
        # GH-1522: a condition given for the source, with the copy or as a
        # default of the core, is sent as given, with the ETag condition of an
        # unversioned source unless one is given.
        core, stubber = _make_core(
            request_kwargs=condition if given_by == "request_kwargs" else None
        )
        # GH-1521: HeadObject checks the conditions that S3 evaluates on the
        # object of the parts.
        self._stub_head(
            stubber,
            {"ContentLength": core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1, "ETag": '"e"'},
            **{
                name: condition[f"CopySource{name}"]
                for name in ("IfMatch", "IfUnmodifiedSince")
                if f"CopySource{name}" in condition
            },
        )
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
                **(condition if given_by == "params" else {}),
            )
        stubber.assert_no_pending_responses()
        assert plan.part_params == {**(condition if given_by == "params" else {}), **added}
        # A condition of the core reaches the parts through the requests of
        # the plan's core.
        assert plan.request_kwargs == (condition if given_by == "request_kwargs" else {})

    @pytest.mark.parametrize("size", [0, S3Core.MULTIPART_UPLOAD_MAX_PART_SIZE])
    def test_plan_multipart_copy_fits_single_request(self, size):
        # GH-973: a source that fits in a single CopyObject request, such as
        # one whose cached size was stale, is not read any further.
        core, stubber = _make_core()
        self._stub_head(stubber, {"ContentLength": size}, RequestPayer="requester")
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"), S3Path("bucket", "dst"), RequestPayer="requester"
            )
        stubber.assert_no_pending_responses()
        assert plan == S3MultipartCopyPlan(
            source=S3Path("bucket", "src"),
            destination=S3Path("bucket", "dst"),
            size=size,
            fits_single_request=True,
        )
        assert plan.source_metadata.path == S3Path("bucket", "src")
        assert plan.source_metadata.content_length == size

    def test_plan_multipart_copy_without_size(self):
        core, stubber = _make_core()
        self._stub_head(stubber, {})
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            core.plan_multipart_copy(S3Path("bucket", "src"), S3Path("bucket", "dst"))
        # The size is missing from the HeadObject response that was read.
        stubber.assert_no_pending_responses()

    def test_plan_multipart_copy_request_kwargs_sse_c(self):
        # GH-1372: a source whose customer-provided key comes from the
        # request_kwargs has no annotations to list, as with one given to
        # the copy, so ListObjectAnnotations is not sent.
        core, stubber = _make_core(
            request_kwargs={
                "CopySourceSSECustomerAlgorithm": "AES256",
                "CopySourceSSECustomerKey": "k" * 32,
            }
        )
        # GH-1528: the source is read with that key, under the names of the
        # requests that read it, as with one given to the copy.
        stubber.add_response(
            "head_object",
            {"ContentLength": MULTIPART_COPY_SIZE},
            {
                "Bucket": "bucket",
                "Key": "src",
                "SSECustomerAlgorithm": "AES256",
                "SSECustomerKey": "k" * 32,
            },
        )
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                MULTIPART_COPY_BLOCK_SIZE,
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
            )
        stubber.assert_no_pending_responses()
        assert plan.annotations == ()

    @pytest.mark.parametrize(
        ("request_kwargs", "create_params", "defaults", "reads"),
        [
            # Under the COPY directives, the metadata and the tags of the
            # source replace those of the request_kwargs, which the plan's
            # requests do not get; the destination's owner is not the
            # source's.
            (
                {
                    "ExpectedBucketOwner": "111111111111",
                    "Tagging": "tier=hot",
                    "CacheControl": "max-age=60",
                },
                {"ContentType": "text/plain", "Metadata": {}},
                {"ExpectedBucketOwner": "111111111111"},
                ["head_object", "get_object_tagging", "list_object_annotations"],
            ),
            # The directives of the request_kwargs apply, as with CopyObject.
            (
                {
                    "MetadataDirective": "REPLACE",
                    "TaggingDirective": "REPLACE",
                    "AnnotationDirective": "EXCLUDE",
                    "ContentType": "text/csv",
                },
                {},
                {
                    "MetadataDirective": "REPLACE",
                    "TaggingDirective": "REPLACE",
                    "AnnotationDirective": "EXCLUDE",
                    "ContentType": "text/csv",
                },
                ["head_object"],
            ),
        ],
        ids=["copy", "replace"],
    )
    def test_plan_multipart_copy_request_kwargs(
        self, request_kwargs, create_params, defaults, reads
    ):
        # GH-1436: the plan resolves the request_kwargs with the parameters
        # of the copy, as CopyObject would receive them.
        core, stubber = _make_core(request_kwargs=request_kwargs)
        source = {"Bucket": "bucket", "Key": "src"}
        stubber.add_response(
            "head_object",
            {"ContentLength": MULTIPART_COPY_SIZE, "ContentType": "text/plain", "ETag": '"e"'},
            source,
        )
        if "get_object_tagging" in reads:
            stubber.add_response("get_object_tagging", {"TagSet": []}, source)
        if "list_object_annotations" in reads:
            stubber.add_response("list_object_annotations", {"Annotations": []}, source)
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"), S3Path("bucket", "dst"), MULTIPART_COPY_BLOCK_SIZE
            )
        stubber.assert_no_pending_responses()
        assert plan.create_params == create_params
        assert plan.request_kwargs == defaults

    def test_plan_multipart_copy_unknown_parameter(self):
        # A parameter that CopyObject does not accept is passed on to
        # CreateMultipartUpload, so that botocore still rejects it.
        core, stubber = _make_core()
        self._stub_head(stubber, {"ContentLength": core.MULTIPART_UPLOAD_MAX_PART_SIZE + 1})
        with stubber:
            plan = core.plan_multipart_copy(
                S3Path("bucket", "src"),
                S3Path("bucket", "dst"),
                ContentTyp="text/csv",
                MetadataDirective="REPLACE",
                TaggingDirective="REPLACE",
                AnnotationDirective="EXCLUDE",
            )
        assert plan.create_params == {"ContentTyp": "text/csv"}
        assert plan.part_params == {}
        with pytest.raises(botocore.exceptions.ParamValidationError, match="ContentTyp"):
            core.client.create_multipart_upload(Bucket="bucket", Key="dst", **plan.create_params)

    def test_list_object_annotations_from_a_token(self):
        # GH-1529: the method returns the names of all pages, so a start token
        # is refused, as the other iterators refuse theirs.
        core, stubber = _make_core()
        with stubber, pytest.raises(TypeError):
            core.list_object_annotations(S3Path("bucket", "key"), ContinuationToken="t0")

    def test_list_object_annotations(self):
        core, stubber = _make_core()
        stubber.add_response(
            "list_object_annotations",
            {
                "Annotations": [{"AnnotationName": "a1", "LastModified": MODIFIED, "Size": 1}],
                "NextContinuationToken": "next",
            },
            {"Bucket": "bucket", "Key": "key", "VersionId": "v1", "RequestPayer": "requester"},
        )
        stubber.add_response(
            "list_object_annotations",
            {},
            {
                "Bucket": "bucket",
                "Key": "key",
                "VersionId": "v1",
                "RequestPayer": "requester",
                "ContinuationToken": "next",
            },
        )
        with stubber:
            names = core.list_object_annotations(
                S3Path("bucket", "key", "v1"), RequestPayer="requester"
            )
        stubber.assert_no_pending_responses()
        assert names == ["a1"]

    def test_copy_object_annotation(self):
        # The source is read with the source's parameters of the copy, and
        # the annotation is written to the version and the ETag that the copy
        # wrote, with the parameters that PutObjectAnnotation accepts.
        core, stubber = _make_core()
        payload = io.BytesIO(b"payload")
        stubber.add_response(
            "get_object_annotation",
            {"AnnotationPayload": StreamingBody(payload, 7)},
            {
                "Bucket": "bucket",
                "Key": "src",
                "VersionId": "v-src",
                "AnnotationName": "a1",
                "RequestPayer": "requester",
                "ExpectedBucketOwner": "222222222222",
            },
        )
        stubber.add_response(
            "put_object_annotation",
            {},
            {
                "Bucket": "bucket",
                "Key": "dst",
                "AnnotationName": "a1",
                "AnnotationPayload": b"payload",
                "VersionId": "v-dst",
                "ObjectIfMatch": '"dst"',
                "RequestPayer": "requester",
                "ExpectedBucketOwner": "111111111111",
            },
        )
        with stubber:
            core.copy_object_annotation(
                "a1",
                S3Path("bucket", "src", "v-src"),
                S3Path("bucket", "dst"),
                "v-dst",
                '"dst"',
                RequestPayer="requester",
                ExpectedBucketOwner="111111111111",
                ExpectedSourceBucketOwner="222222222222",
                ContentType="text/csv",
            )
        stubber.assert_no_pending_responses()
        assert payload.closed

    @pytest.mark.parametrize(
        ("params", "source_owner"),
        # The copy's own source owner takes precedence over the core's.
        [({}, "222222222222"), ({"ExpectedSourceBucketOwner": "333333333333"}, "333333333333")],
        ids=["request_kwargs", "params_win"],
    )
    def test_copy_object_annotation_request_kwargs(self, params, source_owner):
        # GH-1528: the source is read with the copy-source parameters of the
        # request_kwargs, under the names of the read, ahead of the
        # destination's own.
        core, stubber = _make_core(
            request_kwargs={
                "ExpectedBucketOwner": "111111111111",
                "ExpectedSourceBucketOwner": "222222222222",
            }
        )
        stubber.add_response(
            "get_object_annotation",
            {"AnnotationPayload": StreamingBody(io.BytesIO(b"payload"), 7)},
            {
                "Bucket": "bucket",
                "Key": "src",
                "AnnotationName": "a1",
                "ExpectedBucketOwner": source_owner,
            },
        )
        stubber.add_response(
            "put_object_annotation",
            {},
            {
                "Bucket": "bucket",
                "Key": "dst",
                "AnnotationName": "a1",
                "AnnotationPayload": b"payload",
                "ExpectedBucketOwner": "111111111111",
            },
        )
        with stubber:
            core.copy_object_annotation(
                "a1", S3Path("bucket", "src"), S3Path("bucket", "dst"), None, None, **params
            )
        stubber.assert_no_pending_responses()

    def test_copy_object_annotation_payload_read_failure(self):
        # A payload shorter than its length fails to read; it is closed, the
        # botocore error propagates, and nothing is written.
        core, stubber = _make_core()
        payload = io.BytesIO(b"pay")
        stubber.add_response(
            "get_object_annotation",
            {"AnnotationPayload": StreamingBody(payload, 7)},
            {"Bucket": "bucket", "Key": "src", "AnnotationName": "a1"},
        )
        with stubber, pytest.raises(botocore.exceptions.IncompleteReadError):
            core.copy_object_annotation(
                "a1", S3Path("bucket", "src"), S3Path("bucket", "dst"), None, None
            )
        stubber.assert_no_pending_responses()
        assert payload.closed

    @pytest.mark.parametrize(
        ("algorithm", "checksum_type"),
        [(None, None), ("SHA256", "COMPOSITE"), ("CRC32", "FULL_OBJECT")],
    )
    def test_complete_multipart_upload_uses_creation_algorithm(self, algorithm, checksum_type):
        core, stubber = _make_core()
        upload = S3MultipartUpload(
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "ChecksumAlgorithm": algorithm,
                "ChecksumType": checksum_type,
            }
        )
        part = S3MultipartUploadPart(
            1,
            {
                "ETag": '"part"',
                "ChecksumCRC32": "sdk-crc",
                "ChecksumSHA256": "upload-sha",
            },
        )
        expected = {"ETag": '"part"', "PartNumber": 1}
        if algorithm:
            expected[f"Checksum{algorithm}"] = "upload-sha" if algorithm == "SHA256" else "sdk-crc"
        stubber.add_response(
            "complete_multipart_upload",
            {"ETag": '"done"'},
            {
                "Bucket": "bucket",
                "Key": "key",
                "UploadId": "u",
                "MultipartUpload": {"Parts": [expected]},
                **({"ChecksumType": checksum_type} if checksum_type else {}),
            },
        )
        # The type of the upload replaces a parameter, such as an inherited
        # one.
        params = {"ChecksumType": "COMPOSITE"} if checksum_type == "FULL_OBJECT" else {}
        with stubber:
            core.complete_multipart_upload(upload, [part], **params)
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("version_id", "request_version"),
        [(None, {}), ("v1", {"VersionId": "v1"}), ("null", {"VersionId": "null"})],
    )
    def test_object_tagging(self, version_id, request_version):
        core, stubber = _make_core(request_kwargs={"ExpectedBucketOwner": "111122223333"})
        expected = {
            "Bucket": "bucket",
            "Key": "key",
            **request_version,
            "ExpectedBucketOwner": "111122223333",
        }
        stubber.add_response(
            "get_object_tagging",
            {"TagSet": [{"Key": "b", "Value": "2"}, {"Key": "a", "Value": "1"}]},
            expected,
        )
        stubber.add_response(
            "put_object_tagging",
            {},
            {
                **expected,
                "Tagging": {"TagSet": [{"Key": "c", "Value": "3"}, {"Key": "d", "Value": "4"}]},
                "RequestPayer": "requester",
            },
        )
        path = S3Path("bucket", "key", version_id)
        with stubber:
            tags = core.get_object_tagging(path)
            # In the order of the response.
            assert list(tags.items()) == [("b", "2"), ("a", "1")]
            core.put_object_tagging(path, {"c": "3", "d": "4"}, RequestPayer="requester")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("version_id", "request_version"),
        [(None, {}), ("v1", {"VersionId": "v1"}), ("null", {"VersionId": "null"})],
    )
    def test_put_object_acl(self, version_id, request_version):
        core, stubber = _make_core()
        stubber.add_response(
            "put_object_acl",
            {},
            {
                "Bucket": "bucket",
                "Key": "key",
                **request_version,
                "ACL": "bucket-owner-full-control",
                "ExpectedBucketOwner": "111122223333",
            },
        )
        with stubber:
            core.put_object_acl(
                S3Path("bucket", "key", version_id),
                "bucket-owner-full-control",
                ExpectedBucketOwner="111122223333",
            )
        stubber.assert_no_pending_responses()

    def test_put_bucket_acl(self):
        core, stubber = _make_core()
        stubber.add_response(
            "put_bucket_acl",
            {},
            {"Bucket": "bucket", "ACL": "private", "ExpectedBucketOwner": "111122223333"},
        )
        with stubber:
            core.put_bucket_acl("bucket", "private", ExpectedBucketOwner="111122223333")
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            ("put_object_acl", (S3Path("bucket", "key"), "invalid")),
            # An object ACL that a bucket does not accept.
            ("put_bucket_acl", ("bucket", "bucket-owner-full-control")),
            ("create_bucket", ("bucket", "invalid")),
            ("create_bucket", ("bucket", "bucket-owner-full-control")),
        ],
    )
    def test_acl_validation(self, method, args):
        core, stubber = _make_core()
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            getattr(core, method)(*args)

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            ("head_object", (S3Path("bucket"),)),
            ("delete_object", (S3Path("bucket"),)),
            ("put_object", (S3Path("bucket"), b"data")),
            # A write replaces the object at the key, not the named version.
            ("put_object", (S3Path("bucket", "key", "v1"), b"data")),
            ("put_object", (S3Path("bucket", "key", "null"), b"data")),
            ("create_multipart_upload", (S3Path("bucket"),)),
            ("create_multipart_upload", (S3Path("bucket", "key", "v1"),)),
            (
                "upload_part_copy",
                (
                    S3MultipartUpload({"Bucket": "bucket", "Key": "dst", "UploadId": "u"}),
                    1,
                    S3Path("bucket"),
                ),
            ),
            ("get_object_tagging", (S3Path("bucket"),)),
            ("put_object_tagging", (S3Path("bucket"), {})),
            ("put_object_acl", (S3Path("bucket"), "private")),
            ("replace_object_metadata", (S3Path("bucket"), S3Metadata({}), {})),
            ("replace_object_metadata", (S3Path("bucket", "key", "v1"), S3Metadata({}), {})),
            ("replace_object_metadata", (S3Path("bucket", "key", "null"), S3Metadata({}), {})),
        ],
        ids=[
            "head_object-args0-has no key",
            "delete_object-args1-has no key",
            "put_object-args2-has no key",
            "put_object-args3-Cannot write to a version",
            "put_object-args4-Cannot write to a version",
            "create_multipart_upload-args5-has no key",
            "create_multipart_upload-args6-Cannot write to a version",
            "upload_part_copy-args7-has no key",
            "get_object_tagging-args8-has no key",
            "put_object_tagging-args9-has no key",
            "put_object_acl-args10-has no key",
            "replace_object_metadata-args11-has no key",
            "replace_object_metadata-args12-Cannot write to a version",
            "replace_object_metadata-args13-Cannot write to a version",
        ],
    )
    def test_object_operations_reject_paths(self, method, args):
        core, stubber = _make_core()
        with stubber, pytest.raises(ValueError):  # noqa: PT011
            getattr(core, method)(*args)

    def test_replace_object_metadata(self):
        core, stubber = _make_core()
        expires = datetime(2030, 1, 1, tzinfo=UTC)
        head = S3Metadata(
            {
                "CacheControl": "max-age=60",
                "ContentDisposition": "attachment",
                "ContentEncoding": "gzip",
                "ContentLanguage": "en",
                "ContentType": "text/csv",
                "Expires": expires,
                "WebsiteRedirectLocation": "/other",
                "StorageClass": "STANDARD_IA",
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": "k",
                "BucketKeyEnabled": True,
                "Metadata": {"old": "1"},
            }
        )
        request = {
            "CopySource": {"Bucket": "bucket", "Key": "key"},
            "Bucket": "bucket",
            "Key": "key",
            "Metadata": {"new": "2"},
            "MetadataDirective": "REPLACE",
            "CacheControl": "max-age=60",
            "ContentDisposition": "attachment",
            "ContentEncoding": "gzip",
            "ContentLanguage": "en",
            "Expires": expires,
            "WebsiteRedirectLocation": "/other",
            "StorageClass": "STANDARD_IA",
        }
        stubber.add_response(
            "copy_object",
            {"VersionId": "v2", "CopyObjectResult": {"ETag": '"e2"'}},
            {
                **request,
                "ContentType": "text/csv",
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": "k",
                "BucketKeyEnabled": True,
            },
        )
        # A parameter takes precedence over the retained field, and an
        # encryption parameter replaces all the retained encryption.
        stubber.add_response(
            "copy_object",
            {},
            {**request, "ContentType": "text/plain", "SSECustomerAlgorithm": "AES256"},
        )
        with stubber:
            # GH-1383: the result of the copy.
            copied = core.replace_object_metadata(S3Path("bucket", "key"), head, {"new": "2"})
            assert (copied.version_id, copied.etag) == ("v2", '"e2"')
            core.replace_object_metadata(
                S3Path("bucket", "key"),
                head,
                # The user-defined metadata can be any mapping, such as an
                # S3Metadata.
                S3Metadata({"Metadata": {"new": "2"}}),
                ContentType="text/plain",
                SSECustomerAlgorithm="AES256",
            )
        stubber.assert_no_pending_responses()

    def test_replace_object_metadata_request_kwargs_encryption(self):
        # GH-1528: an encryption of the request_kwargs, which the copy adds,
        # replaces all the retained encryption, as one given to the call does,
        # rather than sending AES256 with the retained KMS key and bucket key.
        core, stubber = _make_core(request_kwargs={"ServerSideEncryption": "AES256"})
        stubber.add_response(
            "copy_object",
            {},
            {
                "CopySource": {"Bucket": "bucket", "Key": "key"},
                "Bucket": "bucket",
                "Key": "key",
                "Metadata": {},
                "MetadataDirective": "REPLACE",
                "StorageClass": "STANDARD",
                "ServerSideEncryption": "AES256",
            },
        )
        head = S3Metadata(
            {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key", "BucketKeyEnabled": True}
        )
        with stubber:
            core.replace_object_metadata(S3Path("bucket", "key"), head, {})
        stubber.assert_no_pending_responses()

    @pytest.mark.parametrize(
        ("method", "args", "params"),
        [
            ("get_object", (S3Path("bucket", "key"), (0, 3)), {"Range": "bytes=1-2"}),
            ("put_object", (S3Path("bucket", "key"), b"data"), {"Body": b"x"}),
            ("put_object", (S3Path("bucket", "key"),), {"Key": "other"}),
            (
                "complete_multipart_upload",
                (S3MultipartUpload({"Bucket": "bucket", "Key": "key", "UploadId": "u"}), []),
                {"MultipartUpload": {"Parts": []}},
            ),
            ("list_object_annotations", (S3Path("bucket", "key"),), {"Key": "other"}),
            ("generate_presigned_url", (S3Path("bucket", "key"),), {"Key": "other"}),
        ],
    )
    def test_params_set_by_arguments(self, method, args, params):
        # A field that the other arguments set raises TypeError when also
        # given as a parameter; the stub has no response, so none is sent.
        core, stubber = _make_core()
        with stubber, pytest.raises(TypeError, match=next(iter(params))):
            getattr(core, method)(*args, **params)

    @pytest.mark.parametrize(
        "name", ["Metadata", "MetadataDirective", "CopySource", "Bucket", "Key"]
    )
    def test_replace_object_metadata_rejects_fields_of_the_copy(self, name):
        core, stubber = _make_core()
        with stubber, pytest.raises(TypeError):
            core.replace_object_metadata(S3Path("bucket", "key"), S3Metadata({}), {}, **{name: "x"})

    @pytest.mark.parametrize(
        ("path", "client_method", "params", "key", "query"),
        [
            (S3Path("bucket", "key"), "get_object", {}, "key", {}),
            (
                S3Path("bucket", "key", "null"),
                "get_object",
                {"ResponseContentType": "text/csv"},
                "key",
                {"versionId": ["null"], "response-content-type": ["text/csv"]},
            ),
            # A parameter that only PutObject accepts signs the method given.
            (S3Path("bucket", "key"), "put_object", {"ContentType": "text/csv"}, "key", {}),
            # The key of a path without one can be given as a parameter.
            (S3Path("bucket"), "get_object", {"Key": "key"}, "key", {}),
        ],
    )
    def test_generate_presigned_url(self, path, client_method, params, key, query):
        # No request is sent, so the stubber has no responses to return.
        core, stubber = _make_core(request_kwargs={"RequestPayer": "requester"})
        with stubber:
            url = core.generate_presigned_url(path, client_method, expires_in=60, **params)
        signed = time.time()
        parts = urlsplit(url)
        # The addressing style is botocore's.
        assert parts.netloc.startswith("bucket.") or parts.path.startswith("/bucket/")
        assert parts.path.endswith(f"/{key}")
        signed_query = parse_qs(parts.query)
        # The expiry, in the fields of the client's signature version.
        if "X-Amz-Expires" in signed_query:
            assert signed_query["X-Amz-Expires"] == ["60"]
        else:
            expires = int(signed_query["Expires"][0])
            assert signed + 60 - 30 < expires <= signed + 60
        # The content type is signed: in the query with SigV2, as a header
        # with SigV4.
        content_type = params.get("ContentType")
        if "Signature" in signed_query:
            assert signed_query.pop("content-type", None) == (
                [content_type] if content_type else None
            )
        else:
            signed_headers = signed_query["X-Amz-SignedHeaders"][0].split(";")
            assert ("content-type" in signed_headers) is (content_type is not None)
        signature_fields = {"AWSAccessKeyId", "Signature", "Expires"}
        signed_query = {
            k: v
            for k, v in signed_query.items()
            if k not in signature_fields and not k.startswith("X-Amz-")
        }
        # request_kwargs, such as RequestPayer, are not signed.
        assert signed_query == query


class TestS3DeleteBatch:
    def test_from_paths(self):
        paths = [S3Path("b1", f"k{i}") for i in range(S3DeleteBatch.MAX_KEYS + 1)]
        paths.insert(1, S3Path("b2", "a", "v1"))

        batches = S3DeleteBatch.from_paths(paths, quiet=False)
        # Grouped by bucket in the order of the paths, MAX_KEYS keys each.
        assert [(b.bucket, len(b.objects), b.quiet) for b in batches] == [
            ("b1", S3DeleteBatch.MAX_KEYS, False),
            ("b1", 1, False),
            ("b2", 1, False),
        ]
        assert batches[0].objects[:2] == (S3Path("b1", "k0"), S3Path("b1", "k1"))
        assert batches[1].objects == (S3Path("b1", f"k{S3DeleteBatch.MAX_KEYS}"),)
        assert batches[2].objects == (S3Path("b2", "a", "v1"),)
        assert S3DeleteBatch.from_paths([]) == []
        # A path without a key is rejected, also among other paths.
        mixed = [S3Path("b1", "a"), S3Path("b1")]
        with pytest.raises(ValueError):  # noqa: PT011
            S3DeleteBatch.from_paths(mixed)

    def test_from_paths_etags(self):
        # GH-1521: the ETags follow their paths into the batches.
        paths = [S3Path("b1", f"k{i}") for i in range(S3DeleteBatch.MAX_KEYS + 1)]
        paths.insert(1, S3Path("b2", "a"))
        last = S3Path("b1", f"k{S3DeleteBatch.MAX_KEYS}")
        etags = {S3Path("b1", "k0"): '"0"', S3Path("b2", "a"): '"a"', last: '"last"'}

        batches = S3DeleteBatch.from_paths(paths, etags=etags)
        assert batches[0].etags == ('"0"',) + (None,) * (S3DeleteBatch.MAX_KEYS - 1)
        assert batches[1].etags == ('"last"',)
        assert batches[2].etags == ('"a"',)
        # Without ETags, the batches have none.
        assert all(b.etags == () for b in S3DeleteBatch.from_paths(paths))

    @pytest.mark.parametrize("etags", [('"e"',), ('"e"', None, None)])
    def test_invalid_etags(self, etags):
        # GH-1521: one ETag or None per object.
        with pytest.raises(ValueError, match="ETags"):
            S3DeleteBatch("bucket", (S3Path("bucket", "a"), S3Path("bucket", "b")), etags=etags)

    @pytest.mark.parametrize(
        "objects",
        [
            (),
            # DeleteObjects accepts at most 1,000 keys.
            tuple(S3Path("bucket", f"k{i}") for i in range(1001)),
            (S3Path("bucket"),),
            (S3Path("bucket", ""),),
            (S3Path("other", "a"),),
        ],
        ids=[
            "objects0-1 to 1000 objects, not 0",
            "objects1-1 to 1000 objects, not 1001",
            "objects2-Not an object of the bucket bucket: s3://bucket",
            "objects3-Not an object of the bucket bucket: s3://bucket",
            "objects4-Not an object of the bucket bucket: s3://other/a",
        ],
    )
    def test_invalid(self, objects):
        with pytest.raises(ValueError):  # noqa: PT011
            S3DeleteBatch("bucket", objects)


@pytest.mark.parametrize(
    "name",
    [
        "S3ObjectSummary",
        "S3ObjectVersion",
        "S3CommonPrefix",
        "S3Bucket",
        "S3ListObjectsPage",
        "S3ListObjectVersionsPage",
        "S3ListBucketsPage",
        "S3ListMultipartUploadsPage",
        "S3DeleteResult",
        "S3DeleteError",
    ],
)
def test_models_importable_from_s3_core(name):
    # GH-1383: the response models moved to s3_object keep their names here.
    assert getattr(s3_core, name) is getattr(s3_object, name)


def test_multipart_copy_plan_repr_leaves_out_parameters():
    # GH-1527: the representation, which logs may show, leaves out the
    # request parameters, which can hold customer-provided keys.
    params = {"SSECustomerKey": "secret-key", "CopySourceSSECustomerKey": "secret-source-key"}
    plan = S3MultipartCopyPlan(
        S3Path("bucket", "source"),
        S3Path("bucket", "destination"),
        10,
        create_params=params,
        part_params=params,
        complete_params=params,
        abort_params=params,
    )
    assert "secret" not in repr(plan)
    assert plan.part_params == params
