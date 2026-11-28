# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import io
import threading

import pyarrow as pa
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from urllib3.exceptions import ProtocolError

from pyathena.error import OperationalError
from pyathena.stream.transport import ResultStream
from pyathena.util import RetryConfig
from tests.pyathena.util import EVENT_TIMEOUT

_QUERY_ID = "query-id"


def _batches():
    """Three record batches with a dictionary-encoded column, whose dictionary the
    decoder reads before the first batch and must keep after a resumed response."""
    schema = pa.schema(
        [
            ("i", pa.int64()),
            ("s", pa.dictionary(pa.int32(), pa.string())),
            ("l", pa.list_(pa.int32())),
        ]
    )
    return [
        pa.record_batch(
            [
                pa.array(range(start, start + size), pa.int64()),
                pa.array([f"v{i % 3}" for i in range(size)]).dictionary_encode(),
                pa.array([[i] for i in range(size)], pa.list_(pa.int32())),
            ],
            schema=schema,
        )
        for start, size in ((0, 5), (5, 0), (5, 7), (12, 3))
    ]


def _stream_bytes(batches):
    """Serialize the batches as an Arrow IPC stream.

    Returns:
        The stream, and the offset of the end of the schema and of each batch.
    """
    sink = io.BytesIO()
    boundaries = []
    with pa.ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            # The schema and dictionaries are written with the first batch.
            writer.write_batch(batch)
            boundaries.append(sink.tell())
    return sink.getvalue(), boundaries


class _Raw:
    """The connection under a response body, which can break after some bytes."""

    def __init__(self, data, cut=None, failure="eof", on_read=None):
        self._data = data
        self._cut = len(data) if cut is None else cut
        self._failure = failure
        self._on_read = on_read
        self.position = 0
        self.closed = False

    def read(self, amt=None):
        if self._on_read is not None:
            self._on_read()
        if self.position >= self._cut:
            if self._failure == "error" and self._cut < len(self._data):
                raise ProtocolError("Connection broken: IncompleteRead")
            return b""
        end = self._cut if amt is None else min(self._cut, self.position + amt)
        chunk = self._data[self.position : end]
        self.position = end
        return chunk

    def close(self):
        self.closed = True


class _Client:
    """Answers ``GetQueryResultStream`` with the stream, broken as each answer says.

    Each answer is ``(cut, failure, content_range)``: the response breaks ``cut`` bytes
    into the stream (None for no break) with ``failure`` (``"eof"``: the connection
    ends early, which botocore detects; ``"silent"``: it ends early without a
    Content-Length check; ``"error"``: the read raises), and a resumed response has
    ``content_range`` instead of the one of the requested range.
    """

    def __init__(self, data, answers=(), content_length=None):
        self._data = data
        self._answers = list(answers)
        # The Content-Length header instead of the length of the body, "" for none.
        self._content_length = content_length
        self.requests = []
        self.bodies = []
        # Called on each request and on each read of a response body, as another
        # thread could act.
        self.on_request = None
        self.on_read = None

    def get_query_result_stream(self, **kwargs):
        self.requests.append(kwargs)
        if self.on_request is not None:
            self.on_request()
        cut, failure, content_range = self._answers.pop(0) if self._answers else (None, "eof", None)
        start = int(kwargs["Range"][len("bytes=") : -1]) if "Range" in kwargs else 0
        data = self._data[start:]
        raw = _Raw(data, None if cut is None else cut - start, failure, self.on_read)
        self.bodies.append(raw)
        content_length = str(len(data)) if self._content_length is None else self._content_length
        headers = {"content-length": content_length} if content_length else {}
        response = {
            "Body": StreamingBody(raw, None if failure == "silent" else len(data)),
            "ResponseMetadata": {"HTTPHeaders": headers},
        }
        if "Range" in kwargs:
            response["ContentRange"] = (
                content_range or f"bytes {start}-{len(self._data) - 1}/{len(self._data)}"
            )
        return response


def _read_all(stream):
    batches = []
    while (batch := stream.read_next_batch()) is not None:
        batches.append(batch)
    return batches


def test_reads_batches_in_order():
    batches = _batches()
    data, _ = _stream_bytes(batches)
    client = _Client(data)
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    assert stream.schema == batches[0].schema
    assert _read_all(stream) == batches
    assert client.requests == [{"QueryExecutionId": _QUERY_ID}]


@pytest.mark.parametrize("failure", ["eof", "silent", "error"])
@pytest.mark.parametrize(
    "cut",
    [
        # In the schema message.
        lambda boundaries: 10,
        # Between two batches, where a decoder would read the end of the result.
        lambda boundaries: boundaries[0],
        # In a batch.
        lambda boundaries: boundaries[1] + 5,
    ],
    ids=["schema", "between-batches", "in-batch"],
)
def test_resumes_after_interruption(cut, failure):
    batches = _batches()
    data, boundaries = _stream_bytes(batches)
    position = cut(boundaries)
    client = _Client(data, [(position, failure, None)])
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    assert _read_all(stream) == batches
    assert client.requests == [
        {"QueryExecutionId": _QUERY_ID},
        {"QueryExecutionId": _QUERY_ID, "Range": f"bytes={position}-"},
    ]


@pytest.mark.parametrize(
    "content_range",
    [
        # Another start, another last byte, and another length than the stream's.
        lambda position, length: f"bytes 0-{length - 1}/{length}",
        lambda position, length: f"bytes {position}-{length}/{length}",
        lambda position, length: f"bytes {position}-{length - 1}/{length + 1}",
    ],
    ids=["start", "last", "length"],
)
def test_resumed_response_must_continue_the_stream(content_range):
    data, boundaries = _stream_bytes(_batches())
    position = boundaries[0]
    client = _Client(
        data, [(position, "eof", None), (None, "eof", content_range(position, len(data)))]
    )
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    with pytest.raises(OperationalError, match="could not be resumed"):
        _read_all(stream)
    assert client.bodies[1].closed


@pytest.mark.parametrize(
    "content_length",
    [
        lambda length: "",
        lambda length: f"{length}, {length}",
        # The length in Arabic-Indic digits, which int() would read.
        lambda length: str(length).translate(str.maketrans("0123456789", "٠١٢٣٤٥٦٧٨٩")),
    ],
    ids=["missing", "list", "non-ascii"],
)
def test_response_without_valid_content_length_raises(content_length):
    # Without the length, a stream cut between two batches would read as complete.
    data, _ = _stream_bytes(_batches())
    client = _Client(data, content_length=content_length(len(data)))
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    with pytest.raises(OperationalError, match="no valid Content-Length"):
        stream.read_next_batch()
    assert client.bodies[0].closed


def test_resumes_from_byte_zero_with_range():
    # After an interruption before the first byte, the next response must still be
    # the stream of the first one.
    batches = _batches()
    data, _ = _stream_bytes(batches)
    client = _Client(data, [(0, "error", None)])
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    assert _read_all(stream) == batches
    assert client.requests[1] == {"QueryExecutionId": _QUERY_ID, "Range": "bytes=0-"}


def test_resumed_response_from_byte_zero_must_continue_the_stream():
    data, _ = _stream_bytes(_batches())
    client = _Client(
        data, [(0, "error", None), (None, "eof", f"bytes 0-{len(data) - 1}/{len(data) + 1}")]
    )
    stream = ResultStream(client, _QUERY_ID, RetryConfig())
    with pytest.raises(OperationalError, match="could not be resumed"):
        _read_all(stream)
    assert client.bodies[1].closed


def test_close_during_the_header_checks_closes_the_response():
    # A close from another thread after the response arrived, while its headers are
    # read, before the body is installed.
    data, _ = _stream_bytes(_batches())
    client = _Client(data)
    stream = ResultStream(client, _QUERY_ID, RetryConfig())

    closed = threading.Event()
    closed_in_time = []

    def close():
        stream.close()
        closed.set()

    class _Response(dict):
        def get(self, key, default=None):
            if key == "ResponseMetadata":
                threading.Thread(target=close, daemon=True).start()
                closed_in_time.append(closed.wait(EVENT_TIMEOUT))
            return super().get(key, default)

    request = client.get_query_result_stream
    client.get_query_result_stream = lambda **kwargs: _Response(request(**kwargs))
    with pytest.raises(OperationalError):
        stream.read_next_batch()
    # The close ran while the headers were read, not after.
    assert closed_in_time == [True]
    assert client.bodies[0].closed


def test_response_after_close_is_closed():
    # A close from another thread while a request is sent.
    data, boundaries = _stream_bytes(_batches())
    client = _Client(data, [(boundaries[0], "error", None)])
    stream = ResultStream(client, _QUERY_ID, RetryConfig())

    def close_during_the_resume():
        if len(client.requests) == 2:
            stream.close()

    client.on_request = close_during_the_resume
    with pytest.raises(OperationalError):
        _read_all(stream)
    assert len(client.bodies) == 2
    assert all(body.closed for body in client.bodies)


def test_closed_stream_is_not_resumed():
    # A close from another thread, as after a cancelled aio fetch, during a read
    # that is then interrupted, sends no request for the rest.
    data, boundaries = _stream_bytes(_batches())
    client = _Client(data, [(boundaries[0], "error", None)])
    stream = ResultStream(client, _QUERY_ID, RetryConfig())

    def close_before_the_break():
        if client.bodies[0].position >= boundaries[0]:
            stream.close()

    client.on_read = close_before_the_break
    with pytest.raises(OperationalError):
        _read_all(stream)
    assert len(client.requests) == 1
    assert client.bodies[0].closed


def test_gives_up_after_interruptions_without_progress():
    data, boundaries = _stream_bytes(_batches())
    position = boundaries[0]
    # The first response breaks after some bytes; the resumed ones break at once.
    client = _Client(data, [(position, "error", None)] * 4)
    stream = ResultStream(client, _QUERY_ID, RetryConfig(attempt=3))
    with pytest.raises(OperationalError, match="interrupted 3 times"):
        _read_all(stream)
    assert len(client.requests) == 3


def test_progress_resets_the_interruptions():
    batches = _batches()
    data, boundaries = _stream_bytes(batches)
    # Each response reads some bytes before it breaks.
    cuts = [10, boundaries[0], boundaries[1] + 5, boundaries[2]]
    client = _Client(data, [(cut, "error", None) for cut in cuts])
    stream = ResultStream(client, _QUERY_ID, RetryConfig(attempt=2))
    assert _read_all(stream) == batches
    assert len(client.requests) == len(cuts) + 1


def test_request_failure_raises_operational_error():
    class _DeniedClient:
        def get_query_result_stream(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "AccessDeniedException", "Message": "not authorized"}},
                "GetQueryResultStream",
            )

    stream = ResultStream(_DeniedClient(), _QUERY_ID, RetryConfig())
    with pytest.raises(OperationalError, match="AccessDeniedException"):
        stream.read_next_batch()
