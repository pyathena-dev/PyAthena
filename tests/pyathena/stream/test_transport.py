# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import io
import logging
import threading
from contextlib import contextmanager
from unittest.mock import patch

import pyarrow as pa
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from urllib3.exceptions import ProtocolError

from pyathena.error import OperationalError
from pyathena.stream.transport import ResultStream, _ResultStreamDeniedError
from pyathena.util import RetryConfig
from tests.pyathena.util import EVENT_TIMEOUT, placeholder_connection

_QUERY_ID = "query-id"


def _batches():
    """Build record batches with an empty one and a dictionary-encoded column.

    The decoder reads the dictionary before the first batch and must keep it after a
    resumed response.

    Returns:
        The batches.
    """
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
    """Serialize record batches as an Arrow IPC stream.

    Returns:
        The stream, and the offset of the end of each batch; the schema and the
        dictionaries are written before the first.
    """
    sink = io.BytesIO()
    boundaries = []
    with pa.ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
            boundaries.append(sink.tell())
    return sink.getvalue(), boundaries


class _BrokenConnection:
    """The connection under a response body, which can break after some bytes.

    ``failure`` is how it breaks: ``"eof"`` ends the body early, and ``"error"``
    raises from the read, as urllib3 does for a broken connection.
    """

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


class _ResultStreamService:
    """Answers the ``GetQueryResultStream`` requests of a client with a stream.

    Each response is broken as the next of ``breaks`` says, as
    ``(cut, failure, content_range)``:

    - ``cut``: the byte of the stream where the response breaks; None for none.
    - ``failure``: how it breaks (see :class:`_BrokenConnection`); ``"silent"`` ends
      the body early without botocore's check of its length.
    - ``content_range``: the ``Content-Range`` of a resumed response instead of that
      of the requested range.

    It records the parameters of each request and the connection under each body.
    """

    def __init__(self, data, breaks=(), content_length=None):
        self._data = data
        self._breaks = list(breaks)
        # The Content-Length header instead of the length of the body; "" for none.
        self._content_length = content_length
        self.requests = []
        self.unexpected = []
        self.connections = []
        # Called on each request, and on each read of a body, as another thread could.
        self.on_request = None
        self.on_read = None
        # Makes the response of each request, which a test can wrap.
        self.respond = lambda response: response

    @contextmanager
    def answering(self, client):
        """Answer the requests of a boto3 client while the block runs.

        Another operation raises ``AssertionError``, and the block then raises it too,
        also when the code under test caught it, as ``answered_requests`` does.
        """
        with patch.object(client, "_make_api_call", side_effect=self._answer):
            yield
        assert not self.unexpected, f"unexpected requests: {self.unexpected}"

    def _answer(self, operation, parameters):
        if operation != "GetQueryResultStream":
            self.unexpected.append(operation)
            raise AssertionError(f"unexpected {operation} request")
        self.requests.append(parameters)
        if self.on_request is not None:
            self.on_request()
        cut, failure, content_range = self._breaks.pop(0) if self._breaks else (None, "eof", None)
        start = int(parameters["Range"][len("bytes=") : -1]) if "Range" in parameters else 0
        data = self._data[start:]
        connection = _BrokenConnection(
            data, None if cut is None else cut - start, failure, self.on_read
        )
        self.connections.append(connection)
        length = str(len(data)) if self._content_length is None else self._content_length
        response = {
            "Body": StreamingBody(connection, None if failure == "silent" else len(data)),
            "ResponseMetadata": {"HTTPHeaders": {"content-length": length} if length else {}},
        }
        if "Range" in parameters:
            response["ContentRange"] = (
                content_range or f"bytes {start}-{len(self._data) - 1}/{len(self._data)}"
            )
        return self.respond(response)


def _read_all(stream):
    """Read the record batches of a stream to its end."""
    batches = []
    while (batch := stream.read_next_batch()) is not None:
        batches.append(batch)
    return batches


class TestResultStream:
    """Tests for reading a ``GetQueryResultStream`` response, resumed after interruptions."""

    @pytest.fixture
    def client(self):
        """An Athena client whose requests fail unless a test answers them."""
        client = placeholder_connection().client
        unanswered = AssertionError("unanswered AWS request")
        with patch.object(client, "_make_api_call", side_effect=unanswered) as fallback:
            yield client
        # Also a request whose error was caught.
        fallback.assert_not_called()

    def test_reads_batches_in_order(self, client):
        batches = _batches()
        data, _ = _stream_bytes(batches)
        service = _ResultStreamService(data)
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with service.answering(client):
            assert stream.schema == batches[0].schema
            assert _read_all(stream) == batches
        assert service.requests == [{"QueryExecutionId": _QUERY_ID}]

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
    def test_resumes_after_interruption(self, client, cut, failure):
        batches = _batches()
        data, boundaries = _stream_bytes(batches)
        position = cut(boundaries)
        service = _ResultStreamService(data, [(position, failure, None)])
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with service.answering(client):
            assert _read_all(stream) == batches
        assert service.requests == [
            {"QueryExecutionId": _QUERY_ID},
            {"QueryExecutionId": _QUERY_ID, "Range": f"bytes={position}-"},
        ]

    def test_resumes_from_byte_zero_with_range(self, client):
        """After an interruption before the first byte, the request has a Range too."""
        batches = _batches()
        data, _ = _stream_bytes(batches)
        service = _ResultStreamService(data, [(0, "error", None)])
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with service.answering(client):
            assert _read_all(stream) == batches
        assert service.requests[1] == {"QueryExecutionId": _QUERY_ID, "Range": "bytes=0-"}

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
    def test_resumed_response_must_continue_the_stream(self, client, content_range):
        data, boundaries = _stream_bytes(_batches())
        position = boundaries[0]
        service = _ResultStreamService(
            data, [(position, "eof", None), (None, "eof", content_range(position, len(data)))]
        )
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with (
            service.answering(client),
            pytest.raises(OperationalError, match="could not be resumed"),
        ):
            _read_all(stream)
        assert service.connections[1].closed

    def test_resumed_response_from_byte_zero_must_continue_the_stream(self, client):
        data, _ = _stream_bytes(_batches())
        service = _ResultStreamService(
            data, [(0, "error", None), (None, "eof", f"bytes 0-{len(data) - 1}/{len(data) + 1}")]
        )
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with (
            service.answering(client),
            pytest.raises(OperationalError, match="could not be resumed"),
        ):
            _read_all(stream)
        assert service.connections[1].closed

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
    def test_response_without_valid_content_length_raises(self, client, content_length):
        """Without the length, a stream cut between two batches would read as complete."""
        data, _ = _stream_bytes(_batches())
        service = _ResultStreamService(data, content_length=content_length(len(data)))
        stream = ResultStream(client, _QUERY_ID, RetryConfig())
        with (
            service.answering(client),
            pytest.raises(OperationalError, match="no valid Content-Length"),
        ):
            stream.read_next_batch()
        assert service.connections[0].closed

    def test_gives_up_after_interruptions_without_progress(self, client):
        """The reads give up after RetryConfig.attempt interruptions in a row."""
        data, boundaries = _stream_bytes(_batches())
        # The first response breaks after some bytes; the resumed ones break at once.
        service = _ResultStreamService(data, [(boundaries[0], "error", None)] * 4)
        stream = ResultStream(client, _QUERY_ID, RetryConfig(attempt=3))
        with (
            service.answering(client),
            pytest.raises(OperationalError, match="interrupted 3 times"),
        ):
            _read_all(stream)
        assert len(service.requests) == 3

    def test_progress_resets_the_interruptions(self, client):
        """Each byte read starts the count of interruptions again."""
        batches = _batches()
        data, boundaries = _stream_bytes(batches)
        cuts = [10, boundaries[0], boundaries[1] + 5, boundaries[2]]
        service = _ResultStreamService(data, [(cut, "error", None) for cut in cuts])
        stream = ResultStream(client, _QUERY_ID, RetryConfig(attempt=2))
        with service.answering(client):
            assert _read_all(stream) == batches
        assert len(service.requests) == len(cuts) + 1

    def test_request_failure_raises_operational_error(self, client):
        denied = ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": "not authorized"}},
            "GetQueryResultStream",
        )

        with patch.object(client, "_make_api_call", side_effect=denied) as request:
            stream = ResultStream(client, _QUERY_ID, RetryConfig())
            with pytest.raises(OperationalError, match="AccessDeniedException"):
                stream.read_next_batch()
        # One request, also when an error of another one was caught.
        assert [c.args[0] for c in request.call_args_list] == ["GetQueryResultStream"]

    @pytest.mark.parametrize(
        ("fall_back_on_denial", "code", "falls_back"),
        [
            (True, "AccessDeniedException", True),
            # Only a denial falls back, and only for a caller that reads the result
            # another way.
            (True, "InvalidRequestException", False),
            (False, "AccessDeniedException", False),
        ],
    )
    def test_denied_first_request(self, client, fall_back_on_denial, code, falls_back, caplog):
        error = ClientError({"Error": {"Code": code, "Message": "no"}}, "GetQueryResultStream")
        stream = ResultStream(
            client, _QUERY_ID, RetryConfig(attempt=1), fall_back_on_denial=fall_back_on_denial
        )
        with (
            patch.object(client, "_make_api_call", side_effect=error),
            caplog.at_level(logging.ERROR),
            pytest.raises(OperationalError, match=code) as raised,
        ):
            stream.read_next_batch()
        assert isinstance(raised.value, _ResultStreamDeniedError) is falls_back
        # The caller that falls back logs the denial instead.
        assert ("Failed to get the result stream." in caplog.text) is not falls_back

    def test_denied_range_request_does_not_fall_back(self, client):
        """Rows have been read from the stream when a resumed request is denied."""
        data, boundaries = _stream_bytes(_batches())
        service = _ResultStreamService(data, [(boundaries[1], "error", None)])

        def deny_the_resume():
            if len(service.requests) == 2:
                raise ClientError(
                    {"Error": {"Code": "AccessDeniedException", "Message": "no"}},
                    "GetQueryResultStream",
                )

        service.on_request = deny_the_resume
        stream = ResultStream(client, _QUERY_ID, RetryConfig(), fall_back_on_denial=True)
        with service.answering(client), pytest.raises(OperationalError) as raised:
            _read_all(stream)
        assert not isinstance(raised.value, _ResultStreamDeniedError)
        assert "Range" in service.requests[1]

    def test_closed_stream_is_not_resumed(self, client):
        """A stream closed by another thread, as after a cancelled aio fetch, during a
        read that is then interrupted, sends no request for the rest."""
        data, boundaries = _stream_bytes(_batches())
        service = _ResultStreamService(data, [(boundaries[0], "error", None)])
        stream = ResultStream(client, _QUERY_ID, RetryConfig())

        def close_before_the_break():
            if service.connections[0].position >= boundaries[0]:
                stream.close()

        service.on_read = close_before_the_break
        with service.answering(client), pytest.raises(OperationalError):
            _read_all(stream)
        assert len(service.requests) == 1
        assert service.connections[0].closed

    def test_response_after_close_is_closed(self, client):
        """A response that arrives after another thread closed the stream is closed."""
        data, boundaries = _stream_bytes(_batches())
        service = _ResultStreamService(data, [(boundaries[0], "error", None)])
        stream = ResultStream(client, _QUERY_ID, RetryConfig())

        def close_during_the_resume():
            if len(service.requests) == 2:
                stream.close()

        service.on_request = close_during_the_resume
        with service.answering(client), pytest.raises(OperationalError):
            _read_all(stream)
        assert len(service.connections) == 2
        assert all(connection.closed for connection in service.connections)

    def test_close_during_the_header_checks_closes_the_response(self, client):
        """A close by another thread while the headers of a response are read, before
        its body is installed, closes the response."""
        data, _ = _stream_bytes(_batches())
        service = _ResultStreamService(data)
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

        service.respond = _Response
        with service.answering(client), pytest.raises(OperationalError):
            stream.read_next_batch()
        # The close ran while the headers were read, not after.
        assert closed_in_time == [True]
        assert service.connections[0].closed
