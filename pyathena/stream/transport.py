# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Read the result of a query from ``GetQueryResultStream``.

``GetQueryResultStream`` returns the whole result of a query on Athena DuckDB with
managed query results as one Apache Arrow IPC stream. :class:`ResultStream` decodes
it into record batches one at a time, so that a result set holds one batch of rows
at a time instead of the whole result.

A connection can break between two batches without an error, and the decoder would
read the end of the stream as the end of the result. :class:`ResultStreamBody`
therefore compares the bytes it reads with the length of the response, and resumes
the response with an HTTP ``Range`` request after an interruption. It resumes below
the decoder, which receives the bytes of the stream once each, in order, and keeps
its schema and dictionaries.
"""

from __future__ import annotations

import io
import logging
import re
import threading
from typing import TYPE_CHECKING, Any, cast

from botocore.exceptions import (
    ConnectionClosedError,
    IncompleteReadError,
    ReadTimeoutError,
    ResponseStreamingError,
)
from urllib3.exceptions import HTTPError

from pyathena.error import OperationalError
from pyathena.util import RetryConfig, _get_error_code, override, retry_api_call

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema
    from pyarrow.ipc import RecordBatchStreamReader

_logger = logging.getLogger(__name__)

# The errors of reading a response body that a Range request can recover from.
# botocore wraps the urllib3 read timeouts and protocol errors; the others, such as
# an SSL error, arrive as urllib3 raises them.
_INTERRUPTIONS: tuple[type[BaseException], ...] = (
    ConnectionClosedError,
    IncompleteReadError,
    ReadTimeoutError,
    ResponseStreamingError,
    HTTPError,
    ConnectionError,
    TimeoutError,
)

# The Content-Range header of a partial response: "bytes <first>-<last>/<length>".
_CONTENT_RANGE_PATTERN = re.compile(r"bytes (\d+)-(\d+)/(\d+)")


class _ResultStreamDeniedError(OperationalError):
    """The first ``GetQueryResultStream`` request of a query was denied.

    Raised, without logging, only for a reader whose caller reads the result from
    ``GetQueryResults`` instead; see ``fall_back_on_denial`` of :class:`ResultStreamBody`.
    """


class ResultStreamBody(io.RawIOBase):
    """The bytes of the ``GetQueryResultStream`` response of a query.

    The first read sends the request. When the connection breaks, or the response
    ends before its ``Content-Length``, the next read resumes the response with a
    ``Range`` request from the first byte that was not read. A resumed response must
    continue the same result: its ``Content-Range`` must start at that byte and give
    the same length.

    Each request is retried as ``retry_config`` retries API calls. The body gives up
    after ``retry_config.attempt`` interruptions in a row without reading a byte.
    """

    def __init__(
        self,
        client: Any,
        query_execution_id: str,
        retry_config: RetryConfig,
        fall_back_on_denial: bool = False,
    ) -> None:
        """Initialize the body; it sends no request.

        Args:
            client: The Athena client of the connection that ran the query.
            query_execution_id: The ID of the query execution whose result to read.
            retry_config: The retry configuration of the requests, and the maximum
                number of interruptions in a row.
            fall_back_on_denial: Whether the caller reads the result from
                ``GetQueryResults`` when the first request is denied with
                ``AccessDeniedException``; such a denial then raises
                ``_ResultStreamDeniedError`` without logging. A denied ``Range``
                request always raises ``OperationalError``.
        """
        super().__init__()
        self._client = client
        self._query_execution_id = query_execution_id
        self._retry_config = retry_config
        self._fall_back_on_denial = fall_back_on_denial
        self._response_body: Any = None
        # The number of bytes read, which is where a resumed response starts.
        self._position = 0
        # The length of the stream, from the Content-Length of the first response;
        # None until it is sent.
        self._length: int | None = None
        # The interruptions since the last byte was read.
        self._interruptions = 0
        # Orders close() and the installation of a response body, which can run in
        # different threads.
        self._lock = threading.Lock()

    @property
    def position(self) -> int:
        """The number of bytes read from the stream."""
        return self._position

    @property
    def length(self) -> int | None:
        """The length of the stream in bytes; None before the first request."""
        return self._length

    @override
    def readable(self) -> bool:
        return True

    @override
    def readinto(self, buffer: Any) -> int:
        """Read the next bytes of the stream into ``buffer``.

        Args:
            buffer: A writable buffer.

        Returns:
            The number of bytes read; 0 at the end of the stream.

        Raises:
            OperationalError: If a request fails, a resumed response does not
                continue the stream, or the reads are interrupted
                ``retry_config.attempt`` times in a row.
            ValueError: If the body is closed.
        """
        if self.closed:
            raise ValueError("I/O operation on closed result stream.")
        view = memoryview(buffer).cast("B")
        if not len(view):
            return 0
        while True:
            if self.closed:
                # Closed by another thread, such as after a cancelled aio fetch.
                raise ValueError("I/O operation on closed result stream.")
            if self._length is not None and self._position >= self._length:
                return 0
            if self._response_body is None:
                self._request()
                continue
            length = cast(int, self._length)
            try:
                chunk = self._response_body.read(min(len(view), length - self._position))
            except _INTERRUPTIONS as e:
                self._interrupt(e)
                continue
            if not chunk:
                self._interrupt(None)
                continue
            size = len(chunk)
            view[:size] = chunk
            self._position += size
            self._interruptions = 0
            return size

    def _request(self) -> None:
        """Send the request for the stream, or for its remainder after an interruption.

        Raises:
            _ResultStreamDeniedError: If the first request is denied and the caller
                falls back on denial.
            OperationalError: If the request fails, the first response has no
                ``Content-Length``, without which a truncated stream cannot be told
                from a complete one, or a resumed response does not continue the
                stream.
        """
        request: dict[str, Any] = {"QueryExecutionId": self._query_execution_id}
        # Once the length is known, every request is for the rest of the same stream,
        # even from byte 0 after an interruption before the first byte.
        resuming = self._length is not None
        if resuming:
            request["Range"] = f"bytes={self._position}-"
        try:
            response = retry_api_call(
                self._client.get_query_result_stream,
                config=self._retry_config,
                logger=_logger,
                **request,
            )
        except Exception as e:
            if (
                self._fall_back_on_denial
                and not resuming
                and _get_error_code(e) == "AccessDeniedException"
            ):
                raise _ResultStreamDeniedError(*e.args) from e
            _logger.exception("Failed to get the result stream.")
            raise OperationalError(*e.args) from e
        body = response["Body"]
        try:
            if resuming:
                if not self._continues_stream(response.get("ContentRange")):
                    raise OperationalError(
                        f"The result stream of query {self._query_execution_id} could not "
                        f"be resumed at byte {self._position}: the response has "
                        f"Content-Range {response.get('ContentRange')!r}."
                    )
            else:
                self._length = self._parse_length(response)
            with self._lock:
                if self.closed:
                    # Closed by another thread while the request was sent.
                    raise ValueError("I/O operation on closed result stream.")
                self._response_body = body
        except BaseException:
            body.close()
            raise

    def _parse_length(self, response: dict[str, Any]) -> int:
        """Read the length of the stream from the ``Content-Length`` of the first response.

        Args:
            response: The response.

        Returns:
            The length in bytes.

        Raises:
            OperationalError: If the response has no valid ``Content-Length``, without
                which a truncated stream cannot be told from a complete one.
        """
        headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
        length = headers.get("content-length")
        if length is None or not (length.isascii() and length.isdigit()):
            raise OperationalError(
                f"The result stream of query {self._query_execution_id} has no valid "
                f"Content-Length ({length!r}), without which a truncated stream cannot "
                "be detected."
            )
        return int(length)

    def _continues_stream(self, content_range: str | None) -> bool:
        """Check that a partial response holds the rest of the same stream.

        Args:
            content_range: The ``Content-Range`` of the response.

        Returns:
            Whether the response runs from the position to the last byte of a stream
            of the same length.
        """
        match = _CONTENT_RANGE_PATTERN.fullmatch(content_range or "")
        length = cast(int, self._length)
        return bool(
            match
            and int(match.group(1)) == self._position
            and int(match.group(2)) == length - 1
            and int(match.group(3)) == length
        )

    def _interrupt(self, error: BaseException | None) -> None:
        """Drop the response after an interruption, so that the next read resumes it.

        Args:
            error: The error of the read, or None if the response ended early.

        Raises:
            OperationalError: If the reads were interrupted ``retry_config.attempt``
                times in a row.
        """
        self._close_response_body()
        self._interruptions += 1
        reason = (
            f"{type(error).__name__}: {error}"
            if error is not None
            else f"the response ended at byte {self._position} of {self._length}"
        )
        if self._interruptions >= self._retry_config.attempt:
            raise OperationalError(
                f"Reading the result stream of query {self._query_execution_id} was "
                f"interrupted {self._interruptions} times at byte {self._position}; "
                f"last: {reason}."
            ) from error
        _logger.warning(
            "Resuming the result stream of query %s at byte %d after %s.",
            self._query_execution_id,
            self._position,
            reason,
        )

    def _close_response_body(self) -> None:
        body, self._response_body = self._response_body, None
        if body is not None:
            try:
                body.close()
            except Exception:
                _logger.debug("Failed to close the result stream response.", exc_info=True)

    @override
    def close(self) -> None:
        """Close the body, releasing the connection of an unread response."""
        with self._lock:
            super().close()
            self._close_response_body()


class ResultStream:
    """Decodes the ``GetQueryResultStream`` result of a query into Arrow record batches.

    The request is sent on the first read; see :class:`ResultStreamBody` for the
    recovery from interruptions. Requires pyarrow.
    """

    # The size of the reads from the response.
    BUFFER_SIZE = 1024 * 1024

    def __init__(
        self,
        client: Any,
        query_execution_id: str,
        retry_config: RetryConfig,
        fall_back_on_denial: bool = False,
    ) -> None:
        """Initialize the stream; it sends no request.

        Args:
            client: The Athena client of the connection that ran the query.
            query_execution_id: The ID of the query execution whose result to read.
            retry_config: The retry configuration of the requests.
            fall_back_on_denial: Whether the caller reads the result from
                ``GetQueryResults`` when the first request is denied; see
                :class:`ResultStreamBody`.
        """
        self._query_execution_id = query_execution_id
        self._body = ResultStreamBody(client, query_execution_id, retry_config, fall_back_on_denial)
        self._reader: RecordBatchStreamReader | None = None

    def _open(self) -> RecordBatchStreamReader:
        """Open the decoder, which reads the schema of the stream.

        Returns:
            The decoder.

        Raises:
            OperationalError: If the request fails or the stream is not an Arrow IPC
                stream.
        """
        if self._reader is None:
            import pyarrow as pa

            try:
                self._reader = pa.ipc.open_stream(
                    io.BufferedReader(self._body, buffer_size=self.BUFFER_SIZE)
                )
            except OperationalError:
                raise
            except Exception as e:
                _logger.exception("Failed to read the result stream.")
                raise OperationalError(*e.args) from e
        return self._reader

    @property
    def schema(self) -> Schema:
        """The Arrow schema of the stream, read on first use.

        Raises:
            OperationalError: If reading the stream fails.
        """
        return self._open().schema

    def read_next_batch(self) -> RecordBatch | None:
        """Read the next record batch, which can be empty.

        Returns:
            The batch, or None at the end of the stream.

        Raises:
            OperationalError: If reading the stream fails.
        """
        reader = self._open()
        try:
            return reader.read_next_batch()
        except StopIteration:
            return None
        except OperationalError:
            raise
        except Exception as e:
            _logger.exception("Failed to read the result stream.")
            raise OperationalError(*e.args) from e

    def close(self) -> None:
        """Close the stream, releasing the connection of an unread response."""
        self._reader = None
        self._body.close()
