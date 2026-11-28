# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pyarrow as pa
import pytest

from pyathena.error import OperationalError
from pyathena.stream.reader import ResultStreamReader
from pyathena.util import RetryConfig
from tests.pyathena.util import (
    answered_result_stream,
    placeholder_connection,
    result_stream_data,
)

_SCHEMA = pa.schema([("a", pa.int64())])


def _data(*sizes):
    """A stream of the column ``a``: batches of the given numbers of rows, counting up."""
    batches = []
    start = 0
    for size in sizes:
        batches.append([pa.array(range(start, start + size), pa.int64())])
        start += size
    return result_stream_data(_SCHEMA, *batches)


class TestResultStreamReader:
    """Tests for reading a result stream in tables of a fixed number of rows."""

    @pytest.fixture
    def conn(self):
        return placeholder_connection()

    def _reader(self, conn, chunksize=None):
        return ResultStreamReader(conn.client, "query-id", RetryConfig(), chunksize)

    @pytest.mark.parametrize(
        ("chunksize", "expected"),
        [(1, [1] * 9), (4, [4, 4, 1]), (3, [3, 3, 3]), (9, [9]), (100, [9]), (None, [9])],
    )
    def test_chunk_sizes(self, conn, chunksize, expected):
        # An empty batch between others, and rows that carry over between batches.
        with answered_result_stream(conn, [], _data(3, 0, 2, 4)) as requests:
            with self._reader(conn, chunksize) as reader:
                assert reader.schema == _SCHEMA
                assert not reader.is_empty
                tables = list(reader)
            assert [body.closed for body in requests.bodies] == [True]
        assert [t.num_rows for t in tables] == expected
        assert pa.concat_tables(tables).column("a").to_pylist() == list(range(9))

    def test_reads_batches_as_tables_are_read(self, conn):
        # The stream ends inside its second record batch.
        with answered_result_stream(conn, [], _data(1, 1)[:-20]) as requests:
            reader = self._reader(conn, chunksize=1)
            assert next(reader).column("a").to_pylist() == [0]
            with pytest.raises(OperationalError):
                next(reader)
            # The failed read closes the stream.
            assert [body.closed for body in requests.bodies] == [True]
            assert list(reader) == []

    @pytest.mark.parametrize("chunksize", [None, 2])
    def test_read_all_reads_the_rest(self, conn, chunksize):
        with answered_result_stream(conn, [], _data(3, 2)) as requests:
            reader = self._reader(conn, chunksize)
            if chunksize:
                next(reader)
            table = reader.read_all()
            assert [body.closed for body in requests.bodies] == [True]
        assert table.schema == _SCHEMA
        assert table.column("a").to_pylist() == list(range(chunksize or 0, 5))

    def test_result_without_rows(self, conn):
        with answered_result_stream(conn, [], _data(0)) as requests:
            reader = self._reader(conn, chunksize=2)
            assert reader.is_empty
            # Nothing is left to read, and the stream is closed.
            assert [body.closed for body in requests.bodies] == [True]
            assert list(reader) == []
            table = reader.read_all()
        assert table.schema == _SCHEMA
        assert table.num_rows == 0

    def test_close_while_reading(self, conn):
        with answered_result_stream(conn, [], _data(1, 1, 1)) as requests:
            reader = self._reader(conn, chunksize=1)
            next(reader)
            reader.close()
            assert [body.closed for body in requests.bodies] == [True]
            # The rows that are left are not read.
            assert list(reader) == []

    def test_close_before_reading(self, conn):
        with answered_result_stream(conn, [], _data(1, 1)) as requests:
            reader = self._reader(conn, chunksize=1)
            assert [body.closed for body in requests.bodies] == [False]
            reader.close()
            assert [body.closed for body in requests.bodies] == [True]
            reader.close()
            assert list(reader) == []

    def test_failed_request_raises_and_closes(self, conn):
        with answered_result_stream(conn, [], b"not an Arrow stream") as requests:
            with pytest.raises(OperationalError):
                self._reader(conn)
            assert [body.closed for body in requests.bodies] == [True]

    def test_rejects_chunksize_without_rows(self, conn):
        with (
            answered_result_stream(conn, [], _data(1)) as requests,
            pytest.raises(ValueError, match="positive"),
        ):
            self._reader(conn, chunksize=0)
        assert requests == []
