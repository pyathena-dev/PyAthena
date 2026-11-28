# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Readers of ``GetQueryResultStream`` results."""

from __future__ import annotations

from collections import abc
from collections.abc import Generator
from typing import TYPE_CHECKING, Any

from pyathena.arrow.util import get_chunks
from pyathena.stream.transport import ResultStream
from pyathena.util import override

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema, Table

    from pyathena.util import RetryConfig


class ResultStreamReader(abc.Iterator):  # type: ignore[type-arg]
    """Iterator over a ``GetQueryResultStream`` result as Arrow tables.

    The record batches of the stream are read as the tables are read, so memory
    use depends on the chunk size and on one record batch, not on the size of the
    result. With ``chunksize``, every table has ``chunksize`` rows except the last,
    which has the remaining rows; rows carry over from one record batch to the
    next. Without it, the whole result is one table. The tables have the Arrow
    types of the stream (see :mod:`pyathena.stream.util` for the types that pandas
    and Polars do not read).

    Unlike :class:`~pyathena.arrow.reader.ParquetChunkReader`, the reader sends its
    request when it is created, and reads the schema and the first record batch
    with rows, so that a failed request raises there and a result without rows is
    known (:attr:`is_empty`). The stream is closed at its end, on an exception, and
    by :meth:`close`.

    Example:
        >>> with ResultStreamReader(client, query_id, retry_config, chunksize=10_000) as reader:
        ...     for table in reader:
        ...         process(table)
    """

    def __init__(
        self,
        client: Any,
        query_execution_id: str,
        retry_config: RetryConfig,
        chunksize: int | None = None,
    ) -> None:
        """Open the result stream of a query and read its first record batch with rows.

        Args:
            client: The Athena client of the connection that ran the query.
            query_execution_id: The ID of the query execution whose result to read.
            retry_config: The retry configuration of the requests.
            chunksize: The number of rows of each table but the last; the whole
                result in one table if None.

        Raises:
            ValueError: If ``chunksize`` is not positive, before the request.
            OperationalError: If the request or reading the stream fails.
        """
        if chunksize is not None and chunksize < 1:
            raise ValueError(f"chunksize must be positive, got {chunksize}.")
        self._chunksize = chunksize
        self._stream = ResultStream(client, query_execution_id, retry_config)
        self._closed = False
        try:
            self._schema = self._stream.schema
            self._first = self._read_batch()
        except BaseException:
            self.close()
            raise
        self._is_empty = self._first is None
        self._tables = self._read_tables()
        if self._is_empty:
            # The end of the stream is read, and nothing is left to read.
            self.close()

    @property
    def schema(self) -> Schema:
        """The Arrow schema of the stream."""
        return self._schema

    @property
    def is_empty(self) -> bool:
        """Whether the result has no rows."""
        return self._is_empty

    @override
    def __next__(self) -> Table:
        """Read the next table.

        Returns:
            The next ``chunksize`` rows, the remaining rows at the end, or the whole
            result without ``chunksize``.

        Raises:
            StopIteration: When every row has been read, or the reader is closed.
            OperationalError: If reading the stream fails.
        """
        if self._closed:
            raise StopIteration
        try:
            return next(self._tables)
        except BaseException:
            # The end of the rows too.
            self.close()
            raise

    @override
    def __iter__(self) -> ResultStreamReader:
        """Return the reader itself."""
        return self

    def __enter__(self) -> ResultStreamReader:
        """Return the reader, which the context closes."""
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        """Close the reader."""
        self.close()

    def read_all(self) -> Table:
        """Read the rows that have not been read into one table, and close the reader.

        Returns:
            The table, without rows at the end of the result.

        Raises:
            OperationalError: If reading the stream fails.
        """
        import pyarrow as pa

        with self:
            batches = [batch for table in self for batch in table.to_batches()]
        return pa.Table.from_batches(batches, schema=self._schema)

    def close(self) -> None:
        """Close the stream, releasing the connection of its response; later reads read nothing.

        The stream can be closed from another thread while a table is read, which
        then fails.
        """
        self._closed = True
        self._first = None
        self._stream.close()

    def _read_batch(self) -> RecordBatch | None:
        """Read the next record batch with rows.

        Returns:
            The batch, or None at the end of the stream.
        """
        while (batch := self._stream.read_next_batch()) is not None:
            # The Arrow IPC format allows empty batches between others.
            if batch.num_rows:
                return batch
        return None

    def _read_batches(self) -> Generator[RecordBatch]:
        """Read the record batches with rows, from the first one.

        Yields:
            The record batches.
        """
        batch, self._first = self._first, None
        while batch is not None:
            yield batch
            batch = self._read_batch()

    def _read_tables(self) -> Generator[Table]:
        """Read the tables of ``chunksize`` rows, or the whole result in one table.

        Yields:
            The tables.
        """
        import pyarrow as pa

        if self._chunksize is None:
            batches = list(self._read_batches())
            if batches:
                yield pa.Table.from_batches(batches, schema=self._schema)
            return
        yield from get_chunks(self._read_batches(), self._chunksize)
