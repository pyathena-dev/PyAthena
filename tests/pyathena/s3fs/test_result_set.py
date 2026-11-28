# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

from collections.abc import Iterator
from io import BytesIO
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fsspec import AbstractFileSystem

from pyathena.error import OperationalError
from pyathena.filesystem.s3 import S3FileSystem
from pyathena.filesystem.s3_async import AioS3FileSystem
from pyathena.model import AthenaQueryExecution
from pyathena.s3fs.converter import DefaultS3FSTypeConverter
from pyathena.s3fs.reader import AthenaCSVReader, EmptyStringAsNullCSVReader
from pyathena.s3fs.result_set import AthenaS3FSResultSet
from pyathena.util import RetryConfig
from tests.pyathena.util import mock_connection


class _TupleCSVReader:
    """An independent implementation that returns tuples rather than lists."""

    def __init__(self, file_obj: Any, delimiter: str = ",") -> None:
        self._reader = AthenaCSVReader(file_obj, delimiter=delimiter)

    def __iter__(self) -> Iterator[tuple[str | None, ...]]:
        return self

    def __next__(self) -> tuple[str | None, ...]:
        return tuple(next(self._reader))

    def close(self) -> None:
        self._reader.close()


def _result_set(
    data,
    csv_reader,
    suffix=".csv",
    column_types=None,
    type_hints=None,
    stream=None,
    block_size=None,
    filesystem_class=None,
    connection=None,
):
    if filesystem_class is None:
        stream = stream or BytesIO(data.encode())
        filesystem = MagicMock()
        filesystem._open.return_value = stream
        filesystem_class = MagicMock(return_value=filesystem)
    connection = connection or mock_connection()
    connection.s3_client.head_object.return_value = {"ContentLength": len(data.encode())}
    connection.client.get_query_results.return_value = {
        "ResultSet": {
            "ResultSetMetadata": {
                "ColumnInfo": [
                    {
                        "Name": name,
                        "Type": col_type,
                        "Precision": 0,
                        "Scale": 0,
                        "Nullable": "UNKNOWN",
                    }
                    for name, col_type in zip(
                        ("null_col", "empty_col", "value_col"),
                        column_types or ("varchar", "varchar", "varchar"),
                        strict=True,
                    )
                ]
            },
            "Rows": [],
        }
    }
    result_set = AthenaS3FSResultSet(
        connection=connection,
        converter=DefaultS3FSTypeConverter(),
        query_execution=MagicMock(
            state=AthenaQueryExecution.STATE_SUCCEEDED,
            output_location=f"s3://bucket/query{suffix}",
            substatement_type="SELECT",
        ),
        arraysize=1,
        retry_config=RetryConfig(),
        block_size=block_size,
        csv_reader=csv_reader,
        filesystem_class=filesystem_class,
        result_set_type_hints=type_hints,
    )
    return result_set, stream


class _UserS3FileSystem(S3FileSystem):
    """A user's subclass, whose own cache settings apply."""


class _KeywordFileSystem(AbstractFileSystem):
    """A user's filesystem that is not PyAthena's and requires the documented keywords."""

    protocol = "keyword-test"
    data = b""

    def __init__(self, *, client, retry_config, default_block_size):
        super().__init__()
        self.client = client
        self.retry_config = retry_config
        self.default_block_size = default_block_size

    def _open(self, path, mode="rb", **kwargs):
        return BytesIO(self.data)


class _FailingCSVReader(_TupleCSVReader):
    """A reader that fails to read the header row."""

    def __next__(self) -> tuple[str | None, ...]:
        raise ValueError("unreadable header")


class _InterruptedCSVReader(_TupleCSVReader):
    """A reader interrupted while it reads the header row."""

    def __next__(self) -> tuple[str | None, ...]:
        raise KeyboardInterrupt


class TestAthenaS3FSResultSet:
    @pytest.mark.parametrize(
        ("block_size", "filesystem_class", "prefetch"),
        [
            (None, S3FileSystem, True),
            (None, AioS3FileSystem, True),
            (5 * 2**20, S3FileSystem, False),
            (None, _UserS3FileSystem, False),
        ],
        ids=["default", "aio", "block_size", "subclass"],
    )
    def test_csv_open_options(self, block_size, filesystem_class, prefetch):
        """PyAthena's filesystems read the CSV result in 32 MiB blocks with the background
        cache, which keeps two blocks, unless block_size is given.

        With block_size or a user's filesystem class, the file is opened with the
        filesystem's own settings.
        """
        data = "null_col,empty_col,value_col\n,,a\n"
        with patch.object(
            filesystem_class, "_open", autospec=True, return_value=BytesIO(data.encode())
        ) as open_file:
            result_set, _ = _result_set(
                data, None, block_size=block_size, filesystem_class=filesystem_class
            )
        with result_set:
            assert result_set.fetchall() == [(None, None, "a")]
        options = open_file.call_args.kwargs
        if prefetch:
            assert options["cache_type"] == "background"
            assert options["block_size"] == 32 * 2**20
            assert options["cache_options"] == {"maxblocks": 2}
        else:
            assert "cache_type" not in options
            assert "block_size" not in options

    @pytest.mark.parametrize(
        "filesystem_class",
        [S3FileSystem, AioS3FileSystem, _UserS3FileSystem],
        ids=["default", "aio", "subclass"],
    )
    def test_filesystem_client(self, filesystem_class):
        """Every filesystem_class reads the results with the connection's S3 client
        and retry policy, given as client and retry_config (GH-1386).
        """
        data = "null_col,empty_col,value_col\n,,a\n"
        with patch.object(
            filesystem_class, "_open", autospec=True, return_value=BytesIO(data.encode())
        ):
            result_set, _ = _result_set(data, None, filesystem_class=filesystem_class)
        with result_set:
            assert type(result_set._fs) is filesystem_class
            assert result_set._fs.core.client is result_set.connection.s3_client
            assert result_set._fs.core.retry_config is result_set.connection.retry_config

    @pytest.mark.parametrize(
        ("block_size", "expected"),
        [(None, AthenaS3FSResultSet.DEFAULT_BLOCK_SIZE), (5 * 2**20, 5 * 2**20)],
        ids=["default", "block_size"],
    )
    def test_other_filesystem_class(self, block_size, expected):
        """A filesystem class that is not PyAthena's gets the documented keywords and no
        others, and each result set gets its own instance (GH-1386).
        """
        data = "null_col,empty_col,value_col\n,,a\n"
        connection = mock_connection()
        with patch.object(_KeywordFileSystem, "data", data.encode()):
            result_sets = [
                _result_set(
                    data,
                    None,
                    block_size=block_size,
                    filesystem_class=_KeywordFileSystem,
                    connection=connection,
                )[0]
                for _ in range(2)
            ]
        first, second = (result_set._fs for result_set in result_sets)
        assert first is not second
        assert first.client is connection.s3_client
        assert first.retry_config is connection.retry_config
        assert first.default_block_size == expected
        for result_set in result_sets:
            with result_set:
                assert result_set.fetchall() == [(None, None, "a")]

    def test_reader_closes_at_end_of_results(self):
        """The reader is closed once every row has been read, before close().

        The test keeps the reader, so that only an explicit close closes the file.
        """
        readers = []

        class RecordingReader(AthenaCSVReader):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                readers.append(self)

        result_set, stream = _result_set("null_col,empty_col,value_col\n,,a\n", RecordingReader)
        assert result_set.fetchall() == [(None, None, "a")]
        assert readers
        assert stream.closed
        assert result_set.fetchone() is None
        result_set.close()

    def test_reader_failure_closes_file(self):
        """A failure to read the header row closes the file."""
        data = "null_col,empty_col,value_col\n"
        stream = BytesIO(data.encode())
        with pytest.raises(OperationalError):
            _result_set(data, _FailingCSVReader, stream=stream)
        assert stream.closed

    def test_reader_interrupt_closes_file(self):
        """GH-1208: an interrupt while reading the header row closes the file.

        The check runs while the exception is handled, as its traceback
        references the file, so that the garbage collector cannot close it
        instead.
        """
        data = "null_col,empty_col,value_col\n"
        stream = BytesIO(data.encode())
        try:
            _result_set(data, _InterruptedCSVReader, stream=stream)
        except KeyboardInterrupt:
            assert stream.closed
        else:
            pytest.fail("KeyboardInterrupt was not raised")

    @pytest.mark.parametrize(
        ("csv_reader", "expected_empty"),
        [
            (None, ""),
            (AthenaCSVReader, ""),
            (EmptyStringAsNullCSVReader, None),
            (_TupleCSVReader, ""),
        ],
    )
    @pytest.mark.parametrize(
        ("suffix", "data"),
        [
            (".csv", 'null_col,empty_col,value_col\n,"",text\nnext,"",last\n'),
            (".txt", '\t""\ttext\nnext\t""\tlast\n'),
        ],
    )
    def test_reader_null_conversion(self, csv_reader, expected_empty, suffix, data):
        result_set, stream = _result_set(data, csv_reader, suffix=suffix)
        with result_set:
            assert result_set.fetchmany() == [(None, expected_empty, "text")]
            assert result_set.fetchall() == [("next", expected_empty, "last")]
            assert result_set.fetchone() is None
            assert result_set.rownumber == 2
        assert stream.closed

    @pytest.mark.parametrize(
        ("csv_reader", "expected_empty"),
        [
            (AthenaCSVReader, ""),
            (EmptyStringAsNullCSVReader, None),
            (_TupleCSVReader, ""),
        ],
    )
    def test_reader_null_conversion_with_type_hints(self, csv_reader, expected_empty):
        result_set, stream = _result_set(
            'null_col,empty_col,value_col\n,"","[1, 2]"\n,"",\n',
            csv_reader,
            column_types=("varchar", "varchar", "array"),
            type_hints={"value_col": "array(integer)"},
        )
        with result_set:
            assert result_set.fetchall() == [
                (None, expected_empty, [1, 2]),
                (None, expected_empty, None),
            ]
        assert stream.closed

    @pytest.mark.parametrize("csv_reader", [AthenaCSVReader, EmptyStringAsNullCSVReader])
    def test_managed_results_preserve_api_values(self, csv_reader):
        """Managed results are read from GetQueryResults, whose first page has the header.

        The result set reads one row for the metadata, as Athena returns it, then the rows
        from the start.
        """
        rows = [
            {"Data": [{"VarCharValue": "value"}]},
            {"Data": [{"VarCharValue": ""}]},
            {"Data": [{}]},
        ]

        def get_query_results(**request: Any) -> dict[str, Any]:
            start = int(request.get("NextToken", 0))
            end = start + request["MaxResults"]
            response: dict[str, Any] = {
                "ResultSet": {
                    "ResultSetMetadata": {
                        "ColumnInfo": [
                            {
                                "Name": "value",
                                "Type": "varchar",
                                "Precision": 0,
                                "Scale": 0,
                                "Nullable": "UNKNOWN",
                            }
                        ]
                    },
                    "Rows": rows[start:end],
                }
            }
            if end < len(rows):
                response["NextToken"] = str(end)
            return response

        connection = MagicMock()
        connection.client.get_query_results.side_effect = get_query_results
        with AthenaS3FSResultSet(
            connection=connection,
            converter=DefaultS3FSTypeConverter(),
            query_execution=MagicMock(
                state=AthenaQueryExecution.STATE_SUCCEEDED, output_location=None
            ),
            arraysize=1,
            retry_config=RetryConfig(),
            csv_reader=csv_reader,
            filesystem_class=MagicMock(),
        ) as result_set:
            assert result_set.fetchall() == [("",), (None,)]
