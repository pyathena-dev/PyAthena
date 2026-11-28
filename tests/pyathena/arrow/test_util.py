# Copyright 2022 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pyarrow as pa
import pytest

from pyathena.arrow.util import get_athena_type, get_chunks, to_column_info


def test_to_column_info():
    schema = pa.schema(
        [
            pa.field("col_boolean", pa.bool_()),
            pa.field("col_tinyint", pa.int32()),
            pa.field("col_smallint", pa.int32()),
            pa.field("col_int", pa.int32()),
            pa.field("col_bigint", pa.int64()),
            pa.field("col_float", pa.float32()),
            pa.field("col_double", pa.float64()),
            pa.field("col_string", pa.string()),
            pa.field("col_varchar", pa.string()),
            pa.field("col_timestamp", pa.timestamp("ns")),
            pa.field("col_date", pa.date32()),
            pa.field("col_binary", pa.binary()),
            pa.field("col_array", pa.list_(pa.field("array_element", pa.int32()))),
            pa.field("col_map", pa.map_(pa.int32(), pa.field("entries", pa.int32()))),
            pa.field(
                "col_struct",
                pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.int32())]),
            ),
            pa.field("col_decimal", pa.decimal128(10, 1)),
        ]
    )
    assert to_column_info(schema) == (
        {
            "Name": "col_boolean",
            "Nullable": "NULLABLE",
            "Precision": 0,
            "Scale": 0,
            "Type": "boolean",
        },
        {
            "Name": "col_tinyint",
            "Nullable": "NULLABLE",
            "Precision": 10,
            "Scale": 0,
            "Type": "integer",
        },
        {
            "Name": "col_smallint",
            "Nullable": "NULLABLE",
            "Precision": 10,
            "Scale": 0,
            "Type": "integer",
        },
        {
            "Name": "col_int",
            "Nullable": "NULLABLE",
            "Precision": 10,
            "Scale": 0,
            "Type": "integer",
        },
        {
            "Name": "col_bigint",
            "Nullable": "NULLABLE",
            "Precision": 19,
            "Scale": 0,
            "Type": "bigint",
        },
        {
            "Name": "col_float",
            "Nullable": "NULLABLE",
            "Precision": 17,
            "Scale": 0,
            "Type": "float",
        },
        {
            "Name": "col_double",
            "Nullable": "NULLABLE",
            "Precision": 17,
            "Scale": 0,
            "Type": "double",
        },
        {
            "Name": "col_string",
            "Nullable": "NULLABLE",
            "Precision": 2147483647,
            "Scale": 0,
            "Type": "varchar",
        },
        {
            "Name": "col_varchar",
            "Nullable": "NULLABLE",
            "Precision": 2147483647,
            "Scale": 0,
            "Type": "varchar",
        },
        {
            "Name": "col_timestamp",
            "Nullable": "NULLABLE",
            "Precision": 3,
            "Scale": 0,
            "Type": "timestamp",
        },
        {
            "Name": "col_date",
            "Nullable": "NULLABLE",
            "Precision": 0,
            "Scale": 0,
            "Type": "date",
        },
        {
            "Name": "col_binary",
            "Nullable": "NULLABLE",
            "Precision": 1073741824,
            "Scale": 0,
            "Type": "varbinary",
        },
        {
            "Name": "col_array",
            "Nullable": "NULLABLE",
            "Precision": 0,
            "Scale": 0,
            "Type": "array",
        },
        {
            "Name": "col_map",
            "Nullable": "NULLABLE",
            "Precision": 0,
            "Scale": 0,
            "Type": "map",
        },
        {
            "Name": "col_struct",
            "Nullable": "NULLABLE",
            "Precision": 0,
            "Scale": 0,
            "Type": "row",
        },
        {
            "Name": "col_decimal",
            "Nullable": "NULLABLE",
            "Precision": 10,
            "Scale": 1,
            "Type": "decimal",
        },
    )


@pytest.mark.parametrize(
    ("type_", "expected"),
    [
        (pa.decimal32(9, 2), ("decimal", 9, 2)),
        (pa.decimal64(18, 3), ("decimal", 18, 3)),
        (pa.decimal128(38, 4), ("decimal", 38, 4)),
        (pa.decimal256(40, 5), ("decimal", 40, 5)),
    ],
)
def test_get_athena_type_decimal(type_, expected):
    assert get_athena_type(type_) == expected


@pytest.mark.parametrize(
    ("sizes", "size", "expected"),
    [
        ([3, 2, 4], 4, [[0, 1, 2, 3], [4, 5, 6, 7], [8]]),
        ([3, 2, 4], 9, [list(range(9))]),
        ([1, 1], 1, [[0], [1]]),
        ([], 2, []),
    ],
)
def test_get_chunks(sizes, size, expected):
    schema = pa.schema([("a", pa.int64())])
    batches = []
    start = 0
    for n in sizes:
        batches.append(
            pa.record_batch([pa.array(range(start, start + n), pa.int64())], schema=schema)
        )
        start += n
    chunks = list(get_chunks(iter(batches), size, schema))
    assert [chunk.column(0).to_pylist() for chunk in chunks] == expected
    assert all(chunk.schema == schema for chunk in chunks)


def test_get_chunks_rejects_chunksize_without_rows():
    schema = pa.schema([("a", pa.int64())])
    batch = pa.record_batch([pa.array([1], pa.int64())], schema=schema)
    with pytest.raises(ValueError, match="greater than zero"):
        list(get_chunks([batch], 0, schema))
