# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""Trials on Athena DuckDB through the real cursors, with fake HTTP responses."""

import io
import json
from dataclasses import asdict
from urllib.parse import parse_qsl, urlsplit

import boto3
import pyarrow as pa
import pytest
from botocore.awsrequest import AWSResponse
from pyathena_bench.cases import Case, matrix
from pyathena_bench.config import Settings
from pyathena_bench.runner import worker

ROWS = 50
BATCH_ROWS = 20


class Raw(io.BytesIO):
    """A urllib3 response body."""

    def stream(self, **kwargs):
        yield self.read()


class FakeAthena:
    """Answers the HTTP requests of a session's Athena clients."""

    def __init__(self, interrupt=False, deny=False):
        self.interrupt = interrupt
        self.deny = deny
        self.started = []
        table = pa.table({"id": pa.array(range(ROWS), pa.int64())})
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table, max_chunksize=BATCH_ROWS)
        self.stream = sink.getvalue()

    def __call__(self, request, event_name, **kwargs):
        operation = event_name.rpartition(".")[2]
        if operation == "GetQueryResultStream":
            return self.respond_stream(request)
        # Only StartQueryExecution has a body; the others are GET requests.
        query = dict(parse_qsl(urlsplit(request.url).query))
        body = getattr(self, operation)(json.loads(request.body) if request.body else query)
        return self.response(request, 200, json.dumps(body).encode())

    def response(self, request, status, body, **headers):
        headers = {"content-length": str(len(body)), **headers}
        return AWSResponse(request.url, status, headers, Raw(body))

    def respond_stream(self, request):
        if self.deny:
            error = {"x-amzn-ErrorType": "AccessDeniedException"}
            return self.response(request, 400, b'{"Message": "denied"}', **error)
        size = len(self.stream)
        header = request.headers.get("Range")
        if header:
            value = header.decode() if isinstance(header, bytes) else header
            start = int(value.removeprefix("bytes=").rstrip("-"))
            rest = self.stream[start:]
            span = {"Content-Range": f"bytes {start}-{size - 1}/{size}"}
            return self.response(request, 206, rest, **span)
        body = self.stream[: size // 2] if self.interrupt else self.stream
        return self.response(request, 200, body, **{"content-length": str(size)})

    def StartQueryExecution(self, params):  # noqa: N802
        self.started.append(params)
        return {"QueryExecutionId": "q"}

    def GetQueryExecution(self, params):  # noqa: N802
        return {
            "QueryExecution": {
                "QueryExecutionId": "q",
                "Query": self.started[0]["QueryString"],
                "StatementType": "DML",
                "Status": {"State": "SUCCEEDED"},
                "EngineVersion": {"EffectiveEngineVersion": "DuckDB"},
                "Statistics": {"DpuConsumedInMillis": 7},
            }
        }

    def GetQueryResults(self, params):  # noqa: N802
        start = int(params.get("NextToken", 0))
        rows = [["id"], *([str(i)] for i in range(ROWS))]
        end = start + int(params["MaxResults"])
        column = {"Name": "id", "Type": "BIGINT", "Precision": 19, "Scale": 0}
        column["Nullable"] = "UNKNOWN"
        page = {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [column]},
                "Rows": [{"Data": [{"VarCharValue": v} for v in r]} for r in rows[start:end]],
            }
        }
        return {**page, "NextToken": str(end)} if end < len(rows) else page


@pytest.fixture
def run_trial(monkeypatch, trial_pipe):
    """Return a function that runs a trial's worker in this process."""
    # A connection without an output location must not take one from the environment.
    monkeypatch.setenv("AWS_ATHENA_S3_STAGING_DIR", "s3://environment/")

    def run(case, athena):
        session = boto3.Session(
            aws_access_key_id="testing", aws_secret_access_key="testing", region_name="us-west-2"
        )
        # After the observer, whose handlers then see each request first.
        session.events.register_last("before-send.athena", athena)
        monkeypatch.setattr("pyathena_bench.runner.session", lambda settings: session)
        payload = {
            "settings": asdict(Settings(poll_interval=0.01, executor_workers=2)),
            "case": asdict(case),
            "database": "scratch",
            "output": "",
            "temp_table": "temp",
            "workgroup": "duckdb",
            "sql": "SELECT id FROM t /* pyathena-bench r/t */",
            "expected_rows": ROWS,
        }
        worker(trial_pipe, payload)
        return trial_pipe.events[-1]["result"]

    return run


@pytest.mark.parametrize(
    "case",
    [
        c
        for c in matrix(Settings(arraysizes=[10], chunksizes=[15]), "single", "flat", "duckdb")
        if c.transport != "csv"
    ],
    ids=lambda c: c.id,
)
def test_each_case_reads_its_fetcher_and_records_the_requests(run_trial, case):
    athena = FakeAthena()
    result = run_trial(case, athena)
    assert result["status"] == "ok", result["queries"]
    [query] = result["queries"]
    assert query["result_fetcher"] == case.result_fetcher
    [started] = athena.started
    assert started["WorkGroup"] == "duckdb"
    assert started["EngineVersion"] == "DuckDB"
    assert started["QueryString"].endswith("/* pyathena-bench r/t */")
    assert "ResultConfiguration" not in started
    assert result["athena"][0]["statistics"] == {"DpuConsumedInMillis": 7}
    calls = result["api_calls"]
    # No GetWorkGroup request: the connection names the engine.
    assert set(calls) <= {
        "StartQueryExecution",
        "GetQueryExecution",
        "GetQueryResults",
        "GetQueryResultStream",
    }
    if case.transport == "api":
        # 51 rows with the labels, in pages of arraysize rows for the row cursors only;
        # the other cursors read one more page for the metadata.
        assert calls["GetQueryResults"] == (6 if case.family in {"cursor", "dict"} else 2)
        assert "GetQueryResultStream" not in calls
        assert "stream" not in result
        assert "stream_batches" not in result
    else:
        assert (calls["GetQueryResults"], calls["GetQueryResultStream"]) == (1, 1)
        assert result["stream"] == {"bytes": len(athena.stream), "resumed": 0}
        batches = result["stream_batches"]
        assert (batches["count"], batches["rows"], batches["max_rows"]) == (3, ROWS, BATCH_ROWS)
        assert batches["max_bytes"] == BATCH_ROWS * 8


def test_a_resumed_stream_is_counted_once_in_its_bytes(run_trial):
    athena = FakeAthena(interrupt=True)
    result = run_trial(Case("arrow", transport="stream", output="native", engine="duckdb"), athena)
    assert result["status"] == "ok", result["queries"]
    assert result["stream"] == {"bytes": len(athena.stream), "resumed": 1}
    assert result["api_calls"]["GetQueryResultStream"] == 2


def test_a_denied_stream_case_reads_no_rows_another_way(run_trial):
    result = run_trial(Case("cursor", transport="stream", engine="duckdb"), FakeAthena(deny=True))
    assert result["status"] == "error"
    assert "AccessDeniedException" in result["queries"][0]["error"]
    # The request for the metadata only.
    assert result["api_calls"]["GetQueryResults"] == 1


def test_an_auto_case_that_falls_back_is_an_error(run_trial):
    result = run_trial(Case("cursor", transport="auto", engine="duckdb"), FakeAthena(deny=True))
    assert result["status"] == "error"
    assert (
        "Expected the result fetcher GetQueryResultStream, got GetQueryResults"
        in (result["queries"][0]["error"])
    )
