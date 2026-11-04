<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

# Athena DuckDB beta files

**Confidential (NDA and AWS Beta Service terms).**
This directory exists only in the private repository.
Delete it before any of this work is merged into `pyathena-dev/PyAthena`.

## Athena service model

`botocore-data/athena/2017-05-18/` holds the Athena service model of the pre-release AWS CLI v2 (2.39.4) from the beta guide's "AWS CLI v2 Source distribution" artifact, at `awscli/botocore/data/athena/2017-05-18/`.
Compared with botocore 1.43.102 it adds definitions, among them `GetQueryResultStream` and the `EngineVersion` parameter of `StartQueryExecution`.
It also changes the protocol of the whole Athena API from `json` to `rest-json`: every operation gets an HTTP method and path, such as `GET /query-executions/{QueryExecutionId}/results` for `GetQueryResults`.
So with this model, **every** Athena call in the tests uses `rest-json`, while users of a botocore release still use `json`.
Apart from these bindings and a regrouped `KmsKey` pattern, the existing definitions differ only in their documentation, such as the note that `StartQueryExecution` uses only the `Classifications` of `EngineConfiguration`.

botocore loads a model from the directories in `AWS_DATA_PATH` before its own data.
The test suite adds this directory to `AWS_DATA_PATH` in `tests/__init__.py`, so local runs and CI use the beta model.
For other use, such as a script or a REPL, set it yourself:

```bash
export AWS_DATA_PATH="$(git rev-parse --show-toplevel)/beta/botocore-data"
```

Replace the model with a newer one from the beta guide when AWS publishes one.
Remove this directory and the `tests/__init__.py` setting once a boto3/botocore release ships the model.
See pyathena-dev/PyAthena-private#6.
