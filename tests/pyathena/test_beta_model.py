# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import boto3

from tests import ENV


def test_athena_client_loads_beta_model():
    # The Athena DuckDB work needs operations and parameters that only the beta
    # model in beta/botocore-data defines, so the test client must load it.
    model = boto3.session.Session(region_name=ENV.region_name).client("athena").meta.service_model
    assert "GetQueryResultStream" in model.operation_names
    assert "EngineVersion" in model.operation_model("StartQueryExecution").input_shape.members
