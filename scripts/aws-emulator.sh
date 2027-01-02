#!/usr/bin/env bash
# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

# Run a command against a new AWS Emulator (https://github.com/aws/aws-emulator)
# in Docker, with an empty bucket for AWS_ATHENA_S3_STAGING_DIR, and remove the
# emulator afterwards:
#
#   scripts/aws-emulator.sh COMMAND [ARGUMENT...]
#
# AWS_DEFAULT_REGION must be set. `just test emulator` runs it in an
# environment without AWS settings. The proxy settings below then stop the
# clients that read them, such as boto3, from reaching any other host.

set -euo pipefail

PORT=9297

if (( $# == 0 )); then
    echo "usage: scripts/aws-emulator.sh COMMAND [ARGUMENT...]" >&2
    exit 2
fi

# CI sets PYATHENA_AWS_EMULATOR_BUILT when it has loaded the image from its cache.
# A build argument without a value takes that of the environment, if it is set.
# The run uses the ID of the image, because another run can move the tag.
image=pyathena-aws-emulator
if [[ -z "${PYATHENA_AWS_EMULATOR_BUILT:-}" ]]; then
    image=$(docker build --quiet --tag "$image" \
        --build-arg EMULATOR_VERSION --build-arg EMULATOR_SHA256 \
        - < "${BASH_SOURCE[0]%.sh}.Dockerfile")
fi

settings=$(mktemp -d)
container=pyathena-aws-emulator-${settings##*.}
cleanup() {
    trap '' INT TERM
    rm -rf "$settings"
    wait
    docker rm --force "$container" > /dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Ctrl-C must not interrupt docker while it creates the container, which could
# then appear after the cleanup. Job control gives docker its own process group,
# and the cleanup waits for it. The emulator keeps the objects in memory.
set -m
docker run --detach --name "$container" --memory=4g --publish "127.0.0.1::$PORT" \
    "$image" --port "$PORT" > /dev/null &
set +m
wait $!
address=$(docker port "$container" "$PORT/tcp" | head -n 1)

# The emulator generates a certificate and an access key at each start. Copy
# them, because Docker cannot mount every directory of the host.
ready=
for _ in $(seq 60); do
    if docker cp "$container:/tmp/.aws/emulator/$PORT/." "$settings" > /dev/null 2>&1 \
        && curl --silent --fail --max-time 2 --noproxy '*' --cacert "$settings/ca.pem" \
            --output /dev/null "https://$address/__admin/health"; then
        ready=1
        break
    fi
    sleep 0.5
done
if [[ -z "$ready" ]]; then
    echo "error: AWS Emulator did not start" >&2
    docker logs "$container" >&2
    exit 1
fi

unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE
unset HTTP_PROXY ALL_PROXY all_proxy
export http_proxy=http://offline.invalid https_proxy=http://offline.invalid
export HTTPS_PROXY=$https_proxy NO_PROXY=127.0.0.1 no_proxy=127.0.0.1
export AWS_ENDPOINT_URL="https://$address"
export AWS_SHARED_CREDENTIALS_FILE="$settings/emulator_credentials"
export AWS_CA_BUNDLE="$settings/ca.pem" SSL_CERT_FILE="$settings/ca.pem"
export AWS_DISABLE_HOST_PREFIX_INJECTION=true
export AWS_ATHENA_S3_STAGING_DIR=s3://pyathena-emulator/
export PYATHENA_TEST_AWS_EMULATOR=1 AWS_ATHENA_S3_VERSIONING_TESTS=1

uv run --no-sync --no-env-file python - <<'PYTHON'
import os

import boto3

client = boto3.client("s3")
client.create_bucket(
    Bucket="pyathena-emulator",
    CreateBucketConfiguration={"LocationConstraint": os.environ["AWS_DEFAULT_REGION"]},
)
PYTHON

"$@"
