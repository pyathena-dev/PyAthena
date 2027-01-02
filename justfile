# Copyright 2024 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

# Pass recipe arguments to the shell as positional arguments ($1, "$@").
# This setting and test's lone star parameter keep the justfile readable by
# just releases before 1.29.0, which lack the [positional-arguments] attribute,
# and before 1.40.0, which reject a star parameter after a defaulted one.
set positional-arguments

RUFF_VERSION := "0.14.14"
TOX_VERSION := "4.34.1"
# Rerun a test once when Athena fails a query with a service-side error (#804).
PYTEST_RERUN := "--reruns 1 --rerun-show-tracebacks --only-rerun 'Amazon Athena experienced an internal error' --only-rerun 'Invalid S3 request'"

# List available recipes
default:
    @just --list

# Link the main checkout's gitignored .env into a worktree
worktree-env:
    scripts/worktree-env.sh

# Auto-fix formatting and imports
format:
    # TODO: https://github.com/astral-sh/uv/issues/5903
    uvx ruff@{{RUFF_VERSION}} check --select I --fix .
    uvx ruff@{{RUFF_VERSION}} format .

# Lint, format check, mypy, CloudFormation validation, and license headers
lint: license-headers
    uvx ruff@{{RUFF_VERSION}} check .
    uvx ruff@{{RUFF_VERSION}} format --check .
    uv run mypy .
    uv run cfn-lint cloudformation/*.yaml

# Check license headers
license-headers:
    uv run python scripts/check_license_headers.py

# Run tests: just test (pyathena|offline|emulator|offline-sqla SERIES|VERSION|sqla|sqla-async|sqla-duckdb)
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    target="${1-help}"
    if [[ "$target" == -* ]]; then target=help; fi
    if (( $# > 0 )); then shift; fi
    # The nested just would run arguments that the target does not take as
    # more recipes. offline-sqla takes a series or version; the others none.
    if [[ "$target" == offline-sqla ]]; then takes=1; else takes=0; fi
    if (( $# > takes )); then
      echo "error: unexpected arguments after \`just test $target\`: ${*:takes+1}" >&2
      exit 1
    fi
    # Bash before 4.1 (macOS's /bin/bash) takes an empty "$@" as unbound under
    # set -u; ${1+"$@"} expands to nothing there instead.
    just "_test-$target" ${1+"$@"}

_test-help:
    @echo "Usage: just test <target>"
    @echo ""
    @echo "Targets:"
    @echo "  pyathena    Run the PyAthena tests, including AWS integration tests (runs lint first)"
    @echo "  offline     Run the PyAthena tests that need no AWS, with no AWS credentials"
    @echo "  emulator    Run the filesystem tests that use AWS on AWS Emulator in Docker"
    @echo "  offline-sqla SERIES|VERSION"
    @echo "              Run the SQLAlchemy tests that need no AWS and collect the compliance"
    @echo "              suites on the latest release of a series, such as 2.0, or a version"
    @echo "  sqla        Run SQLAlchemy dialect tests"
    @echo "  sqla-async  Run SQLAlchemy async dialect tests"
    @echo "  sqla-duckdb Run SQLAlchemy dialect tests on Athena DuckDB"

_test-pyathena: lint
    uv run pytest -n 8 {{PYTEST_RERUN}} --cov pyathena --cov-report html --cov-report term tests/pyathena/

# Run a command with no AWS settings, for the tests that need no AWS and those
# on AWS Emulator. Sync the environment first, as uv run does, with the
# developer's settings. Then unset
# every AWS and fsspec setting and HTTP_PROXY, HTTPS_PROXY, and ALL_PROXY in
# either case, set NO_PROXY and no_proxy to '*', and give the four settings that
# tests/__init__.py requires placeholder values. A request made by accident
# carries credentials that no account accepts, and the clients that read
# AWS_ENDPOINT_URL send it to a reserved name that does not resolve (RFC 6761),
# with AWS_MAX_ATTEMPTS=1 and POLARS_CLOUD_MAX_RETRIES=0. uv must not load a
# .env file back.
_offline *command:
    #!/usr/bin/env bash
    set -euo pipefail
    uv run --no-env-file true
    for name in $(compgen -e AWS_) $(compgen -e FSSPEC_); do unset "$name"; done
    unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy
    export NO_PROXY='*' no_proxy='*'
    export AWS_DEFAULT_REGION=us-west-2
    export AWS_ATHENA_S3_STAGING_DIR=s3://pyathena-offline-placeholder/
    export AWS_ATHENA_WORKGROUP=offline AWS_ATHENA_SPARK_WORKGROUP=offline
    export AWS_ACCESS_KEY_ID=offline AWS_SECRET_ACCESS_KEY=offline
    export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null BOTO_CONFIG=/dev/null
    export AWS_EC2_METADATA_DISABLED=true FSSPEC_CONFIG_DIR=/dev/null
    export AWS_ENDPOINT_URL=https://offline.invalid AWS_MAX_ATTEMPTS=1 POLARS_CLOUD_MAX_RETRIES=0
    "$@"

_test-offline:
    @just _offline uv run --no-sync --no-env-file pytest -n auto -p no:rerunfailures -m "not aws" tests/pyathena/

# The filesystem tests that use AWS, on a local AWS Emulator. _offline removes
# the AWS settings, and the script sets those of the emulator.
_test-emulator:
    @just _offline scripts/aws-emulator.sh uv run --no-sync --no-env-file pytest -n 6 -p no:rerunfailures -m aws tests/pyathena/filesystem/

# The SQLAlchemy tests that need no AWS, and the collection of the compliance
# suites (which imports them without contacting AWS), on another SQLAlchemy:
# a series such as 2.0 runs its latest release that the extras allow, resolved
# by uv, and any other value is a version. The packages are resolved and cached
# before _offline removes the proxy settings, and the runs inside it use that
# cache only (--offline), so the recipe needs uv's cache.
_test-offline-sqla version:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "$1" =~ ^([0-9]+)\.([0-9]+)$ ]]; then
      series="sqlalchemy>=$1,<${BASH_REMATCH[1]}.$((BASH_REMATCH[2] + 1))"
      version=$(uv pip compile pyproject.toml --extra sqlalchemy --extra aiosqlalchemy \
        --constraint <(echo "$series") --resolution highest \
        --no-deps --no-header --no-annotate --quiet \
        | sed -n 's/^sqlalchemy==//p')
    else
      version="$1"
    fi
    with="sqlalchemy[asyncio]==$version"
    echo "SQLAlchemy $version"
    uv run --no-env-file --with "$with" true
    run=(uv run --offline --no-sync --no-env-file --with "$with")
    just _offline "${run[@]}" pytest -n auto -p no:rerunfailures -m "not aws" tests/pyathena/sqlalchemy/ tests/pyathena/aio/sqlalchemy/
    just _offline "${run[@]}" pytest -n 0 -p no:rerunfailures --collect-only -qq tests/sqlalchemy/
    just _offline "${run[@]}" pytest -n 0 -p no:rerunfailures --collect-only -qq tests/sqlalchemy/ --dburi async

_test-sqla:
    uv run pytest -n 8 {{PYTEST_RERUN}} --cov pyathena --cov-report html --cov-report term tests/sqlalchemy/

_test-sqla-async:
    uv run pytest -n 8 {{PYTEST_RERUN}} --cov pyathena --cov-report html --cov-report term tests/sqlalchemy/ --dburi async

_test-sqla-duckdb:
    uv run pytest -n 8 {{PYTEST_RERUN}} --cov pyathena --cov-report html --cov-report term tests/sqlalchemy/ --dburi duckdb

# Run tests across multiple Python versions with tox
tox:
    uvx tox@{{TOX_VERSION}} -c pyproject.toml run

# Docs: just docs (build|check|lint|format)
docs target="help":
    @just _docs-{{ if target =~ "^-" { "help" } else { target } }}

_docs-help:
    @echo "Usage: just docs <target>"
    @echo ""
    @echo "Targets:"
    @echo "  build   Build the Sphinx documentation site (docs/_build/html)"
    @echo "  check   Build the checked-out tree (docs/_build/current) and fail on warnings"
    @echo "  lint    Lint Markdown with rumdl"
    @echo "  format  Auto-fix Markdown with rumdl"

_docs-build:
    uv run sphinx-multiversion docs docs/_build/html
    echo '<meta http-equiv="refresh" content="0; url=./master/index.html">' > docs/_build/html/index.html
    cp docs/_root/404.html docs/_build/html/404.html
    echo 'pyathena.dev' > docs/_build/html/CNAME
    touch docs/_build/html/.nojekyll

# sphinx-multiversion builds master and the release tags, not the checked-out tree
_docs-check:
    uv run sphinx-build --fresh-env --fail-on-warning --keep-going -b html docs docs/_build/current

_docs-lint:
    mise exec -- rumdl check

_docs-format:
    mise exec -- rumdl check --fix

# Benchmark workspace member with its own Python 3.12 environments: benchmarks/.venv
# with Polars 1.x, benchmarks/.venv-polars2 with Polars 2.x, and benchmarks/.venv-s3fs
# with s3fs for the filesystem suite's s3fs API
BENCHMARK_RUN := "UV_PYTHON=3.12 uv run --directory benchmarks --locked"
BENCHMARK_UV := "UV_PROJECT_ENVIRONMENT='" + justfile_directory() + "/benchmarks/.venv' " + BENCHMARK_RUN
BENCHMARK_UV_POLARS2 := "UV_PROJECT_ENVIRONMENT='" + justfile_directory() + "/benchmarks/.venv-polars2' " + BENCHMARK_RUN + " --no-group polars1 --group polars2"
BENCHMARK_UV_S3FS := "UV_PROJECT_ENVIRONMENT='" + justfile_directory() + "/benchmarks/.venv-s3fs' " + BENCHMARK_RUN + " --no-group polars1 --group s3fs"

# Standalone benchmark checks; these do not execute Athena queries
benchmark target="lint":
    @just _benchmark-{{ target }}

_benchmark-format:
    uvx ruff@{{RUFF_VERSION}} check --config benchmarks/pyproject.toml --select I --fix benchmarks
    uvx ruff@{{RUFF_VERSION}} format --config benchmarks/pyproject.toml benchmarks

_benchmark-lint:
    uvx ruff@{{RUFF_VERSION}} check --config benchmarks/pyproject.toml benchmarks
    uvx ruff@{{RUFF_VERSION}} format --check --config benchmarks/pyproject.toml benchmarks
    {{BENCHMARK_UV}} mypy
    {{BENCHMARK_UV}} cfn-lint cloudformation/benchmark.yaml

_benchmark-test: _benchmark-lint
    {{BENCHMARK_UV}} pytest
    {{BENCHMARK_UV_POLARS2}} pytest
    {{BENCHMARK_UV_S3FS}} pytest

# Install development tools
tool:
    uv tool install ruff@{{RUFF_VERSION}}
    uv tool install tox@{{TOX_VERSION}} --with tox-uv --with tox-gh-actions

# Check repository scripts without accessing AWS
scripts: lint
    mise exec -- shellcheck scripts/*.sh
    mise exec -- actionlint
    uv run --locked python -m pytest scripts/tests/ -q
