<!--
Copyright 2025 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

# PyAthena Development Guide for AI Assistants

## Project Overview

PyAthena is a Python DB API 2.0 (PEP 249) compliant client for Amazon Athena. See `pyproject.toml` for Python version support and dependencies.

Follow [CONTRIBUTING.md](CONTRIBUTING.md) and the [contribution guide](docs/contributing.md) for issue-first discussion, contributor validation, AI-assisted work, and new-file license headers.
Preserve existing and upstream copyright notices; do not apply the new original-file header to adapted code without checking provenance.

## Rules and Constraints

### Git Workflow

- **NEVER** commit directly to `master` — always create a feature branch and PR
- Create PRs as drafts: `gh pr create --draft`
- Use a dedicated worktree for each PR and follow the repository's PR template.
- For PR delivery, follow [development-workflow](.agents/skills/development-workflow/SKILL.md): create the draft, complete two distinct self-reviews, collect an independent review, then mark the PR Ready to start its AWS CI and confirm the result.
- Run [self-review](.agents/skills/self-review/SKILL.md) for behavior and implementation, then [self-review-round-two](.agents/skills/self-review-round-two/SKILL.md) for compatibility, operational consequences, and factual claims.
- Follow [independent-review](.agents/skills/independent-review/SKILL.md) after both rounds; Codex reviews Claude-authored changes, and Claude Code (`claude-opus-5-6`, profile `max`, effort `high`, never Enterprise) reviews Codex-authored ones.
- Post new review records inline on relevant diff lines using the GitHub review API's `comments` array with an empty review body; record repairs with the review-comment reply API.
- Use `gh` for GitHub operations, and write commits, PR text, and review comments in English.
- A commit that an agent wrote or helped write names the model and its version in a `Co-authored-by`, `Generated-by`, or `Assisted-by` trailer, never a bare `AI` or a tool name; a squash copies those trailers into its message ([AI-assisted contributions](docs/contributing.md#ai-assisted-contributions)).
- During PR delivery, fix the bugs and problems found while working as [Resolve found defects](.agents/skills/development-workflow/SKILL.md#resolve-found-defects) describes; an issue alone does not resolve them.
- A review-only request keeps its specified scope and side-effect limits; it does not start PR delivery.

### Agent Skill Entry Points

The canonical skill definitions live in `.agents/skills/`.
Claude Code loads the same definitions through linked `SKILL.md` files under `.claude/skills/`; `CLAUDE.md` also links to this guide.
Use `/development-workflow`, `/self-review`, `/self-review-round-two`, or `/independent-review` in Claude Code.
Edit the canonical files when maintaining these skills so both agents use the same procedure.

### Import Rules

- **NEVER** use runtime imports (inside functions, methods, or conditional blocks)
- All imports must be at the top of the file, after the license header
- Exception: the existing codebase uses runtime imports for optional dependencies (`pyarrow`, `pandas`, etc.) in source code. For new code, use `TYPE_CHECKING` instead when possible

### Code Quality — Always Run Before Committing

```bash
just format   # Auto-fix formatting and imports
just lint   # Python lint, format check, mypy, CloudFormation validation, and license headers
```

### Testing

```bash
# Run `just lint` first; of these recipes, only `just test pyathena` runs it for you
just test offline     # PyAthena tests that need no AWS, with no AWS credentials or .env
just test emulator    # Filesystem tests that use AWS, on a local AWS Emulator in Docker
just test offline-sqla 2.0     # SQLAlchemy tests that need no AWS on the latest 2.0 release (also 2.1, or a version)
just test pyathena    # PyAthena tests, including AWS integration (runs lint first)
just test sqla        # SQLAlchemy compliance suite
just test sqla-async  # SQLAlchemy async compliance suite
just test sqla-duckdb # SQLAlchemy compliance suite on Athena DuckDB
```

Run `just test offline` first; it needs no AWS credentials, and the testing guide's [offline section](docs/testing.md#run-the-tests-that-need-no-aws) describes its guard. When a change affects a request to AWS or how a result from AWS is read, also run the affected `aws` tests (`-m aws` with a path) against AWS. For a filesystem change, run `just test emulator` before them; it needs Docker, costs nothing, and does not replace the run on AWS.

Tests that use AWS require AWS environment variables. Use a `.env` file (gitignored):

```bash
AWS_DEFAULT_REGION=<region>
AWS_ATHENA_S3_STAGING_DIR=s3://<bucket>/<path>/
AWS_ATHENA_WORKGROUP=<workgroup>
AWS_ATHENA_SPARK_WORKGROUP=<spark-workgroup>
```

The test of `SparkConnectSession` on AWS uses `AWS_ATHENA_SPARK35_WORKGROUP` (Apache Spark version 3.5) and skips without it.
Its offline tests need the `spark` extra (`uv sync --group dev --extra spark`) and skip without it.

Tests on Athena DuckDB use `AWS_ATHENA_DUCKDB_WORKGROUP` (managed query results) and `AWS_ATHENA_DUCKDB_S3_WORKGROUP` (an S3 output location); each test skips without the one it needs, but `just test sqla-duckdb` and the tox environments `py*-sqla_duckdb` require the first.

In a git worktree, run `just worktree-env` once to link the main checkout's
gitignored `.env` into the worktree.

```bash
uv run --env-file .env pytest -n 1 tests/pyathena/test_cursor.py -v
```

- Tests mirror source structure under `tests/pyathena/`
- Use pytest fixtures from `conftest.py`
- New features require tests. SQLAlchemy dialect changes must pass the relevant PyAthena tests under `tests/pyathena/sqlalchemy/` as well as `just test sqla`; async changes also need `tests/pyathena/aio/sqlalchemy/` and `just test sqla-async`. Both PyAthena test directories are included in `just test pyathena`.

#### Test Conventions

- **Choose what to test** as described in [the testing guide](docs/testing.md#choose-what-to-test): each test protects a caller-observable contract that no other test checks with the same kind of evidence, and fails when that behavior is removed. Do not add trivial, coverage-only, duplicate, or implementation-detail tests.
- **Class-based tests** for integration tests that use fixtures (cursors, engines): `class TestCursor:` with methods like `def test_fetchone(self, cursor):`
- **Standalone functions** are the default for stateless helpers: `def test_to_struct_json_formats(input_value, expected):`. Unit tests may use a class when it groups the behavior of one object or meaningful common setup, such as `TestTypeSignatureParser`.
- Function-oriented utility tests may remain standalone even when they use AWS fixtures, as in `tests/pyathena/pandas/test_util.py`. Fixture use alone does not determine the grouping.
- Test file naming mirrors source: `pyathena/parser.py` → `tests/pyathena/test_parser.py`
- **Fixtures**: Cursor/engine fixtures are defined in `conftest.py` and injected by name (e.g., `cursor`, `engine`, `async_cursor`). Use `indirect=True` parametrization to pass connection options:

  ```python
  @pytest.mark.parametrize("engine", [{"driver": "rest"}], indirect=True)
  def test_query(self, engine):
      engine, conn = engine
  ```

- **Parametrize** with `@pytest.mark.parametrize(("input", "expected"), [...])` for data-driven tests
- Keep parameter definitions declarative. Build mocks, configured result sets, and one-shot readers during fixture setup or test execution. Pure values and framework type/expression objects may be constructed in parameter definitions.
- Make expected values independent of the implementation under test. A library comparison is appropriate when matching that library is the contract; describe intentional differences with explicit expected values.
- Preserve test IDs, parameter coverage, marks, fixture scopes, and resource cleanup when reorganizing tests. SQLAlchemy compliance tests retain their upstream class and plugin conventions and applicable attribution.
- **Integration tests** (need AWS) use cursor/engine fixtures with real Athena queries; **unit tests** (no AWS) call functions directly with test data
- A test that reaches AWS without a cursor, engine, or filesystem fixture requests `aws_test_schema` with `@pytest.mark.usefixtures`; pytest marks every test under `tests/pyathena/` that depends on it `aws`, and `-m "not aws" tests/pyathena/` selects the tests that need no AWS

### Markdown Lint

`docs/**/*.md`, `benchmarks/*.md`, `scripts/**/*.md`, `cloudformation/**/*.md`, `.agents/skills/**/*.md`, and project-root `*.md` files are linted with [rumdl](https://github.com/rvben/rumdl). The config lives at `.rumdl.toml`. CI runs lint + Sphinx build on PRs that touch docs (`.github/workflows/docs-lint.yaml`).

`rumdl` is pinned in `.mise.toml`, so [`mise`](https://mise.jdx.dev/) installs the exact version used in CI. Run locally:

```bash
mise install          # one-time: installs rumdl
just docs lint        # check
just docs format      # auto-fix what's possible
just docs check       # build the working tree's docs and fail on Sphinx warnings
just docs build       # build the Sphinx site (master and releases) under docs/_build/html
```

## Architecture — Key Design Decisions

These are non-obvious conventions that can't be discovered by reading code alone.

### PEP 249 Compliance

All cursor types must implement: `execute()`, `fetchone()`, `fetchmany()`, `fetchall()`, `close()`. New cursor features must follow the DB API 2.0 specification.

### Cursor Module Pattern

The default cursors are `cursor.py` and `async_cursor.py` directly under `pyathena/`. Each other cursor type has its own subpackage: `pandas/`, `arrow/`, `polars/`, and `s3fs/` share a structure of `cursor.py`, `async_cursor.py`, `converter.py`, and `result_set.py`, and `spark/` has `cursor.py`, `async_cursor.py`, `common.py`, and `session.py`, which is not a cursor. The asyncio cursors live under `aio/`: the default one in `aio/cursor.py`, and each other type in `aio/<type>/cursor.py`. When adding features, consider impact on all cursor types.

### Filesystem (fsspec) Compatibility

`pyathena/filesystem/s3.py` implements fsspec's `AbstractFileSystem`. When modifying:

- Match `s3fs` library behavior where possible (users migrate from it)
- Use `delimiter="/"` in S3 API calls to minimize requests
- Handle edge cases: empty paths, trailing slashes, bucket-only paths
- Import nothing from PyAthena outside `pyathena/filesystem/`; PyAthena-side helpers such as `pyathena.fs.s3_filesystem()` live outside the package (`tests/pyathena/filesystem/test_package.py` checks it)

### Version Management

Versions are derived from git tags via `hatch-vcs` — never edit `pyathena/_version.py` manually.

### Google-style Docstrings

Follow the [docstring rules](docs/contributing.md#write-docstrings), which `just lint` checks with ruff's pydocstyle rules for `pyathena/`.
Mark overrides with `pyathena.util.override` (`pyathena.filesystem.util.override` in `pyathena/filesystem/`) instead of repeating the base method's docstring.
