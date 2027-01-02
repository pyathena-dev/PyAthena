---
# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT
name: development-workflow
description: Deliver a PyAthena change through a dedicated worktree, Draft PR, two distinct self-reviews, independent review, and current CI once marked Ready. Use when implementing or updating a PR, not for a bounded review-only request.
---

# PyAthena PR delivery

Read [AGENTS.md](../../../AGENTS.md) for repository commands and conventions.
User instructions determine scope and authorization; carry existing authorization forward without asking again.
Keep unrelated worktrees and changes intact.

## Prepare and publish

1. Establish the intended behavior and affected surfaces before editing.
   For a change to, or a refactor of, a caller-visible rule shared by more than one path, build the [differential check](#check-shared-behavior-differentially) first.
   Create one dedicated worktree per PR from the fetched `origin/master`, or from the agreed parent branch for a stacked PR.
2. Implement and validate the change using the applicable checks below.
   Inspect the complete diff, changed paths, and deletions before committing and pushing.
   Keep credentials, `.env`, temporary scripts, and raw review artifacts outside tracked files.
3. Read `.github/PULL_REQUEST_TEMPLATE.md` and create the PR with `gh pr create --draft`.
   Write WHAT and WHY around the final behavior and include validation and its limits.
   Pass multiline text through a temporary file with `--body-file`.
4. Complete [self-review](../self-review/SKILL.md), then [self-review-round-two](../self-review-round-two/SKILL.md), fixing verified findings and validating affected behavior.
5. Collect [independent-review](../independent-review/SKILL.md).
   Repairs pass through both self-review perspectives and an independent follow-up, until a pass returns no [valid finding](#judge-review-findings).
6. Draft PRs run only the offline checks and, for the filesystem, the AWS Emulator workflow; `gh pr ready` starts the AWS jobs.
   Before it, confirm the published head matches the reviewed head, these checks have completed successfully, and the PR has no merge conflict.
   After it, check the current PR with `gh pr view` and `gh pr checks`, and confirm all applicable checks have completed successfully.
   If an AWS job fails, return the PR to Draft with `gh pr ready --undo` until the failure is resolved.
   To obtain AWS results while the PR is still Draft, dispatch the Test workflow on its branch.
   Pending, cancelled, missing expected checks, and `UNKNOWN` mergeability do not establish readiness.
   Explain intentionally skipped jobs from workflow conditions; a passing rerun of one failed job does not make the remaining failures pass.
   Keep the PR Draft while required review or validation remains incomplete, unless the user explicitly changes that requirement.
   Merging requires the user's instruction.

## Judge review findings

Verify each finding of a self-review or an independent review against the code, then judge whether it is valid.
A finding is valid when it shows one of these:

- Data that supported use loses, corrupts, or writes to or deletes from the wrong place, however rare the case.
- A wrong result, failure, resource leak, or clear slowdown that ordinary use of a supported feature reaches.
- Credentials or other private data that the change exposes.
- A false or obsolete statement in the documentation, docstrings, comments, commit messages, or PR description.
- A behavior that the PR adds, changes, or restores and that no test protects, where [Choose what to test](../../../docs/testing.md#choose-what-to-test) calls for one.
- A requirement of this workflow or a rule in `AGENTS.md` that the PR does not meet, such as a missing or unexpected difference in the [differential check](#check-shared-behavior-differentially).

Reject any other finding, such as one that the code disproves, that needs unsupported use, or that only contrived input reaches without harm to data.
Record the reason in the review record; do not repair it or open an issue for it.
An optional simplification is not a defect: apply it within the scope of the PR or leave it, and it does not keep the review open.
The number of review passes is not fixed: review is complete when a pass returns no valid finding, even if it returns findings that are rejected.

## Resolve found defects

During PR delivery, resolve a bug or problem found while working, including a [valid finding](#judge-review-findings) of a review, instead of only recording it.
First check whether an issue already tracks it, and comment what you found there; when another session works on that issue, leave the fix to that session.
Fix it in the current PR when it lies in the code path that the PR changes, or in the PR's documentation, tests, commit messages, or description, and its fix needs no new design decision.
Otherwise, use the tracking issue or open one, and fix it in the same session through its own PR, unless the user defers it.
Reach agreement on the approach first where [the contribution guide](../../../docs/contributing.md) requires it.
When the current PR is not correct without that fix, keep the current PR Draft until the fix is in the current PR or in the branch it merges into.
An issue records a problem; it does not resolve it.

Before presenting a design decision to the user, consult two reviewers in parallel when they are available, and give both the same facts and options.
One is another model of the author's family: Claude Opus and Claude Fable for each other, or the Codex models astra and sol for each other.
The other is an agent of the other family: Codex for a Claude author, and Claude for a Codex author.
Present each decision with both views and a recommendation; when a reviewer is unavailable, say which one, and wait for it unless the user agrees to proceed without it.

## Validate the affected behavior

Run `just format` and `just lint` before committing; lint precedes tests.
Choose tests from the affected contracts and callers, and record the actual commands, results, and omissions.
New behavior needs regression coverage that can fail for the original defect.
Prefer existing fixtures and integration classes; do not build a parallel mock framework just to mirror the implementation.

| Changed surface | Validation to consider |
|---|---|
| Cursor, result set, converter, or shared utility | Affected `tests/pyathena/` tests and relevant synchronous, asynchronous, and optional dependency backends |
| SQLAlchemy dialect | Relevant PyAthena tests in `tests/pyathena/sqlalchemy/` plus `just test sqla`; also `tests/pyathena/aio/sqlalchemy/` and `just test sqla-async` for shared reflection or async paths. Both PyAthena directories are included in `just test pyathena`. |
| Filesystem | Affected S3 filesystem tests, including listing and path boundaries |
| Documentation | `just docs lint`; `just docs check` for rendered documentation changes |
| Agent skills | `just docs lint`; inspect links and walk through realistic workflow scenarios |
| Dependency, packaging, or CI configuration | Affected build/install checks and supported Python/dependency combinations from `pyproject.toml`, `uv.lock`, and CI |

The `tests/pyathena/` directory includes AWS integration tests; `just test offline` runs its tests that need no AWS without credentials, and `-m aws` with a path selects the AWS tests that a change affects.
`just test emulator` runs those of the filesystem on a local AWS Emulator without charges; it does not replace the run on AWS.
Before a live AWS run or CI retry, inspect active Test and Release workflows with `gh run list --workflow test.yaml` and `gh run list --workflow release.yaml`, and check known local test runs.
The Release workflow runs every AWS suite; a Test run that a `pull_request` event started for a Draft PR runs only the offline checks, while a dispatched run uses AWS.
Separate worktrees do not isolate AWS accounts, quotas, or shared test resources.
In the maintainer's AWS account, at most two test runs that use AWS may overlap, counting local runs, CI runs, and full suites alike; when two are already running, wait for one to finish.
Marking a PR Ready counts as starting a run when it starts AWS jobs.
In any other account, follow [the testing guide](../../../docs/testing.md), which says not to overlap test runs that share AWS resources or quota.
Use targeted `-n 1` runs while iterating, and complete the required suite coverage before Ready.
Use `just worktree-env` and `uv run --env-file .env pytest ...` to load the worktree environment without printing credentials.
For a full recipe, use `uv run --env-file .env just test sqla` (or `sqla-async`); linking `.env` alone does not export its variables to `just`.
Do not cancel someone else's run or increase retry limits merely to obtain green CI.
After a failure, identify the failing API, error, retry layer, and run before deciding whether a retry is informative.
Markdown-only changes need no live AWS tests; inspect the actual workflow path filters when interpreting absent jobs.

## Check shared behavior differentially

A change to a caller-visible rule shared by more than one path, such as path normalization or parsing, path pairing, cache keys, request parameter selection, or a default shared by synchronous and asynchronous variants, needs a differential check; so does a refactor meant to leave such a rule unchanged.
Build it before implementing, from a matrix of the inputs that the change targets and the neighboring inputs that it must leave unchanged.
Cover the public operations that consume the rule, synchronous and asynchronous variants, and subclasses or configurations that the rule reads.
Run the same matrix through the merge base and the branch, giving each case the same initial fake-service state and an empty request log, and compare the results, exceptions, and requests of each case.
Run it twice on the merge base first.
Make an order-dependent case deterministic with a fixed schedule that keeps any concurrency the contract depends on, not by serializing the code under test, and record how.
With the agreed design, write down the expected difference of each intended row: its result, exception, and requests.
Rerun the check after the implementation and after every repair.
Every expected difference must appear; any other difference, including an extra one in an intended row, is a defect to fix or a design change to agree, not a review finding to wait for.
The harness is a temporary comparison tool, not a test suite: keep it in a per-task OS temporary directory, run it without the test suite's AWS session setup (the `aws_test_schema` fixture), which creates AWS resources, record its matrix and result in the PR, and give the matrix to reviewers.
Regression tests still follow the rules above for every behavior that the change adds, changes, or restores.

## Freeze review scope and preserve evidence

For each round, obtain the PR's actual base branch and published head with `gh pr view --json baseRefName,headRefOid`.
Fetch the relevant refs, confirm local HEAD matches the published head, and resolve `git merge-base <head> <fetched-base-branch-tip>` once.
In review commands and records, `<base>` means that merge-base SHA, not the current base-branch tip.
Use literal full merge-base and head SHAs in `git diff <base>..<head>` and in the record.
For a stacked PR, this base comes from its parent branch, not `master`.
Inventory every changed file and the behavior, public contract, tests, and factual claims that need checking.

Each round's initial pass covers the full inventory.
After that round has completed, a narrow repair may use `git range-diff <old-base>..<old-head> <new-base>..<new-head>` and trace the changed hunks into affected callers, tests, and claims.
Verify both old objects with `git cat-file -e <sha>^{commit}` first; missing objects or expanded contracts require a full pass.
A round-one repair does not narrow round two's first pass.
After rebasing, inspect upstream changes that affect those contracts even if the patch series is unchanged; rerun affected checks and obtain current CI.
Do not substitute a tree diff between rebased heads or reset a branch to a moving base to squash it.
When rewriting a published branch is necessary, verify the expected remote head and use an explicit `--force-with-lease=<ref>:<expected-sha>`.

Record each round separately: perspective, full base/head SHAs, covered surfaces, `CLEAN` or `FINDINGS`, concrete scenarios with `file:line`, repairs, and the deferrals that the user decided.
`CLEAN` means no valid findings within the stated scope, not that unrun tests passed.
Publish review records as inline comments on relevant diff lines through `gh api repos/OWNER/REPO/pulls/NUMBER/reviews`, using a `comments` array and an empty review body.
Use `event: COMMENT`, not approval of your own PR, and store the JSON request in a temporary file passed with `--input`.
For a clean round, anchor its evidence to a relevant changed line.
Record a repair in its existing thread using `POST repos/OWNER/REPO/pulls/NUMBER/comments/COMMENT_ID/replies` with a `body` field; `COMMENT_ID` must identify the thread's top-level comment, which has no `in_reply_to_id`.
Replies do not use the review request's `comments` array, and GitHub does not support replying to another reply.
For a finding outside the diff, anchor to the related changed line and name the actual `file:line` in the comment; GitHub rejects line anchors outside the diff.
If the user's review-only scope prohibits posting, keep the result in the response instead.

This workflow takes its review sequence and scope tracking from the [flink-connector-gcp skills at aad72cd8](https://github.com/flink-gcp/flink-connector-gcp/tree/aad72cd8e52cec7bdb25c958bf61dc820a549054/.agents/skills), with PyAthena-specific review and validation guidance.
