<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

# Contributing

Contributions, including AI-assisted contributions, are welcome.
A commit that an AI model wrote or helped write names the model and its version in a commit trailer, as the contribution guide describes; pull requests that appear to be AI-generated but carry no such trailer are closed without review.
Except for trivial fixes such as typos, [start with an issue](https://github.com/pyathena-dev/PyAthena/issues/new/choose) and agree on the problem and approach before implementing a change.

Contributors are responsible for understanding, testing, and maintaining their proposed changes through review.
Changes to AWS behavior require relevant integration tests in the contributor's own AWS environment; external-fork pull requests must not be run against the project's AWS environment.
If you cannot perform the required validation, discuss that in the issue before starting implementation.

Read the [contribution guide](docs/contributing.md) for the review, AI disclosure, validation, licensing, and new-file header requirements, and the [testing guide](docs/testing.md) for environment setup and commands.
