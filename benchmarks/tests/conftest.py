# Copyright 2026 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pytest


class TrialPipe:
    """The child's end of the pipe; the parent starts the measurement at once."""

    def __init__(self):
        self.events = []

    def send(self, value):
        self.events.append(value)

    def recv(self):
        return None

    def close(self):
        pass


@pytest.fixture
def trial_pipe():
    """The pipe of a trial whose worker runs in the test's process."""
    return TrialPipe()
