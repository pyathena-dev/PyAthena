# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pytest

import pyathena


@pytest.mark.parametrize(
    ("name", "base"),
    [
        ("Warning", Exception),
        ("Error", Exception),
        ("InterfaceError", pyathena.Error),
        ("DatabaseError", pyathena.Error),
        ("DataError", pyathena.DatabaseError),
        ("OperationalError", pyathena.DatabaseError),
        ("IntegrityError", pyathena.DatabaseError),
        ("InternalError", pyathena.DatabaseError),
        ("ProgrammingError", pyathena.DatabaseError),
        ("NotSupportedError", pyathena.DatabaseError),
    ],
)
def test_exceptions(name, base):
    # GH-1733: PEP 249 requires the module to have each exception, with this
    # inheritance; IntegrityError was missing.
    assert getattr(pyathena, name).__bases__ == (base,)
