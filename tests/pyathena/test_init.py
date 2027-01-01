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
        ("Warning", "Exception"),
        ("Error", "Exception"),
        ("InterfaceError", "Error"),
        ("DatabaseError", "Error"),
        ("DataError", "DatabaseError"),
        ("OperationalError", "DatabaseError"),
        ("IntegrityError", "DatabaseError"),
        ("InternalError", "DatabaseError"),
        ("ProgrammingError", "DatabaseError"),
        ("NotSupportedError", "DatabaseError"),
    ],
)
def test_exceptions(name, base):
    # GH-1733: PEP 249 requires the module to have each exception, with this
    # inheritance; IntegrityError was missing.
    assert [cls.__name__ for cls in getattr(pyathena, name).__bases__] == [base]
