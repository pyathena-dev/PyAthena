# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT


class DropTablesOnFailedSetup:
    """Drop a compliance class's tables when its class setup fails.

    SQLAlchemy's ``TablesTest`` registers the class teardown that drops the tables
    only after the whole class setup succeeds. When a statement fails after a
    ``CREATE TABLE``, a rerun would skip the table that exists and never send the
    statements that follow it, such as comments. A table left behind would also
    break a later class on the same worker that defines a table of the same name
    differently. Mix this into classes that send statements after their
    ``CREATE TABLE`` statements.
    """

    @classmethod
    def _setup_once_tables(cls):
        cls._drop_tables_on_failure(super()._setup_once_tables)  # type: ignore[misc]

    @classmethod
    def _setup_once_inserts(cls):
        cls._drop_tables_on_failure(super()._setup_once_inserts)  # type: ignore[misc]

    @classmethod
    def _drop_tables_on_failure(cls, setup):
        """Run a step of the class setup, dropping the class's tables if it fails.

        Args:
            setup: The step to run.

        Raises:
            BaseException: Whatever the step raised, since the rerun filter matches on
                it. An error of the drop is added to it as a note.
        """
        try:
            setup()
        except BaseException as error:
            try:
                cls._tables_metadata.drop_all(cls.bind)  # type: ignore[attr-defined]
            except Exception as drop_error:
                # The suite drops its views without IF EXISTS before the tables, so
                # this fails when a view was not created. The views created before it
                # are dropped by then, which lets a rerun create all of them. The
                # tables stay; they are complete, since the suite has views only on
                # Athena engine version 3, where CREATE TABLE includes the comments.
                error.add_note(f"Dropping the tables also failed: {drop_error!r}")
            raise


class InsertFixtureRowsOnce(DropTablesOnFailedSetup):
    """Insert a compliance class's fixture rows once instead of around every test.

    SQLAlchemy's ``TablesTest`` inserts the fixture rows before each test and
    deletes them after it; on Athena each of those statements is an Iceberg
    commit. Mix this into classes whose tests only read their fixture rows.
    """

    run_inserts = "once"
    run_deletes = None
