# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

import pytest
from sqlalchemy import DDL, Column, Integer, Table, create_engine, event, inspect
from sqlalchemy.testing.fixtures import TablesTest

from tests.sqlalchemy.mixins import DropTablesOnFailedSetup


class TestDropTablesOnFailedSetup:
    """Fail a statement of a suite class's setup once, then set the class up again."""

    @pytest.fixture
    def engine(self):
        # As on Athena, a failed statement does not roll back the ones before it.
        engine = create_engine("sqlite://", isolation_level="AUTOCOMMIT")
        yield engine
        engine.dispose()

    def _fail_once(self, engine, prefix):
        """Fail the first statement that starts with the prefix; return the error."""
        error = RuntimeError(f"{prefix} failed")
        pending = [error]

        @event.listens_for(engine, "before_cursor_execute")
        def fail(conn, cursor, statement, parameters, context, executemany):
            if pending and statement.startswith(prefix):
                raise pending.pop()

        return error

    def _set_up(self, suite_class):
        suite_class._init_class()
        suite_class._setup_once_tables()

    def test_rerun_sends_statements_after_create_table(self, engine):
        class Tables(DropTablesOnFailedSetup, TablesTest):
            @classmethod
            def setup_bind(cls):
                return engine

            @classmethod
            def define_tables(cls, metadata):
                # The index stands for the comments, which SQLite does not have.
                Table("first", metadata, Column("id", Integer, index=True))
                Table("second", metadata, Column("id", Integer))

        error = self._fail_once(engine, "CREATE INDEX")
        with pytest.raises(RuntimeError) as caught:
            self._set_up(Tables)
        assert caught.value is error
        assert inspect(engine).get_table_names() == []

        self._set_up(Tables)
        inspector = inspect(engine)
        assert inspector.get_table_names() == ["first", "second"]
        assert [index["name"] for index in inspector.get_indexes("first")] == ["ix_first_id"]

    def test_rerun_creates_views_when_drop_fails(self, engine):
        class Views(DropTablesOnFailedSetup, TablesTest):
            @classmethod
            def setup_bind(cls):
                return engine

            @classmethod
            def define_tables(cls, metadata):
                Table("first", metadata, Column("id", Integer))
                for view in ("first_v", "second_v"):
                    create = DDL(f"CREATE VIEW {view} AS SELECT * FROM first")
                    event.listen(metadata, "after_create", create)
                    event.listen(metadata, "before_drop", DDL(f"DROP VIEW {view}"))

        error = self._fail_once(engine, "CREATE VIEW second_v")
        with pytest.raises(RuntimeError) as caught:
            self._set_up(Views)
        assert caught.value is error
        assert "no such view: second_v" in error.__notes__[0]

        self._set_up(Views)
        assert inspect(engine).get_view_names() == ["first_v", "second_v"]
