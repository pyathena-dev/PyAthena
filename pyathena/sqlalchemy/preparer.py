# Copyright 2020 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

"""SQLAlchemy identifier preparers for Athena DML and DDL statements."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy.sql.compiler import ILLEGAL_INITIAL_CHARACTERS, IdentifierPreparer

from pyathena.sqlalchemy.constants import (
    DDL_RESERVED_WORDS,
    DUCKDB_RESERVED_WORDS,
    SELECT_STATEMENT_RESERVED_WORDS,
)

if TYPE_CHECKING:
    from sqlalchemy import Dialect


class AthenaDMLIdentifierPreparer(IdentifierPreparer):
    """Identifier preparer for Athena DML (SELECT, INSERT, etc.) statements.

    This preparer handles quoting and escaping of identifiers in DML statements.
    It uses double quotes for identifiers and recognizes Athena's SELECT
    statement reserved words to determine when quoting is necessary.

    Athena parses DML with Trino, which differs from the Hive syntax of most
    DDL (backticks). ``AthenaDDLCompiler`` also uses this preparer for the DDL
    statements that Athena parses with Trino.

    See Also:
        :class:`AthenaDDLIdentifierPreparer`: Preparer for DDL statements.
        AWS Athena Reserved Words:
        https://docs.aws.amazon.com/athena/latest/ug/reserved-words.html
    """

    reserved_words: set[str] = SELECT_STATEMENT_RESERVED_WORDS


class AthenaDDLIdentifierPreparer(IdentifierPreparer):
    """Identifier preparer for the Athena DDL statements that Hive parses.

    This preparer handles quoting and escaping of identifiers in DDL statements
    such as ``CREATE TABLE``, ``ALTER TABLE``, and ``DROP TABLE``.
    It uses backticks for identifiers (Hive convention) rather than double
    quotes (Presto/Trino convention used in DML).

    Key differences from DML preparer:
    - Uses backtick (`) as the quote character
    - Recognizes DDL-specific reserved words
    - Treats underscore (_) as an illegal initial character

    See Also:
        :class:`AthenaDMLIdentifierPreparer`: Preparer for DML statements.
        AWS Athena DDL Reserved Words:
        https://docs.aws.amazon.com/athena/latest/ug/reserved-words.html
    """

    reserved_words = DDL_RESERVED_WORDS
    illegal_initial_characters = ILLEGAL_INITIAL_CHARACTERS.union("_")

    def __init__(
        self,
        dialect: Dialect,
        initial_quote: str = "`",
        final_quote: str | None = None,
        escape_quote: str = "`",
        quote_case_sensitive_collations: bool = True,
        omit_schema: bool = False,
    ):
        """Initialize the preparer with backtick quoting by default.

        Args:
            dialect: The dialect that uses this preparer.
            initial_quote: Character that begins a delimited identifier.
            final_quote: Character that ends a delimited identifier. ``None``
                uses ``initial_quote``.
            escape_quote: Character that escapes a quote inside an identifier.
            quote_case_sensitive_collations: Forwarded to ``IdentifierPreparer``.
            omit_schema: Do not prepend the schema name to identifiers.
        """
        super().__init__(
            dialect=dialect,
            initial_quote=initial_quote,
            final_quote=final_quote,
            escape_quote=escape_quote,
            quote_case_sensitive_collations=quote_case_sensitive_collations,
            omit_schema=omit_schema,
        )


class AthenaDuckDBIdentifierPreparer(IdentifierPreparer):
    """Identifier preparer for the statements of Athena DuckDB.

    DuckDB quotes identifiers with double quotes in DDL and DML statements
    alike, so this preparer serves both. It quotes the keywords that DuckDB
    does not accept as table or column names.

    See Also:
        :class:`AthenaDMLIdentifierPreparer`: Preparer for Athena engine version 3 DML.
        :class:`AthenaDDLIdentifierPreparer`: Preparer for Athena engine version 3 DDL.
    """

    reserved_words: set[str] = DUCKDB_RESERVED_WORDS
