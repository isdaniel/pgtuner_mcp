"""Helpers for putting database-supplied names into SQL *text* shown to a user.

Several tools return ready-to-run statements (``VACUUM``, ``REINDEX``,
``DROP INDEX``, ``ALTER TABLE ... SET COMPRESSION``, ``ROLLBACK PREPARED``)
built from names that live in the database. Those names are not trusted, so
they are quoted before they are put into the text.

These helpers are only for generated *text*. Statements the server itself
executes must keep using bound parameters or ``psycopg.sql``.
"""

from __future__ import annotations

import re

from pglast.keywords import COL_NAME_KEYWORDS, RESERVED_KEYWORDS, TYPE_FUNC_NAME_KEYWORDS

_SAFE_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*\Z")
# Same rule as PostgreSQL's quote_ident(): everything except plain unreserved
# keywords is quoted.
_QUOTE_KEYWORDS = frozenset(RESERVED_KEYWORDS) | frozenset(COL_NAME_KEYWORDS) | frozenset(TYPE_FUNC_NAME_KEYWORDS)
_LINE_BREAKS = re.compile(r"[\x00-\x1f\x7f\x85\u2028\u2029]+")


def quote_ident(name: object, *, always: bool = False) -> str:
    """Quote ``name`` as a SQL identifier, like PostgreSQL's ``quote_ident``.

    Plain lowercase names are returned unchanged, so ordinary output does not
    change. Pass ``always=True`` to quote unconditionally.
    """
    text = str(name)
    if not always and _SAFE_IDENTIFIER.match(text) and text not in _QUOTE_KEYWORDS:
        return text
    return '"' + text.replace('"', '""') + '"'


def quote_qualified(*parts: object, always: bool = False) -> str:
    """Quote and join ``schema.table``-style parts; empty parts are skipped."""
    return ".".join(quote_ident(p, always=always) for p in parts if p is not None and str(p) != "")


def quote_literal(value: object) -> str:
    """Quote ``value`` as a SQL string literal, like PostgreSQL's ``quote_literal``."""
    text = str(value)
    if "\\" in text:
        # E'' form: correct whatever standard_conforming_strings is set to.
        return "E'" + text.replace("\\", "\\\\").replace("'", "''") + "'"
    return "'" + text.replace("'", "''") + "'"


def comment_text(value: object) -> str:
    """Make ``value`` safe inside a ``-- line comment``.

    A line break would end the comment and turn the rest of the name into
    live SQL.
    """
    return _LINE_BREAKS.sub(" ", str(value))
