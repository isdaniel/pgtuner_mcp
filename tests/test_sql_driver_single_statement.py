"""Caller-supplied SQL on the read-only path must be exactly one statement.

``analyze_query``, ``explain_with_indexes`` and ``manage_hypothetical_indexes``
interpolate caller text into an ``EXPLAIN (...)`` statement. Parameter-less text
is sent with the simple query protocol, which accepts several statements, so
the driver refuses anything that is not exactly one statement before a single
byte reaches the database.
"""

from __future__ import annotations

import subprocess
import sys
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pgtuner_mcp.services.hypopg_service import HypoPGService
from pgtuner_mcp.services.sql_driver import SqlDriver, ensure_single_statement
from pgtuner_mcp.tools.tools_index import ExplainQueryToolHandler, HypoPGToolHandler
from pgtuner_mcp.tools.tools_performance import AnalyzeQueryToolHandler

# Several statements in one string, with comments / whitespace / quoting variants.
STACKED_STATEMENTS = [
    "SELECT 1; COMMIT; CREATE TABLE extra_table (x int)",
    "SELECT 1;COMMIT;CREATE TABLE extra_table (x int)",
    "SELECT 1; END; DROP TABLE users",
    "SELECT 1; SELECT pg_sleep(1)",
    "SELECT 1 /* c */ ; /* c */ COMMIT ; CREATE TABLE extra_table (x int);",
    "SELECT 1\n;\nCOMMIT\n;\nCREATE TABLE extra_table (x int)",
    "WITH x AS (SELECT 1) SELECT * FROM x; ROLLBACK; CREATE TABLE extra_table (x int)",
    "SELECT 'a'; COMMIT; CREATE TABLE extra_table (x int)",
]


class TestEnsureSingleStatement:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1",
            "SELECT 1;",
            "  SELECT 1  ;  ",
            "SELECT 1 -- trailing comment",
            "/* leading */ SELECT 1",
            "SELECT 'a;b;c'",  # semicolons inside literals are not separators
            "SELECT $$a; COMMIT; b$$",
            "SELECT 1 AS \"x;y\"",
            "EXPLAIN (FORMAT JSON) SELECT 1",
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM pg_class WHERE relname = 'a;b'",
            "WITH a AS (SELECT 1) SELECT * FROM a",
            "SHOW server_version",
            "SELECT 1 /* a */ ; /* b */",
            "SELECT 1; ;",  # empty statements are no-ops for the server
            "SELEC 1",  # a syntax error is the server's to report; the guard only counts statements
        ],
    )
    def test_accepts_exactly_one_statement(self, sql):
        ensure_single_statement(sql)  # must not raise

    @pytest.mark.parametrize("sql", STACKED_STATEMENTS)
    def test_rejects_stacked_statements(self, sql):
        with pytest.raises(ValueError, match="exactly one"):
            ensure_single_statement(sql)

    @pytest.mark.parametrize(
        "sql",
        [
            "EXPLAIN (FORMAT JSON) SELECT 1; COMMIT; CREATE TABLE extra_table (x int)",
            "EXPLAIN (ANALYZE, FORMAT JSON) " + STACKED_STATEMENTS[0],
        ],
    )
    def test_rejects_stacked_statements_behind_explain(self, sql):
        with pytest.raises(ValueError, match="exactly one"):
            ensure_single_statement(sql)

    @pytest.mark.parametrize("sql", ["", "   ", "\n\t", ";", ";;", "-- only a comment", "/* nothing */"])
    def test_rejects_empty(self, sql):
        with pytest.raises(ValueError, match="exactly one"):
            ensure_single_statement(sql)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 'unterminated",
            "SELECT 1 /* never closed",
            "SELECT $$ never closed",
            "SELECT 1; COMMIT; CREATE TABL t (x int)",
        ],
    )
    def test_rejects_lexically_broken_text_fail_closed(self, sql):
        with pytest.raises(ValueError):
            ensure_single_statement(sql)

    @pytest.mark.parametrize(
        "builder",
        [
            '"SELECT 1" + " UNION SELECT 1" * 200000',
            '"SELECT 1" + " + 1" * 400000',
            '"SELECT 1" + " || chr(97)" * 400000',
            '"SELECT 1 FROM t" + " JOIN t u ON true" * 200000',
        ],
    )
    def test_huge_inputs_cannot_crash_the_process(self, builder):
        """pglast.parse_sql recurses natively and can overflow the C stack on very
        long left-deep input. The guard must only use the non-recursive lexer."""
        code = (
            "from pgtuner_mcp.services.sql_driver import ensure_single_statement as e;"
            f"sql = {builder};"
            "e(sql); print('ok')"
        )
        r = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, (r.returncode, r.stderr[-300:])
        assert r.stdout.strip() == "ok"

    def test_semicolon_inside_a_huge_input_is_still_found(self):
        with pytest.raises(ValueError, match="exactly one"):
            ensure_single_statement("SELECT 1" + " UNION SELECT 1" * 50000 + "; COMMIT")


# --------------------------------------------------------------------------
# Driver level: nothing may reach the cursor.
# --------------------------------------------------------------------------


class _RecordingCursor:
    def __init__(self, log: list[str]):
        self._log = log
        self.description = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, query, params=None):
        self._log.append(query)

    def nextset(self):
        return None

    async def fetchall(self):
        return []


class _RecordingConnection:
    def __init__(self, log: list[str]):
        self._log = log

    def cursor(self, **_kwargs):
        return _RecordingCursor(self._log)

    async def rollback(self):
        self._log.append("<rollback>")


def _make_driver() -> tuple[SqlDriver, list[str]]:
    """A real SqlDriver wired to a connection that only records what it is sent."""
    log: list[str] = []

    @asynccontextmanager
    async def connection():
        yield _RecordingConnection(log)

    pool = MagicMock()
    pool.is_valid = True
    pool.pool = MagicMock()
    pool.pool.connection = connection
    return SqlDriver(pool), log


def _sent_extra_statement(log: list[str]) -> bool:
    joined = "\n".join(log).upper()
    return "COMMIT" in joined or "CREATE TABLE" in joined or "DROP TABLE" in joined or "PG_SLEEP" in joined


class TestDriverReadOnlyPath:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("payload", STACKED_STATEMENTS)
    async def test_multi_statement_text_never_reaches_the_database(self, payload):
        driver, log = _make_driver()
        with pytest.raises(ValueError, match="exactly one"):
            await driver.execute_query(payload)
        assert not _sent_extra_statement(log), log
        # Rejected before the read-only transaction was even opened.
        assert log == []

    @pytest.mark.asyncio
    async def test_single_statement_still_runs_in_read_only_transaction(self):
        driver, log = _make_driver()
        await driver.execute_query("EXPLAIN (FORMAT JSON) SELECT 1")
        assert log[0] == "BEGIN TRANSACTION READ ONLY"
        assert "EXPLAIN (FORMAT JSON) SELECT 1" in log

    @pytest.mark.asyncio
    async def test_parameterised_queries_are_not_reparsed(self):
        """With params psycopg uses the extended protocol, which already
        rejects multiple statements server-side; `%s` is not valid SQL for
        the parser, so the guard must not run on that path."""
        driver, log = _make_driver()
        await driver.execute_query("SELECT * FROM pg_class WHERE relname = %s", ["x"])
        assert "SELECT * FROM pg_class WHERE relname = %s" in log

    @pytest.mark.asyncio
    async def test_empty_params_list_is_treated_as_no_params(self):
        """`if params:` is falsy for [] -> simple protocol -> must be guarded."""
        driver, log = _make_driver()
        with pytest.raises(ValueError, match="exactly one"):
            await driver.execute_query(STACKED_STATEMENTS[0], [])
        assert log == []


# --------------------------------------------------------------------------
# End to end through the tools that interpolate caller SQL into EXPLAIN.
# --------------------------------------------------------------------------


class TestToolsInterpolatingCallerSql:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("analyze", [False, True])
    async def test_analyze_query(self, analyze):
        driver, log = _make_driver()
        result = await AnalyzeQueryToolHandler(driver).run_tool(
            {"query": STACKED_STATEMENTS[0], "analyze": analyze}
        )
        assert not _sent_extra_statement(log), log
        assert "exactly one" in result[0].text

    @pytest.mark.asyncio
    async def test_explain_with_indexes(self):
        driver, log = _make_driver()
        result = await ExplainQueryToolHandler(driver, HypoPGService(driver)).run_tool(
            {"query": STACKED_STATEMENTS[0]}
        )
        assert not _sent_extra_statement(log), log
        assert "exactly one" in result[0].text

    @pytest.mark.asyncio
    async def test_manage_hypothetical_indexes_explain_with_index(self):
        driver, log = _make_driver()
        service = HypoPGService(driver)
        with patch.object(service, "ensure_available", AsyncMock(return_value=True)):
            result = await HypoPGToolHandler(service).run_tool(
                {
                    "action": "explain_with_index",
                    "query": STACKED_STATEMENTS[0],
                    "table": "users",
                    "columns": ["email"],
                }
            )
        assert not _sent_extra_statement(log), log
        assert "exactly one" in result[0].text
