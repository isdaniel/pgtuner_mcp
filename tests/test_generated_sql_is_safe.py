"""Names stored in the database must stay a single quoted identifier or literal.

Tools return ready-to-run statements (VACUUM, REINDEX, DROP INDEX, ALTER TABLE,
ROLLBACK PREPARED, CREATE INDEX) built from schema / table / column / index
names and prepared-transaction ids, which are not trusted input.
"""

from __future__ import annotations

import json
import shlex
from unittest.mock import AsyncMock

import pytest
from pglast import parse_sql

from pgtuner_mcp.services.index_advisor import IndexRecommendation
from pgtuner_mcp.services.sql_text import comment_text, quote_ident, quote_literal, quote_qualified
from pgtuner_mcp.tools.tools_bloat import (
    DatabaseBloatSummaryToolHandler,
    IndexBloatToolHandler,
    TableBloatToolHandler,
)
from pgtuner_mcp.tools.tools_buffercache import AnalyzeToastStorageHandler
from pgtuner_mcp.tools.tools_index import UnusedIndexesToolHandler
from pgtuner_mcp.tools.tools_replication import CheckReplicationHealthHandler

HOSTILE_NAMES = [
    'x"; DROP TABLE accounts; --',
    "x; DROP TABLE accounts; --",
    'x" SET COMPRESSION lz4; DROP TABLE accounts; --',
    "Mixed Case",
    "order",  # reserved keyword
    "with'quote",
    "line\nbreak; DROP TABLE accounts",
    "back\\slash",
    "$(touch pwned)",
    "naïve_名稱",
]


def _one_statement(sql: str):
    stmts = parse_sql(sql)
    assert len(stmts) == 1, f"expected exactly one statement, got {len(stmts)} from: {sql!r}"
    return stmts[0].stmt


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------


class TestQuoteHelpers:
    @pytest.mark.parametrize("name", ["users", "idx_1", "_x", "a1b2"])
    def test_plain_names_are_unchanged(self, name):
        assert quote_ident(name) == name

    @pytest.mark.parametrize("name", ["Users", "a b", "1abc", "a-b", "select", "order", "user", "a.b", ""])
    def test_names_needing_quotes_are_quoted(self, name):
        q = quote_ident(name)
        assert q.startswith('"') and q.endswith('"')

    def test_always_quotes(self):
        assert quote_ident("users", always=True) == '"users"'
        assert quote_qualified("MySchema", "User Docs", always=True) == '"MySchema"."User Docs"'

    def test_qualified_skips_empty_schema(self):
        assert quote_qualified(None, "t") == "t"
        assert quote_qualified("", "t") == "t"
        assert quote_qualified("s", "t") == "s.t"

    @pytest.mark.parametrize("name", [n for n in HOSTILE_NAMES if "\x00" not in n])
    def test_identifier_round_trips_through_the_postgres_parser(self, name):
        stmt = _one_statement(f"DROP TABLE {quote_qualified('s', name)}")
        parts = [p.sval for p in stmt.objects[0]]
        assert parts == ["s", name]

    @pytest.mark.parametrize("value", HOSTILE_NAMES + ["plain"])
    def test_literal_round_trips_through_the_postgres_parser(self, value):
        stmt = _one_statement(f"SELECT {quote_literal(value)}")
        assert stmt.targetList[0].val.val.sval == value

    @pytest.mark.parametrize("value", HOSTILE_NAMES)
    def test_comment_text_cannot_end_the_comment(self, value):
        stmt = _one_statement(f"DROP TABLE t; -- {comment_text(value)}")
        assert stmt is not None  # still exactly one statement


# --------------------------------------------------------------------------
# sinks
# --------------------------------------------------------------------------


class TestToastRecommendation:
    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    @pytest.mark.asyncio
    async def test_hostile_names_stay_inside_one_alter_table(self, mock_sql_driver, name):
        mock_sql_driver.execute_query = AsyncMock(side_effect=[
            [{"server_version": "16.2"}],
            [{"reloid": 1, "table_name": name, "schema": name, "toast_oid": 2, "toast_size_mb": 50}],
            [{"name": name, "type": "text", "storage": "x", "compression": "p"}],
        ])
        result = await AnalyzeToastStorageHandler(mock_sql_driver).run_tool({})
        rec = json.loads(result[0].text)["recommendations"][0]
        assert rec.startswith("Consider ")
        stmt = _one_statement(rec[len("Consider "):])
        assert (stmt.relation.schemaname, stmt.relation.relname) == (name, name)
        assert stmt.cmds[0].name == name


class TestPreparedXactRecommendation:
    @pytest.mark.parametrize("gid", HOSTILE_NAMES)
    @pytest.mark.asyncio
    async def test_gid_cannot_break_out_of_the_literal(self, mock_sql_driver, gid):
        mock_sql_driver.execute_query = AsyncMock(side_effect=[
            [{"server_version": "16.2"}],
            [{"gid": gid, "prepared": "2026-01-01", "owner": "app", "database": "db", "age_seconds": 9999.0}],
        ])
        result = await CheckReplicationHealthHandler(mock_sql_driver).run_tool({"action": "prepared_xacts"})
        rec = json.loads(result[0].text)["recommendations"][0]
        marker, suffix = "run: ", "; if confirmed stale"
        assert rec.endswith(suffix)
        sql = rec.split(marker, 1)[1][: -len(suffix)]
        stmt = _one_statement(sql)
        assert stmt.gid == gid
        assert "'db'" in rec  # still names the database


class TestBloatRecommendations:
    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    def test_table_recommendations_quote_the_name(self, mock_sql_driver, name):
        result = {
            "table_name": name, "schema": "s",
            "bloat": {"bloat_severity": "critical"},
            "tuples": {"dead_tuple_percent": 50, "live_tuple_percent": 40},
            "free_space": {"free_percent": 40},
        }
        text = "\n".join(TableBloatToolHandler(mock_sql_driver)._generate_recommendations(result))
        qualified = quote_qualified("s", name)
        assert f"VACUUM ANALYZE {qualified};" in text
        assert f"ALTER TABLE {qualified} SET" in text
        assert f"VACUUM FULL {qualified};" in text
        # The repack line is a shell command: it must be shell-quoted too.
        assert f"pg_repack -t {shlex.quote(qualified)}" in text
        if qualified != f"s.{name}":
            assert f"s.{name}" not in text

    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    def test_index_recommendations_use_the_requested_schema_and_quote(self, mock_sql_driver, name):
        recs = IndexBloatToolHandler(mock_sql_driver)._generate_index_recommendations(
            {"avg_leaf_density": 20, "free_percent": 40, "estimated_bloat_percent": 80, "bloat_severity": "high"},
            "btree",
            {"index_name": name},
            "tenant_b",
        )
        text = "\n".join(recs)
        assert f"REINDEX INDEX CONCURRENTLY {quote_qualified('tenant_b', name)};" in text
        assert "public." not in text  # previously always defaulted to public

    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    def test_priority_actions_are_single_qualified_statements(self, mock_sql_driver, name):
        handler = DatabaseBloatSummaryToolHandler(mock_sql_driver)
        actions = handler._generate_priority_actions(
            [{"table_name": name, "dead_tuple_percent": 50, "free_percent": 40, "tuple_percent": 40}],
            [{"index_name": name, "table_name": name, "avg_leaf_density": 20, "free_percent": 40}],
            schema="tenant_b",
        )
        table_action = next(a for a in actions if a["type"] == "table")
        index_action = next(a for a in actions if a["type"] == "index")
        vac = _one_statement(table_action["action"])
        assert [r.sval if hasattr(r, "sval") else r for r in (vac.rels[0].relation.schemaname, vac.rels[0].relation.relname)] == ["tenant_b", name]
        reindex = _one_statement(index_action["action"])
        assert reindex.relation.schemaname == "tenant_b" and reindex.relation.relname == name


class TestUnusedIndexRecommendations:
    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    @pytest.mark.asyncio
    async def test_drop_index_recommendations_are_single_statements(self, mock_sql_driver, name):
        mock_sql_driver.execute_query = AsyncMock(side_effect=[
            [{"index_name": name, "table_name": "t", "scans": 0, "size": "1 MB", "size_bytes": 1}],
            [{"table_name": "t", "index1": name, "index2": name + "2", "relationship": "duplicate",
              "size1": 5, "size2": 1, "columns1": ["a"], "columns2": ["a"],
              "definition1": "x", "definition2": "y"}],
        ])
        result = await UnusedIndexesToolHandler(mock_sql_driver).run_tool({"schema_name": "tenant_b"})
        recs = json.loads(result[0].text)["recommendations"]
        assert len(recs) == 2
        for rec in recs:
            stmt = _one_statement(rec)  # `DROP INDEX ...; -- comment` is one statement
            assert stmt.objects[0][0].sval == "tenant_b"

    @pytest.mark.asyncio
    async def test_hostile_schema_argument_is_quoted_too(self, mock_sql_driver):
        mock_sql_driver.execute_query = AsyncMock(side_effect=[
            [{"index_name": "i", "table_name": "t", "scans": 0, "size": "1 MB", "size_bytes": 1}],
            [],
        ])
        schema = "s; DROP TABLE accounts; --"
        result = await UnusedIndexesToolHandler(mock_sql_driver).run_tool({"schema_name": schema})
        rec = json.loads(result[0].text)["recommendations"][0]
        assert _one_statement(rec).objects[0][0].sval == schema


class TestIndexAdvisorDefinition:
    @pytest.mark.parametrize("name", HOSTILE_NAMES)
    def test_fallback_create_index_is_one_statement(self, name):
        rec = IndexRecommendation(table=name, columns=[name, "ok_col"])
        stmt = _one_statement(rec.definition)
        assert stmt.relation.relname == name
        assert [p.name for p in stmt.indexParams] == [name, "ok_col"]
