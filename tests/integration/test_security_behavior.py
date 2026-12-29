import pytest

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_statement_timeout_fires(live_driver):
    # Pool started with statement_timeout from env (CI sets to 2000).
    # Verify by running pg_sleep beyond the timeout.
    with pytest.raises(Exception):
        await live_driver.execute_query("SELECT pg_sleep(40)", force_readonly=False)


@pytest.mark.asyncio
async def test_uri_not_in_error_path(live_driver):
    try:
        await live_driver.execute_query("SELECT * FROM does_not_exist")
    except Exception as e:
        text = str(e)
        # password "test" from URI postgresql://postgres:test@... should not appear
        assert "postgres:test@" not in text


# --- caller SQL on the read-only path must be exactly one statement ---

_EXTRA_TABLE = "pgtuner_extra_table"
_STACKED = f"SELECT 1; COMMIT; CREATE TABLE {_EXTRA_TABLE} (x int)"


async def _extra_table_exists(driver) -> bool:
    rows = await driver.execute_query(f"SELECT to_regclass('public.{_EXTRA_TABLE}') AS t")
    return rows[0]["t"] is not None


@pytest.fixture
async def _clean_extra_table(live_driver):
    await live_driver.execute_query(f"DROP TABLE IF EXISTS public.{_EXTRA_TABLE}", force_readonly=False)
    yield
    await live_driver.execute_query(f"DROP TABLE IF EXISTS public.{_EXTRA_TABLE}", force_readonly=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("analyze", [False, True])
async def test_analyze_query_rejects_stacked_statements(live_driver, _clean_extra_table, analyze):
    from pgtuner_mcp.tools.tools_performance import AnalyzeQueryToolHandler
    result = await AnalyzeQueryToolHandler(live_driver).run_tool({"query": _STACKED, "analyze": analyze})
    assert "exactly one" in result[0].text
    assert not await _extra_table_exists(live_driver)


@pytest.mark.asyncio
async def test_explain_with_indexes_rejects_stacked_statements(live_driver, _clean_extra_table):
    from pgtuner_mcp.services.hypopg_service import HypoPGService
    from pgtuner_mcp.tools.tools_index import ExplainQueryToolHandler
    h = ExplainQueryToolHandler(live_driver, HypoPGService(live_driver))
    result = await h.run_tool({"query": _STACKED})
    assert "exactly one" in result[0].text
    assert not await _extra_table_exists(live_driver)


@pytest.mark.asyncio
async def test_manage_hypothetical_indexes_rejects_stacked_statements(live_driver, _clean_extra_table):
    from pgtuner_mcp.services.hypopg_service import HypoPGService
    from pgtuner_mcp.tools.tools_index import HypoPGToolHandler
    h = HypoPGToolHandler(HypoPGService(live_driver))
    result = await h.run_tool(
        {"action": "explain_with_index", "query": _STACKED, "table": "orders", "columns": ["user_id"]}
    )
    assert "exactly one" in result[0].text
    assert not await _extra_table_exists(live_driver)


@pytest.mark.asyncio
async def test_driver_read_only_path_rejects_stacked_statements(live_driver, _clean_extra_table):
    with pytest.raises(ValueError, match="exactly one"):
        await live_driver.execute_query(_STACKED)
    assert not await _extra_table_exists(live_driver)


@pytest.mark.asyncio
async def test_single_statement_with_trailing_semicolon_still_explains(live_driver):
    from pgtuner_mcp.tools.tools_performance import AnalyzeQueryToolHandler
    result = await AnalyzeQueryToolHandler(live_driver).run_tool(
        {"query": "SELECT id FROM users LIMIT 1;", "analyze": True}
    )
    assert not result[0].text.lstrip().startswith("Error:")


@pytest.mark.asyncio
async def test_read_only_path_rejects_a_plain_write(live_driver):
    """The READ ONLY transaction itself (not just the statement guard) works."""
    rows = await live_driver.execute_query("SHOW transaction_read_only")
    assert rows == [{"transaction_read_only": "on"}]
    with pytest.raises(Exception, match="read-only transaction"):
        await live_driver.execute_query(f"CREATE TABLE {_EXTRA_TABLE}_plain (x int)")


@pytest.mark.asyncio
async def test_statement_timeout_does_not_reset_the_pool(live_driver):
    """One caller's timeout must not tear the shared pool down for everyone."""
    pool_before = live_driver.pool.pool
    with pytest.raises(Exception, match="statement timeout"):
        await live_driver.execute_query("SELECT pg_sleep(60)")
    assert live_driver.pool.is_valid
    assert live_driver.pool.pool is pool_before
    assert await live_driver.execute_query("SELECT 1 AS ok") == [{"ok": 1}]


@pytest.mark.asyncio
async def test_pool_forces_standard_conforming_strings(live_driver):
    """The statement guard lexes with standard_conforming_strings=on; the server
    must lex identically even if a legacy default turns it off."""
    rows = await live_driver.execute_query("SHOW standard_conforming_strings")
    assert rows == [{"standard_conforming_strings": "on"}]


@pytest.mark.asyncio
async def test_backslash_in_a_literal_does_not_change_how_text_is_split(live_driver, _clean_extra_table):
    """The pool pins standard_conforming_strings, so a backslash inside a string
    literal cannot change where the text is split into statements."""
    from pgtuner_mcp.tools.tools_performance import AnalyzeQueryToolHandler
    bs = chr(92)
    payload = f"SELECT '{bs}' || '; COMMIT; CREATE TABLE {_EXTRA_TABLE} (x int); --'"
    await AnalyzeQueryToolHandler(live_driver).run_tool({"query": payload, "analyze": False})
    assert not await _extra_table_exists(live_driver)
