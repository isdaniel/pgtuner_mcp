"""Tool annotations must describe what a tool can do.

``EXPLAIN ANALYZE`` executes the caller's statement, and READ ONLY does not stop
side-effecting functions, so such tools must not advertise ``readOnlyHint`` or
``destructiveHint=false``.
"""

from __future__ import annotations

import pytest

from pgtuner_mcp.tools.tools_index import ExplainQueryToolHandler
from pgtuner_mcp.tools.tools_performance import AnalyzeQueryToolHandler


@pytest.fixture(params=["analyze_query", "explain_with_indexes"])
def tool(request, mock_sql_driver, mock_hypopg_service):
    if request.param == "analyze_query":
        return AnalyzeQueryToolHandler(mock_sql_driver).get_tool_definition()
    return ExplainQueryToolHandler(mock_sql_driver, mock_hypopg_service).get_tool_definition()


def test_tools_that_execute_caller_sql_do_not_claim_to_be_safe(tool):
    a = tool.annotations
    assert a.readOnlyHint is False
    assert a.destructiveHint is True
    assert a.idempotentHint is False


def test_analyze_query_description_names_the_real_parameter(mock_sql_driver):
    desc = AnalyzeQueryToolHandler(mock_sql_driver).get_tool_definition().description
    assert "analyze_only" not in desc  # no such argument
    assert "analyze=false" in desc
