"""Passwords must not leave the server in logs, errors or tool results.

Covers URI and libpq ``key=value`` forms, SQL ``PASSWORD '...'`` literals
(``pg_stat_statements`` keeps utility statements verbatim), ``primary_conninfo``
and connection errors.
"""

from __future__ import annotations

import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pgtuner_mcp.services import sql_driver
from pgtuner_mcp.services.sql_driver import DbConnPool, obfuscate_password, scrub_connection_uris
from pgtuner_mcp.tools.toolhandler import ToolHandler

SECRET = "s3cretPW"

CASES = [
    f"postgresql://app:{SECRET}@db:5432/x",
    f"postgresql://app@db/x?password={SECRET}",
    f"postgresql://app@db/x?sslmode=require&password={SECRET}&connect_timeout=5",
    f"host=db user=app password={SECRET} dbname=x",
    f"host=db user=app password='{SECRET} with space' dbname=x",
    f"host=db user=app sslpassword={SECRET}",
    f'missing "=" after ""postgresql://app:{SECRET}@db/x"" in connection info string',
    f"ALTER ROLE bob PASSWORD '{SECRET}'",
    f"CREATE USER bob WITH ENCRYPTED PASSWORD '{SECRET}'",
    f"CREATE ROLE bob LOGIN password   '{SECRET}' VALID UNTIL 'infinity'",
    "ALTER ROLE bob PASSWORD 'it''s " + SECRET + "'",
    f"CREATE SUBSCRIPTION s CONNECTION 'host=h port=5432 password={SECRET}' PUBLICATION p",
    f"CREATE USER MAPPING FOR bob SERVER s OPTIONS (user 'bob', password '{SECRET}')",
    f"archive_command = 'copy.sh --password={SECRET} %p'",
    f"primary_conninfo = 'host=prim user=repl password={SECRET} sslmode=require'",
    f"ALTER ROLE bob PASSWORD $$ {SECRET} $$",
    f"ALTER ROLE bob PASSWORD $tag$ {SECRET}; x $tag$",
    "ALTER ROLE bob PASSWORD E'it" + chr(92) + "'s " + SECRET + "'",
    f"ALTER ROLE bob PASSWORD /* c */ '{SECRET}'",
    "ALTER ROLE bob PASSWORD -- c" + chr(10) + f"'{SECRET}'",
    f"host=db db_password={SECRET}",
    f"PGPASSWORD={SECRET} psql",
    "password = 'ab''" + SECRET + "'",  # doubled quote must not end the literal
    f"password={SECRET};tail",
    f"password={SECRET})tail",
]


class TestScrubbing:
    @pytest.mark.parametrize("text", CASES)
    def test_scrub_connection_uris_removes_the_secret(self, text):
        out = scrub_connection_uris(text)
        assert "s3cretPW" not in out and "with space" not in out, out
        assert "****" in out

    @pytest.mark.parametrize("text", CASES[:6])  # connection strings, not free text
    def test_obfuscate_password_removes_the_secret(self, text):
        out = obfuscate_password(text)
        assert "s3cretPW" not in out and "with space" not in out, out

    @pytest.mark.parametrize("text", [
        "SELECT 1",
        "postgresql://localhost/db",
        "host=db user=app dbname=x",
        "password_encryption = scram-sha-256",
        "SELECT * FROM users WHERE kind = 'password'",
        "a column called no_password_here",
        "ALTER ROLE bob PASSWORD NULL",
        "SELECT id FROM users WHERE password = $2",
        "SELECT id FROM users WHERE password=$1",
        "UPDATE users SET password = crypt($1, gen_salt('bf')) WHERE id = $2",
        'SELECT * FROM users WHERE password = "other_column"',
        "SELECT * FROM t WHERE x = '%s' AND password = %s",
        "SELECT dblink_connect('postgresql://localhost:5432/db')",
    ])
    def test_non_secrets_are_left_alone(self, text):
        assert scrub_connection_uris(text) == text
        assert obfuscate_password(text) == text

    def test_existing_uri_behaviour_is_preserved(self):
        assert obfuscate_password("postgresql://app:pw@db:5432/x") == "postgresql://app:****@db:5432/x"


class TestConnectErrorPath:
    @pytest.mark.asyncio
    async def test_failed_connect_error_and_last_error_hide_the_dsn_password(self):
        bad = f'missing "=" after ""postgresql://app:{SECRET}@db/x"" in connection info string'
        fake_pool = MagicMock()
        fake_pool.open = AsyncMock(side_effect=Exception(bad))
        fake_pool.close = AsyncMock()
        pool = DbConnPool(f"postgresql://app:{SECRET}@db/x")
        with patch.object(sql_driver, "AsyncConnectionPool", return_value=fake_pool):
            with pytest.raises(ValueError) as exc:
                await pool.connect()
        assert SECRET not in str(exc.value)
        assert SECRET not in (pool.last_error or "")
        # `raise ... from e` would still print the raw libpq message in the traceback
        assert exc.value.__cause__ is None
        assert exc.value.__suppress_context__ is True  # implicit chaining would still print the raw DSN


class TestLogScrubbing:
    @pytest.fixture
    def root_stream(self):
        """A handler on the root logger, like the one basicConfig() creates."""
        import io
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        handler.setFormatter(logging.Formatter("%(name)s %(message)s"))
        root = logging.getLogger()
        old_level = root.level
        root.addHandler(handler)
        root.setLevel(logging.INFO)
        sql_driver.install_log_scrubbing()  # what server.py does right after basicConfig()
        yield buf
        root.removeHandler(handler)
        root.setLevel(old_level)

    @pytest.mark.parametrize("name", [
        "psycopg.pool",
        "pgtuner_mcp",                      # the logger server.py actually uses
        "pgtuner_mcp.tools.tools_health",   # children propagate to the root handler
        "pgtuner_mcp.services.hypopg_service",
    ])
    def test_every_logger_is_scrubbed_before_it_is_written(self, root_stream, name):
        lg = logging.getLogger(name)
        lg.warning("error connecting in 'pool-1': %s", f'missing "=" after ""postgresql://app:{SECRET}@db/x""')
        lg.error(f"Error executing query: password={SECRET} failed")
        out = root_stream.getvalue()
        assert SECRET not in out
        assert "****" in out

    def test_tracebacks_are_scrubbed_too(self, root_stream):
        lg = logging.getLogger("pgtuner_mcp.tools.whatever")
        try:
            raise ValueError(f"bad dsn host=h password={SECRET}")
        except ValueError:
            lg.exception("tool failed")
        out = root_stream.getvalue()
        assert "tool failed" in out and "ValueError" in out and "Traceback" in out
        assert SECRET not in out

    def test_install_is_idempotent(self):
        sql_driver.install_log_scrubbing()
        sql_driver.install_log_scrubbing()
        for h in logging.getLogger().handlers:
            assert sum(isinstance(f, sql_driver._SecretScrubFilter) for f in h.filters) <= 1


# --------------------------------------------------------------------------
# Tool results
# --------------------------------------------------------------------------


class _Handler(ToolHandler):
    name = "t"

    def get_tool_definition(self):  # pragma: no cover
        raise NotImplementedError

    async def run_tool(self, arguments):  # pragma: no cover
        raise NotImplementedError


class TestToolResultRedaction:
    def test_json_result_redacts_statement_text_and_conninfo(self):
        out = _Handler().format_json_result({
            "slow_queries": [{"query": f"ALTER ROLE bob PASSWORD '{SECRET}'", "calls": 1}],
            "settings": [{"name": "primary_conninfo", "setting": f"host=p user=r password={SECRET}"}],
        })[0].text
        assert SECRET not in out
        assert "ALTER ROLE bob" in out and "primary_conninfo" in out  # the rest survives

    @pytest.mark.parametrize("value", [
        "SELECT dblink_connect('postgresql://app:pw@db1:5432')",
        'password = "abc"',
        "ALTER ROLE bob PASSWORD '" + SECRET + "' -- " + chr(34) + "quoted" + chr(34),
        "primary_conninfo = 'host=h password=" + SECRET + "'",
    ])
    def test_json_result_is_valid_json_for_awkward_strings(self, value):
        import json
        out = _Handler().format_json_result({"nested": [{"query": value}], "n": 1})[0].text
        data = json.loads(out)  # must not raise
        assert data["n"] == 1
        assert SECRET not in out and "pw@" not in out

    def test_scrub_data_walks_nested_structures_and_leaves_other_types(self):
        from pgtuner_mcp.services.sql_driver import scrub_data
        src = {"a": [{"q": f"ALTER ROLE x PASSWORD '{SECRET}'"}, 3, None, 1.5, True], "b": (f"password={SECRET}",)}
        out = scrub_data(src)
        assert SECRET not in repr(out)
        assert out["a"][1:] == [3, None, 1.5, True]
        assert isinstance(out["b"], tuple)

    def test_json_result_stays_valid_json(self):
        import json
        out = _Handler().format_json_result({"q": f"ALTER ROLE bob PASSWORD '{SECRET}'", "n": 1})[0].text
        assert json.loads(out)["n"] == 1

    def test_text_result_and_errors_are_redacted(self):
        h = _Handler()
        assert SECRET not in h.format_result(f"conn failed: host=h password={SECRET}")[0].text
        assert SECRET not in h.format_error(Exception(f"bad dsn postgresql://u:{SECRET}@h/d"))[0].text

    def test_ordinary_results_are_unchanged(self):
        import json
        data = {"query": "SELECT * FROM users WHERE id = $1", "total_exec_time": 1.5, "tags": ["a", "b"]}
        assert json.loads(_Handler().format_json_result(data)[0].text) == data


class TestScrubberCannotBeUsedForDenialOfService:
    """The scrubber runs on every tool result, error and log line, so crafted
    text must not make it backtrack. `password /**/ /**/ ...` made an earlier
    pattern (lazy `.*?` that could stretch across `*/`) effectively hang."""

    @pytest.mark.parametrize("expr", [
        '"password " + "/**/ " * 20000',
        '"password " + ("-- x" + chr(10)) * 20000',
        '"".join(f"password $t{i}$ " for i in range(20000))',
        '"password = \'a " * 20000',
        '"password /*" + "*" * 200000',
        '"postgresql://u:p@h/d " * 20000',
    ])
    def test_adversarial_input_is_linear(self, expr):
        import subprocess
        import sys
        code = (
            "import time;"
            "from pgtuner_mcp.services.sql_driver import scrub_connection_uris as s;"
            f"t = {expr};"
            "a = time.perf_counter(); s(t); print(time.perf_counter() - a)"
        )
        r = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=60)
        assert r.returncode == 0, r.stderr[-300:]
        assert float(r.stdout.strip()) < 5.0
