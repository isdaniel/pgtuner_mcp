"""HTTP transports: loopback default bind, optional bearer-token authentication,
and Host / Origin validation (DNS-rebinding protection).
"""

from __future__ import annotations

import logging
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from pgtuner_mcp import server

INIT_BODY = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "pytest", "version": "0"},
    },
}
MCP_HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}


def _mcp_app(host="127.0.0.1", auth_token=None):
    return server.create_streamable_http_app(server.app, stateless=True, host=host, auth_token=auth_token)


def _post(client, headers=None, **kw):
    return client.post("/mcp", json=INIT_BODY, headers={**MCP_HEADERS, **(headers or {})}, **kw)


# --------------------------------------------------------------------------
# Authentication
# --------------------------------------------------------------------------


class TestBearerAuth:
    def test_no_token_configured_leaves_the_endpoint_open(self):
        with TestClient(_mcp_app(), base_url="http://127.0.0.1:8080") as c:
            assert _post(c).status_code == 200

    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"Authorization": "Bearer wrong"},
            {"Authorization": "Basic s3cret"},
            {"Authorization": "s3cret"},
            {"Authorization": "Bearer"},
            {"Authorization": "Bearer "},
            {"Authorization": "Bearer s3cret-but-longer"},
        ],
    )
    def test_rejects_missing_or_wrong_credentials(self, headers):
        with TestClient(_mcp_app(auth_token="s3cret"), base_url="http://127.0.0.1:8080") as c:
            r = _post(c, headers)
            assert r.status_code == 401
            assert r.headers["www-authenticate"] == "Bearer"
            assert "s3cret" not in r.text

    def test_accepts_the_right_token(self):
        with TestClient(_mcp_app(auth_token="s3cret"), base_url="http://127.0.0.1:8080") as c:
            assert _post(c, {"Authorization": "Bearer s3cret"}).status_code == 200
            assert _post(c, {"Authorization": "bearer s3cret"}).status_code == 200  # scheme is case-insensitive

    def test_get_is_protected_too(self):
        with TestClient(_mcp_app(auth_token="s3cret"), base_url="http://127.0.0.1:8080") as c:
            assert c.get("/mcp", headers={"Accept": "text/event-stream"}).status_code == 401

    def test_token_is_compared_in_constant_time(self):
        with patch.object(server.hmac, "compare_digest", wraps=server.hmac.compare_digest) as cmp:
            with TestClient(_mcp_app(auth_token="s3cret"), base_url="http://127.0.0.1:8080") as c:
                _post(c, {"Authorization": "Bearer s3cret"})
            assert cmp.called

    def test_cors_preflight_is_answered_before_auth(self):
        """Browsers send preflights without credentials; CORS must still answer."""
        with TestClient(_mcp_app(auth_token="s3cret"), base_url="http://127.0.0.1:8080") as c:
            r = c.options(
                "/mcp",
                headers={
                    "Origin": "http://localhost:3000",
                    "Access-Control-Request-Method": "POST",
                    "Access-Control-Request-Headers": "authorization,content-type",
                },
            )
            assert r.status_code == 200
            assert r.headers["access-control-allow-origin"] == "http://localhost:3000"

    def test_sse_endpoints_require_the_token(self):
        app_ = server.create_starlette_app(server.app, host="127.0.0.1", auth_token="s3cret")
        with TestClient(app_, base_url="http://127.0.0.1:8080") as c:
            assert c.get("/sse").status_code == 401
            assert c.post("/messages/?session_id=0" + "0" * 31, json=INIT_BODY).status_code == 401

    def test_token_resolution_from_environment(self, monkeypatch):
        assert server._resolve_auth_token() is None
        monkeypatch.setenv("PGTUNER_AUTH_TOKEN", "")
        assert server._resolve_auth_token() is None
        monkeypatch.setenv("PGTUNER_AUTH_TOKEN", "  s3cret  ")
        assert server._resolve_auth_token() == "s3cret"


# --------------------------------------------------------------------------
# DNS rebinding (Host / Origin validation)
# --------------------------------------------------------------------------


class TestDnsRebinding:
    @pytest.mark.parametrize("host", ["evil.example:8080", "127.0.0.1.evil.example:8080", "localhost.evil.example"])
    def test_loopback_bind_rejects_foreign_host_headers(self, host):
        with TestClient(_mcp_app("127.0.0.1"), base_url="http://127.0.0.1:8080") as c:
            r = _post(c, {"Host": host})
            assert r.status_code == 421, r.text

    @pytest.mark.parametrize("host", ["127.0.0.1:8080", "localhost:8080", "localhost", "[::1]:8080"])
    def test_loopback_bind_accepts_loopback_host_headers(self, host):
        with TestClient(_mcp_app("127.0.0.1"), base_url="http://127.0.0.1:8080") as c:
            assert _post(c, {"Host": host}).status_code == 200

    def test_loopback_bind_rejects_foreign_origin(self):
        with TestClient(_mcp_app("127.0.0.1"), base_url="http://127.0.0.1:8080") as c:
            assert _post(c, {"Origin": "http://evil.example"}).status_code == 403
            assert _post(c, {"Origin": "http://localhost.evil.example"}).status_code == 403

    def test_loopback_bind_accepts_local_origin(self):
        with TestClient(_mcp_app("127.0.0.1"), base_url="http://127.0.0.1:8080") as c:
            assert _post(c, {"Origin": "http://localhost:5173"}).status_code == 200
            assert _post(c, {"Origin": "http://127.0.0.1:3000"}).status_code == 200

    def test_ipv6_loopback_is_treated_as_loopback(self):
        with TestClient(_mcp_app("::1"), base_url="http://[::1]:8080") as c:
            assert _post(c, {"Host": "evil.example"}).status_code == 421

    def test_remote_bind_cannot_know_its_hostnames_so_it_does_not_filter_hosts(self):
        with TestClient(_mcp_app("0.0.0.0"), base_url="http://mcp.internal:8080") as c:
            assert _post(c, {"Host": "mcp.internal:8080"}).status_code == 200

    def test_remote_bind_honours_allowed_hosts_env(self, monkeypatch):
        monkeypatch.setenv("PGTUNER_ALLOWED_HOSTS", "mcp.example.com, other.example.com:9000")
        with TestClient(_mcp_app("0.0.0.0"), base_url="http://mcp.example.com:8080") as c:
            assert _post(c, {"Host": "mcp.example.com"}).status_code == 200
            assert _post(c, {"Host": "mcp.example.com:8080"}).status_code == 200
            assert _post(c, {"Host": "other.example.com:9000"}).status_code == 200
            assert _post(c, {"Host": "evil.example"}).status_code == 421

    def test_cors_origins_from_env_are_also_accepted_by_the_transport(self, monkeypatch):
        monkeypatch.setenv("PGTUNER_CORS_ALLOW_ORIGINS", "https://app.example.com")
        with TestClient(_mcp_app("127.0.0.1"), base_url="http://127.0.0.1:8080") as c:
            assert _post(c, {"Origin": "https://app.example.com"}).status_code == 200
            assert _post(c, {"Origin": "https://evil.example"}).status_code == 403

    def test_sse_transport_is_protected_too(self):
        app_ = server.create_starlette_app(server.app, host="127.0.0.1")
        with TestClient(app_, base_url="http://127.0.0.1:8080") as c:
            assert c.get("/sse", headers={"Host": "evil.example:8080"}).status_code == 421

    def test_legacy_callers_that_pass_no_host_keep_the_old_behaviour(self):
        app_ = server.create_streamable_http_app(server.app, stateless=True)
        with TestClient(app_, base_url="http://anything.example") as c:
            assert _post(c).status_code == 200


# --------------------------------------------------------------------------
# Bind defaults
# --------------------------------------------------------------------------


class TestBindDefaults:
    def test_default_host_is_loopback(self):
        assert server._build_arg_parser().parse_args([]).host == "127.0.0.1"

    def test_host_can_be_set_via_environment(self, monkeypatch):
        monkeypatch.setenv("PGTUNER_HOST", "0.0.0.0")
        assert server._build_arg_parser().parse_args([]).host == "0.0.0.0"

    def test_cli_host_beats_environment(self, monkeypatch):
        monkeypatch.setenv("PGTUNER_HOST", "0.0.0.0")
        assert server._build_arg_parser().parse_args(["--host", "10.0.0.5"]).host == "10.0.0.5"

    def test_run_server_default_host_is_loopback(self):
        import inspect
        assert inspect.signature(server.run_server).parameters["host"].default == "127.0.0.1"

    @pytest.mark.parametrize("host,expected", [
        ("127.0.0.1", True), ("localhost", True), ("::1", True), ("127.5.5.5", True),
        ("0.0.0.0", False), ("::", False), ("10.0.0.5", False), ("mcp.example.com", False),
    ])
    def test_loopback_detection(self, host, expected):
        assert server._is_loopback(host) is expected

    def test_warns_when_exposed_without_a_token(self, caplog):
        with caplog.at_level(logging.WARNING, logger=server.logger.name):
            server._warn_if_exposed("0.0.0.0", None)
        assert "PGTUNER_AUTH_TOKEN" in caplog.text

    @pytest.mark.parametrize("host,token", [("127.0.0.1", None), ("0.0.0.0", "s3cret")])
    def test_no_warning_when_loopback_or_authenticated(self, caplog, host, token):
        with caplog.at_level(logging.WARNING, logger=server.logger.name):
            server._warn_if_exposed(host, token)
        assert "PGTUNER_AUTH_TOKEN" not in caplog.text


# --------------------------------------------------------------------------
# Edge cases found in review
# --------------------------------------------------------------------------


class TestEdgeCases:
    def test_other_loopback_bind_addresses_work(self):
        with TestClient(_mcp_app("127.0.0.2"), base_url="http://127.0.0.2:8080") as c:
            assert _post(c).status_code == 200
            assert _post(c, {"Host": "evil.example:8080"}).status_code == 421

    @pytest.mark.parametrize("host", ["127.1", "127.0.1.1", "[::1]"])
    def test_shorthand_and_bracketed_loopback_forms(self, host):
        assert server._is_loopback(host) is True

    def test_empty_host_falls_back_to_loopback_instead_of_binding_everything(self, monkeypatch):
        monkeypatch.setenv("PGTUNER_HOST", "")
        assert server._build_arg_parser().parse_args([]).host == "127.0.0.1"
        assert server._build_arg_parser().parse_args(["--host", " "]).host == "127.0.0.1"

    def test_sse_endpoint_only_answers_get(self):
        # Asserted on the route table: an accidental POST /sse would open an
        # endless event stream and hang a request-based test.
        app_ = server.create_starlette_app(server.app, host="127.0.0.1")
        route = next(r for r in app_.routes if getattr(r, "path", None) == "/sse")
        assert route.methods == {"GET", "HEAD"}

    @pytest.mark.asyncio
    async def test_auth_middleware_refuses_non_http_scopes_other_than_lifespan(self):
        sent = []

        async def app(scope, receive, send):  # must never be reached for a websocket
            sent.append("APP REACHED")

        async def send(message):
            sent.append(message)

        mw = server.BearerAuthMiddleware(app, "s3cret")
        await mw({"type": "websocket", "headers": []}, None, send)
        assert "APP REACHED" not in sent
        assert sent == [{"type": "websocket.close", "code": 1008}]

        reached = []

        async def lifespan_app(scope, receive, send):
            reached.append(scope["type"])

        await server.BearerAuthMiddleware(lifespan_app, "s3cret")({"type": "lifespan"}, None, send)
        assert reached == ["lifespan"]
