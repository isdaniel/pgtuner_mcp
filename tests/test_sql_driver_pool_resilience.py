"""A statement-level failure must not tear down the shared connection pool.

``QueryCanceled`` (statement_timeout), ``LockNotAvailable`` (lock_timeout) and
``DeadlockDetected`` subclass ``OperationalError`` but leave the connection
healthy. Only connection-level errors should invalidate the pool; otherwise one
caller's failure breaks every concurrent caller.
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import psycopg
import pytest
from psycopg import errors as pgerr
from psycopg_pool import PoolTimeout

from pgtuner_mcp.services.sql_driver import DbConnPool, SqlDriver


class _FailingCursor:
    def __init__(self, exc: BaseException):
        self._exc = exc
        self.description = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def execute(self, query, params=None):
        if query.startswith("BEGIN"):
            return
        raise self._exc

    def nextset(self):
        return None

    async def fetchall(self):
        return []


class _Conn:
    def __init__(self, exc):
        self._exc = exc

    def cursor(self, **_):
        return _FailingCursor(self._exc)

    async def rollback(self):
        pass


def _driver_failing_with(exc: BaseException) -> tuple[SqlDriver, DbConnPool]:
    @asynccontextmanager
    async def connection():
        yield _Conn(exc)

    class _FakeAsyncPool:
        pass

    fake = _FakeAsyncPool()
    fake.connection = connection

    pool = DbConnPool("postgresql://u:p@h/d")
    pool.pool = fake
    pool._is_valid = True
    return SqlDriver(pool), pool


STATEMENT_LEVEL = [
    pgerr.QueryCanceled("canceling statement due to statement timeout"),
    pgerr.LockNotAvailable("canceling statement due to lock timeout"),
    pgerr.DeadlockDetected("deadlock detected"),
    pgerr.SerializationFailure("could not serialize access"),
    pgerr.UndefinedTable('relation "nope" does not exist'),
    pgerr.ReadOnlySqlTransaction("cannot execute CREATE TABLE in a read-only transaction"),
]

CONNECTION_LEVEL = [
    OSError("socket closed"),
    ConnectionError("reset by peer"),
    TimeoutError("timed out"),
    PoolTimeout("couldn't get a connection after 30.00 sec"),
    psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly"),
    pgerr.AdminShutdown("terminating connection due to administrator command"),
    pgerr.CrashShutdown("terminating connection because of crash of another server process"),
    pgerr.CannotConnectNow("the database system is starting up"),
    pgerr.ConnectionFailure("connection failure"),
]


@pytest.mark.parametrize("exc", STATEMENT_LEVEL, ids=lambda e: type(e).__name__)
@pytest.mark.asyncio
async def test_statement_level_error_keeps_pool_valid(exc):
    driver, pool = _driver_failing_with(exc)
    before = pool.pool
    with pytest.raises(type(exc)):
        await driver.execute_query("SELECT 1")
    assert pool.is_valid is True
    assert pool.pool is before  # not torn down / replaced


@pytest.mark.parametrize("exc", CONNECTION_LEVEL, ids=lambda e: type(e).__name__)
@pytest.mark.asyncio
async def test_connection_level_error_still_invalidates_pool(exc):
    driver, pool = _driver_failing_with(exc)
    with pytest.raises(type(exc)):
        await driver.execute_query("SELECT 1")
    assert pool.is_valid is False


@pytest.mark.asyncio
async def test_statement_level_error_is_not_recorded_as_pool_last_error():
    """`last_error` feeds reconnect diagnostics; a user query error is not one."""
    driver, pool = _driver_failing_with(pgerr.QueryCanceled("canceling statement due to statement timeout"))
    with pytest.raises(pgerr.QueryCanceled):
        await driver.execute_query("SELECT 1")
    assert pool.last_error is None


@pytest.mark.parametrize("exc", [
    pgerr.DatabaseDropped("database dropped"),  # 57P04
    pgerr.IdleSessionTimeout("terminating connection due to idle-session timeout"),  # 57P05
], ids=lambda e: type(e).__name__)
@pytest.mark.asyncio
async def test_session_ending_sqlstates_invalidate_the_pool(exc):
    driver, pool = _driver_failing_with(exc)
    with pytest.raises(type(exc)):
        await driver.execute_query("SELECT 1")
    assert pool.is_valid is False


def test_pool_options_force_standard_conforming_strings(monkeypatch):
    """ensure_single_statement() lexes with standard_conforming_strings=on; the
    server must lex the same way or `'\' ; COMMIT` hides a second statement."""
    from pgtuner_mcp.services.sql_driver import _build_pg_options
    assert "-c standard_conforming_strings=on" in _build_pg_options()
    monkeypatch.setenv("PGTUNER_STATEMENT_TIMEOUT_MS", "1 -c standard_conforming_strings=off")
    assert "standard_conforming_strings=off" not in _build_pg_options()
