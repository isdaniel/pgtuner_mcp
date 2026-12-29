"""
SQL Driver for PostgreSQL connections using psycopg connection pool.
"""

from __future__ import annotations

import logging
import os
import re
from typing import Any
from urllib.parse import urlparse, urlunparse

from pglast.parser import ParseError, scan
from psycopg import OperationalError
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

logger = logging.getLogger(__name__)

# pglast's scanner names: ';' is ASCII_59; comments are tokens of their own.
_SEMICOLON_TOKEN = "ASCII_59"
_COMMENT_TOKENS = frozenset({"SQL_COMMENT", "C_COMMENT"})


def ensure_single_statement(sql: str) -> None:
    """Raise ValueError unless ``sql`` is exactly one SQL statement.

    A parameter-less query is sent with the simple query protocol, which
    accepts several ``;``-separated statements in one string, so caller text
    that is interpolated into a query must be checked before it is sent.

    Statements are counted from the token stream of the PostgreSQL lexer
    (libpg_query via pglast), so semicolons inside string literals, dollar
    quotes, quoted identifiers and comments are not separators, exactly as the
    server sees them. Only the lexer is used on purpose: ``pglast.parse_sql``
    recurses natively and can overflow the C stack on very long left-deep
    input. A syntax error is not
    this function's business (the server reports it); text the lexer itself
    rejects (unterminated quote / comment) is refused. The lexer assumes
    ``standard_conforming_strings=on``, which the pool enforces for every
    connection (see :func:`_build_pg_options`).

    Raises:
        ValueError: if the text is empty, cannot be tokenised, or holds more
            than one statement.
    """
    try:
        tokens = scan(sql)
    except ParseError as e:
        raise ValueError(
            f"Query must be exactly one valid SQL statement; it could not be tokenised: {e}"
        ) from e

    statements = 0
    in_statement = False
    for token in tokens:
        if token.name in _COMMENT_TOKENS:
            continue
        if token.name == _SEMICOLON_TOKEN:
            in_statement = False
        elif not in_statement:
            statements += 1
            in_statement = True

    if statements != 1:
        raise ValueError(
            f"Query must contain exactly one SQL statement, found {statements}. "
            "Multiple statements are not allowed."
        )


# --- secret masking ---------------------------------------------------------
# libpq key/value pair (`password=...`, `db_password=...`, `PGPASSWORD=...`,
# `sslpassword=...`), URI query parameter, or `--password=...` flag.
#  * quoted value: may hold spaces and doubled quotes; whitespace around '=' is fine
#  * unquoted value: must follow '=' directly and must not look like a bind
#    parameter, so SQL such as `WHERE password = $2` or `password = "col"` is
#    left alone.
_KEY_VALUE_SECRET = re.compile(
    r"(\b\w*password\s*=\s*)'(?:[^'\\]|\\.|'')*'"
    r"|(\b\w*password=)(?![$%?\s'\"])[^\s&'\"]+",
    re.IGNORECASE,
)

# SQL `... PASSWORD '<literal>'` (CREATE/ALTER ROLE, USER MAPPING options, ...).
# Literal forms: '..', E'..', $tag$..$tag$; whitespace and comments may sit
# between the keyword and the literal. pg_stat_statements keeps utility
# statements verbatim, constants included.
_SQL_PASSWORD_LITERAL = re.compile(
    # Every sub-pattern is unambiguous (no `.*?` that can stretch across a
    # closing delimiter) and the dollar-quoted body is bounded, so crafted text
    # cannot make this backtrack quadratically or worse.
    r"(\bpassword(?:\s|/\*(?:[^*]|\*(?!/))*\*/|--[^\n]*\n)+)"
    r"(?:[eE]'(?:[^'\\]|\\.|'')*'|'(?:[^']|'')*'|(\$\w*\$).{0,512}?\2)",
    re.IGNORECASE | re.DOTALL,
)

# A connection URI embedded in text. Stops at whitespace and quotes so it does
# not swallow the `')` that closes e.g. dblink_connect('postgresql://...').
_URI_IN_TEXT = re.compile(r"""postgres(?:ql)?://[^\s'"`<>]+""")


def _mask_key_value(match: re.Match[str]) -> str:
    if match.group(1):
        return match.group(1) + "'****'"
    return match.group(2) + "****"


def obfuscate_password(connection_string: str | None) -> str | None:
    """
    Obfuscate the password in a connection string for logging.

    Args:
        connection_string: PostgreSQL connection string

    Returns:
        Connection string with password replaced by asterisks
    """
    if not connection_string:
        return None

    try:
        parsed = urlparse(connection_string)
        if parsed.password:
            # Replace password with asterisks
            netloc = f"{parsed.username}:****@{parsed.hostname}"
            if parsed.port:
                netloc += f":{parsed.port}"
            result = urlunparse(parsed._replace(netloc=netloc))
        else:
            result = connection_string
        # `?password=...` and libpq `host=... password=...` forms
        return _KEY_VALUE_SECRET.sub(_mask_key_value, result)
    except Exception:
        return "****"


# SQLSTATEs that mean the *connection/server* is going away rather than that a
# single statement failed: class 08 (connection exception) is matched by prefix,
# plus the three class-57 shutdown states. 57014 (query_canceled) is a statement
# timeout and is deliberately not listed.
_CONNECTION_LOSS_SQLSTATES = frozenset({
    "57P01",  # admin_shutdown
    "57P02",  # crash_shutdown
    "57P03",  # cannot_connect_now
    "57P04",  # database_dropped
    "57P05",  # idle_session_timeout
})


def _is_connection_level_error(exc: BaseException) -> bool:
    """True if ``exc`` means the pooled connection can no longer be trusted.

    Errors the server reported for one statement (``QueryCanceled``,
    ``LockNotAvailable``, ``DeadlockDetected``...) carry a SQLSTATE and leave
    the connection healthy. Anything without a SQLSTATE (OSError, libpq-level
    failures, ``PoolTimeout``) is treated as a connection problem.
    """
    sqlstate = getattr(exc, "sqlstate", None)
    if not sqlstate:
        return True
    return sqlstate.startswith("08") or sqlstate in _CONNECTION_LOSS_SQLSTATES


def _build_pg_options() -> str:
    """Build the Postgres `-c` options string from env vars.

    Values are validated as non-negative integers; non-conforming inputs
    fall back to defaults to prevent configuration injection into libpq.
    """
    def _digits(name: str, default: str) -> str:
        v = os.environ.get(name, default)
        return v if v.isdigit() else default

    stmt = _digits("PGTUNER_STATEMENT_TIMEOUT_MS", "30000")
    idle = _digits("PGTUNER_IDLE_TXN_TIMEOUT_MS", "60000")
    lock = _digits("PGTUNER_LOCK_TIMEOUT_MS", "5000")
    return (
        f"-c statement_timeout={stmt} "
        f"-c idle_in_transaction_session_timeout={idle} "
        f"-c lock_timeout={lock} "
        # ensure_single_statement() counts statements with a lexer that assumes
        # standard string literals; make the server lex the same way even when
        # a legacy server/database/role default has this off.
        f"-c standard_conforming_strings=on"
    )


def scrub_connection_uris(text: str | None) -> str | None:
    """Replace any password in ``text`` with `****`.

    Unlike obfuscate_password(), this handles strings that contain a URI
    embedded in surrounding text (error messages, log lines, etc.). It also
    masks libpq ``password=`` pairs and SQL ``PASSWORD '...'`` literals, which
    appear in error text, pg_stat_statements and replication settings.
    """
    if not text:
        return text
    text = _URI_IN_TEXT.sub(lambda m: obfuscate_password(m.group(0)) or "****", text)
    text = _KEY_VALUE_SECRET.sub(_mask_key_value, text)
    return _SQL_PASSWORD_LITERAL.sub(r"\1'****'", text)


def scrub_data(value: Any) -> Any:
    """Return ``value`` with every string inside it passed through the scrubber.

    Scrubbing the *values* (not the serialised JSON text) cannot break the
    JSON structure, whatever the masked text looks like.
    """
    if isinstance(value, str):
        return scrub_connection_uris(value)
    if isinstance(value, dict):
        return {k: scrub_data(v) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub_data(v) for v in value]
    if isinstance(value, tuple):
        return tuple(scrub_data(v) for v in value)
    return value


class _SecretScrubFilter(logging.Filter):
    """Mask passwords in a log record (message and traceback) before it is formatted."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
            trace = None
            if record.exc_info and record.exc_info[0] is not None:
                trace = logging.Formatter().formatException(record.exc_info)
            elif record.exc_text:
                trace = record.exc_text
        except Exception:
            return True
        clean_message = scrub_connection_uris(message)
        clean_trace = scrub_connection_uris(trace) if trace else None
        if clean_message != message or clean_trace != trace:
            record.msg, record.args = clean_message, ()
            if trace:
                record.exc_info, record.exc_text = None, clean_trace
        return True


def install_log_scrubbing() -> None:
    """Attach the scrubber to the log pipeline.

    * every handler on the root logger, so records from any logger in this
      process are covered (call it again after ``logging.basicConfig()``);
    * the loggers that can see connection errors even before logging is
      configured: psycopg_pool logs libpq's raw error text on every failed
      retry, and for a malformed DSN that text contains the password.
    """
    targets: list[logging.Filterer] = [logging.getLogger(n) for n in ("psycopg.pool", "pgtuner_mcp", __name__)]
    targets += logging.getLogger().handlers
    for target in targets:
        if not any(isinstance(f, _SecretScrubFilter) for f in target.filters):
            target.addFilter(_SecretScrubFilter())


install_log_scrubbing()


class DbConnPool:
    """Database connection manager using psycopg's connection pool."""

    def __init__(self, connection_url: str | None = None):
        """
        Initialize the connection pool.

        Args:
            connection_url: PostgreSQL connection URL
        """
        self.connection_url = connection_url
        self.pool: AsyncConnectionPool | None = None
        self._is_valid = False
        self._last_error: str | None = None

    def _set_last_error(self, message: str | None) -> None:
        """Store an error message, scrubbing any embedded connection-string password."""
        self._last_error = scrub_connection_uris(message)

    async def connect(self, connection_url: str | None = None) -> AsyncConnectionPool:
        """
        Initialize connection pool with retry logic.

        Args:
            connection_url: PostgreSQL connection URL (optional if set in constructor)

        Returns:
            The initialized connection pool

        Raises:
            ValueError: If connection fails
        """
        # If we already have a valid pool, return it
        if self.pool and self._is_valid:
            return self.pool

        url = connection_url or self.connection_url
        self.connection_url = url

        if not url:
            self._is_valid = False
            self._last_error = "Database connection URL not provided"
            raise ValueError(self._last_error)

        # Close any existing pool before creating a new one
        await self.close()

        try:
            # Configure connection pool with appropriate settings
            self.pool = AsyncConnectionPool(
                conninfo=url,
                min_size=1,
                max_size=5,
                open=False,  # Don't connect immediately
                kwargs={"options": _build_pg_options()},
            )

            # Open the pool explicitly
            await self.pool.open()

            # Test the connection pool by executing a simple query
            async with self.pool.connection() as conn:
                async with conn.cursor() as cursor:
                    await cursor.execute("SELECT 1")

            self._is_valid = True
            self._last_error = None
            logger.info(f"Connected to database: {obfuscate_password(url)}")
            return self.pool

        except Exception as e:
            self._is_valid = False
            self._set_last_error(str(e))

            # Clean up failed pool
            await self.close()

            # `from None`: the chained exception would print libpq's raw text
            # (which echoes the whole DSN for a malformed one) in the traceback.
            raise ValueError(f"Connection attempt failed: {scrub_connection_uris(str(e))}") from None

    async def close(self) -> None:
        """Close the connection pool."""
        if self.pool:
            try:
                await self.pool.close()
            except Exception as e:
                logger.warning(f"Error closing pool: {e}")
            finally:
                self.pool = None
                self._is_valid = False

    @property
    def is_valid(self) -> bool:
        """Check if the connection pool is valid."""
        return self._is_valid

    @property
    def last_error(self) -> str | None:
        """Get the last error message."""
        return self._last_error

    async def reconnect(self) -> bool:
        """
        Attempt to reconnect to the database if the pool is invalid.

        Returns:
            True if reconnection was successful, False otherwise
        """
        if self._is_valid and self.pool:
            return True

        if not self.connection_url:
            logger.error("Cannot reconnect: no connection URL stored")
            return False

        try:
            await self.connect(self.connection_url)
            return True
        except Exception as e:
            logger.error(f"Reconnection failed: {e}")
            return False


class SqlDriver:
    """
    Adapter class that wraps a PostgreSQL connection pool.
    Provides methods for executing queries with proper transaction handling.
    """

    def __init__(self, pool: DbConnPool):
        """
        Initialize with a database connection pool.

        Args:
            pool: Database connection pool
        """
        self.pool = pool

    async def execute_query(
        self,
        query: str,
        params: list[Any] | None = None,
        force_readonly: bool = True,
    ) -> list[dict[str, Any]] | None:
        """
        Execute a query and return results.

        Args:
            query: SQL query to execute
            params: Query parameters
            force_readonly: Whether to enforce read-only mode

        Returns:
            List of dictionaries representing rows or None for non-SELECT queries

        Raises:
            ValueError: If pool is not connected and reconnection fails, or if a
                read-only query without parameters is not exactly one statement
            Exception: If query execution fails
        """
        # Parameter-less text is sent with the simple query protocol, which
        # accepts several statements in one string. Require exactly one
        # *before* a connection is taken or a transaction is opened. (With
        # params psycopg uses the extended protocol, which the server limits to
        # one statement.)
        if force_readonly and not params:
            try:
                ensure_single_statement(query)
            except ValueError as e:
                logger.warning(f"Rejected read-only query ({query[:100]!r}...): {e}")
                raise

        # Attempt reconnection if pool is invalid
        if not self.pool.pool or not self.pool.is_valid:
            logger.warning("Pool not connected, attempting to reconnect...")
            if await self.pool.reconnect():
                logger.info("Reconnection successful")
            else:
                raise ValueError(
                    f"Database pool not connected and reconnection failed. "
                    f"Last error: {self.pool.last_error}"
                )

        try:
            async with self.pool.pool.connection() as connection:
                return await self._execute_with_connection(
                    connection, query, params, force_readonly
                )
        except (ConnectionError, OSError, TimeoutError, OperationalError, PoolTimeout) as e:
            if not _is_connection_level_error(e):
                # The server answered and rejected *this statement* (statement /
                # lock timeout, deadlock, serialization failure, ...). The
                # connection is healthy: do not tear the shared pool down, that
                # would fail every concurrent caller.
                logger.error(f"Error executing query: {e}")
                raise
            self.pool._is_valid = False
            self.pool._set_last_error(str(e))
            logger.error(f"Connection error, marking pool as invalid: {e}")
            raise
        except Exception as e:
            logger.error(f"Error executing query: {e}")
            raise

    async def _execute_with_connection(
        self,
        connection,
        query: str,
        params: list[Any] | None,
        force_readonly: bool
    ) -> list[dict[str, Any]] | None:
        """
        Execute query with the given connection.

        Args:
            connection: Database connection
            query: SQL query to execute
            params: Query parameters
            force_readonly: Whether to enforce read-only mode

        Returns:
            List of dictionaries representing rows or None
        """
        transaction_started = False

        try:
            async with connection.cursor(row_factory=dict_row) as cursor:
                # Start read-only transaction if requested
                if force_readonly:
                    await cursor.execute("BEGIN TRANSACTION READ ONLY")
                    transaction_started = True

                if params:
                    await cursor.execute(query, params)
                else:
                    await cursor.execute(query)

                # For multiple statements, move to the last statement's results
                while cursor.nextset():
                    pass

                # No results (like DDL statements)
                if cursor.description is None:
                    if not force_readonly:
                        await cursor.execute("COMMIT")
                    elif transaction_started:
                        await cursor.execute("ROLLBACK")
                        transaction_started = False
                    return None

                # Get results from the last statement only
                rows = await cursor.fetchall()

                # End the transaction appropriately
                if not force_readonly:
                    await cursor.execute("COMMIT")
                elif transaction_started:
                    await cursor.execute("ROLLBACK")
                    transaction_started = False

                return [dict(row) for row in rows]

        except Exception as e:
            # Try to roll back the transaction if it's still active
            if transaction_started:
                try:
                    await connection.rollback()
                except Exception as rollback_error:
                    logger.error(f"Error rolling back transaction: {rollback_error}")

            logger.error(f"Error executing query ({query[:100]!r}...): {e}")
            raise


async def check_extension_installed(driver: SqlDriver, extension_name: str) -> bool:
    """
    Check if a PostgreSQL extension is installed.

    Args:
        driver: SQL driver instance
        extension_name: Name of the extension to check

    Returns:
        True if the extension is installed
    """
    try:
        result = await driver.execute_query(
            "SELECT 1 FROM pg_extension WHERE extname = %s",
            [extension_name]
        )
        return result is not None and len(result) > 0
    except Exception:
        return False


async def check_extension_available(driver: SqlDriver, extension_name: str) -> bool:
    """
    Check if a PostgreSQL extension is available (can be installed).

    Args:
        driver: SQL driver instance
        extension_name: Name of the extension to check

    Returns:
        True if the extension is available
    """
    try:
        result = await driver.execute_query(
            "SELECT 1 FROM pg_available_extensions WHERE name = %s",
            [extension_name]
        )
        return result is not None and len(result) > 0
    except Exception:
        return False


async def get_postgres_version(driver: SqlDriver) -> int:
    """
    Get the major PostgreSQL version as an integer.

    Args:
        driver: SQL driver instance

    Returns:
        Major PostgreSQL version (e.g., 16 for PostgreSQL 16.2)
    """
    try:
        result = await driver.execute_query("SHOW server_version")
        if result:
            version_string = result[0]["server_version"]
            major_version = version_string.split(".")[0]
            return int(major_version)
    except Exception as e:
        logger.warning(f"Could not determine PostgreSQL version: {e}")
    return 0
