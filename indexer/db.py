"""Shared database connection handling for quantum-at-risk indexer and API.

The pool is created lazily: either explicitly with ``init_pool()`` (the indexer
calls it with no arguments; the API calls it from its FastAPI lifespan) or on
the first ``get_db_cursor()``. Importing this module does not open any
connection. ``configure()`` sets the pool settings without connecting, so a
process (like the API) can make sure even a lazily created pool uses its
settings.
"""

import logging
import threading
import time
from contextlib import contextmanager

import psycopg2
import psycopg2.errors
import psycopg2.extensions
from psycopg2.pool import ThreadedConnectionPool

from . import config

logger = logging.getLogger(__name__)

DB_HOST = config.DB_HOST
DB_PORT = config.DB_PORT
DB_NAME = config.DB_NAME
DB_USER = config.DB_USER
DB_PASS = config.DB_PASS

# Defaults are the indexer's settings: same pool size as before (1..20), no
# statement timeout, read-write. The API overrides them via configure().
_DEFAULT_SETTINGS = {
    "minconn": 1,
    "maxconn": 20,
    "timeout": config.DB_POOL_TIMEOUT,
    "options": None,
    "application_name": "btcq-indexer",
}

# TCP keepalives so a dead peer (network drop, Postgres host gone) is detected
# instead of a socket hanging forever.
_KEEPALIVE_KWARGS = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}

# Errors after which a connection must not be reused...
_BROKEN_CONN_ERRORS = (psycopg2.OperationalError, psycopg2.InterfaceError)
# ...except these OperationalError subclasses: the server rejected or cancelled
# one statement/transaction but the session itself is fine (statement_timeout,
# deadlock, serialization failure, NOWAIT lock). Closing the connection for
# them would only cause reconnect churn. They are still discarded if the
# connection turns out to be closed or in an unknown state.
_HEALTHY_CONN_ERRORS = (
    psycopg2.extensions.QueryCanceledError,
    psycopg2.extensions.TransactionRollbackError,
    psycopg2.errors.LockNotAvailable,
)


class PoolTimeout(Exception):
    """No connection became free within the pool timeout."""


def _conn_is_broken(conn):
    if conn.closed:
        return True
    try:
        status = conn.info.transaction_status
    except psycopg2.Error:
        return True
    return status == psycopg2.extensions.TRANSACTION_STATUS_UNKNOWN


class _BlockingPool:
    """ThreadedConnectionPool that waits (bounded) for a free connection.

    psycopg2's pool raises PoolError as soon as maxconn connections are checked
    out. A BoundedSemaphore with maxconn slots is taken before getconn() and
    released after putconn(), so at most maxconn connections are ever in use and
    callers past that wait up to ``timeout`` seconds, then get PoolTimeout.

    Stale connections: psycopg2 only notices a dead socket when it is used, so
    ``conn.closed`` alone can't catch connections that died while idle (e.g.
    Postgres restarted). An idle connection is therefore checked with a cheap
    ``SELECT 1`` before being handed out if either
      - it sat idle longer than ``ping_idle`` seconds, or
      - it was returned before the last time a connection was found broken
        (one failure suggests the server restarted, so all older connections
        are suspect).
    Busy connections that are reused within ``ping_idle`` are not pinged.
    """

    def __init__(self, minconn, maxconn, timeout, ping_idle, **connect_kwargs):
        if maxconn < 1 or not 0 <= minconn <= maxconn:
            raise ValueError(
                f"invalid pool size minconn={minconn} maxconn={maxconn}: need "
                "0 <= minconn <= maxconn and maxconn >= 1 (check "
                "API_DB_POOL_MIN / API_DB_POOL_MAX)"
            )
        if timeout < 0:
            raise ValueError(
                f"invalid pool timeout {timeout}: must be >= 0 (check "
                "API_DB_POOL_TIMEOUT / DB_POOL_TIMEOUT)"
            )
        self.maxconn = maxconn
        self.timeout = timeout
        self.ping_idle = ping_idle
        self._sem = threading.BoundedSemaphore(maxconn)
        self._lock = threading.Lock()
        self._broken_at = float("-inf")
        self._pool = ThreadedConnectionPool(minconn, maxconn, **connect_kwargs)
        # The minconn connections opened up front count as idle from now on,
        # so they are pinged like any other idle connection.
        now = time.monotonic()
        # id(conn) -> monotonic time it went idle
        self._returned_at = {id(c): now for c in self._pool._pool}

    def mark_broken(self):
        with self._lock:
            self._broken_at = time.monotonic()

    def _needs_ping(self, conn):
        with self._lock:
            returned_at = self._returned_at.pop(id(conn), None)
            broken_at = self._broken_at
        if returned_at is None:
            return False  # brand-new connection
        return returned_at <= broken_at or (
            time.monotonic() - returned_at > self.ping_idle
        )

    @staticmethod
    def _ping(conn):
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            conn.rollback()  # leave the session idle, not in a transaction
            return True
        except psycopg2.Error:
            return False

    def getconn(self):
        if not self._sem.acquire(timeout=self.timeout):
            raise PoolTimeout(
                f"no database connection available within {self.timeout}s"
            )
        try:
            # Discard dead connections. Bounded: once the idle list is
            # drained, getconn() opens a brand-new connection.
            for _ in range(self.maxconn + 1):
                conn = self._pool.getconn()
                needs_ping = self._needs_ping(conn)
                if not conn.closed and (not needs_ping or self._ping(conn)):
                    return conn
                self.mark_broken()
                self._pool.putconn(conn, close=True)
            raise psycopg2.InterfaceError("could not obtain an open connection")
        except BaseException:
            self._sem.release()
            raise

    def putconn(self, conn, close=False):
        try:
            if self._pool.closed:
                # shutdown_pool() ran while this connection was checked out;
                # closeall() already closed it. Nothing to return it to.
                return
            close = close or _conn_is_broken(conn)
            if not close:
                with self._lock:
                    self._returned_at[id(conn)] = time.monotonic()
            self._pool.putconn(conn, close=close)
            if conn.closed:
                # Discarded (or closed by psycopg2 because more than minconn
                # were idle): forget it so a new object reusing its id() isn't
                # mistaken for it.
                with self._lock:
                    self._returned_at.pop(id(conn), None)
        finally:
            self._sem.release()

    def closeall(self):
        self._pool.closeall()


_pool = None
_settings = dict(_DEFAULT_SETTINGS)
_lock = threading.Lock()


def _apply(overrides):
    """Merge non-None overrides into _settings. Caller holds _lock."""
    new = {k: v for k, v in overrides.items() if v is not None}
    changed = {k: v for k, v in new.items() if _settings.get(k) != v}
    _settings.update(new)
    if changed and _pool is not None:
        logger.warning(
            "database pool already exists; new settings %s only apply after "
            "shutdown_pool()",
            sorted(changed),
        )


def configure(
    minconn=None,
    maxconn=None,
    timeout=None,
    options=None,
    application_name=None,
):
    """Set pool settings without opening any connection.

    Arguments that are given override the default (indexer) settings and are
    used by the next pool created, whether by init_pool() or lazily by
    get_db_cursor().

    options: libpq ``options`` string, e.g.
        "-c statement_timeout=5000 -c default_transaction_read_only=on".
    """
    with _lock:
        _apply(
            {
                "minconn": minconn,
                "maxconn": maxconn,
                "timeout": timeout,
                "options": options,
                "application_name": application_name,
            }
        )


def _create_pool():
    """Create the pool from _settings if needed and return it. Holds _lock."""
    global _pool
    with _lock:
        if _pool is None:
            s = _settings
            connect_kwargs = dict(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASS,
                connect_timeout=config.DB_CONNECT_TIMEOUT,
                application_name=s["application_name"],
                **_KEEPALIVE_KWARGS,
            )
            if s["options"]:
                connect_kwargs["options"] = s["options"]
            _pool = _BlockingPool(
                s["minconn"],
                s["maxconn"],
                s["timeout"],
                config.DB_POOL_PING_IDLE,
                **connect_kwargs,
            )
        return _pool


def init_pool(**settings):
    """Initialize the connection pool. Call this once at startup.

    Accepts the same optional settings as configure(). Calling it while a pool
    already exists does nothing (and logs a warning if the settings differ).
    """
    configure(**settings)
    return _create_pool()


def shutdown_pool():
    """Close all pool connections. Call before exit."""
    global _pool
    with _lock:
        if _pool is not None:
            _pool.closeall()
            _pool = None


@contextmanager
def get_db_cursor(cursor_factory=None):
    """Context manager for getting a DB cursor from the pool.
    Ensures the pool is initialized before use.
    Usage:
        with get_db_cursor() as cur:
            cur.execute("SELECT ...")
    The transaction commits on success and rolls back on exception; the
    connection is returned to the pool automatically (and discarded if it
    turned out to be broken).
    Raises PoolTimeout if no connection frees up within the pool timeout.
    """
    pool = _create_pool()
    conn = pool.getconn()
    discard = False
    try:
        with conn:  # transaction management
            with conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
    except _BROKEN_CONN_ERRORS as e:
        if not isinstance(e, _HEALTHY_CONN_ERRORS) or _conn_is_broken(conn):
            discard = True
            pool.mark_broken()
        raise
    finally:
        pool.putconn(conn, close=discard)
