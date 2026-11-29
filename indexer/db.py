"""Shared database connection handling for quantum-at-risk indexer and API.

The pool is created lazily: either explicitly with ``init_pool()`` (the indexer
calls it with no arguments; the API calls it from its FastAPI lifespan with its
own settings) or on the first ``get_db_cursor()``. Importing this module does
not open any connection.
"""

import threading
from contextlib import contextmanager

import psycopg2
from psycopg2.pool import ThreadedConnectionPool

from . import config

DB_HOST = config.DB_HOST
DB_PORT = config.DB_PORT
DB_NAME = config.DB_NAME
DB_USER = config.DB_USER
DB_PASS = config.DB_PASS

# Defaults are the indexer's settings: same pool size as before (1..20), no
# statement timeout, read-write. The API overrides them via init_pool(...).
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

# Errors after which a connection must not be reused. QueryCanceled is an
# OperationalError subclass but leaves the connection healthy (the server just
# cancelled the statement), so it is excluded to avoid reconnect churn when
# statement_timeout fires.
_BROKEN_CONN_ERRORS = (psycopg2.OperationalError, psycopg2.InterfaceError)
_HEALTHY_CONN_ERRORS = (psycopg2.extensions.QueryCanceledError,)


class PoolTimeout(Exception):
    """No connection became free within the pool timeout."""


class _BlockingPool:
    """ThreadedConnectionPool that waits (bounded) for a free connection.

    psycopg2's pool raises PoolError as soon as maxconn connections are checked
    out. A BoundedSemaphore with maxconn slots is taken before getconn() and
    released after putconn(), so at most maxconn connections are ever in use and
    callers past that wait up to ``timeout`` seconds, then get PoolTimeout.
    """

    def __init__(self, minconn, maxconn, timeout, **connect_kwargs):
        self.maxconn = maxconn
        self.timeout = timeout
        self._sem = threading.BoundedSemaphore(maxconn)
        self._pool = ThreadedConnectionPool(minconn, maxconn, **connect_kwargs)

    def getconn(self):
        if not self._sem.acquire(timeout=self.timeout):
            raise PoolTimeout(
                f"no database connection available within {self.timeout}s"
            )
        try:
            # Discard connections that are already known to be closed (e.g.
            # Postgres restarted while they sat idle). Bounded: once the idle
            # list is drained, getconn() opens a brand-new connection.
            for _ in range(self.maxconn + 1):
                conn = self._pool.getconn()
                if not conn.closed:
                    return conn
                self._pool.putconn(conn, close=True)
            raise psycopg2.InterfaceError("could not obtain an open connection")
        except BaseException:
            self._sem.release()
            raise

    def putconn(self, conn, close=False):
        try:
            self._pool.putconn(conn, close=close or bool(conn.closed))
        finally:
            self._sem.release()

    def closeall(self):
        self._pool.closeall()


_pool = None
_settings = dict(_DEFAULT_SETTINGS)
_lock = threading.Lock()


def init_pool(
    minconn=None,
    maxconn=None,
    timeout=None,
    options=None,
    application_name=None,
):
    """Initialize the connection pool. Call this once at startup.

    Any argument given overrides the default (indexer) setting and is
    remembered, so a later lazy re-init uses the same settings. Calling it
    while a pool already exists does nothing.

    options: libpq ``options`` string, e.g.
        "-c statement_timeout=5000 -c default_transaction_read_only=on".
    """
    global _pool
    with _lock:
        if _pool is not None:
            return
        overrides = {
            "minconn": minconn,
            "maxconn": maxconn,
            "timeout": timeout,
            "options": options,
            "application_name": application_name,
        }
        _settings.update({k: v for k, v in overrides.items() if v is not None})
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
            s["minconn"], s["maxconn"], s["timeout"], **connect_kwargs
        )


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
    if _pool is None:
        init_pool()
    pool = _pool  # keep a reference in case the pool is re-created meanwhile
    conn = pool.getconn()
    discard = False
    try:
        with conn:  # transaction management
            with conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
    except _BROKEN_CONN_ERRORS as e:
        if not isinstance(e, _HEALTHY_CONN_ERRORS):
            discard = True
        raise
    finally:
        pool.putconn(conn, close=discard or bool(conn.closed))
