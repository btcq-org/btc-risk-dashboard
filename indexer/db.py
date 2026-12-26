"""Shared database connection handling for quantum-at-risk indexer and API.

The pool is created lazily: either explicitly with ``init_pool()`` (the indexer
calls it with no arguments; the API calls it from its FastAPI lifespan) or on
the first ``get_db_cursor()``. Importing this module does not open any
connection. ``configure()`` sets the pool settings without connecting, so a
process (like the API) can make sure even a lazily created pool uses its
settings. ``use_credentials()`` does the same for the role it connects as.
"""

import logging
import math
import threading
import time
from contextlib import contextmanager

import psycopg2
import psycopg2.errors
import psycopg2.extensions
import psycopg2.pool

from . import config

logger = logging.getLogger(__name__)

DB_HOST = config.DB_HOST
DB_PORT = config.DB_PORT
DB_NAME = config.DB_NAME

# Credentials used when the pool is created. The indexer uses DB_USER/DB_PASS;
# the API switches to the read-only role with use_credentials() before connecting.
_user = config.DB_USER
_password = config.DB_PASS
_password_env = "DB_PASS"  # named in the error when the password is missing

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


# libpq treats any connect_timeout below 2 seconds (other than 0) as 2.
_LIBPQ_MIN_CONNECT_TIMEOUT = 2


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
    """Thread-safe connection pool that waits (bounded) for a free connection.

    psycopg2's ThreadedConnectionPool raises PoolError as soon as maxconn
    connections are checked out, and it opens new connections while holding
    its internal lock, so during an outage every caller queues behind every
    slow connect. This pool instead:

    - limits checkouts with a BoundedSemaphore(maxconn): callers past that
      wait at most ``timeout`` seconds, then get PoolTimeout;
    - holds its lock only for list operations, never while connecting or
      pinging, so a slow connect only delays the caller that makes it, never
      the others;
    - gives a connect made during checkout only the time left until the
      checkout deadline (``timeout`` after the call started), so a database
      outage turns into a timely error instead of a full DB_CONNECT_TIMEOUT
      wait. libpq takes whole seconds with a minimum of 2, so the connect
      timeout is that remaining time rounded up, at least 2 s and at most
      DB_CONNECT_TIMEOUT;
    - keeps at most ``minconn`` idle connections and closes the rest when they
      are returned, like psycopg2's pool did.

    Stale connections: psycopg2 only notices a dead socket when it is used, so
    ``conn.closed`` alone can't catch connections that died while idle (e.g.
    Postgres restarted). An idle connection is therefore checked with a cheap
    ``SELECT 1`` before being handed out if either
      - it sat idle longer than ``ping_idle`` seconds, or
      - it went idle before the last time a connection was found broken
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
        self.minconn = minconn
        self.maxconn = maxconn
        self.timeout = timeout
        self.ping_idle = ping_idle
        self._connect_kwargs = connect_kwargs
        self._sem = threading.BoundedSemaphore(maxconn)
        self._lock = threading.Lock()  # guards _idle, _closed, _broken_at
        self._idle = []  # (conn, monotonic time it went idle), newest last
        self._closed = False
        self._broken_at = float("-inf")
        try:
            for _ in range(minconn):
                self._idle.append((self._connect(), time.monotonic()))
        except BaseException:
            self.closeall()
            raise

    @property
    def closed(self):
        return self._closed

    def _connect(self, deadline=None):
        kwargs = self._connect_kwargs
        if deadline is not None:
            remaining = math.ceil(max(0.0, deadline - time.monotonic()))
            connect_timeout = max(_LIBPQ_MIN_CONNECT_TIMEOUT, remaining)
            configured = kwargs.get("connect_timeout")
            if configured:  # 0 / unset means "no limit" to libpq
                connect_timeout = min(connect_timeout, configured)
            kwargs = {**kwargs, "connect_timeout": connect_timeout}
        return psycopg2.connect(**kwargs)

    def mark_broken(self):
        with self._lock:
            self._broken_at = time.monotonic()

    @staticmethod
    def _close_quietly(conn):
        try:
            conn.close()
        except Exception:
            pass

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
        deadline = time.monotonic() + self.timeout
        if not self._sem.acquire(timeout=self.timeout):
            raise PoolTimeout(
                f"no database connection available within {self.timeout}s"
            )
        try:
            while True:
                with self._lock:
                    if self._closed:
                        raise psycopg2.pool.PoolError("connection pool is closed")
                    if not self._idle:
                        break
                    conn, idle_since = self._idle.pop()  # most recently used
                    broken_at = self._broken_at
                needs_ping = idle_since <= broken_at or (
                    time.monotonic() - idle_since > self.ping_idle
                )
                if not conn.closed and (not needs_ping or self._ping(conn)):
                    return conn
                # Dead (closed, or failed the ping): drop it and try the next.
                self.mark_broken()
                self._close_quietly(conn)
            # No idle connection left: open a new one, outside the lock.
            return self._connect(deadline)
        except BaseException:
            self._sem.release()
            raise

    def putconn(self, conn, close=False):
        try:
            keep = not close and not _conn_is_broken(conn)
            if keep:
                # Return the session to a clean state before reuse, as
                # psycopg2's pool did.
                status = conn.info.transaction_status
                if status != psycopg2.extensions.TRANSACTION_STATUS_IDLE:
                    try:
                        conn.rollback()
                    except psycopg2.Error:
                        keep = False
            with self._lock:
                # Checked together with shutdown, under the same lock, so a
                # concurrent closeall() can't make this raise and hide the
                # request's own result or error.
                if keep and not self._closed and len(self._idle) < self.minconn:
                    self._idle.append((conn, time.monotonic()))
                    return
            self._close_quietly(conn)
        finally:
            self._sem.release()

    def closeall(self):
        """Close idle connections and refuse new checkouts. Connections still
        checked out are closed when they are returned."""
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
        for conn, _ in idle:
            self._close_quietly(conn)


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


def _missing_password(password_env):
    return RuntimeError(
        f"{password_env} is not set. Set it in the environment or .env "
        "(there is no default password)."
    )


def use_credentials(user, password, password_env="DB_PASS"):
    """Select the role the pool connects as. Must be called before the pool is created."""
    global _user, _password, _password_env
    with _lock:
        if _pool is not None:
            raise RuntimeError(
                "use_credentials() must be called before the connection pool is created"
            )
        if not password:
            raise _missing_password(password_env)
        _user, _password, _password_env = user, password, password_env


def _create_pool():
    """Create the pool from _settings if needed and return it. Holds _lock."""
    global _pool
    with _lock:
        if _pool is None:
            if not _password:
                raise _missing_password(_password_env)
            s = _settings
            connect_kwargs = dict(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=_user,
                password=_password,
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
