"""Unit tests for the blocking connection pool in indexer/db.py.

No Postgres needed: psycopg2.connect is replaced with a fake, so the real
psycopg2 ThreadedConnectionPool logic runs on fake connections.
"""

import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path

import psycopg2
import psycopg2.errors
import psycopg2.extensions
import pytest

from indexer import db

REPO_ROOT = Path(__file__).resolve().parent.parent


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        if self.conn.dead:  # server side is gone; psycopg2 notices on use
            self.conn.closed = 2
            raise psycopg2.OperationalError("server closed the connection")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeInfo:
    transaction_status = psycopg2.extensions.TRANSACTION_STATUS_IDLE


class FakeConn:
    def __init__(self, kwargs):
        self.kwargs = kwargs
        self.closed = 0
        self.dead = False
        self.executed = []
        self.close_calls = 0
        self.commits = 0
        self.rollbacks = 0
        self.info = FakeInfo()

    def cursor(self, cursor_factory=None):
        return FakeCursor(self)

    def close(self):
        self.close_calls += 1
        self.closed = 1

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.commit()
        else:
            self.rollback()
        return False


@pytest.fixture
def fake_connect(monkeypatch):
    """Patch psycopg2.connect; returns the list of connections created."""
    created = []

    def connect(*args, **kwargs):
        conn = FakeConn(kwargs)
        created.append(conn)
        return conn

    monkeypatch.setattr(psycopg2, "connect", connect)
    yield created


@pytest.fixture(autouse=True)
def reset_pool():
    db.shutdown_pool()
    db._settings.clear()
    db._settings.update(db._DEFAULT_SETTINGS)
    yield
    db.shutdown_pool()
    db._settings.clear()
    db._settings.update(db._DEFAULT_SETTINGS)


def _hold_cursor(acquired, release, errors):
    try:
        with db.get_db_cursor():
            acquired.release()
            release.wait(5)
    except Exception as e:  # pragma: no cover - reported via errors
        errors.append(e)
        acquired.release()


def test_third_caller_waits_until_a_connection_is_released(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=5)
    acquired = threading.Semaphore(0)
    release = threading.Event()
    errors = []
    holders = [
        threading.Thread(target=_hold_cursor, args=(acquired, release, errors))
        for _ in range(2)
    ]
    for t in holders:
        t.start()
    assert acquired.acquire(timeout=2) and acquired.acquire(timeout=2)

    third_done = threading.Event()

    def third():
        try:
            with db.get_db_cursor():
                third_done.set()
        except Exception as e:
            errors.append(e)

    t3 = threading.Thread(target=third)
    t3.start()
    # The third caller blocks (no PoolError) while both connections are held.
    assert not third_done.wait(0.3)
    assert errors == []

    release.set()
    t3.join(5)
    for t in holders:
        t.join(5)
    assert third_done.is_set()
    assert errors == []


def test_caller_gets_pool_timeout_after_timeout(fake_connect):
    db.init_pool(minconn=1, maxconn=1, timeout=0.2)
    acquired = threading.Semaphore(0)
    release = threading.Event()
    errors = []
    holder = threading.Thread(target=_hold_cursor, args=(acquired, release, errors))
    holder.start()
    assert acquired.acquire(timeout=2)
    try:
        start = time.monotonic()
        with pytest.raises(db.PoolTimeout):
            with db.get_db_cursor():
                pass
        elapsed = time.monotonic() - start
        assert 0.15 <= elapsed < 2
    finally:
        release.set()
        holder.join(5)
    assert errors == []


def test_pool_timeout_is_not_a_pool_error():
    assert not issubclass(db.PoolTimeout, psycopg2.pool.PoolError)


def test_closed_connection_at_checkout_is_replaced(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    assert len(fake_connect) == 1  # minconn connection opened by the pool
    dead = fake_connect[0]
    dead.closed = 2  # e.g. Postgres restarted while it sat idle

    with db.get_db_cursor() as cur:
        assert cur.conn is not dead
        assert not cur.conn.closed
    assert len(fake_connect) == 2
    assert db._pool._sem._value == db._pool.maxconn


def test_all_idle_connections_dead_still_returns_fresh_one(fake_connect):
    db.init_pool(minconn=3, maxconn=3, timeout=1)
    for conn in fake_connect:
        conn.closed = 2
    with db.get_db_cursor() as cur:
        assert not cur.conn.closed
    assert len(fake_connect) == 4


def _spy_putconn(monkeypatch):
    calls = []
    pool = db._pool
    real = pool.putconn

    def putconn(conn, close=False):
        calls.append((conn, close))
        return real(conn, close=close)

    monkeypatch.setattr(pool, "putconn", putconn)
    return calls


@pytest.mark.parametrize(
    "exc",
    [psycopg2.OperationalError, psycopg2.InterfaceError, psycopg2.errors.AdminShutdown],
)
def test_broken_connection_error_discards_connection(fake_connect, monkeypatch, exc):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    calls = _spy_putconn(monkeypatch)
    with pytest.raises(exc):
        with db.get_db_cursor() as cur:
            used = cur.conn
            raise exc("server closed the connection unexpectedly")
    assert calls == [(used, True)]
    assert used.closed
    assert used.rollbacks == 1


@pytest.mark.parametrize(
    "exc",
    [
        psycopg2.errors.QueryCanceled,
        psycopg2.errors.DeadlockDetected,
        psycopg2.errors.SerializationFailure,
        psycopg2.errors.LockNotAvailable,
    ],
)
def test_session_level_errors_keep_connection(fake_connect, monkeypatch, exc):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    calls = _spy_putconn(monkeypatch)
    with pytest.raises(exc):
        with db.get_db_cursor() as cur:
            used = cur.conn
            raise exc("statement failed, session is fine")
    assert calls == [(used, False)]
    assert not used.closed
    assert used.rollbacks == 1


def test_session_level_error_on_closed_connection_discards(fake_connect, monkeypatch):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    calls = _spy_putconn(monkeypatch)
    with pytest.raises(psycopg2.errors.QueryCanceled):
        with db.get_db_cursor() as cur:
            used = cur.conn
            used.closed = 2
            raise psycopg2.errors.QueryCanceled("x")
    assert calls == [(used, True)]


def _use_and_return(n):
    """Check out n connections at once and return them all."""
    with ExitStack() as stack:
        return [stack.enter_context(db.get_db_cursor()).conn for _ in range(n)]


def test_connection_idle_too_long_is_pinged_and_replaced(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    (conn,) = _use_and_return(1)
    conn.dead = True  # Postgres restarted while it sat idle
    db._pool.ping_idle = -1  # treat every idle connection as idle too long

    with db.get_db_cursor() as cur:
        assert cur.conn is not conn
    assert conn.executed == ["SELECT 1"] and conn.closed


def test_unused_startup_connections_are_pinged_too(fake_connect):
    # The minconn connections opened at pool creation and never used yet must
    # not be treated as brand-new (unpinged) connections.
    db.init_pool(minconn=2, maxconn=2, timeout=1)
    startup = list(fake_connect)
    for conn in startup:
        conn.dead = True
    db._pool.ping_idle = -1
    with db.get_db_cursor() as cur:
        assert cur.conn not in startup
    assert all(c.executed == ["SELECT 1"] and c.closed for c in startup)


def test_healthy_idle_connection_ping_then_reused(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    (conn,) = _use_and_return(1)
    db._pool.ping_idle = -1
    with db.get_db_cursor() as cur:
        assert cur.conn is conn
    assert conn.executed == ["SELECT 1"]


def test_recently_used_connection_is_not_pinged(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    (conn,) = _use_and_return(1)
    with db.get_db_cursor() as cur:
        assert cur.conn is conn
    assert conn.executed == []


def test_after_one_broken_connection_older_ones_are_pinged(fake_connect):
    # Both idle connections died in a restart, but they were used recently, so
    # the idle-time rule alone wouldn't ping them.
    db.init_pool(minconn=2, maxconn=2, timeout=1)
    first, second = _use_and_return(2)
    first.dead = second.dead = True

    # The first request still fails: nothing has told us the server restarted.
    with pytest.raises(psycopg2.OperationalError):
        with db.get_db_cursor() as cur:
            cur.execute("SELECT 42")

    # The failure marks every connection returned before it as suspect, so the
    # next request pings the other dead one, drops it and gets a fresh one.
    with db.get_db_cursor() as cur:
        assert cur.conn not in (first, second)
    assert first.closed and second.closed
    assert len(fake_connect) == 3


@pytest.mark.parametrize(
    "kwargs",
    [
        {"minconn": 3, "maxconn": 2},
        {"minconn": 0, "maxconn": 0},
        {"minconn": -1, "maxconn": 2},
        {"timeout": -1},
    ],
)
def test_invalid_settings_fail_fast(fake_connect, kwargs):
    with pytest.raises(ValueError):
        db.init_pool(**kwargs)
    assert fake_connect == []


def test_changed_settings_on_existing_pool_warn(fake_connect, caplog):
    db.init_pool()
    pool = db._pool
    with caplog.at_level("WARNING", logger="indexer.db"):
        db.init_pool(options="-c statement_timeout=1")
    assert db._pool is pool
    assert "only apply after shutdown_pool" in caplog.text


def test_shutdown_while_checked_out_does_not_mask_result(fake_connect):
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    with db.get_db_cursor():
        db.shutdown_pool()  # e.g. lifespan shutdown with a request in flight
    with pytest.raises(ValueError, match="real error"):
        with db.get_db_cursor():
            db.shutdown_pool()
            raise ValueError("real error")


def test_commit_on_success_rollback_on_error(fake_connect):
    db.init_pool(minconn=1, maxconn=1, timeout=1)
    with db.get_db_cursor() as cur:
        conn = cur.conn
    assert (conn.commits, conn.rollbacks) == (1, 0)
    with pytest.raises(ValueError):
        with db.get_db_cursor() as cur:
            raise ValueError("boom")
    assert cur.conn is conn  # healthy connection is reused
    assert (conn.commits, conn.rollbacks) == (1, 1)


def test_semaphore_released_after_exceptions(fake_connect, monkeypatch):
    maxconn = 3
    db.init_pool(minconn=1, maxconn=maxconn, timeout=0.2)

    for exc in (ValueError, psycopg2.OperationalError, psycopg2.errors.QueryCanceled):
        with pytest.raises(exc):
            with db.get_db_cursor():
                raise exc("x")

    # A failed connect inside getconn() must not leak a slot either.
    def failing_connect(*a, **k):
        raise psycopg2.OperationalError("could not connect")

    with monkeypatch.context() as m:
        m.setattr(psycopg2, "connect", failing_connect)
        with ExitStack() as stack:
            stack.enter_context(db.get_db_cursor())  # uses the idle conn
            for _ in range(2):
                with pytest.raises(psycopg2.OperationalError):
                    stack.enter_context(db.get_db_cursor())

    # A PoolTimeout must not consume a slot.
    with ExitStack() as stack:
        for _ in range(maxconn):
            stack.enter_context(db.get_db_cursor())
        with pytest.raises(db.PoolTimeout):
            stack.enter_context(db.get_db_cursor())

    # Every slot can be acquired again at once.
    with ExitStack() as stack:
        for _ in range(maxconn):
            stack.enter_context(db.get_db_cursor())
    assert db._pool._sem._value == maxconn
    assert db._pool._sem._value == db._pool.maxconn


def test_indexer_defaults_unchanged(fake_connect):
    db.init_pool()
    pool = db._pool
    assert pool.maxconn == 20
    assert pool.minconn == 1
    kwargs = fake_connect[0].kwargs
    assert "options" not in kwargs  # no statement_timeout, not read-only
    assert kwargs["application_name"] == "btcq-indexer"
    assert kwargs["keepalives"] == 1
    assert kwargs["connect_timeout"] == db.config.DB_CONNECT_TIMEOUT


def test_lazy_init_and_second_init_is_noop(fake_connect):
    with db.get_db_cursor():
        pass
    pool = db._pool
    assert pool is not None and pool.maxconn == 20
    db.init_pool(maxconn=5)
    assert db._pool is pool


def test_settings_are_remembered_for_lazy_reinit(fake_connect):
    db.init_pool(maxconn=4, options="-c statement_timeout=1", application_name="x")
    db.shutdown_pool()
    with db.get_db_cursor():
        pass
    assert db._pool.maxconn == 4
    assert fake_connect[-1].kwargs["options"] == "-c statement_timeout=1"


def test_import_opens_no_connection():
    code = (
        "import psycopg2\n"
        "def boom(*a, **k):\n"
        "    raise AssertionError('psycopg2.connect called on import')\n"
        "psycopg2.connect = boom\n"
        "import indexer.db as db\n"
        "import indexer.api\n"
        "assert db._pool is None\n"
    )
    subprocess.run([sys.executable, "-c", code], cwd=REPO_ROOT, check=True)


def test_slow_connect_does_not_delay_other_callers(monkeypatch):
    # psycopg2's ThreadedConnectionPool connects while holding its lock, so
    # concurrent callers that each need a new connection queued behind each
    # other and could wait far past the pool timeout. Connects now run in
    # parallel, outside the pool lock.
    delay = 0.3

    def slow_connect(*a, **k):
        time.sleep(delay)
        return FakeConn(k)

    monkeypatch.setattr(psycopg2, "connect", slow_connect)
    db.init_pool(minconn=0, maxconn=4, timeout=0.05)
    start = threading.Barrier(4)
    elapsed, errors = [], []

    def checkout():
        start.wait()
        t0 = time.monotonic()
        try:
            with db.get_db_cursor():
                elapsed.append(time.monotonic() - t0)
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=checkout) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5)
    assert errors == []
    assert len(elapsed) == 4
    # Serialized connects would take up to 4 * delay for the last caller.
    assert max(elapsed) < 2 * delay


def test_minconn_zero_keeps_no_idle_connection(fake_connect):
    db.init_pool(minconn=0, maxconn=2, timeout=1)
    assert fake_connect == []
    with db.get_db_cursor() as cur:
        conn = cur.conn
    assert conn.closed  # not kept: at most minconn (0) idle connections
    assert db._pool._idle == []


def test_only_minconn_connections_stay_idle(fake_connect):
    db.init_pool(minconn=1, maxconn=3, timeout=1)
    conns = _use_and_return(3)
    assert sum(not c.closed for c in conns) == 1
    assert len(db._pool._idle) == 1


def test_shutdown_racing_with_return_does_not_mask_error(fake_connect, monkeypatch):
    # shutdown_pool() runs after the request decided to keep its connection but
    # before it is put back: the request must still see its own error.
    db.init_pool(minconn=1, maxconn=2, timeout=1)
    real = db._conn_is_broken

    def broken_check_then_shutdown(conn):
        result = real(conn)
        db.shutdown_pool()
        return result

    monkeypatch.setattr(db, "_conn_is_broken", broken_check_then_shutdown)
    with pytest.raises(ValueError, match="real error"):
        with db.get_db_cursor() as cur:
            conn = cur.conn
            raise ValueError("real error")
    assert conn.closed


def test_checkout_after_shutdown_of_captured_pool_fails_cleanly(fake_connect):
    db.init_pool(minconn=1, maxconn=1, timeout=1)
    pool = db._pool
    db.shutdown_pool()
    with pytest.raises(psycopg2.pool.PoolError):
        pool.getconn()
    assert pool._sem._value == 1  # slot not leaked


@pytest.fixture
def recorded_connect(monkeypatch):
    seen = []

    def connect(*a, **k):
        seen.append(k["connect_timeout"])
        return FakeConn(k)

    monkeypatch.setattr(psycopg2, "connect", connect)
    monkeypatch.setattr(db.config, "DB_CONNECT_TIMEOUT", 5)
    return seen


@pytest.mark.parametrize(
    "pool_timeout, expected",
    [
        (3, 3),  # capped at the time left
        (2.2, 3),  # whole seconds, rounded up
        (0.5, 2),  # libpq minimum
        (0, 2),
        (30, 5),  # never above DB_CONNECT_TIMEOUT (the indexer's case)
    ],
)
def test_checkout_connect_limited_to_time_left(
    recorded_connect, pool_timeout, expected
):
    db.init_pool(minconn=0, maxconn=1, timeout=pool_timeout)
    with db.get_db_cursor():
        pass
    assert recorded_connect == [expected]


def test_startup_connections_use_full_connect_timeout(recorded_connect):
    db.init_pool(minconn=2, maxconn=2, timeout=0.5)
    assert recorded_connect == [5, 5]


def test_time_spent_waiting_for_a_slot_counts(recorded_connect):
    db.init_pool(minconn=0, maxconn=1, timeout=4)
    acquired = threading.Semaphore(0)
    release = threading.Event()
    errors = []
    holder = threading.Thread(target=_hold_cursor, args=(acquired, release, errors))
    holder.start()
    assert acquired.acquire(timeout=2)
    timer = threading.Timer(1.6, release.set)
    timer.start()
    try:
        # Waits ~1.6 s for the slot, so ~2.4 s are left: connect_timeout 3.
        with db.get_db_cursor():
            pass
    finally:
        release.set()
        timer.cancel()
        holder.join(5)
    assert errors == []
    assert recorded_connect == [4, 3]


@pytest.fixture
def restore_credentials(monkeypatch):
    for name in ("_user", "_password", "_password_env"):
        monkeypatch.setattr(db, name, getattr(db, name))


def test_api_pool_uses_read_only_role_and_session_limits(
    fake_connect, restore_credentials
):
    db.use_credentials("api_ro", "secret", password_env="API_DB_PASS")
    db.configure(options="-c statement_timeout=1")
    with db.get_db_cursor():
        pass
    kwargs = fake_connect[0].kwargs
    assert (kwargs["user"], kwargs["password"]) == ("api_ro", "secret")
    assert kwargs["options"] == "-c statement_timeout=1"


def test_missing_password_refuses_to_connect(
    fake_connect, restore_credentials, monkeypatch
):
    with pytest.raises(RuntimeError, match="API_DB_PASS is not set"):
        db.use_credentials("api_ro", None, password_env="API_DB_PASS")
    monkeypatch.setattr(db, "_password", None)
    with pytest.raises(RuntimeError, match="DB_PASS is not set"):
        db.init_pool()
    assert fake_connect == []


def test_use_credentials_after_pool_creation_is_rejected(
    fake_connect, restore_credentials
):
    db.init_pool()
    with pytest.raises(RuntimeError, match="before the connection pool"):
        db.use_credentials("api_ro", "secret")
