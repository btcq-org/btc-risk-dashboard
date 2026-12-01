"""API error-mapping tests. No Postgres: db.get_db_cursor is monkeypatched."""

import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import psycopg2.errors
import pytest
from fastapi.testclient import TestClient

from indexer import api, db
from indexer.test_db_pool import FakeConn


def _patch_cursor(monkeypatch, exc=None, cursor=None):
    @contextmanager
    def fake_get_db_cursor(cursor_factory=None):
        if exc is not None:
            raise exc
        yield cursor

    monkeypatch.setattr(db, "get_db_cursor", fake_get_db_cursor)


@pytest.fixture
def client():
    # No `with`: the lifespan (which would open a real pool) does not run.
    return TestClient(api.app, raise_server_exceptions=False)


def test_pool_timeout_returns_503_with_retry_after(monkeypatch, client):
    _patch_cursor(monkeypatch, exc=db.PoolTimeout("busy"))
    r = client.get("/stats/supply")
    assert r.status_code == 503
    assert r.headers["Retry-After"] == "1"
    assert r.json() == {"detail": "server busy"}


def test_statement_timeout_returns_504(monkeypatch, client):
    _patch_cursor(
        monkeypatch,
        exc=psycopg2.errors.QueryCanceled("canceling statement due to timeout"),
    )
    r = client.get("/latest/blocks")
    assert r.status_code == 504
    assert r.json() == {"detail": "query timed out"}


def test_operational_error_returns_503(monkeypatch, client):
    _patch_cursor(monkeypatch, exc=psycopg2.OperationalError("connection refused"))
    r = client.get("/address/stats")
    assert r.status_code == 503


ORIGIN = {"Origin": "https://dashboard.example"}


def test_unexpected_error_returns_generic_500_with_cors(monkeypatch, caplog):
    _patch_cursor(monkeypatch, exc=RuntimeError("secret internals"))
    # Default client: would raise if the error escaped to the server.
    client = TestClient(api.app)
    with caplog.at_level("ERROR"):
        r = client.get("/stats/overview", headers=ORIGIN)
    assert r.status_code == 500
    assert r.json() == {"detail": "internal server error"}
    assert "secret" not in r.text
    assert "access-control-allow-origin" in r.headers
    logged = [rec for rec in caplog.records if rec.exc_info]
    assert len(logged) == 1


def test_db_error_responses_have_cors_headers(monkeypatch, client):
    _patch_cursor(monkeypatch, exc=db.PoolTimeout("busy"))
    r = client.get("/stats/supply", headers=ORIGIN)
    assert r.status_code == 503
    assert "access-control-allow-origin" in r.headers


class _EmptyCursor:
    def execute(self, *a, **k):
        pass

    def fetchone(self):
        return None

    def fetchall(self):
        return []


def test_missing_address_returns_404(monkeypatch, client):
    _patch_cursor(monkeypatch, cursor=_EmptyCursor())
    r = client.get("/address", params={"q": "1NoSuchAddress"})
    assert r.status_code == 404
    assert "1NoSuchAddress" in r.json()["detail"]


def _assert_api_session(kwargs):
    assert kwargs["application_name"] == "btcq-api"
    opts = kwargs["options"]
    assert f"statement_timeout={api.config.API_STATEMENT_TIMEOUT_MS}" in opts
    assert "idle_in_transaction_session_timeout=" in opts
    assert "default_transaction_read_only=on" in opts


def test_lifespan_creates_api_pool_with_session_limits(monkeypatch):
    created = []

    def connect(*a, **kwargs):
        conn = FakeConn(kwargs)
        created.append(conn)
        return conn

    monkeypatch.setattr(psycopg2, "connect", connect)
    db.shutdown_pool()
    try:
        with TestClient(api.app):
            assert db._pool is not None
            assert db._pool.maxconn == api.config.API_DB_POOL_MAX
            assert db._pool.timeout == api.config.API_DB_POOL_TIMEOUT
            # Startup opens exactly API_DB_POOL_MIN connections (may be 0).
            assert len(created) == api.config.API_DB_POOL_MIN
            # Check out a connection so there is always one to inspect.
            with db.get_db_cursor() as cur:
                _assert_api_session(cur.conn.kwargs)
        assert db._pool is None  # closed on shutdown
    finally:
        db.shutdown_pool()
        db._settings.clear()
        db._settings.update(db._DEFAULT_SETTINGS)
    assert all(c.closed for c in created)


def test_lazy_pool_in_api_process_uses_api_settings():
    """Without the lifespan (e.g. `--lifespan off`), the first request's lazy
    pool must still get the API settings, not the indexer's defaults."""
    code = (
        "import psycopg2\n"
        "from indexer.test_db_pool import FakeConn\n"
        "psycopg2.connect = lambda *a, **k: FakeConn(k)\n"
        "from indexer import api, db\n"
        "from indexer.test_api import _assert_api_session\n"
        "with db.get_db_cursor() as cur:\n"
        "    _assert_api_session(cur.conn.kwargs)\n"
        "assert db._pool.maxconn == api.config.API_DB_POOL_MAX, db._pool.maxconn\n"
    )
    root = Path(__file__).resolve().parent.parent
    subprocess.run([sys.executable, "-c", code], cwd=root, check=True)
