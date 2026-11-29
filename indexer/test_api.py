"""API error-mapping tests. No Postgres: db.get_db_cursor is monkeypatched."""

from contextlib import contextmanager

import psycopg2
import psycopg2.errors
import pytest
from fastapi.testclient import TestClient

from indexer import api, db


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


def test_unexpected_error_returns_generic_500(monkeypatch, client):
    _patch_cursor(monkeypatch, exc=RuntimeError("secret internals"))
    r = client.get("/stats/overview")
    assert r.status_code == 500
    assert "secret" not in r.text


class _EmptyCursor:
    def execute(self, *a, **k):
        pass

    def fetchone(self):
        return None


def test_missing_address_returns_404(monkeypatch, client):
    _patch_cursor(monkeypatch, cursor=_EmptyCursor())
    r = client.get("/address", params={"q": "1NoSuchAddress"})
    assert r.status_code == 404
    assert "1NoSuchAddress" in r.json()["detail"]


def test_lifespan_creates_api_pool_with_session_limits(monkeypatch):
    created = []

    class Conn:
        closed = 0

        def close(self):
            self.closed = 1

    def connect(*a, **kwargs):
        created.append(kwargs)
        return Conn()

    monkeypatch.setattr(psycopg2, "connect", connect)
    db.shutdown_pool()
    try:
        with TestClient(api.app):
            assert db._pool is not None
            assert db._pool.maxconn == api.config.API_DB_POOL_MAX
            assert db._pool.timeout == api.config.API_DB_POOL_TIMEOUT
        assert db._pool is None  # closed on shutdown
    finally:
        db.shutdown_pool()
        db._settings.clear()
        db._settings.update(db._DEFAULT_SETTINGS)
    kwargs = created[0]
    assert kwargs["application_name"] == "btcq-api"
    opts = kwargs["options"]
    assert f"statement_timeout={api.config.API_STATEMENT_TIMEOUT_MS}" in opts
    assert "idle_in_transaction_session_timeout=" in opts
    assert "default_transaction_read_only=on" in opts
    assert len(created) == api.config.API_DB_POOL_MIN
