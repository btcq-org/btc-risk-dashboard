"""Query-shape tests for the API. No Postgres: db.get_db_cursor is replaced by
a fake cursor that records every statement and answers from canned results."""

import re
from contextlib import contextmanager

import pytest
from fastapi.testclient import TestClient

from indexer import api, db


class FakeCursor:
    """Records (sql, params). ``answers`` maps a regex (searched in the
    whitespace-normalised SQL) to the rows that statement returns; the first
    matching pattern wins, unmatched statements return no rows."""

    def __init__(self, answers=None):
        self.answers = list((answers or {}).items())
        self.executed = []
        self._rows = []

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        self.executed.append((sql, params))
        self._rows = []
        for pattern, rows in self.answers:
            if re.search(pattern, sql):
                self._rows = [dict(r) for r in rows]
                break

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def sql(self):
        return [s for s, _ in self.executed]


@pytest.fixture
def client():
    # No `with`: the lifespan (which would open a real pool) does not run.
    return TestClient(api.app)


@pytest.fixture
def fake(monkeypatch):
    """Install a FakeCursor; call it with answers to configure it."""
    holder = {"cursor": FakeCursor(), "opened": 0}

    @contextmanager
    def fake_get_db_cursor(cursor_factory=None):
        holder["opened"] += 1
        yield holder["cursor"]

    monkeypatch.setattr(db, "get_db_cursor", fake_get_db_cursor)

    def configure(answers=None):
        holder["cursor"] = FakeCursor(answers)
        return holder["cursor"]

    configure.holder = holder
    return configure


# --------------------------------------------------------------------------
# /latest/utxos
# --------------------------------------------------------------------------


def test_utxo_mode_spent_true_returns_empty_without_sql(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "IS_UTXO", True)
    cur = fake()
    r = client.get("/latest/utxos", params={"spent": "true"})
    assert r.status_code == 200
    assert r.json() == {"results": []}
    assert cur.executed == []
    assert fake.holder["opened"] == 0  # no connection taken from the pool


def test_utxo_mode_spent_false_drops_the_filter(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "IS_UTXO", True)
    cur = fake({r"FROM utxos": [{"txid": "a", "vout": 0}]})
    r = client.get("/latest/utxos", params={"spent": "false", "limit": 5})
    assert r.json() == {"results": [{"txid": "a", "vout": 0}]}
    ((sql, params),) = cur.executed
    assert "spent" not in sql
    assert "ORDER BY created_block DESC, vout" in sql
    assert params == [5]


def test_txo_mode_keeps_the_spent_filter(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "IS_UTXO", False)
    cur = fake()
    client.get("/latest/utxos", params={"spent": "true", "limit": 7})
    ((sql, params),) = cur.executed
    assert "WHERE spent = %s" in sql
    assert params == [True, 7]


def test_latest_addresses_orders_by_created_block(fake, client):
    cur = fake()
    client.get("/latest/addresses", params={"limit": 3})
    ((sql, params),) = cur.executed
    assert "ORDER BY created_block DESC, address" in sql
    assert params == (3,)


# --------------------------------------------------------------------------
# /address/status
# --------------------------------------------------------------------------


def test_offset_over_cap_is_400_without_sql(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "API_MAX_OFFSET", 100)
    cur = fake({r"FROM pg_class": [{"estimate": 10}]})
    r = client.get("/address/status", params={"offset": 101})
    assert r.status_code == 400
    assert "offset must be at most 100" in r.json()["detail"]
    assert cur.executed == []
    assert client.get("/address/status", params={"offset": 100}).status_code == 200


def test_address_status_unfiltered_uses_planner_estimate(fake, client):
    rows = [{"address": "a", "balance_sat": 5}]
    cur = fake(
        {
            r"FROM pg_class": [{"estimate": 123456}],
            r"FROM address_status": rows,
        }
    )
    r = client.get("/address/status")
    body = r.json()
    assert body["total"] == 123456
    assert body["total_is_estimate"] is True
    assert body["results"] == rows
    assert not any("COUNT(" in s for s in cur.sql())
    assert any("reltuples" in s for s in cur.sql())


def test_address_status_never_analyzed_falls_back_to_capped_count(
    monkeypatch, fake, client
):
    monkeypatch.setattr(api.config, "API_COUNT_CAP", 50)
    cur = fake({r"FROM pg_class": [{"estimate": -1}], r"COUNT\(\*\)": [{"total": 7}]})
    body = client.get("/address/status").json()
    assert body["total"] == 7
    assert body["total_is_estimate"] is False
    count_sql, count_params = cur.executed[-1]
    assert "LIMIT %s) t" in count_sql
    assert count_params == [50]


@pytest.mark.parametrize("found, is_estimate", [(42, False), (50, True)])
def test_address_status_filtered_uses_capped_count(
    monkeypatch, fake, client, found, is_estimate
):
    monkeypatch.setattr(api.config, "API_COUNT_CAP", 50)
    cur = fake({r"COUNT\(\*\)": [{"total": found}]})
    r = client.get(
        "/address/status",
        params={"script_type": "P2WPKH", "reused": "true", "limit": 10, "offset": 20},
    )
    body = r.json()
    assert body["total"] == found
    assert body["total_is_estimate"] is is_estimate
    assert not any("pg_class" in s for s in cur.sql())

    page_sql, page_params = cur.executed[0]
    assert "WHERE script_pub_type = %s AND reused = %s" in page_sql
    assert "ORDER BY balance_sat DESC LIMIT %s OFFSET %s" in page_sql
    assert page_params == ["P2WPKH", True, 10, 20]

    count_sql, count_params = cur.executed[1]
    assert count_sql == (
        "SELECT COUNT(*)::bigint AS total FROM (SELECT 1 FROM address_status"
        " WHERE script_pub_type = %s AND reused = %s LIMIT %s) t"
    )
    assert count_params == ["P2WPKH", True, 50]


def test_address_status_exact_address_counts_from_result(fake, client):
    row = {"address": "bc1qx", "balance_sat": 1}
    cur = fake({r"FROM address_status": [row]})
    body = client.get("/address/status", params={"address": "bc1qx"}).json()
    assert body["total"] == 1
    assert body["total_is_estimate"] is False
    assert body["results"] == [row]
    ((sql, params),) = cur.executed  # one primary-key lookup, no count query
    assert params == ["bc1qx"]

    # Past the only row: no results, but the total is still exact.
    body = client.get(
        "/address/status", params={"address": "bc1qx", "offset": 1}
    ).json()
    assert body["total"] == 1
    assert body["results"] == []


# --------------------------------------------------------------------------
# /search
# --------------------------------------------------------------------------

ADDRESS_ROW = {
    "address": "1Big",
    "script_pub_type": "P2PKH",
    "reused": True,
    "created_block": 1000,
    "created_block_timestamp": 0,
    "balance_sat": 10,
}


def _search(fake, client, utxo_count):
    cur = fake(
        {
            r"FROM address_global_stats": [{"biggest_balance": 100}],
            r"FROM \(SELECT 1 FROM utxos": [{"utxo_count": utxo_count}],
            r"FROM address_status": [ADDRESS_ROW],
        }
    )
    r = client.get("/search", params={"q": "1Big"})
    assert r.status_code == 200
    return cur, r.json()["results"]


def test_search_utxo_count_capped(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "API_UTXO_COUNT_CAP", 1000)
    cur, results = _search(fake, client, utxo_count=1000)
    (row,) = results
    assert row["utxo_count"] == 1000
    assert row["utxo_count_capped"] is True
    assert row["source"] == "address_status"
    assert row["risk_score"] >= 0
    count = [(s, p) for s, p in cur.executed if "SELECT 1 FROM utxos" in s]
    assert count == [
        (
            "SELECT COUNT(*)::bigint AS utxo_count FROM (SELECT 1 FROM utxos"
            " WHERE address = %s LIMIT %s) t",
            ("1Big", 1000),
        )
    ]
    # The address lookup no longer joins utxos.
    lookup = next(s for s in cur.sql() if "FROM address_status" in s)
    assert "JOIN" not in lookup and "GROUP BY" not in lookup


def test_search_utxo_count_below_cap(monkeypatch, fake, client):
    monkeypatch.setattr(api.config, "API_UTXO_COUNT_CAP", 1000)
    _, (row,) = _search(fake, client, utxo_count=3)
    assert row["utxo_count"] == 3
    assert row["utxo_count_capped"] is False


def test_search_unknown_address_skips_utxo_count(fake, client):
    cur = fake({r"FROM address_global_stats": [{"biggest_balance": 100}]})
    r = client.get("/search", params={"q": "deadbeef"})
    assert r.json() == {"results": []}
    assert not any("SELECT 1 FROM utxos" in s for s in cur.sql())


# --------------------------------------------------------------------------
# /stats/overview
# --------------------------------------------------------------------------

LATEST_BLOCK = {"block_height": 900, "block_hash": "00ab", "scanned_at": "t"}


def test_overview_uses_scanned_blocks_counter(fake, client):
    cur = fake(
        {
            r"FROM stats": [
                {"key": "scanned_blocks", "value": 901},
                {"key": "total_utxo", "value": 5},
            ],
            r"FROM block_log": [LATEST_BLOCK],
            r"FROM utxos": [{"address_count": 12}],
        }
    )
    body = client.get("/stats/overview").json()
    assert body["scanned_blocks"] == 901
    assert body["utxo_count"] == 5
    assert body["address_count"] == 12
    assert body["latest_block"] == {"height": 900, "hash": "00ab", "scanned_at": "t"}
    assert not any("COUNT(*)" in s and "block_log" in s for s in cur.sql())
    per_block = [p for s, p in cur.executed if "COUNT(DISTINCT address)" in s]
    assert per_block == [(900,)]


def test_overview_falls_back_to_count_without_counter(fake, client):
    cur = fake(
        {
            r"FROM stats": [{"key": "total_utxo", "value": 5}],
            r"COUNT\(\*\)::bigint AS scanned_blocks FROM block_log": [
                {"scanned_blocks": 777}
            ],
            r"FROM block_log": [LATEST_BLOCK],
            r"FROM utxos": [{"address_count": 0}],
        }
    )
    body = client.get("/stats/overview").json()
    assert body["scanned_blocks"] == 777
    assert any("COUNT(*)" in s and "block_log" in s for s in cur.sql())


def test_overview_empty_database(fake, client):
    fake()
    body = client.get("/stats/overview").json()
    assert body["scanned_blocks"] == 0
    assert body["latest_block"] is None
    assert body["address_count"] == 0


# --------------------------------------------------------------------------
# Indexer side of stats.scanned_blocks
# --------------------------------------------------------------------------


def test_insert_block_log_counts_rows_in_the_same_cursor(monkeypatch):
    from indexer import main

    calls = []
    monkeypatch.setattr(
        main, "bulk_insert_block_log_copy", lambda cur, rows: calls.append(("ins", cur))
    )
    monkeypatch.setattr(
        main, "upsert_stats", lambda cur, batch: calls.append(("stats", cur, batch))
    )
    cur = object()
    main.insert_block_log(cur, [(1, "a", 0), (2, "b", 0), (3, "c", 0)])
    assert calls == [("ins", cur), ("stats", cur, [("scanned_blocks", 3)])]

    calls.clear()
    main.insert_block_log(cur, [])
    assert calls == []
