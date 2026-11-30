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
                self._rows = [dict(r) if isinstance(r, dict) else r for r in rows]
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
    assert "ORDER BY created_block DESC, txid, vout" in sql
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

BLOCK_STATS = {
    "scanned_blocks": 901,
    "latest_block_height": 900,
    "latest_block_hash": "00ab",
    "latest_block_scanned_at": "t",
}


def _overview(fake, client, block_stats):
    cur = fake(
        {
            r"AS latest_block_height": [block_stats] if block_stats else [],
            r"FROM stats": [{"key": "total_utxo", "value": 5}],
            r"FROM utxos": [{"address_count": 12}],
        }
    )
    return cur, client.get("/stats/overview").json()


def test_overview_reads_counter_and_latest_block_in_one_statement(fake, client):
    cur, body = _overview(fake, client, BLOCK_STATS)
    assert body["scanned_blocks"] == 901
    assert body["utxo_count"] == 5
    assert body["address_count"] == 12
    assert body["latest_block"] == {"height": 900, "hash": "00ab", "scanned_at": "t"}

    # One snapshot for both values: the counter (with its COUNT fallback) and
    # the latest block are in the same statement.
    (block_sql,) = [s for s in cur.sql() if "latest_block_height" in s]
    assert (
        "COALESCE( (SELECT value FROM stats WHERE key = 'scanned_blocks'),"
        " (SELECT COUNT(*)::bigint FROM block_log) ) AS scanned_blocks" in block_sql
    )
    assert "ORDER BY block_height DESC, scanned_at DESC LIMIT 1" in block_sql
    # No other statement counts block_log.
    others = [s for s in cur.sql() if s != block_sql]
    assert not any("block_log" in s for s in others)
    per_block = [p for s, p in cur.executed if "COUNT(DISTINCT address)" in s]
    assert per_block == [(900,)]


def test_overview_empty_database(fake, client):
    empty = dict.fromkeys(BLOCK_STATS)
    empty["scanned_blocks"] = 0
    for block_stats in (empty, None):
        cur, body = _overview(fake, client, block_stats)
        assert body["scanned_blocks"] == 0
        assert body["latest_block"] is None
        assert body["address_count"] == 0
        assert not any("COUNT(DISTINCT" in s for s in cur.sql())


# --------------------------------------------------------------------------
# Indexer side of stats.scanned_blocks
# --------------------------------------------------------------------------


def test_insert_block_log_increments_only_an_existing_counter(monkeypatch):
    from indexer import main

    inserted = []
    monkeypatch.setattr(
        main, "bulk_insert_block_log_copy", lambda cur, rows: inserted.append(rows)
    )
    cur = FakeCursor()
    rows = [(1, "a", 0), (2, "b", 0), (3, "c", 0)]
    main.insert_block_log(cur, rows)
    assert inserted == [rows]
    # An UPDATE, not an upsert: a missing counter stays missing (the API then
    # counts block_log) instead of starting at 3 next to older rows.
    assert cur.executed == [
        ("UPDATE stats SET value = value + %s WHERE key = 'scanned_blocks'", (3,))
    ]

    inserted.clear()
    cur = FakeCursor()
    main.insert_block_log(cur, [])
    assert inserted == [] and cur.executed == []


def test_schema_sql_initialises_counter_after_creating_stats():
    from pathlib import Path

    sql = (Path(__file__).parent / "db" / "schema.sql").read_text()
    seed = sql.index("SELECT 'scanned_blocks', COUNT(*) FROM block_log")
    assert sql.index("CREATE TABLE IF NOT EXISTS stats") < seed
    assert "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value" in sql[seed:]


# --------------------------------------------------------------------------
# migrate_indexes: an index is only accepted with the expected definition
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "indexdef, ok",
    [
        (
            "CREATE INDEX address_status_type_balance_idx ON public.address_status"
            " USING btree (script_pub_type, balance_sat DESC)",
            True,
        ),
        (  # right name, wrong columns
            "CREATE INDEX address_status_type_balance_idx ON public.address_status"
            " USING btree (created_block)",
            False,
        ),
        (  # right columns, wrong order
            "CREATE INDEX address_status_type_balance_idx ON public.address_status"
            " USING btree (script_pub_type, balance_sat)",
            False,
        ),
        (  # wrong table
            "CREATE INDEX address_status_type_balance_idx ON public.p2pk_status"
            " USING btree (script_pub_type, balance_sat DESC)",
            False,
        ),
        (  # unique
            "CREATE UNIQUE INDEX address_status_type_balance_idx ON"
            " public.address_status USING btree (script_pub_type, balance_sat DESC)",
            False,
        ),
        (  # unexpected predicate
            "CREATE INDEX address_status_type_balance_idx ON public.address_status"
            " USING btree (script_pub_type, balance_sat DESC) WHERE reused",
            False,
        ),
    ],
)
def test_migration_definition_check(indexdef, ok):
    from indexer.cmd import migrate_indexes as m

    assert (
        m.definition_matches(
            indexdef, "address_status", "(script_pub_type, balance_sat DESC)"
        )
        is ok
    )


def test_migration_partial_index_definition():
    from indexer.cmd import migrate_indexes as m

    d = (
        "CREATE INDEX utxos_spent_created_block_idx ON public.utxos USING btree"
        " (created_block DESC) WHERE spent"
    )
    assert m.definition_matches(d, "utxos", "(created_block DESC) WHERE spent")
    assert not m.definition_matches(d, "utxos", "(created_block DESC)")


def test_migration_keeps_old_index_when_replacement_has_wrong_definition(caplog):
    """A valid index with the replacement's name but another definition must
    not lead to dropping address_status_script_pub_type_idx."""
    from indexer.cmd import migrate_indexes as m

    wrong = (
        "CREATE INDEX address_status_type_balance_idx ON public.address_status"
        " USING btree (created_block)"
    )

    class Cur(FakeCursor):
        def execute(self, sql, params=None):
            super().execute(sql, params)
            if "to_regclass" in sql and "pg_index" in sql:
                # Every index exists and is valid; only the replacement has
                # the wrong definition.
                self._rows = [(True, True, wrong, "1 MB", None)]

        def fetchone(self):
            return self._rows[0] if self._rows else None

    cur = Cur()
    assert (
        m.ensure_index(
            cur,
            "address_status_type_balance_idx",
            "address_status",
            "(script_pub_type, balance_sat DESC)",
            rebuild_invalid=False,
            dry_run=False,
        )
        is False
    )
    valid = {"address_status_type_balance_idx": False}
    m.drop_redundant_index(
        cur,
        "address_status_script_pub_type_idx",
        "address_status",
        "address_status_type_balance_idx",
        valid,
        dry_run=False,
    )
    assert not any("DROP INDEX" in s for s in cur.sql())


# --------------------------------------------------------------------------
# Review follow-ups
# --------------------------------------------------------------------------


def test_deferred_utxo_indexes_build_concurrently_outside_a_transaction(
    monkeypatch,
):
    """On restart the indexer must not lock utxos with a plain CREATE INDEX:
    missing indexes are built CONCURRENTLY on an autocommit connection,
    existing ones are skipped, INVALID ones are reported, not retried."""
    from indexer import main
    from indexer.cmd import migrate_indexes as m

    cur = FakeCursor()

    class Conn:
        closed = False

        def cursor(self):
            @contextmanager
            def cm():
                yield cur

            return cm()

        def close(self):
            self.closed = True

    conn = Conn()
    monkeypatch.setattr(m, "connect", lambda application_name: conn)
    status = {
        "utxos_address_idx": {"valid": True, "building_pid": None},
        "utxos_created_block_idx": None,
        "utxos_spent_created_block_idx": {"valid": False, "building_pid": None},
    }
    monkeypatch.setattr(m, "index_info", lambda c, name: status[name])
    pk = FakeCursor()

    @contextmanager
    def fake_get_db_cursor(cursor_factory=None):
        yield pk

    monkeypatch.setattr(db, "get_db_cursor", fake_get_db_cursor)

    main.create_deferred_utxo_indexes()

    assert cur.sql() == [
        "SET statement_timeout = 0",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS utxos_created_block_idx"
        " ON utxos (created_block DESC)",
    ]
    assert conn.closed
    assert len(pk.sql()) == 1 and "utxos_pkey" in pk.sql()[0]


def test_recalc_recomputes_scanned_blocks():
    from indexer import main

    cur = FakeCursor()
    main.recalculate_stats_from_db(cur)
    assert any(
        "SELECT 'scanned_blocks', COUNT(*)::bigint FROM block_log" in s
        for s in cur.sql()
    )


def test_migration_dry_run_takes_no_lock():
    from indexer.cmd import migrate_indexes as m

    class Conn:
        autocommit = True

        def __init__(self):
            self.cur = FakeCursor({r"COUNT\(\*\)": [(5,)]})

        def cursor(self):
            @contextmanager
            def cm():
                yield self.cur

            return cm()

        def commit(self):
            pass

        def rollback(self):
            pass

    conn = Conn()
    m.seed_scanned_blocks(conn, dry_run=True)
    assert not any("LOCK" in s or "lock_timeout" in s for s in conn.cur.sql())
    assert not any("INSERT" in s for s in conn.cur.sql())
    assert conn.autocommit is True

    conn = Conn()
    m.seed_scanned_blocks(conn, dry_run=False)
    assert "LOCK TABLE block_log IN SHARE MODE" in conn.cur.sql()


@pytest.mark.parametrize(
    "env",
    [
        {"API_COUNT_CAP": "0"},
        {"API_UTXO_COUNT_CAP": "-1"},
        {"API_MAX_OFFSET": "-5"},
    ],
)
def test_api_rejects_invalid_limits_at_startup(env):
    import os
    import subprocess
    import sys
    from pathlib import Path

    r = subprocess.run(
        [sys.executable, "-c", "import indexer.api"],
        cwd=Path(__file__).resolve().parent.parent,
        env={**os.environ, **env},
        capture_output=True,
        text=True,
    )
    assert r.returncode != 0
    assert next(iter(env)) in r.stderr


def test_migration_skips_an_index_another_session_is_building(caplog):
    """A concurrent build in progress looks INVALID; it must not be dropped
    (even with --rebuild-invalid) or rebuilt."""
    from indexer.cmd import migrate_indexes as m

    class Cur(FakeCursor):
        def execute(self, sql, params=None):
            super().execute(sql, params)
            if "to_regclass" in sql and "pg_index" in sql:
                self._rows = [
                    (False, True, "CREATE INDEX x ON utxos ...", "1 MB", 4242)
                ]

    cur = Cur()
    with caplog.at_level("WARNING"):
        ok = m.ensure_index(
            cur,
            "utxos_created_block_idx",
            "utxos",
            "(created_block DESC)",
            rebuild_invalid=True,
            dry_run=False,
        )
    assert ok is False
    assert len(cur.executed) == 1  # only the status lookup
    assert "pid 4242" in caplog.text
