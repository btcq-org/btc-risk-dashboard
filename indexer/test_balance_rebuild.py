"""Rebuilding address_status balances from utxos (issue #25).

Two entry points must behave the same: calculate_addresses_from_utxos() and
scripts/repair_balances.sql. The integration tests run both against a real
Postgres, in a schema of their own that is dropped afterwards:

  TEST_PG_DSN="host=127.0.0.1 user=postgres password=..." \\
      pytest -m integration indexer/test_balance_rebuild.py
"""

import os
import re
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import psycopg2.errors
import pytest

from indexer import address, db

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "repair_balances.sql"


# ---------------------------------------------------------------------------
# Unit tests: no Postgres
# ---------------------------------------------------------------------------
class FakeCursor:
    rowcount = 0

    def __init__(self, indexers=0, lock_error=None):
        self.indexers = indexers
        self.lock_error = lock_error
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append(" ".join(sql.split()))
        if self.lock_error and sql.startswith("LOCK TABLE"):
            raise self.lock_error

    def fetchone(self):
        return (self.indexers,)


def _use_cursor(monkeypatch, cur):
    @contextmanager
    def get_db_cursor(cursor_factory=None):
        yield cur

    monkeypatch.setattr(db, "get_db_cursor", get_db_cursor)
    return cur


@pytest.mark.parametrize(
    "cur",
    [
        FakeCursor(indexers=1),
        FakeCursor(lock_error=psycopg2.errors.LockNotAvailable()),
    ],
    ids=["indexer connected", "tables locked by a writer"],
)
def test_refuses_while_the_indexer_may_be_writing(monkeypatch, cur):
    _use_cursor(monkeypatch, cur)
    with pytest.raises(address.IndexerRunningError):
        address.calculate_addresses_from_utxos()
    assert not any(s.startswith(("INSERT", "UPDATE")) for s in cur.sql)


def test_locks_before_writing(monkeypatch):
    cur = _use_cursor(monkeypatch, FakeCursor())
    address.calculate_addresses_from_utxos()
    verbs = [s.split()[0] for s in cur.sql]
    assert verbs == ["SELECT", "SET", "LOCK", "SET", "INSERT", "UPDATE"]


def test_address_job_exits_when_the_indexer_is_running(monkeypatch):
    names = []
    monkeypatch.setattr(db, "init_pool", lambda **kw: names.append(kw))
    monkeypatch.setattr(db, "shutdown_pool", lambda: None)
    monkeypatch.setattr(address, "schema_init", lambda: None)
    _use_cursor(monkeypatch, FakeCursor(indexers=1))
    with pytest.raises(SystemExit) as exc:
        address.main()
    assert exc.value.code == 1
    # Under the indexer's name, the job would find itself.
    assert names == [{"application_name": "btcq-address"}]


def test_script_runs_the_same_statements(monkeypatch):
    cur = _use_cursor(monkeypatch, FakeCursor())
    address.calculate_addresses_from_utxos()
    script = " ".join(re.sub(r"--.*", "", SCRIPT.read_text()).split())
    lock = next(s for s in cur.sql if s.startswith("LOCK"))
    upsert = next(s for s in cur.sql if s.startswith("INSERT"))
    zero = next(s for s in cur.sql if s.startswith("UPDATE"))
    assert lock in script
    assert upsert[upsert.index("ON CONFLICT") :] in script
    assert "SUM(CASE WHEN NOT spent THEN value_sat ELSE 0 END)" in upsert
    assert "SUM(CASE WHEN NOT spent THEN value_sat ELSE 0 END)" in script
    assert zero in script


# ---------------------------------------------------------------------------
# Integration tests: real Postgres
# ---------------------------------------------------------------------------
SCHEMA = "balance_rebuild_test"
TABLES = """
    CREATE TABLE utxos (
        txid TEXT, vout INTEGER, address TEXT, value_sat BIGINT NOT NULL,
        script_pub_type TEXT, created_block BIGINT NOT NULL,
        created_block_timestamp BIGINT, spent BOOLEAN NOT NULL DEFAULT FALSE,
        PRIMARY KEY (txid, vout)
    );
    CREATE TABLE address_status (
        address TEXT PRIMARY KEY, script_pub_type TEXT NOT NULL,
        reused BOOLEAN NOT NULL, created_block BIGINT NOT NULL,
        created_block_timestamp BIGINT NOT NULL, balance_sat BIGINT NOT NULL
    );
    CREATE TABLE address_stats (
        script_pub_type TEXT PRIMARY KEY, reused_sat BIGINT, total_sat BIGINT,
        reused_count BIGINT, count BIGINT
    );
    CREATE TABLE address_global_stats (
        id INTEGER PRIMARY KEY, biggest_balance BIGINT, oldest_address TEXT
    );

    INSERT INTO utxos VALUES
        ('a', 0, 'snapshot', 70, 'P2WPKH', 100, 0, FALSE),
        ('b', 0, 'marked',   70, 'P2WPKH', 200, 2000, FALSE),
        ('b', 1, 'marked',   30, 'P2WPKH', 200, 2000, TRUE),
        ('c', 0, 'right',    5,  'P2PK',   300, 3000, FALSE),
        ('d', 0, 'missing',  9,  'P2PK',   400, 4000, FALSE),
        ('e', 0, 'late',     8,  'P2PK',   450, 4500, FALSE),
        ('f', 0, NULL,       1,  'OP_RETURN', 500, 5000, FALSE);
    INSERT INTO address_status VALUES
        ('snapshot', 'P2WPKH', TRUE,  900, 9000, -20),  -- created by its first spend
        ('marked',   'P2WPKH', FALSE, 200, 0,    100),  -- counted the spent output
        ('emptied',  'P2WPKH', TRUE,  900, 9000, -21),  -- nothing left in utxos
        ('right',    'P2PK',   FALSE, 300, 3000, 5),
        ('late',     'P2PK',   TRUE,  10,  100,  7);    -- first output since spent
    INSERT INTO address_stats VALUES ('P2WPKH', -41, 59, 2, 3), ('P2PK', 7, 12, 1, 2);
    INSERT INTO address_global_stats VALUES (1, 100, '10');
"""
EXPECTED = {
    # address: (balance, reused, created_block, created_block_timestamp)
    "snapshot": (70, True, 100, 0),
    "marked": (70, False, 200, 2000),
    "emptied": (0, True, 900, 9000),
    "right": (5, False, 300, 3000),
    "missing": (9, False, 400, 4000),
    "late": (8, True, 10, 100),
}


@pytest.fixture
def pg(monkeypatch):
    """connect(application_name) to a throwaway schema holding TABLES."""
    dsn = os.environ.get("TEST_PG_DSN")
    if not dsn:
        pytest.skip("set TEST_PG_DSN to run against a Postgres")
    opened = []

    def connect(name="test"):
        conn = psycopg2.connect(
            dsn, application_name=name, options=f"-c search_path={SCHEMA}"
        )
        opened.append(conn)
        return conn

    @contextmanager
    def get_db_cursor(cursor_factory=None):
        conn = connect("btcq-address")
        try:
            with conn, conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
        finally:
            conn.close()

    monkeypatch.setattr(db, "get_db_cursor", get_db_cursor)
    admin = connect()
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}")
        cur.execute(TABLES)
    yield connect
    for conn in opened[1:]:
        conn.close()
    with admin.cursor() as cur:
        cur.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
    admin.close()


def _run_script(connect):
    conn = connect("psql")
    conn.autocommit = True  # the script has its own BEGIN/COMMIT
    try:
        with conn.cursor() as cur:
            cur.execute(SCRIPT.read_text())
    finally:
        conn.close()


def _run_job(connect):
    address.calculate_addresses_from_utxos()
    address.calculate_address_stats()
    address.get_biggest_and_oldest_address()


both = pytest.mark.parametrize("rebuild", [_run_job, _run_script])


def _query(connect, sql):
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def _statuses(connect):
    rows = _query(
        connect,
        "SELECT address, balance_sat, reused, created_block, created_block_timestamp"
        " FROM address_status",
    )
    return {r[0]: r[1:] for r in rows}


@pytest.mark.integration
@both
def test_rebuild(pg, rebuild):
    xmin = "SELECT xmin::text FROM address_status WHERE address = 'right'"
    before = _query(pg, xmin)
    rebuild(pg)
    assert _statuses(pg) == EXPECTED
    assert _query(pg, xmin) == before  # a row that was right isn't rewritten
    assert _query(
        pg,
        "SELECT script_pub_type, reused_sat, total_sat, reused_count, count"
        " FROM address_stats ORDER BY 1",
    ) == [("P2PK", 8, 22, 1, 3), ("P2WPKH", 70, 140, 2, 3)]
    assert _query(
        pg, "SELECT biggest_balance, oldest_address FROM address_global_stats"
    ) == [(70, "10")]
    rebuild(pg)
    assert _statuses(pg) == EXPECTED


@pytest.mark.integration
@both
def test_refuses_while_the_indexer_is_connected(pg, rebuild):
    before = _statuses(pg)
    pg("btcq-indexer")  # idle, holding no locks
    with pytest.raises((address.IndexerRunningError, psycopg2.Error), match="stop it"):
        rebuild(pg)
    assert _statuses(pg) == before


BLOCK = """
    INSERT INTO utxos VALUES ('n{0}', 0, 'right', 50, 'P2PK', 600, 6000, FALSE);
    UPDATE address_status SET balance_sat = balance_sat + 50 WHERE address = 'right';
"""


@pytest.mark.integration
@both
def test_blocks_written_around_the_rebuild_are_kept(pg, rebuild):
    """An indexer the name check can't see: one block is uncommitted when the
    rebuild starts, a second is written while the rebuild waits or runs."""
    first, second = pg("old-indexer"), pg("old-indexer")
    first.cursor().execute(BLOCK.format(1))
    errors = []

    def run(fn):
        try:
            fn()
        except Exception as e:  # pragma: no cover - reported via errors
            errors.append(e)

    def write_second():
        with second, second.cursor() as cur:
            cur.execute(BLOCK.format(2))

    waiting = (
        "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
        " AND application_name IN ('btcq-address', 'psql', 'old-indexer')"
    )

    def wait_for(n):
        deadline = time.monotonic() + 10
        while _query(pg, waiting)[0][0] < n:
            assert time.monotonic() < deadline, errors
            time.sleep(0.02)

    threads = [
        threading.Thread(target=run, args=(lambda: rebuild(pg),)),
        threading.Thread(target=run, args=(write_second,)),
    ]
    threads[0].start()
    wait_for(1)
    threads[1].start()
    wait_for(2)
    first.commit()
    for t in threads:
        t.join(20)
    assert errors == []
    assert _statuses(pg)["right"][0] == 105


@pytest.mark.integration
def test_script_rolls_back_when_the_result_is_wrong(pg):
    before = _statuses(pg)
    _query(
        pg,
        "INSERT INTO utxos VALUES ('x', 0, 'bad', -3, 'P2PK', 1, 1, FALSE) RETURNING 1",
    )
    with pytest.raises(psycopg2.Error, match="1 negative balances"):
        _run_script(pg)
    assert _statuses(pg) == before
