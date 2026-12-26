"""The P2PK scan must add every block to p2pk_status exactly once.

p2pk_status holds sums of per-block deltas, so a block added twice doubles its
amounts and a block skipped loses them for good.

Each test runs against an in-memory fake (in CI) and, when TEST_PG_DSN is set
and integration tests are selected, against a real Postgres (see
test_balance_rebuild.py).
"""

import copy
import re
from contextlib import contextmanager
from pathlib import Path

import pytest

from indexer import address, db
from indexer.block_data import BIP30_DUPLICATE_COINBASES
from indexer.test_balance_rebuild import pg  # noqa: F401 - fixture

KEY = address.P2PK_SCANNED_KEY
BTC = 100_000_000


# ---------------------------------------------------------------------------
# Stores: the same four operations on a fake and on Postgres
# ---------------------------------------------------------------------------
class FakeStore:
    """stats and p2pk_status with one transaction per get_db_cursor()."""

    def __init__(self, monkeypatch):
        self.stats = {}
        self.p2pk = {}  # address -> [type, reused, block, ts, balance]
        self.fail_upsert = False
        monkeypatch.setattr(db, "get_db_cursor", self.cursor)
        monkeypatch.setattr(address, "execute_values", self.upsert)

    @contextmanager
    def cursor(self, cursor_factory=None):
        before = copy.deepcopy((self.stats, self.p2pk))
        try:
            yield self
        except BaseException:
            self.stats, self.p2pk = before
            raise

    def execute(self, sql, params=()):
        if sql.startswith("SELECT value FROM stats"):
            self.row = (self.stats[params[0]],) if params[0] in self.stats else None
        elif sql.startswith("TRUNCATE p2pk_status"):
            self.p2pk = {}
        elif sql.startswith("INSERT INTO stats"):
            self.stats[params[0]] = 0
        elif sql.startswith("UPDATE stats"):
            new, key, expected = params
            self.rowcount = int(self.stats.get(key) == expected)
            if self.rowcount:
                self.stats[key] = new
        else:
            raise AssertionError(f"unexpected SQL: {sql}")

    def fetchone(self):
        return self.row

    def upsert(self, cur, sql, rows, **kwargs):
        if self.fail_upsert:
            raise RuntimeError("write failed")
        for addr, stype, reused, block, ts, delta in rows:
            old = self.p2pk.get(addr, [stype, False, block, ts, 0])
            self.p2pk[addr] = [
                stype,
                old[1] or reused,
                min(old[2], block),
                min(old[3], ts),
                old[4] + delta,
            ]
        self.rowcount = len(rows)

    def balances(self):
        return {a: (row[4], row[1]) for a, row in self.p2pk.items()}

    def progress(self):
        return self.stats.get(KEY)

    def set_progress(self, value):
        self.stats[KEY] = value

    def seed_old_table(self):
        """What a version without the marker leaves after two runs."""
        self.p2pk = {
            "miner": ["P2PK", False, 1, 1, 100 * BTC],
            "stale": ["P2PK", False, 1, 1, 5],
        }


class PgStore:
    def __init__(self, connect):
        self.conn = connect()
        self.conn.autocommit = True
        self.run("CREATE TABLE stats (key TEXT PRIMARY KEY, value BIGINT NOT NULL)")
        ddl = (Path(address.__file__).parent / "db" / "address.sql").read_text()
        self.run(ddl)

    def run(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None

    def balances(self):
        rows = self.run("SELECT address, balance_sat, reused FROM p2pk_status")
        return {a: (balance, reused) for a, balance, reused in rows}

    def progress(self):
        rows = self.run("SELECT value FROM stats WHERE key = %s", (KEY,))
        return rows[0][0] if rows else None

    def set_progress(self, value):
        self.run("UPDATE stats SET value = %s WHERE key = %s", (value, KEY))

    def seed_old_table(self):
        self.run(
            "INSERT INTO p2pk_status VALUES"
            " ('miner', 'P2PK', FALSE, 1, 1, %s), ('stale', 'P2PK', FALSE, 1, 1, 5)",
            (100 * BTC,),
        )


@pytest.fixture(
    params=["fake", pytest.param("pg", marks=pytest.mark.integration)],
)
def store(request, monkeypatch):
    if request.param == "fake":
        return FakeStore(monkeypatch)
    return PgStore(request.getfixturevalue("pg"))


# ---------------------------------------------------------------------------
# Synthetic chain
# ---------------------------------------------------------------------------
def _spk(addr, stype="pubkey"):
    return {"type": stype, "address": addr}


def _coinbase(txid, addr, value=50.0):
    return {
        "txid": txid,
        "vin": [{"coinbase": "00"}],
        "vout": [{"value": value, "scriptPubKey": _spk(addr)}],
    }


def _spend(txid, addr, value, to):
    return {
        "txid": txid,
        "vin": [
            {
                "txid": "x",
                "vout": 0,
                "prevout": {"value": value, "scriptPubKey": _spk(addr)},
            }
        ],
        "vout": [{"value": value, "scriptPubKey": _spk(to, "pubkeyhash")}],
    }


class Chain:
    """Serves blocks over a fake rpc_batch_call and records what was fetched."""

    def __init__(self, monkeypatch, height):
        self.blocks = {
            h: {"time": 1000 + h, "tx": [_coinbase(f"cb{h}", f"addr{h}")]}
            for h in range(1, height + 1)
        }
        self.fetched = []
        self.broken = set()
        monkeypatch.setattr(address, "rpc_batch_call", self.rpc_batch_call)

    def rpc_batch_call(self, requests, description=""):
        if requests[0][0] == "getblockhash":
            return {height: height for _, _, height in requests}
        heights = [height for _, _, height in requests]
        if self.broken & set(heights):
            raise address.RPCBatchError("no answer")
        self.fetched += heights
        return {h: self.blocks[h] for h in heights}


@pytest.fixture
def chain(monkeypatch):
    c = Chain(monkeypatch, 30)
    c.blocks[1]["tx"] = [_coinbase("cb1", "miner")]
    c.blocks[12]["tx"].append(_spend("s", "miner", 20.0, "someone"))
    return c


EXPECTED = {f"addr{h}": (50 * BTC, False) for h in range(2, 31)}
EXPECTED["miner"] = (30 * BTC, True)


def _scan(end, chunks_per_save=1):
    return address.track_p2pk_addresses_from_blocks(
        end, chunk_size=5, insert_chunk_threshold=chunks_per_save
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("chunks_per_save", [1, 4, 1000])
def test_running_again_adds_nothing(store, chain, chunks_per_save):
    _scan(30, chunks_per_save)
    assert store.balances() == EXPECTED
    assert store.progress() == 30
    chain.fetched.clear()
    assert _scan(30, chunks_per_save) == 0
    assert store.balances() == EXPECTED
    assert chain.fetched == []


def test_continues_with_new_blocks_only(store, chain):
    _scan(11)
    assert store.balances()["miner"] == (50 * BTC, False)
    chain.fetched.clear()
    _scan(30)
    assert chain.fetched == list(range(12, 31))
    assert store.balances() == EXPECTED


def test_doubled_table_from_an_older_version_is_rebuilt(store, chain):
    store.seed_old_table()
    _scan(30)
    assert store.balances() == EXPECTED  # neither doubled nor holding "stale"


def test_unreadable_block_stops_the_scan_and_resumes(store, chain):
    chain.broken = {17}
    with pytest.raises(address.P2PKScanError, match="16-20"):
        _scan(30)
    assert store.progress() == 15
    chain.broken = set()
    _scan(30)
    assert store.balances() == EXPECTED


def test_null_block_stops_the_scan(store, chain):
    chain.blocks[17] = None
    with pytest.raises(address.P2PKScanError, match="block 17"):
        _scan(30)
    assert store.progress() == 15


def test_blocks_without_p2pk_are_recorded(store, chain):
    for h in range(1, 31):
        chain.blocks[h]["tx"] = []
    assert _scan(30) == 0
    assert store.progress() == 30


def test_concurrent_run_cannot_add_the_same_blocks(store, chain, monkeypatch):
    """Another run saves blocks 1-10 while this one is reading 6-10."""
    _scan(5)
    before = store.balances()
    fetch = chain.rpc_batch_call

    def other_run_saves_first(requests, description=""):
        store.set_progress(10)
        return fetch(requests, description)

    monkeypatch.setattr(address, "rpc_batch_call", other_run_saves_first)
    with pytest.raises(address.P2PKScanError, match="6-10 not saved"):
        _scan(30)
    assert store.balances() == before
    assert store.progress() == 10


def test_bip30_duplicate_coinbase_counts_once(store, monkeypatch):
    height, txid = min(BIP30_DUPLICATE_COINBASES)
    chain = Chain(monkeypatch, 0)
    chain.blocks = {
        height - 1: {"time": 1, "tx": [_coinbase(txid, "miner")]},
        height: {"time": 2, "tx": [_coinbase(txid, "miner")]},
    }
    _scan(0)  # creates the progress marker
    store.set_progress(height - 2)
    _scan(height)
    assert store.balances() == {"miner": (50 * BTC, False)}


def test_failed_write_does_not_advance_progress(monkeypatch):
    store = FakeStore(monkeypatch)
    chain = Chain(monkeypatch, 10)
    _scan(5)
    store.fail_upsert = True
    with pytest.raises(RuntimeError, match="write failed"):
        _scan(10)
    assert store.progress() == 5
    store.fail_upsert = False
    _scan(10)
    assert store.balances() == {f"addr{h}": (50 * BTC, False) for h in chain.blocks}


def test_recreated_table_forgets_old_progress():
    sql = (Path(address.__file__).parent / "db" / "address.sql").read_text()
    assert re.search(rf"DELETE FROM stats WHERE key = '{KEY}'", sql)


def test_job_finishes_other_steps_then_reports_failure(monkeypatch):
    steps = []
    monkeypatch.setattr(db, "init_pool", lambda **kw: None)
    monkeypatch.setattr(db, "shutdown_pool", lambda: steps.append("shutdown"))
    for name in (
        "schema_init",
        "check_node_network",
        "check_address_encoding",
        "calculate_addresses_from_utxos",
        "calculate_address_stats",
        "get_biggest_and_oldest_address",
    ):
        monkeypatch.setattr(address, name, lambda name=name: steps.append(name))
    monkeypatch.setattr(address, "get_latest_block_height", lambda: 10)

    def fail(*args, **kwargs):
        raise address.P2PKScanError("no answer")

    monkeypatch.setattr(address, "track_p2pk_addresses_from_blocks", fail)
    with pytest.raises(SystemExit) as exc:
        address.main()
    assert exc.value.code == 1
    assert steps[-3:] == [
        "calculate_address_stats",
        "get_biggest_and_oldest_address",
        "shutdown",
    ]
