"""The total supply: import of a UTXO dump, the plausibility warning, and the
comparison with a snapshot (indexer/cmd/backfill_utxos.py).

testdata/regtest/utxo-112.dat is what Bitcoin Core 30.2's dumptxoutset wrote for
the last block of the chain described in test_regtest_chain.py.

The integration tests run against a real Postgres, in a schema of their own that
is dropped afterwards:

  TEST_PG_DSN="host=127.0.0.1 user=postgres password=..." \\
      pytest -m integration indexer/test_supply.py
"""

import gzip
import json
import os
from collections import Counter, defaultdict

import psycopg2
import pytest

from indexer import config, db, range_processor, utxo_snapshot
from indexer import main as indexer_main
from indexer.block_data import _extract_block_data
from indexer.cmd import backfill_utxos
from indexer.test_block_gaps import FakeCursor, FakeDB, install_fake_db
from indexer.test_regtest_chain import TESTDATA, TIP
from indexer.utils import max_supply_sat
from indexer.utxo_snapshot import Snapshot, SnapshotError

BTC = 100_000_000
SNAPSHOT = TESTDATA / "utxo-112.dat"
# The genesis block's output, a P2PK one, and the address of its key
P2PK_SCRIPT = (
    "4104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb6"
    "49f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac"
)
P2PK_ADDRESS = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
P2PKH_SCRIPT = "76a914" + "11" * 20 + "88ac"
P2MS_SCRIPT = "5121" + "02" * 33 + "21" + "03" * 33 + "52ae"


# ---------------------------------------------------------------------------
# Import and warning, with an in-memory database
# ---------------------------------------------------------------------------
@pytest.fixture
def fake_db(monkeypatch, tmp_path):
    fdb = FakeDB()
    fdb.stats = {}
    install_fake_db(monkeypatch, fdb)

    def upsert_stats(cur, batch, *, absolute=False):
        for key, value in batch:
            fdb.stats[key] = value + (0 if absolute else fdb.stats.get(key, 0))

    execute = FakeCursor.execute

    def execute_with_stats(self, sql, params=None):
        if "FROM stats WHERE key = 'total_balance_sat'" in sql:
            total = fdb.stats.get("total_balance_sat")
            self._row = None if total is None else (total,)
        else:
            execute(self, sql, params)

    monkeypatch.setattr(FakeCursor, "execute", execute_with_stats)
    for mod in (indexer_main, range_processor):
        monkeypatch.setattr(mod, "upsert_stats", upsert_stats)
    monkeypatch.setattr(indexer_main, "shutdown_requested", False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data").mkdir()
    return fdb


def _import(rows, height):
    with open("data/utxo.csv", "w") as f:
        f.write("out_point,is_coinbase,height,amount,script_pub_key,address\n")
        f.writelines(",".join(map(str, row)) + "\n" for row in rows)
    indexer_main.read_utxo(height=height)


def _spend(monkeypatch, height, spent_txid, value_sat):
    """Index a block with a coinbase and a payment that spends spent_txid:0."""

    def out(sat):
        spk = {"type": "pubkeyhash", "address": "1Payee", "hex": P2PKH_SCRIPT}
        return {"value": sat / BTC, "scriptPubKey": spk}

    block = {
        "time": 1,
        "tx": [
            {"txid": f"cb{height}", "vin": [{"coinbase": ""}], "vout": [out(50 * BTC)]},
            {
                "txid": f"pay{height}",
                "vin": [{"txid": spent_txid, "vout": 0}],
                "vout": [out(value_sat)],
            },
        ],
    }
    monkeypatch.setattr(
        indexer_main,
        "rpc_call",
        lambda method, params: block if method == "getblock" else f"hash{height}",
    )
    assert indexer_main.process_single_block(height)


def test_import_keeps_coins_without_an_address(fake_db):
    _import(
        [
            ("aa:0", "true", 1, 50 * BTC, P2PK_SCRIPT, ""),
            ("bb:1", "false", 2, 7, P2MS_SCRIPT, ""),
            ("cc:0", "false", 3, 20, P2PKH_SCRIPT, "1Given"),
            ("dd:0", "false", 3, 5, "51", ""),
        ],
        height=10,
    )
    assert fake_db.utxos == {
        ("aa", 0): (P2PK_ADDRESS, 50 * BTC, "P2PK"),
        ("bb", 1): (None, 7, "P2MS"),
        ("cc", 0): ("1Given", 20, "P2PKH"),
        ("dd", 0): (None, 5, "nonstandard"),
    }
    assert fake_db.stats == {
        "total_utxo": 4,
        "total_balance_sat": 50 * BTC + 32,
        "P2PK_count": 1,
        "P2PK_balance_sat": 50 * BTC,
        "P2MS_count": 1,
        "P2MS_balance_sat": 7,
        "P2PKH_count": 1,
        "P2PKH_balance_sat": 20,
        "nonstandard_count": 1,
        "nonstandard_balance_sat": 5,
    }


def test_spending_an_imported_p2pk_coin_does_not_grow_the_supply(fake_db, monkeypatch):
    _import([("aa:0", "true", 1, 50 * BTC, P2PK_SCRIPT, "")], height=10)
    _spend(monkeypatch, 11, "aa", 50 * BTC)
    # Only the new block's subsidy is added; the payment moves the coin
    assert fake_db.stats["total_balance_sat"] == 100 * BTC
    assert fake_db.stats["total_utxo"] == 2
    assert fake_db.stats["P2PK_count"] == fake_db.stats["P2PK_balance_sat"] == 0
    assert ("aa", 0) not in fake_db.utxos


@pytest.mark.parametrize(
    "network, height, btc",
    [
        ("mainnet", 0, 50),
        ("mainnet", 209_999, 10_500_000),
        ("mainnet", 210_000, 10_500_025),
        ("mainnet", 972_892, 20_102_790.625),
        ("mainnet", 982_161, 20_131_756.25),
        ("regtest", 150, 7_525),
    ],
)
def test_max_supply(network, height, btc):
    assert max_supply_sat(height, network) == btc * BTC


def test_max_supply_ends_below_21_million():
    assert max_supply_sat(10**8) == max_supply_sat(33 * 210_000 - 1)
    assert 20_999_999 * BTC < max_supply_sat(10**8) < 21_000_000 * BTC


@pytest.mark.parametrize("too_much", [0, 1])
def test_warning_after_import_and_after_a_block(fake_db, monkeypatch, capsys, too_much):
    # Blocks 0 to 10 can have created 550 BTC
    _import(
        [("aa:0", "true", 1, 550 * BTC + too_much, P2PKH_SCRIPT, "1Given")], height=10
    )
    assert ("WARNING: total_balance_sat" in capsys.readouterr().out) == bool(too_much)
    _spend(monkeypatch, 11, "aa", 550 * BTC + too_much)
    out = capsys.readouterr().out
    assert ("WARNING: total_balance_sat" in out) == bool(too_much)
    if too_much:
        assert "0.00000001 BTC more than can have been mined by block 11" in out


def test_warning_during_catch_up_and_after_recalc(fake_db, capsys):
    fake_db.stats["total_balance_sat"] = 10_000 * BTC

    class Reader:
        def fetch_blocks(self, heights):
            return {h: {"hash": str(h), "time": 1, "tx": []} for h in heights}

    range_processor.process_range(1, 3, Reader(), chunk_size=2)
    out = capsys.readouterr().out
    assert "mined by block 2." in out and "mined by block 3." in out
    with db.get_db_cursor() as cur:
        indexer_main.recalculate_stats_from_db(cur)
    assert "mined by block 3." in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Snapshot files
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def chain_rows():
    """The rows that indexing the chain leaves in utxos, by outpoint."""
    with gzip.open(TESTDATA / "rpc_blocks.json.gz") as f:
        blocks = json.load(f)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(config, "NETWORK", "regtest")
        rows = {}
        for height, block in enumerate(blocks[1:], start=1):
            data = _extract_block_data(block, height, block["hash"])
            rows.update({row[:2]: row for row in data["vout_rows"]})
            for *_, txid, vout in data["spend_rows"]:
                del rows[txid, vout]
    return rows


def _spendable(rows):
    return {k: r for k, r in rows.items() if not r[4].startswith("6a")}


def test_snapshot_has_the_coins_of_the_indexed_chain(chain_rows):
    with Snapshot(SNAPSHOT, "regtest") as snapshot:
        coins = list(snapshot.coins())
        assert snapshot.coin_count == len(coins) == 116
        assert snapshot.block_hash == (
            "464eaaa7deab4520eab971a78fc4f83448c26b3518e63864a74c8ff37703115f"
        )
    assert {
        (c.txid, c.vout): (c.height, c.value_sat, c.script.hex()) for c in coins
    } == {k: (r[6], r[3], r[4]) for k, r in _spendable(chain_rows).items()}
    assert sum(c.value_sat for c in coins) == 5600 * BTC  # from gettxoutsetinfo


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda d: b"", "not a dumptxoutset file"),
        (lambda d: b"x" + d[1:], "not a dumptxoutset file"),
        (lambda d: d[:5] + b"\1\0" + d[7:], "format version 1"),
        (lambda d: d[:7] + bytes.fromhex("f9beb4d9") + d[11:], "not a snapshot of"),
        (lambda d: d[:-1], "corrupt"),
        (lambda d: d[:-40], "corrupt|cut off"),
        (lambda d: d + b"\0", "corrupt"),
        (lambda d: d[:43] + b"\x75" + d[44:], "corrupt|cut off"),  # 117 coins
        (lambda d: d[:43] + b"\x73" + d[44:], "corrupt"),
    ],
)
def test_damaged_or_foreign_snapshots_are_refused(tmp_path, change, message):
    path = tmp_path / "utxo.dat"
    path.write_bytes(change(SNAPSHOT.read_bytes()))
    with pytest.raises(SnapshotError, match=message):
        with Snapshot(path, "regtest") as snapshot:
            list(snapshot.coins())


def test_compressed_amounts():
    # From Bitcoin Core's compress_tests.cpp
    for compressed, sat in [
        (0x0, 0),
        (0x1, 1),
        (0x7, 1_000_000),
        (0x9, BTC),
        (0x32, 50 * BTC),
        (0x1406F40, 21_000_000 * BTC),
    ]:
        assert utxo_snapshot.decompress_amount(compressed) == sat


def test_uncompressed_p2pk_script():
    script = bytes.fromhex(P2PK_SCRIPT)
    odd = script[65] & 1
    assert utxo_snapshot._script(bytes([4 + odd]) + script[2:34], 0) == (script, 33)


# ---------------------------------------------------------------------------
# Backfill, with a real Postgres
# ---------------------------------------------------------------------------
SCHEMA = "supply_test"
TABLES = f"""
    DROP SCHEMA IF EXISTS {SCHEMA} CASCADE;
    CREATE SCHEMA {SCHEMA};
    CREATE TABLE utxos (
        txid TEXT, vout INTEGER, address TEXT, value_sat BIGINT NOT NULL,
        script_pub_key_hex TEXT, script_pub_type TEXT, created_block BIGINT NOT NULL,
        created_block_timestamp BIGINT, PRIMARY KEY (txid, vout)
    );
    CREATE TABLE block_log (block_height BIGINT, block_hash TEXT);
    CREATE TABLE stats (key TEXT PRIMARY KEY, value BIGINT NOT NULL);
    CREATE TABLE address_status (address TEXT PRIMARY KEY);
"""


@pytest.fixture
def pg(monkeypatch, chain_rows):
    """The indexed chain as an old import would have left it: without the coins
    that have no address in a dump."""
    dsn = os.environ.get("TEST_PG_DSN")
    if not dsn:
        pytest.skip("set TEST_PG_DSN to run against a Postgres")
    monkeypatch.setattr(config, "NETWORK", "regtest")
    monkeypatch.setattr(indexer_main, "NETWORK", "regtest")
    conn = psycopg2.connect(dsn, options=f"-c search_path={SCHEMA}")
    with conn.cursor() as cur:
        cur.execute(TABLES)
        old_import = [
            r
            for r in chain_rows.values()
            if r[4].startswith("6a") or (r[2] and r[5] != "P2PK")
        ]
        indexer_main.bulk_insert_utxos_copy(cur, old_import)
        with Snapshot(SNAPSHOT, "regtest") as snapshot:
            cur.execute(
                "INSERT INTO block_log VALUES (%s, %s), (%s, %s)",
                (TIP - 1, "other", TIP, snapshot.block_hash),
            )
        conn.commit()
        yield cur
        conn.rollback()
        cur.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
        conn.commit()
    conn.close()


def _utxos(cur):
    cur.execute(
        "SELECT txid, vout, address, value_sat, script_pub_key_hex, script_pub_type,"
        " created_block FROM utxos"
    )
    return {row[:2]: row for row in cur.fetchall()}


def _backfill(cur, **kwargs):
    """Run it as main() does and return what it returns."""
    with Snapshot(SNAPSHOT, "regtest") as snapshot:
        try:
            excess = backfill_utxos.backfill(cur, snapshot, **kwargs)
        except BaseException:
            cur.connection.rollback()
            raise
    cur.connection.commit()
    return excess


@pytest.mark.integration
def test_backfill_adds_the_missing_coins(pg, chain_rows, capsys):
    before = _utxos(pg)
    missing = Counter(chain_rows[k][5] for k in chain_rows.keys() - before.keys())
    assert missing["P2PK"] and missing["P2MS"] and missing["nonstandard"]

    assert _backfill(pg) == 0
    assert _utxos(pg) == before  # a dry run

    assert _backfill(pg, apply=True) == 0
    # The same rows as if the blocks had been indexed
    assert _utxos(pg) == {k: r[:7] for k, r in chain_rows.items()}
    assert f"P2PK: {missing['P2PK']} coins" in capsys.readouterr().out
    # Nothing left to do
    assert _backfill(pg, apply=True) == 0
    assert len(_utxos(pg)) == len(chain_rows)


@pytest.mark.integration
def test_total_after_recalc_is_the_snapshot_total(pg, chain_rows):
    """The acceptance criterion: total_balance_sat minus unspendable outputs."""
    rows = [("f" * 64, 0, None, 3, "6a01", "OP_RETURN", 50, 0)]
    indexer_main.bulk_insert_utxos_copy(pg, rows)
    _backfill(pg, apply=True)
    indexer_main.recalculate_stats_from_db(pg)
    pg.execute("SELECT key, value FROM stats")
    stats = dict(pg.fetchall())
    op_return = sum(r[3] for r in chain_rows.values() if r[4].startswith("6a")) + 3
    assert stats["OP_RETURN_balance_sat"] == op_return
    assert stats["total_balance_sat"] - op_return == 5600 * BTC
    by_type = defaultdict(int)
    for row in chain_rows.values():
        by_type[row[5]] += row[3]
    assert stats["P2PK_balance_sat"] == by_type["P2PK"]


@pytest.mark.integration
def test_existing_rows_are_only_changed_on_request(pg, chain_rows, capsys):
    pg.execute(
        "UPDATE utxos SET value_sat = value_sat - 1 WHERE (txid, vout) IN"
        " (SELECT txid, vout FROM utxos WHERE script_pub_type = 'P2WPKH' LIMIT 3)"
    )
    spent = ("e" * 64, 0, "gone", 10, P2PKH_SCRIPT, "P2PKH", 60, 0)
    indexer_main.bulk_insert_utxos_copy(pg, [spent])

    assert _backfill(pg, apply=True) == 10 - 3
    out = capsys.readouterr().out
    assert "Wrong amount: 3 coins" in out
    assert f"{'e' * 64}:0 from block 60" in out
    assert spent[:2] in _utxos(pg)

    assert _backfill(pg, fix=True) == 0
    assert spent[:2] in _utxos(pg)  # a dry run

    assert _backfill(pg, apply=True, fix=True) == 0
    assert _utxos(pg) == {k: r[:7] for k, r in chain_rows.items()}


@pytest.mark.integration
def test_refuses_a_snapshot_of_another_block(pg):
    before = _utxos(pg)
    pg.execute("INSERT INTO block_log VALUES (%s, 'next')", (TIP + 1,))
    pg.connection.commit()
    with pytest.raises(backfill_utxos.BackfillError, match=f"rollback={TIP + 1}"):
        _backfill(pg, apply=True)
    assert _utxos(pg) == before


@pytest.mark.integration
def test_rolls_back_unless_the_new_total_is_right(pg, monkeypatch):
    before = _utxos(pg)
    monkeypatch.setattr(backfill_utxos, "bulk_insert_utxos_copy", lambda cur, rows: 0)
    with pytest.raises(backfill_utxos.BackfillError, match="rolled back"):
        _backfill(pg, apply=True)
    assert _utxos(pg) == before
