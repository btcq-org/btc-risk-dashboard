"""Index a real chain both ways, from blk files and from RPC, and compare.

testdata/regtest holds 113 blocks made with Bitcoin Core 30.2 on regtest:
  blocks/             blk00000.dat, xor.dat and the block index, as Core wrote them
                      (blk00000.dat without its preallocated, unused tail)
  rpc_blocks.json.gz  `getblock <hash> 3` for every height, without the fields
                      the indexer doesn't read
Besides ordinary payments they contain one or more outputs of every script type,
several kinds of OP_RETURN (a 9 kB one too), and amounts such as 0.29 BTC that
have no exact float.
"""

import gzip
import json
import shutil
from collections import Counter
from pathlib import Path

import pytest

from indexer import block_reader, config, range_processor
from indexer.block_data import _extract_block_data
from indexer.block_reader import BLKFileReader, RPCBlockReader
from indexer.test_block_gaps import FakeDB, install_fake_db

TESTDATA = Path(__file__).parent / "testdata" / "regtest"
TIP = 112

# Every output on the chain, by the type the indexer should store
OUTPUTS = Counter(
    OP_RETURN=116,
    P2WPKH=105,
    P2TR=11,
    P2PKH=5,
    P2SH=3,
    P2PK=2,
    nonstandard=2,
    P2MS=1,
    P2WSH=1,
)


@pytest.fixture(scope="module")
def rpc_blocks():
    with gzip.open(TESTDATA / "rpc_blocks.json.gz") as f:
        return json.load(f)


@pytest.fixture
def rpc(rpc_blocks):
    """rpc_call and rpc_batch_call answering from the recorded blocks."""
    by_hash = {b["hash"]: b for b in rpc_blocks}

    def rpc_call(method, params=None):
        if method == "getblockhash":
            return rpc_blocks[params[0]]["hash"]
        assert method == "getblock"
        return dict(by_hash[params[0]])

    def rpc_batch_call(requests, description=""):
        return {ident: rpc_call(method, params) for method, params, ident in requests}

    return rpc_call, rpc_batch_call


@pytest.fixture
def open_blk_reader(rpc, tmp_path):
    """Open a BLKFileReader on a copy of the fixture's blocks directory."""
    # A copy, because LevelDB writes to the index directory when it opens it
    blocks_dir = tmp_path / "blocks"
    shutil.copytree(TESTDATA / "blocks", blocks_dir)
    opened = []

    def open_reader(rpc_call=rpc[0], **kwargs):
        reader = BLKFileReader(
            str(blocks_dir), rpc_call=rpc_call, rpc_batch_call=rpc[1], **kwargs
        )
        opened.append(reader)
        return reader

    yield open_reader
    for reader in opened:
        if reader._index_db is not None:
            reader._index_db.close()


@pytest.fixture
def blk_reader(open_blk_reader):
    return open_blk_reader()


@pytest.fixture
def readers(rpc, blk_reader):
    rpc_call, rpc_batch_call = rpc
    return {"rpc": RPCBlockReader(rpc_batch_call, rpc_call), "blk": blk_reader}


def _comparable(data):
    """Extracted block data without the address text: BLK mode writes mainnet
    addresses on every network, so on regtest only having one can be compared."""
    vouts = [
        (txid, n, address is not None, *rest)
        for txid, n, address, *rest in data["vout_rows"]
    ]
    return {**data, "vout_rows": vouts}


def test_blk_and_rpc_extract_the_same(readers):
    heights = list(range(TIP + 1))
    rpc_blocks = readers["rpc"].fetch_blocks(heights)
    blk_blocks = readers["blk"].fetch_blocks(heights)
    assert sorted(blk_blocks) == heights
    types = Counter()
    for h in heights:
        block_hash = rpc_blocks[h]["hash"]
        assert blk_blocks[h]["previousblockhash"] == rpc_blocks[h].get(
            "previousblockhash", "0" * 64
        )
        from_rpc = _extract_block_data(rpc_blocks[h], h, block_hash)
        from_blk = _extract_block_data(blk_blocks[h], h, block_hash)
        assert _comparable(from_blk) == _comparable(from_rpc)
        types.update(from_blk["stats"]["type_counts"])
    assert types == OUTPUTS


@pytest.mark.parametrize("source", ["rpc", "blk"])
def test_only_real_addresses_are_stored(readers, source):
    blocks = readers[source].fetch_blocks(list(range(TIP + 1)))
    without_address = Counter()
    for h, block in blocks.items():
        for row in _extract_block_data(block, h, "")["vout_rows"]:
            address, script_type = row[2], row[5]
            if address is None:
                without_address[script_type] += 1
            else:
                assert address.isalnum(), address[:80]
    assert without_address == Counter(OP_RETURN=116, nonstandard=2, P2MS=1)


@pytest.mark.parametrize("source", ["rpc", "blk"])
def test_range_processor_indexes_the_chain(readers, source, monkeypatch, rpc_blocks):
    fdb = FakeDB()
    install_fake_db(monkeypatch, fdb)
    stats = Counter()
    monkeypatch.setattr(
        range_processor, "upsert_stats", lambda cur, batch: stats.update(dict(batch))
    )
    range_processor.process_range(1, TIP, readers[source], chunk_size=10)

    assert fdb.missing_heights(1, TIP) == []
    # What is left unspent, worked out from the recorded blocks alone
    unspent = {}
    for block in rpc_blocks[1:]:
        for tx in block["tx"]:
            for vin in tx["vin"]:
                if "txid" in vin:
                    del unspent[vin["txid"], vin["vout"]]
            for vout in tx["vout"]:
                sats = round(vout["value"] * 100_000_000)
                unspent[tx["txid"], vout["n"]] = sats
    assert {k: row[1] for k, row in fdb.utxos.items()} == unspent
    assert stats["total_utxo"] == len(unspent)
    assert stats["total_balance_sat"] == sum(unspent.values())
    assert stats["OP_RETURN_count"] == 116
    assert stats["nonstandard_count"] == 2


@pytest.fixture
def no_file_scans(monkeypatch):
    def scan(blk_file, **kwargs):
        raise AssertionError(f"scanned {blk_file}")

    # _find_block_by_hash() catches errors from a scan, so the block is then
    # missing from the result
    monkeypatch.setattr(block_reader, "read_blk_file", scan)


def _fetched(reader):
    return sorted(reader.fetch_blocks(list(range(TIP + 1))))


def test_block_index_is_used_on_any_network(open_blk_reader, no_file_scans):
    """The genesis hash comes from the node, whatever NETWORK says (#2)."""
    assert config.NETWORK != "regtest"
    assert _fetched(open_blk_reader()) == list(range(TIP + 1))


def _rpc_down(method, params=None):
    raise ConnectionError("connection refused")


@pytest.mark.parametrize("rpc_call", [None, _rpc_down])
def test_block_index_is_used_when_the_node_cannot_be_asked(
    open_blk_reader, no_file_scans, monkeypatch, rpc_call
):
    monkeypatch.setattr(config, "NETWORK", "regtest")
    assert _fetched(open_blk_reader(rpc_call)) == list(range(TIP + 1))


def test_index_of_another_network_is_not_used(open_blk_reader):
    reader = open_blk_reader(
        lambda method, params: block_reader.GENESIS_HASHES["mainnet"]
    )
    assert not reader._block_index_works
    assert _fetched(reader) == list(range(TIP + 1))  # by scanning the files
