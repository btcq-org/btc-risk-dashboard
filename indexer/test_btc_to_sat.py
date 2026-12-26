"""BTC amounts must become the exact number of satoshis on every path.

0.29 * 100_000_000 is 28999999.999999996 as a float, so int() alone is 1 sat low.
"""

import json
import random

import pytest

from indexer import address
from indexer.block_data import _extract_block_data
from indexer.block_reader import convert_blk_to_rpc_format
from indexer.utils import btc_to_sat

MAX_SAT = 21_000_000 * 100_000_000
_rng = random.Random(0)
AMOUNTS = [
    0,
    1,
    29_000_000,  # 0.29 BTC
    50 * 100_000_000,
    MAX_SAT - 1,
    MAX_SAT,
    # Every size from dust to the whole supply
    *(_rng.randrange(10**k, min(10 ** (k + 1), MAX_SAT)) for k in range(16)),
    *(_rng.randrange(MAX_SAT) for _ in range(5000)),
    *(_rng.randrange(10**9) for _ in range(5000)),
]


def _rpc_value(sat):
    """The amount as parsed from Bitcoin Core's JSON, e.g. 0.29000000."""
    return json.loads(f"{sat // 10**8}.{sat % 10**8:08d}")


def test_rpc_amounts_are_exact():
    assert [btc_to_sat(_rpc_value(s)) for s in AMOUNTS] == AMOUNTS


def test_whole_btc_as_json_integer():
    assert btc_to_sat(json.loads("50")) == 50 * 100_000_000


def test_rpc_block_amounts_are_exact():
    vouts = [
        {"value": _rpc_value(s), "n": i, "scriptPubKey": {"type": "nonstandard"}}
        for i, s in enumerate(AMOUNTS)
    ]
    block = {"time": 1, "tx": [{"txid": "t", "vin": [], "vout": vouts}]}
    data = _extract_block_data(block, 1, "h")
    assert [row[3] for row in data["vout_rows"]] == AMOUNTS
    assert data["stats"]["total_balance_sat"] == sum(AMOUNTS)


def test_blk_file_amounts_are_exact():
    """BLK files hold satoshis; the reader converts to BTC like the RPC does."""
    blk = {
        "header": {},
        "transactions": [
            {"txid": "t", "inputs": [], "outputs": [{"value": s} for s in AMOUNTS]}
        ],
    }
    data = _extract_block_data(convert_blk_to_rpc_format(blk, 1), 1, "h")
    assert [row[3] for row in data["vout_rows"]] == AMOUNTS


@pytest.mark.parametrize("spent", [False, True])
def test_p2pk_scan_amounts_are_exact(monkeypatch, spent):
    spk = {"type": "pubkey", "address": "a"}
    out = {"value": _rpc_value(29_000_000), "scriptPubKey": spk}
    tx = {"txid": "t", "vin": [{"prevout": out}], "vout": []}
    if not spent:
        tx = {"txid": "t", "vin": [{"coinbase": ""}], "vout": [out]}
    monkeypatch.setattr(
        address,
        "rpc_batch_call",
        lambda reqs, description="": {h: {"time": 1, "tx": [tx]} for *_, h in reqs},
    )
    saved = []
    monkeypatch.setattr(address, "_start_p2pk_scan", lambda: 1)
    monkeypatch.setattr(
        address, "_save_p2pk_blocks", lambda rows, *_: saved.append(rows) or 1
    )
    address.track_p2pk_addresses_from_blocks(1)
    assert saved[0]["a"][3] == (-29_000_000 if spent else 29_000_000)
