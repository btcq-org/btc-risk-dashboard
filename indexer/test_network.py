"""NETWORK: checked against the node, and used for the default BLOCKS_DIR (#6)."""

import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest

from indexer import config, main
from indexer.block_reader import GENESIS_HASHES
from indexer.utils import pycoin_network


def _node_on(chain):
    def rpc_call(method, params=None):
        assert method == "getblockchaininfo"
        return {"chain": chain, "blocks": 1}

    return rpc_call


@pytest.mark.parametrize("network", config.NETWORKS)
def test_matching_node_is_accepted(monkeypatch, network):
    monkeypatch.setattr(main, "NETWORK", network)
    monkeypatch.setattr(main, "rpc_call", _node_on(config.NETWORKS[network][0]))
    main.check_node_network()


@pytest.mark.parametrize(
    ("network", "chain", "message"),
    [
        ("testnet", "main", "is on mainnet, but NETWORK is testnet"),
        ("testnet", "testnet4", "is on testnet4, but NETWORK is testnet"),
        ("mainnet", "test", "is on testnet, but NETWORK is mainnet"),
        ("main", "main", "NETWORK=main is not supported; use one of mainnet"),
    ],
)
def test_other_node_is_refused(monkeypatch, network, chain, message):
    monkeypatch.setattr(main, "NETWORK", network)
    monkeypatch.setattr(main, "rpc_call", _node_on(chain))
    with pytest.raises(RuntimeError, match=message):
        main.check_node_network()


def test_indexer_exits_before_indexing_another_network(monkeypatch, capsys):
    monkeypatch.setattr(main, "NETWORK", "testnet4")
    monkeypatch.setattr(main, "rpc_call", _node_on("main"))
    monkeypatch.setattr(main.db, "init_pool", lambda: None)
    monkeypatch.setattr(main.db, "shutdown_pool", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *a: None)
    monkeypatch.setattr(main, "schema_init", lambda: None)
    monkeypatch.setattr(main, "check_block_log_contiguous", lambda: None)
    monkeypatch.setattr(main, "get_last_processed_height", lambda: -1)
    monkeypatch.setattr(main, "test_rpc_connection", lambda: True)
    with pytest.raises(SystemExit) as e:
        main.main()
    assert e.value.code == 1
    assert "Fatal: the node at" in capsys.readouterr().out


def test_every_network_is_known_everywhere():
    assert set(GENESIS_HASHES) == set(config.NETWORKS)
    assert all(pycoin_network(n) for n in config.NETWORKS)


@pytest.mark.parametrize(
    ("env", "network", "blocks_dir"),
    [
        ({}, "mainnet", "~/data-bitcoin/blocks"),
        ({"NETWORK": ""}, "mainnet", "~/data-bitcoin/blocks"),
        ({"NETWORK": "testnet"}, "testnet", "~/data-bitcoin/testnet3/blocks"),
        (
            {"NETWORK": "testnet4", "BITCOIN_DIR": "/d"},
            "testnet4",
            "/d/testnet4/blocks",
        ),
        ({"NETWORK": "signet", "BLOCKS_DIR": "/b"}, "signet", "/b"),
    ],
)
def test_default_blocks_dir(env, network, blocks_dir):
    keep = {
        k: v
        for k, v in os.environ.items()
        if k not in ("NETWORK", "BITCOIN_DIR", "BLOCKS_DIR")
    }
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "from indexer import config; print(config.NETWORK, config.BLOCKS_DIR)",
        ],
        env=keep | env,
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert out == [network, os.path.expanduser(blocks_dir)]


class FakeAddressStatus:
    def __init__(self, row):
        self.row, self.sql = row, []

    def execute(self, sql, params=None):
        self.sql.append(sql)

    def fetchone(self):
        return self.row


def _use_address_status(monkeypatch, row):
    cur = FakeAddressStatus(row)

    @contextmanager
    def get_db_cursor(cursor_factory=None):
        yield cur

    monkeypatch.setattr(main.db, "get_db_cursor", get_db_cursor)
    return cur


def test_old_test_network_database_is_refused(monkeypatch):
    monkeypatch.setattr(main, "NETWORK", "testnet4")
    _use_address_status(monkeypatch, None)
    main.check_address_encoding()
    _use_address_status(monkeypatch, ("1BgGZ9tcN4rm9KBzDn7KprQz87SZ26SAMH",))
    with pytest.raises(RuntimeError, match="Index it again"):
        main.check_address_encoding()


def test_mainnet_database_is_not_scanned(monkeypatch):
    monkeypatch.setattr(main, "NETWORK", "mainnet")
    cur = _use_address_status(monkeypatch, ("1BgGZ9tcN4rm9KBzDn7KprQz87SZ26SAMH",))
    main.check_address_encoding()
    assert cur.sql == []
