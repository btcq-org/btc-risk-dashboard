"""Bitcoin RPC must not be reachable from outside, or with a published password."""

import re
from pathlib import Path

import pytest

from indexer import address, config, main

ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.parametrize("job", [main.main, address.main])
@pytest.mark.parametrize("missing", ["RPC_USER", "RPC_PASSWORD"])
def test_jobs_need_credentials(monkeypatch, job, missing):
    def init_pool(**kwargs):
        raise AssertionError("connected to the database")

    monkeypatch.setattr(main.signal, "signal", lambda *a: None)
    monkeypatch.setattr(main.db, "init_pool", init_pool)
    monkeypatch.setattr(config, missing, None)
    with pytest.raises(SystemExit, match=f"{missing} not set"):
        job()


def test_failed_connection_does_not_print_the_password(monkeypatch, capsys):
    def refused(*args, **kwargs):
        raise main.requests.exceptions.ConnectionError("refused")

    monkeypatch.setattr(main, "RPC_PASSWORD", "s3cret")
    monkeypatch.setattr(main, "rpc_call", refused)
    assert main.test_rpc_connection() is False
    assert "s3cret" not in capsys.readouterr().out


def test_compose_publishes_rpc_on_localhost_only():
    compose = (ROOT / "docker-compose.yaml").read_text()
    ports = re.findall(r"^\s*- (\S*:18332)\s*$", compose, re.M)
    assert ports == ["127.0.0.1:18332:18332"]


def test_no_credentials_in_node_configs():
    for name in ("bitcoin.conf", "docker-compose.yaml"):
        text = (ROOT / name).read_text()
        assert not re.search(r"rpc(user|password)\s*=", text), name
        assert "rpcallowip=0.0.0.0/0" not in text, name
