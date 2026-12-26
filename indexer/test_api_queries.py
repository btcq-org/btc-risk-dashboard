"""Query-shape tests for the API. No Postgres: db.get_db_cursor is replaced by
a fake cursor that records every statement and answers from canned results."""

import re
import time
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


# Spent outputs are deleted in every mode; IS_UTXO only selects bootstrapping
# from a UTXO dump, so it must not change the answer.


@pytest.mark.parametrize("is_utxo", [True, False])
def test_spent_true_takes_no_connection_even_when_a_probe_is_due(
    monkeypatch, client, is_utxo
):
    """Once a worker knows no row is marked spent, spent=true is answered
    without touching the pool, even with every retry interval expired and
    nothing cached."""
    monkeypatch.setattr(api.config, "IS_UTXO", is_utxo)
    monkeypatch.setattr(api, "SPENT_ROWS", False)
    monkeypatch.setattr(api, "_spent_rows_checked_at", float("-inf"))

    def no_db(*a, **k):
        raise AssertionError("database checkout")

    monkeypatch.setattr(db, "get_db_cursor", no_db)
    monkeypatch.setattr(api, "probe_spent_rows", no_db)
    for limit in (3, 4):  # two cache misses
        r = client.get("/latest/utxos", params={"spent": "true", "limit": limit})
        assert r.status_code == 200
        assert r.json() == {"results": []}


@pytest.mark.parametrize("is_utxo", [True, False])
def test_spent_true_returns_empty_without_sql(monkeypatch, fake, client, is_utxo):
    monkeypatch.setattr(api.config, "IS_UTXO", is_utxo)
    cur = fake({r"FROM utxos": [{"txid": "a", "vout": 0}]})
    r = client.get("/latest/utxos", params={"spent": "true"})
    assert r.status_code == 200
    assert r.json() == {"results": []}
    assert cur.executed == []
    assert fake.holder["opened"] == 0  # no connection taken from the pool


@pytest.mark.parametrize("is_utxo", [True, False])
@pytest.mark.parametrize("spent", ["false", None])
def test_spent_false_or_unset_has_no_spent_filter(
    monkeypatch, fake, client, is_utxo, spent
):
    monkeypatch.setattr(api.config, "IS_UTXO", is_utxo)
    cur = fake({r"FROM utxos": [{"txid": "a", "vout": 0}]})
    params = {"limit": 5} if spent is None else {"spent": spent, "limit": 5}
    r = client.get("/latest/utxos", params=params)
    assert r.json() == {"results": [{"txid": "a", "vout": 0}]}
    ((sql, params),) = cur.executed
    assert "spent" not in sql
    assert "ORDER BY created_block DESC, txid, vout" in sql
    assert params == (5,)


@pytest.mark.parametrize("spent_rows", [True, None])
@pytest.mark.parametrize(
    "spent,where",
    [("true", "WHERE spent"), ("false", "WHERE NOT spent"), (None, None)],
)
def test_spent_rows_filtered_unless_confirmed_absent(
    monkeypatch, fake, client, spent_rows, spent, where
):
    """Rows marked spent by the pre-2025-11 indexer (True), or not yet known
    to be absent (None: probe failed or index missing): the filter filters."""
    monkeypatch.setattr(api, "SPENT_ROWS", spent_rows)
    monkeypatch.setattr(api, "_spent_rows_checked_at", time.monotonic())  # no re-probe
    cur = fake({r"FROM utxos": [{"txid": "a", "vout": 0}]})
    params = {"limit": 5} if spent is None else {"spent": spent, "limit": 5}
    r = client.get("/latest/utxos", params=params)
    assert r.json() == {"results": [{"txid": "a", "vout": 0}]}
    ((sql, _),) = cur.executed
    if where is None:
        assert "spent" not in sql
    else:
        assert f"FROM utxos {where} ORDER BY created_block DESC" in sql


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


RISK_INPUTS_SQL = (
    "SELECT (SELECT block_height FROM block_log ORDER BY block_height DESC"
    " LIMIT 1) AS newest_block, (SELECT balance_sat FROM address_status"
    " ORDER BY balance_sat DESC LIMIT 1) AS max_balance_sat"
)


def _search(fake, client, utxo_count=1, newest_block=2000, max_balance_sat=100):
    cur = fake(
        {
            # Must come before the address_status pattern, which it also matches.
            r"AS newest_block": [
                {"newest_block": newest_block, "max_balance_sat": max_balance_sat}
            ],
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


def test_search_unknown_address_skips_utxo_count_and_risk_inputs(fake, client):
    cur = fake({r"AS newest_block": [{"newest_block": 1, "max_balance_sat": 1}]})
    r = client.get("/search", params={"q": "deadbeef"})
    assert r.json() == {"results": []}
    assert not any("SELECT 1 FROM utxos" in s for s in cur.sql())
    assert not any("newest_block" in s for s in cur.sql())


# ADDRESS_ROW: created_block 1000, balance_sat 10.


@pytest.mark.parametrize(
    "newest_block,age_score",
    [(2000, 5.0), (4000, 7.5), (1000, 0.0), (940000, 9.99), (2_000_000, 10.0)],
)
def test_search_age_score_uses_latest_indexed_height(
    fake, client, newest_block, age_score
):
    cur, (row,) = _search(fake, client, newest_block=newest_block)
    assert row["age_risk_score"] == age_score
    # One statement reads both live inputs.
    assert cur.sql().count(RISK_INPUTS_SQL) == 1


@pytest.mark.parametrize("newest_block", [None, 0])
def test_search_age_score_is_zero_with_empty_block_log(fake, client, newest_block):
    _, (row,) = _search(fake, client, newest_block=newest_block)
    assert row["age_risk_score"] == 0
    assert row["risk_score"] == round(row["balance_risk_score"] / 2, 2)


def test_search_balance_score_uses_live_max(fake, client):
    cur, (row,) = _search(fake, client, max_balance_sat=40)
    assert row["balance_risk_score"] == 2.5  # 10 / 40 * 10
    # The batch job's stale (and possibly missing) table is never read.
    assert not any("address_global_stats" in s for s in cur.sql())


# --------------------------------------------------------------------------
# /address
# --------------------------------------------------------------------------

# The standard addresses of one key hash (the generator point's compressed
# key; see test_key_hash_addresses.py), and a P2SH address with no known key.
P2PKH = "1BgGZ9tcN4rm9KBzDn7KprQz87SZ26SAMH"
P2WPKH = "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4"
P2SH_P2WPKH = "3JvL6Ymt8MVWiCNHC7oWU6nLeHNJKLZGLN"
P2SH = "3P14159f73E4gFr7JterCCQh9QjiTjiZrG"

STATUS_ROW = {
    "script_pub_type": "P2PKH",
    "reused": True,
    "created_block": 1000,
    "balance_sat": 5000,
}

STATUS_SQL = (
    "SELECT address, script_pub_type, reused, created_block, balance_sat"
    " FROM address_status WHERE address = ANY(%s)"
)
COVERAGE_SQL = (
    "SELECT (SELECT value FROM stats WHERE key = 'reuse_tracked_through')"
    " AS tracked_through, (SELECT block_height FROM block_log ORDER BY"
    " block_height DESC LIMIT 1) AS last_height"
)
COUNT_SQL = (
    "SELECT COUNT(*)::bigint AS unspent_utxos FROM (SELECT 1 FROM utxos"
    " WHERE address = %s LIMIT %s) t"
)
READ_SQL = (
    "SELECT COALESCE(SUM(value_sat), 0)::bigint AS value_sat,"
    " COALESCE(BOOL_OR(script_pub_type = ANY(%s)), FALSE) AS key_in_output,"
    " MIN(script_pub_type) AS script_pub_type FROM ( SELECT value_sat,"
    " script_pub_type FROM utxos WHERE address = %s LIMIT %s ) t"
)
KEY_TYPES = ["P2PK", "P2MS", "P2TR"]


def _address(
    fake,
    client,
    status,
    unspent_utxos,
    read_sum=0,
    key_in_output=False,
    output_type="P2PKH",
    q=P2PKH,
    others=None,
    sibling_rows=(0, False),
    rows_read=None,
    spend_revealed_key=False,
    coverage=(100, 100),
):
    """``status``: q's address_status row (without "address"), or None.
    ``others``: {address: row} for the other addresses of q's key.
    ``sibling_rows``: (rows_read, revealed) answered for any sibling's rows.
    ``rows_read`` / ``spend_revealed_key``: the spent-row evidence read while
    those rows may exist (rows_read defaults to unspent_utxos).
    ``coverage``: (stats.reuse_tracked_through, indexed tip)."""
    statuses = [dict(status, address=q)] if status else []
    statuses += [dict(r, address=a) for a, r in (others or {}).items()]
    cur = fake(
        {
            r"AS tracked_through": [
                {"tracked_through": coverage[0], "last_height": coverage[1]}
            ],
            r"AS spend_revealed_key": [
                {
                    "rows_read": unspent_utxos if rows_read is None else rows_read,
                    "spend_revealed_key": spend_revealed_key,
                }
            ],
            r"AS unspent_utxos": [{"unspent_utxos": unspent_utxos}],
            r"AS key_in_output": [
                {
                    "value_sat": read_sum,
                    "key_in_output": key_in_output,
                    "script_pub_type": output_type,
                }
            ],
            r"AS revealed ": [
                {"rows_read": sibling_rows[0], "revealed": sibling_rows[1]}
            ],
            r"FROM address_status WHERE address = ANY": statuses,
        }
    )
    return cur, client.get("/address", params={"q": q})


@pytest.fixture
def caps(monkeypatch):
    def set_caps(count, sum_):
        monkeypatch.setattr(api.config, "API_UTXO_COUNT_CAP", count)
        monkeypatch.setattr(api.config, "API_UTXO_SUM_CAP", sum_)

    set_caps(1000, 100)
    return set_caps


@pytest.fixture
def spent_rows(monkeypatch):
    """Set SPENT_ROWS (and stop refresh_spent_rows re-probing)."""

    def set_spent_rows(value):
        monkeypatch.setattr(api, "SPENT_ROWS", value)
        monkeypatch.setattr(api, "_spent_rows_checked_at", time.monotonic())

    return set_spent_rows


def test_address_reused_with_balance_is_at_risk(caps, fake, client):
    cur, r = _address(fake, client, STATUS_ROW, 3, read_sum=5000)
    assert r.status_code == 200
    assert r.json() == {
        "address": P2PKH,
        "script_pub_type": "P2PKH",
        "created_block": 1000,
        "balance_sat": 5000,
        "reused": True,
        "reuse_history_complete": True,
        "same_key_addresses": sorted([P2WPKH, P2SH_P2WPKH]),
        "pubkey_exposed": True,
        "at_risk": True,
        "total_utxos": 3,
        "unspent_utxos": 3,
        "utxo_count_capped": False,
        "unspent_value_sat": 5000,
        "unspent_value_exact": True,
        "unspent_value_source": "utxos",
        "total_value_sat": 5000,
        "spent_utxos": None,
        "spent_value_sat": None,
        "spent_history_available": False,
    }
    # q's own evidence settles it: the other addresses' rows aren't read.
    assert cur.executed == [
        ("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", None),
        (STATUS_SQL, ([P2PKH, P2WPKH, P2SH_P2WPKH],)),
        (COVERAGE_SQL, None),
        (COUNT_SQL, (P2PKH, 1000)),
        (READ_SQL, (KEY_TYPES, P2PKH, 100)),
    ]


def test_address_not_reused_anywhere_is_not_at_risk(fake, client):
    cur, r = _address(fake, client, dict(STATUS_ROW, reused=False), 2, read_sum=5000)
    body = r.json()
    assert body["reuse_history_complete"] is True
    assert body["pubkey_exposed"] is False
    assert body["at_risk"] is False
    # q is where its key's P2PK outputs are stored, and was read in full;
    # with no rows marked spent, the siblings' rows can't hold evidence.
    assert not any("AS revealed " in s for s in cur.sql())


@pytest.mark.parametrize("script_type", ["P2PK", "P2MS", "P2TR"])
def test_address_with_key_in_script_is_at_risk_without_reuse(fake, client, script_type):
    status = dict(STATUS_ROW, reused=False, script_pub_type=script_type)
    _, r = _address(fake, client, status, 1, read_sum=5_000_000_000)
    body = r.json()
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True


def test_p2pk_output_under_a_p2pkh_row_is_exposed(fake, client):
    """P2PK and P2PKH outputs of one key share an address, and address_status
    keeps the first script type: the outputs themselves must be checked."""
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2PKH")
    _, r = _address(fake, client, status, 2, read_sum=101, key_in_output=True)
    body = r.json()
    assert body["script_pub_type"] == "P2PKH"
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True


def test_segwit_address_exposed_by_p2pk_output_of_the_same_key(fake, client):
    """A P2PK output (stored under the key's P2PKH address) publishes the key
    that also controls the P2WPKH address."""
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    cur, r = _address(
        fake, client, status, 1, read_sum=900, q=P2WPKH, sibling_rows=(1, True)
    )
    body = r.json()
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True
    assert body["unspent_value_sat"] == 900  # q's own outputs only
    revealed = [p for s, p in cur.executed if "AS revealed " in s]
    assert [p[1] for p in revealed] == [P2PKH]  # rows matter only there


@pytest.mark.parametrize("sibling", [P2PKH, P2SH_P2WPKH])
def test_address_exposed_by_a_spend_of_the_same_key(fake, client, sibling):
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    others = {sibling: dict(STATUS_ROW, reused=True, script_pub_type="P2SH")}
    _, r = _address(fake, client, status, 1, read_sum=900, q=P2WPKH, others=others)
    assert r.json()["pubkey_exposed"] is True
    assert r.json()["at_risk"] is True


def test_unread_sibling_outputs_leave_exposure_unknown(caps, fake, client):
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    _, r = _address(
        fake, client, status, 1, read_sum=900, q=P2WPKH, sibling_rows=(100, False)
    )
    assert r.json()["pubkey_exposed"] is None
    assert r.json()["at_risk"] is None


@pytest.mark.parametrize("value", [True, None])
def test_legacy_spent_row_is_evidence_of_exposure(spent_rows, fake, client, value):
    """A row the old indexer marked spent proves the key was revealed (the
    backfill wrote reused=false), but its value stays out of the balance."""
    spent_rows(value)
    status = dict(STATUS_ROW, reused=False, balance_sat=90)
    cur, r = _address(
        fake, client, status, 1, read_sum=90, rows_read=2, spend_revealed_key=True
    )
    body = r.json()
    assert body["unspent_utxos"] == 1
    assert body["unspent_value_sat"] == 90
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True


@pytest.mark.parametrize("value", [True, None])
def test_legacy_count_caps_unspent_rows_only(caps, spent_rows, fake, client, value):
    """The count cap applies to unspent rows, so spent rows can't use it up;
    the spend evidence is a separate, bounded read of any rows."""
    caps(5, 100)
    spent_rows(value)
    cur, r = _address(
        fake,
        client,
        dict(STATUS_ROW, reused=False, balance_sat=88),
        1,
        read_sum=88,
        rows_read=5,
        spend_revealed_key=True,
    )
    body = r.json()
    assert body["unspent_utxos"] == 1
    assert body["unspent_value_sat"] == 88
    assert body["unspent_value_exact"] is True
    assert body["at_risk"] is True
    count = next(s for s in cur.sql() if "AS unspent_utxos" in s)
    assert (
        "(SELECT spent FROM utxos WHERE address = %s AND NOT spent LIMIT %s)" in count
    )
    evidence = next(p for s, p in cur.executed if "AS spend_revealed_key" in s)
    assert evidence[1:] == (P2PKH, 5)


def test_full_evidence_budget_without_a_spend_proves_nothing(
    caps, spent_rows, fake, client
):
    caps(5, 100)
    spent_rows(True)
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    _, r = _address(fake, client, status, 1, read_sum=5, q=P2WPKH, rows_read=5)
    assert r.json()["pubkey_exposed"] is None


def test_legacy_spent_row_of_a_sibling_is_evidence(spent_rows, fake, client):
    spent_rows(True)
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    _, r = _address(
        fake, client, status, 1, read_sum=900, q=P2WPKH, sibling_rows=(1, True)
    )
    assert r.json()["pubkey_exposed"] is True


@pytest.mark.parametrize("script_type", ["P2SH", "P2WSH"])
def test_script_hash_spend_does_not_prove_exposure(fake, client, script_type):
    """Spending P2SH/P2WSH reveals a script, which need not hold a key."""
    status = dict(STATUS_ROW, reused=True, script_pub_type=script_type)
    _, r = _address(
        fake, client, status, 1, read_sum=700, output_type=script_type, q=P2SH
    )
    body = r.json()
    assert body["same_key_addresses"] == []
    assert body["pubkey_exposed"] is None
    assert body["at_risk"] is None


def test_unspent_script_hash_address_is_unknown(fake, client):
    """A P2SH/P2WSH address hides its keys: nothing can rule exposure out."""
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2SH")
    _, r = _address(fake, client, status, 1, read_sum=700, output_type="P2SH", q=P2SH)
    assert r.json()["pubkey_exposed"] is None


@pytest.mark.parametrize(
    "coverage,complete",
    [
        ((100, 100), True),  # tracked through the tip
        ((100, 99), True),  # (tip read in the same snapshot; never above it)
        ((2, 4), False),  # a skipped height froze the marker
        ((0, 923900), False),  # dump bootstrap: tracked through nothing
        ((None, 100), False),  # no marker: indexed before spends were tracked
        ((None, None), False),  # nothing indexed
        ((0, None), False),
    ],
)
def test_history_coverage_decides_reused_false(fake, client, coverage, complete):
    status = dict(STATUS_ROW, reused=False)
    _, r = _address(fake, client, status, 2, read_sum=5000, coverage=coverage)
    body = r.json()
    assert body["reuse_history_complete"] is complete
    assert body["pubkey_exposed"] is (False if complete else None)
    assert body["at_risk"] is (False if complete else None)


def test_positive_evidence_survives_untracked_history(fake, client):
    _, r = _address(fake, client, STATUS_ROW, 2, read_sum=5000, coverage=(None, 100))
    body = r.json()
    assert body["reuse_history_complete"] is False
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True


def test_address_reused_but_empty_is_not_at_risk(fake, client):
    cur, r = _address(fake, client, dict(STATUS_ROW, balance_sat=0), 0)
    body = r.json()
    assert r.status_code == 200  # known address: no 404
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is False
    assert body["unspent_value_sat"] == 0
    assert body["unspent_value_exact"] is True
    assert not any("SUM(" in s for s in cur.sql())  # nothing to read


def test_address_only_in_utxos_has_unknown_reuse(fake, client):
    _, r = _address(fake, client, None, 2, read_sum=700)
    body = r.json()
    assert r.status_code == 200
    assert body["reused"] is None
    assert body["script_pub_type"] == "P2PKH"  # from the outputs
    assert body["pubkey_exposed"] is None
    assert body["at_risk"] is None
    assert body["unspent_value_sat"] == body["total_value_sat"] == 700


def test_address_only_in_utxos_with_key_in_script_is_at_risk(fake, client):
    _, r = _address(fake, client, None, 2, read_sum=700, key_in_output=True)
    body = r.json()
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True


def test_address_unknown_is_404(fake, client):
    _, r = _address(fake, client, None, 0, q="1Nope")
    assert r.status_code == 404
    assert r.json() == {"detail": "No stats found for address: 1Nope"}


@pytest.mark.parametrize("value", [True, None])
def test_address_with_only_spent_rows_is_not_404(spent_rows, fake, client, value):
    """While spent rows may exist, an address whose only rows are marked
    spent is still known: 200 with nothing unspent, not 404."""
    spent_rows(value)
    _, r = _address(fake, client, None, 0, rows_read=1)
    body = r.json()
    assert r.status_code == 200
    assert body["unspent_utxos"] == 0
    assert body["unspent_value_sat"] == 0
    assert body["at_risk"] is False
    _, r = _address(fake, client, None, 0, rows_read=0, q="1Nope")
    assert r.status_code == 404


def test_address_many_outputs_tracked_history_uses_balance_sat(caps, fake, client):
    cur, r = _address(fake, client, STATUS_ROW, 1000, read_sum=42)
    body = r.json()
    assert body["utxo_count_capped"] is True
    assert body["unspent_value_sat"] == body["total_value_sat"] == 5000
    assert body["unspent_value_exact"] is True
    assert body["unspent_value_source"] == "address_status"
    assert (READ_SQL, (KEY_TYPES, P2PKH, 100)) in cur.executed


def test_address_many_outputs_untracked_history_is_a_lower_bound(caps, fake, client):
    """After a dump import a later deposit can create the row holding only the
    new amount, until indexer.address or repair_balances.sql rebuilds it:
    balance_sat is only a lower bound, like the partial sum."""
    _, r = _address(
        fake,
        client,
        dict(STATUS_ROW, balance_sat=1),
        1000,
        read_sum=60,
        coverage=(0, 923900),
    )
    body = r.json()
    assert body["unspent_value_sat"] == 60  # the larger of the two
    assert body["unspent_value_exact"] is False
    assert body["unspent_value_source"] == "utxos"
    _, r = _address(
        fake,
        client,
        dict(STATUS_ROW, balance_sat=900),
        1000,
        read_sum=60,
        q=P2WPKH,
        coverage=(0, 923900),
    )
    body = r.json()
    assert body["unspent_value_sat"] == 900
    assert body["unspent_value_exact"] is False
    assert body["unspent_value_source"] == "address_status"


@pytest.mark.parametrize("balance_sat", [0, -500_000_000])
def test_address_many_outputs_with_bad_balance_is_a_lower_bound(
    caps, fake, client, balance_sat
):
    status = dict(STATUS_ROW, balance_sat=balance_sat)
    _, r = _address(fake, client, status, 1000, read_sum=7_000_000)
    body = r.json()
    assert body["unspent_value_sat"] == 7_000_000
    assert body["unspent_value_exact"] is False
    assert body["at_risk"] is True


def test_zero_lower_bound_leaves_funding_unknown(caps, fake, client):
    """The outputs read hold 0 sat, but unread ones may hold more."""
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2TR", balance_sat=0)
    _, r = _address(fake, client, status, 1000, read_sum=0, output_type="P2TR")
    body = r.json()
    assert body["pubkey_exposed"] is True
    assert body["unspent_value_sat"] == 0
    assert body["unspent_value_exact"] is False
    assert body["at_risk"] is None


@pytest.mark.parametrize(
    "count,exact,capped",
    [(2, True, False), (3, True, False), (4, False, False), (1000, False, True)],
)
def test_sum_cap_boundaries(caps, fake, client, count, exact, capped):
    """Below and exactly at the sum cap every output was read (the count is
    exact below the count cap); above it the sum is partial."""
    caps(1000, 3)
    status = dict(STATUS_ROW, balance_sat=1)
    _, r = _address(fake, client, status, count, read_sum=100, coverage=(0, 923900))
    body = r.json()
    assert body["utxo_count_capped"] is capped
    assert body["unspent_value_exact"] is exact
    assert body["unspent_value_sat"] == 100
    assert body["at_risk"] is True


def test_many_outputs_exposure_needs_every_output_of_the_p2pk_host(caps, fake, client):
    """A P2PK output may hide among the unread outputs of the address where
    its key's P2PK outputs are stored; a P2WPKH address can't hold one."""
    status = dict(STATUS_ROW, reused=False)
    _, r = _address(fake, client, status, 1000, read_sum=5)
    assert r.json()["pubkey_exposed"] is None
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    _, r = _address(fake, client, status, 1000, read_sum=5, q=P2WPKH)
    assert r.json()["pubkey_exposed"] is False


def test_address_sum_cap_never_exceeds_count_cap(caps, fake, client):
    caps(10, 50)
    cur, r = _address(fake, client, dict(STATUS_ROW, balance_sat=-1), 10, read_sum=42)
    body = r.json()
    # Capped count: the sum over 10 outputs is a lower bound, not exact.
    assert body["unspent_value_exact"] is False
    assert (READ_SQL, (KEY_TYPES, P2PKH, 10)) in cur.executed


@pytest.mark.parametrize("value", [True, None])
def test_address_filters_spent_rows_unless_confirmed_absent(
    spent_rows, fake, client, value
):
    spent_rows(value)
    cur, r = _address(fake, client, STATUS_ROW, 3, read_sum=5000)
    assert r.status_code == 200
    read = next(s for s in cur.sql() if "AS key_in_output" in s)
    assert "WHERE address = %s AND NOT spent LIMIT %s" in read
    assert not any("SELECT 1 FROM utxos" in s for s in cur.sql())  # no index-only


def test_testnet_address_checks_both_encodings(monkeypatch, fake, client):
    """Core reports testnet addresses, but the indexer's fallback stores
    P2PK outputs (and all of BLK mode) in mainnet encoding."""
    monkeypatch.setattr(api.config, "NETWORK", "testnet")
    tb = "tb1qw508d6qejxtdg4y5r3zarvary0c5xw7kxpjzsx"
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    others = {"mrCDrCybB6J1vRfbwM5hemdJz73FwDBC8r": dict(STATUS_ROW, reused=True)}
    cur, r = _address(fake, client, status, 1, read_sum=900, q=tb, others=others)
    body = r.json()
    assert body["same_key_addresses"] == sorted(
        [
            "mrCDrCybB6J1vRfbwM5hemdJz73FwDBC8r",
            "2NAUYAHhujozruyzpsFRP63mbrdaU5wnEpN",
            P2PKH,
            P2WPKH,
            P2SH_P2WPKH,
        ]
    )
    assert body["pubkey_exposed"] is True
    assert body["at_risk"] is True
    assert body["unspent_value_sat"] == 900


# --------------------------------------------------------------------------
# SPENT_ROWS (startup probe)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "has_index,spent_row,expected",
    [(True, True, True), (True, False, False), (False, True, None)],
)
def test_probe_spent_rows(fake, has_index, spent_row, expected):
    cur = fake(
        {
            r"AS has_index": [{"has_index": has_index}],
            r"FROM utxos WHERE spent": [{"present": 1}] if spent_row else [],
        }
    )
    assert api.probe_spent_rows() is expected
    if has_index:
        assert cur.sql()[-1] == (
            "SELECT 1 AS present FROM utxos WHERE spent"
            " ORDER BY created_block DESC LIMIT 1"
        )
    else:
        # Without the partial index the check would read all of utxos.
        assert not any("FROM utxos" in s for s in cur.sql())


def _no_pool(monkeypatch):
    monkeypatch.setattr(api.db, "init_pool", lambda **kw: None)
    monkeypatch.setattr(api.db, "shutdown_pool", lambda: None)


@pytest.mark.parametrize("found", [True, False])
def test_lifespan_probes_spent_rows(monkeypatch, found):
    _no_pool(monkeypatch)
    monkeypatch.setattr(api, "SPENT_ROWS", None)
    monkeypatch.setattr(api, "_spent_rows_checked_at", time.monotonic())  # forced
    monkeypatch.setattr(api, "probe_spent_rows", lambda: found)
    with TestClient(api.app):
        assert api.SPENT_ROWS is found


def test_failed_probe_stays_cautious_and_retries(monkeypatch, caplog):
    monkeypatch.setattr(api, "SPENT_ROWS", None)
    now = [1000.0]
    monkeypatch.setattr(api.time, "monotonic", lambda: now[0])
    calls = []

    def boom():
        calls.append(1)
        raise RuntimeError("db down")

    monkeypatch.setattr(api, "probe_spent_rows", boom)
    with caplog.at_level("WARNING"):
        api.refresh_spent_rows(force=True)
    assert "could not check utxos" in caplog.text
    assert api.SPENT_ROWS is None  # still filtering
    api.refresh_spent_rows()  # too soon: no new probe
    assert len(calls) == 1
    now[0] += api.SPENT_ROWS_RETRY_SECONDS
    monkeypatch.setattr(api, "probe_spent_rows", lambda: False)
    api.refresh_spent_rows()
    assert api.SPENT_ROWS is False


@pytest.mark.parametrize("value", [True, False])
def test_known_spent_rows_is_not_probed_again(monkeypatch, value):
    monkeypatch.setattr(api, "SPENT_ROWS", value)

    def fail():
        raise AssertionError("probed")

    monkeypatch.setattr(api, "probe_spent_rows", fail)
    api.refresh_spent_rows(force=True)


# --------------------------------------------------------------------------
# stats.reuse_tracked_through (indexer side)
# --------------------------------------------------------------------------


class _MarkerCursor(FakeCursor):
    """Answers the marker's SELECT ... FOR UPDATE and applies its UPDATE."""

    def __init__(self, marker):
        super().__init__()
        self.marker = marker

    def execute(self, sql, params=None):
        super().execute(sql, params)
        if "reuse_tracked_through' FOR UPDATE" in sql:
            self._rows = [] if self.marker is None else [(self.marker,)]
        elif sql.startswith("UPDATE stats SET value = %s WHERE key = 'reuse_tracked"):
            self.marker = params[0]


def _commit(cur, *heights):
    from indexer import main

    main.advance_reuse_tracking(cur, list(heights))
    return cur.marker


def test_marker_advances_over_contiguous_heights():
    cur = _MarkerCursor(0)
    assert _commit(cur, 1) == 1
    assert _commit(cur, 2, 3, 4) == 4  # a chunk
    assert _commit(cur, 3) == 4  # a retried height changes nothing
    assert _commit(cur, 5, 5) == 5  # a duplicate in the batch


def test_marker_stops_for_good_at_a_gap():
    cur = _MarkerCursor(0)
    assert _commit(cur, 1, 2, 4) == 2  # height 3 skipped inside a chunk
    assert _commit(cur, 5, 6) == 2
    assert _commit(cur, 2) == 2  # a duplicate of 2 doesn't mask the gap
    # Filling the gap later doesn't help: blocks 4.. missed the spends of
    # block 3's outputs.
    assert _commit(cur, 3) == 3
    assert _commit(cur, 7) == 3


@pytest.mark.parametrize("heights", [[1, 2, 2, 4], [2, 1, 4, 2]])
def test_gap_plus_duplicate_is_not_complete(heights):
    assert _commit(_MarkerCursor(0), *heights) == 2


def test_a_later_gap_invalidates_a_previously_tracked_answer(fake, client):
    """Tracked through the tip, then a skipped block: the marker stays while
    the tip moves on, and the same address goes from false to unknown."""
    cur = _MarkerCursor(0)
    _commit(cur, 1, 2, 3)
    status = dict(STATUS_ROW, reused=False, script_pub_type="P2WPKH")
    _, r = _address(
        fake, client, status, 1, read_sum=5, q=P2WPKH, coverage=(cur.marker, 3)
    )
    assert (r.json()["reuse_history_complete"], r.json()["at_risk"]) == (True, False)
    _commit(cur, 5, 6)  # 4 skipped
    api.cache.clear_all()
    _, r = _address(
        fake, client, status, 1, read_sum=5, q=P2WPKH, coverage=(cur.marker, 6)
    )
    assert (r.json()["reuse_history_complete"], r.json()["at_risk"]) == (False, None)


def test_dump_bootstrap_never_advances():
    # read_utxo() logs the dump height directly; the indexer then starts
    # above it.
    assert _commit(_MarkerCursor(0), 923868, 923869) == 0


def test_no_marker_is_never_created():
    cur = _MarkerCursor(None)
    _commit(cur, 1, 2, 3)
    assert cur.marker is None
    assert not any(s.startswith("UPDATE") for s in cur.sql())


def test_insert_block_log_advances_the_marker(monkeypatch):
    from indexer import main

    monkeypatch.setattr(main, "bulk_insert_block_log_copy", lambda cur, rows: None)
    cur = _MarkerCursor(0)
    main.insert_block_log(cur, [(1, "a", 0), (2, "b", 0)])
    assert cur.marker == 2


def test_schema_sql_starts_the_marker_only_on_an_empty_database():
    from pathlib import Path

    sql = " ".join((Path(__file__).parent / "db" / "schema.sql").read_text().split())
    seed = sql.index("SELECT 'reuse_tracked_through', 0")
    assert sql.index("CREATE TABLE IF NOT EXISTS stats") < seed
    assert sql.index("DELETE FROM stats WHERE key = 'reuse_tracked_through'") < seed
    for table in ("block_log", "utxos", "address_status"):
        assert f"NOT EXISTS (SELECT 1 FROM {table})" in sql[seed:]
    from indexer.cmd import migrate_indexes

    src = Path(migrate_indexes.__file__).read_text()
    assert "reuse_tracked_through" not in src  # never seeded on old data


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
            r"FROM stats": [
                {"key": "total_utxo", "value": 5},
                {"key": "scanned_blocks", "value": 901},
                {"key": "total_balance_sat", "value": 70},
                {"key": "P2WPKH_count", "value": 2},
                {"key": "P2WPKH_balance_sat", "value": 70},
                {"key": "OP_RETURN_count", "value": 2},
                {"key": "nonstandard_count", "value": 1},
            ],
            r"FROM address_stats": [{"address_count": 345}],
            r"FROM utxos": [{"latest_block_address_count": 12}],
        }
    )
    return cur, client.get("/stats/overview").json()


def test_overview_reads_counter_and_latest_block_in_one_statement(fake, client):
    cur, body = _overview(fake, client, BLOCK_STATS)
    assert body["scanned_blocks"] == 901
    assert body["utxo_count"] == 5
    assert body["address_count"] == 345
    assert body["latest_block_address_count"] == 12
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
        assert body["latest_block_address_count"] == 0
        assert not any("COUNT(DISTINCT" in s for s in cur.sql())


def test_overview_counts_every_script_type(fake, client):
    _, body = _overview(fake, client, BLOCK_STATS)
    assert body["script_type_counts"] == {
        "P2WPKH": 2,
        "OP_RETURN": 2,
        "nonstandard": 1,
    }


def test_overview_never_counts_address_status(fake, client):
    """It is the largest table; the total comes from address_stats."""
    cur, _ = _overview(fake, client, BLOCK_STATS)
    assert not any("address_status" in s for s in cur.sql())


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
        ("UPDATE stats SET value = value + %s WHERE key = 'scanned_blocks'", (3,)),
        (
            "SELECT value FROM stats WHERE key = 'reuse_tracked_through' FOR UPDATE",
            None,
        ),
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
        {"API_UTXO_SUM_CAP": "0"},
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
