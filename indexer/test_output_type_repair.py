"""scripts/repair_output_types.sql: rows written before #3 and #8 were fixed.

Runs against a real Postgres, in a schema of its own that is dropped afterwards:

  TEST_PG_DSN="host=127.0.0.1 user=postgres password=..." \\
      pytest -m integration indexer/test_output_type_repair.py
"""

import os
import random
import re
from pathlib import Path

import psycopg2
import pytest

from indexer.utils import is_null_data

SCRIPT = (
    Path(__file__).resolve().parent.parent / "scripts" / "repair_output_types.sql"
).read_text()
SCHEMA = "output_type_repair_test"
SETUP = f"""
    DROP SCHEMA IF EXISTS {SCHEMA} CASCADE;
    CREATE SCHEMA {SCHEMA};
    CREATE TABLE utxos (
        txid TEXT, vout INTEGER, address TEXT, value_sat BIGINT NOT NULL,
        script_pub_key_hex TEXT, script_pub_type TEXT, PRIMARY KEY (txid, vout)
    );
    CREATE TABLE stats (key TEXT PRIMARY KEY, value BIGINT NOT NULL);
    CREATE TABLE address_status (
        address TEXT PRIMARY KEY, script_pub_type TEXT NOT NULL,
        reused BOOLEAN NOT NULL, balance_sat BIGINT NOT NULL
    );
    CREATE TABLE address_stats (
        script_pub_type TEXT PRIMARY KEY, reused_sat BIGINT, total_sat BIGINT,
        reused_count BIGINT, count BIGINT
    );
    INSERT INTO utxos VALUES
        ('a', 0, 'addr',            50, '76a9', 'P2PKH'),
        ('b', 0, '(nulldata 0101)', 3,  '6a0101', 'nonstandard'),  -- BLK mode
        ('c', 0, '(nulldata 0102)', 4,  '6a0102', 'OP_RETURN'),    -- RPC mode
        ('d', 0, NULL,              5,  '6a0103', 'nonstandard'),  -- from a dump
        ('e', 0, '???',             6,  '6aac', 'nonstandard'),
        ('f', 0, '???',             7,  '5121', 'P2MS'),
        ('g', 0, NULL,              8,  NULL, 'nonstandard');
    INSERT INTO stats VALUES
        ('total_utxo', 7), ('nonstandard_count', 4), ('nonstandard_balance_sat', 22),
        ('OP_RETURN_count', 1), ('OP_RETURN_balance_sat', 4);
    INSERT INTO address_status VALUES
        ('addr', 'P2PKH', TRUE, 50), ('(nulldata 0101)', 'nonstandard', FALSE, 3),
        ('(nulldata 0102)', 'OP_RETURN', FALSE, 4), ('???', 'nonstandard', FALSE, 13);
    INSERT INTO address_stats VALUES
        ('P2PKH', 0, 40, 0, 1), ('nonstandard', 0, 16, 0, 2), ('OP_RETURN', 0, 4, 0, 1);
"""


@pytest.fixture
def pg():
    dsn = os.environ.get("TEST_PG_DSN")
    if not dsn:
        pytest.skip("set TEST_PG_DSN to run against a Postgres")
    conn = psycopg2.connect(dsn, options=f"-c search_path={SCHEMA}")
    conn.autocommit = True  # the script has its own BEGIN/COMMIT
    with conn.cursor() as cur:
        cur.execute(SETUP)
        yield cur
        cur.execute(f"ROLLBACK; DROP SCHEMA {SCHEMA} CASCADE")
    conn.close()


def _rows(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


@pytest.mark.integration
def test_repair(pg):
    for _ in range(2):  # the second run changes nothing
        pg.execute(SCRIPT)
        assert _rows(
            pg, "SELECT txid, address, script_pub_type FROM utxos ORDER BY 1"
        ) == [
            ("a", "addr", "P2PKH"),
            ("b", None, "OP_RETURN"),
            ("c", None, "OP_RETURN"),
            ("d", None, "OP_RETURN"),
            ("e", None, "nonstandard"),
            ("f", None, "P2MS"),
            ("g", None, "nonstandard"),
        ]
        assert dict(_rows(pg, "SELECT * FROM stats")) == {
            "total_utxo": 7,
            "nonstandard_count": 2,
            "nonstandard_balance_sat": 14,
            "OP_RETURN_count": 3,
            "OP_RETURN_balance_sat": 12,
        }
        assert _rows(pg, "SELECT * FROM address_status") == [
            ("addr", "P2PKH", True, 50)
        ]
        assert _rows(pg, "SELECT * FROM address_stats") == [("P2PKH", 50, 50, 1, 1)]


@pytest.mark.integration
def test_refuses_while_the_indexer_is_connected(pg):
    indexer = psycopg2.connect(
        os.environ["TEST_PG_DSN"], application_name="btcq-indexer"
    )
    try:
        with pytest.raises(psycopg2.Error, match="stop it"):
            pg.execute(SCRIPT)
    finally:
        indexer.close()
    pg.execute("ROLLBACK")
    assert len(_rows(pg, "SELECT 1 FROM address_status")) == 4


@pytest.mark.integration
def test_same_op_return_rule_as_the_indexer(pg):
    rng = random.Random(1)
    ops = [0, 1, 2, 75, 76, 77, 78, 79, 80, 96, 97, 172, 255]
    scripts = [b"", b"\x6a", b"\x6a\x4d\x00\x01" + bytes(256), b"\x51\x01\x01"]
    scripts += [
        b"\x6a" + bytes(rng.choice(ops) for _ in range(rng.randrange(1, 7)))
        for _ in range(3000)
    ]
    pg.execute(re.search(r"CREATE OR REPLACE FUNCTION.*?END \$\$;", SCRIPT, re.S)[0])
    pg.execute(
        "SELECT pg_temp.is_null_data(s) FROM unnest(%s::bytea[]) WITH ORDINALITY u(s, i)"
        " ORDER BY i",
        (scripts,),
    )
    expected = [is_null_data(s) for s in scripts]
    assert [r[0] for r in pg.fetchall()] == expected
    assert 100 < sum(expected) < 2900
