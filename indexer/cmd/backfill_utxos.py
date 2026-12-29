#!/usr/bin/env python3
"""Compare utxos with a UTXO snapshot from Bitcoin Core and add the missing coins.

    python -m indexer.cmd.backfill_utxos SNAPSHOT [--apply] [--fix-existing]

Databases started from a UTXO dump lack every coin without an address, because
older versions of read_utxo() skipped them. See "Correcting the total supply" in
README.md for the whole procedure, including how to make SNAPSHOT.

Without --apply nothing is changed: the comparison is done in temporary tables,
which are dropped at the end. With the join's temporary files they take about 320
bytes per coin on the database server (mainnet: about 60 GB).

  --apply          insert the coins that are in the snapshot but not in utxos
  --fix-existing   also correct rows that are there but wrong: set amounts that
                   differ from the snapshot (older versions stored about 8% of
                   them 1 sat too low), and delete coins that aren't in it
                   (already spent, or from a block that was reorganized away)

The indexer must be stopped, with the snapshot's block as its last one. Outputs
that Bitcoin Core treats as unspendable are never in a snapshot, so they are left
alone and counted separately.

Everything is one transaction, which is rolled back if the new total isn't the
expected one. Only utxos is changed; the totals in stats and the address balances
are recalculated by the commands printed at the end.

The exit status is 0 if the spendable coins in utxos add up to the snapshot's
total exactly (without --apply: if they would), otherwise 1.
"""

import argparse
import sys
import time
from collections import defaultdict

from .. import config, db
from ..address import IndexerRunningError, _lock_for_balance_rebuild
from ..main import bulk_insert_utxos_copy
from ..utils import SATS_PER_BTC, output_script_type, script_address
from ..utxo_snapshot import Snapshot, SnapshotError

# Bitcoin Core's CScript::IsUnspendable(): starts with OP_RETURN, or is longer
# than 10,000 bytes. The column is hex, so two characters per byte.
UNSPENDABLE_SQL = "COALESCE(script_pub_key_hex LIKE '6a%' OR length(script_pub_key_hex) > 20000, FALSE)"

BATCH = 10_000
SAMPLES = 10


class BackfillError(RuntimeError):
    """The comparison can't be made, or its result can't be trusted."""


def btc(sat) -> str:
    return f"{sat / SATS_PER_BTC:,.8f} BTC"


def check_same_block(cur, snapshot):
    """Return the height of the indexer's last block, which must be the snapshot's."""
    cur.execute(
        "SELECT block_height, block_hash FROM block_log"
        " WHERE block_height = (SELECT MAX(block_height) FROM block_log)"
    )
    rows = cur.fetchall()
    if not rows:
        raise BackfillError("block_log is empty: nothing has been indexed")
    height = rows[0][0]
    if any(block_hash != snapshot.block_hash for _, block_hash in rows):
        raise BackfillError(
            f"the snapshot is of block {snapshot.block_hash}, but the indexer's last "
            f"block is {height} ({rows[0][1]}). Take a snapshot of that block with "
            f"dumptxoutset rollback={height}. If the hashes then still differ, the "
            "indexer is on a block that was reorganized away"
        )
    return height


class _CopyLines:
    """The snapshot's coins as a file in COPY's text format; adds up their value."""

    def __init__(self, snapshot):
        self.total_sat = 0
        self._lines = self._make_lines(snapshot)

    def _make_lines(self, snapshot):
        start = time.time()
        for n, coin in enumerate(snapshot.coins(), start=1):
            self.total_sat += coin.value_sat
            yield (
                f"\\\\x{coin.txid}\t{coin.vout}\t{coin.height}\t{coin.value_sat}"
                f"\t\\\\x{coin.script.hex()}\n"
            )
            if n % 10_000_000 == 0:
                print(
                    f"  {n:,} of {snapshot.coin_count:,} coins "
                    f"({time.time() - start:.0f}s)"
                )

    def read(self, size):
        chunk, length = [], 0
        for line in self._lines:
            chunk.append(line)
            length += len(line)
            if length >= size:
                break
        # COPY takes what it gets, so a chunk may be longer than size
        return "".join(chunk)


def load_snapshot(cur, snapshot):
    """Copy the snapshot into a temporary table and return its total."""
    cur.execute(
        "CREATE TEMP TABLE snapshot_coins (txid BYTEA, vout INTEGER, height INTEGER,"
        " value_sat BIGINT, script BYTEA) ON COMMIT DROP"
    )
    lines = _CopyLines(snapshot)
    cur.copy_expert("COPY snapshot_coins FROM STDIN", lines, size=1 << 20)
    cur.execute("ANALYZE snapshot_coins")
    return lines.total_sat


def utxo_totals(cur):
    """Return the value of the spendable and of the unspendable rows of utxos."""
    cur.execute(
        f"SELECT COALESCE(SUM(value_sat) FILTER (WHERE NOT {UNSPENDABLE_SQL}), 0)::bigint,"
        f" COALESCE(SUM(value_sat) FILTER (WHERE {UNSPENDABLE_SQL}), 0)::bigint"
        " FROM utxos"
    )
    return cur.fetchone()


def compare(cur):
    """Fill the temporary table coin_diff with every difference.

    snapshot_sat is NULL for a coin that is only in utxos, stored_sat for one
    that is only in the snapshot. One join, because each pass over utxos is slow.
    """
    cur.execute("SET LOCAL work_mem = '256MB'")
    cur.execute(f"""
        CREATE TEMP TABLE coin_diff ON COMMIT DROP AS
        SELECT
            COALESCE(u.txid, encode(s.txid, 'hex')) AS txid,
            COALESCE(u.vout, s.vout) AS vout,
            COALESCE(u.created_block, s.height) AS height,
            s.script,
            s.value_sat AS snapshot_sat,
            u.value_sat AS stored_sat
        FROM snapshot_coins s
        FULL JOIN (
            SELECT txid, vout, value_sat, created_block
            FROM utxos WHERE NOT {UNSPENDABLE_SQL}
        ) u ON s.txid = decode(u.txid, 'hex') AND s.vout = u.vout
        WHERE s.value_sat IS DISTINCT FROM u.value_sat
    """)
    cur.execute("ANALYZE coin_diff")
    cur.execute("""
        SELECT
            COUNT(*) FILTER (WHERE stored_sat IS NULL),
            COALESCE(SUM(snapshot_sat) FILTER (WHERE stored_sat IS NULL), 0)::bigint,
            COUNT(*) FILTER (WHERE snapshot_sat IS NULL),
            COALESCE(SUM(stored_sat) FILTER (WHERE snapshot_sat IS NULL), 0)::bigint,
            COUNT(snapshot_sat - stored_sat),
            COALESCE(SUM(snapshot_sat - stored_sat), 0)::bigint
        FROM coin_diff
    """)
    keys = ("missing", "missing_sat", "extra", "extra_sat", "wrong", "wrong_sat")
    return dict(zip(keys, cur.fetchone()))


def process_missing(cur, insert):
    """Go through the missing coins, as rows like the indexer's, and return their
    number and value per script type. Inserts them if insert is set."""
    by_type = defaultdict(lambda: [0, 0])
    with cur.connection.cursor("missing_coins") as missing:
        missing.itersize = BATCH
        missing.execute(
            "SELECT txid, vout, height, snapshot_sat, script FROM coin_diff"
            " WHERE stored_sat IS NULL"
        )
        while batch := missing.fetchmany(BATCH):
            rows = []
            for txid, vout, height, value_sat, script in batch:
                script = bytes(script)
                script_type = output_script_type(script.hex())
                by_type[script_type][0] += 1
                by_type[script_type][1] += value_sat
                # Timestamp 0 = unknown, as for the coins of read_utxo()
                rows.append(
                    (
                        txid,
                        vout,
                        script_address(script),
                        value_sat,
                        script.hex(),
                        script_type,
                        height,
                        0,
                    )
                )
            if insert:
                bulk_insert_utxos_copy(cur, rows)
    return by_type


def fix_existing(cur):
    cur.execute("""
        UPDATE utxos u SET value_sat = d.snapshot_sat
        FROM coin_diff d
        WHERE u.txid = d.txid AND u.vout = d.vout
          AND d.snapshot_sat IS NOT NULL AND d.stored_sat IS NOT NULL
    """)
    cur.execute("""
        DELETE FROM utxos u USING coin_diff d
        WHERE u.txid = d.txid AND u.vout = d.vout AND d.snapshot_sat IS NULL
    """)


def print_extra(cur):
    cur.execute(
        "SELECT txid, vout, height, stored_sat FROM coin_diff"
        " WHERE snapshot_sat IS NULL ORDER BY stored_sat DESC LIMIT %s",
        (SAMPLES,),
    )
    print("  largest of the coins that aren't in the snapshot:")
    for txid, vout, height, stored_sat in cur.fetchall():
        print(f"    {txid}:{vout} from block {height}, {btc(stored_sat)}")


def backfill(cur, snapshot, apply=False, fix=False):
    """Compare, print the result, and change utxos if apply is set.

    Returns how much more the spendable coins in utxos are worth than the
    snapshot, afterwards or, without apply, as it would be afterwards.
    """
    _lock_for_balance_rebuild(cur)
    height = check_same_block(cur, snapshot)
    print(f"Loading {snapshot.coin_count:,} coins of block {height}...")
    snapshot_sat = load_snapshot(cur, snapshot)

    print("Comparing with utxos...")
    stored_sat, unspendable_sat = utxo_totals(cur)
    diff = compare(cur)
    if (
        stored_sat + diff["missing_sat"] - diff["extra_sat"] + diff["wrong_sat"]
        != snapshot_sat
    ):
        raise BackfillError("the differences don't add up; nothing was changed")

    print(f"\nSnapshot total:             {btc(snapshot_sat)}")
    print(f"Spendable coins in utxos:   {btc(stored_sat)}")
    print(f"Unspendable, not compared:  {btc(unspendable_sat)}")
    print(f"Missing from utxos: {diff['missing']:,} coins, {btc(diff['missing_sat'])}")
    for script_type, (count, value) in sorted(process_missing(cur, apply).items()):
        print(f"  {script_type}: {count:,} coins, {btc(value)}")
    print(
        f"Wrong amount: {diff['wrong']:,} coins, {btc(diff['wrong_sat'])} "
        "too low in total"
    )
    print(f"Not in the snapshot: {diff['extra']:,} coins, {btc(diff['extra_sat'])}")
    if diff["extra"]:
        print_extra(cur)

    expected = stored_sat + diff["missing_sat"]
    if fix:
        expected = snapshot_sat
    if apply:
        if fix:
            fix_existing(cur)
        new_sat, new_unspendable = utxo_totals(cur)
        if (new_sat, new_unspendable) != (expected, unspendable_sat):
            raise BackfillError(
                f"rolled back: the spendable coins add up to {btc(new_sat)} "
                f"instead of {btc(expected)}"
            )
    return expected - snapshot_sat


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Compare utxos with a dumptxoutset file and add the missing coins."
    )
    parser.add_argument("snapshot", help="file written by dumptxoutset")
    parser.add_argument(
        "--apply", action="store_true", help="write to utxos (default: dry run)"
    )
    parser.add_argument(
        "--fix-existing",
        action="store_true",
        help="also correct wrong amounts and delete coins that aren't in the snapshot",
    )
    args = parser.parse_args(argv)

    try:
        with Snapshot(args.snapshot, config.NETWORK) as snapshot:
            # Its own name, so that the check for a running indexer doesn't find it
            db.init_pool(application_name="btcq-backfill")
            with db.get_db_cursor() as cur:
                excess = backfill(cur, snapshot, args.apply, args.fix_existing)
                if not args.apply:
                    cur.connection.rollback()
    except (OSError, SnapshotError, BackfillError, IndexerRunningError) as e:
        print(f"Fatal: {e}")
        return 1
    finally:
        db.shutdown_pool()

    verb = "match" if args.apply else "would match"
    if excess == 0:
        print(f"\nResult: the spendable coins {verb} the snapshot total exactly.")
    else:
        print(
            f"\nResult: the spendable coins {verb} the snapshot total except for "
            f"{btc(excess)}. --fix-existing corrects that too."
        )
    if args.apply:
        print(
            "Before starting the indexer again, recalculate the totals and balances:\n"
            "  IS_RECALC=1 python -m indexer.main\n"
            "  psql ... -f scripts/repair_balances.sql   (see README.md)"
        )
    else:
        print("Dry run: nothing was changed. Use --apply to write.")
    return 0 if excess == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
