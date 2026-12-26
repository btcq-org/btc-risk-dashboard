#!/usr/bin/env python3
"""Apply the API read-path indexes to an existing database, without blocking writes.

    python -m indexer.cmd.migrate_indexes [--dry-run] [--rebuild-invalid]
                                          [--maintenance-work-mem 2GB]

schema.sql only runs on a fresh database (schema_init() skips it once block_log
exists), so live deployments get index changes from this command instead. It is
meant to run while the indexer and the API keep running, and is safe to run any
number of times: finished steps are detected and skipped.

Indexes created
---------------
utxos_created_block_idx           utxos (created_block DESC)
    /latest/utxos (ORDER BY created_block DESC LIMIT n) and the per-block
    COUNT(DISTINCT address) in /stats/overview.
address_status_created_block_idx  address_status (created_block DESC)
    /latest/addresses (ORDER BY created_block DESC LIMIT n).
address_status_balance_idx        address_status (balance_sat DESC)
    /address/status without a script_type filter (ORDER BY balance_sat DESC).
address_status_type_balance_idx   address_status (script_pub_type, balance_sat DESC)
    /address/status?script_type=... and the capped count for that filter.
    Also serves any plain script_pub_type lookup.
address_status_reused_balance_idx address_status (reused, balance_sat DESC)
    /address/status?reused=... and its capped count. Without it a rare
    reused value (e.g. right after the address import, which marks every
    address reused=false) makes both the page and the count read the whole
    table: LIMIT only stops a scan once enough rows have matched.
address_status_type_reused_balance_idx
                                  address_status (script_pub_type, reused, balance_sat DESC)
    /address/status?script_type=...&reused=... and its capped count. A rare
    combination of two common values (e.g. reused Taproot addresses) would
    otherwise walk all rows of that script type, or all rows with that
    reused value, and filter.
utxos_spent_created_block_idx     utxos (created_block DESC) WHERE spent
    Lets the API check at startup, reading at most one entry, whether utxos
    still holds rows marked spent by the indexer before dedad9e (2025-11-11);
    it serves /latest/utxos?spent=true only on such a database. Block
    processing deletes spent outputs in every mode (IS_UTXO only selects
    bootstrapping from a UTXO dump), so on a database indexed since then the
    index is empty and free to maintain. Building it still reads all of utxos
    once.

Indexes dropped (only after their replacement exists and is valid)
------------------------------------------------------------------
address_status_address_idx        duplicate of the address_status primary key.
address_status_script_pub_type_idx
    covered by address_status_type_balance_idx (same leading column).

Stats
-----
stats.scanned_blocks is set to COUNT(*) FROM block_log, so /stats/overview no
longer counts block_log on every call. From then on the indexer increments it
in the same transaction as every block_log insert. The count runs under a SHARE
lock on block_log (it blocks the indexer's block_log inserts for about a second
on mainnet, never API reads), so a wrong value is corrected rather than kept.
The indexer only increments an existing counter; until it is seeded, the API
counts block_log itself.

Write cost
----------
Every index on utxos is maintained by the indexer's per-block COPY of new
outputs and DELETE of spent ones, so utxos_created_block_idx makes each block
write a little slower. The address_status indexes are maintained by the
per-block upserts; indexing balance_sat in particular means those balance
updates can no longer be HOT updates, so every upsert writes an entry into each
address_status index. Dropping the duplicate address index offsets part of it.

How it works
------------
CREATE/DROP INDEX CONCURRENTLY cannot run inside a transaction block, so this
uses its own autocommit connection (not db.get_db_cursor(), whose ``with conn``
opens a transaction) with statement_timeout = 0, because building an index on
utxos takes a long time. A concurrent build that fails or is interrupted leaves
an INVALID index behind (pg_index.indisvalid = false): Postgres maintains it on
every write but never uses it, and CREATE INDEX ... IF NOT EXISTS silently skips
it. Such indexes are reported, and --rebuild-invalid drops and recreates them. A
valid index that has one of these names but a different definition (table,
columns, order or predicate) is reported and left alone, and the index it would
replace is not dropped.
The exit status is non-zero if any index is still missing or invalid at the end.

block_log is a TimescaleDB hypertable (CONCURRENTLY is not supported there); it
already has block_log_height_idx and is not touched.
"""

import argparse
import logging
import re
import sys
import time

import psycopg2

from indexer import config

logger = logging.getLogger("migrate_indexes")

# The PRIMARY_KEY replacement means "the table's primary key on (address)".
PRIMARY_KEY = "primary key"

# Applied in this order. Each drop comes right after the index that replaces it
# and is skipped unless that replacement is valid. The address_status builds
# take about a minute each on mainnet, the utxos build tens of minutes (two
# full passes over a ~65 GB table), so utxos goes last.
STEPS = [
    ("drop", "address_status_address_idx", "address_status", PRIMARY_KEY),
    (
        "create",
        "address_status_created_block_idx",
        "address_status",
        "(created_block DESC)",
    ),
    ("create", "address_status_balance_idx", "address_status", "(balance_sat DESC)"),
    (
        "create",
        "address_status_type_balance_idx",
        "address_status",
        "(script_pub_type, balance_sat DESC)",
    ),
    (
        "drop",
        "address_status_script_pub_type_idx",
        "address_status",
        "address_status_type_balance_idx",
    ),
    (
        "create",
        "address_status_reused_balance_idx",
        "address_status",
        "(reused, balance_sat DESC)",
    ),
    (
        "create",
        "address_status_type_reused_balance_idx",
        "address_status",
        "(script_pub_type, reused, balance_sat DESC)",
    ),
    ("create", "utxos_created_block_idx", "utxos", "(created_block DESC)"),
    (
        "create",
        "utxos_spent_created_block_idx",
        "utxos",
        "(created_block DESC) WHERE spent",
    ),
]

# Tables whose leftover INVALID indexes (from any failed concurrent build, ours
# or not) are reported.
CHECKED_TABLES = ("utxos", "address_status")

SEED_LOCK_TIMEOUT = "60s"


def connect(application_name="btcq-migrate-indexes"):
    conn = psycopg2.connect(
        host=config.DB_HOST,
        port=config.DB_PORT,
        dbname=config.DB_NAME,
        user=config.DB_USER,
        password=config.DB_PASS,
        connect_timeout=config.DB_CONNECT_TIMEOUT,
        application_name=application_name,
        # An index build on utxos can run for tens of minutes with no traffic on the
        # socket; keepalives stop NAT/firewalls from dropping it.
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=3,
    )
    conn.autocommit = True
    return conn


def index_info(cur, name):
    """Return None if the index doesn't exist, else a dict describing it."""
    cur.execute(
        """
        SELECT i.indisvalid, i.indisready, pg_get_indexdef(c.oid),
               pg_size_pretty(pg_relation_size(c.oid)),
               (SELECT p.pid FROM pg_stat_progress_create_index p
                WHERE p.index_relid = c.oid LIMIT 1)
        FROM pg_class c
        JOIN pg_index i ON i.indexrelid = c.oid
        WHERE c.oid = to_regclass(%s)
        """,
        (name,),
    )
    row = cur.fetchone()
    if row is None:
        return None
    # building_pid: a concurrent build still in progress (by this tool in
    # another terminal, or by the indexer after catch-up). Such an index is
    # not valid yet, but it isn't a failed build either.
    return {
        "valid": row[0],
        "ready": row[1],
        "def": row[2],
        "size": row[3],
        "building_pid": row[4],
    }


def primary_key_on_address_is_valid(cur, table):
    cur.execute(
        """
        SELECT i.indisvalid
        FROM pg_index i
        JOIN pg_attribute a
          ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
        WHERE i.indrelid = to_regclass(%s)
          AND i.indisprimary
          AND i.indnatts = 1
          AND a.attname = 'address'
        """,
        (table,),
    )
    row = cur.fetchone()
    return bool(row and row[0])


def invalid_indexes(cur, tables):
    cur.execute(
        """
        SELECT c.relname, t.relname
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_class t ON t.oid = i.indrelid
        WHERE NOT i.indisvalid
          AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_create_index p
                          WHERE p.index_relid = i.indexrelid)
          AND t.oid = ANY (ARRAY(SELECT to_regclass(x) FROM unnest(%s::text[]) x))
        ORDER BY 1
        """,
        (list(tables),),
    )
    return cur.fetchall()


def timed(cur, label, sql, params=None):
    logger.info("%s ...", label)
    start = time.monotonic()
    cur.execute(sql, params)
    logger.info("%s: done in %.1fs", label, time.monotonic() - start)


_INDEXDEF_RE = re.compile(r"^CREATE INDEX \S+ ON (?:\S+\.)?(\S+) USING btree (.+)$")


def definition_matches(indexdef, table, columns):
    """True if pg_get_indexdef() output is a plain btree index on ``table``
    with exactly ``columns`` (column list plus any WHERE predicate, written
    the way pg_get_indexdef prints it). A UNIQUE index, another table, other
    columns, ordering or predicate don't match."""
    m = _INDEXDEF_RE.match(indexdef)
    return bool(m) and m.group(1) == table and m.group(2) == columns


def ensure_index(cur, name, table, columns, rebuild_invalid, dry_run):
    """Create the index if missing. Returns True only if it exists, is valid
    and has the expected definition, so redundant indexes are never dropped in
    favour of an index that merely has the right name."""
    info = index_info(cur, name)
    if info is not None and info["valid"]:
        if not definition_matches(info["def"], table, columns):
            logger.error(
                "%s: exists but is not the expected index on %s %s: %s. Left "
                "untouched; drop or rename it, then rerun",
                name,
                table,
                columns,
                info["def"],
            )
            return False
        logger.info("%s: already exists and is valid (%s)", name, info["size"])
        return True
    if info is not None and info["building_pid"] is not None:
        logger.warning(
            "%s: still being built by another session (pid %s); rerun once it "
            "has finished",
            name,
            info["building_pid"],
        )
        return False
    if info is not None:
        logger.warning(
            "%s: exists but is INVALID (left by a failed or interrupted "
            "CREATE INDEX CONCURRENTLY; Postgres keeps updating it but never "
            "uses it): %s",
            name,
            info["def"],
        )
        if not rebuild_invalid:
            logger.warning("%s: rerun with --rebuild-invalid to rebuild it", name)
            return False
        if dry_run:
            logger.info("%s: would drop and rebuild (dry run)", name)
            return False
        timed(cur, f"{name}: drop invalid index", f"DROP INDEX CONCURRENTLY {name}")
    elif dry_run:
        logger.info(
            "%s: missing, would create on %s %s (dry run)", name, table, columns
        )
        return False

    try:
        timed(
            cur,
            f"{name}: CREATE INDEX CONCURRENTLY on {table} {columns}",
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {table} {columns}",
        )
    except psycopg2.Error as e:
        logger.error("%s: build failed: %s", name, str(e).strip())
    info = index_info(cur, name)
    if info is None or not info["valid"]:
        logger.error(
            "%s: not valid after build; rerun with --rebuild-invalid",
            name,
        )
        return False
    if not definition_matches(info["def"], table, columns):
        logger.error("%s: unexpected definition after build: %s", name, info["def"])
        return False
    logger.info("%s: valid (%s)", name, info["size"])
    return True


def drop_redundant_index(cur, name, table, replacement, valid, dry_run):
    info = index_info(cur, name)
    if info is None:
        logger.info("%s: already dropped", name)
        return
    if replacement == PRIMARY_KEY:
        ok = primary_key_on_address_is_valid(cur, table)
        what = f"the primary key of {table} on (address)"
    else:
        ok = valid.get(replacement, False)
        what = replacement
    if not ok:
        logger.warning("%s: kept, because %s is missing or not valid", name, what)
        return
    if dry_run:
        logger.info("%s: would drop, covered by %s (dry run)", name, what)
        return
    timed(
        cur,
        f"{name}: DROP INDEX CONCURRENTLY (covered by {what})",
        f"DROP INDEX CONCURRENTLY IF EXISTS {name}",
    )


def seed_scanned_blocks(conn, dry_run):
    """Set stats.scanned_blocks to the exact number of block_log rows.

    The SHARE lock waits for any in-flight indexer transaction (which inserts
    into block_log and increments the counter together) and blocks new
    block_log inserts until the count is written, so the stored value and the
    table can't drift apart while we count. A dry run takes no lock: it only
    reports, so it must not hold up the indexer (its comparison may then be
    off by a block that commits mid-count).
    """
    start = time.monotonic()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            if not dry_run:
                cur.execute(f"SET LOCAL lock_timeout = '{SEED_LOCK_TIMEOUT}'")
                cur.execute("LOCK TABLE block_log IN SHARE MODE")
            cur.execute("SELECT COUNT(*) FROM block_log")
            actual = cur.fetchone()[0]
            cur.execute("SELECT value FROM stats WHERE key = 'scanned_blocks'")
            row = cur.fetchone()
            stored = row[0] if row else None
            if stored == actual:
                logger.info("stats.scanned_blocks: already correct (%d)", actual)
            elif dry_run:
                logger.info(
                    "stats.scanned_blocks: would set %s -> %d (dry run)",
                    stored,
                    actual,
                )
            else:
                cur.execute(
                    """
                    INSERT INTO stats (key, value)
                    VALUES ('scanned_blocks', %s)
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                    """,
                    (actual,),
                )
                if stored is None:
                    logger.info("stats.scanned_blocks: seeded with %d", actual)
                else:
                    logger.warning(
                        "stats.scanned_blocks: corrected %d -> %d", stored, actual
                    )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True
    logger.info("stats.scanned_blocks: done in %.1fs", time.monotonic() - start)


def run(conn, rebuild_invalid=False, dry_run=False, maintenance_work_mem=None):
    """Apply every step. Returns True if all indexes exist and are valid."""
    total_start = time.monotonic()
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = 0")
        if maintenance_work_mem:
            cur.execute("SET maintenance_work_mem = %s", (maintenance_work_mem,))

        leftovers = invalid_indexes(cur, CHECKED_TABLES)
        for idx, table in leftovers:
            logger.warning("INVALID index found on %s: %s", table, idx)

    seed_scanned_blocks(conn, dry_run)

    valid = {}
    with conn.cursor() as cur:
        for action, name, table, arg in STEPS:
            if action == "create":
                valid[name] = ensure_index(
                    cur, name, table, arg, rebuild_invalid, dry_run
                )
            else:
                drop_redundant_index(cur, name, table, arg, valid, dry_run)

        remaining = invalid_indexes(cur, CHECKED_TABLES)
        for idx, table in remaining:
            logger.warning("still INVALID on %s: %s", table, idx)

    ok = all(valid.values()) and not remaining
    logger.info(
        "finished in %.1fs: %s",
        time.monotonic() - total_start,
        "all indexes valid" if ok else "some indexes missing or INVALID",
    )
    return ok


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Create the API read-path indexes concurrently on a live database."
    )
    parser.add_argument(
        "--rebuild-invalid",
        action="store_true",
        help="drop and recreate any of our indexes left INVALID by a failed build",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report what would change without changing anything",
    )
    parser.add_argument(
        "--maintenance-work-mem",
        metavar="SIZE",
        help="maintenance_work_mem for the index builds, e.g. 2GB (faster sorts)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    conn = connect()
    try:
        ok = run(conn, args.rebuild_invalid, args.dry_run, args.maintenance_work_mem)
    except KeyboardInterrupt:
        # The server would otherwise keep building until it next writes to the
        # socket. An interrupted concurrent build leaves an INVALID index.
        logger.error("interrupted; cancelling the running statement")
        conn.cancel()
        logger.error("rerun with --rebuild-invalid to clean up any INVALID index")
        return 130
    finally:
        conn.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
