import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import Optional

import psycopg2
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from psycopg2.extras import RealDictCursor

from . import cache, config, db
from .cache import CacheHeadersMiddleware, cached, normalize_q
from .ratelimit import RateLimitMiddleware
from .utils import key_hash_addresses

logger = logging.getLogger(__name__)

# Session settings for API connections: every statement is cancelled server-side
# after API_STATEMENT_TIMEOUT_MS, sessions stuck idle in a transaction are
# killed, and the API can never write. Only the API pool gets these; the
# indexer creates its own pool without them.
API_DB_OPTIONS = (
    f"-c statement_timeout={config.API_STATEMENT_TIMEOUT_MS}"
    f" -c idle_in_transaction_session_timeout={config.API_IDLE_TX_TIMEOUT_MS}"
    " -c default_transaction_read_only=on"
)
API_POOL_SETTINGS = dict(
    minconn=config.API_DB_POOL_MIN,
    maxconn=config.API_DB_POOL_MAX,
    timeout=config.API_DB_POOL_TIMEOUT,
    options=API_DB_OPTIONS,
    application_name="btcq-api",
)

# Configure (without connecting) as soon as the API is imported, so that even a
# pool created lazily by get_db_cursor() -- e.g. with `uvicorn --lifespan off`
# or when mounted under an app that doesn't forward lifespan events -- gets the
# API settings rather than the indexer's read-write, no-timeout defaults.
db.configure(**API_POOL_SETTINGS)

# Fail at startup on limits that would make every affected request fail
# (a negative cap becomes LIMIT -1, which Postgres rejects) or report nothing.
for _name in ("API_COUNT_CAP", "API_UTXO_COUNT_CAP", "API_UTXO_SUM_CAP"):
    if getattr(config, _name) < 1:
        raise ValueError(f"{_name} must be at least 1, got {getattr(config, _name)}")
if config.API_MAX_OFFSET < 0:
    raise ValueError(f"API_MAX_OFFSET must be >= 0, got {config.API_MAX_OFFSET}")

# Script types whose output script holds the public key itself (P2PK: the key;
# P2MS: every key; P2TR: the tweaked key), so the key is on-chain from the
# moment the output exists, whether or not the address has ever spent.
KEY_IN_OUTPUT_SCRIPT_TYPES = ("P2PK", "P2MS", "P2TR")
# Script types whose spend reveals the public key (in the scriptSig or the
# witness). Spending P2SH or P2WSH reveals a script, which need not contain a
# key, so a spend of those doesn't establish exposure.
KEY_ON_SPEND_SCRIPT_TYPES = frozenset({"P2PK", "P2PKH", "P2WPKH", "P2MS", "P2TR"})

# Facts about the database that decide what /address and /latest/utxos can
# claim, read by refresh_db_facts() at startup and then at most every
# DB_FACTS_REFRESH_SECONDS. None = not known; every reader treats None as the
# cautious answer.
#
# SPENT_ROWS: utxos holds rows marked spent. The indexer has deleted spent
#   outputs since dedad9e (2025-11-11); before that it marked them spent =
#   true, so a database indexed earlier may still hold such rows. Until this
#   is known to be False, spent rows are filtered out of values and counts
#   (and read as evidence of spending). Probed until known; the current
#   indexer never marks a row spent, so a False stays False.
# HISTORY_COMPLETE: every block from genesis to the tip is indexed. Not so
#   after a bootstrap from a UTXO dump (IS_UTXO, read_utxo()): no spend
#   before the dump is recorded, so address_status.reused is FALSE for every
#   imported address, and balance_sat misses the imported outputs of any
#   address whose row a later block created before indexer/address.py ran.
#   Not so either when catch-up skipped a block it couldn't read (#11): a
#   spend in the gap is missing. Only when this is True is reused=false
#   taken as "never spent", or balance_sat as an exact total. A gap can
#   appear at any time, so it is re-probed on every refresh.
SPENT_ROWS: Optional[bool] = None
HISTORY_COMPLETE: Optional[bool] = None
DB_FACTS_REFRESH_SECONDS = 60.0
_db_facts_lock = threading.Lock()
_db_facts_checked_at = float("-inf")


def probe_spent_rows() -> Optional[bool]:
    """Whether utxos holds any row marked spent; None if it can't tell cheaply.

    Only checked through utxos_spent_created_block_idx, which holds exactly
    those rows, so the check reads at most one index entry. Without a valid
    index the same query would read the whole of utxos when there are none,
    so it isn't run.
    """
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT EXISTS (
                SELECT 1 FROM pg_index
                WHERE indexrelid = to_regclass('utxos_spent_created_block_idx')
                  AND indisvalid
            ) AS has_index
        """)
        if not cur.fetchone()["has_index"]:
            logger.warning(
                "utxos_spent_created_block_idx is missing or invalid, so this"
                " worker can't confirm that utxos holds no rows marked spent and"
                " filters them out (run `python -m indexer.cmd.migrate_indexes`)"
            )
            return None
        # Same order as the index, so the plan is a one-entry index scan.
        cur.execute(
            "SELECT 1 AS present FROM utxos WHERE spent"
            " ORDER BY created_block DESC LIMIT 1"
        )
        return cur.fetchone() is not None


def probe_history_complete() -> Optional[bool]:
    """Whether block_log covers every height from genesis to the tip, once.

    - From genesis, the lowest indexed height is 1 (or 0).
    - read_utxo() records a dump as a block_log row with block_timestamp 0.
    - No gaps: stats.scanned_blocks, which the indexer increments in the same
      transaction as every block_log insert, equals the span of heights. A
      skipped block makes it smaller; a block logged twice makes it larger
      (counted as incomplete too, to be safe).

    None when it can't tell: block_log is empty, or the counter doesn't exist
    yet (`python -m indexer.cmd.migrate_indexes` seeds it). Every read is
    cheap and in one snapshot: the two heights are top-1 reads per chunk on
    block_log_height_idx, the counter is one row, and block_timestamp is the
    hypertable's time dimension, so only a chunk holding timestamp 0 is read.
    """
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT
                (SELECT block_height FROM block_log
                 ORDER BY block_height ASC LIMIT 1) AS first_height,
                (SELECT block_height FROM block_log
                 ORDER BY block_height DESC LIMIT 1) AS last_height,
                (SELECT value FROM stats WHERE key = 'scanned_blocks')
                    AS scanned_blocks,
                EXISTS (SELECT 1 FROM block_log WHERE block_timestamp = 0)
                    AS dump_marker
        """)
        row = cur.fetchone()
    if row is None or row["first_height"] is None:
        return None
    if row["first_height"] > 1 or row["dump_marker"]:
        return False
    if row["scanned_blocks"] is None:
        return None
    span = row["last_height"] - row["first_height"] + 1
    return int(row["scanned_blocks"]) == span


def refresh_db_facts(force: bool = False) -> None:
    """Probe SPENT_ROWS (until known) and HISTORY_COMPLETE (always).

    Runs at most every DB_FACTS_REFRESH_SECONDS (``force`` skips the wait),
    in one thread at a time; others go on with the facts as they are. A
    failed probe leaves its fact unknown.
    """
    global SPENT_ROWS, HISTORY_COMPLETE, _db_facts_checked_at
    now = time.monotonic()
    if not force and now - _db_facts_checked_at < DB_FACTS_REFRESH_SECONDS:
        return
    if not _db_facts_lock.acquire(blocking=False):
        return  # another thread is probing
    try:
        _db_facts_checked_at = now
        if SPENT_ROWS is None:
            try:
                SPENT_ROWS = probe_spent_rows()
            except Exception:
                logger.warning(
                    "could not check utxos for rows marked spent", exc_info=True
                )
            if SPENT_ROWS:
                logger.warning(
                    "utxos holds rows marked spent (indexed before spent outputs"
                    " were deleted): /address and /latest/utxos filter them out"
                )
        before = HISTORY_COMPLETE
        try:
            HISTORY_COMPLETE = probe_history_complete()
        except Exception:
            HISTORY_COMPLETE = None
            logger.warning("could not check block_log coverage", exc_info=True)
        if HISTORY_COMPLETE is not True and before is not HISTORY_COMPLETE:
            logger.info(
                "block_log does not provably cover every block from genesis"
                " (UTXO dump bootstrap, skipped blocks, or no scanned_blocks"
                " counter): /address treats reused=false and balance_sat as"
                " incomplete"
            )
    finally:
        _db_facts_lock.release()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Concurrency limit: the endpoints are sync, so Starlette runs them on the
    # anyio thread pool (40 threads by default). We deliberately leave that
    # limit alone and let the pool's BoundedSemaphore (API_DB_POOL_MAX slots)
    # do the limiting: threads past the pool size wait at most
    # API_DB_POOL_TIMEOUT seconds and then get a fast 503 + Retry-After.
    # Lowering the anyio limiter instead would queue excess requests in the
    # event loop with no timeout at all (unbounded latency instead of load
    # shedding), and that limiter is shared by all sync code in the process.
    db.init_pool(**API_POOL_SETTINGS)
    refresh_db_facts(force=True)
    try:
        yield
    finally:
        logger.info("cache stats at shutdown: %s", cache.all_stats())
        db.shutdown_pool()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(db.PoolTimeout)
async def pool_timeout_handler(request: Request, exc: db.PoolTimeout):
    return JSONResponse(
        status_code=503,
        content={"detail": "server busy"},
        headers={"Retry-After": "1"},
    )


# QueryCanceledError is the base of psycopg2.errors.QueryCanceled (raised when
# statement_timeout fires). Starlette picks the most specific handler by MRO,
# so this wins over the OperationalError handler below.
@app.exception_handler(psycopg2.extensions.QueryCanceledError)
async def query_canceled_handler(request: Request, exc: Exception):
    logger.warning("query timed out on %s: %s", request.url.path, exc)
    return JSONResponse(status_code=504, content={"detail": "query timed out"})


# OperationalError: database unreachable, connection dropped, server restart.
# InterfaceError: the connection was already closed. Both are transient from the
# client's point of view; the broken connection has already been discarded.
@app.exception_handler(psycopg2.OperationalError)
@app.exception_handler(psycopg2.InterfaceError)
async def db_unavailable_handler(request: Request, exc: Exception):
    logger.error("database unavailable on %s: %s", request.url.path, exc)
    return JSONResponse(
        status_code=503,
        content={"detail": "database unavailable"},
        headers={"Retry-After": "1"},
    )


class UnhandledErrorMiddleware:
    """Turn any other exception into a logged, generic 500.

    This is not an ``@app.exception_handler(Exception)``: Starlette runs that
    handler in ServerErrorMiddleware, outside CORSMiddleware, so the 500 would
    have no CORS headers (browsers report an opaque network error), and it
    re-raises afterwards, so every error would be logged twice. This middleware
    is added before CORSMiddleware, which therefore wraps it.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        response_started = False

        async def send_wrapper(message):
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except Exception:
            if response_started:
                raise  # too late to send a 500; let the server handle it
            logger.exception("unhandled error on %s", scope.get("path"))
            response = JSONResponse(
                status_code=500, content={"detail": "internal server error"}
            )
            await response(scope, receive, send)


# Middleware added later wraps middleware added earlier. Outermost first:
#   GZip -> CORS -> RateLimit -> CacheHeaders -> UnhandledError -> routes
# CORS is outside everything that can produce a response (429s, 500s, DB
# errors), so every response gets CORS headers. RateLimit runs before routing
# and therefore before the response cache: cached endpoints can't be used to
# get around it. CacheHeaders is outside UnhandledError so it also marks the
# generic 500 as no-store.
app.add_middleware(UnhandledErrorMiddleware)
app.add_middleware(CacheHeadersMiddleware)
app.add_middleware(RateLimitMiddleware)
app.add_middleware(
    CORSMiddleware,
    # API_CORS_ORIGINS: "*" (default) or a list of origins, which are echoed
    # back only when they match. No credentials: the API uses no cookies or
    # auth, and "*" with credentials would make Starlette echo any Origin
    # with Access-Control-Allow-Credentials: true.
    allow_origins=config.API_CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "OPTIONS"],
    # Only non-safelisted request header the API reads: If-None-Match, for
    # ETag revalidation (CacheHeadersMiddleware answers a match with a 304).
    allow_headers=["If-None-Match"],
)
app.add_middleware(GZipMiddleware, minimum_size=1024)


@app.get("/internal/cache-stats", include_in_schema=False)
def internal_cache_stats():
    """Per-cache hit/miss/stale/eviction counters for this worker process.
    Only served when API_DEBUG_ENDPOINTS=1; otherwise it's a plain 404."""
    if not config.API_DEBUG_ENDPOINTS:
        raise HTTPException(status_code=404, detail="Not Found")
    return JSONResponse(
        {"pid": os.getpid(), "enabled": config.API_CACHE_ENABLED, **cache.all_stats()},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/stats/overview")
@cached("stats")
def stats_overview():
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        # Get all stats from stats table
        cur.execute("SELECT key, value FROM stats")
        stats_rows = cur.fetchall()

        # Initialize stats dictionary
        stats_dict = {}
        for row in stats_rows:
            stats_dict[row["key"]] = int(row["value"])

        # Get total_utxo count
        utxo_count = stats_dict.get("total_utxo", 0)

        # Get all script type counts
        script_type_counts = {}
        script_types = [
            "P2TR",
            "P2WPKH",
            "P2PKH",
            "P2SH",
            "P2MS",
            "P2WSH",
            "P2PK",
            "P2PR",
            "unknown",
            "Bech32",
        ]
        for script_type in script_types:
            key = f"{script_type}_count"
            if key in stats_dict:
                script_type_counts[script_type] = stats_dict[key]

        # Latest block and block count in one statement, so both come from
        # the same snapshot (under READ COMMITTED each statement gets its own,
        # and a catch-up chunk committing in between would pair a new height
        # with an old count). The latest block walks block_log_height_idx.
        # The count is stats.scanned_blocks, which the indexer increments in
        # the same transaction as every block_log insert; until it exists
        # (schema.sql or `python -m indexer.cmd.migrate_indexes` creates it)
        # COALESCE falls back to counting block_log. That subquery is an
        # InitPlan, only run when the counter is NULL.
        cur.execute("""
            WITH latest_block_info AS (
                SELECT block_height, block_hash, scanned_at
                FROM block_log
                ORDER BY block_height DESC, scanned_at DESC
                LIMIT 1
            )
            SELECT
                COALESCE(
                    (SELECT value FROM stats WHERE key = 'scanned_blocks'),
                    (SELECT COUNT(*)::bigint FROM block_log)
                ) AS scanned_blocks,
                (SELECT block_height FROM latest_block_info) AS latest_block_height,
                (SELECT block_hash FROM latest_block_info) AS latest_block_hash,
                (SELECT scanned_at FROM latest_block_info) AS latest_block_scanned_at
        """)
        block_stats_row = cur.fetchone()
        if block_stats_row and block_stats_row["latest_block_height"] is not None:
            scanned_blocks = int(block_stats_row["scanned_blocks"])
            latest_block = {
                "height": int(block_stats_row["latest_block_height"]),
                "hash": block_stats_row["latest_block_hash"],
                "scanned_at": str(block_stats_row["latest_block_scanned_at"]),
            }
            latest_block_height = int(block_stats_row["latest_block_height"])
        else:
            scanned_blocks = 0
            latest_block = None
            latest_block_height = None

        # Distinct addresses created in the latest block: an index range scan
        # on utxos_created_block_idx (one block's outputs).
        if latest_block_height is not None:
            cur.execute(
                """
                SELECT COUNT(DISTINCT address)::bigint AS address_count
                FROM utxos
                WHERE address IS NOT NULL
                  AND address <> ''
                  AND created_block = %s
            """,
                (latest_block_height,),
            )
            address_row = cur.fetchone()
            address_count = (
                int(address_row["address_count"])
                if address_row and address_row["address_count"]
                else 0
            )
        else:
            address_count = 0

        return {
            "utxo_count": utxo_count,
            "address_count": address_count,
            "script_type_counts": script_type_counts,
            "scanned_blocks": scanned_blocks,
            "latest_block": latest_block,
        }


@app.get("/stats/supply")
@cached("stats")
def stats_supply():
    """Return total supply and balance_sat for each script type from the stats table."""
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        # Get all stats from stats table
        cur.execute("SELECT key, value FROM stats")
        stats_rows = cur.fetchall()

        # Initialize stats dictionary
        stats_dict = {}
        for row in stats_rows:
            stats_dict[row["key"]] = int(row["value"])

        # Get total supply (total_balance_sat)
        total_supply_sat = stats_dict.get("total_balance_sat", 0)

        # Get all script type balances (keys ending with _balance_sat, excluding total_balance_sat)
        script_type_balances = {}
        for key, value in stats_dict.items():
            if key.endswith("_balance_sat") and key != "total_balance_sat":
                # Extract script type by removing "_balance_sat" suffix
                script_type = key[:-12]  # Remove "_balance_sat" (13 characters)
                script_type_balances[script_type] = value

        return {
            "total_supply_sat": total_supply_sat,
            "script_type_balances": script_type_balances,
        }


@app.get("/address/status")
@cached("address_status")
def address_status_list(
    script_type: Optional[str] = Query(None, description="Filter by script_pub_type"),
    reused: Optional[bool] = Query(None, description="Filter by reused flag"),
    address: Optional[str] = Query(None, description="Exact address to fetch"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Return address_status rows with optional filtering, by balance (largest first).

    ``total`` is exact only when ``total_is_estimate`` is false:
      - no filters: the planner's row estimate for the table (pg_class.reltuples,
        refreshed by autovacuum/ANALYZE);
      - filters: the number of matching rows, counted up to API_COUNT_CAP; at
        the cap, ``total`` is a lower bound;
      - exact ``address``: 0 or 1, always exact.
    """
    if offset > config.API_MAX_OFFSET:
        raise HTTPException(
            status_code=400,
            detail=(
                f"offset must be at most {config.API_MAX_OFFSET}; narrow the "
                "results with script_type, reused or address instead of paging "
                "further"
            ),
        )

    where_clauses = []
    params = []
    if address:
        where_clauses.append("address = %s")
        params.append(address)
    if script_type:
        where_clauses.append("script_pub_type = %s")
        params.append(script_type)
    if reused is not None:
        where_clauses.append("reused = %s")
        params.append(reused)
    where_sql = ""
    if where_clauses:
        where_sql = " WHERE " + " AND ".join(where_clauses)

    # Each filter has an index in balance_sat DESC order, so the page and the
    # capped count stop after about offset + limit (or cap) matching entries,
    # however rare the filtered value is: no filter -> address_status_balance_idx,
    # script_type -> address_status_type_balance_idx, reused ->
    # address_status_reused_balance_idx, both ->
    # address_status_type_reused_balance_idx.
    select_sql = f"""
        SELECT
            address,
            script_pub_type,
            reused,
            created_block,
            created_block_timestamp,
            balance_sat
        FROM address_status
        {where_sql}
    """

    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        if address:
            # Primary-key lookup: at most one row, which gives the exact total.
            cur.execute(select_sql, params)
            matches = cur.fetchall()
            total = len(matches)
            total_is_estimate = False
            rows = matches[offset : offset + limit]
        else:
            cur.execute(
                select_sql + " ORDER BY balance_sat DESC LIMIT %s OFFSET %s",
                params + [limit, offset],
            )
            rows = cur.fetchall()

            estimate = None
            if not where_clauses:
                cur.execute(
                    "SELECT reltuples::bigint AS estimate FROM pg_class"
                    " WHERE oid = 'address_status'::regclass"
                )
                row = cur.fetchone()
                # reltuples is -1 until the table is first vacuumed/analyzed.
                if row is not None and row["estimate"] >= 0:
                    estimate = int(row["estimate"])
            if estimate is not None:
                total = estimate
                total_is_estimate = True
            else:
                cap = config.API_COUNT_CAP
                cur.execute(
                    "SELECT COUNT(*)::bigint AS total FROM"
                    f" (SELECT 1 FROM address_status{where_sql} LIMIT %s) t",
                    params + [cap],
                )
                total = int(cur.fetchone()["total"])
                total_is_estimate = total >= cap

    return {
        "total": total,
        "total_is_estimate": total_is_estimate,
        "limit": limit,
        "offset": offset,
        "results": rows,
    }


@app.get("/address/stats")
@cached("stats")
def address_stats():
    """Return aggregated address stats from address_stats table."""
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT 
                script_pub_type,
                reused_count,
                count,
                reused_sat,
                total_sat
            FROM address_stats
            ORDER BY script_pub_type
        """)
        rows = cur.fetchall()

    return {"results": rows}


@app.get("/search")
# An empty result is cached only for API_CACHE_TTL_NEGATIVE seconds.
@cached("lookup", normalize=normalize_q, is_not_found=lambda r: not r["results"])
def search(q: str = Query(..., min_length=1)):
    results = []
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        # Search for address: primary-key lookup on address_status.
        cur.execute(
            """
            SELECT
                address,
                script_pub_type,
                reused,
                created_block,
                created_block_timestamp,
                balance_sat
            FROM address_status
            WHERE address = %s
        """,
            (q,),
        )
        address_rows = cur.fetchall()
        if address_rows:
            # Risk-score inputs, read live in one statement (only when an
            # address matched; txid searches don't need them):
            #   newest_block: latest indexed height, a top-1 read on
            #     block_log_height_idx.
            #   max_balance_sat: largest current balance, a top-1 read on
            #     address_status_balance_idx. Never NULL here: the address
            #     just matched a row of address_status, and rows are never
            #     deleted. address_global_stats is not read: only the separate
            #     indexer/address.py job writes it (stale while the indexer
            #     syncs) and creates it (missing until that job has run).
            cur.execute("""
                SELECT
                    (SELECT block_height FROM block_log
                     ORDER BY block_height DESC LIMIT 1) AS newest_block,
                    (SELECT balance_sat FROM address_status
                     ORDER BY balance_sat DESC LIMIT 1) AS max_balance_sat
            """)
            risk_inputs = cur.fetchone() or {}
            newest_block = risk_inputs.get("newest_block") or 0
            max_balance_sat = risk_inputs.get("max_balance_sat") or 0

        for row in address_rows:
            row["source"] = "address_status"

            # UTXO count, counted up to API_UTXO_COUNT_CAP on utxos_address_idx
            # (some addresses have millions of outputs). At the cap,
            # utxo_count is a lower bound.
            cap = config.API_UTXO_COUNT_CAP
            cur.execute(
                """
                SELECT COUNT(*)::bigint AS utxo_count
                FROM (SELECT 1 FROM utxos WHERE address = %s LIMIT %s) t
            """,
                (q, cap),
            )
            row["utxo_count"] = int(cur.fetchone()["utxo_count"])
            row["utxo_count_capped"] = row["utxo_count"] >= cap

            # Calculate address risk score
            address_balance = row["balance_sat"] or 0
            address_block = row["created_block"] or 0

            # Balance score: biggest address = 10
            if max_balance_sat > 0:
                balance_score = min(10.0, (address_balance / max_balance_sat) * 10.0)
            else:
                balance_score = 0.0

            # Age score: based on address block relative to the latest indexed
            # block. Formula: (1 - address_block / newest_block) * 10.
            # 0 when nothing has been indexed yet.
            if newest_block > 0:
                age_score = (1 - (address_block / newest_block)) * 10.0
                age_score = max(0.0, min(10.0, age_score))  # Clamp to 0..10
            else:
                age_score = 0.0

            # Combined risk score: average of balance and age (0-10)
            risk_score = (balance_score + age_score) / 2.0
            risk_score = max(0.0, min(10.0, risk_score))  # Clamp between 0 and 10

            row["balance_risk_score"] = round(balance_score, 2)
            row["age_risk_score"] = round(age_score, 2)
            row["risk_score"] = round(risk_score, 2)
            results.append(row)

        # Search utxos for txid (as created transaction) - uses PRIMARY KEY index on (txid, vout)
        # This query uses the primary key index efficiently
        cur.execute(
            """
            SELECT * 
            FROM utxos 
            WHERE txid = %s
            ORDER BY vout ASC
        """,
            (q,),
        )
        for row in cur.fetchall():
            row["source"] = "utxos"
            results.append(row)

    return {"results": results}


@app.get("/latest/utxos")
@cached("latest")
def latest_utxos(
    limit: int = Query(20, ge=1, le=100),
    spent: bool = Query(
        None,
        description="Filter by spent status (true for spent, false for unspent, null for all)",
    ),
):
    """Return the most recent UTXOs created.
    Ordered by created_block (most recently created first), then txid, vout.
    Walks utxos_created_block_idx backwards from the newest block.

    ``spent``: the indexer deletes spent outputs from utxos in every mode
    (IS_UTXO only selects bootstrapping from a UTXO dump), so once this worker
    has confirmed that no row is marked spent (SPENT_ROWS is False),
    spent=true is answered with [] without a query and spent=false is the
    same as no filter. Until then (an older database may still hold rows the
    pre-2025-11 indexer marked spent) both filter: spent=true walks
    utxos_spent_created_block_idx, spent=false skips the spent rows.
    """
    refresh_db_facts()
    where_sql = ""
    if SPENT_ROWS is not False:
        if spent is not None:
            where_sql = "WHERE spent" if spent else "WHERE NOT spent"
    elif spent:
        return {"results": []}

    # created_block_timestamp is the same for every output of a block, so it
    # can't break ties within created_block. (txid, vout) is the primary key,
    # so it makes the order total and the LIMIT cut repeatable; sorting one
    # block's outputs on top of the index order is cheap (incremental sort).
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            f"""
            SELECT *
            FROM utxos
            {where_sql}
            ORDER BY created_block DESC, txid, vout
            LIMIT %s
        """,
            (limit,),
        )
        rows = cur.fetchall()
    return {"results": rows}


@app.get("/latest/blocks")
@cached("latest")
def latest_blocks(limit: int = Query(20, ge=1, le=100)):
    """Return the most recent blocks scanned."""
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT *
            FROM block_log
            ORDER BY block_height DESC
            LIMIT %s
        """,
            (limit,),
        )
        rows = cur.fetchall()
    return {"results": rows}


@app.get("/latest/addresses")
@cached("latest")
def latest_addresses(limit: int = Query(150, ge=1, le=1000)):
    """Return the most recently created addresses from address_status table.
    Walks address_status_created_block_idx backwards from the newest block
    (created by schema.sql, or by `python -m indexer.cmd.migrate_indexes` on
    existing databases). created_block_timestamp is constant within a block,
    so ties are broken by address.
    """
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
                address,
                script_pub_type,
                reused,
                created_block,
                created_block_timestamp::text AS created_block_timestamp,
                balance_sat
            FROM address_status
            ORDER BY created_block DESC, address
            LIMIT %s
        """,
            (limit,),
        )
        rows = cur.fetchall()
    return {"results": rows}


@app.get("/address")
# The 404 is cached for API_CACHE_TTL_NEGATIVE seconds.
@cached("lookup", normalize=normalize_q, cache_not_found=True)
def address_utxo_stats(q: str = Query(..., min_length=1)):
    """Quantum-exposure stats for one address.

    ``at_risk`` = ``pubkey_exposed`` AND funded, three-valued: false if
    either is known false, null if either is unknown, else true.

    ``pubkey_exposed`` is about the key, not the address string. A P2PKH or
    P2WPKH address shares its key hash with the other standard addresses of
    that key (``same_key_addresses``: P2PKH, P2WPKH, P2SH-P2WPKH; a P2PK
    output is indexed under the P2PKH one), and all of them are checked.
      - true: an output holds the key in its script (P2PK, P2MS, P2TR), or
        one of these addresses has spent and the spend reveals the key
        (``reused``, or a row still marked spent by the pre-2025-11 indexer).
      - false: none of that, and the check was complete: block_log covers
        every block from genesis (``reuse_history_complete``) and every
        output that could hold the evidence was read. This means no
        exposure under this key hash; the same key in its uncompressed
        form, or inside another script, can't be found from an address.
      - null otherwise: a P2SH/P2WSH address (it hides its script and keys),
        a P2SH/P2WSH spend (it reveals a script, which need not contain a
        key), no address_status row, outputs left unread, or incomplete
        history (a UTXO dump bootstrap, or skipped blocks).

    The indexer deletes spent outputs from utxos in every mode, so only
    unspent outputs are counted: ``total_utxos`` == ``unspent_utxos`` and
    ``total_value_sat`` == ``unspent_value_sat``. ``spent_utxos`` and
    ``spent_value_sat`` are null and ``spent_history_available`` is false.

    ``unspent_utxos`` is counted up to API_UTXO_COUNT_CAP on utxos_address_idx;
    at the cap it is a lower bound and ``utxo_count_capped`` is true. At most
    API_UTXO_SUM_CAP outputs are read (one table read each). The value is
    exact (``unspent_value_exact``) when that covered every output, or when
    the history is complete and address_status.balance_sat (the indexer's
    running total) is positive and at least what was read. Otherwise it is a
    lower bound: the larger of the partial sum and balance_sat, which after a
    dump import can miss the imported outputs. ``unspent_value_source`` says
    which of the two (``utxos``, ``address_status``) it is.

    All reads come from one snapshot. 404 only when the address is in
    neither address_status nor utxos.
    """
    refresh_db_facts()
    # Rows marked spent are filtered out of values and counts until this
    # worker has confirmed there are none; until then they are also read as
    # evidence of spending. Reading them costs the count its index-only scan.
    filter_spent = SPENT_ROWS is not False
    history_complete = HISTORY_COMPLETE is True
    count_cap = config.API_UTXO_COUNT_CAP
    sum_cap = min(config.API_UTXO_SUM_CAP, count_cap)
    family = key_hash_addresses(q)  # None unless q is P2PKH or P2WPKH
    siblings = {kind: a for kind, a in (family or {}).items() if a != q}
    with db.get_db_cursor(cursor_factory=RealDictCursor) as cur:
        # One snapshot for every read below. Under READ COMMITTED each
        # statement sees its own, so a block committed in between could pair
        # the address_status row of one chain state with the outputs of the
        # next. (The connection is idle at checkout, so this is the first
        # statement of the transaction, as SET TRANSACTION requires.)
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")

        # Primary-key lookups: q and the other addresses of its key hash.
        cur.execute(
            """
            SELECT address, script_pub_type, reused, created_block, balance_sat
            FROM address_status
            WHERE address = ANY(%s)
        """,
            ([q, *siblings.values()],),
        )
        statuses = {r["address"]: r for r in cur.fetchall()}
        status = statuses.get(q)

        # q's outputs, counted up to the cap on utxos_address_idx.
        if filter_spent:
            # Reads the rows: unspent ones are counted, spent ones that
            # revealed a key are evidence.
            cur.execute(
                """
                SELECT
                    COUNT(*)::bigint AS rows_read,
                    (COUNT(*) FILTER (WHERE NOT spent))::bigint AS unspent_utxos,
                    COALESCE(BOOL_OR(spent AND script_pub_type = ANY(%s)), FALSE)
                        AS spend_revealed_key
                FROM (
                    SELECT spent, script_pub_type FROM utxos
                    WHERE address = %s LIMIT %s
                ) t
            """,
                (sorted(KEY_ON_SPEND_SCRIPT_TYPES), q, count_cap),
            )
            row = cur.fetchone() or {}
            rows_read = int(row.get("rows_read") or 0)
            unspent_utxos = int(row.get("unspent_utxos") or 0)
            spend_revealed_key = bool(row.get("spend_revealed_key"))
        else:
            # The same index-only count as /search: no table reads.
            cur.execute(
                """
                SELECT COUNT(*)::bigint AS unspent_utxos
                FROM (SELECT 1 FROM utxos WHERE address = %s LIMIT %s) t
            """,
                (q, count_cap),
            )
            row = cur.fetchone()
            unspent_utxos = rows_read = int(row["unspent_utxos"]) if row else 0
            spend_revealed_key = False
        capped = rows_read >= count_cap

        if status is None and rows_read == 0:
            raise HTTPException(
                status_code=404, detail=f"No stats found for address: {q}"
            )

        # Read up to sum_cap unspent outputs: their value, and whether any
        # holds the key in its script.
        read_sum, key_in_output, output_type = 0, False, None
        if unspent_utxos > 0:
            unspent_sql = " AND NOT spent" if filter_spent else ""
            cur.execute(
                f"""
                SELECT
                    COALESCE(SUM(value_sat), 0)::bigint AS value_sat,
                    COALESCE(BOOL_OR(script_pub_type = ANY(%s)), FALSE)
                        AS key_in_output,
                    MIN(script_pub_type) AS script_pub_type
                FROM (
                    SELECT value_sat, script_pub_type FROM utxos
                    WHERE address = %s{unspent_sql} LIMIT %s
                ) t
            """,
                (list(KEY_IN_OUTPUT_SCRIPT_TYPES), q, sum_cap),
            )
            row = cur.fetchone() or {}
            read_sum = int(row.get("value_sat") or 0)
            key_in_output = bool(row.get("key_in_output"))
            output_type = row.get("script_pub_type")
        # The count is exact below the count cap, so at most sum_cap outputs
        # means every one of them was read.
        all_read = not capped and unspent_utxos <= sum_cap

        script_type = status["script_pub_type"] if status else output_type
        reused = status["reused"] if status is not None else None
        own_evidence = (
            key_in_output
            or script_type in KEY_IN_OUTPUT_SCRIPT_TYPES
            or spend_revealed_key
            or (bool(reused) and script_type in KEY_ON_SPEND_SCRIPT_TYPES)
        )
        # q's own rows are complete evidence when every row that could hold
        # a P2PK output (only under a P2PKH address) or a spent row (only
        # while those may exist) was read.
        own_complete = (all_read or script_type != "P2PKH") and not (
            filter_spent and capped
        )

        # The other addresses of the key: all three reveal the key when
        # spent (a P2SH-P2WPKH spend carries it in the witness).
        sibling_evidence, siblings_complete = False, True
        for kind, address in siblings.items():
            if own_evidence or sibling_evidence:
                break
            st = statuses.get(address)
            if st is not None and (
                st["reused"] or st["script_pub_type"] in KEY_IN_OUTPUT_SCRIPT_TYPES
            ):
                sibling_evidence = True
                break
            # Rows matter where a P2PK output can sit (the P2PKH address) or
            # while rows marked spent may exist.
            if kind != "P2PKH" and not filter_spent:
                continue
            cur.execute(
                """
                SELECT
                    COUNT(*)::bigint AS rows_read,
                    COALESCE(BOOL_OR(script_pub_type = ANY(%s) OR spent), FALSE)
                        AS revealed
                FROM (
                    SELECT script_pub_type, spent FROM utxos
                    WHERE address = %s LIMIT %s
                ) t
            """,
                (list(KEY_IN_OUTPUT_SCRIPT_TYPES), address, sum_cap),
            )
            row = cur.fetchone() or {}
            if row.get("revealed"):
                sibling_evidence = True
            elif int(row.get("rows_read") or 0) >= sum_cap:
                siblings_complete = False

    balance_sat = int(status["balance_sat"]) if status is not None else None
    if all_read:
        unspent_value_sat, value_exact, value_source = read_sum, True, "utxos"
    elif balance_sat is not None and balance_sat > 0 and balance_sat >= read_sum:
        # After a dump import balance_sat can miss imported outputs, so it is
        # exact only when the history is complete. A balance_sat <= 0 beside
        # unspent outputs is wrong either way (a spend recorded before the
        # row held the imported outputs), so it is never used.
        unspent_value_sat, value_source = balance_sat, "address_status"
        value_exact = history_complete
    else:
        unspent_value_sat, value_exact, value_source = read_sum, False, "utxos"
    if unspent_value_sat > 0:
        funded = True
    elif value_exact:
        funded = False
    else:
        funded = None  # a lower bound of 0 says nothing

    if own_evidence or sibling_evidence:
        pubkey_exposed = True
    elif (
        family is not None  # P2PKH or P2WPKH: the key hash is known
        and reused is False
        and history_complete
        and own_complete
        and siblings_complete
    ):
        pubkey_exposed = False
    else:
        pubkey_exposed = None

    if pubkey_exposed is False or funded is False:
        at_risk = False
    elif pubkey_exposed is None or funded is None:
        at_risk = None
    else:
        at_risk = True

    return {
        "address": q,
        "script_pub_type": script_type,
        "created_block": status["created_block"] if status else None,
        "balance_sat": balance_sat,
        "reused": reused,
        "reuse_history_complete": history_complete,
        "same_key_addresses": sorted(siblings.values()),
        "pubkey_exposed": pubkey_exposed,
        "at_risk": at_risk,
        "total_utxos": unspent_utxos,
        "unspent_utxos": unspent_utxos,
        "utxo_count_capped": capped,
        "unspent_value_sat": unspent_value_sat,
        "unspent_value_exact": value_exact,
        "unspent_value_source": value_source,
        "total_value_sat": unspent_value_sat,
        "spent_utxos": None,
        "spent_value_sat": None,
        "spent_history_available": False,
    }
