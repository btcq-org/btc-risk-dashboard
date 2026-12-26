"""
Central configuration for the btcq-indexer project.
All settings can be overridden via environment variables.
See project root .env.example for a full list of variables.
"""

import os

# ---------------------------------------------------------------------------
# Bitcoin / RPC
# ---------------------------------------------------------------------------
# Supported values of NETWORK: Bitcoin Core's name for the chain, and the
# subdirectory of its data directory
NETWORKS = {
    "mainnet": ("main", ""),
    "testnet": ("test", "testnet3"),
    "testnet4": ("testnet4", "testnet4"),
    "signet": ("signet", "signet"),
    "regtest": ("regtest", "regtest"),
}
NETWORK = os.getenv("NETWORK") or "mainnet"

# No defaults: the indexer refuses to start until both are set.
RPC_USER = os.getenv("RPC_USER") or None
RPC_PASSWORD = os.getenv("RPC_PASSWORD") or None
RPC_HOST = os.getenv("RPC_HOST", "127.0.0.1")
RPC_PORT = int(os.getenv("RPC_PORT", "18332"))
RPC_URL = f"http://{RPC_HOST}:{RPC_PORT}/"


def require_rpc_credentials():
    """Exit unless RPC_USER and RPC_PASSWORD are set."""
    missing = [
        name
        for name, value in (("RPC_USER", RPC_USER), ("RPC_PASSWORD", RPC_PASSWORD))
        if not value
    ]
    if missing:
        raise SystemExit(
            f"Fatal: {' and '.join(missing)} not set. There are no default RPC "
            'credentials; see "Bitcoin RPC credentials" in README.md.'
        )


# Block source: 'rpc' (Bitcoin Core RPC) or 'blk' (read from blk*.dat files)
BLOCK_SOURCE = os.getenv("BLOCK_SOURCE", "blk").lower()
# Bitcoin data dir (e.g. ~/.bitcoin or /path/to/data-bitcoin)
BITCOIN_DIR = os.path.expanduser(os.getenv("BITCOIN_DIR", "~/data-bitcoin"))
# Path to blocks directory (only when BLOCK_SOURCE=blk). Default: that of NETWORK
# in BITCOIN_DIR, e.g. ~/data-bitcoin/blocks or ~/data-bitcoin/testnet4/blocks
BLOCKS_DIR = os.path.expanduser(
    os.getenv("BLOCKS_DIR")
    or os.path.join(BITCOIN_DIR, NETWORKS.get(NETWORK, ("", ""))[1], "blocks")
)
# Optional: path to block index (LevelDB). Default: BLOCKS_DIR/index. If Bitcoin Core is running
# it holds the lock; use a copy: stop Core, cp -r blocks/index /path/to/index-copy, start Core,
# then set BLOCK_INDEX_DIR=/path/to/index-copy (or leave unset to scan blk files).
BLOCK_INDEX_DIR = os.path.expanduser(os.getenv("BLOCK_INDEX_DIR", "").strip()) or None

# ---------------------------------------------------------------------------
# Database (PostgreSQL / TimescaleDB)
# ---------------------------------------------------------------------------
DB_HOST = os.getenv("DB_HOST", "127.0.0.1")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "postgres")
# Indexer role: owns the schema and writes blocks/UTXOs/stats. Not a superuser.
DB_USER = os.getenv("DB_USER", "indexer")
# No default: the indexer refuses to connect until a password is set explicitly.
DB_PASS = os.getenv("DB_PASS") or None
# API role: SELECT-only (see db-init/01-roles.sh). Used by indexer/api.py.
API_DB_USER = os.getenv("API_DB_USER", "api_ro")
API_DB_PASS = os.getenv("API_DB_PASS") or None
# Seconds to wait for a TCP connection to Postgres before giving up.
DB_CONNECT_TIMEOUT = int(os.getenv("DB_CONNECT_TIMEOUT", "5"))
# Seconds the indexer waits for a free pooled connection (pool size is fixed at
# 20; the indexer is single-threaded, so this only matters if that changes).
DB_POOL_TIMEOUT = float(os.getenv("DB_POOL_TIMEOUT", "30"))
# A pooled connection idle for longer than this many seconds is checked with a
# cheap "SELECT 1" before reuse, so connections that died while idle (Postgres
# restart, network drop) are replaced instead of failing a request. Busy
# connections are not pinged. Applies to the API and indexer pools.
DB_POOL_PING_IDLE = float(os.getenv("DB_POOL_PING_IDLE", "10"))

# ---------------------------------------------------------------------------
# API database pool (indexer/api.py only; the indexer is not affected)
# ---------------------------------------------------------------------------
# Every uvicorn worker process opens its own pool, so size it with:
#   uvicorn_workers * API_DB_POOL_MAX + indexer pool (20) + headroom
#       < Postgres max_connections (default 100)
# e.g. 4 workers * 10 + 20 + ~10 for psql/maintenance = 70 < 100.
# psycopg2 keeps at most API_DB_POOL_MIN connections idle and closes the rest
# when they are returned, so under steady load set MIN close to MAX to avoid
# reconnecting on every request.
API_DB_POOL_MIN = int(os.getenv("API_DB_POOL_MIN", "2"))
API_DB_POOL_MAX = int(os.getenv("API_DB_POOL_MAX", "10"))
# Seconds a request waits for a free connection before getting a 503.
API_DB_POOL_TIMEOUT = float(os.getenv("API_DB_POOL_TIMEOUT", "5"))
# Server-side limits for API sessions (milliseconds). A query running longer
# than API_STATEMENT_TIMEOUT_MS is cancelled and the request gets a 504.
API_STATEMENT_TIMEOUT_MS = int(os.getenv("API_STATEMENT_TIMEOUT_MS", "5000"))
API_IDLE_TX_TIMEOUT_MS = int(os.getenv("API_IDLE_TX_TIMEOUT_MS", "10000"))

# ---------------------------------------------------------------------------
# API query limits (indexer/api.py only)
# ---------------------------------------------------------------------------
# Largest `offset` /address/status accepts (larger -> 400). OFFSET n reads and
# discards n rows, so deep pages cost as much as reading that many rows.
API_MAX_OFFSET = int(os.getenv("API_MAX_OFFSET", "10000"))
# /address/status with filters counts at most this many matching rows; at the
# cap, `total` is a lower bound and `total_is_estimate` is true.
API_COUNT_CAP = int(os.getenv("API_COUNT_CAP", "10000"))
# /search counts at most this many UTXOs per address; at the cap,
# `utxo_count_capped` is true.
API_UTXO_COUNT_CAP = int(os.getenv("API_UTXO_COUNT_CAP", "100000"))
# /address reads at most this many of an address's outputs (one table read
# each) to sum their values and look for keys in their scripts. With more,
# the value is address_status.balance_sat when that is known to be exact, and
# otherwise a lower bound (unspent_value_exact=false).
API_UTXO_SUM_CAP = int(os.getenv("API_UTXO_SUM_CAP", "10000"))

# ---------------------------------------------------------------------------
# API response cache (indexer/cache.py; in-process, one per uvicorn worker)
# ---------------------------------------------------------------------------
# 0 bypasses the cache entirely (every request queries Postgres and responses
# are sent with Cache-Control: no-store). For debugging.
API_CACHE_ENABLED = bool(int(os.getenv("API_CACHE_ENABLED", "1")))
# TTL in seconds per endpoint group (0 = don't cache that group):
#   STATS: /stats/overview, /stats/supply, /address/stats
#   LATEST: /latest/blocks, /latest/utxos, /latest/addresses
#   ADDRESS_STATUS: /address/status
#   LOOKUP: /search, /address
API_CACHE_TTL_STATS = float(os.getenv("API_CACHE_TTL_STATS", "60"))
API_CACHE_TTL_LATEST = float(os.getenv("API_CACHE_TTL_LATEST", "15"))
API_CACHE_TTL_ADDRESS_STATUS = float(os.getenv("API_CACHE_TTL_ADDRESS_STATUS", "60"))
API_CACHE_TTL_LOOKUP = float(os.getenv("API_CACHE_TTL_LOOKUP", "30"))
# TTL for "not found" lookups: /address 404s and /search with no results.
# Short, so an address that appears in the next block shows up soon. 0 = don't cache.
API_CACHE_TTL_NEGATIVE = float(os.getenv("API_CACHE_TTL_NEGATIVE", "10"))
# How long past its TTL an entry may still be served while one thread refreshes
# it. Unset = the entry's own TTL (an entry is usable for 2 x TTL in total).
_stale_s = os.getenv("API_CACHE_STALE_SECONDS", "").strip()
API_CACHE_STALE_SECONDS = float(_stale_s) if _stale_s else None
# Seconds a request waits for another thread's in-progress load of the same
# key before running the query itself. If the other load fails, waiters get
# its error at once; this timeout only matters when that load hangs. Unset =
# the longest a load can legitimately take: pool wait + connect + 3
# statements at the statement timeout (5 + 5 + 3 x 5 = 25 s by default).
_wait_s = os.getenv("API_CACHE_WAIT_TIMEOUT", "").strip()
API_CACHE_WAIT_TIMEOUT = (
    float(_wait_s)
    if _wait_s
    else API_DB_POOL_TIMEOUT + DB_CONNECT_TIMEOUT + 3 * API_STATEMENT_TIMEOUT_MS / 1000
)
# Maximum entries per group (LRU eviction beyond this).
API_CACHE_SIZE_STATS = int(os.getenv("API_CACHE_SIZE_STATS", "16"))
API_CACHE_SIZE_LATEST = int(os.getenv("API_CACHE_SIZE_LATEST", "256"))
API_CACHE_SIZE_ADDRESS_STATUS = int(os.getenv("API_CACHE_SIZE_ADDRESS_STATUS", "2000"))
API_CACHE_SIZE_LOOKUP = int(os.getenv("API_CACHE_SIZE_LOOKUP", "10000"))
# Maximum size of the cached response bodies per group, in MiB (LRU eviction
# beyond this). /address/status?limit=1000 is ~150 KB, so 2000 such entries
# would otherwise hold ~300 MB per worker.
API_CACHE_MAX_MB = int(os.getenv("API_CACHE_MAX_MB", "64"))
# 1 enables GET /internal/cache-stats (hit/miss/stale/eviction counters).
API_DEBUG_ENDPOINTS = bool(int(os.getenv("API_DEBUG_ENDPOINTS", "0")))

# ---------------------------------------------------------------------------
# API rate limits (indexer/ratelimit.py; per client IP, per uvicorn worker)
# ---------------------------------------------------------------------------
# Requests per minute per client IP; 0 disables that limit. Every request
# counts against the global limit; the endpoint limits apply on top of it
# (/search and /address each have their own bucket).
API_RATE_LIMIT_ENABLED = bool(int(os.getenv("API_RATE_LIMIT_ENABLED", "1")))
API_RATE_LIMIT_PER_MIN = int(os.getenv("API_RATE_LIMIT_PER_MIN", "300"))
API_RATE_LIMIT_SEARCH_PER_MIN = int(os.getenv("API_RATE_LIMIT_SEARCH_PER_MIN", "60"))
API_RATE_LIMIT_ADDRESS_STATUS_PER_MIN = int(
    os.getenv("API_RATE_LIMIT_ADDRESS_STATUS_PER_MIN", "60")
)
# Comma-separated IPs/CIDRs of reverse proxies whose X-Forwarded-For is
# trusted. Empty (default) = trust nobody and key on the socket peer address.
API_TRUSTED_PROXIES = os.getenv("API_TRUSTED_PROXIES", "")

# ---------------------------------------------------------------------------
# API CORS (indexer/api.py)
# ---------------------------------------------------------------------------
# Comma-separated origins allowed to read API responses from browser code,
# e.g. "https://dashboard.example,https://staging.example". "*" (default)
# allows any origin. The API uses no cookies or auth, so credentials are never
# allowed. Empty = no cross-origin access. With a list, also edit the
# $btcq_cors_origin map in deploy/nginx.conf.example (its 429 page answers *).
API_CORS_ORIGINS = [
    o.strip() for o in os.getenv("API_CORS_ORIGINS", "*").split(",") if o.strip()
]

# ---------------------------------------------------------------------------
# Indexer tuning
# ---------------------------------------------------------------------------
# Blocks per catch-up chunk when using process_range (RPC mode)
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "10"))
# Blocks per chunk when using BLK file reader (read N blocks from blk*.dat, then flush to DB)
BLK_CHUNK_SIZE = int(os.getenv("BLK_CHUNK_SIZE", "10"))
# Max RPC retries for failed requests
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
# Rows per DB insert page (execute_values / COPY)
DB_PAGE_ROWS = int(os.getenv("DB_PAGE_ROWS", "1000"))
# Seconds between polling for new blocks in continuous sync
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "1.0"))
# Seconds to wait after RPC connection error before retry
RECONNECT_DELAY = float(os.getenv("RECONNECT_DELAY", "5.0"))

# ---------------------------------------------------------------------------
# Indexer flags
# ---------------------------------------------------------------------------
# 1 = bootstrap the utxos table from a UTXO dump file (read_utxo() in main.py)
# and exit; no blocks are processed. It does not change what is stored: block
# processing deletes spent outputs from utxos whatever this is set to, so
# utxos only ever holds unspent outputs. Whether an address has ever spent is
# recorded only in address_status.reused.
IS_UTXO = bool(int(os.getenv("IS_UTXO", "0")))
# Recalculate stats from DB and exit (no block processing)
IS_RECALC = bool(int(os.getenv("IS_RECALC", "0")))
# Stop at this block height (inclusive); no continuous sync after. Unset = no limit.
_stop = os.getenv("STOP_AT_HEIGHT", "").strip()
STOP_AT_HEIGHT = int(_stop) if _stop.isdigit() else None
