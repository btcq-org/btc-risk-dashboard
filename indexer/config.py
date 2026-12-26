"""
Central configuration for the btcq-indexer project.
All settings can be overridden via environment variables.
See project root .env.example for a full list of variables.
"""

import os

# ---------------------------------------------------------------------------
# Bitcoin / RPC
# ---------------------------------------------------------------------------
NETWORK = os.getenv("NETWORK", "mainnet")  # 'mainnet' | 'testnet' | 'regtest'

RPC_USER = os.getenv("RPC_USER", "admin")
RPC_PASSWORD = os.getenv("RPC_PASSWORD", "pass")
RPC_HOST = os.getenv("RPC_HOST", "127.0.0.1")
RPC_PORT = int(os.getenv("RPC_PORT", "18332"))
RPC_URL = f"http://{RPC_HOST}:{RPC_PORT}/"

# Block source: 'rpc' (Bitcoin Core RPC) or 'blk' (read from blk*.dat files)
BLOCK_SOURCE = os.getenv("BLOCK_SOURCE", "blk").lower()
# Path to blocks directory (only when BLOCK_SOURCE=blk). e.g. /path/to/data-bitcoin/blocks
BLOCKS_DIR = os.path.expanduser(os.getenv("BLOCKS_DIR", "~/data-bitcoin/blocks"))
# Optional: Bitcoin data dir for auto-detecting blocks (e.g. ~/.bitcoin or /path/to/data-bitcoin)
BITCOIN_DIR = os.path.expanduser(os.getenv("BITCOIN_DIR", "~/data-bitcoin"))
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
DB_USER = os.getenv("DB_USER", "indexer")
DB_PASS = os.getenv("DB_PASS", "password")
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
# Index UTXOs (True) or full TXOs (False)
IS_UTXO = bool(int(os.getenv("IS_UTXO", "0")))
# Recalculate stats from DB and exit (no block processing)
IS_RECALC = bool(int(os.getenv("IS_RECALC", "0")))
# Stop at this block height (inclusive); no continuous sync after. Unset = no limit.
_stop = os.getenv("STOP_AT_HEIGHT", "").strip()
STOP_AT_HEIGHT = int(_stop) if _stop.isdigit() else None
