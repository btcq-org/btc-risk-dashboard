import os
import sys

import pytest

# There are no default passwords (indexer/config.py): importing indexer.api fails
# without API_DB_PASS, and the indexer doesn't start without RPC credentials.
# Unit tests never connect, so any value will do.
os.environ["DB_PASS"] = os.environ.get("DB_PASS") or "test-indexer"
os.environ["API_DB_PASS"] = os.environ.get("API_DB_PASS") or "test-api"
os.environ["RPC_USER"] = os.environ.get("RPC_USER") or "test-user"
os.environ["RPC_PASSWORD"] = os.environ.get("RPC_PASSWORD") or "test-password"


@pytest.fixture(autouse=True)
def _reset_api_caches_and_limits():
    """Each test starts with empty response caches and full rate-limit buckets,
    so a cached response or spent tokens from one test can't leak into the next.
    Only touches modules that are already imported."""

    def reset():
        api = sys.modules.get("indexer.api")
        if api is not None:
            # As after a successful startup probe on a database with no rows
            # marked spent. Tests of the other cases set it themselves.
            api.SPENT_ROWS = False
            # No probe during a test unless it asks for one.
            api._spent_rows_checked_at = float("inf")
        cache = sys.modules.get("indexer.cache")
        if cache is not None:
            cache.clear_all()
        ratelimit = sys.modules.get("indexer.ratelimit")
        if ratelimit is not None:
            ratelimit.reset_all()

    reset()
    yield
    reset()
