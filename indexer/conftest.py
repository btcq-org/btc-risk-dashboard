import sys

import pytest


@pytest.fixture(autouse=True)
def _reset_api_caches_and_limits():
    """Each test starts with empty response caches and full rate-limit buckets,
    so a cached response or spent tokens from one test can't leak into the next.
    Only touches modules that are already imported."""

    def reset():
        api = sys.modules.get("indexer.api")
        if api is not None:
            # As after a successful startup probe on a database indexed from
            # genesis with no rows marked spent. Tests of the other cases set
            # these themselves.
            api.SPENT_ROWS = False
            api.HISTORY_COMPLETE = True
            # No probe during a test unless it asks for one.
            api._db_facts_checked_at = float("inf")
        cache = sys.modules.get("indexer.cache")
        if cache is not None:
            cache.clear_all()
        ratelimit = sys.modules.get("indexer.ratelimit")
        if ratelimit is not None:
            ratelimit.reset_all()

    reset()
    yield
    reset()
