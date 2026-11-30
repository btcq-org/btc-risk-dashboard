import sys

import pytest


@pytest.fixture(autouse=True)
def _reset_api_caches_and_limits():
    """Each test starts with empty response caches and full rate-limit buckets,
    so a cached response or spent tokens from one test can't leak into the next.
    Only touches modules that are already imported."""

    def reset():
        cache = sys.modules.get("indexer.cache")
        if cache is not None:
            cache.clear_all()
        ratelimit = sys.modules.get("indexer.ratelimit")
        if ratelimit is not None:
            ratelimit.reset_all()

    reset()
    yield
    reset()
