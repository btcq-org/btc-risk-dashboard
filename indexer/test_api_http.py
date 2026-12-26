"""HTTP-level tests for the response cache, cache headers, gzip and rate
limits. No Postgres: db.get_db_cursor is replaced by a fake that counts how
often a connection is taken."""

import datetime
import gzip
import json
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from indexer import api, cache, config, db, ratelimit
from indexer.test_api_queries import FakeCursor

STATS_ROWS = [{"key": "total_utxo", "value": 5}, {"key": "P2TR_count", "value": 2}]
BLOCK_ROW = {
    "block_height": 900000,
    "block_hash": "00ab",
    "block_timestamp": 1700000000000000000,
    "scanned_at": datetime.datetime(2026, 1, 2, 3, 4, 5),
}
ADDR_ROW = {
    "address": "bc1qexample",
    "script_pub_type": "P2WPKH",
    "reused": True,
    "created_block": 800000,
    "created_block_timestamp": 1690000000000000000,
    "balance_sat": 12345,
}
ANSWERS = {
    # /search risk inputs (before the block_log/address_status patterns, which
    # its subqueries would also match).
    r"AS newest_block": [{"newest_block": 900000, "max_balance_sat": 10**9}],
    # /address coverage (its block_log subquery would match the pattern below).
    r"AS tracked_through": [{"tracked_through": 900000, "last_height": 900000}],
    r"^SELECT key, value FROM stats": STATS_ROWS,
    r"WITH latest_block_info": [
        {
            "scanned_blocks": 10,
            "latest_block_height": 900000,
            "latest_block_hash": "00ab",
            "latest_block_scanned_at": datetime.datetime(2026, 1, 2),
        }
    ],
    r"COUNT\(DISTINCT address\)": [{"latest_block_address_count": 3}],
    r"AS address_count FROM address_stats": [{"address_count": 345}],
    r"FROM block_log ORDER BY": [BLOCK_ROW],
    r"FROM address_status WHERE address = (%s|ANY\(%s\))$": [ADDR_ROW],
    r"FROM address_status ORDER BY created_block": [ADDR_ROW] * 3,
    r"FROM address_status": [ADDR_ROW],
    r"reltuples": [{"estimate": 1000}],
    r"COUNT\(\*\)::bigint AS total": [{"total": 1}],
    r"biggest_balance": [{"biggest_balance": 10**9}],
    r"utxo_count": [{"utxo_count": 2}],
    r"FROM address_stats": [
        {
            "script_pub_type": "P2PKH",
            "reused_count": 1,
            "count": 2,
            "reused_sat": Decimal("1.5"),
            "total_sat": Decimal("10"),
        }
    ],
    r"AS unspent_utxos": [{"unspent_utxos": 2}],
    r"AS key_in_output": [
        {"value_sat": 12345, "key_in_output": False, "script_pub_type": "P2WPKH"}
    ],
}

ALL_GETS = [
    "/stats/overview",
    "/stats/supply",
    "/address/stats",
    "/latest/blocks",
    "/latest/utxos",
    "/latest/addresses",
    "/address/status",
    "/search?q=bc1qexample",
    "/address?q=bc1qexample",
]


def _address_unknown(fakedb):
    """Make /address answer 404: the address is in neither address_status nor
    utxos."""
    fakedb.answers[r"FROM address_status WHERE address = (%s|ANY\(%s\))$"] = []
    fakedb.answers[r"AS unspent_utxos"] = [{"unspent_utxos": 0}]


class DB:
    """Fake db layer. ``opened`` counts connections taken (one per load)."""

    def __init__(self, monkeypatch):
        self.opened = 0
        self.exc = None
        self.answers = dict(ANSWERS)
        monkeypatch.setattr(db, "get_db_cursor", self._get_db_cursor)

    @contextmanager
    def _get_db_cursor(self, cursor_factory=None):
        self.opened += 1
        if self.exc is not None:
            raise self.exc
        yield FakeCursor(self.answers)


@pytest.fixture
def fakedb(monkeypatch):
    return DB(monkeypatch)


@pytest.fixture
def client():
    # No `with`: the lifespan (which would open a real pool) does not run.
    return TestClient(api.app, raise_server_exceptions=False)


def _max_age(r):
    cc = r.headers["cache-control"]
    parts = dict(
        p.strip().split("=") if "=" in p else (p.strip(), None) for p in cc.split(",")
    )
    assert "public" in parts
    # stale-while-revalidate is the full TTL; max-age is what's left of it.
    assert int(parts["stale-while-revalidate"]) >= int(parts["max-age"])
    return int(parts["max-age"])


# ------------------------------------------------------------------ caching


@pytest.mark.parametrize("url", ALL_GETS)
def test_second_identical_request_makes_no_db_call(fakedb, client, url):
    r1 = client.get(url)
    assert r1.status_code == 200, r1.text
    assert fakedb.opened == 1
    r2 = client.get(url)
    assert r2.status_code == 200
    assert r2.content == r1.content
    assert fakedb.opened == 1


@pytest.mark.parametrize(
    "url,ttl",
    [
        ("/stats/overview", config.API_CACHE_TTL_STATS),
        ("/stats/supply", config.API_CACHE_TTL_STATS),
        ("/address/stats", config.API_CACHE_TTL_STATS),
        ("/latest/blocks", config.API_CACHE_TTL_LATEST),
        ("/latest/utxos", config.API_CACHE_TTL_LATEST),
        ("/latest/addresses", config.API_CACHE_TTL_LATEST),
        ("/address/status", config.API_CACHE_TTL_ADDRESS_STATUS),
        ("/search?q=bc1qexample", config.API_CACHE_TTL_LOOKUP),
        ("/address?q=bc1qexample", config.API_CACHE_TTL_LOOKUP),
    ],
)
def test_cache_control_max_age_per_group(fakedb, client, url, ttl):
    for _ in range(2):  # the miss and the hit both carry it
        r = client.get(url)
        assert r.status_code == 200
        assert _max_age(r) == int(ttl)
        assert r.headers["etag"].startswith('W/"')


def test_max_age_counts_down_with_the_entry(fakedb, client, monkeypatch):
    now = [5000.0]
    monkeypatch.setattr(cache.CACHES["stats"], "clock", lambda: now[0])
    ttl = int(config.API_CACHE_TTL_STATS)
    assert _max_age(client.get("/stats/supply")) == ttl
    now[0] += ttl - 15.5
    r = client.get("/stats/supply")
    assert _max_age(r) == 16  # what's left, not the full TTL again
    assert fakedb.opened == 1


def test_cache_control_values():
    cc = cache.cache_control
    swr = "stale-while-revalidate=60, stale-if-error=60"
    assert cc(60) == f"public, max-age=60, {swr}"
    assert cc(60, 45.2) == f"public, max-age=15, {swr}"
    # The stale window, not the TTL, bounds downstream stale use.
    assert cc(60, 0, 5) == (
        "public, max-age=60, stale-while-revalidate=5, stale-if-error=5"
    )
    assert cc(60, 0, 0) == "public, max-age=60"
    # Past its TTL (served stale while another request refreshes it): don't
    # let anything downstream store it again.
    assert cc(60, 61) == "public, max-age=0"
    assert cc(0) == "no-store"


def test_header_follows_configured_stale_window(fakedb, client, monkeypatch):
    monkeypatch.setattr(cache.CACHES["stats"], "stale_window", 0.0)
    assert client.get("/stats/supply").headers["cache-control"] == (
        f"public, max-age={int(config.API_CACHE_TTL_STATS)}"
    )
    monkeypatch.setattr(cache.CACHES["lookup"], "stale_window", 3.0)
    _address_unknown(fakedb)
    r = client.get("/address", params={"q": "1Missing"})  # negative entry
    assert r.status_code == 404
    assert r.headers["cache-control"] == (
        f"public, max-age={int(config.API_CACHE_TTL_NEGATIVE)},"
        " stale-while-revalidate=3, stale-if-error=3"
    )


def test_long_keys_count_toward_the_byte_limit(fakedb, client, monkeypatch):
    """Empty results have tiny bodies; the long q in their keys must still
    be bounded by max_bytes."""
    monkeypatch.setattr(cache.CACHES["lookup"], "max_bytes", 100_000)
    monkeypatch.setattr(config, "API_RATE_LIMIT_ENABLED", False)
    fakedb.answers[r"FROM address_status WHERE address = (%s|ANY\(%s\))$"] = []
    for i in range(100):
        r = client.get("/search", params={"q": f"{i:04d}" + "x" * 5000})
        assert r.json() == {"results": []}
    stats = cache.CACHES["lookup"].stats()
    assert stats["bytes"] <= 100_000
    assert stats["entries"] < 20  # ~5.4 KB each
    assert stats["evictions"] > 80


def test_group_ttl_zero_disables_that_group(fakedb, client, monkeypatch):
    monkeypatch.setattr(cache.CACHES["latest"], "ttl", 0.0)
    for _ in range(2):
        r = client.get("/latest/blocks")
        assert r.status_code == 200
        assert r.headers["cache-control"] == "no-store"
    assert fakedb.opened == 2
    client.get("/stats/supply")
    client.get("/stats/supply")
    assert fakedb.opened == 3  # other groups still cached


def test_client_4xx_is_not_a_cache_error(fakedb, client, monkeypatch):
    monkeypatch.setattr(config, "API_DEBUG_ENDPOINTS", True)
    for _ in range(3):
        r = client.get("/address/status", params={"offset": 99999999})
        assert r.status_code == 400
        assert r.headers["cache-control"] == "no-store"
        assert "etag" not in r.headers
        assert r.json()["detail"].startswith("offset must be at most")
    stats = client.get("/internal/cache-stats").json()["address_status"]
    assert stats["load_errors"] == 0 and stats["entries"] == 0


def test_param_order_shares_an_entry_and_limit_does_not(fakedb, client):
    client.get("/latest/utxos?limit=5&spent=false")
    client.get("/latest/utxos?spent=false&limit=5")
    assert fakedb.opened == 1
    client.get("/latest/utxos?spent=false&limit=6")
    assert fakedb.opened == 2


def test_whitespace_in_q_shares_an_entry_and_is_stripped(fakedb, client):
    seen = []
    orig = fakedb._get_db_cursor

    @contextmanager
    def spy(cursor_factory=None):
        with orig(cursor_factory) as cur:
            yield cur
        seen.extend(p for _, p in cur.executed)

    db.get_db_cursor = spy  # monkeypatch fixture restores it
    a = client.get("/search", params={"q": "  bc1qexample\n"})
    b = client.get("/search", params={"q": "bc1qexample"})
    assert a.content == b.content
    assert fakedb.opened == 1
    assert ("bc1qexample",) in seen  # the query used the stripped value
    # Case is significant: a different key.
    client.get("/search", params={"q": "BC1QEXAMPLE"})
    assert fakedb.opened == 2


def test_cached_body_is_identical_to_uncached_fastapi_output(fakedb):
    """The cache renders JSON itself; it must be byte-for-byte what FastAPI
    produced for the plain return value (datetime, Decimal, RealDict rows)."""
    plain = FastAPI()
    for route in api.app.routes:
        endpoint = getattr(route, "endpoint", None)
        if getattr(endpoint, "cache", None) is not None:
            plain.add_api_route(route.path, endpoint.__wrapped__, methods=["GET"])
    plain_client = TestClient(plain)
    cached_client = TestClient(api.app)
    for url in ALL_GETS:
        expected = plain_client.get(url)
        got = cached_client.get(url)  # miss
        again = cached_client.get(url)  # hit
        assert expected.status_code == got.status_code == 200
        assert got.content == expected.content, url
        assert again.content == expected.content, url


def test_api_cache_disabled_bypasses_cache(fakedb, client, monkeypatch):
    monkeypatch.setattr(config, "API_CACHE_ENABLED", False)
    for _ in range(3):
        r = client.get("/stats/overview")
        assert r.status_code == 200
        assert r.headers["cache-control"] == "no-store"
    assert fakedb.opened == 3
    assert all(len(c) == 0 for c in cache.CACHES.values())


# ----------------------------------------------------------- negative cache


def test_address_404_cached_briefly(fakedb, client):
    _address_unknown(fakedb)
    r1 = client.get("/address", params={"q": "1Missing"})
    r2 = client.get("/address", params={"q": "1Missing"})
    assert r1.status_code == r2.status_code == 404
    assert r1.json() == {"detail": "No stats found for address: 1Missing"}
    assert r2.content == r1.content
    assert fakedb.opened == 1
    assert _max_age(r2) == int(config.API_CACHE_TTL_NEGATIVE)


def test_empty_search_cached_with_negative_ttl(fakedb, client):
    fakedb.answers[r"FROM address_status WHERE address = (%s|ANY\(%s\))$"] = []
    r = client.get("/search", params={"q": "nothing"})
    assert r.json() == {"results": []}
    assert _max_age(r) == int(config.API_CACHE_TTL_NEGATIVE)


# --------------------------------------------------------- errors: no-store


def test_db_error_is_no_store_and_not_cached(fakedb, client):
    fakedb.exc = db.PoolTimeout("busy")
    r = client.get("/stats/supply")
    assert r.status_code == 503
    assert r.headers["cache-control"] == "no-store"
    fakedb.exc = None
    r = client.get("/stats/supply")
    assert r.status_code == 200
    assert fakedb.opened == 2


@pytest.mark.parametrize(
    "url,status",
    [
        ("/address/status?offset=99999999", 400),
        ("/latest/blocks?limit=0", 422),
        ("/search", 422),
        ("/no/such/path", 404),
    ],
)
def test_client_errors_are_no_store(fakedb, client, url, status):
    r = client.get(url)
    assert r.status_code == status
    assert r.headers["cache-control"] == "no-store"


def test_unhandled_500_is_no_store(fakedb, client):
    fakedb.exc = RuntimeError("bug")
    r = client.get("/latest/blocks")
    assert r.status_code == 500
    assert r.headers["cache-control"] == "no-store"


# --------------------------------------------------------------------- ETag


def test_if_none_match_returns_304_without_db(fakedb, client):
    r = client.get("/stats/overview")
    etag = r.headers["etag"]
    r2 = client.get("/stats/overview", headers={"If-None-Match": etag})
    assert r2.status_code == 304
    assert r2.content == b""
    assert r2.headers["etag"] == etag
    assert "cache-control" in r2.headers
    assert fakedb.opened == 1
    r3 = client.get("/stats/overview", headers={"If-None-Match": 'W/"other"'})
    assert r3.status_code == 200 and r3.content == r.content


# --------------------------------------------------------------------- gzip


def test_large_response_is_gzipped(fakedb, client):
    fakedb.answers = {r"FROM address_status ORDER BY created_block": [ADDR_ROW] * 500}
    r = client.get(
        "/latest/addresses", params={"limit": 500}, headers={"Accept-Encoding": "gzip"}
    )
    assert r.status_code == 200
    assert r.headers["content-encoding"] == "gzip"
    assert len(r.json()["results"]) == 500  # httpx decoded it
    # Small responses aren't worth compressing.
    small = client.get("/stats/supply", headers={"Accept-Encoding": "gzip"})
    assert "content-encoding" not in small.headers


def test_304_keeps_accept_encoding_in_vary(fakedb, client):
    fakedb.answers = {r"FROM address_status ORDER BY created_block": [ADDR_ROW] * 500}
    h = {"Accept-Encoding": "gzip", "Origin": "https://x.example"}
    r = client.get("/latest/addresses?limit=500", headers=h)
    assert r.headers["content-encoding"] == "gzip"
    vary200 = {t.strip().lower() for t in r.headers["vary"].split(",")}
    r2 = client.get(
        "/latest/addresses?limit=500", headers={**h, "If-None-Match": r.headers["etag"]}
    )
    assert r2.status_code == 304
    vary304 = {t.strip().lower() for t in r2.headers["vary"].split(",")}
    assert vary304 == vary200 == {"origin", "accept-encoding"}


def test_gzip_body_decodes_to_uncompressed_body(fakedb, client):
    fakedb.answers = {r"FROM address_status ORDER BY created_block": [ADDR_ROW] * 500}
    with client.stream(
        "GET", "/latest/addresses?limit=500", headers={"Accept-Encoding": "gzip"}
    ) as r:
        raw = b"".join(r.iter_raw())
    plain = client.get("/latest/addresses?limit=500", headers={"Accept-Encoding": ""})
    assert json.loads(gzip.decompress(raw)) == plain.json()


# --------------------------------------------------------------- rate limits


@pytest.fixture
def limiter(monkeypatch):
    """The app's RateLimitMiddleware, with its clock frozen so no tokens
    refill while a test sends its requests."""
    if api.app.middleware_stack is None:
        api.app.middleware_stack = api.app.build_middleware_stack()
    mw = ratelimit.LIMITERS[-1]
    for lim in [mw.global_limiter, *mw.path_limiters.values()]:
        monkeypatch.setattr(lim, "clock", lambda: 1000.0)
    return mw


def _limit_for(path):
    return {
        "/search": config.API_RATE_LIMIT_SEARCH_PER_MIN,
        "/address": config.API_RATE_LIMIT_SEARCH_PER_MIN,
        "/address/status": config.API_RATE_LIMIT_ADDRESS_STATUS_PER_MIN,
    }[path]


@pytest.mark.parametrize(
    "path,params",
    [
        ("/search", {"q": "bc1qexample"}),
        ("/address", {"q": "bc1qexample"}),
        ("/address/status", {}),
    ],
)
def test_per_endpoint_limit_returns_429_with_retry_after(
    limiter, fakedb, client, path, params
):
    n = _limit_for(path)
    for i in range(n):
        assert client.get(path, params=params).status_code == 200, i
    r = client.get(path, params=params, headers={"Origin": "https://x.example"})
    assert r.status_code == 429
    assert int(r.headers["retry-after"]) >= 1
    assert r.headers["cache-control"] == "no-store"
    assert "access-control-allow-origin" in r.headers  # browsers can read it
    # Cached responses don't get around it, and other endpoints still work.
    assert fakedb.opened == 1
    assert client.get("/stats/supply").status_code == 200


def test_global_limit(limiter, fakedb, client):
    for _ in range(config.API_RATE_LIMIT_PER_MIN):
        assert client.get("/stats/supply").status_code == 200
    r = client.get("/latest/blocks")
    assert r.status_code == 429
    assert "retry-after" in r.headers


def test_limits_are_per_client_ip(limiter, fakedb):
    a = TestClient(api.app, client=("203.0.113.1", 1000))
    b = TestClient(api.app, client=("203.0.113.2", 1000))
    for _ in range(config.API_RATE_LIMIT_SEARCH_PER_MIN):
        a.get("/search?q=x")
    assert a.get("/search?q=x").status_code == 429
    assert b.get("/search?q=x").status_code == 200


def test_fake_x_forwarded_for_from_untrusted_peer_is_ignored(limiter, fakedb):
    c = TestClient(api.app, client=("203.0.113.7", 1000))
    n = config.API_RATE_LIMIT_SEARCH_PER_MIN
    for i in range(n):
        r = c.get("/search?q=x", headers={"X-Forwarded-For": f"198.51.100.{i}"})
        assert r.status_code == 200
    r = c.get("/search?q=x", headers={"X-Forwarded-For": "198.51.100.250"})
    assert r.status_code == 429


def test_x_forwarded_for_from_trusted_proxy_is_used(limiter, fakedb, monkeypatch):
    c = TestClient(api.app, client=("10.0.0.5", 1000))
    monkeypatch.setattr(limiter, "trusted", ratelimit.parse_networks("10.0.0.0/8"))
    n = config.API_RATE_LIMIT_SEARCH_PER_MIN
    for _ in range(n):
        c.get("/search?q=x", headers={"X-Forwarded-For": "198.51.100.1"})
    assert (
        c.get("/search?q=x", headers={"X-Forwarded-For": "198.51.100.1"}).status_code
        == 429
    )
    # A different real client behind the same proxy has its own bucket.
    r = c.get("/search?q=x", headers={"X-Forwarded-For": "198.51.100.2"})
    assert r.status_code == 200


def test_client_ip_rules():
    trusted = ratelimit.parse_networks("10.0.0.0/8, 192.0.2.1")
    ip = ratelimit.client_ip
    assert ip("203.0.113.9", ["1.1.1.1"], trusted) == "203.0.113.9"
    assert ip("203.0.113.9", ["1.1.1.1"], []) == "203.0.113.9"
    assert ip("10.1.1.1", ["1.1.1.1"], trusted) == "1.1.1.1"
    # The client-written left part is never used: rightmost untrusted wins.
    assert ip("10.1.1.1", ["6.6.6.6, 1.1.1.1"], trusted) == "1.1.1.1"
    assert ip("10.1.1.1", ["6.6.6.6, 1.1.1.1, 192.0.2.1"], trusted) == "1.1.1.1"
    assert ip("10.1.1.1", ["6.6.6.6", "1.1.1.1"], trusted) == "1.1.1.1"
    # A hop that isn't an address is the key as written, not the proxy's
    # address (which would put every client in one bucket).
    assert ip("10.1.1.1", ["unknown"], trusted) == "unknown"
    assert ip("10.1.1.1", [], trusted) == "10.1.1.1"
    assert ip("testclient", ["1.1.1.1"], trusted) == "testclient"
    # Ports, brackets and quotes as load balancers write them.
    assert ip("10.1.1.1", ["1.1.1.1:5555"], trusted) == "1.1.1.1"
    assert ip("10.1.1.1", ['"1.1.1.1"'], trusted) == "1.1.1.1"
    assert ip("10.1.1.1", ["[2001:db8::5]:443"], trusted) == "2001:db8::/64"
    # IPv6 is keyed per /64; IPv4-mapped IPv6 as plain IPv4.
    assert ip("2001:db8:0:1::7", [], trusted) == "2001:db8:0:1::/64"
    assert ip("2001:db8:0:1:ffff::1", [], []) == "2001:db8:0:1::/64"
    assert ip("::ffff:203.0.113.9", [], trusted) == "203.0.113.9"


def test_ipv6_clients_share_a_bucket_per_64(limiter, fakedb):
    n = config.API_RATE_LIMIT_SEARCH_PER_MIN
    for i in range(n):
        c = TestClient(api.app, client=(f"2001:db8:0:1::{i + 1:x}", 1000))
        assert c.get("/search?q=x").status_code == 200
    same64 = TestClient(api.app, client=("2001:db8:0:1:ffff::1", 1000))
    assert same64.get("/search?q=x").status_code == 429
    other64 = TestClient(api.app, client=("2001:db8:0:2::1", 1000))
    assert other64.get("/search?q=x").status_code == 200


def test_endpoint_429_does_not_spend_global_tokens(limiter, fakedb, client):
    search = config.API_RATE_LIMIT_SEARCH_PER_MIN
    for _ in range(search):
        assert client.get("/search?q=x").status_code == 200
    for _ in range(200):  # a client retrying a limited lookup
        assert client.get("/search?q=x").status_code == 429
    # The rejected retries didn't count: the rest of the global budget is
    # still there for the dashboard.
    for i in range(config.API_RATE_LIMIT_PER_MIN - search):
        assert client.get("/stats/supply").status_code == 200, i
    assert client.get("/stats/supply").status_code == 429


def test_endpoint_limits_apply_under_root_path(limiter, fakedb):
    """uvicorn --root-path /api puts the prefix in scope["path"] too."""

    async def behind_prefix(scope, receive, send):
        if scope["type"] == "http":
            scope = dict(scope, root_path="/api", path="/api" + scope["path"])
        await api.app(scope, receive, send)

    c = TestClient(behind_prefix)
    for _ in range(config.API_RATE_LIMIT_SEARCH_PER_MIN):
        assert c.get("/search?q=x").status_code == 200
    assert c.get("/search?q=x").status_code == 429


def test_token_bucket_refills_with_fake_clock():
    now = [0.0]
    lim = ratelimit.TokenBucketLimiter(60, clock=lambda: now[0])
    for _ in range(60):
        assert lim.acquire("c") is None
    retry = lim.acquire("c")
    assert retry == pytest.approx(1.0)
    now[0] += 1.0
    assert lim.acquire("c") is None
    assert lim.acquire("c") is not None


def test_token_bucket_client_count_is_bounded():
    lim = ratelimit.TokenBucketLimiter(10, max_clients=100)
    for i in range(1000):
        lim.acquire(str(i))
    assert len(lim) == 100


def test_rate_limit_disabled(fakedb, client, monkeypatch):
    monkeypatch.setattr(config, "API_RATE_LIMIT_ENABLED", False)
    for _ in range(config.API_RATE_LIMIT_SEARCH_PER_MIN + 5):
        assert client.get("/search?q=x").status_code == 200


# ----------------------------------------------------------- debug endpoint


def test_cache_stats_endpoint_off_by_default(client):
    assert client.get("/internal/cache-stats").status_code == 404


def test_cache_stats_endpoint(fakedb, client, monkeypatch):
    monkeypatch.setattr(config, "API_DEBUG_ENDPOINTS", True)
    client.get("/stats/supply")
    client.get("/stats/supply")
    r = client.get("/internal/cache-stats")
    assert r.status_code == 200
    assert r.headers["cache-control"] == "no-store"
    stats = r.json()["stats"]
    assert stats["misses"] == 1 and stats["hits"] == 1
    assert set(r.json()) >= {"stats", "latest", "address_status", "lookup"}


# ------------------------------------------------------------------ OpenAPI


def test_openapi_parameters_unchanged():
    """Same query parameters (names, types, defaults, constraints) for every
    endpoint as before the cache decorator was added."""
    snapshot = json.loads(
        (Path(__file__).parent / "testdata" / "openapi_params.json").read_text()
    )
    spec = api.app.openapi()
    current = {
        f"{method.upper()} {path}": op.get("parameters", [])
        for path, ops in spec["paths"].items()
        for method, op in ops.items()
    }
    assert current == snapshot


# --------------------------------------------------------------------- CORS


def test_cors_default_allows_any_origin_without_credentials(fakedb, client):
    assert config.API_CORS_ORIGINS == ["*"]  # the default
    origin = {"Origin": "https://anything.example"}
    responses = [client.get(url, headers=origin) for url in ALL_GETS]
    _address_unknown(fakedb)
    responses.append(client.get("/address?q=1Missing", headers=origin))  # 404
    fakedb.exc = db.PoolTimeout("busy")
    responses.append(client.get("/latest/blocks?limit=3", headers=origin))  # 503
    assert [r.status_code for r in responses] == [200] * len(ALL_GETS) + [404, 503]
    for r in responses:
        assert r.headers["access-control-allow-origin"] == "*"
        assert "access-control-allow-credentials" not in r.headers


def test_cors_preflight_for_get(client):
    h = {
        "Origin": "https://anything.example",
        "Access-Control-Request-Method": "GET",
        "Access-Control-Request-Headers": "if-none-match",
    }
    r = client.options("/search", headers=h)
    assert r.status_code == 200
    assert r.headers["access-control-allow-origin"] == "*"
    assert "GET" in r.headers["access-control-allow-methods"]
    assert "if-none-match" in r.headers["access-control-allow-headers"].lower()
    assert "access-control-allow-credentials" not in r.headers
    # Only GET (and OPTIONS) are allowed.
    bad = client.options(
        "/search", headers={**h, "Access-Control-Request-Method": "POST"}
    )
    assert bad.status_code == 400


# Runs in a fresh interpreter: CORS settings are read when indexer.api is
# imported. /latest/utxos?spent=true runs no SQL, so no database is needed.
_CORS_SCRIPT = """
import json
from fastapi.testclient import TestClient
from indexer import api

# As after the startup probes: no database is touched.
api.SPENT_ROWS = False
c = TestClient(api.app)
url = "/latest/utxos?spent=true"
pre = {"Access-Control-Request-Method": "GET",
       "Access-Control-Request-Headers": "If-None-Match"}
out = {
    "allowed": c.get(url, headers={"Origin": "https://a.example"}),
    "evil": c.get(url, headers={"Origin": "https://evil.example"}),
    "preflight": c.options(url, headers={"Origin": "https://a.example", **pre}),
    "preflight_evil": c.options(
        url, headers={"Origin": "https://evil.example", **pre}),
}
print(json.dumps({k: [r.status_code, dict(r.headers)] for k, r in out.items()}))
"""


def test_cors_origin_list_from_env():
    import os
    import subprocess
    import sys

    r = subprocess.run(
        [sys.executable, "-c", _CORS_SCRIPT],
        cwd=Path(__file__).resolve().parent.parent,
        env={**os.environ, "API_CORS_ORIGINS": " https://a.example, https://b.example"},
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout)

    status, h = out["allowed"]
    assert status == 200
    assert h["access-control-allow-origin"] == "https://a.example"
    assert "origin" in h["vary"].lower()

    status, h = out["evil"]
    assert status == 200  # the response is sent; the browser won't expose it
    assert "access-control-allow-origin" not in h

    status, h = out["preflight"]
    assert status == 200
    assert h["access-control-allow-origin"] == "https://a.example"

    assert out["preflight_evil"][0] == 400

    for status, h in out.values():
        assert "access-control-allow-credentials" not in h
