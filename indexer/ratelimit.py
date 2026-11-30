"""Per-client-IP rate limiting for the API (token buckets, in memory).

Why not slowapi: it needs a ``request: Request`` parameter in every limited
endpoint (and a ``Response`` one to set headers), runs inside the endpoint, and
adds a dependency; this ASGI middleware is ~100 lines, runs before routing and
before the response cache, and leaves endpoint signatures alone.

Each limit is a token bucket per client: capacity = the per-minute limit,
refilled continuously at limit/60 tokens per second. Every request takes a
token from the global bucket; /search, /address and /address/status also take
one from their own bucket. An empty bucket -> 429 with ``Retry-After`` (seconds
until a token is back). A request rejected by its endpoint bucket gives its
global token back, so retrying a limited /search doesn't also lock the client
out of the dashboard endpoints.

Limits of this approach
-----------------------
* Buckets live in each worker process. With N uvicorn workers, a client's
  requests are spread over N independent buckets, so it effectively gets up to
  N x the limit. That makes these limits a per-process safety net; the real
  enforcement belongs at the reverse proxy (``limit_req`` / ``limit_conn`` in
  deploy/nginx.conf.example), which sees every request.
* At most ``MAX_CLIENTS`` buckets are kept per limit (least recently used are
  dropped), so memory is bounded; a dropped client simply starts with a full
  bucket again.

Client IP
---------
The key is the socket peer address. ``X-Forwarded-For`` is read only when that
peer is in API_TRUSTED_PROXIES; otherwise any client could send a fake header
and get a fresh bucket per request. IPv6 clients are keyed on their /64
(``IPV6_PREFIX``): a single host normally controls a whole /64, so keying on
the full address would let it rotate addresses for a fresh bucket each time. (If uvicorn runs with ``--proxy-headers
--forwarded-allow-ips=<proxy>``, it already rewrites the peer to the real
client before this middleware runs; either mechanism works.)
"""

from __future__ import annotations

import ipaddress
import math
import threading
import time
from collections import OrderedDict
from typing import Callable, Iterable, Optional

from starlette.responses import JSONResponse

from . import config

MAX_CLIENTS = 100_000
# IPv6 clients share one bucket per /IPV6_PREFIX network.
IPV6_PREFIX = 64


class TokenBucketLimiter:
    """Token buckets keyed by client, ``per_minute`` requests per minute."""

    def __init__(
        self,
        per_minute: int,
        *,
        max_clients: int = MAX_CLIENTS,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.capacity = float(per_minute)
        self.rate = per_minute / 60.0  # tokens per second
        self.max_clients = max_clients
        self.clock = clock
        self._lock = threading.Lock()
        # client -> (tokens, last_refill_time), in LRU order
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def acquire(self, client: str) -> Optional[float]:
        """Take one token. Returns None if allowed, else seconds to wait."""
        now = self.clock()
        with self._lock:
            tokens, last = self._buckets.pop(client, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - last) * self.rate)
            if tokens >= 1.0:
                tokens -= 1.0
                retry = None
            else:
                retry = (1.0 - tokens) / self.rate
            self._buckets[client] = (tokens, now)
            if len(self._buckets) > self.max_clients:
                self._buckets.popitem(last=False)
        return retry

    def refund(self, client: str):
        """Give back the token the last ``acquire`` took."""
        with self._lock:
            bucket = self._buckets.get(client)
            if bucket is not None:
                tokens, last = bucket
                self._buckets[client] = (min(self.capacity, tokens + 1.0), last)

    def reset(self):
        with self._lock:
            self._buckets.clear()

    def __len__(self):
        return len(self._buckets)


def parse_networks(spec: str):
    nets = []
    for part in spec.split(","):
        part = part.strip()
        if part:
            nets.append(ipaddress.ip_network(part, strict=False))
    return nets


def _ip(value: str):
    """Parse an address as proxies write it in X-Forwarded-For: bare IPv4/IPv6,
    ``ip:port``, ``[ipv6]`` or ``[ipv6]:port``, optionally quoted."""
    v = value.strip().strip('"')
    if v.startswith("["):
        v = v[1 : v.find("]")] if "]" in v else v
    elif v.count(":") == 1:
        v = v.split(":", 1)[0]
    try:
        addr = ipaddress.ip_address(v)
    except ValueError:
        return None
    if addr.version == 6 and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped
    return addr


def _key(addr) -> str:
    if addr.version == 6:
        return str(ipaddress.ip_network(f"{addr}/{IPV6_PREFIX}", strict=False))
    return str(addr)


def client_ip(peer: Optional[str], xff_values: Iterable[str], trusted) -> str:
    """The rate-limit key for a request.

    ``peer`` is the socket peer. If it is a trusted proxy, walk
    X-Forwarded-For from the right (the entry our proxy appended) and return
    the first address that isn't itself a trusted proxy; entries to the left
    of that were written by the client and are never used. An entry that isn't
    an address (e.g. ``unknown``) is used as the key as written, rather than
    falling back to the proxy's address, which would put every client of that
    proxy in one bucket. IPv6 keys are the client's /64.
    """
    peer = peer or "unknown"
    addr = _ip(peer)
    if addr is None:
        return peer
    if not trusted or not any(addr in n for n in trusted):
        return _key(addr)
    hops = [h.strip() for v in xff_values for h in v.split(",") if h.strip()]
    current = addr
    for hop in reversed(hops):
        hop_addr = _ip(hop)
        if hop_addr is None:
            return hop  # set by our proxy chain; don't look further left
        current = hop_addr
        if not any(hop_addr in n for n in trusted):
            break
    return _key(current)


class RateLimitMiddleware:
    """ASGI middleware: global + per-path token buckets per client IP."""

    def __init__(self, app, *, clock: Callable[[], float] = time.monotonic):
        self.app = app
        self.trusted = parse_networks(config.API_TRUSTED_PROXIES)
        self.global_limiter = (
            TokenBucketLimiter(config.API_RATE_LIMIT_PER_MIN, clock=clock)
            if config.API_RATE_LIMIT_PER_MIN > 0
            else None
        )
        search = config.API_RATE_LIMIT_SEARCH_PER_MIN
        status = config.API_RATE_LIMIT_ADDRESS_STATUS_PER_MIN
        # /search and /address get separate buckets of the same size.
        self.path_limiters = {}
        if search > 0:
            self.path_limiters["/search"] = TokenBucketLimiter(search, clock=clock)
            self.path_limiters["/address"] = TokenBucketLimiter(search, clock=clock)
        if status > 0:
            self.path_limiters["/address/status"] = TokenBucketLimiter(
                status, clock=clock
            )
        LIMITERS.append(self)

    def reset(self):
        for lim in [self.global_limiter, *self.path_limiters.values()]:
            if lim is not None:
                lim.reset()

    async def __call__(self, scope, receive, send):
        if (
            scope["type"] != "http"
            or scope["method"] == "OPTIONS"  # CORS preflight
            or not config.API_RATE_LIMIT_ENABLED
        ):
            return await self.app(scope, receive, send)

        client = scope.get("client")
        xff = [
            v.decode("latin-1")
            for k, v in scope.get("headers", [])
            if k == b"x-forwarded-for"
        ]
        key = client_ip(client[0] if client else None, xff, self.trusted)

        # Match the route path: with --root-path, scope["path"] includes the
        # prefix (Starlette's router strips it the same way).
        path = scope["path"]
        root = scope.get("root_path", "")
        if root and path.startswith(root):
            path = path[len(root) :] or "/"

        retry = None
        if self.global_limiter is not None:
            retry = self.global_limiter.acquire(key)
        path_limiter = self.path_limiters.get(path)
        if retry is None and path_limiter is not None:
            retry = path_limiter.acquire(key)
            if retry is not None and self.global_limiter is not None:
                self.global_limiter.refund(key)

        if retry is None:
            return await self.app(scope, receive, send)
        response = JSONResponse(
            status_code=429,
            content={"detail": "rate limit exceeded"},
            headers={
                "Retry-After": str(max(1, math.ceil(retry))),
                "Cache-Control": "no-store",
            },
        )
        await response(scope, receive, send)


# Every RateLimitMiddleware instance, so tests can reset their buckets.
LIMITERS: list[RateLimitMiddleware] = []


def reset_all():
    for m in LIMITERS:
        m.reset()
