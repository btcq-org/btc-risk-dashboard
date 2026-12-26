"""In-process response cache for the read-only API.

Every response is the same for every user until the indexer writes the next
block (about every 10 minutes at the chain tip), so the API keeps rendered
responses in memory for a short TTL instead of querying Postgres per request.

Design
------
* ``TTLCache``: one instance per endpoint group (stats, latest, address_status,
  lookup), so a flood of one-off ``/search`` keys can only evict other lookups,
  never the dashboard's stats entries. Each cache is bounded by entry count
  *and* bytes, with LRU eviction, so millions of unique ``q`` values can't grow
  memory past ``max_entries`` / ``max_bytes``.
* Single-flight: on a miss, the first thread for a key becomes the leader and
  runs the loader; later threads for the same key wait on the leader's
  ``threading.Event``. If the leader fails, its waiters get the same exception
  (one failed query, not one per waiter). Only if the leader takes longer
  than ``wait_timeout`` does a waiter run its own load. The per-key flight is
  removed as soon as the leader finishes, so nothing accumulates per key.
* Stale-while-revalidate: an entry past its TTL but younger than
  ``ttl + stale_window`` is still served immediately to every caller except the
  one leader refreshing it. If that refresh fails, the leader also gets the
  stale value (logged), so a DB blip doesn't turn into errors while there is
  usable data.
* Only successful loads are stored. An exception from the loader is re-raised
  and never cached; the next call retries.
* No shared mutable results: ``cached()`` stores the *rendered* response
  (status, JSON body bytes, ETag) in a frozen dataclass. Bytes are immutable,
  so every request can share the same object without copying, and nothing a
  caller does can change what the next caller gets. The JSON is rendered once
  per load instead of once per request.

Multiple workers / hosts
------------------------
The cache lives in each process. With N uvicorn workers there are N
independent caches, so up to N loads per key per TTL reach Postgres (e.g. 4
workers x 1 stats load per minute). That is acceptable at this scale. If it
stops being acceptable (many workers or several hosts), the next step is a
shared cache: the nginx micro-cache in deploy/nginx.conf.example (it
already de-duplicates across workers with ``proxy_cache_lock``), a CDN in front
of it, or Redis behind this module.
"""

from __future__ import annotations

import functools
import hashlib
import logging
import math
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Hashable, Optional

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from starlette.responses import Response

from . import config

logger = logging.getLogger(__name__)

# How often (seconds) cached() logs a one-line stats summary per cache.
STATS_LOG_INTERVAL = 300.0


class _Flight:
    """One in-progress load for a key. Waiters block on ``done``."""

    __slots__ = ("done", "ok", "value", "error")

    def __init__(self):
        self.done = threading.Event()
        self.ok = False
        self.value = None
        self.error = None


class _Entry:
    __slots__ = ("value", "fresh_until", "stale_until", "size", "seq")

    def __init__(self, value, fresh_until, stale_until, size, seq):
        self.value = value
        self.fresh_until = fresh_until
        self.stale_until = stale_until
        self.size = size
        # Order in which the load that produced it *started*: a load never
        # replaces an entry from a load that started after it.
        self.seq = seq


class TTLCache:
    """Thread-safe TTL + LRU cache with single-flight loading and stale serving.

    ``clock`` is injectable (any monotonic ``() -> float``) so tests can move
    time without sleeping.
    """

    def __init__(
        self,
        name: str,
        ttl: float,
        max_entries: int,
        *,
        stale_window: Optional[float] = None,
        max_bytes: Optional[int] = None,
        wait_timeout: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        if ttl < 0:
            raise ValueError(f"cache {name}: ttl must be >= 0, got {ttl}")
        if max_entries < 1:
            raise ValueError(f"cache {name}: max_entries must be >= 1")
        self.name = name
        self.ttl = float(ttl)
        # None = "same as the entry's TTL" (the default stale window).
        self.stale_window = None if stale_window is None else float(stale_window)
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.wait_timeout = wait_timeout
        self.clock = clock
        self._lock = threading.Lock()
        self._data: OrderedDict[Hashable, _Entry] = OrderedDict()
        self._flights: dict[Hashable, _Flight] = {}
        self._bytes = 0
        self._seq = 0
        self._last_log = clock()
        self._reset_counters()

    def _reset_counters(self):
        self.hits = 0  # fresh entry served
        self.stale = 0  # expired entry served while another thread refreshes
        self.misses = 0  # this caller ran the loader
        self.waits = 0  # waited for another thread's load
        self.wait_timeouts = 0  # gave up waiting and loaded itself
        self.evictions = 0  # removed to stay within max_entries / max_bytes
        self.load_errors = 0  # loader raised (nothing cached)
        self.shared_errors = 0  # waiter got the leader's exception
        self.stale_on_error = 0  # loader raised, stale value served instead

    # ------------------------------------------------------------------ API

    def get_or_load(
        self,
        key: Hashable,
        loader: Callable[[], Any],
        *,
        ttl_for: Optional[Callable[[Any], float]] = None,
        size_of: Optional[Callable[[Any], int]] = None,
    ) -> Any:
        """Return the cached value for ``key``, loading it with ``loader()``
        when missing or expired. ``ttl_for(value)`` may give a per-value TTL
        (e.g. shorter for "not found"); ``size_of(value)`` its size in bytes
        for ``max_bytes`` accounting (include the key's size when keys can
        be large: an empty result for a long key is still a long entry)."""
        now = self.clock()
        stale_entry = None
        with self._lock:
            entry = self._data.get(key)
            if entry is not None:
                if now < entry.fresh_until:
                    self._data.move_to_end(key)
                    self.hits += 1
                    return entry.value
                if now < entry.stale_until:
                    stale_entry = entry
                else:
                    self._remove(key)
            flight = self._flights.get(key)
            if flight is None:
                flight = self._flights[key] = _Flight()
                leader = True
                self.misses += 1
            else:
                leader = False
                if stale_entry is not None:
                    # Someone is already refreshing: serve the old value now.
                    self._data.move_to_end(key)
                    self.stale += 1
                    return stale_entry.value
                self.waits += 1

        if not leader:
            if flight.done.wait(self.wait_timeout):
                if flight.ok:
                    return flight.value
                # The leader's query failed. Re-running it from every waiter
                # at once would turn one failure (often an overloaded pool or
                # DB) into a stampede, so they all get the leader's error. The
                # instance is shared: handlers only read its type and fields.
                with self._lock:
                    self.shared_errors += 1
                raise flight.error
            # Leader is still running after wait_timeout (longer than a query
            # can normally take): run our own load rather than wait forever.
            # Not registered as a flight; the result is still stored.
            with self._lock:
                self.wait_timeouts += 1
                self.misses += 1
            return self._load_and_store(key, loader, ttl_for, size_of, None, None)

        return self._load_and_store(key, loader, ttl_for, size_of, flight, stale_entry)

    def peek(self, key: Hashable) -> Any:
        """Return the value if a *fresh* entry exists, else None. Never loads
        or waits, so it is safe to call from the event loop."""
        now = self.clock()
        with self._lock:
            entry = self._data.get(key)
            if entry is None or now >= entry.fresh_until:
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return entry.value

    def clear(self):
        with self._lock:
            self._data.clear()
            self._bytes = 0
            self._reset_counters()

    def __len__(self):
        with self._lock:
            return len(self._data)

    def stats(self) -> dict:
        with self._lock:
            return {
                "entries": len(self._data),
                "max_entries": self.max_entries,
                "bytes": self._bytes,
                "max_bytes": self.max_bytes,
                "ttl": self.ttl,
                "hits": self.hits,
                "stale": self.stale,
                "misses": self.misses,
                "waits": self.waits,
                "wait_timeouts": self.wait_timeouts,
                "evictions": self.evictions,
                "load_errors": self.load_errors,
                "shared_errors": self.shared_errors,
                "stale_on_error": self.stale_on_error,
                "in_flight": len(self._flights),
            }

    def maybe_log_stats(self):
        now = self.clock()
        if now - self._last_log < STATS_LOG_INTERVAL:
            return
        self._last_log = now
        logger.info("cache %s: %s", self.name, self.stats())

    # ------------------------------------------------------------ internals

    def _load_and_store(self, key, loader, ttl_for, size_of, flight, stale_entry):
        with self._lock:
            self._seq += 1
            seq = self._seq
        try:
            value = loader()
        except BaseException as exc:
            with self._lock:
                self.load_errors += 1
                if flight is not None:
                    flight.error = exc
                    self._finish(key, flight)
                serve_stale = (
                    stale_entry is not None and self.clock() < stale_entry.stale_until
                )
                if serve_stale:
                    self.stale_on_error += 1
            if serve_stale:
                logger.warning(
                    "cache %s: refresh failed, serving stale value",
                    self.name,
                    exc_info=True,
                )
                return stale_entry.value
            raise

        ttl = self.ttl if ttl_for is None else float(ttl_for(value))
        size = size_of(value) if size_of is not None else 0
        with self._lock:
            if ttl > 0 and (self.max_bytes is None or size <= self.max_bytes):
                self._store(key, value, ttl, size, seq)
            if flight is not None:
                flight.value = value
                flight.ok = True
                self._finish(key, flight)
        return value

    def _finish(self, key, flight):
        # Called with the lock held. Only remove our own flight.
        if self._flights.get(key) is flight:
            del self._flights[key]
        flight.done.set()

    def stale_for(self, ttl: float) -> float:
        """The stale window of an entry with this TTL."""
        return ttl if self.stale_window is None else self.stale_window

    def _store(self, key, value, ttl, size, seq):
        # Called with the lock held.
        current = self._data.get(key)
        if current is not None and current.seq > seq:
            # A load that started later (a waiter that gave up on this slow
            # one) already stored a newer result: keep it.
            return
        now = self.clock()
        stale = self.stale_for(ttl)
        if current is not None:
            self._remove(key)
        self._data[key] = _Entry(value, now + ttl, now + ttl + stale, size, seq)
        self._bytes += size
        while len(self._data) > self.max_entries or (
            self.max_bytes is not None and self._bytes > self.max_bytes
        ):
            old_key, old = self._data.popitem(last=False)
            self._bytes -= old.size
            self.evictions += 1

    def _remove(self, key):
        old = self._data.pop(key)
        self._bytes -= old.size


# ---------------------------------------------------------------------------
# Endpoint groups
# ---------------------------------------------------------------------------


def _make(name, ttl, max_entries):
    return TTLCache(
        name,
        ttl,
        max_entries,
        stale_window=config.API_CACHE_STALE_SECONDS,
        max_bytes=config.API_CACHE_MAX_MB * 1024 * 1024,
        wait_timeout=config.API_CACHE_WAIT_TIMEOUT,
    )


CACHES: dict[str, TTLCache] = {
    "stats": _make("stats", config.API_CACHE_TTL_STATS, config.API_CACHE_SIZE_STATS),
    "latest": _make(
        "latest", config.API_CACHE_TTL_LATEST, config.API_CACHE_SIZE_LATEST
    ),
    "address_status": _make(
        "address_status",
        config.API_CACHE_TTL_ADDRESS_STATUS,
        config.API_CACHE_SIZE_ADDRESS_STATUS,
    ),
    "lookup": _make(
        "lookup", config.API_CACHE_TTL_LOOKUP, config.API_CACHE_SIZE_LOOKUP
    ),
}


def all_stats() -> dict:
    return {name: c.stats() for name, c in CACHES.items()}


def clear_all():
    for c in CACHES.values():
        c.clear()


# ---------------------------------------------------------------------------
# Rendered responses and the endpoint decorator
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CachedResponse:
    """An immutable rendered response: what the cache stores and shares.

    ``created`` is the cache clock when it was rendered, so the max-age sent
    with it can count down instead of restarting at the full TTL on every hit.
    ``stale`` is the entry's stale window. ``ttl`` 0 means "never store"
    (client errors): sent as ``no-store``.
    """

    status_code: int
    body: bytes
    etag: str
    ttl: float
    stale: float
    created: float
    headers: tuple = ()

    def to_response(self, now: float) -> Response:
        headers = dict(self.headers)
        headers["Cache-Control"] = cache_control(
            self.ttl, now - self.created, self.stale
        )
        if self.ttl > 0:
            headers["ETag"] = self.etag
        return Response(
            content=self.body,
            status_code=self.status_code,
            media_type="application/json",
            headers=headers,
        )


def cache_control(ttl: float, age: float = 0.0, stale: Optional[float] = None) -> str:
    """Cache-Control for an entry ``age`` seconds into a ``ttl``-second life
    with a ``stale``-second stale window (default: same as ``ttl``).

    max-age is the freshness left, not the full TTL, and both
    stale-while-revalidate and stale-if-error are the entry's stale window.
    So a browser or proxy never uses a response for longer than this cache
    would (ttl + stale window), whether refreshing or while the API is
    failing. A stale window of 0 sends neither. An entry past its TTL (served
    stale while another request refreshes it) gets max-age=0, so it isn't
    stored again.
    """
    if ttl <= 0:
        return "no-store"
    left = ttl - age
    if left <= 0:
        return "public, max-age=0"
    cc = f"public, max-age={min(int(ttl), math.ceil(left))}"
    s = int(ttl if stale is None else stale)
    if s > 0:
        cc += f", stale-while-revalidate={s}, stale-if-error={s}"
    return cc


def _render(
    status_code: int,
    content: Any,
    ttl: float,
    stale: float,
    created: float,
    headers=None,
) -> CachedResponse:
    # Same serialization FastAPI applies to a plain return value with no
    # response_model (jsonable_encoder, then JSONResponse), so bodies are
    # byte-for-byte what the endpoints returned before.
    body = JSONResponse(content=jsonable_encoder(content)).body
    # Weak ETag: GZipMiddleware may re-encode the body, which keeps it
    # semantically (not byte-) identical.
    etag = 'W/"' + hashlib.blake2b(body, digest_size=16).hexdigest() + '"'
    return CachedResponse(
        status_code, body, etag, ttl, stale, created, tuple((headers or {}).items())
    )


def normalize_q(kwargs: dict) -> dict:
    """Strip surrounding whitespace from ``q`` (the key and the query both use
    the stripped value, so they can't disagree). Not lowercased: bech32 is
    case-insensitive, but base58 addresses and txids are not. A ``q`` that is
    only whitespace is left as is (stripping would make it empty)."""
    q = kwargs.get("q")
    if isinstance(q, str) and q.strip():
        kwargs = dict(kwargs, q=q.strip())
    return kwargs


# Rough fixed cost per entry (key tuple, entry object, dataclass, dict slot).
ENTRY_OVERHEAD = 400


def key_size(key: tuple) -> int:
    """Approximate bytes a cache key holds: its string values plus a fixed
    per-entry overhead. Used so that many small results under long keys
    can't hold more memory than max_bytes."""
    name, params = key
    n = ENTRY_OVERHEAD + len(name)
    for k, v in params:
        n += len(k) + (len(v.encode()) if isinstance(v, str) else 8)
    return n


def make_key(name: str, kwargs: dict) -> tuple:
    """Endpoint name + validated parameters sorted by name. Built from the
    parsed values, not the raw query string, so parameter order (and e.g.
    ``limit=020`` vs ``limit=20``) doesn't create separate entries."""
    return (name, tuple(sorted(kwargs.items())))


def cached(
    group: str,
    *,
    normalize: Optional[Callable[[dict], dict]] = None,
    cache_not_found: bool = False,
    is_not_found: Optional[Callable[[Any], bool]] = None,
):
    """Cache a sync FastAPI endpoint's response in ``CACHES[group]``.

    ``functools.wraps`` keeps ``__wrapped__``, so FastAPI reads the original
    signature: query parameters, their validation and /docs are unchanged.
    The wrapper is ``async``: a fresh hit is answered on the event loop with
    no thread hop; anything else (miss, stale, waiting for another thread's
    load, the DB query) runs in the thread pool exactly like the plain sync
    endpoint did.

    ``cache_not_found``: a 404 HTTPException is stored for
    API_CACHE_TTL_NEGATIVE seconds (and sent with a matching Cache-Control).
    ``is_not_found(result)``: a 200 result that means "nothing found" (e.g. an
    empty /search) gets the same short TTL. Any other 4xx HTTPException is
    rendered exactly like FastAPI's handler would and returned with ttl 0
    (``no-store``, never stored): it is the request's fault, not a failed load.
    Everything else (5xx, DB errors) propagates uncached.

    A group whose TTL is 0 is not cached at all (responses are no-store).
    """
    cache = CACHES[group]

    def decorator(func):
        name = func.__name__

        def load(kwargs):
            now = cache.clock()
            try:
                result = func(**kwargs)
            except HTTPException as exc:
                if exc.status_code >= 500:
                    raise
                if cache_not_found and exc.status_code == 404 and not exc.headers:
                    ttl = config.API_CACHE_TTL_NEGATIVE
                else:
                    ttl = 0
                # Same body/headers as FastAPI's http_exception_handler.
                return _render(
                    exc.status_code,
                    {"detail": exc.detail},
                    ttl,
                    cache.stale_for(ttl),
                    now,
                    exc.headers,
                )
            if is_not_found is not None and is_not_found(result):
                ttl = config.API_CACHE_TTL_NEGATIVE
            else:
                ttl = cache.ttl
            return _render(200, result, ttl, cache.stale_for(ttl), now)

        def enabled():
            return config.API_CACHE_ENABLED and cache.ttl > 0

        def slow_path(kwargs, key):
            if not enabled():
                return load(kwargs)
            # The key holds the raw parameters (e.g. a long q), and an empty
            # result's body is tiny, so the key counts toward max_bytes too.
            overhead = key_size(key)
            value = cache.get_or_load(
                key,
                lambda: load(kwargs),
                ttl_for=lambda v: v.ttl,
                size_of=lambda v: len(v.body) + overhead,
            )
            cache.maybe_log_stats()
            return value

        @functools.wraps(func)
        async def wrapper(**kwargs):
            if normalize is not None:
                kwargs = normalize(kwargs)
            key = make_key(name, kwargs)
            on = enabled()
            value = cache.peek(key) if on else None
            if value is None:
                value = await run_in_threadpool(slow_path, kwargs, key)
            response = value.to_response(cache.clock())
            if not on:
                response.headers["Cache-Control"] = "no-store"
            return response

        wrapper.cache = cache
        return wrapper

    return decorator


# ---------------------------------------------------------------------------
# HTTP cache headers
# ---------------------------------------------------------------------------


def _etag_matches(if_none_match: str, etag: str) -> bool:
    # Weak comparison (RFC 9110 13.1.2): ignore the W/ prefix on both sides.
    if if_none_match.strip() == "*":
        return True
    want = etag.removeprefix("W/")
    return any(t.strip().removeprefix("W/") == want for t in if_none_match.split(","))


_KEEP_ON_304 = {b"cache-control", b"etag", b"vary", b"date", b"expires"}


def _not_modified_headers(headers):
    """Headers for a 304 built from the 200's headers.

    RFC 9110 15.4.5: a 304 carries the Vary the 200 would have. The 200's
    ``Vary: Accept-Encoding`` is added later by GZipMiddleware (outside this
    middleware) and only when it compresses a body, which a 304 doesn't have.
    So add it here: a cached response may be served gzipped, and a cache
    refreshing its stored copy from this 304 must keep keying on encoding.
    """
    kept = [(k, v) for k, v in headers if k.lower() in _KEEP_ON_304]
    vary = [
        t.strip()
        for k, v in kept
        if k.lower() == b"vary"
        for t in v.decode("latin-1").split(",")
        if t.strip()
    ]
    lowered = {t.lower() for t in vary}
    if "accept-encoding" not in lowered and "*" not in lowered:
        kept = [(k, v) for k, v in kept if k.lower() != b"vary"]
        value = ", ".join([*vary, "Accept-Encoding"])
        kept.append((b"vary", value.encode("latin-1")))
    return kept


class CacheHeadersMiddleware:
    """Response-header rules for the whole API.

    * 4xx/5xx without a Cache-Control of their own get ``no-store``, so
      proxies and browsers never keep an error. (The cached 404s from
      ``cached(cache_not_found=True)`` already carry ``public, max-age=...``.)
    * A 200 whose ETag matches the request's ``If-None-Match`` becomes a
      bodiless 304 with the same validators and caching headers.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        inm = None
        for k, v in scope.get("headers", []):
            if k == b"if-none-match":
                inm = v.decode("latin-1")
        not_modified = False

        async def send_wrapper(message):
            nonlocal not_modified
            if message["type"] == "http.response.start":
                status = message["status"]
                headers = list(message.get("headers", []))
                names = {k.lower() for k, _ in headers}
                if status >= 400 and b"cache-control" not in names:
                    headers.append((b"cache-control", b"no-store"))
                elif status == 200 and inm is not None and b"etag" in names:
                    etag = next(
                        v.decode("latin-1") for k, v in headers if k.lower() == b"etag"
                    )
                    if _etag_matches(inm, etag):
                        not_modified = True
                        status = 304
                        headers = _not_modified_headers(headers)
                message = dict(message, status=status, headers=headers)
            elif message["type"] == "http.response.body" and not_modified:
                if message.get("more_body", False):
                    return  # drop the body; send one empty final chunk below
                message = {"type": "http.response.body", "body": b""}
            await send(message)

        await self.app(scope, receive, send_wrapper)
