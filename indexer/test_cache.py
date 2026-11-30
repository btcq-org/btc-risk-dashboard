"""TTLCache unit tests. Time is an injectable fake clock: nothing here sleeps
to make an entry expire."""

import threading

import pytest

from indexer.cache import TTLCache, make_key, normalize_q


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class CountingLoader:
    def __init__(self, value="v"):
        self.calls = 0
        self.value = value

    def __call__(self):
        self.calls += 1
        return f"{self.value}{self.calls}"


def wait_until(pred, timeout=5.0):
    """Wait (on an Event, in small steps) until pred() holds."""
    ev = threading.Event()
    for _ in range(int(timeout / 0.005)):
        if pred():
            return
        ev.wait(0.005)
    raise AssertionError("condition not reached")


@pytest.fixture
def clock():
    return FakeClock()


def test_hit_then_ttl_expiry_then_stale_window_expiry(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    load = CountingLoader()
    assert c.get_or_load("k", load) == "v1"
    clock.advance(59.9)
    assert c.get_or_load("k", load) == "v1"
    assert load.calls == 1
    clock.advance(0.2)  # past TTL: this caller refreshes (no one else is)
    assert c.get_or_load("k", load) == "v2"
    assert load.calls == 2
    # Past ttl + stale window (default = ttl): the entry is gone entirely.
    clock.advance(200)
    assert c.peek("k") is None
    assert c.get_or_load("k", load) == "v3"
    s = c.stats()
    assert (s["hits"], s["misses"]) == (1, 3)


def test_per_value_ttl(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    load = CountingLoader()
    c.get_or_load("k", load, ttl_for=lambda v: 10)
    clock.advance(11)
    assert c.peek("k") is None
    c.get_or_load("k", load, ttl_for=lambda v: 10)
    assert load.calls == 2


def test_zero_ttl_value_is_not_stored(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    load = CountingLoader()
    c.get_or_load("k", load, ttl_for=lambda v: 0)
    c.get_or_load("k", load, ttl_for=lambda v: 0)
    assert load.calls == 2
    assert len(c) == 0


def test_single_flight_50_threads_one_load(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    gate = threading.Event()
    calls = []

    def loader():
        calls.append(1)
        assert gate.wait(10)
        return {"answer": 42}

    results = [None] * 50
    start = threading.Barrier(50)

    def worker(i):
        start.wait()
        results[i] = c.get_or_load("same", loader)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    # 1 leader in the loader, 49 waiting on its Event.
    wait_until(lambda: c.stats()["waits"] == 49)
    gate.set()
    for t in threads:
        t.join(10)
    assert len(calls) == 1
    assert all(r is results[0] for r in results)
    assert results[0] == {"answer": 42}
    assert c.stats()["in_flight"] == 0  # per-key flight cleaned up


def test_stale_while_revalidate_does_not_block_others(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    c.get_or_load("k", lambda: "old")
    clock.advance(61)  # expired, within the stale window

    gate = threading.Event()
    refreshes = []

    def slow_refresh():
        refreshes.append(1)
        assert gate.wait(10)
        return "new"

    leader_result = []
    t = threading.Thread(
        target=lambda: leader_result.append(c.get_or_load("k", slow_refresh))
    )
    t.start()
    wait_until(lambda: c.stats()["in_flight"] == 1)

    def must_not_load():
        raise AssertionError("second loader ran")

    # While the leader is refreshing, everyone else gets the stale value
    # immediately (the leader is still blocked on the gate).
    for _ in range(20):
        assert c.get_or_load("k", must_not_load) == "old"
    assert c.stats()["stale"] == 20

    gate.set()
    t.join(10)
    assert leader_result == ["new"]
    assert c.get_or_load("k", must_not_load) == "new"
    assert refreshes == [1]


def test_loader_exception_is_not_cached_and_next_call_retries(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    attempts = []

    def flaky():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("db down")
        return "ok"

    with pytest.raises(RuntimeError):
        c.get_or_load("k", flaky)
    assert len(c) == 0
    assert c.stats()["in_flight"] == 0
    assert c.get_or_load("k", flaky) == "ok"
    assert len(attempts) == 2
    assert c.stats()["load_errors"] == 1


def test_failed_refresh_serves_stale(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    c.get_or_load("k", lambda: "old")
    clock.advance(61)

    def boom():
        raise RuntimeError("db down")

    assert c.get_or_load("k", boom) == "old"
    assert c.stats()["stale_on_error"] == 1
    # Past the stale window, the error surfaces.
    clock.advance(100)
    with pytest.raises(RuntimeError):
        c.get_or_load("k", boom)


def test_waiter_falls_through_after_timeout(clock):
    c = TTLCache("t", ttl=60, max_entries=10, wait_timeout=0.05, clock=clock)
    gate = threading.Event()
    t = threading.Thread(
        target=c.get_or_load, args=("k", lambda: gate.wait(10) and "leader")
    )
    t.start()
    wait_until(lambda: c.stats()["in_flight"] == 1)
    # Leader is stuck; this caller stops waiting and runs its own query.
    assert c.get_or_load("k", lambda: "own") == "own"
    assert c.stats()["wait_timeouts"] == 1
    gate.set()
    t.join(10)
    assert c.stats()["in_flight"] == 0


def test_waiters_get_leader_error_without_reloading(clock):
    """A failed leader must not turn into one query per waiter (a stampede
    on a DB that is already failing): waiters get the leader's error."""
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    gate = threading.Event()

    def failing_leader():
        assert gate.wait(10)
        raise RuntimeError("boom")

    def must_not_load():
        raise AssertionError("waiter ran its own load")

    errors = []

    def call(loader):
        try:
            c.get_or_load("k", loader)
        except RuntimeError as e:
            errors.append(str(e))

    t = threading.Thread(target=call, args=(failing_leader,))
    t.start()
    wait_until(lambda: c.stats()["in_flight"] == 1)
    waiters = [threading.Thread(target=call, args=(must_not_load,)) for _ in range(5)]
    for w in waiters:
        w.start()
    wait_until(lambda: c.stats()["waits"] == 5)
    gate.set()
    for th in [t, *waiters]:
        th.join(10)
    assert errors == ["boom"] * 6
    s = c.stats()
    assert (s["load_errors"], s["shared_errors"], s["in_flight"]) == (1, 5, 0)
    # Nothing was cached: the next call loads again.
    assert c.get_or_load("k", lambda: "ok") == "ok"


def test_ttl_zero_allowed_negative_rejected():
    c = TTLCache("t", ttl=0, max_entries=10)
    load = CountingLoader()
    c.get_or_load("k", load)
    c.get_or_load("k", load)
    assert load.calls == 2 and len(c) == 0
    with pytest.raises(ValueError):
        TTLCache("t", ttl=-1, max_entries=10)


def test_slow_load_does_not_overwrite_a_newer_result(clock):
    """A waiter gives up on a slow leader and stores a newer result; when the
    slow leader finally finishes, its older result must not replace it."""
    c = TTLCache("t", ttl=60, max_entries=10, wait_timeout=0.05, clock=clock)
    gate = threading.Event()
    leader_got = []

    def slow_old():
        assert gate.wait(10)
        return "old"

    t = threading.Thread(target=lambda: leader_got.append(c.get_or_load("k", slow_old)))
    t.start()
    wait_until(lambda: c.stats()["in_flight"] == 1)
    assert c.get_or_load("k", lambda: "new") == "new"  # waiter timed out
    gate.set()
    t.join(10)
    assert leader_got == ["old"]  # the leader's own caller still gets its result
    assert c.peek("k") == "new"


def test_lru_limit_holds():
    c = TTLCache("t", ttl=60, max_entries=100)
    for i in range(200):
        c.get_or_load(i, lambda i=i: i)
        if i >= 1:
            c.peek(0)  # keep key 0 recently used
    assert len(c) == 100
    assert c.stats()["evictions"] == 100
    assert c.peek(0) == 0  # survived because it was used
    assert c.peek(1) is None  # oldest unused went first
    assert c.peek(199) == 199


def test_byte_limit_holds():
    c = TTLCache("t", ttl=60, max_entries=1000, max_bytes=1000)
    for i in range(50):
        c.get_or_load(i, lambda: b"x" * 100, size_of=len)
    s = c.stats()
    assert s["entries"] == 10 and s["bytes"] == 1000
    # A single value larger than the limit is returned but not stored.
    assert c.get_or_load("big", lambda: b"y" * 5000, size_of=len) == b"y" * 5000
    assert c.peek("big") is None


def test_clear_resets_entries_and_counters(clock):
    c = TTLCache("t", ttl=60, max_entries=10, clock=clock)
    c.get_or_load("k", lambda: 1)
    c.clear()
    assert len(c) == 0 and c.stats()["misses"] == 0


# --------------------------------------------------------------------- keys


def test_key_ignores_param_order():
    a = make_key("ep", {"limit": 20, "spent": False})
    b = make_key("ep", {"spent": False, "limit": 20})
    assert a == b
    assert hash(a) == hash(b)


def test_key_differs_by_value_and_endpoint():
    assert make_key("ep", {"limit": 20}) != make_key("ep", {"limit": 21})
    assert make_key("a", {"limit": 20}) != make_key("b", {"limit": 20})
    assert make_key("ep", {"reused": None}) != make_key("ep", {"reused": False})


def test_normalize_q_strips_whitespace_but_keeps_case():
    assert normalize_q({"q": "  1AbC\t\n"}) == {"q": "1AbC"}
    assert make_key("s", normalize_q({"q": " abc "})) == make_key("s", {"q": "abc"})
    assert make_key("s", normalize_q({"q": "ABC"})) != make_key("s", {"q": "abc"})
    # Whitespace-only stays as is (stripping would make it empty).
    assert normalize_q({"q": "   "}) == {"q": "   "}
    assert normalize_q({"limit": 5}) == {"limit": 5}
