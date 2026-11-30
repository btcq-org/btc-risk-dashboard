"""Load test for the API: dashboard traffic plus address/tx lookups.

Mix (by task weight):
  ~70%  dashboard: /stats/*, /address/stats, /latest/*
  ~20%  /search and /address over a pool of ~1,000 addresses/txids (~10% missing)
  ~10%  /address/status with varied filters and pages

Install and run (locust is not in requirements.txt):

    pip install locust
    locust -f scripts/loadtest/locustfile.py --headless -H http://127.0.0.1:8000 \\
        -u 1000 -r 100 -t 60s --csv /tmp/run

Each simulated user sends its own X-Forwarded-For address. Run the API with
API_TRUSTED_PROXIES=127.0.0.1 so they count as 1,000 distinct clients for the
per-IP rate limits (without it every user shares the locust machine's IP and
the limits reject almost everything, which is correct but not what this
measures).

Address pool: LOADTEST_POOL_FILE=path (one address or txid per line) for a
real database. Without it the pool matches the synthetic seed used in
development: addresses 'addr<N>' and txids md5(N) || md5(N+1).
"""

import hashlib
import os
import random

from locust import FastHttpUser, between, task

POOL_SIZE = 1000


def _synthetic_pool(rng):
    pool = []
    # 600 addresses, skewed towards low N (the seed gives them more outputs).
    for _ in range(600):
        n = 1 + int(rng.random() ** 3 * 1_999_999)
        pool.append("addr" + str(n))
    # 300 txids that exist.
    for _ in range(300):
        g = rng.randint(1, 3_000_000)
        pool.append(
            hashlib.md5(str(g).encode()).hexdigest()
            + hashlib.md5(str(g + 1).encode()).hexdigest()
        )
    # 100 that don't (typos, unknown addresses, unknown txids).
    for i in range(50):
        pool.append(f"bc1qmissing{i:04d}")
        pool.append(hashlib.sha256(f"missing{i}".encode()).hexdigest())
    return pool


def _load_pool():
    rng = random.Random(42)
    path = os.getenv("LOADTEST_POOL_FILE")
    if path:
        with open(path) as f:
            items = [line.strip() for line in f if line.strip()]
        rng.shuffle(items)
        return items[:POOL_SIZE]
    return _synthetic_pool(rng)


POOL = _load_pool()
# A few lookups are much more popular than the rest (shared links, the
# dashboard's "biggest address"): Zipf-like weights over the pool.
POOL_WEIGHTS = [1.0 / (i + 1) ** 0.8 for i in range(len(POOL))]

SCRIPT_TYPES = ["P2WPKH", "P2PKH", "P2SH", "P2TR", "P2WSH", "P2PK"]


class DashboardUser(FastHttpUser):
    wait_time = between(0.5, 2.0)

    def on_start(self):
        # Unique per user; see the module docstring.
        n = random.randint(0, 2**24 - 1)
        self.headers = {
            "X-Forwarded-For": f"10.{n >> 16}.{(n >> 8) & 255}.{n & 255}",
            "Accept-Encoding": "gzip",
        }

    def _get(self, path, name=None, ok=(200,)):
        with self.client.get(
            path, headers=self.headers, name=name or path, catch_response=True
        ) as r:
            if r.status_code in ok:
                r.success()
            else:
                r.failure(f"HTTP {r.status_code}")

    # ------------------------------------------------------ dashboard (70)

    @task(15)
    def stats_overview(self):
        self._get("/stats/overview")

    @task(12)
    def stats_supply(self):
        self._get("/stats/supply")

    @task(10)
    def address_stats(self):
        self._get("/address/stats")

    @task(12)
    def latest_blocks(self):
        self._get(
            "/latest/blocks?limit=" + random.choice(["10", "20", "20", "20"]),
            name="/latest/blocks",
        )

    @task(11)
    def latest_utxos(self):
        q = random.choice(["limit=20", "limit=20", "limit=50", "limit=20&spent=false"])
        self._get("/latest/utxos?" + q, name="/latest/utxos")

    @task(10)
    def latest_addresses(self):
        q = random.choice(["", "", "?limit=150", "?limit=500"])
        self._get("/latest/addresses" + q, name="/latest/addresses")

    # ---------------------------------------------------------- lookups (20)

    def _pick(self):
        return random.choices(POOL, weights=POOL_WEIGHTS)[0]

    @task(14)
    def search(self):
        self._get("/search?q=" + self._pick(), name="/search")

    @task(6)
    def address(self):
        # 404 is the normal answer for most addresses (see the endpoint).
        self._get("/address?q=" + self._pick(), name="/address", ok=(200, 404))

    # -------------------------------------------------- address/status (10)

    @task(10)
    def address_status(self):
        params = []
        r = random.random()
        if r < 0.4:
            params.append("script_type=" + random.choice(SCRIPT_TYPES))
        elif r < 0.6:
            params.append("reused=" + random.choice(["true", "false"]))
        elif r < 0.7:
            params.append("script_type=" + random.choice(SCRIPT_TYPES))
            params.append("reused=" + random.choice(["true", "false"]))
        limit = random.choice([50, 100, 100, 100, 1000])
        page = min(int(random.expovariate(0.7)), 20)  # mostly page 0-2
        params.append(f"limit={limit}")
        # API_MAX_OFFSET (default 10000) caps how deep pages go.
        params.append(f"offset={min(page * limit, 10000 - limit)}")
        self._get("/address/status?" + "&".join(params), name="/address/status")
