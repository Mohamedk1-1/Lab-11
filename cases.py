"""Runs the five required cases of results.md and prints what happened."""

import math
import random
import threading
import time

from student import MISSING, LearnedIndex, SharedStore, TieredCache


class FakeClock:
    now = 0.0

    def __call__(self):
        return self.now


def run_threads(function, count=32):
    """Call function from `count` threads at once; return how many got an exception."""
    barrier, errors = threading.Barrier(count), []

    def worker():
        barrier.wait()
        try:
            function()
        except TimeoutError as error:
            errors.append(error)

    threads = [threading.Thread(target=worker) for _ in range(count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return len(errors)


print("Case 1: cold get, then a second server")
store = SharedStore()
a, b = TieredCache(str.upper, store), TieredCache(str.upper, store)
for name, cache in (("A", a), ("A", a), ("B", b), ("B", b)):
    cache.get("p1")
    print(f"  server {name}: {cache.last_tier}")
print("  loads: A =", a.stats["loads"], " B =", b.stats["loads"])

print("Case 2: 32 threads, one key, 0.2 s loader")
for fails in (False, True):
    calls = []

    def slow(key):
        calls.append(key)
        time.sleep(0.2)
        if fails:
            raise TimeoutError
        return "value"

    cache = TieredCache(slow, SharedStore())
    errors = run_threads(lambda: cache.get("hot"))
    print(f"  loader fails={fails}: with single flight: {len(calls)} call(s), {errors} errors")

    calls.clear()
    simple_cache = {}

    def simple_get():                   # check, load, store: no single flight
        if "hot" not in simple_cache:
            simple_cache["hot"] = slow("hot")

    errors = run_threads(simple_get)
    print(f"  loader fails={fails}: without:            {len(calls)} call(s), {errors} errors")

print("Case 3: stale fill race")


class WithoutRule5(TieredCache):
    def _drop(self, key):
        self.l1.delete(key)             # forgets to cancel the load in progress


for kind in (TieredCache, WithoutRule5):
    db, store = {"p": "old"}, SharedStore()
    started, finish = threading.Event(), threading.Event()

    def loader(key):
        value = db[key]
        started.set()
        finish.wait(5)
        return value

    a, b = kind(loader, store), kind(loader, store)
    got = []
    reader = threading.Thread(target=lambda: got.append(a.get("p")))
    reader.start()
    started.wait()
    db["p"] = "new"
    b.invalidate("p")
    finish.set()
    reader.join()
    show = lambda v: "empty" if v is MISSING else v
    print(f"  {kind.__name__}: caller got {got[0]}, L1 = {show(a.l1.get('p'))}, "
          f"L2 = {show(store.get('p'))}, next get = {a.get('p')}")

print("Case 4: missing product, 1,000 lookups")
for negative_ttl in (10, 0):
    clock, db = FakeClock(), {}
    cache = TieredCache(db.get, SharedStore(clock), clock, negative_ttl=negative_ttl)
    for _ in range(1000):
        cache.get("ghost")
    print(f"  negative_ttl={negative_ttl}: {cache.stats['loads']} loader call(s)")
    if negative_ttl:
        db["ghost"] = "created"
        for clock.now in (5, 9.9, 10):
            print(f"    created at t=0, get at t={clock.now}: {cache.get('ghost')}")
        clock.now = 20
        db.clear()
        cache.invalidate("ghost")
        cache.get("ghost")
        db["ghost"] = "created"
        cache.invalidate("ghost")
        print(f"    created and invalidated, get at once: {cache.get('ghost')}")

print("Case 5: learned index, n = 200,000")
rng = random.Random(8)
data = {
    "sequential": range(200_000),
    "uniform": {rng.randrange(10**12) for _ in range(200_000)},
    "lognormal": {int(rng.lognormvariate(0, 2) * 10**9) for _ in range(200_000)},
}
for name, keys in data.items():
    keys = sorted(keys)
    for eps in (8, 64):
        index = LearnedIndex(keys, eps)
        probes = 0
        sample = rng.sample(keys, 5000)
        for k in sample:
            index.lookup(k)
            probes += index.last_probes
        worst = max(abs(index.predict(k) - i) for i, k in enumerate(keys))
        print(f"  {name:10} eps={eps:2}: {len(index.segments):5} segments, {probes / 5000:.2f} probes, "
              f"worst error {worst}, log2(n) = {math.log2(len(keys)):.1f}")
