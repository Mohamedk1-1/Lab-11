"""Practice 11: two-tier cache, learned index and a simple recommender."""

import bisect
import math
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future

MISSING = object()          # "no entry" marker returned by SharedStore.get


# ===================================================== Part A: the two-tier cache
class SharedStore:
    """The L2 tier (like Redis), shared by every TieredCache. Thread-safe."""

    def __init__(self, clock=time.monotonic, max_keys=None):
        self.clock = clock
        self.max_keys = max_keys
        self.data = OrderedDict()       # key -> (value, expiry time); oldest use first
        self.callbacks = []
        self.lock = threading.RLock()

    def _remove_expired(self):
        now = self.clock()
        for key in [k for k, (_, expiry) in self.data.items() if expiry <= now]:
            del self.data[key]

    def get(self, key):
        with self.lock:
            if self.ttl(key) <= 0:
                self.data.pop(key, None)
                return MISSING
            self.data.move_to_end(key)              # now the most recently used
            return self.data[key][0]

    def ttl(self, key):
        """Seconds the key has left (0 if absent, infinity if it never expires)."""
        with self.lock:
            if key not in self.data:
                return 0
            return self.data[key][1] - self.clock()

    def set(self, key, value, ttl=None) -> None:
        with self.lock:
            expiry = math.inf if ttl is None else self.clock() + ttl
            self.data[key] = (value, expiry)
            self.data.move_to_end(key)
            if self.max_keys is not None and len(self.data) > self.max_keys:
                self._remove_expired()              # expired keys go first
                while len(self.data) > self.max_keys:
                    self.data.popitem(last=False)   # then the least recently used

    def delete(self, key) -> bool:
        with self.lock:
            was_live = self.ttl(key) > 0
            self.data.pop(key, None)
            return was_live

    def subscribe(self, callback) -> None:
        with self.lock:
            self.callbacks.append(callback)

    def publish(self, message) -> None:
        with self.lock:
            callbacks = list(self.callbacks)
        for callback in callbacks:
            callback(message)


class TieredCache:
    """One application server's cache: L1 (in process) -> L2 (SharedStore) -> loader."""

    def __init__(self, loader, store, clock=time.monotonic, l1_size=128, l1_ttl=5.0, l2_ttl=60.0,
                 negative_ttl=10.0):
        self.stats = {"l1_hits": 0, "l2_hits": 0, "loads": 0, "negative_hits": 0}
        self.last_tier = None
        self.loader = loader
        self.store = store
        self.l1 = SharedStore(clock, l1_size)       # L1 needs the same TTL + LRU rules
        self.l1_ttl, self.l2_ttl, self.negative_ttl = l1_ttl, l2_ttl, negative_ttl
        self.loading = {}                           # key -> Future of the load in progress
        # All servers use the store's lock, so an invalidation is one atomic step.
        # The loader is always called without the lock.
        self.lock = store.lock
        store.subscribe(self._drop)

    def _drop(self, key):
        """Another server (or this one) changed the key."""
        with self.lock:
            self.l1.delete(key)
            self.loading.pop(key, None)             # a load in progress is now stale

    def _fill(self, key, value):
        """Write a value to both tiers. None means "not in the database"."""
        missing = value is None
        self.store.set(key, value, self.negative_ttl if missing else self.l2_ttl)
        self.l1.set(key, value, self.negative_ttl if missing else self.l1_ttl)

    def _hit(self, tier, value):
        self.last_tier = tier
        self.stats[tier.lower() + "_hits"] += 1
        if value is None:
            self.stats["negative_hits"] += 1
        return value

    def get(self, key):
        with self.lock:
            value = self.l1.get(key)
            if value is not MISSING:
                return self._hit("L1", value)

            value = self.store.get(key)
            if value is not MISSING:
                ttl = self.l1_ttl
                if value is None:                   # do not outlive the L2 negative entry
                    ttl = min(self.negative_ttl, self.store.ttl(key))
                self.l1.set(key, value, ttl)
                return self._hit("L2", value)

            self.last_tier = "loader"
            future = self.loading.get(key)
            first = future is None
            if first:
                future = self.loading[key] = Future()
                self.stats["loads"] += 1

        if not first:
            return future.result()                  # wait; also re-raises the loader's error

        try:
            value = self.loader(key)
        except BaseException as error:
            with self.lock:
                if self.loading.get(key) is future:
                    del self.loading[key]
            future.set_exception(error)
            raise
        with self.lock:
            if self.loading.get(key) is future:     # not invalidated while loading
                del self.loading[key]
                self._fill(key, value)
        future.set_result(value)
        return value

    def put(self, key, value) -> None:
        with self.lock:
            self.store.publish(key)                 # every server drops its old copy
            self._fill(key, value)

    def invalidate(self, key) -> None:
        with self.lock:
            self.store.delete(key)
            self.store.publish(key)                 # this server is a subscriber too


# ========================================== Part B: an error-bounded learned index
class LearnedIndex:
    def __init__(self, keys, eps=32, buffer_limit=256):
        self.eps = eps
        self.buffer_limit = buffer_limit
        self.keys = sorted(set(keys))
        self.buffer = []                            # sorted keys that are not trained yet
        self.last_probes = 0
        self.retrains = 0
        self._build()

    def _build(self):
        """Greedy shrinking cone: extend a segment while one slope still fits all its keys."""
        self.segments = []                          # (first key, first position, slope)
        start, low, high = 0, 0.0, math.inf         # allowed slopes are low..high
        for i in range(1, len(self.keys)):
            dx, dy = self.keys[i] - self.keys[start], i - start
            new_low = max(low, (dy - self.eps) / dx)
            new_high = min(high, (dy + self.eps) / dx)
            if new_low <= new_high:
                low, high = new_low, new_high
            else:                                   # key i does not fit: start a new segment
                self._add_segment(start, low, high)
                start, low, high = i, 0.0, math.inf
        if self.keys:
            self._add_segment(start, low, high)
        self.first_keys = [segment[0] for segment in self.segments]

    def _add_segment(self, start, low, high):
        slope = 0.0 if high == math.inf else (low + high) / 2
        self.segments.append((self.keys[start], start, slope))

    def predict(self, key) -> int:
        if not self.keys:
            return 0
        s = max(0, bisect.bisect_right(self.first_keys, key) - 1)
        first_key, position, slope = self.segments[s]
        guess = round(position + slope * (key - first_key))
        return min(max(guess, 0), len(self.keys) - 1)

    def lookup(self, key):
        self.last_probes = 0
        guess = self.predict(key)
        low = max(0, guess - self.eps)
        high = min(len(self.keys) - 1, guess + self.eps)
        while low <= high:                          # binary search inside the window only
            middle = (low + high) // 2
            self.last_probes += 1
            if self.keys[middle] == key:
                return middle
            if self.keys[middle] < key:
                low = middle + 1
            else:
                high = middle - 1
        return None

    def contains(self, key) -> bool:
        i = bisect.bisect_left(self.buffer, key)
        in_buffer = i < len(self.buffer) and self.buffer[i] == key
        return in_buffer or self.lookup(key) is not None

    def insert(self, key) -> None:
        if self.contains(key):
            return
        bisect.insort(self.buffer, key)
        if len(self.buffer) >= self.buffer_limit:
            self.keys = sorted(self.keys + self.buffer)
            self.buffer = []
            self._build()
            self.retrains += 1

    def range(self, lo, hi) -> list:
        result = []
        for keys in (self.keys, self.buffer):
            result += keys[bisect.bisect_left(keys, lo):bisect.bisect_left(keys, hi)]
        return sorted(result)

    def __len__(self) -> int:
        return len(self.keys) + len(self.buffer)


# ======================================================== Part C: a simple recommender
def item_similarity(interactions, a, b) -> float:
    """Cosine similarity of the sets of users who bought a and b."""
    buyers_a = {user for user, item in interactions if item == a}
    buyers_b = {user for user, item in interactions if item == b}
    if not buyers_a or not buyers_b:
        return 0.0
    return len(buyers_a & buyers_b) / math.sqrt(len(buyers_a) * len(buyers_b))


def recommend(interactions, user, n=5) -> list:
    """Items the user has not bought, by summed similarity, then filled with popular items."""
    pairs = set(interactions)                       # a repeated purchase counts once
    bought = {item for buyer, item in pairs if buyer == user}
    others = {item for _, item in pairs} - bought

    # fsum gives the same total in any order, so equal scores are real ties
    score = {j: math.fsum(item_similarity(pairs, i, j) for i in bought) for j in others}
    similar = sorted((j for j in others if score[j] > 0), key=lambda j: (-score[j], j))

    popularity = {j: sum(item == j for _, item in pairs) for j in others}
    popular = sorted((j for j in others if score[j] == 0), key=lambda j: (-popularity[j], j))
    return (similar + popular)[:n]
