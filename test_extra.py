"""My own tests for Practice 11."""

import random
import threading
import unittest

from student import MISSING, LearnedIndex, SharedStore, TieredCache, recommend


class FakeClock:
    now = 0.0

    def __call__(self):
        return self.now


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.store = SharedStore(self.clock)
        self.db = {"p": "old"}
        self.calls = 0
        self.a = TieredCache(self.load, self.store, self.clock)
        self.b = TieredCache(self.load, self.store, self.clock)

    def load(self, key):
        self.calls += 1
        return self.db.get(key)

    def start_slow_load(self):
        """Server A reads the old value of "p" and then waits for `finish`."""
        started, finish, result = threading.Event(), threading.Event(), []

        def slow_loader(key):
            value = self.db.get(key)
            started.set()
            finish.wait(5)
            return value

        self.a.loader = slow_loader
        thread = threading.Thread(target=lambda: result.append(self.a.get("p")))
        thread.start()
        started.wait(5)
        return thread, finish, result

    def test_lru_eviction_order(self):
        s = SharedStore(max_keys=3)
        for k in "abc":
            s.set(k, k)
        s.get("a")                      # order of use is now b, c, a
        s.set("b", "new")               # and now c, a, b
        s.set("d", "d")                 # evicts c
        self.assertIs(s.get("c"), MISSING)
        s.set("e", "e")                 # evicts a
        self.assertIs(s.get("a"), MISSING)
        self.assertEqual((s.get("b"), s.get("d"), s.get("e")), ("new", "d", "e"))

    def test_loader_fails_then_succeeds(self):
        answers = [ConnectionError("db down"), "value"]

        def loader(key):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        cache = TieredCache(loader, self.store, self.clock)
        with self.assertRaises(ConnectionError):
            cache.get("k")
        self.assertIs(self.store.get("k"), MISSING)     # the error was not cached
        self.assertEqual(cache.get("k"), "value")
        self.assertEqual(cache.get("k"), "value")
        self.assertEqual((cache.last_tier, cache.stats["loads"]), ("L1", 2))

    def test_stale_fill_from_another_server(self):
        thread, finish, result = self.start_slow_load()
        self.db["p"] = "new"
        self.b.invalidate("p")
        self.assertEqual(self.b.get("p"), "new")        # B caches the new value first
        finish.set()
        thread.join()
        self.assertEqual(result, ["old"])               # the old caller gets what it read
        self.assertEqual(self.store.get("p"), "new")    # but it did not overwrite L2
        self.assertEqual(self.a.get("p"), "new")

    def test_get_after_invalidate_does_not_join_the_old_load(self):
        thread, finish, result = self.start_slow_load()
        self.db["p"] = "new"
        self.b.invalidate("p")
        self.a.loader = self.load
        self.assertEqual(self.a.get("p"), "new")        # the old load is still running
        finish.set()
        thread.join()
        self.assertEqual((result, self.a.get("p")), (["old"], "new"))

    def test_put_during_a_load_wins(self):
        thread, finish, _ = self.start_slow_load()
        self.b.put("p", "new")
        finish.set()
        thread.join()
        self.assertEqual((self.a.get("p"), self.store.get("p")), ("new", "new"))

    def test_put_is_read_from_another_server(self):
        self.b.get("p")                                 # B holds the old value in L1
        self.a.put("p", "new")
        self.assertEqual((self.b.get("p"), self.b.last_tier), ("new", "L2"))
        self.assertEqual(self.calls, 1)

    def test_negative_entry_is_not_extended_by_l2_copy(self):
        self.a.get("ghost")
        self.clock.now = 9
        self.b.get("ghost")                             # copied from L2 with 1 s left
        self.db["ghost"] = "created"
        self.clock.now = 10
        self.assertEqual(self.b.get("ghost"), "created")


class LearnedIndexTests(unittest.TestCase):
    def test_one_key_and_keys_outside_the_range(self):
        index = LearnedIndex([42], eps=0)
        self.assertEqual(index.lookup(42), 0)
        for k in (-10**15, 41, 43, 10**15):
            self.assertIsNone(index.lookup(k))

    def test_random_inserts_match_a_sorted_list(self):
        rng = random.Random(1)
        for eps in (0, 1, 8):
            index, expected = LearnedIndex([], eps=eps, buffer_limit=7), set()
            for _ in range(500):
                k = rng.randrange(-1000, 1000) ** 3
                index.insert(k)
                expected.add(k)
            self.assertEqual(index.range(-10**10, 10**10), sorted(expected))
            self.assertEqual(len(index), len(expected))
            for i, k in enumerate(index.keys):
                self.assertLessEqual(abs(index.predict(k) - i), eps)
                self.assertEqual(index.lookup(k), i)


class RecommenderTests(unittest.TestCase):
    def test_ties_are_broken_by_name(self):
        sales = [("u1", "x"), ("u2", "x"), ("u2", "b"), ("u2", "a"), ("u3", "z")]
        self.assertEqual(recommend(sales, "u1", 3), ["a", "b", "z"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
