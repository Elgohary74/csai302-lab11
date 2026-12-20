"""Extra tests for Practice 11."""

import threading
import time
import unittest

from student import MISSING, LearnedIndex, SharedStore, TieredCache, item_similarity, recommend


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class ExtraTests(unittest.TestCase):
    def test_lru_eviction_order_set_and_get_count_as_use(self):
        s = SharedStore(max_keys=3)
        for k in "abc":
            s.set(k, k)
        s.get("a")                  # order now b, c, a
        s.set("b", "B")             # overwrite: b most recent -> c, a, b (no eviction)
        s.set("d", "d")             # evicts c
        self.assertIs(s.get("c"), MISSING)
        s.set("e", "e")             # evicts a
        self.assertEqual([s.get(k) for k in "abde"], [MISSING, "B", "d", "e"])

    def test_loader_fails_then_succeeds(self):
        state = {"n": 0}

        def loader(key):
            state["n"] += 1
            if state["n"] == 1:
                raise RuntimeError("down")
            return "v"

        cache = TieredCache(loader, SharedStore())
        with self.assertRaises(RuntimeError):
            cache.get("k")
        self.assertEqual(cache.get("k"), "v")
        self.assertEqual(cache.get("k"), "v")
        self.assertEqual((state["n"], cache.last_tier), (2, "L1"))

    def test_stale_fill_started_on_other_instance(self):
        clock, store = Clock(), SharedStore()
        data, gate = {"x": "old"}, threading.Event()

        def slow(key):
            v = data.get(key)
            gate.wait(5)
            return v

        a = TieredCache(slow, store, clock)
        b = TieredCache(lambda k: data.get(k), store, clock)
        out = []
        t = threading.Thread(target=lambda: out.append(a.get("x")))
        t.start()
        time.sleep(0.1)
        data["x"] = "new"
        b.invalidate("x")
        gate.set()
        t.join()
        self.assertEqual(out, ["old"])
        self.assertIs(store.get("x"), MISSING)
        self.assertEqual(a.get("x"), "new")
        self.assertEqual(b.get("x"), "new")

    def test_learned_index_edges(self):
        index = LearnedIndex([5], eps=0)
        self.assertEqual(index.lookup(5), 0)
        self.assertIsNone(index.lookup(4))
        self.assertIsNone(index.lookup(6))
        idx = LearnedIndex([-10, 10**12, 3, 3, 7], eps=1)     # unsorted, duplicate, negative, huge
        self.assertEqual(len(idx), 4)
        self.assertEqual([idx.lookup(k) for k in (-10, 3, 7, 10**12)], [0, 1, 2, 3])
        self.assertIsNone(idx.lookup(10**13))
        self.assertEqual(idx.range(3, 8), [3, 7])
        for i, k in enumerate([-10, 3, 7, 10**12]):
            self.assertLessEqual(abs(idx.predict(k) - i), 1)

    def test_put_on_one_server_read_on_another(self):
        db = {"p": 1}
        calls = []
        store = SharedStore()

        def loader(k):
            calls.append(k)
            return db.get(k)

        a, b = TieredCache(loader, store), TieredCache(loader, store)
        self.assertEqual(b.get("p"), 1)
        a.put("p", 2)
        self.assertEqual(b.get("p"), 2)
        self.assertEqual(b.last_tier, "L2")
        self.assertEqual(len(calls), 1)

    def test_put_overrides_negative_entry(self):
        store = SharedStore()
        a, b = TieredCache(lambda k: None, store), TieredCache(lambda k: None, store)
        self.assertIsNone(b.get("new"))
        a.put("new", "created")
        self.assertEqual(b.get("new"), "created")

    def test_recommender_edges(self):
        self.assertEqual(recommend([("u", "a"), ("u", "a")], "u", 3), [])
        self.assertEqual(recommend([("u", "a"), ("v", "b")], "u", 0), [])
        self.assertEqual(item_similarity([("u", "a")], "a", "a"), 1.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
