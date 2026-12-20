"""Practice 11: two-tier cache, error-bounded learned index, simple recommender (stdlib only)."""

import bisect
import math
import threading
import time
from collections import OrderedDict

MISSING = object()          # "no entry" marker returned by SharedStore.get
_NEG = object()             # internal marker: "the database has no such key" (negative entry)


# ===================================================== Part A: the two-tier cache
class SharedStore:
    """The L2 tier (like Redis), shared by every TieredCache. Thread-safe."""

    def __init__(self, clock=time.monotonic, max_keys=None):
        self.clock = clock
        self.max_keys = max_keys
        self._data = OrderedDict()          # key -> (value, expires_at or None); LRU order
        self._subs = []
        self._lock = threading.RLock()

    def _live(self, key, now):
        entry = self._data.get(key)
        if entry is None:
            return None
        if entry[1] is not None and now >= entry[1]:
            del self._data[key]
            return None
        return entry

    def get(self, key):
        with self._lock:
            entry = self._live(key, self.clock())
            if entry is None:
                return MISSING
            self._data.move_to_end(key)
            return entry[0]

    def set(self, key, value, ttl=None) -> None:
        with self._lock:
            now = self.clock()
            exp = None if ttl is None else now + ttl
            if self._live(key, now) is None and self.max_keys is not None:
                if len(self._data) >= self.max_keys:       # purge expired before evicting
                    for k in [k for k, (_, e) in self._data.items() if e is not None and now >= e]:
                        del self._data[k]
                while len(self._data) >= self.max_keys and self._data:
                    self._data.popitem(last=False)         # least recently used
            self._data[key] = (value, exp)
            self._data.move_to_end(key)

    def delete(self, key) -> bool:
        with self._lock:
            live = self._live(key, self.clock()) is not None
            self._data.pop(key, None)
            return live

    def subscribe(self, callback) -> None:
        with self._lock:
            self._subs.append(callback)

    def publish(self, message) -> None:
        with self._lock:
            subs = list(self._subs)
        for cb in subs:                     # called outside the lock: callbacks may use the store
            cb(message)


class _Flight:
    __slots__ = ("event", "value", "exc", "tier")

    def __init__(self):
        self.event = threading.Event()
        self.value = None
        self.exc = None
        self.tier = "loader"


class TieredCache:
    """One application server's cache: L1 (in process) -> L2 (SharedStore) -> loader."""

    def __init__(self, loader, store, clock=time.monotonic, l1_size=128, l1_ttl=5.0, l2_ttl=60.0,
                 negative_ttl=10.0):
        self.stats = {"l1_hits": 0, "l2_hits": 0, "loads": 0, "negative_hits": 0}
        self.last_tier = None
        self.loader, self.store, self.clock = loader, store, clock
        self.l1_size, self.l1_ttl, self.l2_ttl, self.negative_ttl = l1_size, l1_ttl, l2_ttl, negative_ttl
        self._l1 = OrderedDict()            # key -> (value or _NEG, expires_at)
        self._flights = {}                  # key -> _Flight (single flight)
        self._versions = {}                 # key -> number of invalidations seen (for rule 5)
        self._lock = threading.Lock()
        store.subscribe(self._on_invalidate)

    # ---- helpers (call with self._lock held where noted)
    def _on_invalidate(self, key):
        with self._lock:
            self._versions[key] = self._versions.get(key, 0) + 1
            self._l1.pop(key, None)

    def _l1_put(self, key, value, ttl):     # lock held
        self._l1[key] = (value, self.clock() + ttl)
        self._l1.move_to_end(key)
        while len(self._l1) > self.l1_size:
            self._l1.popitem(last=False)

    def _result(self, value):
        return None if value is _NEG else value

    def get(self, key):
        while True:
            with self._lock:
                entry = self._l1.get(key)
                if entry is not None:
                    if self.clock() < entry[1]:
                        self._l1.move_to_end(key)
                        self.stats["l1_hits"] += 1
                        if entry[0] is _NEG:
                            self.stats["negative_hits"] += 1
                        self.last_tier = "L1"
                        return self._result(entry[0])
                    del self._l1[key]
                flight = self._flights.get(key)
                leader = flight is None
                if leader:
                    flight = self._flights[key] = _Flight()
                    version = self._versions.get(key, 0)
            if not leader:
                flight.event.wait()
                if flight.exc is not None:
                    raise flight.exc
                self.last_tier = flight.tier
                return flight.value
            return self._lead(key, flight, version)

    def _lead(self, key, flight, version):
        try:
            value = self.store.get(key)
            if value is not MISSING:                              # L2 hit
                tier = "L2"
                ttl = min(self.l1_ttl, self.negative_ttl) if value is _NEG else self.l1_ttl
                with self._lock:
                    self.stats["l2_hits"] += 1
                    if value is _NEG:
                        self.stats["negative_hits"] += 1
                    if self._versions.get(key, 0) == version:
                        self._l1_put(key, value, ttl)
            else:
                tier = "loader"
                with self._lock:
                    self.stats["loads"] += 1
                loaded = self.loader(key)
                value = _NEG if loaded is None else loaded
                l2_ttl = self.negative_ttl if loaded is None else self.l2_ttl
                l1_ttl = min(self.l1_ttl, self.negative_ttl) if loaded is None else self.l1_ttl
                with self._lock:
                    # check + fill are atomic w.r.t. invalidations (callbacks need this lock)
                    if self._versions.get(key, 0) == version:
                        self.store.set(key, value, l2_ttl)
                        self._l1_put(key, value, l1_ttl)
        except BaseException as exc:
            with self._lock:
                self._flights.pop(key, None)
            flight.exc = exc
            flight.event.set()
            raise
        with self._lock:
            self._flights.pop(key, None)
            self.last_tier = tier
        flight.value, flight.tier = self._result(value), tier
        flight.event.set()
        return flight.value

    def invalidate(self, key) -> None:
        # publish first (every instance, including this one, bumps its version and drops its L1),
        # then delete from L2: a fill that passed its version check holds the lock, so the publish
        # waits for it and the delete below removes whatever it wrote.
        self.store.publish(key)
        self.store.delete(key)

    def put(self, key, value) -> None:
        self.store.publish(key)             # others drop L1; in-flight loads become stale
        with self._lock:
            self.store.set(key, _NEG if value is None else value, self.negative_ttl if value is None else self.l2_ttl)
            self._l1_put(key, _NEG if value is None else value,
                         min(self.l1_ttl, self.negative_ttl) if value is None else self.l1_ttl)


# ========================================== Part B: an error-bounded learned index
class LearnedIndex:
    def __init__(self, keys, eps=32, buffer_limit=256):
        self.eps = eps
        self.buffer_limit = buffer_limit
        self.segments = []                  # (first_key, slope, first_position)
        self._starts = []
        self.last_probes = 0
        self.retrains = 0
        self._keys = sorted(set(keys))
        self._buffer = []
        self._train()

    def _train(self):
        keys, n = self._keys, len(self._keys)
        e = max(self.eps - 0.5 - 1e-6, 0.0)  # rounding the prediction adds at most 0.5
        segs = []
        s = 0
        while s < n:
            x0 = keys[s]
            lo, hi = -math.inf, math.inf
            end = s + 1
            while end < n:                   # shrinking cone: slopes that keep every point within e
                dx = keys[end] - x0
                dy = end - s
                nlo, nhi = max(lo, (dy - e) / dx), min(hi, (dy + e) / dx)
                if nlo > nhi:
                    break
                lo, hi = nlo, nhi
                end += 1
            slope = 0.0 if end == s + 1 else (lo + hi) / 2
            while True:                      # float safety net: verify, shorten if ever violated
                bad = next((i for i in range(s, end)
                            if abs(self._eval(x0, slope, s, keys[i], n) - i) > self.eps), None)
                if bad is None:
                    break
                end = bad
            segs.append((x0, slope, s))
            s = end
        self.segments = segs
        self._starts = [g[0] for g in segs]

    @staticmethod
    def _eval(x0, slope, pos0, key, n):
        return min(max(int(round(pos0 + slope * (key - x0))), 0), n - 1)

    def predict(self, key) -> int:
        n = len(self._keys)
        if n == 0:
            return 0
        i = max(bisect.bisect_right(self._starts, key) - 1, 0)
        x0, slope, pos0 = self.segments[i]
        return self._eval(x0, slope, pos0, key, n)

    def _find(self, key):
        n = len(self._keys)
        if n == 0:
            return None, 0
        p = self.predict(key)
        lo, hi = max(0, p - self.eps), min(n - 1, p + self.eps)
        probes = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            probes += 1
            k = self._keys[mid]
            if k == key:
                return mid, probes
            if k < key:
                lo = mid + 1
            else:
                hi = mid - 1
        return None, probes

    def lookup(self, key):
        pos, self.last_probes = self._find(key)
        return pos

    def _in_buffer(self, key):
        i = bisect.bisect_left(self._buffer, key)
        return i < len(self._buffer) and self._buffer[i] == key

    def contains(self, key) -> bool:
        return self._find(key)[0] is not None or self._in_buffer(key)

    def insert(self, key) -> None:
        if self.contains(key):
            return
        bisect.insort(self._buffer, key)
        if len(self._buffer) >= self.buffer_limit:
            self._keys = sorted(self._keys + self._buffer)      # merge, then rebuild segments
            self._buffer = []
            self._train()
            self.retrains += 1

    def range(self, lo, hi) -> list:
        a = self._keys[bisect.bisect_left(self._keys, lo):bisect.bisect_left(self._keys, hi)]
        b = self._buffer[bisect.bisect_left(self._buffer, lo):bisect.bisect_left(self._buffer, hi)]
        return sorted(a + b)

    def __len__(self) -> int:
        return len(self._keys) + len(self._buffer)


# ======================================================== Part C: a simple recommender
def _buyers(interactions):
    buyers, items_of = {}, {}
    for user, item in interactions:
        buyers.setdefault(item, set()).add(user)
        items_of.setdefault(user, set()).add(item)
    return buyers, items_of


def item_similarity(interactions, a, b) -> float:
    """Cosine similarity of the sets of users who bought a and b."""
    buyers, _ = _buyers(interactions)
    ba, bb = buyers.get(a), buyers.get(b)
    if not ba or not bb:
        return 0.0
    if a == b:
        return 1.0
    return len(ba & bb) / math.sqrt(len(ba) * len(bb))


def recommend(interactions, user, n=5) -> list:
    """Items the user has not bought, by summed similarity, then filled with popular items."""
    if n <= 0:
        return []
    buyers, items_of = _buyers(interactions)
    mine = items_of.get(user, set())
    scores = {}
    for i in sorted(mine):
        for u in buyers[i]:
            for j in items_of[u]:
                if j not in mine:
                    scores.setdefault(j, {}).setdefault(i, 0)
                    scores[j][i] += 1
    total = {}
    for j, co in scores.items():
        total[j] = sum(c / math.sqrt(len(buyers[i]) * len(buyers[j])) for i, c in sorted(co.items()))
    ranked = sorted((j for j, s in total.items() if s > 0), key=lambda j: (-round(total[j], 12), j))
    result = ranked[:n]
    if len(result) < n:
        chosen = set(result)
        popular = sorted((j for j in buyers if j not in mine and j not in chosen),
                         key=lambda j: (-len(buyers[j]), j))
        result += popular[:n - len(result)]
    return result
