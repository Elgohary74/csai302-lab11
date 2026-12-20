# Practice 11 results

Public tests: 19/19 pass. Own tests (`test_extra.py`): 7/7 pass. Benchmark runs in about 20 s.

## Design notes
- **SharedStore**: an `OrderedDict` of `key -> (value, expiry)` under an `RLock`. Order is LRU order; `get` and `set` move the key to the end. Expired keys are removed lazily, and are purged before any LRU eviction, so they never count against `max_keys`. `publish` calls the callbacks outside the lock.
- **TieredCache**: a per-key *version* counts the invalidations this instance has seen. It is bumped by the store's pub/sub callback, which every instance (including the invalidating one) receives. A load records the version when it starts, and fills L1/L2 only if the version is unchanged. The check and the fill run under the cache lock, and the lock is the same one the callback needs. `invalidate` therefore publishes first and deletes from L2 second. A fill that passed the check finishes before the publish returns, and the delete then removes what it wrote.
- Single flight: a dict of in-flight `_Flight` objects per key. The leader checks L2 and then the loader. Waiters block on an event and receive the same value or the same exception.
- Negative entries use an internal `_NEG` marker with `negative_ttl` in L2. In L1 they last `min(l1_ttl, negative_ttl)`.
- **LearnedIndex** segment = `(first_key, slope, first_position)`. Segments come from the greedy shrinking cone with `eps - 0.5`, because rounding the prediction adds at most 0.5. A verification pass shortens a segment if float error ever breaks the bound. `predict` does a bisect on the segment starts, then evaluates the line, rounds, and clamps. `lookup` runs a binary search only inside `[p-eps, p+eps]`.

## Five required cases
| # | Case | Observed |
|---|------|----------|
| 1 | Cold `get` of a missing key on server A, then on server B | A: `last_tier="loader"` (1 load, `None` stored as a negative entry in L1+L2). B: `last_tier="L2"` (negative hit). Loader calls = 1. B never calls the loader because A wrote the negative entry to the shared L2. |
| 2 | 32 threads, same missing key, loader takes 0.2 s | With single flight: **1** loader call, all 32 get `None`, about 0.2 s wall time. Without single flight each thread would reach the loader: about **32** calls (not measured; the cache has no switch to turn single flight off). Raising loader: **1** call, all 32 threads get the exception, nothing is cached, and the next `get` calls the loader again. |
| 3 | Stale-fill race | Order: A starts a load and reads the old value → DB changes → B calls `invalidate` (version bumped, L2 deleted) → A's load finishes. With rule 5, A's caller still gets the old value, but L1 and L2 stay empty and the next `get` loads the new value (the `test_no_stale_fill*` tests). Without rule 5, A would write the old value into L2 and L1 after the invalidation. Every server would then serve the old value until the TTL ends (up to `l2_ttl`, 60 s). |
| 4 | Missing product looked up 1,000 times | With negative caching: **1** loader call (999 L1 negative hits). Without it (`negative_ttl=0`): **1,000** calls. If the product is created during `negative_ttl`, readers still see `None` until the entry expires (up to `negative_ttl`, 10 s) unless the writer calls `invalidate` or `put`. After the expiry the new value is loaded. |
| 5 | Learned index, n = 100,000 | See the learned-index table below. |

## Benchmark output
```
== Cache, 40,000 requests on 4 servers
  L1 | L1 hits | L2 hits | loader calls | negative hits | stale reads
  off | 0.0% | 71.7% | 11,218 | 74 | 0
  50 entries | 27.5% | 44.2% | 11,217 | 74 | 0
  500 entries | 30.9% | 40.8% | 11,214 | 74 | 0

== Single flight
  32 threads, one cold key, 0.2 s loader | 1 | 207 ms

== Learned index
  keys | eps | segments | B+tree leaves | avg probes | log2(n) | build
  sequential | 8 | 1 | 3,125 | 1.0 | 17.6 | 0.51 s
  sequential | 64 | 1 | 3,125 | 1.0 | 17.6 | 0.51 s
  uniform | 8 | 1,144 | 3,125 | 3.3 | 17.6 | 0.61 s
  uniform | 64 | 17 | 3,125 | 6.1 | 17.6 | 0.64 s
  lognormal | 8 | 1,176 | 3,125 | 3.3 | 17.6 | 0.50 s
  lognormal | 64 | 60 | 3,125 | 6.1 | 17.6 | 0.56 s
  uniform + 5,000 inserts | 32 | 20 |  |  |  | 5 retrains
```
- **Cache table**: the loader calls are almost the same (about 11.2k) for every L1 size, because the first read of each key must reach the DB. L1 only moves hits from L2 to L1: 0% → 27.5% → 30.9% L1 hits. This saves network round trips to the shared store, not DB load. There were 0 stale reads, so invalidation works.
- **Single flight**: 32 simultaneous requests cost 1 load and 207 ms, which is about the loader time of 0.2 s. Without single flight this would be a stampede of 32 DB calls.
- **Learned index table**: sequential keys need 1 segment for any `eps`. Uniform and lognormal keys need more segments as `eps` shrinks (1,144 at eps 8 against 17 at eps 64 for uniform), but always far fewer than the 3,125 B+tree leaves. Average probes are 3.3 and 6.1, against `log2(n)` ≈ 17.6 for plain binary search. A larger `eps` gives fewer segments and a smaller model, but more probes (about `log2(2·eps+1)`). With 5,000 inserts the index retrained 5 times and ended with 20 segments.

## Part C questions
1. `laptop` buyers = {u1, u2, u3} (3). `mouse` buyers = {u1, u2, u6} (3), and u2's repeated purchase counts once. The intersection is {u1, u2}, so the similarity is 2 / √(3·3) = 2/3 ≈ 0.6667. The code returns 0.6667, which `test_similarity` checks.
2. In a shop where people re-buy the same things, such as a grocery store, a pharmacy, or a printer-ink shop, hiding bought items is wrong. For these shops I would remove the `j not in mine` filter, or only exclude items bought recently or items that are not consumable. I could also rank re-purchases by how often the user bought them.
3. A new user has no purchases, so every score is 0 and the code fills the list with the most popular items. It cannot recommend an item nobody bought. Such an item has no buyers, so it has no similarity with anything and is not in the popularity ranking either. This is the cold-start problem. Content features or a "new items" slot would fix it.
4. I would cache the list in `TieredCache` with the loader running `recommend`. The key would be something like `rec:{user}:{n}`. Product pages read it at high rate, so L1 and L2 hit often, and single flight prevents a stampede. Invalidate the key when the user buys something (`put`/`invalidate`), because their list and exclusion set change. A global change in popularity or similarities is slower, so I would let those expire by TTL (for example minutes) rather than invalidating everyone.
5. This is popularity bias (also called the rich-get-richer or filter-bubble effect). Popular items get shown, so they sell more and become even more popular. It can be reduced by mixing in random or diverse items, by personalising the fallback (for example popular within the user's category), by discounting very popular items in the score (as in IDF weighting), or by running an explore/exploit scheme.

## Invariants
- A value in L1 or L2 was never installed by a load that began before an invalidation or `put` of its key (rule 5).
- After `invalidate(k)` returns, no instance's L1 and no L2 hold a pre-invalidation value of `k`. The one exception is a load still in flight, whose result is discarded.
- Staleness bounds: an entry that nobody invalidates (for example a direct DB change that does not call `invalidate`) can be stale for at most `l1_ttl` in L1 and `l2_ttl` in L2. Negative entries can be stale for `negative_ttl`.
- In-process pub/sub is synchronous, so in this implementation there is no delay in other servers' L1 receiving an invalidation. With a real network pub/sub there would be a small delay, bounded by `l1_ttl`.

## Learned index vs the lab's B+tree
The learned index stores only a few `(first_key, slope, position)` tuples per segment and keeps the keys in one sorted array: 17–1,176 segments here, against 3,125 B+tree leaves. A lookup does a segment bisect plus a binary search over at most `2·eps+1` keys (3 to 6 probes here), and range scans are simple slices. The B+tree has deterministic `O(log n)` behavior for any key distribution and cheap inserts, with no rebuilds. The learned index needs a buffer and a periodic full retrain (O(n)), the number of segments depends on how linear the data is, and lookups of buffered keys have no position until the merge.

## Known simplifications
- Everything is in process. The pub/sub is synchronous and there is no network failure model. Exceptions raised by a subscriber callback propagate to the caller of `publish`.
- The per-key version dict is never pruned, so it grows with the number of distinct invalidated keys.
- A value copied from L2 into L1 gets a fresh `l1_ttl` rather than the remaining L2 lifetime, so the total lifetime can reach `l2_ttl + l1_ttl`.
- Retraining rebuilds all the segments (it is not incremental) and holds no lock, so `LearnedIndex` is not thread-safe.
- Recommender functions rebuild their indexes on each call, which is fine for a teaching exercise but not for production.

## Evidence
`test_student.py`: `Ran 19 tests ... OK`. `test_extra.py`: `Ran 7 tests ... OK`. Benchmark output is above, and the dashboard is `practice_dashboard.html`.
