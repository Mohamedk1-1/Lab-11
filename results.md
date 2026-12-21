# Lab 11 Practice: Results

**Mohamed Khaled, 2023002882**
CSAI 302, Advanced Database Systems

## 1. Test evidence

- `test_student.py`: Ran 19 tests, OK.
- `test_extra.py`: Ran 10 tests, OK.
- Both files were run 15 times in a row with no failure, because threading bugs may not appear in one run.

## 2. Design choices

- **SharedStore** is an `OrderedDict` of `key -> (value, expiry time)`. The first key is always the least recently used one.
- **L1** is also a small `SharedStore`, because it needs the same TTL and LRU rules.
- **Single flight** uses one `Future` per key that is loading. The first thread runs the loader and the others wait on the `Future`, which returns the same value or raises the same exception.
- **No stale fills**: an invalidation removes the `Future` from the `loading` dictionary of every server. When a load finishes, it writes to the cache only if its `Future` is still there.
- **One lock**: all servers on the same store use the store's lock, so an invalidation is one atomic step. The loader always runs without the lock, so different keys load in parallel.
- **LearnedIndex** stores each segment as `(first key, first position, slope)`, built with the greedy shrinking cone.

## 3. The five required cases

| Case | Observed result |
|---|---|
| 1. Cold `get`, then a second server | A: loader, then L1. B: L2, then L1. Loads: A = 1, B = 0 |
| 2. 32 threads, one key, 0.2 s loader | With single flight: 1 call. Without: 32 calls |
| 2b. The same with a loader that raises | With: 1 call and 32 callers get the error. Without: 32 calls, 32 errors |
| 3. Stale-fill race | With rule 5: L1 and L2 are empty and the next `get` returns the new value. Without: both hold the old value and the next `get` returns it |
| 4. Missing product, 1,000 lookups | With negative caching: 1 loader call. Without: 1,000 calls |
| 5. Learned index | See the table below |

**Case 1.** Server A misses both tiers, calls the loader, and writes the value to L2 and to its own L1. Server B misses its own L1 but finds the value in the shared L2, so it never needs the loader.

**Case 2.** Without single flight, all the threads see an empty cache before the first load finishes, so each one calls the database. An error is given to every waiting thread but is not cached, so the next `get` tries again.

**Case 3.** Order of events:

1. Server A starts a load and reads the old value.
2. The database changes to the new value.
3. Server B calls `invalidate`. L2 and every L1 drop the key, and A's load is cancelled as a cache fill.
4. A's load finishes. Its caller gets the old value, but nothing is written to the cache.
5. The next `get` loads the new value.

Without rule 5, step 4 writes the old value after the invalidation, and it stays until its TTL ends.

**Case 4.** If the product is created during `negative_ttl` and nobody invalidates the key, `get` still returned `None` at 5 s and 9.9 s, and returned the product at 10 s. If the key is invalidated when the product is created, the next `get` finds it immediately.

**Case 5.** 200,000 keys, 5,000 sampled lookups:

| Keys | eps | Segments | Average probes | Worst error | log2(n) |
|---|---|---|---|---|---|
| sequential | 8 | 1 | 1.00 | 0 | 17.6 |
| sequential | 64 | 1 | 1.01 | 0 | 17.6 |
| uniform | 8 | 1,035 | 3.35 | 8 | 17.6 |
| uniform | 64 | 17 | 6.05 | 64 | 17.6 |
| lognormal | 8 | 1,037 | 3.33 | 8 | 17.6 |
| lognormal | 64 | 60 | 6.08 | 64 | 17.6 |

The final search needs far fewer probes than a full binary search. A larger `eps` gives fewer segments but more probes. Probes do not include finding the segment, which is another small binary search (about 10 steps for 1,035 segments).

## 4. Benchmark

### Cache, 40,000 requests on 4 servers

| L1 | L1 hits | L2 hits | Loader calls | Negative hits | Stale reads |
|---|---|---|---|---|---|
| off | 0.0% | 71.7% | 11,218 | 74 | 0 |
| 50 entries | 27.6% | 44.1% | 11,217 | 74 | 0 |
| 500 entries | 30.9% | 40.8% | 11,214 | 74 | 0 |

The L1 hardly changes the number of loader calls, because the shared L2 already has those values. Its benefit is that about 30% of the reads do not need a trip to L2. Going from 50 to 500 entries helps only a little, because the reads are concentrated on a few popular keys and L1 entries live only 5 seconds. Stale reads are 0 because every write is followed by an invalidation.

### Single flight

| Case | Loader calls | Wall time |
|---|---|---|
| 32 threads, one cold key, 0.2 s loader | 1 | 205 ms |

All 32 threads finish in about the time of one load, and the database gets one call.

### Learned index

| Keys | eps | Segments | B+tree leaves | Average probes | log2(n) | Build |
|---|---|---|---|---|---|---|
| sequential | 8 | 1 | 3,125 | 1.0 | 17.6 | 0.04 s |
| sequential | 64 | 1 | 3,125 | 1.0 | 17.6 | 0.03 s |
| uniform | 8 | 1,035 | 3,125 | 3.3 | 17.6 | 0.11 s |
| uniform | 64 | 17 | 3,125 | 6.1 | 17.6 | 0.12 s |
| lognormal | 8 | 1,037 | 3,125 | 3.3 | 17.6 | 0.11 s |
| lognormal | 64 | 60 | 3,125 | 6.1 | 17.6 | 0.11 s |
| uniform + 5,000 inserts | 32 | 20 | | | | 5 retrains |

Sequential keys are a perfect line, so one segment is enough. The other distributions need more segments, but always fewer than the B+tree has leaves. The 5,000 inserts with a buffer of 1,000 caused 5 retrains, as expected.

## 5. Cache invariants

- After `invalidate(key)` returns, no tier on any server holds a value that was read before it. The database must be changed first, and `invalidate` called after.
- After `put(key, value)`, no other server keeps its old copy in L1, and a load that was already running cannot overwrite the new value.
- If the database changes and nobody calls `invalidate`, an old value can be served for at most `l2_ttl + l1_ttl` (65 s by default), because L1 can copy it just before L2 expires.
- A missing product is remembered for at most `negative_ttl` (10 s). A copy from L2 to L1 keeps only the time that was left.
- A caller that was already waiting for a load when the key was invalidated can still receive the old value once. It is not cached.

## 6. Learned index and the lab's B+tree

- **Size:** the B+tree needs an entry for each of its 3,125 leaves, plus the upper levels. The learned index needs 1 to 1,037 segments of three numbers each.
- **Lookup:** the B+tree goes down its levels and then searches a page. The learned index finds a segment, calculates a position, and searches at most `2 * eps + 1` keys.
- **Data:** the B+tree has the same size for any distribution. The learned index depends on how close the keys are to straight lines.
- **Inserts:** a normal B+tree changes only a few pages. My index rebuilds all the segments when the buffer is full, so the B+tree is better when there are many writes.

## 7. Known simplifications

- All servers run in one process and share one lock. Real servers and Redis are connected by a network, so they would need something like version numbers to reject stale fills.
- Single flight works per server. Two servers that miss the same key at the same time can each call the loader once.
- Messages are delivered immediately and are never lost. In real Redis pub/sub a message can be lost, and then the L1 TTL limits how long the value stays old.
- `put` updates only the cache tiers. The application must write to the database itself.
- When a store is full, removing expired keys scans all its keys.
- `recommend` calculates every similarity again on each call, which is simple but slow for a large shop.

## Part C questions

**1. Similarity of laptop and mouse.**
buyers(laptop) = {u1, u2, u3} and buyers(mouse) = {u1, u2, u6}. The repeated purchase by u2 counts once. The common buyers are {u1, u2}, so the similarity is 2 / sqrt(3 * 3) = 2/3 = 0.667. My code gives 0.6666666666666666, which is the same value.

**2. A shop where the rule is wrong.**
In a supermarket or a pharmacy, people buy the same things again, such as milk or shampoo. There I would not remove the items the user bought from the list of candidates. A better version would also store the purchase date and suggest an item again when its usual time between purchases has passed.

**3. New user and new item.**
A new user has no purchases, so every score is 0 and the code returns the most popular items (laptop, mouse, case, ... in the example). It can never recommend an item that nobody has bought, because the list of items comes only from the purchases. This is the cold-start problem. It can be reduced by using product information such as the category, or by showing some new items on purpose.

**4. Caching the recommendations.**
I would use a `TieredCache` whose loader calls `recommend`, with a key for each user such as `recs:u2`. The list is then kept in L1 and in the shared L2. The user's key must be invalidated when that user buys something, because the bought item must disappear from the list. Purchases by other users also change the scores a little, but invalidating every user each time is too expensive, so the TTL handles that.

**5. The popular-items problem.**
It is called popularity bias. Popular items are shown more, so they are bought more and become even more popular (a feedback loop). One way to reduce it is to keep some places in the list for less popular or new items. Another is to use the most popular items in the user's favourite category instead of the whole shop.
