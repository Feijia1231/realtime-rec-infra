# Design questions

Questions are asked before the code is written. Each one records the question, your
answer, the final decision, and how it was checked. Short decisions also go to
`decisions.md`.

Status: **open** (not answered yet) / **answered** / **decided** / **verified** (tested).

---

## Q1. Spark micro-batch: write Redis first, or commit the checkpoint first?

Status: **decided** (2026-12-01)

**Question.** In each micro-batch, what happens if the job crashes between writing to Redis
and recording the batch as done?

**First answer (yours).** "Checkpoint first, then Redis."

**Correction.** The order is fixed by Spark and is the other way round:

1. Read the batch from Kafka. The offset range is written to `checkpoint/offsets/<batch_id>`.
2. Run `foreachBatch` (this is where Redis is written).
3. On success, write `checkpoint/commits/<batch_id>`.

A crash between 2 and 3 means Redis was written but the batch is not marked done. On restart
Spark replays the **same batch_id with the same data**, so Redis gets the writes twice.
Committing first and writing afterwards would lose the batch on a crash (at-most-once),
which is worse.

**Decision.** Accept at-least-once delivery and make the Redis write idempotent: running
the same batch twice must leave Redis in the same state as running it once.

**To verify.** Failure drill (12/4-12/5): kill the job inside `foreachBatch` after the Redis
write, restart, and check that no counter is double-counted.

---

## Q2. Increment (`HINCRBY`) or overwrite with the full value (`HSET`)? (status: decided)

- Scenario: Redis has clicks = 12; a batch adds 3; the batch is processed twice (crash between the Redis write and the checkpoint commit, see Q1).
- Your answer: HINCRBY gives 18 (wrong), HSET gives 15 (right). HSET is idempotent: running it once or many times gives the same result.
- Decision: write full values (`HSET`), never deltas. Spark keeps the running window counts in its state store and writes the full value each batch.
- How to verify: failure drill (kill Spark between the Redis write and the commit), then compare Redis with a batch recomputation.

## Q3. How do we stop a replayed old batch from overwriting a newer value? (status: decided)

- Scenario: batch 5 writes 15, batch 6 writes 20, then batch 5 runs again and writes 15. HSET leaves 15: a stale write that looks like a normal value.
- Your answer: carry an id with each write; choose `batch_id` because event times can tie.
- Correction:
  - Inside one Spark query this can't happen: batches run in order and only the last uncommitted batch replays. Stale writes come from two writers (streaming + the 12/8 backfill) or a zombie job still running after a restart.
  - `batch_id` is not comparable across jobs (each query numbers from 0).
  - Event time can tie (~1% of adjacent events share a ms).
- Decision:
  - Per-session keys: version = `seq` of the last event included. Strictly increasing per session, comes from the data, so identical in every job.
  - Per-item keys: version = window end time (a closed window's value no longer changes).
  - Write only if the new version > stored version (equal: same value, skip). Compare-and-set runs in a Redis Lua script so read-compare-write is atomic.
- How to verify: unit test with out-of-order writes; during the backfill, run both writers and check no key goes backwards.

## Q5. Parquet layout for the full OTTO data: nested per session, or one row per event? (status: decided)

- Context: full data (see decisions.md 2026-12-02). The replayer must send all sessions' events interleaved in global `ts` order.
- Evidence (`notebooks/01_explore_otto.ipynb`, first 10k sessions):
  - events per session: min 2, median 26, max 495; types: clicks / carts / orders.
  - `ts` is sorted within each session (0 inversions); ~1% of adjacent pairs share the same `ts` (e.g. one checkout = several orders).
  - the file is sorted by session start time, and the first 10k sessions all start within ~7 minutes, but session 0 lasts ~27.5 days.
  - memory for ~217M events: Python dicts ~66 GB; polars default dtypes ~6 GB; compact dtypes (int32 session/aid, int64 ms ts, uint8 type) ~3.5 GB.
- Your answer:
  - Layout: one row per **event** (`session_id, aid, ts, type`), globally sorted by `ts`.
  - Why: the replayer must send events in global time order. Kafka does not sort; the key only picks the partition. Reading the file line by line would send day-27 events before day-0 events, so the watermark would drop early events as late data.
  - Conversion: read 500k JSON lines at a time, convert to a compact polars table, write a part file; then load the ~3.5 GB compact data, sort by `ts`, write the final Parquet.
- Correction:
  - "one row per key" -> one row per event; "key picks the session" -> key picks the partition.
  - "expired data" -> the term is late data (behind the watermark).
  - 500k JSON lines is 500k sessions, not 500k events. Early sessions are long (~63 events each in the first 10k), so 500k lines can be ~30M Python dicts (~10 GB). Use smaller chunks or let polars parse the JSON natively so no per-event Python objects exist.
  - Dedup key must be `(session, ts, aid, type)`, not `(session, ts)`, because equal timestamps are common.
  - `ts` stays int64 milliseconds; converting to int32 seconds would lose ordering of same-second events.
- Decision: one row per event, compact dtypes, globally sorted by `ts`; chunked/native conversion.
- Result (2026-12-03, `tools/convert_otto.py`, full data on M4 Pro 24 GB):
  - 12,899,779 sessions -> 216,716,096 events; parse 27 s + sort 10 s; 1.6 GB Parquet on disk (from 11 GB JSON).
  - In-memory data 3.83 GB (estimate 3.5 GB; the extra is the `seq` column). Checks passed: row count, `ts` non-decreasing, `(session_id, seq)` unique.
  - Peak memory footprint 18.4 GB, about 5x the data: sort buffers plus the hash table for the uniqueness check. Only ~6 GB headroom; if data grows, switch to streaming sort or split verification.
- Follow-ups learned while reviewing the script:
  - Sort key is `(ts, session_id, seq)`, not just `ts`: polars' default sort is not stable, so ties would flip within a session (correctness) and across sessions between runs (reproducibility).
  - Event id is `(session_id, seq)`, identical on every replay. It must be unique, otherwise Spark dedup would silently drop real events (e.g. two orders in one checkout).
- How to verify: the conversion script's peak memory (`/usr/bin/time -l`) stays well under 24 GB; the output row count equals the total event count; `ts` is non-decreasing across the whole file.

## Q6. Will 12.9M session keys spread evenly over 8 Kafka partitions? (status: verified)

- Your answer: session counts per partition will be about equal, but event counts may not be.
- Lab (`lab` topic, 3 partitions): same key always lands in the same partition and keeps send order; 3 keys used only 2 of 3 partitions; Ctrl+C on the console producer lost the last unflushed message; sending the same message 3 times stored 3 copies (Kafka does not dedup).
- Measured on full data with Kafka's murmur2 partitioner (key = `str(session_id)`): sessions per partition 1,611,223-1,613,822 (max/min 1.0016); events per partition 27.03M-27.15M (max/min 1.0043).
- Correction: event counts are also balanced overall, because each partition holds ~1.6M sessions and long and short sessions average out. Real skew comes from hot keys (one key with huge volume) and from short time windows, not from per-session length variance. OTTO's longest session is 495 events, so there is no hot key.
- Decision: key = `session_id`, 8 partitions. The replayer must `flush()` before exit, and every message carries the event id `(session_id, seq)` so Spark can dedup.

## Q7. Replayer: message format, pacing, and producer settings (status: decided)

- Message: key = `str(session_id)`; value = JSON with all 5 fields. Spark dedups on `(session_id, seq)` only (smaller state than all 5 fields, stable if other fields change format); `ts` drives the watermark.
- Pacing: `--speedup K` keeps original gaps / K (traffic shape kept: demos, failure drill); `--rate N` fixed rate (stable load for latency measurement); `--rate 0` max speed (load test). Spark uses event time, so features are identical in every mode; pacing only changes load, latency and lag.
- Your answers / corrections:
  - Default without `--rate` is speedup x1000, not max speed (`--rate 0` is max).
  - Idempotent producer only dedups retries inside one producer process (producer id + sequence numbers). After a crash there is no exact `--skip`, a restart gets a new producer id, and resent events are new messages to Kafka. So Spark dedup is still required.
  - `linger.ms` and `batch.size` are two triggers (send when the batch is full OR linger expires); neither blocks. Larger linger = bigger batches, higher throughput and better compression, but higher latency and more unsent messages at a crash. Blocking only happens when the local queue is full (`BufferError`).
  - Defaults (x1000, 20 ms, 256 KB) are starting points, to be tuned by measurement.
- Non-obvious setting: `partitioner = murmur2_random`, because librdkafka defaults to CRC32 while the Java client uses murmur2.
- Measured (scratch topic, M4 Pro): max speed ~487k events/s (full data ~7.5 min); the first ~1M events spread 123k-130k per partition (~6%), versus 0.4% for the full data: the short-window skew predicted in Q6.

## Q8. Which real-time features does v1 compute? (status: decided)

- Your answer: vary window length by time of day (longer and finer on holidays and after work, simpler during work hours; separate class for users who don't work); use event types click, dwell, cart, exit, compare similar items, order.
- Correction:
  - Window length stays fixed. A window that changes with time of day is hard to learn and hard to reproduce exactly in backfills (training-serving skew). Keep the idea as context features instead: hour of day, day of week, is_weekend, computed at request time (not in Spark). The model learns the interactions.
  - OTTO is anonymous (no profile, no time zone), so "users who don't work" can't be identified.
  - OTTO has only clicks, carts, orders. Dwell ~ gap to the next event; exit ~ time since last event; comparing items ~ repeated views of the same aid (no category data).
- Decision (v1):
  - A. Per session (group by `session_id`, sliding window 30 min): clicks / carts / orders count; distinct aids; mean gap between events (dwell proxy). Plus the last 20 aids in order (for retrieval and the Transformer).
  - B. Per item (group by `aid`, tumbling window 1 h, whole site): clicks / carts / orders count ("trending").
  - B regroups by `aid` while Kafka is partitioned by `session_id`, so it needs a shuffle.
  - Context features (hour, weekday) are computed in the gateway at request time.
- How to verify: the same feature functions run in streaming and in the 12/8 backfill and give equal values on the same events.

## Q9. First end-to-end streaming run (status: verified on 250k events)

- Setup: `events-dev` topic (8 partitions), 200k events, then 50k duplicates + 50k new, then 50k old events again; `python -m streaming.job --once`.
- Result: sessions skipped 50,000 duplicate events by `seq`; old events resent after the run were behind the watermark and dropped (Redis unchanged). Streamed Redis values matched a batch recomputation for all 47,944 sessions and 102,402 items. Event log: exactly 250,000 rows.
- Bugs found and fixed:
  - JVM ignores the shell proxy, so the Kafka connector download hung. Fix: pass proxy via `JAVA_TOOL_OPTIONS` (local only, not committed); exclude Hadoop client jars pyspark already ships.
  - Dropping `event_time` in a `select` dropped the watermark (it is attached to that column).
  - pyarrow 26 turns nullable int struct fields into floats; PySpark 4.0's applyInPandasWithState then fails. Fix: pin pyarrow 19.0.1, pandas 2.x (`requirements.txt`).
  - Item counts were not deduplicated: Kafka keeps duplicates, so counts were too high. Caught only by the parity check. Fix: `dropDuplicatesWithinWatermark(["session_id","seq"])` before item counts and the log.
- Review questions (skipped 2026-12-04, revisit before interviews): which mechanism blocked each duplicate set (seq state vs watermark); why item writes get stale-skipped inside one batch (two windows for the same aid written in random order; the older window is correctly rejected); why pin versions (reproducible environment).

## Q10. Embedding-based retrieval: how do we train, index and evaluate it? (status: open, 12/7)

- Which data trains the item embeddings, and why must it end before the evaluation week?
- HNSW vs IVF-PQ vs exact search: what do we trade (recall, latency, memory, build time) at ~1.8M items?
- How do we measure retrieval separately from ranking (recall@K per channel and merged)?
- What happens to items that appear after the index was built (freshness / cold start)?

## Q11. Gateway: reading features from Redis (status: in progress, 2026-12-05)

Redis basics, worked through hands-on in a scratch Redis (`redis-lab`, port 6380):

- A missing key returns `nil`, not an error. The gateway must handle it: treat the session as new (window counts 0, no recent aids, trending only). This is cold start.
- A session can also be present but stale. Example: `last_ts` = 10:00, `clicks_30m` = 5, request at 11:00. Spark only writes on a new event, so Redis still says 5, but the true 30-min count is 0.
  - Your answer: the 5 is wrong at 11:00; recent aids still help after ~30 min but not after 3 days.
  - Rule: if `now - last_ts > 30 min`, window counts read as 0. `last_aids` stays usable up to a cutoff to be measured on OTTO, not guessed. (If idle less than 30 min, some counted events have already left the window; the gateway can't subtract them because per-event times are not in Redis. Accepted approximation for v1.)
  - `nil` = no information; stale = old information to use selectively.
- Key prefixes (`sess:`, `item:`) are namespaces. Session ids and aids are both integers, so without prefixes session 42 and item 42 would overwrite each other. Your answer: overwrite, data lost. Correct.
- Persistence: by default Redis snapshots to disk (RDB) and a clean restart loads it (tested: `sess:42` survived `docker restart`). A crash loses everything since the last snapshot.
- If Redis loses data, does it recover? Your answer: not a disaster, Spark computes and overwrites. Correction: Spark does remember each session (state store in `checkpoints/`). The next event for that session rewrites the full value. With `HINCRBY` deltas the base would be lost for good; with full-value `HSET` (Q2) it self-heals. Sessions with no further event stay missing.
- The load test hit this for real: snapshots caused the OOM kill (see load-test.md), and snapshots are now off (decisions.md, 2026-12-05).

Open (next):
- Which clock is "now" in a replay, where `last_ts` is 2022 event time and the wall clock is 2026? Time zone for hour/weekday features?
- Trending: Redis has one `item:{aid}` hash per item and no top-K list. Who builds the list, how often, and how are clicks/carts/orders weighted? What about items whose last window is old?
- Redis slow or down: timeout per request, what to return, and whether to keep trying every request (circuit breaker).

## Study questions (answer while building)

Status: **open**

1. Kafka: what is a partition? Why does partitioning by `session_id` keep one session's
   events in order? Where are consumer offsets stored?
2. Spark: why does `groupBy` trigger a shuffle, and why is a shuffle expensive?
3. Structured Streaming: what does a 10-minute watermark mean? What happens to an event that
   arrives later than that?
4. Structured Streaming: where is the state stored, and what is in the checkpoint directory?

---

## Q4. How much user-history KV can session traffic actually reuse? (experiment, 12/17-12/18)

Status: **open**

Treat every OTTO event as one recommendation request from that session. Using the replayer
and the Spark backfill:

1. What do the inter-request gaps look like for one session?
2. How long is the history at each request, and how much is new since the previous request?
3. With a per-user cache (LRU by capacity + idle TTL), what share of prefill tokens is saved?
   What capacity gives 80% hits?
4. Prefix matching only hits when the leading tokens stay the same. Compare append-only
   history, a sliding window of the last N events, and a window that jumps in blocks.
   What do you expect before running it?

Your answer:

Result:
