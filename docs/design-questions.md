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

## Q10. Retrieval channels and their evaluation (status: decided 2026-12-06; embedding retrieval dropped, co-visitation built)

- Which data trains the item embeddings, and why must it end before the evaluation week?
- HNSW vs IVF-PQ vs exact search: what do we trade (recall, latency, memory, build time) at ~1.8M items?
- How do we measure retrieval separately from ranking (recall@K per channel and merged)?
  - Note (2026-12-05, from outside feedback on "multi-channel beats single-channel ItemCF by X%"): adding a channel almost always raises merged recall, so the total is not evidence. Report each channel's marginal gain (merged recall with vs. without that channel) at the same total candidate budget K, next to a reference point (a known OTTO baseline / leaderboard score).
- What happens to items that appear after the index was built (freshness / cold start)?
- Answers so far (2026-12-06):
  - Training on week 4 too: your answer: the results overlap with the answers, there is a term for it. That is data leakage (the 12/5 `session_from_future` problem again): embeddings would have seen the co-occurrences the evaluation asks for, so offline recall would be too optimistic, not useless. Decision: item2vec and co-visitation are built from weeks 1-3 only; week 4 is for evaluation.
  - Exact search: your answer: latency too high. One query is 1,855,603 x 64 = ~119M multiply-adds; to be measured against HNSW, not guessed. Approximate search is acceptable at the retrieval stage: it returns 100-200 candidates for ranking to sort, so missing one true neighbour costs little.
  - New items: no vector (and no co-visitation neighbours) until retrained; embedding retrieval can't surface them. Your answer: trending can. Also recent aids, once the user has viewed it.
- Decision: add a co-visitation channel (weeks 1-3, top-K neighbours per aid) on 12/7 morning, before item2vec, as the reference point; 12/13 buffer if 12/7 overflows.
- Evaluation and co-visitation design (2026-12-06):
  - Where to cut a week-4 session into history and answer? Your answer: at a random point. Correct: live requests arrive at every stage of a session (just arrived, browsing, about to buy); always cutting before the last event would only test the end. This is also OTTO's own protocol. Answer after the cut: the next click, and all carts and orders.
  - The cut time is the request time: features, trending window and recent aids must be as of that moment (`request_ts`, Q11), never later.
  - What counts as "together"? Your answer: not if more than a day apart. Decision: pairs within 24 h in the same session. Long sessions make many pairs (495 events -> ~122k pairs), so the number of pairs per session may need a cap; measure first.
  - Clicks vs carts vs orders? Your answer: carts and orders weigh more (same reason as trending). Decision: weight a pair by the type of the second item; compare weighted vs unweighted on cart / order recall instead of fixing weights by hand.
- Evaluation set (decided 2026-12-06). Week 4 starts 2022-08-22 00:00 Berlin (1661119200000 ms). 1,801,251 sessions start in week 4 (all have >= 2 events; 442,986 with a cart, 173,119 with an order); 3,521,833 more span weeks 3 -> 4.
  - Which sessions? Your answer: also those spanning weeks 3 -> 4; their week-3 events being in the training data is not leakage. Correct: leakage means seeing the answer, and those events are part of the question (history); a live model is also trained on the past. Rule: the cut is at an event at or after week 4 start, so every answer event is in week 4. Using only sessions that start in week 4 would bias the test toward short, new sessions.
  - How many? Your answer: 100,000 sessions, fixed seed. Standard error of a recall near 0.5 is about sqrt(0.25 / n): 0.5 points at n = 10,000, 0.16 points at n = 100,000. Only sessions with orders after the cut count for order recall, so report the actual n per type and its error.
  - Sessions with no answer of a type: your answer: leave them out of that type. Recall per type = sum of hits / sum of min(K, number of answers) over sessions that have answers of that type (OTTO's formula; the min(K) keeps a perfect score reachable).
  - Request time = the time of the last history event (the gateway is called right after it); recent aids and trending are taken as of then.
- Baseline (measured 2026-12-06, `eval/build_eval_set.py` + `eval/recall.py`, results in `eval/results/baseline.json`):
  - Eligible sessions (an event in week 4): 5,323,084; sampled 100,000 (seed 42), built in 3.8 s, peak 3.0 GB. With answers: next click 98,044 (se 0.14 points), carts 17,197 (se 0.33), orders 7,747 (se 0.57).

    | K | channel | clicks | carts | orders |
    |---|---|---|---|---|
    | 20 | recent | 0.2786 | 0.2465 | 0.4874 |
    | 20 | trending | 0.0114 | 0.0119 | 0.0096 |
    | 20 | merged | 0.2820 | 0.2490 | 0.4891 |
    | 50 | merged | 0.2868 | 0.2523 | 0.4919 |
    | 200 | trending | 0.0376 | 0.0369 | 0.0370 |
    | 200 | merged | 0.2988 | 0.2641 | 0.5013 |

  - Reading: almost half of ordered items were already viewed in the session; site-wide trending covers ~4% even at 200; ~70% of next clicks are items neither channel finds (new to the user), the gap co-visitation and embeddings have to fill.
  - Code questions. Recent's cart recall drops from 0.2465 @20 to 0.2451 @50 with identical candidates: your answer: the denominator grows. Correct: min(K, answers) is larger for sessions with more than 20 carts. A request at 10:50 reads the window ending 10:00 (events 09:00-10:00), never events after the request: your answer: no look-ahead. Correct. Why sort session ids before sampling: your answer: otherwise the order isn't fixed. Correct: `group_by` output order varies between runs, so the same seed would pick different sessions and results wouldn't be reproducible.
- Co-visitation build (decided 2026-12-06). Weeks 1-3: 163,955,181 events, 11,098,528 sessions, 1,825,499 aids. Pairs within 24 h, estimated from 20,000 sampled sessions x 555: ~4.4e9 raw, ~1.7e9 unique per session; at ~12 bytes a pair ~20 GB, more than the machine can hold.
  - How to split? Your answer: by aid A. Correct: all pairs of A are in one part, so each part's top-K neighbours are final. Splitting by session leaves partial counts that must be summed across parts, which is the 20 GB table again.
  - A pair repeated in one session? Your answer: once. Score = number of sessions with A and B within 24 h (unweighted), or the sum over sessions of the heaviest type of B (weighted: click 1, cart 11.5, order 38.2, the trending weights). Both are built and compared on recall.
  - Where to keep the table? Your answer: in the gateway's memory. 1.83M aids x 20 neighbours = ~36.5M entries x 8 bytes = ~290 MB; no network hop and no load on the nearly full Redis. Cost: one copy per gateway instance, loaded at startup, reloaded when the offline job rebuilds it.
- Request-time scoring (decided 2026-12-06). Your answers: add the scores of a neighbour found from several recent aids; weigh recent aids by recency; normalise first. Implemented as: sum over recent aids; recency weight 1.0 for the most recent falling linearly to 0.1 for the 20th; each aid's neighbour scores divided by its best neighbour's score. Whether recency and normalisation help was measured, not assumed.
- Co-visitation results (measured 2026-12-06, `offline/covis.py`, `eval/recall.py --covis`, `eval/results/covis.json`):
  - Build: 1,089,316,162 distinct (A, B) pairs from weeks 1-3, 50 parts by aid, 140 s, peak memory 8.2 GB; top 20 per aid for 1,820,491 aids, 322 MB Parquet (both scores).
  - Best merged (recent + co-visitation + trending), against recent + trending:

    | K | variant | clicks | carts | orders |
    |---|---|---|---|---|
    | 20 | baseline | 0.2820 | 0.2490 | 0.4891 |
    | 20 | n, recency, norm | **0.3777** | **0.2962** | 0.5185 |
    | 20 | w, recency, norm | 0.3589 | 0.2986 | **0.5232** |
    | 200 | baseline | 0.2988 | 0.2641 | 0.5013 |
    | 200 | n, recency, norm | **0.4668** | 0.3877 | 0.5873 |
    | 200 | w | 0.4352 | 0.3876 | **0.5918** |

  - Marginal gain of co-visitation @20: clicks +9.6 points, carts +4.7, orders +2.9; @200: +16.8, +12.4, +8.6.
  - Recency + normalisation help at small K (n @20 clicks 0.3686 -> 0.3777, orders 0.5122 -> 0.5185) and stop mattering at K=200 (all variants within 0.1 point): with 200 slots most neighbours fit anyway, so order matters less.
  - Session count (n) is clearly better for clicks (@20 0.3777 vs 0.3589, se 0.14). Type-weighted (w) is ahead for orders by ~0.5 point at @20 and @200, inside the order standard error (0.57), so not shown to be better.
  - Decision (v1): n with recency and normalisation. Separate click and buy tables are a possible later step.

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
- Which clock is "now"? (decided)
  - Wall clock in a replay: wrong. Every session looks idle for 4 years, all window counts become 0, and nothing errors (silently wrong).
  - Your answer: the request carries its own time (`request_ts`). Exact for the 12/10 evaluation replay, where each OTTO event becomes one request at that event's time.
  - Your answer: if `request_ts` is empty (live traffic), use the wall clock; live `last_ts` is real time too.
  - Rejected: a "replay clock" (max event time Spark has processed, written to Redis). It lags behind the true now, so `now - last_ts` comes out too small and stale sessions look active.
  - Spark lag still matters with an exact `request_ts`, in another form: events from the last micro-batch are not in Redis yet, so features are a little behind (freshness). Your answer: they arrive with the next micro-batch. To measure at live replay rate, not guessed.
  - Decision: `request_ts` optional in the request (ms); if 0, use the wall clock.
- Time zone for hour / weekday / is_weekend (decided)
  - Your answer: why convert; use UTC, it's uniform. Half right: store and send timestamps as UTC ms (Redis `last_ts`, `request_ts`), but compute calendar features in the user's local time.
  - Evidence from the data: the train set spans 2022-07-31 22:00:00 to 2022-08-28 21:59:59 UTC, i.e. exactly Aug 1 00:00 to Aug 28 23:59:59 in Germany (UTC+2 in summer). Events per UTC hour: lowest at 02 UTC (0.50%, 04:00 in Germany), highest at 19 UTC (7.64%, 21:00 in Germany).
  - With UTC, events at 22-23 UTC (2.59% + 1.41% = 4.0% of all events) get the wrong weekday / is_weekend: Friday 23:30 UTC is Saturday 01:30 in Germany.
  - Decision: compute calendar features with the named zone `Europe/Berlin` (handles summer/winter time), never the machine's local zone (this Mac is US Pacific; a cloud host may be UTC).
- Trending (decided)
  - Reading all 1,855,603 `item:*` hashes per request is far too slow (just scanning 12.8M `sess:*` key names took 8 s). Your answer: too slow for ms. Correct.
  - Your answer: the list is the same for everyone, so compute it once; Spark computes it.
  - Your answer: freshness matters, rank 21 may be on the next page and lose sales. Correction: trending is a retrieval channel (top 100-200 candidates), not the final order; page position is decided by the ranking models (12/9, 12/14).
  - Decision: Spark writes a Redis sorted set per 1-h window, `trending:<win_end>`, with `ZADD` full scores (idempotent, like `HSET` in Q2). The gateway reads `ZREVRANGE` top 200 of the last **closed** window before "now": stable (a just-opened window has only minutes of data) and no look-ahead in the evaluation replay.
  - Weights. Your answer: carts and orders > clicks; clicks are easy, sales don't lie. Measured event mix: clicks 89.85%, carts 7.80%, orders 2.35% (clicks = 38x orders), so OTTO's metric weights 1/3/6 would still be dominated by clicks.
  - Decision (v1): score = clicks + 11.5 x carts + 38.2 x orders (inverse frequency: each type contributes equally overall). Tune on offline recall on 12/10.
- Redis slow or down (decided for v1)
  - Your answer: use the checkpoint. Correction: the right idea (fall back to a saved copy), wrong copy. Spark's checkpoint is Spark's internal format (5 GB for sessions), on disk, on the Spark machine: unreadable for the gateway and far too slow.
  - Decision: the gateway keeps the last successfully read trending top 200 in memory and refreshes it in the background. Session features are per user (12.8M) and are not cached.
  - Redis error or timeout: session = new session (counts 0, no recent aids); retrieval = in-memory trending only. Never an error, never wait past the timeout. The response carries `degraded=true` and a metric counts degraded requests by reason.
  - Timeout (decided). Measured with the gateway on an idle machine (one client, one session, 5,000 requests): end-to-end p50 0.18 ms, p95 0.25 ms, p99 0.33 ms; Redis `HGETALL` 4,895/5,005 calls <= 0.2 ms, 5,004 <= 3.2 ms, all <= 6.4 ms. With Redis paused (`docker pause`) and the 50 ms draft timeout: 20/20 requests degraded, p50 51.9 ms.
    - Your answer: too large and every request waits for nothing while Redis is stuck; too small and normal calls are misjudged as timeouts. Decision: 5 ms. To re-measure under concurrent load.
    - One budget per request, shared by the session read and the trending read (`context.WithTimeout`): with a budget per call a stuck Redis would cost 100 ms. Your answer: 100 ms. Correct.
    - No retries (`MaxRetries: -1`). Your answer: a retry doesn't fit in the budget. Also: Redis is slow when it is busy, and retries double its load (retry storm).
  - Circuit breaker. Your arithmetic: Redis down 10 min at 1,000 req/s with a 50 ms timeout = 600,000 requests x 50 ms = 30,000 s (8.3 h) of total waiting. Your fix: a maximum wait (that is the timeout, which every request still pays). Correction: after repeated failures stop calling Redis for a while (open), then let one request probe (half-open), close on success.
  - Features from the future (`last_ts` > request time, e.g. request 14:00, `last_ts` 14:11). Your answer: offline evaluation would be far from reality. More precisely: `last_aids` at 14:11 contains the very items clicked between 14:00 and 14:11, i.e. the answers the 12/10 evaluation asks us to predict. Recall would look much better offline than it can ever be online (look-ahead leakage), so the gateway serves such a request as a new session (`session_from_future`).
  - Lesson from testing: with snapshots off, restarting Redis = emptying Redis (4.4 GB of features). Use `docker pause` for outage tests; a real restart needs a rebuild (replay).
- Found while reading the code (2026-12-05); all fixed except the recent-aid quota (12/7):
  - Window boundary: the draft used `now - last_ts > 30 min`; Spark keeps (t - 30 min, t], so an event exactly 30 min old is out. Fixed to `>=` (test `TestWindowBoundaryMatchesSpark`).
  - A malformed number in Redis parses as 0 without an error: no crash, but silent. Add a parse-error metric.
  - An aid retrieved by both channels is tagged only with the first (recent), which undercounts trending in the per-channel evaluation. Tag every channel.
  - Recent aids fill all k slots: a session idle for 3 days with 20 last aids gets 0 trending items. Needs a per-channel quota and/or an age cutoff (measured); do it on 12/7 with the third channel.
  - When a cached trending window expires, every concurrent request reads Redis for the same list (cache stampede), right when Redis may be slow. Let one request read and the others wait for it (singleflight).
  - Trending fallback freshness depends on steady traffic: live, `lastGood` is refreshed every 30 s; in a sparse test it can be any old window.
- Fixes, measured 2026-12-05 (idle machine, one client, `docker pause` for the outage):
  - Circuit breaker (`breaker.go`): opens after 5 consecutive Redis failures, stays open 1 s, then lets one probe through (half-open). With 5 ms timeout: normal 5,000 requests p50 0.19 ms, p99 0.48 ms, 1 degraded (a timeout, 0.02%). Redis paused, 2,000 requests: all degraded, p50 0.05 ms (5 requests paid the 5 ms timeout, then the breaker opened). Unpaused: the first probe after the cooldown closed it; 2,000 requests, 0 degraded.
  - Singleflight for trending reads: one Redis read per expired window, with its own budget; waiting requests leave at their own deadline with the fallback.
  - `Candidate.sources` lists every channel (proto field 4). Live check: session 4362779 got aid 1125638 tagged recent + trending.
  - `gateway_parse_errors_total{field}` counts malformed fields (value read as 0 / default).
  - `tools/load_test.py` counts session keys with SCAN instead of KEYS.
- Concurrency test (2026-12-06; client and gateway on the same 14-core machine, 200,000 sampled sessions, `request_ts` 2022-08-28 22:00 UTC, 50,000 requests per level, closed loop):
  - c=1: 3,956-4,905 req/s, p99 0.37-0.48 ms, 0 degraded. c=4: 0 degraded, p99 0.53-0.61 ms. From c=16 up almost every request degraded with the breaker open, so those latencies don't measure the Redis path.
  - Bug found: a request let through while the breaker was closed finished after it had opened, and its success closed it without a probe (log: `open -> closed`). Your answer: late failures don't count either. Fix: results carry the generation they were allowed in and are ignored after any state change (`TestBreakerIgnoresLateResults`). Re-run: every reopen now goes through `half_open`.
  - Timeouts under concurrency: 98 HGETALL calls over 5 ms in the first run. Your choice: raise the budget to 10 ms. Re-run: still 202 of 102,244 calls (0.2%) over 10 ms, and 5 in a row still open the breaker for 1 s.
  - Redis itself is not slow: server-side HGETALL averages 12.5 us per call (`INFO commandstats`), and `redis-benchmark` inside the container does ~295k GET/s at p50 0.031 ms with 16 connections. The tail is on the host -> Docker Desktop port forwarding -> VM path and in CPU contention with the client on the same machine.
  - Clients saw a few ~2 s maxima, but every request measured inside the gateway finished within 12.8 ms: the stall is in the client or the gRPC transport, not in the gateway. Not investigated yet.
  - "5 consecutive failures" is fragile when many requests are in flight: a burst of 5 slow calls out of thousands opens the breaker and degrades a full second of traffic. Decision (yours): open on a failure ratio instead, >= 50% of >= 20 calls in the last 1 s (10 slices of 100 ms). Re-run: c=16 went from ~100% degraded to 0 degraded (26,360 req/s, p99 1.23 ms); Redis paused at c=16: 20,000/20,000 degraded at p50 0.16 ms; back: 30 degraded until the probe closed it.
  - c=64 still failed, and reopened right after every recovery. Cause, measured: 64 simultaneous TCP connects to Redis through Docker Desktop's port forwarding take p50 12.6 ms, 60 of 64 over 10 ms. A cold pool can't grow inside the budget: the connect times out, counts as a failure, the pool stays small, the next request connects again. Fix: open the connections at startup (`-redis-min-idle 64`; go-redis caps the pool at 10 x GOMAXPROCS = 140, Redis showed 134 clients with 256 requested).
  - Final run, warm pool: c=1 4,903 req/s p99 0.35 ms; c=4 8,604 req/s p99 0.48 ms; c=16 30,316 req/s p99 0.87 ms; **c=64 41,312 req/s p99 3.0 ms, 0 degraded**. c=128 and c=256: throughput flat at ~21k req/s, the CPU is saturated (gateway 379%, client on the same machine), requests queue past the 10 ms budget and the breaker opens. That is overload, not a Redis problem; capacity beyond c=64 needs the client on another machine to measure.
  - Code questions. Why let only one probe through after the cooldown? Your answer: a Redis that just came back could be knocked over again. Correct: opening for everyone at once lets the backlog hit it, it fails, the breaker reopens (flapping). Why is a missing key (`redis.Nil`) not a failure? Your answer: every new user would count as a failure and the breaker would open for no reason. Correct: `nil` is a healthy answer; counting it would open the breaker on a few new sessions in a row, and more often the more new users arrive.

## Q12. Generative recommender: what does it do, and how big is the vocabulary? (status: in discussion, 2026-12-06)

- Constraint: OTTO items are anonymous integer ids (no titles, text or images), so the LLM part works on id sequences (generative recommendation), not on language.
- Options discussed: A generative retrieval (a small GPT-style model generates next items with beam search), B LLM-style serving (KV-cache reuse, incremental decoding, batching), C both. Your choice: C.
- Retrieval or ranking? Your question: which does the market ask for more, and is LightGBM still needed. Answer:
  - Production generative recommenders are used for both (published examples: retrieval with semantic ids, ranking with long user-history sequences, and end-to-end systems replacing parts of the cascade). Ranking is where most of a recommender team's model iteration happens, and gradient-boosted trees / deep CTR models remain the standard rankers.
  - With ids only, a ranker's strength is cross features (co-visitation score, recency, counts, trending), which LightGBM handles well and cheaply. Decision: the generative model is a retrieval channel; LightGBM stays as the ranker and gets the generative model's score as a feature. This keeps the backfill and the Milestone 2 consistency check meaningful (they exist for the ranker's features).
- Open: item vocabulary: keep only the N most frequent ids (simple; rare items can never be generated) or semantic ids (a few short codes per item, e.g. (12, 305, 7), built by clustering, here from co-visitation). Where to train: this Mac (no NVIDIA GPU, small models only) or ICE H100 (queue, shared with vllm-gr).
- Item vocabulary (decided 2026-12-06): semantic ids, e.g. (12, 305, 7): each step chooses among a few hundred codes instead of ~100k ids, so the output layer stays small (it would cost more than the model body for a small model on the Mac), every item can be generated (no "other" bucket), and similar items share prefixes. Codes come from clustering items by co-visitation. Cost: an encoding step, 3 decoding steps per item, and invalid code combinations must be filtered.
- Training time on ICE H100 vs Mac: not measured. Back-of-envelope: ~6 x params x tokens = 6 x 20M x 0.5B (164M events x 3 codes) = 6e16 operations per epoch; the GPU speeds are assumptions, so only the order of magnitude: minutes on an H100 (plus queue and setup), hours on the Mac. Plan: time 100 steps on the Mac first; move the full run to ICE if one epoch takes more than a night.
- Serving idea (yours, 2026-12-06, for 12/7): precompute generation for popular items and keep it in a local cache; generate on demand for the cold ones. This is the usual offline + online hybrid (trending and the co-visitation table already work this way). The key decides the hit rate: a whole session sequence is almost never repeated, so the cache key would be the last viewed item ("after A, the model generates ..."), with full-history generation online (KV cache, batching) for misses. To measure before deciding: how much traffic the top-N items cover, and how much recall a last-item-only generation loses vs full history.
- OneRec-style end to end (discussed 2026-12-06): the full system (one large model replacing the cascade, multimodal semantic ids, cluster pre-training, alignment on live rewards) is out of reach here. A small version fits: (1) the generative model's own top 20 vs the cascade on the same evaluation set (12/7, almost free); (2) DPO alignment with order > cart > click pairs: dropped on 2026-12-07 in favour of shipping a feature end to end on 12/9 (decisions.md).
- Where to train (decided 2026-12-06): this Mac (your choice). Small model on CPU / Apple GPU (MPS), sized to train in hours, not days.

## Q13. Point-in-time backfill of ranking training data (status: decided 2026-12-06)

- Which week do training samples come from? Your answer: not week 4 (leakage). Week 3 was open. Correction: the co-visitation table built from weeks 1-3 already contains the week-3 answers, so on week-3 samples the co-visitation score would be too good; the ranker would learn to trust it fully and then meet weaker scores on week 4 (training-serving skew). Decision: shift everything by one week. Training: co-visitation from weeks 1-2, samples cut in week 3, answers only before week 4. Evaluation / serving: co-visitation from weeks 1-3, samples cut in week 4. The table only ever uses weeks before the cut.
- Negatives: your answer: sample. All ~199 negatives per session give ~200:1 imbalance and a large table; sampling is faster and the shifted probabilities don't change the order. Decision: keep every positive, 20 random negatives per session (fixed seed); drop sessions whose candidates contain no positive (that is a retrieval miss, nothing to learn for ranking).
- Which features are point-in-time? Your answer: all of them. Correct: co-visitation score, last-hour item counts, session counts and "viewed recently" all depend on the cut time. They reuse the serving code: session features via `session_features.update()`, item counts via `item_counts()`.
- Features (as of the cut): session 30-min counts (clicks, carts, orders, distinct aids), mean gap; candidate x session: in recent aids, rank in recent aids, views in the session, seconds since last viewed, co-visitation score, number of recent aids pointing to it, channel flags (recent / co-visitation / trending); candidate: last closed hour clicks / carts / orders and trending score; context: hour and weekday in Europe/Berlin. Labels: clicked next, carted, ordered.
- Results (measured 2026-12-06, `offline/covis.py --end-ts`, `offline/item_hourly.py`, `offline/backfill.py`):
  - Weeks 1-2 co-visitation: 752,662,598 distinct pairs, 1,741,802 aids, 78 s. Hourly item counts with `item_counts()` (Spark): 82,377,714 (hour, aid) rows in 36 s, the same count as the independent polars count in Q11.
  - Train (week 3): 5,704,612 eligible sessions, 100,000 sampled; 41,840 kept, 58,160 dropped (no positive among the 200 candidates); 886,791 rows; positives click 37,540, cart 11,385, order 8,282; 20 s, peak 11.4 GB.
  - Eval (week 4, the recall evaluation set, all candidates): 19,997,143 rows, 37 s. Click answers among the candidates: 45,765 of 98,044 sessions = 0.4668, exactly the merged recall@200 from `eval/recall.py`: the backfill retrieves the same candidates.
  - Bug found: Spark writes a directory with `.crc` files next to the Parquet parts; read it with a `*.parquet` glob.

## Q14. LightGBM ranker (status: decided 2026-12-06)

- One model or three? Your answer: three (click, cart, order). Correct: the patterns differ (orders are mostly items already viewed or carted; the next click is often new), so each model weighs features its own way.
- Objective? Your answer: learning to rank (LambdaRank). Correct: it optimises the order inside a session, which is what recall@20 measures. LambdaRank learns only from groups with both positives and negatives, so each model trains on the sessions with at least one positive of its type.
- How to separate retrieval from ranking? Your answer: a missing answer is retrieval's fault; with the answer among the candidates it measures ranking. Reported: (1) retrieval ceiling = answers among the 200 candidates; (2) end-to-end recall@20 after ranking; (3) ranking ability = (2) / (1). Baseline order: the merge order (recent -> co-visitation -> trending), recall@20 clicks 0.3777.
- First results (measured 2026-12-06, `training/lgbm_ranker.py`, `eval/results/ranker.json`; 22 features, early stopping on 10% of training sessions, 30 s in total):

  | target | ceiling @200 | merge order @20 | LightGBM @20 | ranking ability | train sessions | best iteration |
  |---|---|---|---|---|---|---|
  | clicks | 0.4668 | 0.3777 | **0.3853** | 0.809 -> 0.825 | 33,786 | 115 |
  | carts | 0.3877 | 0.2962 | **0.3012** | 0.764 -> 0.777 | 7,837 | 46 |
  | orders | 0.5873 | 0.5185 | **0.5269** | 0.883 -> 0.897 | 4,553 | 21 |

  - Gains are small: clicks +0.76 points (se 0.14, real), carts +0.50 (se ~0.33), orders +0.84 (se ~0.57, not clearly above noise). The merge order is already a strong hand-made ranking: recent aids first, then co-visitation by score.
  - Most of the loss is retrieval: the ceiling caps clicks at 0.467, and ranking already places 81-90% of retrieved answers in the top 20.
  - Top features (gain share): clicks in_recent 0.31, covis_score 0.24; carts views 0.37; orders views 0.50, secs_since_view 0.30. "Views" counts every event type: features by type (carted / ordered before in the session) are missing.
  - Few training sessions for carts and orders (4,553 for orders; the model stops after 21 trees). Next levers: more training sessions, type-aware history features.
- Improvement attempt (measured 2026-12-06): 4 type-aware features (n_clicked, n_carted, n_ordered in the session, secs_since_buy) and 500,000 training sessions (208,601 kept, 4,419,946 rows; backfill 68 s, peak 13.6 GB). Ablation, recall@20 on week 4, each run trained in 30-50 s:

  | variant | clicks | carts | orders |
  |---|---|---|---|
  | merge order (no model) | 0.3777 | 0.2962 | 0.5185 |
  | old features, 41,840 sessions | 0.3842 | 0.3017 | 0.5279 |
  | old features, 208,601 sessions | 0.3864 | 0.3021 | 0.5291 |
  | new features, 41,840 sessions | 0.3844 | 0.2999 | 0.5282 |
  | **new features, 208,601 sessions** | **0.3865** | **0.3029** | **0.5305** |

  - Every difference between the four models is 0.0-0.3 points, below the standard errors (clicks 0.14, carts 0.33, orders 0.57). Neither more data nor the new features measurably helped; two samples of the same setup differ by ~0.1 point (0.3853 vs 0.3842 for clicks).
  - Why the type features add little: `views` and `secs_since_view` already carry most of it (orders: views 0.66 of the gain; n_carted 0.01).
  - Conclusion: the ranker beats the merge order by ~0.9 point on clicks (real) and ~0.7-1.2 on carts / orders (within noise); it has reached what these features allow. The bigger lever is retrieval (ceiling 0.467 for clicks). Kept: new features, 500k sessions (`data/models/new500k/`), best on all three but not significantly.

## Q15. Milestone 2: online/offline consistency, release gate, rollback (status: decided 2026-12-06)

- Can the check use today's Redis? Your answer: no, it leaks. Correct: Redis holds the state after all 4 weeks, so a request at a 2022 time sees future features (the gateway answers `session_from_future`). Your fix: a separate topic replayed from the start. Decision: like the drills, own topic + Redis db 3 + checkpoint dir, replay the first 2M events, stream them; Redis then stands exactly at event 2M. For sampled sessions the request time is their last replayed event, so the gateway and the offline code see the same events.
- How to compare? Your answer: integers equal, floats approximately. Decision: counts exactly equal; mean gap within 0.001 (Spark rounds to 3 decimals); lists (recent aids, trending) equal in content and order; calendar features equal. Pass = 0 mismatches; every mismatch is investigated (the `>` vs `>=` window bug was a "tiny" difference).
- Release gate. Your answer: block models that get worse, not ones that fail to improve. Correct: on the frozen week-4 set, differences between good models were 0.0-0.3 points with standard errors 0.14-0.57, so "must beat the current model" would block good models by noise. Rule: block if any target's recall@20 drops by more than 2 standard errors vs the current model, or scoring latency is over budget, or the feature list differs from the backfill schema.
- Versioning and rollback: a version directory per model (three boosters, feature list, params, eval results, data versions); a `current` pointer; promote = move the pointer after the gate passes; rollback = move it back.
- Consistency check results (2026-12-06, `tools/consistency_check.py`, Redis db 3, first 2,000,000 events streamed by the real job in 119 s, 2,000 sampled sessions, gateway `cmd/dump`):
  - Session features (4 counts, mean gap, last_ts, last 20 aids) and calendar features: 0 mismatches in all runs.
  - Run 1: trending differed in every compared session. Cause: ties. Redis orders equal scores by member string, and ZREVRANGE returns them descending ("823143" before "713153"); the offline code (evaluation, backfill) broke ties by aid ascending, so order, and at rank 200 even membership, differed. Fix: the offline code now uses the Redis order (serving is the reference). Re-running retrieval recall changed nothing at 4 decimals; the ranker moved within noise (clicks 0.3865 -> 0.3857, carts 0.3029 -> 0.3033, orders 0.5305 -> 0.5300).
  - 184 requests fall in the first replayed hour: no trending list in Redis or offline; the gateway serves its in-memory fallback by design. Counted separately, not as mismatches. One run had one Redis timeout on the first request after startup: reported as availability, not consistency.
  - Final run: 0 mismatches; trending compared for 1,816 sessions.
- Gate and rollback results (2026-12-06, `training/registry.py`):

  | version | clicks | carts | orders | scoring p99 (200 candidates x 3 models) | result |
  |---|---|---|---|---|---|
  | v1: 22 features, 42k sessions | 0.3842 | 0.3017 | 0.5279 | 1.68 ms | promoted (first version) |
  | v2: 26 features, 209k sessions | 0.3857 | 0.3033 | 0.5300 | 2.36 ms | passed, v1 -> v2 |
  | v3: no recent-aid features (deliberately bad) | 0.3375 | 0.2519 | 0.3961 | 0.16 ms | **blocked**: all three below current - 2 se |

  Rollback v2 -> v1 and forward again: one command each. Rolling back checks that the old model's features still exist in the current backfill schema (v1's 22 are a subset of the 26).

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

## Q16. Generative recommender: history format, semantic ids, training data (status: in discussion, 2026-12-07 Beijing time)

Measured on all of OTTO (4 weeks): 1,855,603 distinct items; 1,820,491 have co-visitation neighbours (~35k have none); 12,899,779 sessions, 216,716,096 events; session length p50 / p90 / p99 / max = 6 / 39 / 176 / 500 events; sessions longer than 256 events hold 7.5% of all events.

Reference: vllm-gr / OneRec (read 2026-12-07): history is appended in time order inside a fixed prompt and reused through prefix caching; one prefill, then the beams share the prompt KV and only their own generated tokens are appended (parent indices); semantic ids are 3 levels x 8192 codes; collisions are allowed and resolved to the most popular item (`sid_to_pid_strategy = most_popular_after_downsampling`); a 3-level trie (constraint table) restricts each decoding step to legal continuations, so every generated id is a real item.

- History order (your answer): time order, append only, so a new event never changes the existing prefix and the KV cache stays valid. "Most recent first" would change the whole prefix on every event.
- Event type (your answer): one type token per event (click / cart / order), placed **before** the item's 3 codes, so the model predicts the next action first. Consequence: at serving time the type token can be forced to click, cart or order and only the codes decoded, giving one candidate list per evaluation target from one prefill. Cost: 4 tokens per event instead of 3.
- Truncation (your answer): jump in blocks, L = 256: when the history reaches L, drop the oldest half at once, then append again. The cache is invalidated once per L/2 instead of on every event (a sliding window of the last N invalidates it every time). Open: L counted in events or tokens.
- Codes (your answer): 3 levels x 256 codes (16.8M slots for 1.86M items).
- Collisions (your answer): allowed; the most popular item of a code wins (popularity from weeks 1-3 only). Cost: the other items sharing that code can never be generated. To measure before accepting: how many items, and what share of week-4 clicks, become unreachable.
- Items without co-visitation neighbours (your answer): one separate first-level cluster; codes 2-3 inside it assigned by popularity (65,536 slots for ~35k items, no collisions).
- Data (your answer): semantic-id clustering, popularity and training sequences all from weeks 1-3; evaluation on the 100k week-4 sessions. Week-4 items never seen in weeks 1-3 have no code and cannot be generated: count them.
- Open: number of training steps on the Mac (time 100 steps first).
- Result (2026-12-07, `offline/semantic_ids.py`): weeks 1-3 have 1,825,499 items, 5,008 without co-visitation neighbours (the ~35k above counted all 4 weeks). Item vectors: 64-dim spectral embedding of the symmetrised top-20 co-visitation graph (top-K truncation makes the table one-directional, so A + A^T restores the missing edges).
  - First try, residual k-means with shared codebooks (RQ-KMeans) and collisions resolved by popularity: 536,851 codes used for 1.83M items, up to 4,722 items on one code; 71.3% of week-4 click targets (74.1% carts, 75.8% orders) lost their collision and could never be generated. Rejected.
  - Decided (your choice): hierarchical k-means (255 codes for a; inside each a its own k-means for b) and c = popularity rank inside (a, b) (de-duplication code, TIGER-style). 65,280 (a, b) groups, items per group p50 / p99 / max = 18 / 145 / 467; 56 groups exceed 256 and their overflow shares c = 255. 1,822,686 of 1,825,499 items are generable; unreachable week-4 targets: collisions 0.01% clicks / 0.03% carts / 0.03% orders, no code (new in week 4) 1.09% / 1.57% / 0.87%. 98 s, 6.4 GB peak memory on this Mac.
  - Cost: b means something different under every a, and c carries no meaning (popularity rank), so the model must memorise them per parent; fewer examples per token meaning than with shared codebooks.
  - Your answer on the popularity rule: an item that takes off in week 4 but lost its collision cannot be generated however good the model is: a ceiling on recall, read off `collision_loser_share`. In production: rebuild the ids periodically, or use time-decayed popularity.

## Q17. Generative model training and constrained decoding (status: decided 2026-12-07 Beijing time)

Training (measured on this Mac, M-series GPU via MPS): GPT-style decoder, 4 layers, d = 256, 4 heads, context 256 tokens, 3.42M parameters, tied embeddings, next-token loss on every position (padding ignored), AdamW 3e-4 with 200 warmup steps and cosine decay to 10%.
- 10 timed steps, batch 64 x 256 tokens: 0.118 s / step on MPS, 0.375 s on CPU (3.2x). Ray dropped (decisions.md).
- First run started at loss 147 (uniform guessing is ln 772 = 6.65): PyTorch's default N(0, 1) embedding, tied to the output layer, makes huge logits; GPT-2 init (std 0.02) fixed it (100 steps: 5.78 -> 3.43).
- Data (your choice): 20% of weeks 1-3 sessions (2.22M sessions, 32.8M events, 2.35M rows, 160M real tokens), one epoch, a checkpoint every 1000 steps so recall can be plotted against steps. 73% of tokens are padding (half the sessions have <= 6 events); packing several sessions per row would train ~3x more data per step (later, if the curve is still rising).
- Bug found by a test (2026-12-07): the server's block-jump history always starts at event 0 or a multiple of 32, but long sessions also got a tail window starting at n - 64, and some server contexts had no matching training row. 17.3% of weeks 1-3 events sit at positions >= 64. Fixed (rows start only at 0 and multiples of 32; a test checks every server context is a prefix of some row); training restarted (your choice) and the first run's checkpoints are kept in data/models/gen_misaligned_windows/.
- Data vs model size (rule of thumb, not measured): ~20 tokens per parameter is compute-optimal, i.e. ~68M tokens for 3.4M parameters; 20% already has 160M, so more data alone is unlikely to help much. The recall-vs-step curve decides whether ICE / a bigger model is worth it.

Constrained decoding (your answers):
- What it is: a trie of the real (a, b, c) codes; at each step only continuations that exist in the trie are allowed (other logits set to -inf), so every generated code is a real item (same idea as vllm-gr's constraint tables).
- Scores: log-probabilities over the full vocabulary, illegal tokens removed but not renormalised (A). Probability the model puts on illegal tokens is its own uncertainty; renormalising (B) would lift a path with a single legal child to probability 1. vllm-gr's CUDA path does the same; its NPU path renormalises.
- Beam: pruning is irreversible (with beam 1 an item whose first code ranks low never appears, however sure the later codes are), so beam = 128 (as vllm-gr runs OneRec), @20 = its first 20, @128 also reported.
- Type token: decode once per target type (click, cart, order). The history prefill is done once and its KV cache shared; only the 3 code steps run 3 times.
- Merge and marginal gain: placing the channel after co-visitation gives it no slots (recent + co-visitation fill K = 20), so the gain would be 0 by construction. Instead a quota q: recent + covis[:K-q] + gen[:q] + trending, unique, first K; q = 0, 5, 10 at K = 20 and 0, 50, 100 at K = 200. The quota is chosen on the evaluation set itself (mild test-set tuning; the 12/9 plan already does this; noted).
- Smoke test (step 13,000 of the misaligned run, 300 sessions, se ~0.03, pipeline check only): generative alone @20 clicks 0.336; q = 5 changed nothing at @20, probably because the model's top items repeat the session's own recent items, which the merge removes as duplicates. To check on the full run.
- Speed: 153 ms per session (beam 128, batch 8, sharing the GPU with training): 100k sessions would take > 4 h. Plan: the curve on 5,000 sessions; the final number after training, with a larger batch.

## Q18. Serving the generative model (status: decided 2026-12-07 Beijing time; built 12/7-12/8)

Reference read: vllm-gr (README "BeamAttn and KV cache reuse", design/module/beam_state.md, configuration/gpu_tuning.md "Shared prefix segmentation"). Two levels: inside one request all beams attend to the same cached prompt and each beam keeps only its own short suffix (reordered by parent indices each step; prefix and suffix attention merged by log-sum-exp); across requests vLLM's prefix cache stores KV in fixed-size blocks keyed by a hash of their content, reuses matching leading blocks, and evicts unreferenced blocks by LRU only when memory is needed (no TTL).

- Process (your answer): a separate Python model service called by the Go gateway over gRPC (Go cannot run the PyTorch model).
- Timeout (your answer): measure first, then set the budget: p50 / p99 for a cache hit (only new tokens) and a miss (full prefill), measured after training frees the GPU. On timeout the generative channel's q slots go back to co-visitation (the offline q = 0 merge).
- Cross-request cache (your answer): per session, keyed by session_id (not by content hash: users do not share history prefixes, so hashing buys nothing here), LRU by capacity plus a TTL of 30 minutes of inactivity. The TTL is something vLLM does not have and fits this system: the gateway starts a new session after 30 idle minutes, so an older cache can never be used again.
- New events between requests: incremental prefill, only the new tokens (4 per event) run against the cache. At a block jump (64 events) the cache is dropped and the remaining 32 events are prefilled again.
- Inside a request (your choice: build it): shared prefix as in vllm-gr. The offline evaluator copies the whole history cache once per beam (~2 MB per session at 256 tokens and 4 layers, x128 beams = ~256 MB copied per request, likely a large part of its 153 ms per session). The service keeps one prefix cache per request and a suffix of at most 3 tokens (type, a, b) per beam, reordered by parent index.
- Dynamic batching (your answer, completed): close a batch when the wait reaches X ms or N requests arrive, whichever first. Sessions have different cache lengths: pad to the longest in the batch and mask the padding in attention (PagedAttention is out of scope on the Mac).
- Time estimate (not measured): 7-9 h of build + discussion; core + shared prefix on 12/7, batching, gRPC, gateway, measurements and the A/B doc on 12/8. If 12/9 runs late, dynamic batching is first in the cut order.

### Q17 results (2026-12-07, eval/results/gen_step*.json)

Training: 36,700 steps (one epoch of the 20% sample) in 1.29 h on MPS, 0.126 s / step, loss 6.70 -> 1.82.

Recall vs step (first 5,000 evaluation sessions; generative channel alone, @20, clicks / carts / orders; se ~0.007 / 0.010 / 0.02):

| step | clicks | carts | orders |
|---|---|---|---|
| 4,000 | 0.241 | 0.138 | 0.235 |
| 12,000 | 0.278 | 0.153 | 0.308 |
| 24,000 | 0.309 | 0.158 | 0.409 |
| 36,700 | 0.316 | 0.162 | 0.425 |

Still rising, but the last 12,700 steps added under 1 point on clicks: more data or a bigger model is worth trying later, not needed for the project.

All 100,000 evaluation sessions, final checkpoint (clicks / carts / orders):

| | @20 | @200 |
|---|---|---|
| generative alone (@128 for the second column) | 0.351 / 0.249 / 0.519 | 0.464 / 0.349 / 0.582 |
| co-visitation alone (Q10, best @20 variant) | 0.186 / 0.129 / 0.165 | |
| recent + covis + trending (today's merge, q = 0) | 0.378 / 0.296 / 0.519 | 0.467 / 0.388 / 0.587 |
| q = 10 at @20, q = 100 at @200 | 0.368 / 0.293 / 0.518 | **0.507 / 0.412 / 0.623** |

- Alone, the generative channel is close to the whole three-channel merge (orders equal, clicks -2.7 points) and far above co-visitation alone.
- At @20 it adds nothing: giving it slots lowers clicks (0.378 -> 0.368 at q = 10). Its top items are mostly the session's own recent items, which the merge already has from the recent channel, so its slots displace co-visitation items.
- At @200, the candidate set the ranker reads, it adds +4.0 / +2.4 / +3.6 points (se 0.0016 / 0.0038 / 0.0055). Conclusion: the generative model is worth it as a breadth channel feeding the ranker, not as a top-20 channel. Quotas were picked on the evaluation set itself (noted in Q17).
- Evaluation speed: 4.46 ms per session (100k in 446 s) with the serving engine's shared-prefix decoder, batch 16; the offline copying decoder needed 153 ms (while sharing the GPU with training, batch 8).

### Q18 measurements (2026-12-07, serving/genrec/bench.py, eval/results/gen_serving_bench.json)

Replay: 3,000 week-4 requests (every event of 570 sampled sessions, real time order; history p50 35 events), beam 128, MPS, nothing else on the GPU.

- Prefill saved: the per-session cache prefilled 81.4% fewer tokens than a cache-less server (2,350 hits, 611 misses, 39 block jumps; 529 entries expired by the 30-minute TTL, none evicted by LRU).
- Latency, one request at a time: p50 / p99 14.3 / 23.6 ms with the cache, 14.0 / 21.3 ms without it. **The cache saves tokens but not latency here**: prefill is ~1.5 ms of the ~14 ms; decoding (3 types x 3 steps x 128 beams) is the rest. With a 3.4M-parameter model and histories capped at 252 tokens, prefill is cheap; the saving would matter with a larger model or longer histories (to show in the vllm-gr experiment, 12/12-12/13).
- Decoding, shared prefix vs prefix copied per beam: p50 13.1 vs 45.8 ms, p99 15.4 vs 72.5 ms (3.5x / 4.7x).
- Throughput (all 3,000 requests submitted at once, max_wait 2 ms): max_batch 1 / 4 / 16 / 32 -> 68 / 147 / 206 / 208 requests/s; batching gives 3x and saturates by 16. The wait times in this saturation test are queueing, not a latency figure; latency under a paced load is measured through the gateway on 12/8.
- Timeout budget (to decide on 12/8): the generative call alone is ~24 ms p99 at batch 1, above the gateway's 10 ms Redis budget, so it needs its own budget or an asynchronous / precomputed path.

## Q19. Feature freshness (status: measured 2026-12-07 Beijing time)

Definition (agreed): from the moment the event is handed to the Kafka producer (wall clock) to the moment Redis shows `sess:{session_id}` with version >= the event's seq, i.e. when the gateway can read it. Event timestamps (2022) are not used. Replayer and probe in one process (`tools/freshness.py`, one clock); every 100th (90/s) or 1000th (900/s) event after a 30 s warm-up probed; Redis polled every 10 ms, so each value can be up to ~10 ms late. Spark job: `sessions` query only, trigger 5 s, its own topic, checkpoint and Redis db 5 (existing data untouched; db 5 flushed after). Trending is not measured: it is hourly by design (a window is written when it closes).

Your prediction: p50 3 s, p99 5 s.

| load | events sent | probes | p50 | p90 | p99 | max | lost |
|---|---|---|---|---|---|---|---|
| 90 events/s (real OTTO average) | 18,900 | 162 | 3.31 s | 5.43 s | 5.70 s | 5.86 s | 0 |
| 900 events/s (10x) | 189,000 | 162 | 3.69 s | 5.87 s | 5.98 s | 6.32 s | 0 |

- Freshness = waiting for the next micro-batch (0-5 s, uniform) + processing that batch (~0.9-1.2 s per batch in the Spark log at both loads). Your prediction missed the processing part, which is why p50 is ~3.3-3.7 s, not 2.5-3 s.
- 10x the load costs only ~0.4 s at p50: the batch grows (about 440 -> 2,700 session rows) but its processing time barely moves. The trigger interval, not the load, sets freshness.
- What a session feature misses: events from the last ~3-6 s. The gateway's recent channel and session counters lag by that much; trending lags by up to an hour by design.
- To make it fresher: a shorter trigger (1 s would cut the waiting part to 0-1 s; cost: 5x more micro-batches and Redis write rounds, more Spark scheduling overhead), or continuous processing / a per-event consumer for session features. Not measured.

### Q19b. Trigger 1 s instead of 5 s (measured 2026-12-07 Beijing time)

Same setup, same events, only `--trigger "1 second"` (topics fresh90t1 / fresh900t1, Redis db 5 flushed between runs).

| trigger | load | events sent | probes | p50 | p90 | p99 | max | lost |
|---|---|---|---|---|---|---|---|---|
| 5 s | 90/s | 18,900 | 162 | 3.31 s | 5.43 s | 5.70 s | 5.86 s | 0 |
| 1 s | 90/s | 18,900 | 162 | 1.42 s | 1.82 s | 1.98 s | 2.01 s | 0 |
| 5 s | 900/s | 189,000 | 162 | 3.69 s | 5.87 s | 5.98 s | 6.32 s | 0 |
| 1 s | 900/s | 189,000 | 162 | 1.20 s | 1.59 s | 1.71 s | 1.73 s | 0 |

- 1 s trigger: p50 ~2.3-3x lower, p99 ~2.9-3.5x lower. 204 micro-batches in each 1 s run (vs ~42 at 5 s): ~5x more batches and Redis write rounds.
- Per-batch processing in the Spark log: ~0.7-1.1 s at 90/s, ~0.6-0.7 s at 900/s (last batches ~800 rows). With a 1 s trigger the job is busy most of the time: the processing time, not the trigger, is now the floor (~1 s). Going lower needs a cheaper per-batch path or a per-event consumer, not a shorter trigger.
- 900/s came out slightly fresher than 90/s at 1 s. Only one run each; not treated as a real difference.
- Agreed: sessions query defaults to a 1 s trigger (`--sessions-trigger`), items and log stay at 5 s (`--trigger`); see decisions.md. The runs above used `--trigger "1 second" --queries sessions` before this flag existed.

## Q20. End-to-end: generative channel in front of the ranker (status: measured 2026-12-07 Beijing time)

Leakage rule from Q13: ranker training samples are cut in week 3 with features from weeks 1-2, so every model whose output becomes a training feature or candidate must also be fit on weeks 1-2 only. Week-4 evaluation keeps the weeks 1-3 generative model (step_036700).

- Q: the backfill has one 200-candidate set per session for the three rankers, but the generative model decodes one list per type. Which list fills the quota?
  - Your answer: the clicks list only.
  - Why it is acceptable: one backfill, same data size, pipeline unchanged.
  - Cost: carts / orders rankers get candidates picked for the next click. To be measured: recall of cart / order targets with the clicks list (vs 0.249 / 0.519 gen-alone @20 with their own lists). Orders are often already carted (recent channel), so the loss there may be small; not measured.
- Q: what goes in the generative feature, given two models (weeks 1-2 for training, weeks 1-3 for eval) and many candidates not in the beam?
  - Your answer: the rank in the beam (log-probabilities of two models need not share a scale); null when not in the beam (LightGBM learns a default direction for missing).
  - Follow-up: beam is 128 but q = 100 slots. Your answer: give the rank to any candidate in the 128 beam, wherever it came from (a co-visitation candidate at gen rank 110 gets 110). The feature then means "where the generative model puts this item", independent of which channel brought it.
  - Follow-up: the rank loses confidence (top-1 at p = 0.9 vs a flat list). Your answer: no extra feature this time.
- Q: q, the arms, and what each shows.
  - Your answer: q = 100 (best @200 recall offline, 0.467 -> 0.507 clicks; it removes 100 co-visitation slots).
  - Arms: baseline (today's ranker), A = gen candidates (q = 100) without the feature, B = candidates + gen rank feature.
  - Your answer: A vs baseline tests the candidates (did retrieval give the ranker more answers it can use); B vs A tests the ranker (does it use the signal).
  - Correction: B vs A only tests "does the ranker use the signal" if the signal is equally good in training and evaluation; that is why the leakage question below matters.
- Q: what counts as a real gain? Your answer: the paired standard error is smaller, because both arms are scored on the same sessions and their hits are correlated (most sessions hit or miss in both). Correct.
  - How (`eval/compare_arms.py`): per-session difference d_i = hits_B - hits_A; diff = sum d / sum denom; se = sqrt(n var(d)) / sum denom. Rule: real if |diff| > 2 se_paired (z > 2).
- Q (found while reading the code): semantic ids were built from weeks 1-3 co-visitation and popularity, but training samples are cut in week 3 with their answers in week 3. Week-3 "A then B" is then baked into the codes of A and B.
  - Your choice: (a) rebuild the training side from weeks 1-2: semantic ids (`covis_top20_w12`, popularity before week 3), training rows, model.
  - Your answer to "with (b), would week-4 results be biased high or low": high. Correction: low. Week 4 has no leak either way (week-1-3 codes contain nothing from week 4), so the week-4 number is honest; what goes wrong is the ranker: it learns on training samples where gen_rank looks too good, over-trusts it, and on week 4 (where it is weaker) ranks worse. (b) would make B look worse than it really is.
  - Observed in the smoke test (3,000 training sessions, weeks 1-3 model on week-3 samples, i.e. option b): gen_rank took 0.53 of the click ranker's gain. Small sample, leaky on purpose; only a sign of how strongly the ranker grabs the feature.

Decisions taken while you were out (you said "make whatever decisions you need first"):
- Decode the clicks type only in the backfill (`names=("clicks",)` in `beam_decode_batch` / `generate`): the other two lists are not used, and decoding is most of the cost. Test: the clicks list is identical to the one decoded with all three types.
- No `src_gen` flag feature: arm A must have no generative signal at all; in B, gen_rank already says it.
- Same 500k training sessions and cuts as the baseline (same seed); only the candidates and the negatives sampled from them change. Sessions whose answer is not among the candidates are still dropped, so A/B may keep more sessions than the baseline.
- The baseline ranker is retrained (`--tag _base`) only to save per-session top-20 lists for the paired comparison.

Weeks 1-2 artefacts (measured 2026-12-07):
- `data/semantic_ids_w12`: 1,753,571 items, 11,769 without neighbours, 95 s. Week-4 targets without a code: clicks 2.48%, carts 3.03%, orders 1.99% (weeks 1-3 ids: 1.09 / 1.57 / 0.87%; not used on week 4).
- `data/gen_w12`: same 20% session sample, 21,720,580 events, 1,679,332 rows (weeks 1-3: 2,348,828), one epoch = 26,239 steps.
- Smoke test, eval backfill with the generative channel, first 2,000 sessions: click answer among the 200 candidates 0.496; 52% of candidates have a gen_rank; 13.5 ms/session generation while training shared the GPU.

Run: `tools/e2e_gen.sh` (waits for training, then backfills, three rankers, paired comparisons -> `eval/results/e2e_gen.json`, log `data/e2e_gen.log`).

Results (`tools/e2e_gen.sh`, 2026-12-07 ~20:00-20:35 Beijing time; `eval/results/e2e_gen.json`, `ranker_{base,genA,genB}.json`):

Weeks 1-2 model: 26,239 steps, 0.91 h, loss 6.79 -> 1.88 (weeks 1-3 model: 1.82). Sanity on 5,000 week-4 sessions (not used on week 4): gen alone @20 clicks 0.287 (weeks 1-3 final model on the same 5,000: 0.316; this one is two weeks further from week 4 and saw less data).
Backfill: train 500,000 sessions -> 223,924 kept (baseline 208,601; the generative candidates bring answers into more sessions), 4,745,943 rows, generation 2.74 ms/session (23 min); eval 100,000 sessions, 19,998,514 rows, generation 2.80 ms/session (4.7 min).

Recall@20 on the week-4 evaluation set after ranking (all 100k sessions; clicks 98,044, carts 17,197, orders 7,747 sessions):

| | candidates @200 (clicks / carts / orders) | ranked @20 clicks | carts | orders |
|---|---|---|---|---|
| merge order, no ranker | 0.4668 / 0.3877 / 0.5873 | 0.3777 | 0.2962 | 0.5185 |
| baseline ranker | same | 0.3857 | 0.3033 | 0.5300 |
| A: + generative candidates (q = 100) | 0.5068 / 0.4150 / 0.6171 | 0.3878 | 0.3060 | 0.5462 |
| B: A + gen_rank feature | same as A | **0.3956** | **0.3133** | **0.5513** |

Paired differences (diff, se_paired, z; sessions whose result changed):

| | clicks | carts | orders |
|---|---|---|---|
| A vs baseline (candidates) | +0.0021, 0.0003, z 6.8 (905) | +0.0027, 0.0006, z 4.2 (469) | +0.0162, 0.0016, z 10.3 (335) |
| B vs A (ranker uses the signal) | +0.0078, 0.0005, z 14.7 (2,722) | +0.0074, 0.0008, z 9.4 (757) | +0.0052, 0.0010, z 5.4 (233) |
| B vs baseline | **+0.0099**, 0.0005, z 18.1 (2,889) | **+0.0100**, 0.0009, z 11.3 (948) | **+0.0214**, 0.0017, z 12.3 (458) |

What it says:
- All three differences are real by the agreed rule (z > 2 everywhere).
- Candidates alone (A) raise the @200 ceiling by 4.0 / 2.7 / 3.0 points but recall@20 only by 0.2 / 0.3 / 1.6: without a signal saying which new candidates are good, the ranker puts few of them in the top 20 (clicks ability falls 0.826 -> 0.765 because the ceiling grew more than the hits).
- gen_rank is what turns the ceiling into hits: in B it is the click ranker's top feature (0.53 of gain), 0.07 for carts, 0.04 for orders. Clicks gain most from the feature, orders most from the candidates.
- Orders gain most overall (+2.1 points) even though the candidates come from the clicks list: the click list still finds the items people end up buying.
- The leakage worry did not show here (training side weeks 1-2 only); the 0.53 gain share is the same as in the leaky smoke test, so that number alone could not have told the two apart. Not tested: how much worse option (b) would have been.
- Before this, the ranker added +0.8 points over the merge order on clicks (Q14); the generative channel adds +1.0 on top of the ranker. Total over the merge order: +1.8 / +1.7 / +3.3 points.
- Not measured: q other than 100, the carts / orders own lists, serving cost of running generation per request in the gateway (offline 2.8 ms/session in batches of 16; online p99 ~24 ms per request at beam 128, Q18).

## Q21. Serving the generative channel online within the gateway budget (status: measured 2026-12-07 Beijing time; stale-list rule and beam open)

Constraint: the gateway has 10 ms per request; generation at beam 128 is ~24 ms p99 per request (Q18, decode-bound).

- Q: synchronous call per request, or asynchronous precompute? Who triggers it?
  - Your answer: asynchronous, in a separate Kafka consumer. Each event updates the session's list; the gateway reads `gen:{session_id}` from Redis like a feature (~1 ms).
  - Why a separate consumer and not inside Spark: PyTorch inside Spark micro-batches would compete with feature computation for CPU/GPU and couple their latencies; a separate process restarts and scales on its own, and a crash there does not stop features.
  - Bonus: Kafka is keyed by session_id, so one consumer sees all of a session's events in order and `SessionCache` (incremental prefill, Q18) works inside it unchanged.
- Q: after a restart or partition rebalance the in-memory KV caches are gone. Where does the full history come from?
  - Your answer: the event log.
  - Correction: the Parquet event log is written every 5 s (Q19: items/log trigger), partitioned by day: rebuilding one session means scanning a day partition, and the newest events are not there yet. What the model needs is small: block-jump truncation keeps at most 63 events (`kept_events`), which depends only on the event count. Decision: the consumer keeps its own `genhist:{session_id}` in Redis (event count + the last 63 events, with seq as version) and rebuilds from it; the KV cache is only an optimisation.
- Q: the list in Redis may be from one event earlier (generation not done yet when the request comes). Acceptable?
  - Your answer: use the one-step-old list.
  - To measure (worst case): evaluate arm B with the generative list computed from history k-1 (every request one step stale), ranker unchanged.
- Q: no list at all (generation down, new session)?
  - Agreed: fall back to the baseline: all 200 merge slots to co-visitation and the baseline ranker without gen_rank (it is in the model registry), so the ranker never sees an all-null gen_rank it was not trained on.
- Q: one Mac does ~206 requests/s at batch 16 (Q18); peak is 900 events/s. What gives?
  - Your answer: skip events at peak. Refinement: skip by coalescing per session: of a backlog, only each session's newest event is generated; older ones would be overwritten anyway, so nothing is lost beyond "one step old".
  - If coalescing is not enough, your answer: shrink the beam first (before adding machines).
  - Correction: the beam bounds the quota: q = 100 needs beam >= 100, and gen_rank is a rank inside the beam. A smaller beam means a smaller q and a different gen_rank range, so the ranker has to be retrained at that beam. Decide by measurement: throughput and arm-B recall at beam 32 / 64 / 128; pick the largest beam whose throughput covers the coalesced peak with headroom.

### Q21 results (measured 2026-12-07, this Mac, MPS; scripts `tools/q21_offline.sh`, `tools/q21_online.sh`)

Ranked recall@20 on the week-4 eval set, each arm vs arm B (beam 128, q = 100, fresh list); paired z (Q20 method):

| arm | clicks | carts | orders | vs B (z) |
|---|---|---|---|---|
| baseline (no gen) | 0.3857 | 0.3033 | 0.5300 | |
| B: beam 128, q = 100, fresh | 0.3956 | 0.3133 | 0.5513 | |
| B, list one step stale (ranker unchanged) | 0.3833 | 0.3059 | 0.5471 | -0.0123 (-26.5) / -0.0074 (-11.1) / -0.0042 (-4.1) |
| beam 64, q = 64 (ranker retrained) | 0.3950 | 0.3128 | 0.5479 | -0.0006 (-2.1) / -0.0005 (-1.0) / -0.0034 (-4.1) |
| beam 32, q = 32 (ranker retrained) | 0.3943 | 0.3115 | 0.5415 | -0.0013 (-3.8) / -0.0018 (-2.8) / -0.0099 (-8.3) |

- The stale list is worse than no list for clicks: 0.3833 vs baseline 0.3857. The ranker was trained with fresh lists, where gen_rank 1 is very often the next click; a list that misses the last event points at the wrong items and the ranker still trusts it. "Use the one-step-old list" (your answer above) does not hold as-is: open question below.
- Beam 32 still beats the baseline: +0.0086 (z 15.7) / +0.0082 (9.5) / +0.0115 (8.3).

Throughput, offline bench (dynamic batcher, all requests at once, 3,000 replayed requests, req/s):

| beam | batch 1 | batch 4 | batch 16 | batch 32 |
|---|---|---|---|---|
| 128 | 68.4 | 153.1 | 207.3 | 211.6 |
| 64 | 71.6 | 199.8 | 308.3 | 330.6 |
| 32 | 71.8 | 217.8 | 396.7 | 449.8 |

Online: consumer (batch 16) + `tools/freshness.py --key-prefix gen:`, own topic per run, Redis db 6. Freshness = event sent until `gen:{session}` has its seq.

| beam | 90/s: p50 / p90 / p99 / max (ms), lost | 900/s target: what happened |
|---|---|---|
| 128 | 160 / 213 / 254 / 323, 0 lost | consumer ~418 events/s, lag grows (~95-110 s by the end); 89 of 108 probes not visible within 60 s |
| 64 | 166 / 226 / 259 / 265, 0 lost | ~490 events/s, lag grows (~81-92 s); 70 of 108 not visible within 60 s |
| 32 | 167 / 203 / 220 / 223, 0 lost | ~485 events/s, lag grows (~78-90 s); 69 of 108 not visible within 60 s |

- At 900/s the sender itself only reached 646 events/s (it shares the Mac with the consumer); no beam kept up even with that.
- Coalescing removed only 17-18% of the work at peak (one poll = 2,000 events covers ~3-4 s; few sessions have 2 events in it). At 90/s it removes ~1%.
- Online, beam 64 and 32 run at the same rate (~490 vs ~485 events/s) though offline beam 32 is 1.3x faster: at those beams the bottleneck is no longer decoding. Likely candidates (not measured separately): cache misses (~30% of generations are full prefills, the 200k-session KV cache is cold in a 5-minute test), per-session Python work, Redis round trips.
- "Lost" in the 900/s runs means "not visible within the 60 s probe timeout", not dropped: the consumer commits after writing, so nothing is skipped; it is just behind.

Restart drill (beam 128, 90/s, `kill -9` at ~60 s, restarted 5 s later): 0 lost; freshness p50 214 ms, p90 37.5 s, p99 50.5 s, max 51.7 s.
- The new process loaded its model at once but got no partitions for ~35 s (7 stats intervals at 0 events/s): Kafka waits for the killed member's session timeout (default 45 s) before reassigning. Then it caught up at ~530 events/s, coalescing 26-31%, and was back to p50 ~170 ms within ~15 s.
- History came back from Redis: 1,762 sessions loaded from `genhist:*` by the end, 0 cache jumps; the KV cache restarts cold (misses), which is expected.

Open (to discuss):
1. Stale list: fall back to the baseline when the list is behind the session (the gateway needs the session's newest seq to tell), or train the ranker on stale lists so it learns how far to trust them, or both?
2. Beam: by the rule above ("largest beam whose throughput covers the peak with headroom") none covers 900/s on one Mac. Proposed: beam 64 (online as fast as 32, costs -0.0006 / -0.0005 / -0.0034 vs 128) and handle the peak by more consumers (8 partitions allow 8). Not decided.
3. Restart gap: static group membership (`group.instance.id`) lets a restarted consumer take its partitions back at once; or a shorter session timeout. Not measured.


## Q22. Co-visitation in the gateway (status: built and measured 2026-12-08 Beijing time)

The table the evaluation uses (`covis_top20.parquet`, by = n): 1,820,491 items with neighbours, at most 20 each, 35,292,587 rows. Raw payload at 4 + 4 bytes per neighbour is ~282 MB (arithmetic from the row count, not a measured memory size). Per request: the session's recent aids (unique, most recent first, at most 20), each one's neighbour scores divided by its best neighbour's score, times a recency weight (1.0 for the newest, falling linearly to 0.1 for the 20th), summed; sorted by score, ties by smaller aid (Q10).

- Q: where does the table live: Redis (one key per item, MGET up to 20 per request), in the gateway's memory, or a separate service?
  - Your answer: Redis, one key per item.
  - Why (added): the gateway stays stateless and every replica shares one copy (in memory, every replica would load ~282 MB and start slowly, which hurts rolling updates); one MGET is one Redis round trip. Cost: co-visitation fails together with Redis, but the breaker already degrades the request to trending then.
  - Still open: value format (comma text, hash, packed binary): measure memory and parse time.
- Q: the table is recomputed offline daily. How to switch to the new one so no request mixes old and new neighbours, and how to roll back?
  - Your answer: not sure.
  - Explained: write the new table under versioned keys (`covis:{version}:{aid}`) while the old one keeps serving; after it is all written and checked, flip one pointer key (`covis:current`), which is atomic. The gateway reads the pointer (cached a few seconds) and uses one version for all keys of a request. Rollback = point back to the previous version; keep it ~2 days, then delete.
  - Follow-up: during the switch Redis holds both versions (memory x2). Your answer: not acceptable. Options: overwrite in place key by key (no extra memory; a request may mix versions while the import runs, recommendations barely change but the consistency check would not match in that window), or write only keys whose neighbours changed (same mixing). Agreed: measure the table's real Redis memory first; if two copies fit, keep versioned keys + pointer (clean, can roll back); if not, overwrite in place.
  - Follow-up: with the pointer cached a few seconds, replicas may serve different versions for a few seconds. Your answer: a problem; replicas need a timestamp to tell them apart. Correction: not a correctness problem (each request uses one version and is self-consistent, like old and new code side by side during a rolling deploy), but it must be visible: every response / log line records the table version used, so A/B analysis and the consistency check know which table a request saw.
- Q: Go and Python both add floats. Can the consistency check require the same list in the same order?
  - Your answer: yes, exactly the same order.
  - Agreed, with conditions: float addition is deterministic, so the same float64 operations in the same order give identical bits. Go must add in recent order (newest first), compute `rw * sc / top` in that order, use float64 throughout, and break ties by smaller aid. Then any mismatch is a bug, not rounding.

### Q22 results (measured 2026-12-08)

Value format, 100,000 keys written to a scratch db (`tools/load_covis.py measure`; the sample is the 100,000 smallest aids, 1,936,514 neighbours):

| format | bytes per key in Redis | client fetch, us per key (Python) |
|---|---|---|
| packed binary (int32 aid, uint32 count) | 260.4 | 1.65 (MGET) |
| comma text "aid:count" | 266.1 | 1.55 (MGET) |
| hash (aid -> count) | 229.7 | 27.19 (pipelined HGETALL) |

- Chosen: packed binary. Same memory as text within 2%; fixed 8 bytes per neighbour, so Go parses it without string handling and the count comes back exactly. The hash is 12% smaller but needs one HGETALL per key instead of one MGET for all.
- Full table, db 0: 1,820,491 keys, 35,292,587 neighbours, Redis grew 454,842,024 bytes (249.8 per key), 2,000 sampled keys equal to the Parquet table, then the pointer flipped. Write 24 s.
- Two versions during a switch: ~0.91 GB. Redis was at 4.92 GB in a container limited to 7.65 GiB, so both fit: by the rule agreed above, keep versioned keys + pointer.

Consistency check (`tools/consistency_check.py --skip-stream`, 2,000,000 events, 2,000 sessions, gateway on db 3 with the same table version):
- 1,999 sessions compared for co-visitation: same version, the same candidates in the same order, and `covis_score` / `covis_hits` equal bit for bit to `eval/recall.py covis_scores`. 0 mismatches in any field (session features, context, trending, co-visitation); 0 Redis failures.
- Found on the way: the first run reported 1,998 mismatches. An orphan gateway from the 12/5 run was still listening on :50052, because terminating `go run` kills only the go tool, not the binary it started; the check had queried 3-day-old code. The check now builds the binary, runs it directly and refuses to start if the port is taken.
- Found by a unit test: Go folds constant expressions exactly, so the Go constant `1.0-0.9` is 0.1, while Python's float64 `1.0 - 0.9` is 0.09999999999999998. The gateway's runtime arithmetic matches Python; only a test that wrote the expected value as a Go constant was wrong. Also guarded: Go may fuse `a*b + c` into one FMA instruction on arm64 (one rounding instead of two); explicit `float64(...)` conversions in the scoring loop prevent it.

Not done yet: gateway latency with the extra MGET (load test, later today); rollback drill (`tools/load_covis.py rollback`) not exercised.

### Q21 in the gateway (built 2026-12-08)

- The gateway reads `sess:{sid}` and `gen:{sid}` in one pipelined round trip. Status per request (`gen_status` in the response, metric `gateway_gen_requests_total`): used / missing / stale / no_session / error.
- Stale rule (decided by me while you were busy; please confirm or change): the list is used only if `gen.version >= sess.version`. Otherwise the request falls back to the baseline, the same as when the list is missing: co-visitation gets all 200 slots, and (step 3) the baseline ranker is used. Why: measured above, a one-step-stale list ranks worse than no list (clicks 0.3833 vs 0.3857). Limit: the session version comes from Spark (~1.3 s behind the event) and the list from the consumer (~0.16 s), so this catches lists that missed an event Spark already has, but not an event neither has written yet. Exact staleness would need the request to carry the client's newest seq; not done. The other option (retrain the ranker on stale lists) is not measured.
- Merge: recent + co-visitation[:200 - 100] + gen[:100] + trending, first k (Q20). `gen_rank` = rank in the whole beam (0 = best) for every candidate in it, whichever channel brought it; absent otherwise (null for LightGBM). `covis_score` / `covis_hits` likewise for every candidate (as `offline/backfill.py`).
- Consistency check: gen:{sid} written by the check for 2,000 sessions, a third each used / stale (version one event behind) / missing. Result: gen_status right for all 2,000 (652 / 666 / 682); the whole candidate list equal to the offline merge (`merge_channels`) in content and order wherever trending was available; gen_rank and covis scores equal on every candidate; 0 mismatches. Negative control: with the Python side set to quota 50, the check reports 584 candidate-list mismatches, so it does catch a wrong merge.
- Not covered: real lists from the consumer in this check (the consumer is tested on its own, Q21); ranker parity (step 3). Found for step 3: the ranker's `views` and `session_len` use the full session history offline, but the gateway only has the last 20 aids and 30-minute counts: a feature gap to resolve before ranking in the gateway.


## Q23. Ranking in the gateway: the history-feature gap (status: measuring 2026-12-08 Beijing time)

The rankers use 27 features (baseline 26, without gen_rank). Checked against what the gateway has:
- Available and partly checked equal (Q22, Q21 in the gateway): hour, weekday, the five 30-minute session counts, in_recent, recent_rank, covis_score / covis_hits, src_*, trend_rank, gen_rank.
- session_len: no gap after all. seq is the 0-based position in the session (checked on all sessions: min seq = 0, max seq = n - 1), so online it is `sess.version + 1`.
- Gap: views, secs_since_view, n_clicked / n_carted / n_ordered, secs_since_buy are computed offline from the whole session history; the gateway has only the last 20 aids, without types or times.
- Gap (later): clicks_1h / carts_1h / orders_1h / trend_score of the last closed hour; `item:{aid}` keeps only the newest window, which during an hour is the open one.

How we discussed it (a method for any design question): goal and constraints -> options -> what each option makes worse -> can a cheap measurement decide?
- Q: offline uses the whole history, online only the last 20 events. What happens?
  - Your answer: the same feature is computed differently in training and serving, so the model sees inputs unlike its training data and gets worse (training-serving skew). Correct.
- Options: (1) bring serving up to training: Spark keeps more per session (per-aid counts, times, types); (2) bring training down to serving: compute these features from the last 20 events offline too, retrain.
- Q: main cost of each? Your answers: (1) more Spark state and Redis memory (long sessions have hundreds of events) and Spark code changes; (2) the model loses older history, recall may drop by an unknown amount. Correct.
- Q: decide how? Your answer: look at the result. Option (2)'s cost is cheap to measure (recompute the six features on the existing backfill files, retrain, paired comparison); option (1)'s only after building it. Rule: if the drop is not significant (paired z < 2), take (2); if it is clear, build (1).
  - Even with (2), the gateway needs the type and time of the last 20 events, not only the aids: a fixed-size addition to `sess:{sid}`.

Measurement (`offline/window_features.py`, `tools/q23_window.sh`): rewrites the six features from the last 20 events before each request on `train` / `eval` / `train_gen` / `eval_gen`; candidates, labels and gen_rank unchanged. Self-check: with an unlimited window it reproduces the backfill exactly (0 rows differ). On the way: Polars' `x / 1000` differed from Python's by up to 2.3e-10 on 0.5% of rows (it likely multiplies by 0.001), so the division is done in numpy.

### Q23 results (measured 2026-12-08)

Paired comparison vs the rankers trained on whole-history features (diff in recall@20, z; |z| > 2 = real):

| history window | arm | clicks | carts | orders |
|---|---|---|---|---|
| 20 events | baseline | -0.0007 (z -2.4) | -0.0035 (-5.6) | -0.0097 (-8.3) |
| 20 events | B (gen) | -0.0021 (-7.7) | -0.0054 (-7.6) | -0.0217 (-12.2) |
| 50 events | B (gen) | -0.0001 (-0.3) | -0.0015 (-3.2) | -0.0033 (-4.5) |
| 100 events | B (gen) | -0.0002 (-1.2) | -0.0005 (-1.3) | -0.0001 (-0.2) |

- 20 events: a clear drop; for orders on arm B (-0.0217) it is as large as the whole generative gain (+0.0214, Q20). Only ~1% of candidate rows change, but they are the items the session saw long ago and came back to: exactly the signal for carts and orders.
- 100 events: no significant drop on any target. Share of sessions longer than 20 / 50 / 100 / 200 events: 19.2% / 7.4% / 2.8% / 0.7%.
- By the rule agreed above the 20-event version is out. The measurement opens a middle option: Spark keeps the last 100 events (aid, type, ts) per session, a fixed bound instead of unbounded per-aid statistics, and the features are computed from them on both sides. Not decided yet.

### Q23 decisions (2026-12-08)

- Q: how to store 100 events per session in `sess:{sid}`: three comma lists, one field per event, or one packed field?
  - Your answer: packed (C), because reading 100 is a lot. Correction: all three read all 100 events (the features need all of them; ~1-2 KB, still one round trip); the format only changes the encoding. Packed is still the right call for memory: per event int32 aid + uint8 type + int64 ts = 13 bytes; `last_aids` is no longer written (the gateway takes the last 20 aids from `ev`).
- Q: the real problem is memory: 12,766,906 `sess:*` keys in db 0 and none expires. How to keep it bounded?
  - Your answer: TTL and LRU eviction together. Refinement: `allkeys-lru` could evict co-visitation / genhist keys and degrade silently; `volatile-lru` evicts only keys with a TTL, i.e. sessions. TTL does the daily cleanup, volatile-lru is the safety net.
- Q: how long a TTL? Your answer: measure first. Measured: events after a gap > 1 h / 24 h / 3 d / 7 d in the same session: 15.2% / 8.1% / 4.4% / 1.8%. Simulated peak of sessions alive (an event within the TTL), hourly over the 4 weeks: 24 h 1,648,568; 3 d 3,559,629; 7 d 5,977,400. Bytes per session, 20,000 real `sess:*` hashes rewritten in a scratch db: 329.5 now, 640.8 with the 100 packed events and no `last_aids`. Product (estimate): 1.06 / 2.28 / 3.83 GB; today, without TTL, ~4.2 GB and growing.
  - Your answer: 7 days. Fits (container limit 7.65 GiB), and only 1.8% of requests lose history.
- Found while building it: Spark already dropped session state after 24 h of event-time inactivity (`SESSION_IDLE_MS`), so a session resumed after a day started from empty history in Redis, while the backfill used the whole history: a training-serving skew the consistency check could not see (its 2M-event replay covers a few hours). Now one rule in the shared pure function (`session_features.update`): an event more than 7 days after the previous one starts from an empty state (seq keeps counting, so session_len is still version + 1); Spark's state timeout uses the same constant. Boundary cases can still differ by the watermark delay (10 min) around exactly 7 days.
- TTL is wall clock (`PEXPIRE`, 7 d, on every accepted write); Spark's timeout is event time. In production they agree; in a replay (2022 events in hours) Redis keys don't expire, so a full 4-week replay with the new format would need ~8.2 GB (12.77M x 640.8, estimate) and must not be run into db 0 as is.

## Q24. The last closed hour's item counts in the gateway (status: decided and built 2026-12-08 Beijing time)

The rankers use clicks_1h / carts_1h / orders_1h / trend_score of each candidate in the last closed hour (offline: `item_hourly` at win_end = request hour). Online `item:{aid}` held only the newest window: at 10:20 Spark is already counting 10:00-11:00 and has overwritten 9:00-10:00.
- Q: options: (A) one key per window `item:{aid}:{win_end}` with a 2-hour TTL; (B) `item:{aid}` keeps the newest window and the one before; (C) read `trending:{win_end}` (only the top 1,000 per hour, and only the weighted score).
  - Your answer: B.
  - Condition (added): the gateway chooses by win_end, never by position. An item with no events since 9:00 still has 9:00-10:00 as its newest window at 10:20: that is the right one, in the "newest" fields. An item quiet since 8:00 has neither window = 10:00 and reads as 0 (as offline: no row for that hour).
- Built: `ITEM_CAS` keeps (win_end, n, counts) and (p_win_end, p_n, p_counts). A newer window moves the newest into p_*; a late update of the older window updates p_* if its n is not smaller; anything older than both is rejected (tests in `tests/test_redis_sink.py`).
- Known small skew: offline uses the hour's final counts; online, events up to the 10-minute watermark can still add to the closed hour shortly after it ends.
- Gateway read: to do with the ranker (step C): one pipelined HMGET per candidate.

## Q25. Running the ranker in the gateway (status: evaluator built and checked 2026-12-08 Beijing time)

Per request: 200 candidates x 27 features; models of 204 (clicks) / 124 (carts) / 134 (orders) trees for arm B; budget 10 ms for the whole request.
- Q: where does the model run: (A) a pure-Go library (leaves) reading LightGBM's text model, (B) LightGBM's C library through cgo, (C) a separate Python scoring service over gRPC?
  - Your answer: asked for my recommendation; agreed: A, decided by a parity test. Why: no network hop and no serialisation of 200 x 27 values (C); the gateway stays one pure-Go binary, which keeps tomorrow's Docker / CI / Kubernetes simple (B needs the C library in the build and the image). A's only risk, a re-implementation that differs from LightGBM (missing values), is measurable. Rule: if leaves matches Python, use it; if not, or if it cannot read our format, write our own evaluator.
- Result: leaves refuses our models ("only version=v3 is supported"; LightGBM 4.7 writes v4). So: own evaluator, `serving/gateway/lgbm` (~200 lines), with LightGBM's split rule copied from `Tree::NumericalDecision`: missing type from decision_type bits 2-3 (none / zero / NaN), NaN read as 0 unless the split handles NaN, the default direction from bit 1, else `x <= threshold`. Our models use decision types 2 (no missing), 8 (NaN, default right) and 10 (NaN, default left); no categorical or linear trees (the loader rejects them).
- Parity (`tools/ranker_parity.py`, `cmd/rankparity`):
  - A hand-written 3-tree model that takes every missing-value path: real LightGBM returns exactly the values the Go unit test expects (17.25, 17.25, 12.25, 10.25, 12.25, 20.25), so the test's expectations are LightGBM's, not just my reading of it.
  - All six rankers (base and B x clicks / carts / orders): 100,000 rows from their evaluation backfill (null gen_rank -> NaN) + 5,000 stress rows with 15% of values set to NaN / 0 / -1: 105,000 of 105,000 scores bit-identical to `Booster.predict(raw_score=True)`, max difference 0, each model.
  - Go scoring time in that loop, one core: 0.3-4.9 us per row per model (first model includes warm-up). For 200 candidates x 3 models that is on the order of 2 ms per request: fits, but it is the largest part of the budget; to measure in the load test.

### Q25 in the gateway (built 2026-12-08)

- Per request: three models (your call: all three, one ranked list per target), arm B's when gen_status is "used", else the baseline's. The 27 features follow `offline/backfill.py`: history features from the 100 events in `ev`, session_len = version + 1, the last closed hour's item counts from `item:{aid}` chosen by win_end, trend_score with explicit roundings (no fused multiply-add).
- Q: the item-count read fails. Fill zeros, return merge order, or fail the request? Your answer: merge order, marked degraded. Agreed: zeros would read as "nobody clicked it last hour", a new skew.
- Q: how to prove 27 features equal offline? Your answer: both: a debug switch for today's check, and feature logging (train on the features serving actually computed, which removes skew by construction) as the direction, not built: it needs logs from live traffic first.
- Consistency check (`tools/consistency_check.py`, 2M events re-streamed with the new Spark job, 2,498 sessions): candidate lists, all 27 features of every candidate (offline side = `session_rows`, the backfill's own function), the three raw scores (Python LightGBM on the same rows) and the three ranked lists: 2,314 ranked sessions (1,562 baseline, 752 arm B), 0 mismatches.
  - Item counts are compared on 882 sessions only: after a replay, `item:{aid}` holds the two newest windows, so it can answer "last closed hour" only for requests in the replay's final hour, which is all live traffic asks. The first run compared every session and reported 1,425 false mismatches (session 46 asked for 00:00; the item held 09:00 and 10:00). The check now adds 500 sessions from the final hour and compares item counts only there.
  - Bugs the check found on the way: the gateway did not fill `feature_names`, so the first comparison checked nothing and passed silently; the check now fails if the names are missing. Negative control: cart weight 11.0 instead of 11.5 in Go gives 882 trend_score mismatches (every comparable session).
- Feature logging and per-request ranking latency: in the load test.

### Q23 results with the servable rules (measured 2026-12-08)

Re-backfill with the 100-event history and the 7-day reset (`tools/q23_hist100.sh`), rankers retrained (`data/models/baseh100`, `genBh100`), paired vs the earlier whole-history models:

| | clicks | carts | orders |
|---|---|---|---|
| baseline: new vs old | 0.3895 vs 0.3857, +0.0039 (z 8.7) | 0.3047 vs 0.3033, +0.0015 (2.1) | 0.5289 vs 0.5300, -0.0010 (-0.9) |
| arm B: new vs old | 0.3964 vs 0.3956, +0.0008 (2.2) | 0.3139 vs 0.3133, +0.0005 (0.9) | 0.5481 vs 0.5513, -0.0032 (-3.2) |
| new: B vs baseline | +0.0068 (13.0) | +0.0091 (10.6) | +0.0192 (11.5) |

- These are the numbers the gateway can actually serve: the old models used whole-history features, which serving cannot compute (an exact skew for ~1% of candidates, the ones that matter for carts and orders).
- The generative gain under servable rules: +0.7 / +0.9 / +1.9 points (was +1.0 / +1.0 / +2.1 with whole-history features).
- Arm B loses 0.0032 on orders; the 100-event window alone cost 0.0001 (not significant), so most of it is likely the 7-day reset or retraining variance; not separated.
- The baseline gains on clicks (+0.0039): not explained yet (the reset changes recent / co-visitation for resumed sessions; retraining also differs).
- The gateway now loads `baseh100` / `genBh100` by default; consistency check rerun with them: 2,312 ranked sessions, 0 mismatches (2 requests hit a Redis timeout: availability, not consistency).

## Q26. Gateway load test with co-visitation, generative list and ranking (status: measured 2026-12-08 Beijing time)

Setup (`tools/gateway_load.py`, results `eval/results/gateway_load.json`): db3 (2M events streamed with the new Spark job, covis table loaded), 20,000 sessions sampled from them, half given a fresh generative list (128 aids, version = last seq), request time just after the last event, k = 200, client and gateway on the same 14-core Mac, Redis in Docker. Each gateway start is followed by a 3,000-request warm-up that is not measured. Stage times come from the new `gateway_stage_seconds{stage}` histogram; its buckets double (0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 12.8 ms), so server-side numbers below are bucket upper bounds, not exact quantiles. Client numbers are exact.

| ranking | c | req/s | client p50 / p99 | degraded | server p50 / p99 (<=) | items p50 / p99 (<=) | rank p50 / p99 (<=) |
|---|---|---|---|---|---|---|---|
| on | 1 | 278 | 3.2 / 4.7 ms | 0 | 3.2 / 6.4 ms | 1.6 / 3.2 ms | 1.6 / 3.2 ms |
| on | 4 | 1,038 | 3.3 / 5.8 ms | 0 | 3.2 / 6.4 ms | 0.8 / 3.2 ms | 3.2 / 3.2 ms |
| on | 16 | 2,197 | 7.0 / 11.5 ms | 642 (3.2%, all `rank_items_timeout`) | 12.8 / 12.8 ms | 3.2 / 6.4 ms | 3.2 / 6.4 ms |
| on | 64 | (31,768) | 1.3 / 11.3 ms | 19,993 (~100%) | | | |
| off | 16 | 5,329 | 1.3 / 2.3 ms | 0 | 1.6 / 3.2 ms | - | - |
| off | 64 | (7,824) | 1.4 / 3.7 ms | 20,000 (100%) | | | |

- The ranker arm follows the generative status as designed: e.g. c=4: 10,110 `gen` (status used) and 9,890 `base` (status missing), no stale or error.
- Ranking costs about 3 ms per request at low load: two new stages of roughly equal size, reading 200 item hashes (one pipelined round trip, 8 fields each) and scoring 200 candidates x 3 models in Go. The Q25 estimate (~2 ms for scoring) was the right order.
- The limit is the 10 ms Redis budget, not CPU: at c=16 the item read is the stage that times out (642 requests fall back to merge order, marked degraded, as designed in Q25). At c=64, with or without ranking, enough calls pass 10 ms that the breaker opens and almost every request is served from the fallback; those req/s are fast failures, not capacity, so they are in brackets.
- Compared with Q11 (recent + trending only, c=64: 41,312 req/s, p99 3.0 ms, 0 degraded): the chain is now session + generative list (one pipeline), a covis MGET of up to 20 keys (~260 bytes each), and with ranking 200 item hashes. Without ranking the healthy point dropped to c=16 / 5,329 req/s; with ranking to c=4-16 / 1,000-2,200 req/s on this laptop. What fails first is the Redis budget (timeouts), so Redis round trips look like the bound; gateway CPU was not measured in this run.
- Four of the six runs had one request of ~2.06 s (client max at c=1 and c=4 with ranking, c=16 and c=64 without); cause not investigated; it does not show in p99.
  - Cause found on 2026-12-09 (Q28): the client connected to `localhost`, which gRPC tried as `::1` first; ~2 s later it fell back to 127.0.0.1. Client-side only; the clients now default to 127.0.0.1.

Open, not built:
- Cheaper item reads: 200 HMGETs of 8 fields per request is the largest Redis cost. Options: keep last hour's counts for candidates in a gateway-side cache refreshed per hour (they only change once an hour, Q24), or only the fields of the window in use. The in-process cache would remove the stage entirely; it needs memory for all items with counts in the last hour.
- A larger Redis budget for the ranking path (e.g. 20 ms) would trade latency for fewer degraded responses; not measured.
- Measuring beyond c=16 needs the client on another machine (as in Q11).

## Q27. CI (status: decided 2026-12-08 Beijing time, moved up from 12/9)

- Q: what runs when? Q: models in the image or mounted? Q: what does Trivy block? Your answer to all three: "as a normal open-source project". What that means here, and why: decisions.md (2026-12-08, CI).
- Note on the second question: tomorrow's rollout switches *versions*; with models mounted, a version is (image tag, model dir), so a bad model can roll back without rebuilding, and a bad image without retraining.
- Local timing before writing CI: Python tests 38 passed in 3.5 s, Go tests 1.6 s; the time in CI is dependency installation (torch, pyspark), so pip is cached.
- Results (2026-12-08):
  - First run: tests passed (Python 1m35s, Go 1m26s, mostly install); the image job failed on an action tag that does not exist (`trivy-action@0.33.1`). Fixed, and actions moved to their current majors (the old ones ran on deprecated Node 20).
  - Second run: **the Trivy gate failed the build on 13 real findings in the gateway binary, all with fixes**: grpc v1.72.0 (1 CRITICAL, 2 HIGH), x/net v0.35.0 (7 HIGH), x/text v0.22.0 (2 HIGH). Upgraded to grpc v1.85.0, x/net v0.63.0, x/text v0.44.0; go vet, race tests and a smoke run against db3 (2,000 requests, c=4, ranking on: 1,190 req/s, p99 6.6 ms; 8 degraded right after a cold start without warm-up) passed.
  - Third run: green (python 1m25s, go 1m5s, image 1m29s); the image was pushed to GHCR as `rri-gateway:{sha}` and `:main`. Image size 28.6 MB (distroless static, local build).

## Q28. Deploying gateway + Redis on a local Kubernetes cluster (kind) (status: decided 2026-12-09 Beijing time)

Facts before deciding: the Docker VM had 7.65 GiB; rri-redis used 4.6 GiB (db0: 16.4M old-format sessions from the 4-week replay, unused by the gateway since Q23; db3: 2.6M keys, the new-format test data), Kafka 0.8 GiB. rri-redis runs without persistence. Also found: the running Redis is still `noeviction` with no maxmemory, not the `volatile-lru` decided on 12/8; the cluster's Redis gets the decided policy.

- Q1: which Redis does the gateway in the cluster read: (A) a Redis inside the cluster with a small dataset, or (B) the host's rri-redis via host.docker.internal? Your answer: A, with more memory for Docker from the Mac (24 GiB). Done safely: `SAVE` (foreground, no fork: the 12/5 OOM came from a forked snapshot's copy-on-write), 53 s, 3.0 GB dump.rdb, plus a copy on the Mac (data/redis_backup/); Docker raised to 15.6 GiB; after the restart Redis loaded the dump: db0 16,443,673 and db3 2,630,455 keys, the same as before.
- Q2: should the readiness probe check Redis? Your answer: yes, "a gateway without Redis is useless". Correction: it is not useless, it serves degraded (breaker + in-memory trending, Q11). And every gateway pod shares the one Redis, so a Redis outage would make all of them unready at once: the Service has no endpoints and clients get connection errors, turning a degraded service into a full outage. Rule: no shared dependency in a probe. Readiness = this pod can serve (models loaded, gRPC listening; NOT_SERVING once it starts shutting down). Liveness = the process responds (restarting does not fix Redis, it only adds restarts). Redis health is watched by the breaker metrics and the rollback rule instead.
- Q3: how do the models get into the pod? You had no picture of it, and asked what difference it makes for rollback. Explained: a version is (gateway image, model files) and a rollback must move both. hostPath: files on the node, changed underneath running pods without any rollout, and `kubectl rollout undo` does not restore them. Model image + initContainer copying into a shared volume: both versions are pinned in the pod spec, so `rollout undo` restores both together. Decision (my recommendation, your OK): model image + initContainer.

### Q28 results (measured 2026-12-09)

Setup: `tools/k8s_up.sh` (kind v0.33.0, one node): Redis StatefulSet (maxmemory 2gb, volatile-lru, 3Gi limit), seeded from the host's db3 by DUMP/RESTORE (`tools/k8s_seed_redis.py`: 2,630,455 of 2,630,455 keys, 30 s, 689 MB in the cluster's Redis); gateway Deployment, 2 replicas, model image `rri-models:baseh100-genBh100` copied in by an initContainer; readiness = gRPC health (SERVING once listening, NOT_SERVING on SIGTERM), liveness = HTTP /healthz; preStop sleep 5 s; maxSurge 1 / maxUnavailable 0. Load from the Mac through the NodePort (`cmd/soak`: fixed rate, keeps counting through errors, 4 connections). No generative lists in this dataset (they were removed after Q26), so every ranked request used the baseline ranker.

- Steady state, 200 req/s for 30 s: 6,000 requests, 12 degraded (0.2%), 0 errors, p99 3.8 ms. Gateway resident memory ~40 MB per pod (limit 256 Mi).
- Rolling update (`rollout restart` at second 15, under 200 req/s for 60 s): the rollout took 13 s; **0 errors during it**; 7 degraded in the second it started.
- Redis frozen for 15 s (`CLIENT PAUSE 15000 ALL`; `DEBUG SLEEP` is disabled by default in Redis 7 and the first try silently did nothing): 3,169 of 3,169 requests in that window served degraded, **0 errors**, max latency 15.6 ms; both gateway pods stayed Ready with 0 restarts and the Service kept both endpoints; back to normal about 1 s after Redis returned (breaker cooldown). This is the Q2 answer measured: with Redis in the readiness probe the same 15 s would have removed every endpoint (not measured, by construction of the probe).
- Found on the way: the ~2.06 s first request seen in every Q26 run is the client resolving `localhost` to `::1` first: the first second of a cold run to `localhost` had 200 of 200 requests past the 1 s deadline, the same run to `127.0.0.1` 0 of 200. Client-side; Q26's p50 / p99 are unaffected, its `max` values are this. Load tools now use 127.0.0.1.
- Setup problems: the kind node inherits the host's proxy setting (127.0.0.1:7897), unreachable inside the node, so it cannot pull images; `kind load docker-image` fails on multi-arch images ("content digest not found"). Both solved by loading platform-specific archives (`docker save --platform linux/arm64` + `kind load image-archive`).

## Q29. Percentage rollout and automatic rollback (status: decided 2026-12-09 Beijing time)

What is rolled out: the generative channel (generative list + arm B ranker); today every request is served by the baseline.

- Q1: why split by a hash of the session id, not a random 10% of requests? Your answer: random per request cannot be traced afterwards. Agreed, plus: one user must not flip between arms request to request, and the session is both the analysis unit and the unit the generative list is stored by.
- Q2: split inside the gateway (a flag: `hash(session) % 100 < p` takes the new path) or at the infrastructure level (two Deployments, share by pod count)? Your answer: not B, it cannot split by session; A's weakness would be rollback. Correction: A rolls back fastest (set p = 0, no redeploy). A's real limit: the flag protects only the code behind it; the new binary is already on every pod, so a crash or a bug outside the flagged path reaches everyone. Practice uses both: flags for features, canary Deployments for new binaries / models. Decision: A today (we ship a feature); B noted as a limitation.
- Q3: how does automatic rollback decide "worse"? You had not met the idea; explained (ramp 1 -> 10 -> 50 -> 100%, a controller checks metrics every few seconds and sets p back to 0 by itself). Rules proposed by me, accepted by you:
  - Compare the treatment arm with the control arm over the same window, not with history: a slow Redis hurts both arms and is not the feature's fault.
  - Metrics: error rate, degraded rate, p99 latency, per arm (new `arm` label).
  - Worse = treatment error rate > control + 0.5 points, or degraded rate > control + 2 points, or p99 > 1.5 x control + 2 ms (absolute margins so small noise does not trigger).
  - Judge only with >= 200 treatment requests in the 30 s window (at 1% one slow request would double p99).
  - Stages 1 / 10 / 50 / 100%, 30 s each (compressed for the experiment; real ramps take hours to days).
  - Rollback = p := 0, with time and reason recorded.
  - p lives in Redis (`flag:gen_pct`), read by every pod each second like `covis:current`; a ConfigMap reaches pods only after up to about a minute.
- Experiment: a deliberately bad treatment path (20 ms extra per request), ramped from 1%; measure the time from the start of the ramp to the rollback and the share of requests that hit the bad path.
- Honest limit: the generative lists in the cluster are random (the real ones were deleted after Q26), so this validates the rollout machinery, not recommendation quality (Q21 / Q23 measured that offline).

### Q29 built (2026-12-09)

- Gateway (`rollout.go`): `-rollout-flag flag:gen_pct` turns the generative channel into a rollout; arm = fnv32a("gen_v1:" + session_id) % 100 < pct (unit tests: stable per session, a treatment session stays in treatment as pct grows, shares 1 / 10 / 50% within 10%). Without the flag option the channel is on for everyone (behaviour before Q29, the consistency check relies on it). Flag read once per second per pod; missing key = 0 (fail closed); Redis error = keep the last value. Control ignores the generative list (gen_status "control"). New per-arm metrics `gateway_arm_requests_total{arm,outcome}` and `gateway_arm_request_seconds{arm}` (finer buckets, 0.5 ms .. 1 s); response field `arm`; a panic is recovered and counted as that arm's error instead of killing the process. `-treatment-delay` exists only to build the bad version.
- Controller (`cmd/rollout`, a Kubernetes Job, `infra/k8s/rollout.yaml`): finds every ready pod through a headless Service, scrapes /metrics every 5 s, keeps per-pod deltas (a counter that goes down = pod restart), judges the stage's last 30 s with the rules above (p99 by linear interpolation inside the bucket, as Prometheus' histogram_quantile), stages 1 / 10 / 50; passing 50 switches to 100% (at 100% there is no control arm to compare with). Events to stdout and the Redis list `rollout:events`. backoffLimit 0: a failed controller must not restart a ramp by itself.
- Experiment driver: `tools/rollout_experiment.py` (seeds generative lists, restarts the gateway with the given delay, 800 req/s from the Mac, starts the Job 10 s in).
- Load level: 1000 req/s already gave 7.6% degraded in both arms (near the 10 ms Redis budget), 800 req/s 0.17%, so 800 (1% of it still reaches 200 treatment requests within the 30 s window).

### Q29 results (measured 2026-12-09)

| run | outcome | ramp start -> end | client errors | treatment responses |
|---|---|---|---|---|
| healthy (no delay) | complete: 1% (judged at 207 treatment requests) -> 10% (2,268) -> 50% (11,930) -> 100% | 95 s | 0 of 128,000 | 59,536 |
| bad (20 ms on the treatment path) | **rollback at 1%, reason p99_latency** (treatment 26.5 ms vs control 3.4 ms) | **35 s** | 0 of 72,000 | **251 = 0.85% of the 29,600 responses** between the ramp start and the last treatment response |

- After the rollback decision the last treatment response came 1.7 s later (each pod re-reads the flag once per second; the client counts in whole seconds).
- What set the 35 s: the minimum of 200 treatment requests. The bad path was visible from the first judgement (5 s in: 37 requests, p99 25 ms vs 3.3 ms), but at 1% of 800 req/s it takes ~25 s to reach 200. Faster detection needs more traffic at 1%, a lower minimum (more false rollbacks), or a rule that scales with the effect size; not done.
- Healthy run, the real cost of the generative path: treatment p99 3.9 ms vs control 2.9-3.5 ms at every stage (more candidates to merge and rank with the arm B models), inside the 1.5x + 2 ms margin.
- Bugs the first runs found (results kept in `eval/results/`): (1) run 0: the controller panicked at its first scrape, because a zero-value `expfmt.TextParser` has no name validation scheme in prometheus/common 0.72 (unit tests had never exercised the scrape path; a test on real gateway output now does). The flag stayed at 1% with nobody watching: a dead controller freezes the rollout where it was, it does not roll back. (2) run 1: the first judgement has no samples, p99 = NaN, and Go cannot encode NaN as JSON, so the event was empty and the driver crashed; now -1 means "no samples".
- Limitations: random generative lists (machinery, not quality); one experiment, one run each; the controller itself is a single point: if it dies the ramp stops where it is (an alert on "flag between 1 and 99 and no controller" would catch it, not built); canary Deployments for new binaries (Q2 option B) not built.
- Consistency check rerun after the Q29 changes (2026-12-09; without `-rollout-flag` the gateway serves every session as before): 2,498 sessions, 0 mismatches in any field; compared: co-visitation 2,494, generative status 820 used / 832 stale / 843 missing, ranked 1,559 baseline + 752 arm B, item counts 882, trending 2,314. 3 Redis timeouts (availability, not consistency). `eval/results/consistency_q29.json`.

## Q30. Canary Deployments for new binaries (status: built and measured 2026-12-09 Beijing time)

Q29's flag protects only code behind it; a new binary or model reaches every pod at once. A canary runs the new version on a few pods next to the stable ones and compares them.

- Q1: how does the canary get ~10% of traffic, given that gRPC pins a connection to one pod? Your answer: more pods. Follow-up: the Service splits *connections*, not requests; with 9 stable + 1 canary and the client's 4 connections the canary gets 0% or 25%. So also many connections (64: ~10% expected, a few points of noise). The standard answer is per-request balancing on the client (gRPC round_robin over a headless Service) or a mesh; noted, not built. Every response now carries the serving version, so the canary's real share is measured, not assumed.
- Q2: is a freshly started canary comparable with warm stable pods? Your answer: warm it up first. Agreed, in two layers: the pod is Ready only after its startup work; the controller does not judge the canary during a 15 s grace period after it becomes Ready.
- Q3: a canary that crashes on start has no traffic and no metrics; how is that caught, and what is the rollback? Your answer: scale it to 0. Agreed for the rollback; detection added: the controller asks the Kubernetes API directly: not Ready within 60 s, or any container restart, is a failure. Permissions: least needed: list pods, patch the scale of `gateway-canary` only, patch `gateway` only to promote.
- Experiments: a crashing version (a model image missing a model directory: the gateway exits at startup, a realistic release mistake), a slow version (20 ms on every request), and a healthy one (must be promoted automatically).

### Q30 built and measured so far (2026-12-09)

Built: stable Deployment `gateway` (9 pods, label track=stable, `-version v1`) and `gateway-canary` (1 pod, track=canary) behind the same Service; every response carries `version`; `gateway_build_info{version}`; warm-up (trending window, covis version) before the pod reports SERVING. Controller `cmd/rollout -mode canary` (Job + ServiceAccount + Role in `infra/k8s/canary.yaml`: list pods, get/patch only the two Deployments, patch only the canary's scale), talking to the API over REST with the ServiceAccount token (no client-go). Detection: any canary container restart, or no canary pod Ready within 60 s, rolls back at once; metrics judged after a 15 s grace with the Q29 rules (canary vs stable); promotion copies the canary's image / args / model image into `gateway` and scales the canary to 0. Unit tests run the API calls against a fake API server (the Q29 lesson: the first cluster run of an untested path crashed). Driver: `tools/canary_experiment.py --variant healthy|slow|crash` (800 req/s, 64 connections from the Mac).

| run | result |
|---|---|
| crash (model image without `/models/gen`: the gateway exits at start, checked by hand: exit status 1) | **rolled back 5.6 s after apply**, reason `canary_restarted` (1 restart); canary served 0 requests; 0 client errors |
| slow, run 0 (+20 ms per request) | **the canary got 0 requests in 105 s** and the controller waited forever |
| slow, run 1 (after the two fixes below) | **rolled back 25.6 s after apply**, reason p99_latency; the canary served 387 of 22,400 responses (1.7%) before the decision; 0 client errors |

- Run 0 found two problems. (1) The client's 64 connections all existed before the canary did, and gRPC keeps a connection on the pod it first reached, so a pod added later gets nothing: not a skewed share, none at all. (2) The controller had no limit on "not enough traffic to judge". Fixes: the controller now rolls back after `-max-stage` (120 s) without a judgement (reason `canary_not_enough_traffic`), and the gateway got `-max-conn-age` (gRPC MaxConnectionAge: the server asks clients to reconnect, so new connections spread over the current pods).
- **That second fix is harmful as measured**: same load, no canary, 90 s each, 9 stable pods: max-conn-age 30 s -> 3,381 degraded (4.7%), client p99 135 ms; off -> 16 degraded, p99 4.4 ms. The degradation is Redis timeouts opening the breaker (session_timeout 1,200, rank_items_timeout 2,123 summed over pods in run 1), in bursts. Likely cause (not isolated): reconnects from the Mac go through Docker Desktop's port forwarding, which Q11 measured at p50 12.6 ms per new TCP connection; requests queue on the client meanwhile and arrive together. Default set back to 0 (off); the slow run 1 result above was taken with 30 s and its 3.8% degraded requests are this effect, not the canary (all of them were served by v1).
- Open: per-request balancing on the client (gRPC round_robin over the headless Service) from a client inside the cluster, with a connection age long enough to be cheap there; or accept that a canary on a fixed set of long-lived connections needs clients that rebalance. Healthy-promotion run not done yet.

### Q30 fixed: per-request balancing from a client inside the cluster (measured 2026-12-09)

- Load client moved into the cluster (`infra/k8s/soak.yaml`, image `rri-soak`): one gRPC ClientConn to `dns:///gateway-pods:50051` (headless Service, one address per ready pod) with `round_robin`: every request goes to the next pod. gRPC re-resolves DNS only when a connection closes, so the gateway keeps `-max-conn-age 30s` in the manifests (default 0 in the binary).
- Connection-age cost, same load (800 req/s, 9 stable pods, no canary, 90 s): from the Mac through the NodePort 3,381 degraded, p99 135 ms; from inside the cluster 367 degraded, all in the first 2 s (cold client connecting to 9 pods), p99 3.2 ms. So the cost was the host's port-forwarding path, not reconnecting as such (consistent with Q11's 12.6 ms per new connection through Docker Desktop).
- Share: the canary got no traffic until the client's first re-resolution (~30 s after the client started), then exactly 10.0% every second (1 of 10 pods).
- Found: the 15 s grace started at Ready, but traffic arrived ~15 s later, so the grace passed idle and the canary was judged on its first, coldest seconds. Now the grace starts at the canary's first request (`canary_traffic` event); no traffic for `-max-stage` after Ready = rollback.

Final runs (in-cluster client, 800 req/s, grace from first traffic; `eval/results/canary_*.json`):

| variant | outcome | apply -> decision | canary share before the decision | client errors / degraded (whole run) |
|---|---|---|---|---|
| healthy (v2) | **promoted**; the stable track rolled to v2, last v1 response 68 s after promotion | 70.6 s (traffic at +20 s, 15 s grace, 30 s hold, 5 s ticks) | 4,160 of 58,401 (7.1%) | 0 / 0 of 120,000 |
| slow (+20 ms) | **rolled back**, p99_latency | 40.7 s | 1,759 of 34,401 (5.1%) | 0 / 77 of 96,000 |
| crash (model image without gen) | **rolled back**, canary_restarted (1 restart) | 5.6 s | 0 | 0 / 0 of 96,000 |

- Trade-off made visible by the grace change: with the grace from Ready the slow canary was rolled back after 25.6 s having served 2.5% of requests; with the grace from first traffic after 40.7 s and 5.1%. A later judgement on warm pods costs more exposure to a bad version; at 10% canary traffic, each extra second is ~80 requests here.
- What a canary catches that the Q29 flag cannot: a binary that does not start (5.6 s, nobody served) and a slower binary for all requests. What it costs: a new pod is invisible to existing connections until they re-resolve, so the client side (round_robin + connection age, or a mesh) is part of the release design, not a detail.

## Q31. Position-aware metrics: does the generative channel move answers up, or only into the top 20? (status: measured 2026-12-09 Beijing time)

recall@20 (OTTO's metric) only asks whether an answer is in the top 20. Added `eval/rank_metrics.py`: MRR@20 (1 / rank of the first answer) and NDCG@20 (binary relevance, ideal = min(20, answers) answers at the top), averaged per session, paired between the two rankers of the README table (baseline `ranker_baseh100` vs generative channel `ranker_genBh100`, servable features), paired se as in Q20. Choices made without a design round (your call "加 MRR/NDCG"): binary relevance (an order is not weighted above a click within its own target); session average, not OTTO's pooled ratio.

| week-4, 100,000 sessions | clicks | carts | orders |
|---|---|---|---|
| MRR@20 baseline -> gen | 0.2377 -> 0.2383 (+0.0006, z 3.3) | 0.3834 -> 0.3847 (+0.0013, z 3.7) | 0.5886 -> 0.5903 (+0.0017, z 1.1, not significant) |
| NDCG@20 baseline -> gen | 0.2723 -> 0.2743 (+0.0020, z 9.8) | 0.3520 -> 0.3554 (+0.0034, z 8.8) | 0.5436 -> 0.5492 (+0.0056, z 5.6) |
| answers in both top 20: mean rank baseline / gen | 3.62 / 3.59 (n 37,214) | 3.58 / 3.62 (n 10,826) | 2.79 / 2.87 (n 8,587; +0.08, se 0.016) |
| answers only in gen's top 20 / only in baseline's | 1,646 / 979 | 644 / 311 | 417 / 102 |
| rank of the gen-only answers: median, share in top 5 | 15, 3.9% | 14, 8.9% | 6, 44% |

- Answer: **the gain is new answers, mostly low in the list, not answers moved up.** Answers both rankers find sit at the same rank (clicks -0.04, carts +0.04; orders +0.08 lower, z ~5: slightly worse). New answers for clicks and carts land around rank 14-15, so they count fully in recall@20 but little in MRR (+0.0006 for clicks, about 1/40 of the recall gain in relative terms) and somewhat in NDCG.
- Orders are the exception: the 417 new order answers have median rank 6 and 44% are in the top 5; that is where the channel matters to a user who looks at the first few items.
- For a product with a short visible list (say 5 slots), the claim "+1.9 points recall@20 on orders" overstates clicks and carts and roughly holds for orders. MRR/NDCG next to recall is now part of reporting a ranking change.

## Q32. Reranking for diversity: MMR (status: measured 2026-12-09 Beijing time)

MMR picks, one slot at a time, the candidate maximising `lambda * relevance - (1 - lambda) * max similarity to the items already picked`. OTTO's metric only rewards accuracy, so the expected result is a trade-off curve (diversity up, recall down), not a gain; the point is to measure its price.

- Similarity (your answer: C): cosine of the 64-dim spectral embeddings that the semantic ids were built from (Q16), not "same first-level code" (A) or a code-prefix level (B). Graded and finer than a cluster boundary: two items in neighbouring clusters are not "different". Follow-up from me: items with no embedding (no co-visitation neighbours in weeks 1-3, or new in week 4) get similarity 0 to everything, i.e. MMR treats them as maximally diverse; their count among the candidates is reported.
- Relevance (your answer: normalise): the three rankers' raw LambdaRank scores have no common scale, and even within one target the spread varies by session, so `lambda` would mean something different per session. Decided: min-max within each session's top 50 for that target (best = 1, 50th = 0). Follow-up: min-max is sensitive to one outlying top score; rank-based relevance (1 - rank / 50) is the alternative, not tried first.
- Pool (your answer): MMR chooses 20 out of the ranker's top 50. From the top 20 only, MMR could only reorder, and recall@20 could not change at all; from the top 200 it could pull in far weaker items. Top 50 lets diversity cost recall, or even help it (an answer at rank 21-50 brought up), so recall@50 of the ranker is the ceiling.
- Diversity metrics: intra-list diversity (mean pairwise cosine distance among the 20, items with embeddings) and the number of distinct first-level semantic-id clusters among the 20 (a readable proxy for "categories").
- Setup: ranker `genBh100` (the README's final row, servable features), evaluation backfill `eval_gen_h100`, lambda in {1.0, 0.9, 0.8, 0.7, 0.5, 0.3}; lambda = 1 is the ranker's own top 20 (checked equal to `ranker_genBh100_top20.parquet`).

### Q32 results (2026-12-09, `eval/mmr.py`, eval/results/mmr.json)

100,000 week-4 sessions, ranker genBh100, MMR picks 20 of the ranker's top 50 (recall@50 ceiling 0.4518 / 0.3597 / 0.5779). lambda = 1 reproduced the saved top 20 for 100% of sessions. Recall diff is paired vs lambda = 1; ILD = mean pairwise cosine distance; clusters = distinct first-level semantic-id codes among the 20.

| lambda | clicks recall@20 (diff, z) | carts | orders | ILD (clicks) | clusters (clicks / carts / orders) |
|---|---|---|---|---|---|
| 1.0 | 0.3964 | 0.3139 | 0.5481 | 0.359 | 3.66 / 3.71 / 3.79 |
| 0.9 | 0.3964 (+0.0001, z 0.4) | 0.3135 (-0.0003, z -1.2) | 0.5481 (0.0000) | 0.383 | 4.11 / 4.20 / 4.25 |
| 0.8 | 0.3951 (-0.0012, z -4.3) | 0.3121 (-0.0018, z -4.4) | 0.5478 (-0.0004, z -0.7) | 0.418 | 4.71 / 4.81 / 4.81 |
| 0.7 | 0.3921 (-0.0043, z -11.6) | 0.3104 (-0.0035, z -6.9) | 0.5464 (-0.0018, z -2.8) | 0.461 | 5.38 / 5.34 / 5.33 |
| 0.5 | 0.3863 (-0.0101, z -21.0) | 0.3053 (-0.0085, z -12.1) | 0.5439 (-0.0042, z -5.1) | 0.499 | 5.92 / 5.70 / 5.70 |
| 0.3 | 0.3782 (-0.0182, z -30.8) | 0.2983 (-0.0155, z -17.4) | 0.5391 (-0.0091, z -8.1) | 0.521 | 6.08 / 5.83 / 5.83 |

- **lambda = 0.9 is free**: +0.45 clusters per list (3.66 -> 4.11 for clicks), ILD +0.024, no measurable recall change on any target.
- **lambda = 0.8 buys one more cluster** (3.66 -> 4.71) for -0.12 / -0.18 / -0.04 points (orders not significant). Below 0.7 the price grows fast and the diversity gain flattens (0.5 -> 0.3: -0.8 points of clicks for +0.16 clusters).
- Orders pay least: their answers are spread over more clusters already (the ranker's own order lists are the most diverse at lambda = 1).
- Caveat: both diversity metrics come from the same embedding MMR optimises, so they show that MMR does what it is told, not that users perceive more variety; OTTO has no categories to check against. Items without a vector were 0.14-0.17% of the lists, so treating them as maximally diverse changed little.
- Not chosen for the gateway: OTTO rewards accuracy only, so no lambda < 1 wins offline; with an online diversity goal, 0.8-0.9 is where to start an A/B test (docs/ab-design.md).
