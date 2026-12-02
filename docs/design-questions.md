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

## Q2. Increment (`HINCRBY`) or overwrite with the full value (`HSET`)?

Status: **open**

Feature: clicks in the session over the last 30 minutes.

- **A.** Each batch computes the delta (for example +3) and applies `HINCRBY`.
- **B.** Spark state keeps the full current value (for example 17) and the batch writes it
  with `HSET`.

Which one is still correct when a batch is replayed? Why?

Your answer:

Decision:

---

## Q3. How do we stop a replayed old batch from overwriting a newer value?

Status: **open**

Two batches both write the same session. If batch 41 is replayed after batch 42 has already
written, how do we make sure batch 41 does not overwrite batch 42's value?

Hint: what could be stored next to the value so the writer can tell which one is newer?

Your answer:

Decision:

---

## Q5. Parquet layout for the full OTTO data: nested per session, or one row per event? (status: open)

- Context: full data (see decisions.md 2026-12-02). The replayer must send all sessions' events interleaved in global `ts` order.
- Your answer:
- Correction:
- Decision:
- How to verify: `notebooks/01_explore_otto.ipynb` exercises 2-4.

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
