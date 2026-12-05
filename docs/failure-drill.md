# Failure drill (2026-12-04)

Reproduce: `python tools/failure_drill.py` (each drill: own Kafka topic, Redis db,
checkpoint dir; 2,000,000 events; 200,000 Kafka records per micro-batch).
Every drill ends with `tools/parity_check.py`: Redis vs. a batch recomputation
over the same 2M events with the same feature code.

Machine: MacBook Pro M4 Pro, 24 GB; Spark local[*], single-broker Kafka, Redis 7.4.

## Summary

| Drill | What failed | Parity after recovery | Restart to caught up* |
|---|---|---|---|
| B | Driver crashed right after writing batch 3 to Redis, before Spark committed it | 395,613 sessions, 414,338 items: **0 mismatched** | 65 s |
| A | `SIGKILL` of the whole Spark process group at a random point (39.7 s) | **0 mismatched** | 59 s |
| C | `SIGKILL` of the replayer mid-send; resumed 300k events earlier (300k duplicates in Kafka) | **0 mismatched** | n/a |

\* Includes Spark startup and processing all remaining batches (7-8 batches), not only the recovery itself.

## B: crash between the Redis write and the checkpoint commit (Q1)

This is the window that makes "at-least-once" mean a batch can be applied twice.

- Checkpoint after the crash: offsets logged for batches 0-3, commits only for 0-2. Spark knew batch 3 was planned but not finished.
- On restart Spark re-ran batch 3 with the same offsets: 52,118 session rows, **written 0, stale-skipped 52,118**. Every replayed write carried the same version (`seq`) as what was already in Redis, so the Lua compare-and-set rejected it (Q2: full values; Q3: versions). The replay was a no-op.
- Batches 4-10 then ran normally.

## A: kill -9 Spark at a random time

- Killed at 39.7 s while batch 4 was in progress: offsets logged 0-4, commits 0-3, and batch 4 had not reached Redis yet.
- On restart batch 4 was re-planned from the logged offsets and written normally (53,055 rows, 0 stale). Nothing lost, nothing applied twice.

## C: replayer killed without flush, resumed with overlap (Q7)

- Before the kill, 573,113 messages were in Kafka. With no exact resume point, the replayer restarted at `--skip 273,113` (300k back), so Kafka held 2,300,000 messages: 300,000 duplicates.
- Duplicates were stopped in two layers:
  1. Most arrived after the watermark had already passed their event time (their first copies had advanced it), so Spark dropped them as late. Batch 3 consisted only of such duplicates and produced 0 rows.
  2. 7,831 duplicates were still inside the watermark delay; the session state dropped them by `seq` (batches 2 and 4).
- Items and the log dedup on `(session_id, seq)` with `dropDuplicatesWithinWatermark`.

## What this shows / limits

- At-least-once + idempotent versioned writes held in all three failure modes: no lost events, no double counting, no key moved backwards.
- The watermark drops *any* event that arrives more than 10 minutes (event time) behind, not only duplicates. With a globally time-ordered replayer that only happens to duplicates; real traffic with genuinely late events would need a longer delay, at the cost of more state.
- Not covered yet: gateway behaviour during a Redis outage (fallbacks, 12/5), Kafka broker loss (single broker, see README).
- Unplanned: during the full-data load test Redis was OOM-killed by its own snapshots; the job resumed from the checkpoint. See `docs/load-test.md`.
