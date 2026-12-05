# Full-data load test

All 216,716,096 OTTO events through Kafka -> Spark -> Redis (`tools/load_test.py`).
Machine: MacBook Pro M4 Pro, 24 GB (Docker VM: 7.65 GiB, 14 CPUs); Spark local[*], driver 6 GB,
single-broker Kafka (8 partitions), Redis 7.4. All times Beijing time.

Status: **complete. Run 1 was interrupted by a Redis OOM kill at 86.5% (`sessions` query only); run 2 resumed it from the checkpoint to 100%.**
Logs of run 1: `logs/load_test_run1/` (job log, 30 s monitor samples, Redis container log).

## Run 1 (2026-12-05 11:58 -> 15:49)

The whole topic was loaded before the job started, so this measures maximum consumption
throughput, not a live-traffic SLO. Three streaming queries run in parallel: `sessions`
(per-session state, the slowest), `items` (1-h item counts) and `log` (event log to Parquet).

| Metric | Value |
|---|---|
| Replay into Kafka (max speed) | 216,716,096 events in 337 s (642,208 events/s), 0 failed |
| Streaming job wall time until the crash | 13,482 s (3 h 45 min) |
| `items` and `log` queries | finished all 216,716,096 events (batch 434) |
| `sessions` query | 187,498,470 events (86.5%), batches 0-374 committed |
| End-to-end throughput, `sessions` (Kafka -> session features in Redis) | 13,907 events/s |
| Session-batch time p50 / p95 / max (500,000 Kafka records per batch) | 32.6 / 40.5 / 65.4 s |
| Item-batch time p50 | 13.8 s |
| Redis memory at the last sample | 4,552 MB, 13,851,915 keys (~345 bytes per key) |
| Redis memory growth (monitor) | 1,798 MB at 45 min, 2,765 MB at 1.5 h, 3,614 MB at 2.3 h, 4,265 MB at 3 h |
| Spark state store (sessions / items / log) | 5,091 / 3,400 / 2,441 MB |
| Event log (Parquet) | 2,895 MB |

Not valid in the auto-generated summary of run 1: "session keys = 0" (counted after Redis had died)
and "max lag" (it is just the initial backlog).

Real OTTO traffic averages ~90 events/s, so the throughput above is far beyond what a live replay needs;
it matters for backfill-style catch-up after an outage.

## Incident: Redis OOM-killed by its own snapshots

- Redis ran with the image defaults: no AOF, but RDB snapshots (`save 3600 1 300 100 60 10000`).
  Under load the "10,000 changes in 60 s" rule fired continuously: **110 background saves** during the run.
- A background save forks Redis; pages the parent changes while the child writes are copied
  (copy-on-write). The Redis log reports the copied memory per save: up to **2,820 MB**.
- 4.5 GB data + up to 2.8 GB copy-on-write + Kafka (~1.25 GB) > the 7.65 GiB Docker VM.
  Docker killed Redis at 15:49:25 (`OOMKilled=true`, exit 137); the sessions sink got a socket
  timeout in batch 375 and the job exited with code 1.
- The last successful snapshot was at 15:26:28: on restart Redis loaded **13,653,768 keys in 17.5 s**,
  i.e. 198,147 keys created after 15:26 were gone (plus any updates to existing keys).
- Spark's checkpoint was intact: `sessions` had offsets for batch 375 but commits only up to 374,
  so restarting re-plans batch 375 from the logged offsets (the same situation as drill B).

**Fix.** Redis is a rebuildable cache here; the source of truth is Kafka plus Spark's checkpointed
state, which rewrites full values on the next event (Q1-Q3). So snapshots are disabled
(`--save ""` in `infra/docker-compose.yml`; `CONFIG SET save ""` on the running instance).
Consequence: a Redis restart now starts empty, and sessions come back only when they get a
new event (see `docs/decisions.md`).

## Run 2: resume the `sessions` query (2026-12-05 16:27 -> 16:52)

`python -m streaming.job --topic events --max-offsets 500000 --queries sessions --once`
(log: `logs/load_test_resume_job.log`). Only `sessions` ran; `items` and `log` had finished.

| Metric | Value |
|---|---|
| Batches | 375-434 (60), exit code 0, no exceptions |
| Events | 29,217,626 in 1,481 s incl. Spark startup (19,728 events/s, `sessions` alone) |
| Session-batch time p50 / p95 / max | 24.7 / 27.7 / 30.7 s (faster than run 1: no `items`/`log` queries competing for CPU) |
| Batch 375 (the one interrupted by the crash) | 122,669 rows, **written 122,669, stale-skipped 0** |
| `sessions` checkpoint at the end | 216,716,096 events: the whole topic |

Batch 375 was written in full, the opposite of drill B (all stale-skipped): Redis had rolled
back to 15:26, so every stored version was older than the replayed one.

## Final state of Redis

| Metric | Value |
|---|---|
| Keys | 14,622,509 |
| Item keys (`item:*`) | 1,855,603 = every aid in the data |
| Session keys (`sess:*`) | 12,766,906 of 12,899,779 sessions: **132,873 missing (1.03%)** |
| Memory | 4,375 MB (~314 bytes per key) |

Memory is lower than run 1's 4,552 MB with fewer keys: loading the RDB file packs memory
without the fragmentation built up by millions of in-place updates.

**Which sessions are missing.** Joining the Redis key list with the data: every missing
session has its first *and* last event between 2022-08-24 13:46 and 2022-08-25 11:06 (UTC event time),
the stretch of the replay that was written after the last snapshot and lost. Those sessions never
had another event, so nothing rewrote them. Sessions that did get later events were repaired by
their next full-value write. Not measured: sessions that existed in the snapshot, lost an update
in that stretch and never had another event; they are present but hold an older version.
