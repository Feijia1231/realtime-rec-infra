# Real-Time Recommendation Infrastructure

Streaming features, retrieval and a serving gateway for session-based recommendation,
built on the full [OTTO](https://www.kaggle.com/competitions/otto-recommender-system)
e-commerce dataset (12.9M sessions, 216.7M click / cart / order events, 4 weeks).

The focus is the infrastructure around a recommender: replaying real traffic through
Kafka, computing features with Spark Structured Streaming, keeping them correct under
crashes and duplicates, and serving them from a Go gRPC gateway that degrades instead of
failing when Redis is slow or down. Every number below was measured on one laptop
(MacBook Pro M4 Pro, 24 GB; Docker VM 7.65 GiB).

Status (2026-12-06): Milestone 1 (streaming features, failure drills, full-data load test,
minimal gateway) is built, plus an offline evaluation set and a co-visitation retrieval channel.
Ranking is next (see [docs/schedule.md](docs/schedule.md)).

## Architecture

```
                      built                                          planned
 ┌──────────────────────────────────────────────────────────┐
 OTTO Parquet ──replay──> Kafka (8 partitions, key = session_id)
                               │
                     Spark Structured Streaming
                     ├─ sessions: 30-min window counts, last 20 aids ──> Redis sess:{id}
                     ├─ items: 1-h counts per aid ─────────────────────> Redis item:{aid}
                     │                                   └─ top 1,000 ─> Redis trending:{hour}
                     └─ log: deduplicated events ──────────────────────> Parquet   ──> backfill, training
                                                                                       (12/8-12/14)
 client ──gRPC──> Go gateway
                  ├─ session features (+ request-time rules)  <── Redis
                  ├─ retrieval: recent aids + trending         <── Redis / in-memory   + co-visitation (offline table)
                  ├─ context features (Europe/Berlin)                                  + pre-rank / rerank
                  └─ fallbacks, circuit breaker, Prometheus metrics                      (12/9-12/15)
 └──────────────────────────────────────────────────────────┘
```

## Results

### Correctness under failure ([docs/failure-drill.md](docs/failure-drill.md))

Delivery is at-least-once; every Redis write is a full value with a version, applied by a
Lua compare-and-set, so a replayed batch is a no-op and an older writer can't move a key
backwards. Each drill (2M events) ends with a parity check: Redis vs. a batch recomputation
with the same feature code.

| Drill | What failed | Parity after recovery | Restart to caught up |
|---|---|---|---|
| B | Driver crashed after writing batch 3 to Redis, before the checkpoint commit | 395,613 sessions, 414,338 items: **0 mismatched** | 65 s |
| A | `SIGKILL` of the Spark process group at a random point | **0 mismatched** | 59 s |
| C | Replayer killed mid-send, resumed 300k events earlier (300k duplicates in Kafka) | **0 mismatched** | n/a |

### Full-data load test ([docs/load-test.md](docs/load-test.md))

All 216,716,096 events loaded into Kafka first, then consumed at maximum speed.

| | Measured |
|---|---|
| Replay into Kafka | 337 s (642,208 events/s), 0 failed |
| Kafka -> session features in Redis | 13,907 events/s (session batch of 500k records: p50 32.6 s, p95 40.5 s) |
| Redis at the end | 14,622,509 keys, 4,375 MB |
| Spark state (sessions / items / log) | 5.1 / 3.4 / 2.4 GB |

Incident: at 86.5% Docker OOM-killed Redis. Its default RDB snapshots fork the process, and
copy-on-write under heavy writes added up to 2.8 GB on top of 4.5 GB of data. Snapshots were
turned off (Redis is a rebuildable cache; Kafka + Spark's checkpoint are the source of truth)
and the job resumed from its checkpoint to 100%. 132,873 sessions (1.03%) are missing from
Redis: every one of them started and ended inside the 23 minutes of writes lost with the
crash and never had another event to rewrite it.

### Gateway (design: [Q11](docs/design-questions.md))

| | Measured (client on the same 14-core machine, 200k sampled sessions, 50,000 requests per level) |
|---|---|
| End-to-end latency, Redis healthy | 1 request in flight: 4,903 req/s, p50 0.20 ms, p99 0.35 ms; 16: 30,316 req/s, p99 0.87 ms; **64: 41,312 req/s, p99 3.0 ms, 0 degraded** |
| Redis paused (`docker pause`) | every request answered (trending only, `degraded=true`): the circuit breaker opens once >= 50% of >= 20 calls in 1 s fail; then p50 0.16 ms at 16 in flight |
| Redis back | the first probe after the 1 s cooldown closes the breaker |

Request-time rules the gateway applies to Redis features:

- "Now" is the request's `request_ts` (exact for evaluation replays), or the wall clock for live traffic.
- A session idle for 30 min or more reads its window counts as 0. Redis holds them "as of the last event", which says nothing about the 30 min before *now*.
- Features newer than the request (`last_ts > now`) are not used. They would leak the answer in an offline evaluation.
- Hour / weekday / weekend in `Europe/Berlin`. The data spans exactly Aug 1 to Aug 28 in German time, and UTC would give 4.0% of events the wrong weekday.
- Trending comes from the last *closed* hour, scored clicks + 11.5 carts + 38.2 orders (inverse event frequency).

### Retrieval and ranking (offline, week-4 evaluation set: 100,000 sessions, [Q10](docs/design-questions.md), [Q14](docs/design-questions.md))

Training data never sees the evaluation week: co-visitation and the ranker's samples are shifted one week back.

| | clicks | carts | orders |
|---|---|---|---|
| recent + trending, recall@20 | 0.282 | 0.249 | 0.489 |
| + co-visitation (1.09e9 pairs, built in 140 s), recall@20 | 0.378 | 0.296 | 0.519 |
| retrieval ceiling (answer among 200 candidates) | 0.467 | 0.388 | 0.587 |
| + LightGBM LambdaRank (3 models), recall@20 | 0.386 | 0.303 | 0.530 |

The ranker puts 83-90% of retrieved answers in the top 20; more training data and extra features moved it by less than the
standard error, so the bottleneck is retrieval.

### Milestone 2: consistency, release gate, rollback ([Q15](docs/design-questions.md))

- Online/offline consistency: the first 2M events streamed by the real job into a separate Redis db, the real gateway queried
  for 2,000 sessions at their last event, the same features recomputed offline: 0 mismatches. The first run found a real
  skew: Redis breaks trending ties by member string, the offline code by aid.
- Release gate: a candidate is blocked if any target's recall@20 drops more than 2 standard errors below the serving model,
  scoring p99 exceeds 10 ms, or its features are missing from the backfill schema. A deliberately bad model was blocked;
  promote and rollback are one command each (`training/registry.py`).

## Design notes

Each decision is worked through as a question first ([docs/design-questions.md](docs/design-questions.md))
and summarised in [docs/decisions.md](docs/decisions.md). The main ones:

| Question | Decision |
|---|---|
| Q1 Write Redis or commit the checkpoint first? | Spark writes first; accept at-least-once and make writes idempotent |
| Q2 `HINCRBY` or `HSET`? | Full values only: a replayed batch rewrites the same value, a lost key heals on the next event |
| Q3 How to stop stale writes? | Version per key (`seq` for sessions, window end for items), compare-and-set in Lua |
| Q5 Data layout | One row per event, globally sorted by `(ts, session_id, seq)`; event id `(session_id, seq)` |
| Q6 Partitioning | key = `session_id`, 8 partitions: 1.6M sessions each, events max/min 1.0043 |
| Q8 Features | Fixed 30-min session windows and 1-h item windows; time-of-day as request-time context |
| Q11 Gateway | Clock, staleness, time zone, trending, fallbacks, 5 ms budget, circuit breaker (above) |

## How to run

Prerequisites: Docker, Python 3.11, Java 17 (for Spark), Go 1.27+, and a Kaggle account for the data.
`protoc` is only needed to regenerate the gRPC code (`make proto`).

```bash
python3.11 -m venv .venv && .venv/bin/pip install -r requirements.txt
source .envrc.sh                    # JAVA_HOME, PATH, PYSPARK_PYTHON
make up                             # Kafka (KRaft) + Redis in Docker
make topics                         # topic `events`, 8 partitions
```

Data (about 4 GB download, 1.6 GB Parquet after conversion):

```bash
tools/download_otto.sh              # needs a Kaggle token and the competition rules accepted
python tools/convert_otto.py        # JSON -> one sorted Parquet file (data/parquet/)
```

Stream features into Redis (Spark downloads its Kafka connector on the first run):

```bash
python tools/replay.py --speedup 1000                 # 4 weeks of traffic in ~40 min
python -m streaming.job                               # in another shell; or --once to drain and stop
python tools/backfill_trending.py                     # only for data streamed before trending existed
```

Gateway and a request:

```bash
make gateway                                          # gRPC :50051, metrics on :9102/metrics
cd serving/gateway && go run ./cmd/client -session 42 -ts 2022-08-08T14:20:00Z
go run ./cmd/client -session 42 -ts 2022-08-08T14:20:00Z -n 5000   # latency percentiles
```

Tests, drills, load test:

```bash
make test                           # Python (Redis tests use db 15)
make gateway-test                   # Go
python tools/failure_drill.py       # drills A/B/C, each followed by a parity check
nohup .venv/bin/python tools/load_test.py > logs/load_test_run.log 2>&1 &   # resets topic `events`, Redis and checkpoints; hours
```

## Known limitations

- One machine: single Kafka broker (no replication), Spark `local[*]`, one Redis. Broker loss is not covered.
- Redis has no persistence by design, so restarting it means rebuilding it from a replay. Use `docker pause`, not a restart, to test outages.
- Load was generated on the same machine as the gateway. Above 64 requests in flight the CPU saturates (~21k req/s), requests queue past the 10 ms Redis budget and the breaker opens; real capacity needs a client on another machine.
- Recent aids can fill all `k` slots (a long-idle session gets no trending items). A per-channel quota comes with the third channel on 12/7.
- The full-data run was checked by key counts and the missing-session analysis, not by a full parity recomputation (the parity check covers the 2M-event drills).

## Layout

| Path | Contents |
| --- | --- |
| `infra/` | Docker Compose: Kafka (KRaft) and Redis |
| `tools/` | Data conversion, replayer, failure drills, parity check, load test, trending backfill |
| `streaming/` | Spark job, shared feature definitions (`features/`), versioned Redis writes |
| `serving/gateway/` | Go gRPC gateway, proto, client |
| `tests/` | Python tests (feature functions, Redis writes) |
| `docs/` | Design questions, decisions, drill and load-test reports, schedule |
| `offline/`, `training/`, `eval/` | Backfill, LightGBM / Ray reranker, evaluation (planned) |

## Data

OTTO dataset by otto-de ([otto-de/recsys-dataset](https://github.com/otto-de/recsys-dataset)), CC BY 4.0.
The data is not included in this repository.
