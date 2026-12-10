# Real-Time Recommendation Infrastructure

A session-based recommender built end to end on the full [OTTO](https://www.kaggle.com/competitions/otto-recommender-system)
e-commerce dataset (12.9M sessions, 216.7M click / cart / order events, 4 weeks): streaming features, three retrieval
channels including a small generative model, LightGBM ranking inside a Go gateway, and the release machinery around it
(CI, Kubernetes, percentage rollout with automatic rollback).

The focus is what happens around the model: features that stay correct under crashes and duplicates, online features
that equal the offline ones bit for bit, a gateway that degrades instead of failing, and a rollout that stops a bad
change by itself. Every number below was measured on one laptop (MacBook Pro M4 Pro, 24 GB; Docker VM 7.65 GiB until
12/9, then 15.6 GiB for the Kubernetes cluster), and each one links to the design question where it was decided and measured.

Status (2026-12-09): built and measured end to end. Left: an A/B experiment design note.

## Headline results

| | Result | Where |
|---|---|---|
| Crash recovery | 3 failure drills (driver crash between Redis write and checkpoint, `SIGKILL`, replayer resent 300k duplicates): **0 mismatched features** after each | [failure-drill.md](docs/failure-drill.md) |
| Full-data load | 216.7M events into Kafka at 642k events/s; Spark -> Redis at 13.9k events/s | [load-test.md](docs/load-test.md) |
| Feature freshness | event sent -> session features readable in Redis: p99 1.7 s at 900 events/s (1 s trigger) | [Q19b](docs/design-questions.md) |
| Generative channel, end to end | ranked recall@20 vs the same ranker without it: **+0.7 / +0.9 / +1.9 points** (clicks / carts / orders), z > 10, with features the gateway can actually serve | [Q20](docs/design-questions.md), [Q23](docs/design-questions.md) |
| Online / offline consistency | 2,314 sessions through the real stream and gateway: candidates, all 27 ranker features, 3 model scores and ranked lists **identical bit for bit** to the offline pipeline (0 mismatches) | [Q15](docs/design-questions.md), [Q22](docs/design-questions.md), [Q25](docs/design-questions.md) |
| Gateway with ranking | 3 LightGBM models x 200 candidates in pure Go: ~3 ms added; 1,038 req/s at p99 5.8 ms (4 in flight), 0 degraded | [Q25](docs/design-questions.md), [Q26](docs/design-questions.md) |
| Kubernetes | rolling update under 200 req/s: **0 errors**; Redis frozen 15 s: every request served degraded, 0 errors, no pod restarts | [Q28](docs/design-questions.md) |
| Automatic rollback (feature flag) | a 20 ms regression ramped from 1%: **rolled back after 35 s, 0.85% of requests hit**; a healthy ramp reached 100% in 95 s | [Q29](docs/design-questions.md) |
| Canary (new binary) | a version that crashes at start: **rolled back 5.6 s after deploy, 0 requests served**; +20 ms: rolled back after 40.7 s; healthy: promoted automatically, 0 errors in 120,000 requests | [Q30](docs/design-questions.md) |
| CI | tests, image build, Trivy gate; the gate's first run blocked 13 real CVEs (1 critical) in gRPC / x/net / x/text | [Q27](docs/design-questions.md) |

## Architecture

```mermaid
flowchart LR
  subgraph offline["Offline (batch)"]
    P[(OTTO Parquet<br/>216.7M events)] --> BF[Point-in-time backfill]
    P --> CV[Co-visitation build<br/>1.09e9 pairs, 140 s]
    P --> GT[Generative model training<br/>3.4M params, MPS]
    BF --> LG[LightGBM LambdaRank<br/>clicks / carts / orders]
    LG --> EV[Offline eval<br/>recall / MRR / NDCG @20, paired]
    EV --> GATE{Release gate<br/>recall, p99, schema}
  end

  subgraph stream["Streaming"]
    P -- replay --> K[[Kafka<br/>8 partitions, key = session]]
    K --> SP[Spark Structured Streaming<br/>sessions 1 s trigger, items, log]
    K --> GC[Generative consumer<br/>KV cache, shared-prefix beam search]
  end

  subgraph redis["Redis"]
    S[(sess:id<br/>30-min counts, last 100 events)]
    I[(item:aid<br/>last 2 closed hours)]
    TR[(trending:hour)]
    C[(covis:version:aid<br/>+ covis:current)]
    G[(gen:session<br/>beam + version)]
    F[(flag:gen_pct)]
  end

  SP --> S & I & TR
  CV -- versioned load --> C
  GC --> G
  GT -. model .-> GC

  subgraph k8s["Kubernetes (kind)"]
    SVC{{Service gateway<br/>+ headless gateway-pods}}
    GW[Stable Deployment x9, v1<br/>retrieve: recent + covis + gen + trending<br/>rank: 3 LightGBM models in Go<br/>breaker, fallbacks, per-arm metrics]
    CN[Canary Deployment x1, v2<br/>same Service, new binary / model]
    RC[Rollout controller Job<br/>flag mode: 1 / 10 / 50 / 100%<br/>canary mode: restart or slow -> scale to 0<br/>healthy -> promote]
    MI[Model image<br/>initContainer]
    SVC --> GW & CN
  end

  CL([client<br/>round_robin per request]) -- gRPC --> SVC
  GW <-- "3 round trips per request<br/>(session + gen, covis MGET, item counts)" --> redis
  CN <--> redis
  RC -- scrapes /metrics of every pod --> GW
  RC --> CN
  RC -- sets / resets --> F
  RC -- "k8s API (least-privilege RBAC):<br/>watch pods, patch Deployments" --> CN
  GATE -- models --> MI --> GW

  subgraph ci["CI (GitHub Actions)"]
    T[Python + Go tests] --> IMG[Image build] --> TV{Trivy gate} --> GH[(GHCR)]
  end
  GH -. image .-> GW
  GH -.-> CN
```

A request: the gateway reads the session and its generative list in one pipelined round trip, uses the list only if it
is at least as new as the session (a stale list ranks worse than none, Q21), takes co-visitation neighbours of the
recent items in one MGET from the table version `covis:current` points to, merges up to 200 candidates with a quota for
the generative channel, reads their last-hour counts, and ranks them with three models. Any Redis failure removes only
the part that needed it and marks the response degraded; it never fails the request.

## Results in detail

### Correctness under failure ([docs/failure-drill.md](docs/failure-drill.md))

Delivery is at-least-once; every Redis write is a full value with a version, applied by a Lua compare-and-set, so a
replayed batch is a no-op and an older writer can't move a key backwards. Each drill (2M events) ends with a parity
check: Redis vs. a batch recomputation with the same feature code.

| Drill | What failed | Parity after recovery | Restart to caught up |
|---|---|---|---|
| B | Driver crashed after writing batch 3 to Redis, before the checkpoint commit | 395,613 sessions, 414,338 items: **0 mismatched** | 65 s |
| A | `SIGKILL` of the Spark process group at a random point | **0 mismatched** | 59 s |
| C | Replayer killed mid-send, resumed 300k events earlier (300k duplicates in Kafka) | **0 mismatched** | n/a |

### Full-data load test ([docs/load-test.md](docs/load-test.md))

| | Measured |
|---|---|
| Replay into Kafka | 337 s (642,208 events/s), 0 failed |
| Kafka -> session features in Redis | 13,907 events/s (session batch of 500k records: p50 32.6 s, p95 40.5 s) |
| Redis at the end | 14,622,509 keys, 4,375 MB |

Incident: at 86.5% Docker OOM-killed Redis: its RDB snapshot forks, and copy-on-write under heavy writes added 2.8 GB
on top of 4.5 GB of data. Snapshots were turned off (Redis is a rebuildable cache; Kafka + Spark's checkpoint are the
source of truth) and the job resumed from its checkpoint to 100%. 132,873 sessions (1.03%) are missing from Redis:
every one started and ended inside the 23 minutes of writes lost with the crash.

### Retrieval and ranking (offline, week-4 evaluation set of 100,000 sessions)

Training data never sees the evaluation week: co-visitation, the generative model and the ranker's samples are shifted
one week back (Q13, Q20).

| recall@20 | clicks | carts | orders |
|---|---|---|---|
| recent + trending, merge order | 0.282 | 0.249 | 0.489 |
| + co-visitation, merge order | 0.378 | 0.296 | 0.519 |
| + LightGBM ranker (baseline) | 0.3895 | 0.3047 | 0.5289 |
| + generative channel (quota 100 of 200 candidates) and its rank as a feature | **0.3964** | **0.3139** | **0.5481** |

The last two rows use only features the gateway can compute (last 100 events, 7-day session reset, Q23); paired gain
+0.0068 / +0.0091 / +0.0192 (z 13.0 / 10.6 / 11.5). With whole-history features (not servable) the gain was
+1.0 / +1.0 / +2.1 points; the difference is the price of serving it.
Where the gains land (Q31, `eval/rank_metrics.py`): NDCG@20 +0.0020 / +0.0034 / +0.0056, MRR@20 +0.0006 / +0.0013 /
+0.0017 (orders not significant). Answers both rankers find keep their rank; the new click and cart answers sit around
rank 15, while the new order answers have median rank 6 (44% in the top 5).
Diversity rerank (Q32, `eval/mmr.py`): MMR choosing 20 of the ranker's top 50 by cosine of the semantic-id embeddings.
lambda 0.9 adds 0.45 distinct clusters per list at no measurable recall cost; lambda 0.8 adds ~1 cluster for -0.12 /
-0.18 / -0.04 points; lambda 0.3 costs -1.8 / -1.6 / -0.9 points. Not enabled: OTTO's metric rewards accuracy only.

Generative model (Q16-Q18): decoder-only, 3.4M parameters, items as 3 semantic-id codes from co-visitation clusters,
one event-type token per event so one prefill yields a list per target, a trie that only allows real items.
Alone it reaches 0.351 / 0.249 / 0.519 recall@20 (co-visitation alone: 0.186 / 0.129 / 0.165); its value is breadth
among the 200 candidates, not the top 20. Serving: shared-prefix beam search is 3.5x faster (p50 13.1 vs 45.8 ms) than
copying the prefix per beam; dynamic batching gives 3x throughput (68 -> 208 req/s at beam 128).

### Online / offline consistency (Q15, Q22, Q25)

The first 2M events streamed by the real Spark job into a separate Redis db; the real gateway binary queried for every
session at its last event; the offline pipeline (`offline/backfill.py`, Python LightGBM) recomputed on the same rows:

- candidate lists, co-visitation scores (float64, same operations in the same order), generative ranks, all 27 ranker
  features, the three raw model scores and the three ranked lists: 2,314 ranked sessions, **0 mismatches**;
- negative controls catch errors: cart weight 11.0 instead of 11.5 in Go gives 882 mismatches;
- skews found on the way: Redis broke trending ties by member string, the offline code by aid (found by the check);
  a 24-hour Spark state timeout reset history the offline features kept (found while building Q23, now a shared 7-day
  rule); Go may fuse `a*b + c` into one FMA on arm64 (guarded with explicit conversions).

The ranker runs in a pure-Go LightGBM evaluator: 105,000 of 105,000 scores bit-identical to `Booster.predict`, including
missing-value paths.

### Gateway performance (Q11, Q26)

Same machine for client and gateway, Redis in Docker, 10 ms Redis budget per request.

| | 1 in flight | 4 | 16 |
|---|---|---|---|
| recent + trending only (Q11) | 4,903 req/s, p99 0.35 ms | 8,604, p99 0.48 ms | 30,316, p99 0.87 ms |
| + co-visitation + generative list + ranking (Q26) | 278 req/s, p99 4.7 ms | 1,038, p99 5.8 ms | 2,197, p99 11.5 ms, 3.2% degraded |

Ranking adds ~3 ms in two halves: reading 200 items' hourly counts and scoring 200 x 3 models. The limit is the Redis
budget: at 16 in flight the item read starts timing out and those requests fall back to merge order (degraded, by design).

### Release (Q27-Q30)

- CI: every push and PR runs Python tests (with a Redis service), Go vet / race tests / gofmt, the image build and a
  Trivy scan that fails on fixable critical / high CVEs; only `main` pushes to GHCR. The image is code only (28.6 MB,
  distroless); models ship as their own image.
- Kubernetes (kind): readiness = the pod's own state (gRPC health), never Redis, because Redis is shared by every pod and
  would take them all out at once. Measured: a 15 s Redis freeze served 3,169 of 3,169 requests degraded with 0 errors
  while both pods stayed Ready; a rolling update under load had 0 errors (`maxUnavailable 0`, preStop, graceful drain).
- Rollout: a session is in the treatment arm when `fnv32a(salt + session_id) % 100 < flag:gen_pct`, so it never flips
  arms and stays in treatment as the percentage grows. A controller Job scrapes every pod, compares treatment with
  control over the same 30 s (error rate +0.5 pt, degraded rate +2 pt, p99 1.5x + 2 ms, at least 200 requests per arm),
  and either advances 1 -> 10 -> 50 -> 100% or sets the flag to 0. A 20 ms regression was caught at 1% after 35 s
  (treatment p99 26.5 ms vs control 3.4 ms); all pods were back on the old path 1.7 s later.
- Canary for new binaries / models: 9 stable pods + 1 canary pod; the same controller (`-mode canary`, least-privilege
  RBAC, Kubernetes API over REST) rolls back at once on a container restart or no Ready pod within 60 s, otherwise
  compares canary with stable after a warm-up from its first request, then promotes (patches the stable Deployment) or
  scales the canary to 0. Found on the way: pinned gRPC connections gave a new pod **no** traffic at all; the fix is
  per-request `round_robin` over a headless Service plus a server-side max connection age, which cost 4.7% degraded
  requests from a client behind Docker's port forwarding but nothing measurable from inside the cluster.

## Design notes

Each decision was worked through as a question first ([docs/design-questions.md](docs/design-questions.md)) and
summarised in [docs/decisions.md](docs/decisions.md). The main ones:

| Question | Decision |
|---|---|
| Q1-Q3 Exactly-once? | At-least-once + idempotent writes: full values, a version per key, compare-and-set in Lua |
| Q6 Partitioning | key = `session_id`, 8 partitions (1.6M sessions each) |
| Q11 Gateway | request time as "now", no future features, Berlin time, 10 ms budget, failure-ratio circuit breaker |
| Q13 Training data | point-in-time backfill; every model feeding the ranker is fit one week earlier |
| Q16 Generative history | time order, append only, so the KV cache stays valid; capped at 64 events (256 tokens), dropping the oldest half at once so the cache is rebuilt once per 32 events, not every event |
| Q21 Generative serving | asynchronous consumer writes `gen:{session}`; the gateway uses a list only if it is not older than the session |
| Q22 Table switch | versioned keys + an atomic pointer; every response records the version it used |
| Q23 History in serving | keep the last 100 events (20 cost -2.2 pt orders recall), 7-day TTL |
| Q25 Ranker in the gateway | own Go evaluator, accepted only after a bit-for-bit parity test |
| Q28 Probes | readiness checks only the pod; shared dependencies never go into a probe |
| Q29 Rollout | flag inside the gateway, keyed by session hash; judged against the control arm of the same window |
| Q32 Rerank | MMR over the top 50 with embedding cosine: a measured diversity / recall curve, off by default |
| Q31 Ranking metrics | MRR / NDCG next to recall: the generative gain is new answers, mostly low in the list |
| Q30 Canary | separate Deployment, crash detected from the API, warm-up from first traffic, per-request client balancing |

## How to run

Prerequisites: Docker, Python 3.11, Java 17 (for Spark), Go 1.27+, a Kaggle account for the data; `kind` and `kubectl`
for the cluster. `protoc` only to regenerate the gRPC code (`make proto`).

```bash
python3.11 -m venv .venv && .venv/bin/pip install -r requirements.txt
source .envrc.sh                    # JAVA_HOME, PATH, PYSPARK_PYTHON
make up                             # Kafka (KRaft) + Redis in Docker
make topics                         # topic `events`, 8 partitions
tools/download_otto.sh              # needs a Kaggle token and the competition rules accepted
python tools/convert_otto.py        # JSON -> one sorted Parquet file (data/parquet/)
```

Stream features, load co-visitation, run the gateway:

```bash
python tools/replay.py --speedup 1000                 # 4 weeks of traffic in ~40 min
python -m streaming.job                               # in another shell
python tools/load_covis.py load --version 20261208    # versioned table + pointer flip
make gateway                                          # gRPC :50051, metrics :9102/metrics
cd serving/gateway && go run ./cmd/client -session 42 -ts 2022-08-08T14:20:00Z
```

Checks and experiments:

```bash
make test && make gateway-test       # Python and Go tests (also in CI)
python tools/failure_drill.py        # drills A/B/C, each followed by a parity check
python tools/consistency_check.py    # stream 2M events, compare gateway vs offline, field by field
python tools/gateway_load.py         # Q26 load test
tools/k8s_up.sh                      # kind cluster: Redis seeded from db 3, gateway, model image
python tools/rollout_experiment.py --name bad --treatment-delay 20ms   # Q29 ramp with a bad version
python tools/canary_experiment.py --variant crash     # Q30 canary: healthy | slow | crash
```

## Known limitations

- One machine: single Kafka broker, Spark `local[*]`, one Redis, the load client next to the gateway. Capacity beyond
  ~16 requests in flight with ranking needs a client elsewhere.
- Redis has no persistence by design (a rebuildable cache); a restart means a replay. Save first when Docker must restart.
- The generative consumer reaches ~490 events/s on the Mac, below the 900 events/s peak; a killed consumer leaves a
  ~35 s gap until Kafka reassigns its partitions. Static membership (`group.instance.id`, one per StatefulSet pod)
  would skip the rebalance on a restart, at the cost of slower failover on a real crash; not built (decided 12/9).
- The cluster's generative lists are random: the rollout experiments test the machinery, not recommendation quality.
- If a rollout or canary controller dies, the release stays where it is (no alert yet). A canary is found by clients
  only when they re-resolve (up to 30 s here).
- The generative channel's serving engine is a small Python implementation; a production path would be a GPU engine
  such as vLLM's generative-recommendation support (not integrated here).
- Reading 200 items' hourly counts is the largest Redis cost per request; an in-process cache refreshed hourly would
  remove it (not built).

## Layout

| Path | Contents |
| --- | --- |
| `streaming/` | Spark job, shared feature definitions (`features/`), versioned Redis writes |
| `offline/` | Point-in-time backfill, co-visitation, semantic ids, item hourly counts |
| `training/` | LightGBM rankers, model registry and release gate, generative model |
| `serving/gateway/` | Go gRPC gateway, LightGBM evaluator (`lgbm/`), rollout controller and load clients (`cmd/`) |
| `serving/genrec/` | Generative serving engine (KV cache, shared-prefix beam search, batching) and Kafka consumer |
| `eval/` | Evaluation set, recall, paired arm comparison; measured results in `eval/results/` |
| `tools/` | Replayer, drills, parity / consistency checks, load tests, cluster setup, rollout experiment |
| `infra/` | Docker Compose (Kafka, Redis), Kubernetes manifests (`k8s/`) |
| `docs/` | Design questions, decisions, drill and load-test reports, schedule |

## Data

OTTO dataset by otto-de ([otto-de/recsys-dataset](https://github.com/otto-de/recsys-dataset)), CC BY 4.0.
The data is not included in this repository.
