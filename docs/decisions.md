# Design decisions

Each entry: the decision, the alternatives, and why.

## 2026-12-01: at-least-once with idempotent Redis writes

Spark runs `foreachBatch` before committing the batch to the checkpoint, so a crash in
between replays the same batch. We accept at-least-once delivery and make every Redis write
idempotent instead of trying to get exactly-once from Redis. See design-questions.md, Q1.

## 2026-12-02: replay the full OTTO train set (no sampling)

- Decision: the pipeline consumes all ~12.9M sessions / ~220M events, not a sample.
- Why: we want real-scale numbers (throughput, consumer lag, state size, Redis memory) rather than toy-scale ones.
- Consequences: JSON -> Parquet must stream (11 GB doesn't fit in memory as Python objects); replay speed must be configurable so a run doesn't take days; unit tests and CI use a ~100-session fixture (CC-BY 4.0, attribution to otto-de/recsys-dataset).

## 2026-12-04: v1 real-time features (see design-questions Q8)

- Per-session 30-min sliding counts by type, distinct aids, mean event gap, last 20 aids; per-item 1-h tumbling counts by type.
- Fixed window lengths; time-of-day effects become request-time context features, not variable windows.

## 2026-12-05: add embedding-based retrieval (Beijing time)

- Add an embedding retrieval channel: item2vec trained on session sequences, FAISS HNSW index, served as one channel next to recent aids and trending items.
- Why: covers the retrieval side of search/ads/rec infra (vector index, ANN serving, recall evaluation), not only features and ranking.
- Placed on 12/7 (the freed buffer day), before the backfill, because training candidates for LightGBM come from retrieval.
- Embeddings train only on weeks 1-3 so evaluation on week 4 has no leakage.

## 2026-12-05: Redis without persistence (Beijing time)

- Decision: online Redis runs with no RDB snapshots and no AOF (`--save ""`, `--appendonly no`).
- Why: the full-data load test was killed by its own snapshots (fork + copy-on-write up to 2.8 GB on top of 4.5 GB data in a 7.65 GiB Docker VM; see load-test.md). Redis is a rebuildable cache: Kafka plus Spark's checkpointed state are the source of truth, and every write is a full versioned value, so a session is repaired by its next event.
- Alternatives: keep snapshots and give Docker more memory (still doubles peak memory under heavy writes); AOF (more disk I/O, and restart replays the whole file).
- Cost: after a Redis restart, sessions with no new events read as missing (`nil`) and the gateway treats them as new sessions; item counts come back with the next 1-h window.

## 2026-12-05: gateway clock, trending list and fallbacks (Beijing time, Q11)

- "Now" = `request_ts` from the request (exact for evaluation replays); wall clock if it is 0 (live). A Spark-derived replay clock lags and makes stale sessions look active. Sessions idle > 30 min read window counts as 0.
- Timestamps are stored and sent as UTC ms; calendar features (hour, weekday, weekend) use `Europe/Berlin`, never the machine's zone. UTC would give 4.0% of OTTO events the wrong weekday.
- Trending: Spark writes `trending:<win_end>` sorted sets (`ZADD` full scores, score = clicks + 11.5 carts + 38.2 orders); the gateway reads the top 200 of the last closed hour. Alternatives: scanning item keys per request (far too slow), a gateway-side cache only (would still need a ranked source).
- Fallback: in-memory last-good trending list; on Redis error/timeout the request is served as a new session from that list with `degraded=true`, counted in metrics.
- Redis timeout per request (shared by all Redis calls of the request), no retries: 5 ms from idle-machine latency (HGETALL 5,004/5,005 calls <= 3.2 ms), raised to 10 ms (2026-12-06) after timeouts under 16+ concurrent requests.
- Trending sets keep only the top 1,000 per hour: all (hour, aid) pairs would be 82,377,714 members; 672 windows x 1,000 measured at +57 MB in Redis.
- Redis circuit breaker: open when >= 50% of >= 20 calls fail in the last 1 s (was 5 consecutive failures, which opened on short bursts under concurrency), 1 s cooldown, one probe (half-open); results from an earlier state are ignored. Redis pool warmed at startup (64 connections): new connections through Docker port forwarding take > 10 ms under load.

## 2026-12-06: drop embedding retrieval (item2vec + FAISS); co-visitation is the third channel

- Decision: no item2vec / FAISS channel. Retrieval = recent aids + co-visitation + trending.
- Why: the schedule was compressed to end the project on 12/8 (backfill 12/6, LightGBM + Milestone 2 on 12/7, Transformer rerank on 12/8). Co-visitation already closed much of the gap: merged recall@20 clicks 0.282 -> 0.378, @200 0.299 -> 0.467 (Q10). Item2vec learns from the same co-occurrence signal, so its extra gain on top of co-visitation was expected to be small, and measuring it would cost most of a day.
- Cost: no vector index / ANN serving in the project; "what does an embedding channel add after co-visitation" stays unanswered.
- Replaces the 2026-12-05 entry "add embedding-based retrieval".

## 2026-12-06: generative recommender instead of the Transformer reranker (option C)

- Decision: the project gets an LLM-style component: a small decoder-only model over item-id sequences that generates candidates (a 4th retrieval channel) and is served LLM-style (per-session KV cache, incremental decoding, dynamic batching) in the gateway. It replaces the planned 12/8 Transformer reranker. LightGBM stays as the ranker; the generative model's score becomes one of its features.
- Why: the job target is search/ads/rec plus LLMs, and the compressed schedule freed ~6 days (end moved from 12/16). OTTO has no item text, so LLM-reads-the-description approaches are impossible; generative recommendation on ids is the LLM method that fits the data. It also connects to the vllm-gr work (serving the same kind of model).
- Alternatives: A only (model, no serving work), B only (serving work on the old reranker), LLM text reranking (no text in OTTO).
- Open (Q12): item vocabulary (top-N ids vs semantic ids), where to train (Mac vs ICE H100).

## 2026-12-07: ship a feature end to end instead of DPO (Beijing time)

- Decision: 12/9 takes the co-visitation channel from offline result to production-style rollout: gateway integration, CI (GitHub Actions: tests, Docker image), deployment on a local Kubernetes cluster (kind) with probes, resource limits and rolling updates, a percentage rollout keyed by session hash with per-arm metrics, and automatic rollback. DPO alignment (pending since 12/6) is dropped.
- Why: resume feedback asked for more deployment / system / backend / MLOps evidence, e.g. how a feature is shipped and hosted. The 12/6 market snapshot agrees: Kubernetes appears in 31% of non-senior infra postings (50% for ML/AI infra) and CI/CD in 22%, and neither was on the resume. DPO would add modeling depth, which matters less for the target roles.
- Cost: no preference-alignment experiment; the end-to-end generative-vs-cascade check on 12/7 stays.

## 2026-12-07: semantic ids = hierarchical k-means + popularity rank as the last code (Beijing time)

- Decision: 3 codes x 256 per item from weeks 1-3 co-visitation: a = k-means over spectral item vectors (code 255 reserved for items without neighbours), b = k-means inside each a, c = popularity rank inside (a, b). Collisions only in (a, b) groups over 256 items.
- Why: the first version (shared residual codebooks, collisions allowed and resolved by popularity) left 71-76% of week-4 targets impossible to generate; this one leaves 0.01-0.03% (plus 0.9-1.6% new items with no code).
- Cost: codes below the first level have no shared meaning across parents; c is memorised, not learned from similarity.

## 2026-12-07: no Ray for the generative model (Beijing time)

- Decision: train the generative recommender with plain PyTorch on this Mac (MPS); Ray Train is dropped from the plan and from the never-cut list.
- Why (your call): one machine, one process; Ray Train's value is spreading training over workers / GPUs and restarting failed workers, none of which happens here. It would add a dependency and setup time on a day that is already short.
- Cost: no distributed-training example in the project; "how would this scale to many GPUs" stays a verbal answer (data parallel, DDP).

## 2026-12-07: session-feature trigger 1 s (Beijing time)

- Decision (your call): the `sessions` query runs on a 1 s trigger (`--sessions-trigger`, default "1 second"); `items` and the Parquet `log` stay on 5 s (`--trigger`).
- Why: measured (Q19b) freshness p99 1.98 s at 90/s and 1.71 s at 900/s, vs 5.70 / 5.98 s at 5 s. Smoke test of the new default (no flags, 90/s, 60 s): p50 1.30 s, p99 1.88 s, 0 lost.
- Cost: ~5x more micro-batches and Redis write rounds for sessions; each batch takes ~0.6-1.1 s, so the job is busy most of the time and has little headroom. If batch time exceeds the trigger, go back to 5 s. Items / log at 1 s were not measured (and the log would write ~5x more small files).

## 2026-12-07: end-to-end test of the generative channel (Beijing time)

- Decision: clicks list only fills a quota of q = 100 of the 200 candidates (taken from co-visitation); feature gen_rank = rank in the 128-beam, null when absent; arms baseline / A (candidates) / B (candidates + gen_rank); paired standard error, real if z > 2. The training side (week-3 samples) uses semantic ids, data and model from weeks 1-2 only; evaluation uses the weeks 1-3 ones.
- Why: one backfill and unchanged pipeline; the rank is comparable across the two models where log-probabilities are not; weeks 1-2 avoids week-3 answers leaking into the codes, which would make the ranker over-trust gen_rank.
- Cost: carts / orders rankers get click-oriented generative candidates; rank loses confidence information; a second semantic id table and model to keep paired (`semantic_ids_w12` with `gen_w12`).

## 2026-12-08: stale generative list falls back to the baseline (Beijing time)

- Decision (proposed by me, confirmed by you): the gateway uses `gen:{session}` only if its version >= the session features' version; otherwise (and when the list is missing) co-visitation keeps all 200 slots and the baseline ranker (no gen_rank) is used.
- Why: measured (Q21), a list one event behind ranks worse than no list: clicks recall@20 0.3833 vs 0.3857 baseline, because the ranker trusts gen_rank.
- Cost: catches only lists older than Spark's features (~1.3 s behind the event); a list that missed an event neither has written yet still counts as fresh. Exact staleness would need the client's newest seq in the request. Training the ranker on stale lists was not tried.

## 2026-12-08: session history = last 100 events, packed, 7-day TTL (Beijing time)

- Decision (your calls, Q23): Spark keeps the last 100 events per session (aid, type, ts; 13 bytes each, one packed field `ev`); the ranker's history features are computed from them on both sides. A session idle more than 7 days starts over (Spark state timeout, the shared update function and the backfill), and `sess:{sid}` gets a 7-day TTL. Redis eviction policy `volatile-lru` as a safety net.
- Why: 20 events lose up to -0.0217 orders recall@20 (z -12.2); 100 events show no significant loss. 7-day TTL: 1.8% of requests lose history; ~3.8 GB of sessions at peak (estimate from measured parts) fits.
- Cost: sessions ~2x bigger per key; rankers retrained; the old 24-hour state timeout was a hidden skew, now fixed but the models and backfills before 12/8 were trained with it.

## 2026-12-08: CI follows common open-source practice (Beijing time)

- Decision (your call: "as a normal open-source project"): GitHub Actions on every push to main and every pull request: Python tests (with a Redis service so the sink tests run instead of skipping), Go vet / gofmt / tests, gateway image build + Trivy scan. The image is pushed to GHCR only from main. Trivy fails the build on CRITICAL and HIGH with a fix available (`ignore-unfixed`); unfixable findings are reported, not blocking. The image holds code only; models are mounted at run time (`/models/base`, `/models/gen`). Dependabot keeps actions and Go modules current.
- Why: the common pattern: PRs get the same checks as main, but only main publishes. Models outside the image: an image is rebuilt per code change, a model per training run; tomorrow's rollout switches versions, and keeping the two apart lets a model be rolled back without a new image (the version record still pins both, Q15). ignore-unfixed: blocking on vulnerabilities nobody can fix yet only teaches people to disable the gate.
- Cost: an image without its mounted models refuses to start (by design: log.Fatal on a missing ranker); CI installs torch (CPU wheel) for two test files.

## 2026-12-09: Kubernetes deployment (kind) (Beijing time)

- Decision 1 (your call): Redis runs inside the cluster with a copy of the test data (db3), not the host's Redis through host.docker.internal. Docker's memory raised from 8 to 15.6 GiB (the Mac has 24 GiB) instead of deleting db0.
  - Why: the cluster is self-contained, which is what "deploy gateway + Redis on Kubernetes" means; db0 (the 4-week replay) costs hours to regenerate.
  - How it was done safely: the host Redis has no persistence, and changing Docker's memory restarts the engine. So: `SAVE` first (foreground, no fork; the 12/5 OOM came from a forked snapshot), 3.0 GB dump in the container's volume + a copy at `data/redis_backup/dump_20261209.rdb`; after the restart the key counts matched exactly.
  - Cost: two copies of db3 (host 6379 db3, cluster); re-seeding is `tools/k8s_seed_redis.py` (30 s).
- Decision 2 (correction of your first answer): probes check only the pod itself. Readiness = gRPC health (SERVING once models are loaded and the server listens; NOT_SERVING on SIGTERM); liveness = HTTP /healthz. Redis is never in a probe.
  - Why: Redis is shared by every pod; in a probe, one Redis outage would mark all pods unready and turn degraded service into a full outage; in liveness it would only add restarts. Measured (Q28): Redis paused 15 s -> 100% degraded, 0 errors, pods stayed Ready.
- Decision 3 (my recommendation, your OK): models ship as their own image (`rri-models:{base}-{gen}`), copied into the pod by an initContainer.
  - Why: the pod spec then pins (gateway image, model image) together, so `kubectl rollout undo` restores both; with hostPath, files could change under running pods and a rollback would not restore them.
  - Cost: one small image per model pair (4 MB); the gateway image stays code only (decided 12/8 for CI).
- Smaller choices (mine): 2 replicas, maxSurge 1 / maxUnavailable 0 (never fewer than 2 serving pods during an update); preStop sleep 5 s so the endpoint removal reaches kube-proxy before draining; gateway memory limit 256 Mi (measured ~40 MB resident); Redis maxmemory 2gb, `volatile-lru` as decided 12/8, limit 3 Gi for a snapshot's copy-on-write.

## 2026-12-09: use the freed day for canary deployments and consumer restart, not DPO or Ray (Beijing time)

- Decision (my recommendation, your OK): the project ran about a day ahead (CI done 12/8, README 12/9). Spend it on (1) canary Deployments for new binaries, closing the gap left in Q29 ("flags for features, canaries for binaries"), estimate 3-5 h; (2) static group membership for the generative consumer, to remove the ~35 s restart gap of Q21, estimate ~1 h; (3) if time remains, 1-2 h locating the generative consumer's throughput bottleneck (490 vs 900 events/s), measuring only.
- Not doing: DPO alignment of the generative model (1-1.5 days with re-backfill and ranker retraining, gain uncertain, adds modeling depth the target roles weigh less; the resume already has RL post-training) and Ray (one laptop cannot show what Ray is for).
- Estimates are estimates, not measured. The A/B design note and the 12/11 retro stay in the plan.

## Static group membership for the generative consumer: not built (2026-12-09 Beijing time)

- Decision (your call): skip it; one line in the README's known limitations instead.
- Why: the release story (rolling update, readiness, flag ramp, canary with automatic rollback) is already built and
  measured (Q28-Q30); static membership would add one detail to it for ~1 h, and the trade-off can be explained without
  a new number: a restart within `session.timeout.ms` keeps its partitions without a rebalance, but a consumer that
  really died is noticed only after that timeout. Duplicate `group.instance.id` values fence the older member, so
  ids would come from StatefulSet pod names. Time goes to LeetCode and the 12/11 items instead.
