# Schedule (updated 2026-12-09 Beijing time, evening)

**All dates are Beijing time (UTC+8).** Done rows keep the date the work was planned for.

Daily throughout: LeetCode, applications.

| Date | Work | Status |
|---|---|---|
| 12/1 | Environment, repo, OTTO download, design questions Q1-Q4 | done |
| 12/2-12/3 | OTTO -> sorted Parquet (Q5) | done |
| 12/4 | Kafka lab (Q6), replayer (Q7), features v1 (Q8), Spark streaming -> Redis + log, parity check (Q9) | done |
| 12/5 00:00 (finished) | Failure drill: (A) kill Spark at a random point, (B) crash exactly between the Redis write and the checkpoint commit, (C) kill the replayer and resume with `--skip`; parity check after each; record recovery time and results (docs/failure-drill.md) | done |
| 12/5 11:58-16:52 | Full-data load test (216.7M events): Redis OOM-killed by its own snapshots at 86.5%, snapshots turned off, `sessions` resumed from the checkpoint to 100% (docs/load-test.md) | done |
| 12/5 | Go gRPC gateway (minimal): Redis session/item features, recent + trending retrieval, fallbacks, context features, metrics | done 12/6 (Q11); concurrency fixes: failure-ratio breaker, warm pool |
| 12/6 | README (architecture, how to run, drill / load-test / gateway results) | done (repo stays private for now) |
| 12/6 | Evaluation set (100k week-4 sessions, random cut) + baseline recall; co-visitation channel (weeks 1-3) and its marginal gain | done (Q10) |
| 12/6 | Point-in-time backfill (Q13); LightGBM LambdaRank rankers (Q14); retrieval vs ranking evaluated separately; ablation of more data / type features | done |
| 12/6 | **Milestone 2** (part 1): online/offline consistency check (gateway features vs backfill code on the same sessions and times), release gate + rollback (model and config versioned together). Then LeetCode and resume | done (Q15): 0 mismatches after fixing the trending tie order; bad model blocked; rollback works |
| **12/7** | **Generative recommender, training**: design (history representation so the KV cache can be reused; semantic ids), semantic ids from co-visitation clusters, small decoder-only model on the Mac (plain PyTorch on MPS, Ray dropped 12/7; time 10 steps first), offline recall as a 4th retrieval channel and its marginal gain; end-to-end check: the generative model's own top 20 vs the cascade on the same evaluation set | done (Q16-Q20): end to end via the ranker, +1.0 / +1.0 / +2.1 points recall@20 (z > 11); also done today from 12/8: KV cache, shared-prefix beam search, dynamic batching and their measurements (Q18); feature freshness, sessions trigger 1 s (Q19); async generation consumer (Q21, measurements running) |
| **12/8** | **Online chain** (rest of 12/8 + co-visitation moved from 12/9): co-visitation into the Go gateway (table exported for Go, same scoring as eval, consistency check extended); gateway reads `gen:{session}` (Q21) and merges with quota q = 100, falls back to co-visitation when missing; LightGBM ranking in the gateway (not in the original plan: without it the end-to-end gain does not reach users), baseline model when gen_rank is unavailable; gateway load test and metrics. A/B experiment design doc (design only) | done (Q22-Q26) except the A/B doc, moved to 12/9 (the rollout is the experiment's machinery); CI moved up from 12/9 and done (Q27) |
| **12/9** | **Ship a feature end to end** (decided 12/7, replaces DPO; co-visitation in the gateway moved to 12/8): CI with GitHub Actions (Python + Go tests, Docker image build, Trivy image scan as a gate); deploy gateway + Redis to a local Kubernetes cluster (kind) with readiness/liveness probes, resource limits, rolling updates; percentage rollout behind a flag keyed by session hash (1% -> 10% -> 50% -> 100%), Prometheus metrics per arm, automatic rollback when latency or degradation regresses; measure, with a deliberately bad version, the time from deploy to automatic rollback and the share of requests it reached | CI done 12/8 (Q27); kind deployment with probes, resource limits, rolling update done 12/9 (Q28: 0 errors in a rolling update, Redis outage served degraded); percentage rollout with automatic rollback done 12/9 (Q29: healthy ramp 95 s to 100%; 20 ms bad version rolled back at 1% after 35 s, 0.85% of requests hit); README with architecture diagram (Mermaid) and results done 12/9; consistency check rerun after Q29: 0 mismatches; canary Deployments with automatic rollback / promotion done (Q30); open: static group membership for the generative consumer (~1 h), A/B design doc; A/B design doc written alongside the rollout. Also moved here from 12/11 (your call, 12/8): README with the architecture / system-design diagram and results table |
| 12/10 | Exam moved later (your call, 12/8; new date not set): buffer for whatever of 12/9 runs over. To do (your call, 12/9, after the canary): MRR@20 / NDCG@20 next to recall@20 on the evaluation set (~0.5-1 h, estimate): does the generative channel move answers up, or only into the top 20?; optional: list diversity with semantic-id level-1 clusters as categories (~1 h), MMR rerank with a diversity / recall trade-off curve (~half a day) | |
| 12/11 | Retro (public-repo check: ask first). **Project ends.** vllm-gr trace-driven workload experiment (moved from 12/12-12/13; read #970 code first); reuses this project's KV-cache measurements (Q18) and the OTTO replayer | |
| 12/12-1/15 | Interview prep (moved up from 12/14): LeetCode, ML system design, A/B testing, mock interviews on this project; applications and referrals | |

## Cut order (if behind)

INT8 -> ONNX -> dynamic batching -> small items -> eval metrics -> manual rollback.

## Never cut

Dedup, checkpoint recovery, fallbacks, failure drill, consistency check, eval gate, generative model in the gateway.

## Course sections (Wang Shusen, recommender systems), watched just before they're needed

- Ranking (multi-objective, user behavior sequence modeling): any time, the ranker is built
- Before 12/7: generative recommendation (HSTU, TIGER semantic IDs)
- From 12/14: overview, metrics, A/B testing
