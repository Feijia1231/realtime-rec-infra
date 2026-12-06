# Schedule (updated 2026-12-06 Beijing time)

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
| **12/6 (today)** | Point-in-time backfill of training features, reusing `session_features.update()` and `item_counts()`; training candidates from recent + co-visitation + trending. Co-visitation into the gateway as the third channel (with per-channel quotas) if time allows, else 12/7 | |
| **12/7** | LightGBM pre-ranker (Top 200); evaluation: retrieval recall vs ranking quality, separately; **Milestone 2**: online/offline consistency check on logged features, simplified release gate + rollback (model and config versioned together), A/B experiment design doc (design only, no results) | |
| **12/8** | Ray Data + Ray Train (CPU DDP, gloo) Transformer reranker (2 layers, dim 64, seq ~20; fallback MLP); rerank serving in the gateway (Top 50); dynamic batching + ONNX. **Project ends.** If it doesn't fit: gateway integration and ONNX move to 12/9 | |
| 12/17-12/18 (can move to 12/9-12/10 if the project ends 12/8) | vllm-gr trace-driven workload experiment (read #970 code first) | |
| 12/17-1/15 | Interview prep: LeetCode, ML system design, A/B testing, mock interviews on this project; applications and referrals | |

## Cut order (if behind)

INT8 -> ONNX -> dynamic batching -> small items -> eval metrics -> manual rollback.

## Never cut

Dedup, checkpoint recovery, fallbacks, failure drill, consistency check, eval gate, Ray training, rerank integration.

## Course sections (Wang Shusen, recommender systems), watched just before they're needed

- Before 12/7: ranking (multi-objective, user behavior sequence modeling)
- After 12/17: overview, metrics, A/B testing
