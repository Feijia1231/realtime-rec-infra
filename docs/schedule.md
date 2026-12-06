# Schedule (updated 2026-12-05 Beijing time)

**All dates are Beijing time (UTC+8).** Done rows keep the date the work was planned for.

Daily throughout: LeetCode, applications.

| Date | Work | Status |
|---|---|---|
| 12/1 | Environment, repo, OTTO download, design questions Q1-Q4 | done |
| 12/2-12/3 | OTTO -> sorted Parquet (Q5) | done |
| 12/4 | Kafka lab (Q6), replayer (Q7), features v1 (Q8), Spark streaming -> Redis + log, parity check (Q9) | done |
| 12/5 00:00 (finished) | Failure drill: (A) kill Spark at a random point, (B) crash exactly between the Redis write and the checkpoint commit, (C) kill the replayer and resume with `--skip`; parity check after each; record recovery time and results (docs/failure-drill.md) | done |
| 12/5 11:58-16:52 | Full-data load test (216.7M events): Redis OOM-killed by its own snapshots at 86.5%, snapshots turned off, `sessions` resumed from the checkpoint to 100% (docs/load-test.md) | done |
| **12/5 (today)** | Go gRPC gateway (minimal): read session/item features from Redis, simple retrieval (recent aids + trending items), fallbacks when Redis is down or slow, request-time context features, basic metrics. README: architecture, how to run, drill and load-test results | gateway done 12/6 13:05 (Q11; commits 0b11cda, 26d831f); README moved to 12/6 |
| **12/6** | **Milestone 1**: repo public (needs your OK). Buffer for leftovers (gateway / README if not finished on 12/5) | |
| 12/7 | **Retrieval v1**: co-visitation ("viewed A, also viewed B", top-K neighbours per aid, weeks 1-3) first; then item2vec (skip-gram over session sequences, PyTorch CPU) trained only on weeks 1-3; FAISS HNSW index; offline recall@20/50/200 per channel (recent aids, trending, co-visitation, embedding ANN), merged, and each channel's marginal gain at a fixed budget; per-channel quotas; ANN latency and index size. Gateway calls them as retrieval channels. Overflow -> 12/13 | |
| 12/8-12/9 AM | Point-in-time backfill reusing `session_features.update()` and `item_counts()`; training candidates come from the merged retrieval channels (incl. embedding ANN) | |
| 12/9 PM-12/10 AM | LightGBM pre-ranker (Top 200) | |
| 12/10 PM | Simplified evaluation: retrieval recall vs ranking quality, separately | |
| 12/11-12/12 | **Milestone 2**: online/offline consistency check on logged features; simplified release gate + rollback (model and config versioned together); A/B experiment design doc (hypothesis, primary and guardrail metrics, randomization by `session_id` hash, sample size from the measured offline effect; no real users, so design only, no results) | |
| 12/13 | Buffer / rest | |
| 12/14 | Ray Data + Ray Train (CPU DDP, gloo) Transformer reranker: 2 layers, dim 64, seq ~20, OOV bucket, click/cart/order heads. Fallback: MLP | |
| 12/15 | Rerank serving in the gateway (Top 50); encode session history once per request. Optional (cut first): rebuild the ANN index from the Transformer's item embeddings and compare recall with item2vec | |
| 12/16 | ~3 h dynamic batching + ONNX/INT8; ~1 h retro + README. **Project ends** | |
| 12/17-12/18 | vllm-gr trace-driven workload experiment (read #970 code first) | |
| 12/17-1/15 | Interview prep: LeetCode, ML system design, A/B testing, mock interviews on this project; applications and referrals | |

## Cut order (if behind)

INT8 -> ONNX -> Transformer-embedding ANN comparison -> dynamic batching -> small items -> eval metrics -> manual rollback.

## Never cut

Dedup, checkpoint recovery, fallbacks, failure drill, consistency check, eval gate, Ray training, rerank integration.

## Course sections (Wang Shusen, recommender systems), watched just before they're needed

- Before 12/7: retrieval (ItemCF, two-tower, embedding retrieval)
- Before 12/14: ranking (multi-objective, user behavior sequence modeling)
- After 12/17: overview, metrics, A/B testing
