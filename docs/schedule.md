# Schedule (updated 2026-12-06 Beijing time, evening)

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
| **12/7** | Co-visitation into the gateway (table exported for Go, same scoring as eval, per-channel quotas chosen on the eval set, consistency check extended to it). Generative recommender: design (history representation so the KV cache can be reused; semantic ids), semantic ids from co-visitation clusters, training on the Mac (Ray Train, time 100 steps first), offline recall as a 4th channel and its marginal gain; end-to-end check: the generative model's own top 20 vs the cascade (4 channels + LightGBM) on the same evaluation set | |
| **12/8** | Generative recommender serving: per-session KV cache with incremental decoding, dynamic batching, gateway integration with timeout and fallback; measure prefill saved, latency, throughput on replayed traffic. A/B experiment design doc (design only) | |
| 12/9 | Buffer for 12/7-12/8. **Pending, decide on 12/8**: DPO preference alignment of the generative model (order > cart > click pairs from the same session), compared before vs after on click and order recall; only if the base model shows a marginal gain on 12/7 | |
| 12/10 | Exam: no project work | |
| 12/11 | Buffer; README and retro. **Project ends** | |
| 12/12-12/13 | vllm-gr trace-driven workload experiment (read #970 code first); reuses the 12/8 KV-cache measurements and the OTTO replayer | |
| 12/14-1/15 | Interview prep (moved up from 12/17): LeetCode, ML system design, A/B testing, mock interviews on this project; applications and referrals | |

## Cut order (if behind)

INT8 -> ONNX -> dynamic batching -> small items -> eval metrics -> manual rollback.

## Never cut

Dedup, checkpoint recovery, fallbacks, failure drill, consistency check, eval gate, Ray training, generative model in the gateway.

## Course sections (Wang Shusen, recommender systems), watched just before they're needed

- Ranking (multi-objective, user behavior sequence modeling): any time, the ranker is built
- Before 12/7: generative recommendation (HSTU, TIGER semantic IDs)
- From 12/14: overview, metrics, A/B testing
