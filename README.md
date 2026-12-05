# Real-Time Recommendation Infrastructure

Streaming features, multi-stage ranking and release guardrails for session-based
recommendation, built on the [OTTO](https://www.kaggle.com/competitions/otto-recommender-system)
e-commerce dataset.

```
OTTO replay -> Kafka -> Spark Structured Streaming -> Redis (online features)
                                                   -> Parquet (feature log)
Parquet -> Spark backfill (point-in-time) -> LightGBM pre-ranker
                                          -> Ray Data -> Ray Train -> transformer reranker
Parquet -> item2vec embeddings -> FAISS HNSW index (embedding-based retrieval)
Request -> Go gRPC gateway -> retrieval (recent | trending | embedding ANN) -> pre-rank -> rerank
           (fallbacks at each stage)
```

Status: in progress (started 2026-12-01).

## Layout

| Path | Contents |
| --- | --- |
| `infra/` | Docker Compose for Kafka (KRaft) and Redis |
| `tools/` | Data preparation and the event replayer |
| `streaming/` | Spark Structured Streaming job and shared feature definitions |
| `offline/` | Point-in-time backfills |
| `training/` | LightGBM and the Ray Train reranker |
| `serving/` | Go gateway and Python scorer |
| `eval/` | Request replay and the release gate |
| `docs/` | Design decisions |

## Design decisions

Questions are worked through in `docs/design-questions.md`; the resulting decisions are
recorded in `docs/decisions.md`.
