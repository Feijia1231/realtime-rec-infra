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
