# Design decisions

Each entry: the decision, the alternatives, and why.

## 2026-12-01: at-least-once with idempotent Redis writes

Spark runs `foreachBatch` before committing the batch to the checkpoint, so a crash in
between replays the same batch. We accept at-least-once delivery and make every Redis write
idempotent instead of trying to get exactly-once from Redis. See design-questions.md, Q1.
