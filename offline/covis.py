"""Co-visitation neighbours: "sessions that viewed A also viewed B" (design: Q10).

Only weeks 1-3 (ts < week-4 start) by default: week 4 is the evaluation set. The ranker's
training samples are cut in week 3, so their table uses weeks 1-2 (--end-ts, Q13).
A pair (A, B) counts when A and B are in the same session within 24 h (A != B), once per
session. Two scores, both kept so recall decides between them:
    n   number of sessions with the pair (unweighted)
    w   sum over those sessions of the heaviest type of B: click 1, cart 11.5, order 38.2
The full pair table is ~1.7e9 rows (~20 GB), so the work is split by A (aid % parts):
every pair of A is in one part, so each part's top-K per A is final.

    python offline/covis.py [--parts 50] [--k 20]
Output: data/covis/covis_top{k}.parquet with columns aid, nb, n, w, by ("n" or "w" top-K).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.build_eval_set import WEEK4_START_MS  # noqa: E402
from streaming.features.item_features import CART_WEIGHT, ORDER_WEIGHT  # noqa: E402

DAY_MS = 24 * 3600 * 1000


def pairs_for_part(events: pl.DataFrame, parts: int, part: int) -> pl.DataFrame:
    """Scores for every pair whose A is in this part."""
    left = events.filter(pl.col("aid") % parts == part).select("session_id", "aid", "ts")
    weight = (pl.when(pl.col("type_b") == 2).then(ORDER_WEIGHT)
              .when(pl.col("type_b") == 1).then(CART_WEIGHT).otherwise(1.0))
    return (
        left.lazy()
        .join(events.lazy().select("session_id", pl.col("aid").alias("nb"),
                                   pl.col("ts").alias("ts_b"), pl.col("type").alias("type_b")),
              on="session_id")
        .filter((pl.col("aid") != pl.col("nb")) & ((pl.col("ts") - pl.col("ts_b")).abs() < DAY_MS))
        .group_by("session_id", "aid", "nb").agg(weight.max().alias("w"))  # once per session
        .group_by("aid", "nb").agg(pl.len().alias("n"), pl.col("w").sum())
        .collect()
    )


def top_k(scores: pl.DataFrame, k: int, by: str) -> pl.DataFrame:
    return (scores.sort(["aid", by, "nb"], descending=[False, True, False])
            .group_by("aid", maintain_order=True).head(k)
            .with_columns(pl.lit(by).alias("by")))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/parquet/train_events.parquet")
    ap.add_argument("--parts", type=int, default=50)
    ap.add_argument("--k", type=int, default=20)
    ap.add_argument("--out-dir", default="data/covis")
    ap.add_argument("--end-ts", type=int, default=WEEK4_START_MS,
                    help="use events before this (ms); week-3 start for the ranker's training table")
    ap.add_argument("--name", default="", help="output file name; default covis_top{k}.parquet")
    args = ap.parse_args()

    t0 = time.perf_counter()
    events = (pl.scan_parquet(args.input).filter(pl.col("ts") < args.end_ts)
              .select("session_id", "aid", "ts", "type").collect())
    print(f"loaded {events.height:,} events (ts < {args.end_ts}) in {time.perf_counter() - t0:.0f}s", flush=True)

    out_dir = Path(args.out_dir)
    parts_dir = out_dir / f"parts_{args.end_ts}"
    parts_dir.mkdir(parents=True, exist_ok=True)
    total_pairs = 0
    for part in range(args.parts):
        t1 = time.perf_counter()
        scores = pairs_for_part(events, args.parts, part)
        total_pairs += scores.height
        pl.concat([top_k(scores, args.k, "n"), top_k(scores, args.k, "w")]).write_parquet(
            parts_dir / f"part-{part:03d}.parquet")
        print(f"part {part + 1}/{args.parts}: {scores.height:,} distinct pairs, {time.perf_counter() - t1:.0f}s",
              flush=True)
        del scores

    table = pl.read_parquet(parts_dir / "*.parquet")
    out = out_dir / (args.name or f"covis_top{args.k}.parquet")
    table.write_parquet(out)
    print(f"distinct (A, B) pairs: {total_pairs:,}; aids with neighbours: {table['aid'].n_unique():,}; "
          f"rows {table.height:,}; {out}; total {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
