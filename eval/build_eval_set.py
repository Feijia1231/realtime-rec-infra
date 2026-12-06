"""Build the fixed week-4 evaluation set (design: docs/design-questions.md Q10).

For a random sample of sessions that have events in week 4, cut each session at a
random event at or after the week-4 start:
    history = events before the cut (may include week-3 events: they are the question)
    answer  = events from the cut on (all in week 4)
Labels follow OTTO: the next click, and every cart and order after the cut.
The request time is the time of the last history event.

    python eval/build_eval_set.py [--sessions 100000] [--seed 42]
Output: data/eval/week4_eval.parquet, one row per session.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming.features.session_features import LAST_N  # noqa: E402

# 2022-08-22 00:00 Europe/Berlin (UTC+2): first moment of week 4. Training uses only ts < this.
WEEK4_START_MS = 1_661_119_200_000
CLICK, CART, ORDER = 0, 1, 2


def cut_session(seq_ts: np.ndarray, rng: np.random.Generator, start_ms: int = WEEK4_START_MS) -> int | None:
    """Index k of the first answer event: k >= 1 (some history) and ts[k] >= start_ms.
    Uniform over the valid positions; None if the session has none."""
    valid = np.nonzero(seq_ts >= start_ms)[0]
    valid = valid[valid >= 1]
    if len(valid) == 0:
        return None
    return int(rng.choice(valid))


def labels(aids: list[int], types: list[int]) -> tuple[int | None, list[int], list[int]]:
    """OTTO labels of the answer part: next click, unique carts, unique orders."""
    click = next((a for a, t in zip(aids, types) if t == CLICK), None)
    carts = sorted({a for a, t in zip(aids, types) if t == CART})
    orders = sorted({a for a, t in zip(aids, types) if t == ORDER})
    return click, carts, orders


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/parquet/train_events.parquet")
    ap.add_argument("--out", default="data/eval/week4_eval.parquet")
    ap.add_argument("--sessions", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    lf = pl.scan_parquet(args.input)
    eligible = (lf.group_by("session_id").agg(pl.col("ts").max().alias("last"))
                .filter(pl.col("last") >= WEEK4_START_MS).select("session_id").collect()
                .sort("session_id"))  # sorted so the sample depends only on the seed
    rng = np.random.default_rng(args.seed)
    picked = rng.choice(eligible["session_id"].to_numpy(), size=args.sessions, replace=False)
    print(f"eligible sessions (an event in week 4): {eligible.height:,}; sampled {len(picked):,}")

    ev = (lf.filter(pl.col("session_id").is_in(picked.tolist()))
          .sort("session_id", "seq")
          .group_by("session_id", maintain_order=True)
          .agg("aid", "ts", "type").collect())

    rows = []
    for sid, aids, ts, types in ev.iter_rows():
        k = cut_session(np.asarray(ts), rng)
        if k is None:
            continue
        click, carts, orders = labels(aids[k:], types[k:])
        rows.append({
            "session_id": sid,
            "request_ts": ts[k - 1],
            "history_aids": aids[:k],
            "history_types": types[:k],
            "recent_aids": aids[:k][-LAST_N:],  # what Spark keeps in Redis (last_aids)
            "next_click": click,
            "carts": carts,
            "orders": orders,
        })
    out = pl.DataFrame(rows)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    out.write_parquet(args.out)
    n_click = out["next_click"].is_not_null().sum()
    n_cart = (out["carts"].list.len() > 0).sum()
    n_order = (out["orders"].list.len() > 0).sum()
    print(f"wrote {out.height:,} sessions to {args.out}: with a next click {n_click:,}, "
          f"with carts {n_cart:,}, with orders {n_order:,}")


if __name__ == "__main__":
    main()
