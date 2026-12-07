"""Training sequences for the generative recommender (design: docs/design-questions.md Q16).

Each event becomes 4 tokens: its type, then the item's 3 semantic-id codes, so the model
predicts the next action before the next item. Sessions are in time order (append only).
A training row is a window of up to 64 events = 256 tokens, starting at event 0 or a
multiple of 32: the same contexts the server holds when it jumps in blocks (at 256 tokens
drop the oldest half, then keep appending).

Token ids (one range per position, as OneRec uses separate s_a / s_b / s_c tokens):
    0 pad | 1-3 click, cart, order | 4-259 code a | 260-515 code b | 516-771 code c

Only weeks 1-3 (week 4 is the evaluation set). Items without a semantic id are skipped.

    python training/gen_data.py [--sample 0.05]
Output: data/gen/train.npy (uint16, rows x 256), data/gen/stats.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.build_eval_set import WEEK4_START_MS  # noqa: E402

PAD, TYPE0 = 0, 1
CODES = 256
A0, B0, C0 = 4, 4 + CODES, 4 + 2 * CODES
VOCAB = 4 + 3 * CODES
EVENTS_PER_ROW, STRIDE = 64, 32
CTX = 4 * EVENTS_PER_ROW


def event_tokens(types: np.ndarray, a: np.ndarray, b: np.ndarray, c: np.ndarray) -> np.ndarray:
    """(n events) -> (n * 4) tokens: type, a, b, c for each event."""
    return np.stack([TYPE0 + types, A0 + a, B0 + b, C0 + c], axis=1).reshape(-1)


def windows(n_events: int) -> list[tuple[int, int]]:
    """Event ranges [s, e) of the rows for one session of n_events.

    The server keeps history with block jumps (at 64 events drop the oldest 32), so every
    history it ever holds starts at event 0 or a multiple of 32. Rows start at those same
    events: 0, then every 32 events as long as some prediction uses that start (j >= s + 32).
    (The first version added a tail window at n - 64, a start the server never uses: 17% of
    events sit at positions >= 64 and were trained from misaligned contexts.)
    """
    starts = [0] + list(range(STRIDE, n_events - STRIDE, STRIDE))
    return [(s, min(s + EVENTS_PER_ROW, n_events)) for s in starts]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", default="data/parquet/train_events.parquet")
    ap.add_argument("--sid", default="data/semantic_ids/sid.parquet")
    ap.add_argument("--sample", type=float, default=0.05, help="share of sessions kept")
    ap.add_argument("--out", default="data/gen")
    ap.add_argument("--before-ms", type=int, default=WEEK4_START_MS,
                    help="events before this time only (Q20: week-3 start for the ranker's training side)")
    args = ap.parse_args()
    t0 = time.time()

    sid = pl.read_parquet(args.sid, columns=["aid", "a", "b", "c"])
    ev = (pl.scan_parquet(args.events)
          .filter((pl.col("ts") < args.before_ms)
                  & (pl.col("session_id").hash(seed=7) % 10_000 < int(args.sample * 10_000)))
          .join(sid.lazy(), on="aid", how="inner")
          .sort(["session_id", "ts", "seq"])
          .select("session_id", "type", "a", "b", "c")
          .collect())
    print(f"events {ev.height:,} ({time.time() - t0:.0f}s)", flush=True)

    sess = ev["session_id"].to_numpy()
    toks = event_tokens(*(ev[c].to_numpy().astype(np.int64) for c in ["type", "a", "b", "c"]))
    bounds = np.r_[0, np.nonzero(np.diff(sess))[0] + 1, len(sess)]
    rows = []
    for s0, s1 in zip(bounds[:-1], bounds[1:]):
        if s1 - s0 < 2:  # one event: nothing to predict
            continue
        for a, b in windows(s1 - s0):
            row = np.zeros(CTX, dtype=np.uint16)
            row[: 4 * (b - a)] = toks[4 * (s0 + a): 4 * (s0 + b)]
            rows.append(row)
    x = np.stack(rows)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    np.save(out / "train.npy", x)
    stats = {"sample": args.sample, "before_ms": args.before_ms, "sid": args.sid, "sessions": int(len(bounds) - 1), "events": ev.height,
             "rows": len(x), "real_tokens": int((x != PAD).sum()),
             "pad_share": round(float((x == PAD).mean()), 4), "seconds": round(time.time() - t0)}
    (out / "stats.json").write_text(json.dumps(stats, indent=1))
    print(json.dumps(stats, indent=1))


if __name__ == "__main__":
    main()
