"""Candidate history features from the last N events only (design: docs/design-questions.md Q23).

The ranker's history features (views, secs_since_view, n_clicked / n_carted / n_ordered,
secs_since_buy) are computed offline from the whole session history; the gateway only has
the last LAST_N = 20 events. This rewrites them from the last N events before the request,
on an existing backfill file (candidates, labels and gen_rank unchanged), so a ranker can be
trained on exactly what the gateway could compute, and the recall cost measured.

session_len stays: seq is the 0-based position in the session, so online it is
sess.version + 1 (no gap).

    python offline/window_features.py --in data/backfill/train_gen.parquet --n 20
Output: the input path with _w{N} before .parquet.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import numpy as np
import polars as pl

HIST = ("views", "secs_since_view", "n_clicked", "n_carted", "n_ordered", "secs_since_buy")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--events", default="data/parquet/train_events.parquet")
    ap.add_argument("--n", type=int, default=20)
    args = ap.parse_args()
    t0 = time.time()

    rows = pl.read_parquet(args.inp)
    # one request per session in a backfill file; its history is the first session_len events
    req = rows.select("session_id", "session_len", "request_ts").unique()
    assert req["session_id"].n_unique() == req.height, "expected one request per session"
    ev = (pl.scan_parquet(args.events).select("session_id", "seq", "aid", "ts", "type")
          .join(req.lazy(), on="session_id")
          .filter((pl.col("seq") < pl.col("session_len")) & (pl.col("seq") >= pl.col("session_len") - args.n))
          .group_by("session_id", "aid")
          .agg(pl.len().cast(pl.Int64).alias("views"),
               pl.col("ts").max().alias("last_seen"),
               (pl.col("type") == 0).sum().cast(pl.Int64).alias("n_clicked"),
               (pl.col("type") == 1).sum().cast(pl.Int64).alias("n_carted"),
               (pl.col("type") == 2).sum().cast(pl.Int64).alias("n_ordered"),
               pl.col("ts").filter(pl.col("type") != 0).max().alias("last_buy"))
          .collect())
    out = (rows.drop(*HIST)
           .join(ev, on=["session_id", "aid"], how="left", maintain_order="left")
           .with_columns(pl.col("views", "n_clicked", "n_carted", "n_ordered").fill_null(0)))

    def secs(last: str) -> pl.Series:
        # numpy true division, like Python's (now - t) / 1000 in backfill.py: Polars' `/ 1000`
        # differed by up to 2.3e-10 s on 0.5% of rows (multiplication by 0.001, measured)
        d = (out["request_ts"] - out[last]).to_numpy().astype("float64")
        return pl.Series(np.where(out[last].is_null().to_numpy(), -1.0, d / 1000.0))

    out = (out.with_columns(secs("last_seen").alias("secs_since_view"), secs("last_buy").alias("secs_since_buy"))
           .drop("last_seen", "last_buy")
           .select(rows.columns)  # same column order: the ranker's feature order
           .cast({c: rows.schema[c] for c in HIST}))
    assert out.height == rows.height
    path = Path(args.inp)
    dst = path.with_name(f"{path.stem}_w{args.n}.parquet")
    out.write_parquet(dst)
    changed = {c: round(float((out[c] != rows[c]).mean()), 4) for c in HIST}
    print(json.dumps({"in": args.inp, "out": str(dst), "rows": out.height, "sessions": req.height,
                      "share_of_rows_changed": changed, "seconds": round(time.time() - t0)}))


if __name__ == "__main__":
    main()
