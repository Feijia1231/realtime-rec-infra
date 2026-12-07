"""Paired comparison of two rankers on the same week-4 sessions (design: Q20).

Both arms rank the same sessions, so most sessions hit or miss in both; the standard error
of the difference comes from the per-session differences, not from two independent samples:
    d_i = hits_B(i) - hits_A(i)                   (clicks: 0/1; carts/orders: answers found)
    diff = sum d / sum denom,  se = sqrt(n * var(d)) / sum denom
(denom as in eval/recall.py: 1 per click session, min(20, answers) per cart/order session).

    python eval/compare_arms.py eval/results/ranker_base_top20.parquet eval/results/ranker_genB_top20.parquet
"""

from __future__ import annotations

import json
import math
import sys

import numpy as np
import polars as pl

K = 20


def per_session(tops: list[list[int]], eval_df: pl.DataFrame, target: str) -> tuple[np.ndarray, np.ndarray]:
    hits, denom = [], []
    for top, click, carts, orders in zip(tops, eval_df["next_click"], eval_df["carts"], eval_df["orders"]):
        top = set(top[:K])
        if target == "clicks":
            if click is None:
                hits.append(np.nan); denom.append(0)  # noqa: E702
            else:
                hits.append(int(click in top)); denom.append(1)  # noqa: E702
        else:
            truth = carts if target == "carts" else orders
            if len(truth):
                hits.append(len(top.intersection(truth))); denom.append(min(K, len(truth)))  # noqa: E702
            else:
                hits.append(np.nan); denom.append(0)  # noqa: E702
    return np.array(hits, dtype=float), np.array(denom, dtype=float)


def compare(path_a: str, path_b: str, eval_path: str = "data/eval/week4_eval.parquet") -> dict:
    ev = pl.read_parquet(eval_path)
    a, b = pl.read_parquet(path_a), pl.read_parquet(path_b)
    assert a["session_id"].to_list() == ev["session_id"].to_list() == b["session_id"].to_list()
    out = {}
    for t in ("clicks", "carts", "orders"):
        ha, den = per_session(a[t].to_list(), ev, t)
        hb, _ = per_session(b[t].to_list(), ev, t)
        m = den > 0
        if m.sum() < 2:
            out[t] = {"sessions": int(m.sum())}
            continue
        d = hb[m] - ha[m]
        tot = den[m].sum()
        diff = d.sum() / tot
        se = math.sqrt(m.sum() * d.var(ddof=1)) / tot
        ra, rb = ha[m].sum() / tot, hb[m].sum() / tot
        out[t] = {"A": round(ra, 4), "B": round(rb, 4), "diff": round(diff, 4), "se_paired": round(se, 4),
                  "z": round(diff / se, 2) if se else None, "sessions": int(m.sum()),
                  "sessions_changed": int((d != 0).sum())}
    return out


if __name__ == "__main__":
    print(json.dumps(compare(sys.argv[1], sys.argv[2]), indent=1))
