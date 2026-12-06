"""Offline recall of retrieval channels on the week-4 evaluation set (design: Q10).

Recall per type (OTTO's formula): sum of hits / sum of min(K, number of answers), over the
sessions that have answers of that type. Clicks: 1 answer (the next click).

Channels mirror the gateway (serving/gateway/features.go), computed as of request_ts:
    recent    last 20 history aids, most recent first, unique
    trending  top 200 of the last closed hour, score = clicks + 11.5 carts + 38.2 orders
    merged    recent first, then trending, unique, first K (the gateway's merge)

    python eval/recall.py                                          # baseline -> eval/results/baseline.json
    python eval/recall.py --covis data/covis/covis_top20.parquet   # + co-visitation variants -> covis.json
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming.features.item_features import CART_WEIGHT, ORDER_WEIGHT  # noqa: E402

HOUR_MS = 3_600_000
KS = (20, 50, 200)
TRENDING_N = 200  # what the gateway reads per window


def recall(cands: list[list[int]], eval_df: pl.DataFrame, k: int) -> dict:
    """{type: {"recall", "sessions", "se"}} for the first k candidates of each session."""
    hits = {"clicks": 0, "carts": 0, "orders": 0}
    denom = dict(hits)
    sessions = dict(hits)
    for c, click, carts, orders in zip(cands, eval_df["next_click"], eval_df["carts"], eval_df["orders"]):
        top = set(c[:k])
        if click is not None:
            hits["clicks"] += click in top
            denom["clicks"] += 1
            sessions["clicks"] += 1
        for name, truth in (("carts", carts), ("orders", orders)):
            if len(truth):
                hits[name] += len(top.intersection(truth))
                denom[name] += min(k, len(truth))
                sessions[name] += 1
    out = {}
    for t in hits:
        r = hits[t] / denom[t] if denom[t] else float("nan")
        # approximate standard error, treating sessions as independent draws
        se = math.sqrt(r * (1 - r) / sessions[t]) if sessions[t] else float("nan")
        out[t] = {"recall": round(r, 4), "sessions": sessions[t], "se": round(se, 4)}
    return out


def unique(seq) -> list[int]:
    seen, out = set(), []
    for a in seq:
        if a not in seen:
            seen.add(a)
            out.append(a)
    return out


def recent_channel(eval_df: pl.DataFrame) -> list[list[int]]:
    return [unique(reversed(r)) for r in eval_df["recent_aids"]]


def trending_table(events_path: str, windows: set[int]) -> dict[int, list[int]]:
    """win_end -> top TRENDING_N aids of the hour ending at win_end (events in [win_end - 1 h, win_end))."""
    score = ((pl.col("type") == 0).sum() + CART_WEIGHT * (pl.col("type") == 1).sum()
             + ORDER_WEIGHT * (pl.col("type") == 2).sum())
    top = (pl.scan_parquet(events_path)
           .with_columns(((pl.col("ts") // HOUR_MS + 1) * HOUR_MS).alias("win_end"))
           .filter(pl.col("win_end").is_in(list(windows)))
           .group_by("win_end", "aid").agg(score.alias("score"))
           # ties as Redis ZREVRANGE orders them: member string descending (found by the consistency check)
           .with_columns(pl.col("aid").cast(pl.Utf8).alias("member"))
           .sort(["win_end", "score", "member"], descending=[False, True, True])
           .group_by("win_end", maintain_order=True).head(TRENDING_N)
           .group_by("win_end", maintain_order=True).agg("aid")
           .collect())
    return dict(zip(top["win_end"], top["aid"]))


def last_closed_window_end(now_ms: int) -> int:
    return now_ms // HOUR_MS * HOUR_MS  # same as lastClosedWindowEnd in the gateway


def merge(recent: list[int], trending: list[int], k: int) -> list[int]:
    return unique(recent + trending)[:k]


def merge_channels(channels: list[list[int]], k: int) -> list[int]:
    """Concatenate channels in priority order, unique, first k (gateway merge, any number of channels)."""
    return unique([a for ch in channels for a in ch])[:k]


def recency_weight(i: int, slots: int = 20) -> float:
    """Most recent aid 1.0, falling linearly to 0.1 for the 20th."""
    return 1.0 - 0.9 * i / (slots - 1)


def covis_scores(aids: list[int], neighbours: dict[int, tuple[list[int], list[float]]],
                 recency: bool = True, normalize: bool = True) -> tuple[dict[int, float], dict[int, int]]:
    """Q10 scoring for one session's recent aids (most recent first): for each candidate, the
    summed (recency-weighted, normalised) neighbour score and how many recent aids point to it."""
    acc: dict[int, float] = {}
    hits: dict[int, int] = {}
    for i, a in enumerate(aids):
        nb = neighbours.get(a)
        if nb is None:
            continue
        nbs, scores = nb
        top = scores[0] if normalize and scores[0] > 0 else 1.0
        rw = recency_weight(i) if recency else 1.0
        for b, sc in zip(nbs, scores):
            acc[b] = acc.get(b, 0.0) + rw * sc / top
            hits[b] = hits.get(b, 0) + 1
    return acc, hits


def covis_channel(recent: list[list[int]], neighbours: dict[int, tuple[list[int], list[float]]],
                  recency: bool, normalize: bool, n_out: int = 200) -> list[list[int]]:
    """Q10 scoring: for each recent aid (most recent first), add its neighbours' scores;
    optional recency weight per recent aid; optional normalisation of each aid's neighbour
    scores by its best neighbour, so a popular aid's big counts don't drown the others."""
    out = []
    for aids in recent:
        acc, _ = covis_scores(aids, neighbours, recency, normalize)
        out.append([b for b, _ in sorted(acc.items(), key=lambda x: (-x[1], x[0]))[:n_out]])
    return out


def load_neighbours(path: str, by: str, aids: set[int]) -> dict[int, tuple[list[int], list[float]]]:
    """aid -> (neighbours best first, scores) for the aids we need only."""
    t = (pl.scan_parquet(path).filter((pl.col("by") == by) & pl.col("aid").is_in(list(aids)))
         .sort(["aid", by], descending=[False, True])
         .group_by("aid", maintain_order=True).agg("nb", pl.col(by).cast(pl.Float64).alias("s"))
         .collect())
    return {a: (nb, sc) for a, nb, sc in t.iter_rows()}


def table(results: dict) -> None:
    print(f"{'':>6} {'channel':>34} {'clicks':>8} {'carts':>8} {'orders':>8}")
    for k, chans in results.items():
        for name, r in chans.items():
            print(f"{k:>6} {name:>34} {r['clicks']['recall']:>8.4f} {r['carts']['recall']:>8.4f} {r['orders']['recall']:>8.4f}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--covis", default="", help="co-visitation table (offline/covis.py); empty = baseline only")
    args = ap.parse_args()

    eval_df = pl.read_parquet("data/eval/week4_eval.parquet")
    wins = [last_closed_window_end(t) for t in eval_df["request_ts"]]
    table_ = trending_table("data/parquet/train_events.parquet", set(wins))
    recent = recent_channel(eval_df)
    trending = [list(table_.get(w, [])) for w in wins]

    results = {}
    for k in KS:
        results[f"@{k}"] = {
            "recent": recall(recent, eval_df, k),
            "trending": recall(trending, eval_df, k),
            "recent+trending": recall([merge(r, t, k) for r, t in zip(recent, trending)], eval_df, k),
        }

    if args.covis:
        need = {a for r in recent for a in r}
        for by in ("n", "w"):
            nbs = load_neighbours(args.covis, by, need)
            for recency in (False, True):
                for normalize in (False, True):
                    name = f"covis[{by}{',recency' if recency else ''}{',norm' if normalize else ''}]"
                    cv = covis_channel(recent, nbs, recency, normalize)
                    for k in KS:
                        results[f"@{k}"][name] = recall(cv, eval_df, k)
                        results[f"@{k}"]["recent+" + name + "+trending"] = recall(
                            [merge_channels([r, c, t], k) for r, c, t in zip(recent, cv, trending)], eval_df, k)

    table(results)
    n = results["@20"]["recent+trending"]
    print("sessions with answers: " + ", ".join(f"{t} {n[t]['sessions']:,} (se {n[t]['se']})" for t in n))
    out = Path("eval/results/" + ("covis.json" if args.covis else "baseline.json"))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=1))


if __name__ == "__main__":
    main()
