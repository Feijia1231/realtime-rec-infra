"""Semantic ids for the generative recommender (design: docs/design-questions.md Q16).

Every item gets 3 codes (a, b, c), each in 0..255, so the model chooses among 256 tokens per
step instead of ~1.86M item ids. Only weeks 1-3 are used (week 4 is the evaluation set).

    1. Item vectors from co-visitation: symmetric item-item matrix of log(1 + n) over the
       weeks 1-3 top-20 table, normalised as D^-1/2 A D^-1/2 (spectral embedding), first
       DIM singular vectors by randomized SVD, rows L2-normalised.
    2. Hierarchical k-means: code a = nearest of 255 centroids over all items; inside each
       a, its own k-means gives b (each parent has its own 256 codes; a shared residual
       codebook was tried first and left 71% of week-4 click targets in collided codes).
    3. c = popularity rank inside (a, b) (a de-duplication code, as in TIGER), so items
       only collide when an (a, b) group holds more than 256 items: the overflow all
       share c = 255.
    4. Items seen in weeks 1-3 without co-visitation neighbours: a = 255 (reserved), and
       (b, c) = their popularity rank, so they never collide (65,536 slots).
    5. When several items share (a, b, c), the most popular one in weeks 1-3 is the one the
       code decodes to ("winner"); the others cannot be generated.

    python offline/semantic_ids.py [--dim 64] [--iters 15]
Output: data/semantic_ids/sid.parquet (aid, a, b, c, pop, cold, winner) and stats.json,
including how many week-4 evaluation targets cannot be generated and why.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
import scipy.sparse as sp

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.build_eval_set import WEEK4_START_MS  # noqa: E402

CODES = 256
COLD_A = CODES - 1  # first-level code reserved for items without co-visitation neighbours


def popularity(events_path: str, before_ms: int = WEEK4_START_MS) -> pl.DataFrame:
    """Events per item before `before_ms` (default: weeks 1-3)."""
    return (pl.scan_parquet(events_path).filter(pl.col("ts") < before_ms)
            .group_by("aid").agg(pl.len().alias("pop")).collect())


def covis_matrix(covis_path: str, aids: np.ndarray) -> sp.csr_matrix:
    """Symmetric D^-1/2 A D^-1/2 over rows indexed like `aids` (sorted)."""
    t = pl.read_parquet(covis_path, columns=["aid", "nb", "n", "by"]).filter(pl.col("by") == "n")
    i = np.searchsorted(aids, t["aid"].to_numpy())
    j = np.searchsorted(aids, t["nb"].to_numpy())
    w = np.log1p(t["n"].to_numpy().astype(np.float32))
    n = len(aids)
    a = sp.coo_matrix((w, (i, j)), shape=(n, n)).tocsr()
    a = (a + a.T).tocsr()  # top-K is directed; the graph should not be
    d = np.asarray(a.sum(axis=1)).ravel()
    inv = sp.diags(1.0 / np.sqrt(np.maximum(d, 1e-12)).astype(np.float32))
    return (inv @ a @ inv).tocsr().astype(np.float32)


def randomized_svd(m: sp.csr_matrix, k: int, oversample: int = 16, power: int = 3,
                   seed: int = 0) -> tuple[np.ndarray, np.ndarray]:
    """Top-k left singular vectors and values of a symmetric sparse matrix (Halko et al.)."""
    rng = np.random.default_rng(seed)
    q, _ = np.linalg.qr(m @ rng.standard_normal((m.shape[1], k + oversample)).astype(np.float32))
    for _ in range(power):  # power iterations sharpen the gap between large and small values
        q, _ = np.linalg.qr(m @ (m.T @ q))
    u_small, s, _ = np.linalg.svd((m.T @ q).T, full_matrices=False)
    return (q @ u_small)[:, :k], s[:k]


def kmeans(x: np.ndarray, k: int, iters: int, seed: int, chunk: int = 200_000) -> tuple[np.ndarray, np.ndarray]:
    """Plain Lloyd's k-means; returns (labels, centroids). Empty clusters get a random point."""
    rng = np.random.default_rng(seed)
    c = x[rng.choice(len(x), k, replace=False)].copy()
    labels = np.empty(len(x), dtype=np.int32)
    for _ in range(iters):
        cc = (c * c).sum(1)
        for s in range(0, len(x), chunk):  # |x - c|^2 = |x|^2 - 2 x.c + |c|^2; |x|^2 is constant per row
            labels[s:s + chunk] = np.argmin(cc - 2 * x[s:s + chunk] @ c.T, axis=1)
        counts = np.bincount(labels, minlength=k)
        sums = np.zeros_like(c)
        np.add.at(sums, labels, x)
        empty = counts == 0
        c[~empty] = sums[~empty] / counts[~empty, None]
        c[empty] = x[rng.choice(len(x), int(empty.sum()), replace=False)]
    return labels, c


def hierarchical_codes(x: np.ndarray, pop: np.ndarray, iters: int) -> np.ndarray:
    """(a, b, c) per row: k-means for a, k-means inside each a for b, popularity rank for c."""
    codes = np.zeros((len(x), 3), dtype=np.int32)
    codes[:, 0], _ = kmeans(x, CODES - 1, iters, seed=0)
    for a in range(CODES - 1):
        idx = np.nonzero(codes[:, 0] == a)[0]
        if len(idx) > CODES:
            codes[idx, 1], _ = kmeans(x[idx], CODES, iters, seed=a + 1)
        else:  # small parent: every item its own b
            codes[idx, 1] = np.arange(len(idx))
    codes[:, 2] = rank_within(codes[:, 0] * CODES + codes[:, 1], pop)
    return codes


def rank_within(group: np.ndarray, pop: np.ndarray) -> np.ndarray:
    """Popularity rank (0 = most popular) inside each group, capped at CODES - 1."""
    order = np.lexsort((-pop, group))  # by group, then most popular first
    g = group[order]
    starts = np.r_[0, np.nonzero(np.diff(g))[0] + 1]
    rank_sorted = np.arange(len(g)) - np.repeat(starts, np.diff(np.r_[starts, len(g)]))
    rank = np.empty(len(g), dtype=np.int64)
    rank[order] = rank_sorted
    return np.minimum(rank, CODES - 1)


def mark_winners(df: pl.DataFrame) -> pl.DataFrame:
    """winner = most popular item of its (a, b, c); ties broken by the smaller aid."""
    return (df.sort(["pop", "aid"], descending=[True, False])
            .with_columns((pl.int_range(pl.len()).over(["a", "b", "c"]) == 0).alias("winner"))
            .sort("aid"))


def unreachable(sid: pl.DataFrame, eval_path: str) -> dict:
    """Share of week-4 evaluation targets that the generative model cannot produce."""
    ev = pl.read_parquet(eval_path, columns=["next_click", "carts", "orders"])
    codes = sid.select("aid", "winner")
    out = {}
    for name, col in [("clicks", ev.select(pl.col("next_click").alias("aid")).drop_nulls()),
                      ("carts", ev.select(pl.col("carts").explode().alias("aid")).drop_nulls()),
                      ("orders", ev.select(pl.col("orders").explode().alias("aid")).drop_nulls())]:
        j = col.join(codes, on="aid", how="left")
        total = j.height
        no_code = j["winner"].is_null().sum()
        loser = (j["winner"] == False).sum()  # noqa: E712 (polars expression, not a Python bool)
        out[name] = {"targets": total, "no_code_share": round(no_code / total, 4),
                     "collision_loser_share": round(loser / total, 4)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", default="data/parquet/train_events.parquet")
    ap.add_argument("--covis", default="data/covis/covis_top20.parquet")
    ap.add_argument("--eval", default="data/eval/week4_eval.parquet")
    ap.add_argument("--out", default="data/semantic_ids")
    ap.add_argument("--dim", type=int, default=64)
    ap.add_argument("--iters", type=int, default=15)
    ap.add_argument("--before-ms", type=int, default=WEEK4_START_MS,
                    help="events before this time only (Q20: week-3 start for the ranker's training side)")
    args = ap.parse_args()
    t0 = time.time()

    pop = popularity(args.events, args.before_ms).sort("aid")
    aids = pop["aid"].to_numpy()
    m = covis_matrix(args.covis, aids)
    has_nb = np.diff(m.indptr) > 0
    print(f"items: {len(aids):,}; with neighbours {has_nb.sum():,} "
          f"({time.time() - t0:.0f}s)", flush=True)

    u, s = randomized_svd(m, args.dim)
    x = u[has_nb] * s
    x /= np.maximum(np.linalg.norm(x, axis=1, keepdims=True), 1e-12)
    print(f"embedding {x.shape} ({time.time() - t0:.0f}s)", flush=True)

    warm = hierarchical_codes(x, pop["pop"].to_numpy()[has_nb], args.iters)
    codes = np.zeros((len(aids), 3), dtype=np.int32)
    codes[has_nb] = warm
    cold_idx = np.nonzero(~has_nb)[0]
    rank = np.argsort(-pop["pop"].to_numpy()[cold_idx], kind="stable")
    codes[cold_idx[rank], 0] = COLD_A
    codes[cold_idx[rank], 1] = np.arange(len(rank)) // CODES
    codes[cold_idx[rank], 2] = np.arange(len(rank)) % CODES
    assert len(rank) <= CODES * CODES, "cold items do not fit in one first-level code"

    sid = mark_winners(pop.with_columns(a=codes[:, 0], b=codes[:, 1], c=codes[:, 2], cold=~has_nb))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    sid.write_parquet(out / "sid.parquet")

    stats = {
        "items": len(aids), "cold_items": int((~has_nb).sum()),
        "codes_used": sid.select("a", "b", "c").n_unique(),
        "generable_items": int(sid["winner"].sum()),
        "ab_groups_over_256": int((sid.filter(~pl.col("cold")).group_by("a", "b").len()["len"] > CODES).sum()),
        "items_per_used_code_max": int(sid.group_by("a", "b", "c").len()["len"].max()),
        "first_level_sizes_p50_max": [int(v) for v in np.percentile(
            np.bincount(codes[has_nb, 0], minlength=CODES - 1), [50, 100])],
        "event_share_of_winners": round(float(sid.filter("winner")["pop"].sum() / sid["pop"].sum()), 4),
        "eval_unreachable": unreachable(sid, args.eval),
        "dim": args.dim, "iters": args.iters, "before_ms": args.before_ms, "covis": args.covis, "seconds": round(time.time() - t0),
    }
    (out / "stats.json").write_text(json.dumps(stats, indent=1))
    print(json.dumps(stats, indent=1))


if __name__ == "__main__":
    main()
