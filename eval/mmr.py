"""MMR reranking for diversity: the price in recall (design: docs/design-questions.md Q32).

For each target, the ranker's top POOL candidates per session; MMR picks K of them one at a time:
    argmax  lambda * rel(i) - (1 - lambda) * max_{j picked} cos(i, j)
rel = the ranker score min-max normalised within the session's pool (best 1, worst 0);
cos = item vectors from offline/item_embedding.py (no vector: similarity 0 to everything).
lambda = 1 is the ranker's own top K.

Reported per lambda and target: recall@20 (paired vs lambda = 1, as eval/compare_arms.py),
intra-list diversity (mean pairwise cosine distance among items with vectors) and the number of
distinct first-level semantic-id clusters in the list.

    python eval/mmr.py            # ranker genBh100 on eval_gen_h100 -> eval/results/mmr.json
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import lightgbm as lgb
import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.compare_arms import per_session  # noqa: E402
from eval.recall import recall  # noqa: E402

K, POOL = 20, 50
LAMBDAS = (1.0, 0.9, 0.8, 0.7, 0.5, 0.3)
TARGETS = ("clicks", "carts", "orders")


def pools(ev: pl.DataFrame, model: lgb.Booster, order: list[int]) -> tuple[np.ndarray, np.ndarray]:
    """aids [S, POOL] (-1 = no candidate) and normalised relevance [S, POOL] (-inf = none)."""
    x = ev.select(model.feature_name()).to_numpy()
    scored = ev.select("session_id", "aid").with_columns(pl.Series("s", model.predict(x, num_iteration=model.best_iteration)))
    top = (scored.sort(["session_id", "s"], descending=[False, True])
           .group_by("session_id", maintain_order=True).agg(pl.col("aid").head(POOL), pl.col("s").head(POOL)))
    by = {sid: (a, s) for sid, a, s in top.iter_rows()}
    aids = np.full((len(order), POOL), -1, dtype=np.int64)
    rel = np.full((len(order), POOL), -np.inf)
    for i, sid in enumerate(order):
        a, s = by.get(sid, ([], []))
        if not a:
            continue
        s = np.array(s)
        lo, hi = s.min(), s.max()
        aids[i, :len(a)] = a
        rel[i, :len(a)] = (s - lo) / (hi - lo) if hi > lo else 1.0
    return aids, rel


def mmr(rel: np.ndarray, vec: np.ndarray, lam: float) -> np.ndarray:
    """Indices into the pool [S, K] (-1 when the pool ran out), all sessions at once."""
    s_n = rel.shape[0]
    sim = np.einsum("spd,sqd->spq", vec, vec)  # [S, POOL, POOL]
    maxsim = np.zeros_like(rel)
    taken = ~np.isfinite(rel)
    out = np.full((s_n, K), -1, dtype=np.int64)
    rows = np.arange(s_n)
    for k in range(K):
        score = lam * rel - (1 - lam) * maxsim
        score[taken] = -np.inf
        pick = score.argmax(axis=1)
        ok = np.isfinite(score[rows, pick])
        out[ok, k] = pick[ok]
        taken[rows[ok], pick[ok]] = True
        maxsim[ok] = np.maximum(maxsim[ok], sim[rows[ok], pick[ok]])
    return out


def diversity(lists: list[list[int]], emb_idx: dict[int, int], x: np.ndarray, cluster: dict[int, int]) -> dict:
    ild, clusters, no_vec, n_items = [], [], 0, 0
    for lst in lists:
        n_items += len(lst)
        idx = [emb_idx[a] for a in lst if a in emb_idx]
        no_vec += len(lst) - len(idx)
        if len(idx) >= 2:
            v = x[idx]
            c = v @ v.T
            n = len(idx)
            ild.append(1 - (c.sum() - n) / (n * (n - 1)))
        clusters.append(len({cluster[a] for a in lst if a in cluster}))
    return {"ild": round(float(np.mean(ild)), 4), "clusters": round(float(np.mean(clusters)), 2),
            "items_without_vector": round(no_vec / max(n_items, 1), 4)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--models", default="data/models/genBh100")
    ap.add_argument("--eval-backfill", default="data/backfill/eval_gen_h100.parquet")
    ap.add_argument("--top20", default="eval/results/ranker_genBh100_top20.parquet")
    ap.add_argument("--chunk", type=int, default=10_000)
    args = ap.parse_args()
    t0 = time.time()
    ev = pl.read_parquet(args.eval_backfill)
    eval_set = pl.read_parquet("data/eval/week4_eval.parquet")
    order = eval_set["session_id"].to_list()
    emb = np.load("data/semantic_ids/emb.npz")
    x = emb["x"]
    emb_idx = {int(a): i for i, a in enumerate(emb["aid"])}
    sid = pl.read_parquet("data/semantic_ids/sid.parquet", columns=["aid", "a"])
    cluster = dict(zip(sid["aid"].to_list(), sid["a"].to_list()))
    saved = pl.read_parquet(args.top20)
    zero = np.zeros(x.shape[1], dtype=np.float32)

    res: dict = {"pool": POOL, "k": K, "ranker": args.models, "targets": {}}
    for t in TARGETS:
        model = lgb.Booster(model_file=f"{args.models}/lgbm_{t}.txt")
        aids, rel = pools(ev, model, order)
        vec = np.stack([np.stack([x[emb_idx[a]] if a in emb_idx else zero for a in row]) for row in aids])
        print(f"{t}: pools ready ({time.time() - t0:.0f}s)", flush=True)
        r_t = {"recall@50_ceiling": recall([[a for a in row if a >= 0] for row in aids], eval_set, POOL)[t]["recall"],
               "lambdas": {}}
        base_hits = None
        for lam in LAMBDAS:
            picks = np.concatenate([mmr(rel[i:i + args.chunk], vec[i:i + args.chunk], lam)
                                    for i in range(0, len(order), args.chunk)])
            lists = [[int(aids[s, p]) for p in row if p >= 0] for s, row in enumerate(picks)]
            r = recall(lists, eval_set, K)[t]
            hits, den = per_session(lists, eval_set, t)
            m = den > 0
            entry = {"recall@20": r["recall"], **diversity(lists, emb_idx, x, cluster)}
            if lam == 1.0:
                base_hits = hits
                same = sum(a == b for a, b in zip(lists, saved[t].to_list()))
                entry["equal_to_saved_top20"] = round(same / len(lists), 4)
            else:
                d = hits[m] - base_hits[m]
                tot = den[m].sum()
                se = math.sqrt(m.sum() * d.var(ddof=1)) / tot
                entry["diff_vs_lambda1"] = round(d.sum() / tot, 4)
                entry["z"] = round(d.sum() / tot / se, 1) if se else None
                entry["sessions_changed"] = int((d != 0).sum())
            r_t["lambdas"][str(lam)] = entry
            print(f"  lambda {lam}: {entry} ({time.time() - t0:.0f}s)", flush=True)
        res["targets"][t] = r_t
    Path("eval/results/mmr.json").write_text(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
