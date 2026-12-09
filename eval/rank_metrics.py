"""Position-aware metrics next to recall@20, paired between two rankers (design: Q31).

recall@20 only asks whether an answer is in the top 20; these ask where it is.
Per session with answers of a type (relevance binary: an aid is relevant if it is an answer):
    MRR@20   1 / rank of the first answer in the top 20, 0 if none
    NDCG@20  sum over answers in the top 20 of 1/log2(rank+1), divided by the best possible
             (all min(20, answers) answers at ranks 1..n)
Averaged over sessions (unlike OTTO recall, which pools hits over answers). Paired se from the
per-session differences, as in eval/compare_arms.py. Also, for answers found by both rankers,
the mean rank in each: does B move shared answers up, or only add new ones?

    python eval/rank_metrics.py eval/results/ranker_baseh100_top20.parquet eval/results/ranker_genBh100_top20.parquet
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import numpy as np
import polars as pl

K = 20
DISC = 1 / np.log2(np.arange(2, K + 2))  # rank 1..K


def session_metrics(top: list[int], truth: set[int]) -> tuple[float, float, dict[int, int]]:
    ranks = {a: i + 1 for i, a in enumerate(top[:K]) if a in truth}
    mrr = 1 / min(ranks.values()) if ranks else 0.0
    dcg = sum(DISC[r - 1] for r in ranks.values())
    idcg = DISC[: min(K, len(truth))].sum()
    return mrr, dcg / idcg, ranks


def truths(ev: pl.DataFrame, t: str) -> list[set[int] | None]:
    if t == "clicks":
        return [None if c is None else {c} for c in ev["next_click"]]
    return [set(x) if len(x) else None for x in ev[t]]


def paired(a: np.ndarray, b: np.ndarray) -> dict:
    d = b - a
    se = d.std(ddof=1) / math.sqrt(len(d))
    return {"A": round(a.mean(), 4), "B": round(b.mean(), 4), "diff": round(d.mean(), 4),
            "se_paired": round(se, 4), "z": round(d.mean() / se, 1) if se else None}


def compare(path_a: str, path_b: str, eval_path: str = "data/eval/week4_eval.parquet") -> dict:
    ev = pl.read_parquet(eval_path)
    A, B = pl.read_parquet(path_a), pl.read_parquet(path_b)
    assert A["session_id"].to_list() == ev["session_id"].to_list() == B["session_id"].to_list()
    out = {}
    for t in ("clicks", "carts", "orders"):
        m = {k: [] for k in ("mrr_a", "mrr_b", "ndcg_a", "ndcg_b")}
        shared_a, shared_b, only_a, only_b, only_b_ranks = [], [], 0, 0, []
        for ta, tb, truth in zip(A[t].to_list(), B[t].to_list(), truths(ev, t)):
            if truth is None:
                continue
            ma, na, ra = session_metrics(ta, truth)
            mb, nb, rb = session_metrics(tb, truth)
            m["mrr_a"].append(ma); m["mrr_b"].append(mb)  # noqa: E702
            m["ndcg_a"].append(na); m["ndcg_b"].append(nb)  # noqa: E702
            for aid in ra.keys() & rb.keys():
                shared_a.append(ra[aid]); shared_b.append(rb[aid])  # noqa: E702
            only_a += len(ra.keys() - rb.keys())
            only_b += len(rb.keys() - ra.keys())
            only_b_ranks += [rb[x] for x in rb.keys() - ra.keys()]
        arr = {k: np.array(v) for k, v in m.items()}
        sa, sb = np.array(shared_a, float), np.array(shared_b, float)
        out[t] = {"sessions": len(arr["mrr_a"]),
                  "mrr@20": paired(arr["mrr_a"], arr["mrr_b"]),
                  "ndcg@20": paired(arr["ndcg_a"], arr["ndcg_b"]),
                  "answers_in_both_top20": len(sa),
                  "mean_rank_in_both": {"A": round(sa.mean(), 2), "B": round(sb.mean(), 2),
                                        "diff": round((sb - sa).mean(), 2),
                                        "se": round((sb - sa).std(ddof=1) / math.sqrt(len(sa)), 3)},
                  "answers_only_in_A": only_a, "answers_only_in_B": only_b,
                  "rank_of_answers_only_in_B": {"mean": round(float(np.mean(only_b_ranks)), 2),
                                                "median": float(np.median(only_b_ranks)),
                                                "share_in_top5": round(float(np.mean(np.array(only_b_ranks) <= 5)), 3)}}
    return out


if __name__ == "__main__":
    res = {"A": sys.argv[1], "B": sys.argv[2], "k": K, "results": compare(sys.argv[1], sys.argv[2])}
    if len(sys.argv) > 3:
        Path(sys.argv[3]).write_text(json.dumps(res, indent=1))
    print(json.dumps(res["results"], indent=1))
