"""LightGBM LambdaRank rankers, one per target (design: docs/design-questions.md Q14).

Train on the week-3 backfill (offline/backfill.py --split train), score all 200 candidates
of the week-4 evaluation backfill, and report retrieval and ranking separately:
    ceiling      answers among the 200 candidates (retrieval's share; ranking can't beat it)
    recall@20    end to end, after ranking
    ability      recall@20 / ceiling (how often ranking puts a retrieved answer in the top 20)
against the baseline order (the merge order: recent -> co-visitation -> trending).

    python training/lgbm_ranker.py
Models: data/models/lgbm_{target}.txt; results: eval/results/ranker.json.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import lightgbm as lgb
import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.recall import recall  # noqa: E402

TARGETS = {"clicks": "y_click", "carts": "y_cart", "orders": "y_order"}
NOT_FEATURES = {"session_id", "aid", "request_ts", "win_end", "y_click", "y_cart", "y_order"}
PARAMS = dict(objective="lambdarank", metric="ndcg", eval_at=[20], learning_rate=0.05,
              num_leaves=63, min_data_in_leaf=50, feature_fraction=0.8, bagging_fraction=0.8,
              bagging_freq=1, verbose=-1, seed=7)


def groups(df: pl.DataFrame) -> np.ndarray:
    """LightGBM wants rows of a group contiguous; returns the group sizes in row order."""
    return df.group_by("session_id", maintain_order=True).len()["len"].to_numpy()


def train_one(train: pl.DataFrame, label: str, features: list[str]) -> lgb.Booster:
    # LambdaRank learns only from sessions with a positive of this type
    pos = train.group_by("session_id").agg(pl.col(label).max().alias("p")).filter(pl.col("p") == 1)
    df = train.join(pos.select("session_id"), on="session_id").sort("session_id", maintain_order=True)
    ids = df["session_id"].unique().sort().to_numpy()
    rng = np.random.default_rng(7)
    valid_ids = set(rng.choice(ids, size=len(ids) // 10, replace=False).tolist())  # early stopping only
    is_valid = df["session_id"].is_in(list(valid_ids))
    tr, va = df.filter(~is_valid), df.filter(is_valid)
    dtr = lgb.Dataset(tr.select(features).to_numpy(), tr[label].to_numpy(), group=groups(tr),
                      feature_name=features)
    dva = lgb.Dataset(va.select(features).to_numpy(), va[label].to_numpy(), group=groups(va), reference=dtr)
    model = lgb.train(PARAMS, dtr, num_boost_round=1000, valid_sets=[dva],
                      callbacks=[lgb.early_stopping(50, verbose=False)])
    print(f"  {label}: {tr['session_id'].n_unique():,} train / {va['session_id'].n_unique():,} valid sessions, "
          f"{tr.height:,} rows, best iteration {model.best_iteration}", flush=True)
    return model


def top_lists(ev: pl.DataFrame, order_col: str | None, session_order: list[int], k: int) -> list[list[int]]:
    """Per session (in the evaluation set's order): candidate aids sorted by order_col, top k.
    order_col None keeps the backfill's row order, i.e. the merge order."""
    df = ev if order_col is None else ev.sort(["session_id", order_col], descending=[False, True])
    lists = df.group_by("session_id", maintain_order=True).agg(pl.col("aid").head(k))
    by_sid = dict(zip(lists["session_id"].to_list(), lists["aid"].to_list()))
    return [by_sid.get(s, []) for s in session_order]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-train-sessions", type=int, default=0, help="use a random N of the kept training sessions")
    ap.add_argument("--drop", default="", help="comma-separated features to leave out (ablation)")
    ap.add_argument("--tag", default="", help="suffix for the results file")
    ap.add_argument("--data-tag", default="", help="read data/backfill/{train,eval}{data_tag}.parquet")
    ap.add_argument("--eval-tag", default=None, help="eval file tag if different from --data-tag (Q21)")
    args = ap.parse_args()
    t0 = time.perf_counter()
    train = pl.read_parquet(f"data/backfill/train{args.data_tag}.parquet")
    if args.max_train_sessions:
        ids = train["session_id"].unique().sort().to_numpy()  # random subset: low ids are older, longer sessions
        keep = np.random.default_rng(7).choice(ids, size=min(args.max_train_sessions, len(ids)), replace=False)
        train = train.filter(pl.col("session_id").is_in(keep.tolist()))
    ev = pl.read_parquet(f"data/backfill/eval{args.data_tag if args.eval_tag is None else args.eval_tag}.parquet")
    eval_set = pl.read_parquet("data/eval/week4_eval.parquet")
    order = eval_set["session_id"].to_list()
    dropped = {f for f in args.drop.split(",") if f}
    features = [c for c in train.columns if c not in NOT_FEATURES and c not in dropped]
    print(f"{len(features)} features: {', '.join(features)}", flush=True)

    out_dir = Path("data/models") / (args.tag.strip("_") or "main")
    out_dir.mkdir(parents=True, exist_ok=True)
    x_eval = ev.select(features).to_numpy()
    results, importance = {}, {}
    tops: dict[str, list] = {"session_id": order}  # per-session top 20, for paired comparisons (Q20)
    base20 = recall(top_lists(ev, None, order, 20), eval_set, 20)
    ceiling = recall(top_lists(ev, None, order, 200), eval_set, 200)
    for name, label in TARGETS.items():
        model = train_one(train, label, features)
        model.save_model(str(out_dir / f"lgbm_{name}.txt"))
        t1 = time.perf_counter()
        scored = ev.with_columns(pl.Series("score", model.predict(x_eval, num_iteration=model.best_iteration)))
        tops[name] = top_lists(scored, "score", order, 20)
        ranked20 = recall(tops[name], eval_set, 20)
        r, b, c = ranked20[name]["recall"], base20[name]["recall"], ceiling[name]["recall"]
        results[name] = {"ceiling@200": c, "baseline@20": b, "ranked@20": r,
                         "baseline_ability": round(b / c, 4), "ranked_ability": round(r / c, 4),
                         "sessions": ranked20[name]["sessions"], "se": ranked20[name]["se"],
                         "best_iteration": model.best_iteration,
                         "score_s_20M_rows": round(time.perf_counter() - t1, 1)}
        gain = model.feature_importance("gain")
        importance[name] = sorted(zip(features, (gain / gain.sum()).round(4).tolist()), key=lambda x: -x[1])[:8]
        print(f"  {name}: ceiling {c:.4f}  baseline@20 {b:.4f}  ranked@20 {r:.4f}  "
              f"ability {b / c:.3f} -> {r / c:.3f}", flush=True)

    Path("eval/results").mkdir(parents=True, exist_ok=True)
    Path(f"eval/results/ranker{args.tag}.json").write_text(json.dumps({"results": results, "importance": importance}, indent=1))
    pl.DataFrame(tops).write_parquet(f"eval/results/ranker{args.tag}_top20.parquet")
    for name, imp in importance.items():
        print(f"{name} top features (gain share): " + ", ".join(f"{f} {g:.2f}" for f, g in imp))
    print(f"total {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
