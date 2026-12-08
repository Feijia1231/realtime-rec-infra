"""Go LightGBM evaluator vs Python LightGBM (design: docs/design-questions.md Q25).

For each ranker model: rows from its evaluation backfill (missing gen_rank -> NaN, as
LightGBM sees a null), plus stress rows where random features are set to NaN / 0 / -1 so
every missing-value path is taken; Python's raw scores; then the Go evaluator on the same
rows (serving/gateway/cmd/rankparity). Also the hand-written model of lgbm_test.go, whose
expected values come from reading the C++ rule: here real LightGBM confirms them.

    python tools/ranker_parity.py [--rows 100000]
Output: eval/results/ranker_parity.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

import lightgbm as lgb
import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
GW = ROOT / "serving" / "gateway"
OUT = ROOT / "data" / "parity"


def go_compare(model: Path, x: np.ndarray, y: np.ndarray, name: str) -> dict:
    xp, yp = OUT / f"{name}_x.bin", OUT / f"{name}_y.bin"
    x.astype("<f8").tofile(xp)
    y.astype("<f8").tofile(yp)
    r = subprocess.run(["go", "run", "./cmd/rankparity", "-model", str(model), "-x", str(xp), "-y", str(yp)],
                       cwd=GW, check=True, capture_output=True, text=True)
    return json.loads(r.stdout)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100_000)
    ap.add_argument("--models", default="genB:eval_gen,base:eval")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(0)
    out = {}

    # 1. the hand-written model: real LightGBM must give what lgbm_test.go expects
    src = (GW / "lgbm" / "lgbm_test.go").read_text()
    text = src.split("const model = `", 1)[1].split("`", 1)[0]
    (OUT / "tiny.txt").write_text(text)
    nan = float("nan")
    rows = np.array([[0.4, 5], [nan, 5], [0.6, 0], [0.6, -2], [0.6, nan], [0.6, 7]])
    want = [1 + 0.25 + 16, 1 + 0.25 + 16, 4 + 0.25 + 8, 2 + 0.25 + 8, 4 + 0.25 + 8, 4 + 0.25 + 16]
    py = lgb.Booster(model_file=str(OUT / "tiny.txt")).predict(rows, raw_score=True)
    out["tiny_model_lightgbm_matches_test"] = [float(a) for a in py] == want

    # 2. the real rankers
    for spec in args.models.split(","):
        tag, data = spec.split(":")
        frame = pl.read_parquet(ROOT / "data" / "backfill" / f"{data}.parquet", n_rows=args.rows)
        for target in ("clicks", "carts", "orders"):
            path = ROOT / "data" / "models" / tag / f"lgbm_{target}.txt"
            b = lgb.Booster(model_file=str(path))
            feats = b.feature_name()
            x = frame.select(feats).cast(pl.Float64).to_numpy()  # null -> NaN
            stress = x[rng.choice(len(x), 5000, replace=False)].copy()
            mask = rng.random(stress.shape) < 0.15
            stress[mask] = rng.choice([nan, 0.0, -1.0], size=int(mask.sum()))
            x = np.vstack([x, stress])
            y = b.predict(x, raw_score=True, num_threads=1)
            r = go_compare(path, x, y, f"{tag}_{target}")
            r["nan_share"] = round(float(np.isnan(x).mean()), 4)
            out[f"{tag}/{target}"] = r
            print(json.dumps({f"{tag}/{target}": r}), flush=True)
    print(json.dumps({"tiny_model_lightgbm_matches_test": out["tiny_model_lightgbm_matches_test"]}))
    (ROOT / "eval" / "results" / "ranker_parity.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
