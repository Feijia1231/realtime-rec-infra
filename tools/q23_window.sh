#!/bin/bash
# Q23: recall cost of computing the history features from the last 20 events only.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
for f in train eval train_gen eval_gen; do $PY offline/window_features.py --in data/backfill/$f.parquet --n 20; done
$PY training/lgbm_ranker.py --data-tag _w20 --tag _basew20 | grep -E "ceiling|total"
$PY training/lgbm_ranker.py --data-tag _gen_w20 --tag _genBw20 | grep -E "ceiling|total"
$PY - <<'PY'
import json
from eval.compare_arms import compare
E = "data/eval/week4_eval.parquet"
out = {"basew20_vs_base": compare("eval/results/ranker_base_top20.parquet", "eval/results/ranker_basew20_top20.parquet", E),
       "genBw20_vs_genB": compare("eval/results/ranker_genB_top20.parquet", "eval/results/ranker_genBw20_top20.parquet", E)}
print(json.dumps(out, indent=1))
open("eval/results/q23_window.json", "w").write(json.dumps(out, indent=1))
PY
echo "== done $(date)"
