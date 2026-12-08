#!/bin/bash
# Q23: backfill with the 100-event history and the 7-day idle reset, retrain, compare.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
$PY offline/backfill.py --split train --tag _h100 | grep -v "^  "
$PY offline/backfill.py --split eval --tag _h100 | grep -v "^  "
$PY offline/backfill.py --split train --gen-ckpt data/models/gen_w12/step_026239.pt --gen-sid data/semantic_ids_w12/sid.parquet \
    --gen-cache data/backfill/gencache_train.parquet --tag _gen_h100 | grep -v "^  "
$PY offline/backfill.py --split eval --gen-ckpt data/models/gen/step_036700.pt --gen-sid data/semantic_ids/sid.parquet \
    --gen-cache data/backfill/gencache_eval.parquet --tag _gen_h100 | grep -v "^  "
$PY training/lgbm_ranker.py --data-tag _h100 --tag _baseh100 | grep -E "ceiling|total"
$PY training/lgbm_ranker.py --data-tag _gen_h100 --tag _genBh100 | grep -E "ceiling|total"
$PY - <<'PY'
import json
from eval.compare_arms import compare
out = {"baseh100_vs_base": compare("eval/results/ranker_base_top20.parquet", "eval/results/ranker_baseh100_top20.parquet"),
       "genBh100_vs_genB": compare("eval/results/ranker_genB_top20.parquet", "eval/results/ranker_genBh100_top20.parquet"),
       "genBh100_vs_baseh100": compare("eval/results/ranker_baseh100_top20.parquet", "eval/results/ranker_genBh100_top20.parquet")}
print(json.dumps(out, indent=1, default=float))
open("eval/results/q23_hist100.json", "w").write(json.dumps(out, indent=1, default=float))
PY
echo "== done $(date)"
