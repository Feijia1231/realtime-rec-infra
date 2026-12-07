#!/usr/bin/env bash
# End-to-end check of the generative channel in front of the ranker (design: Q20).
# Prerequisite (done 12/7): data/semantic_ids_w12, data/gen_w12, and the weeks 1-2 model
# training into data/models/gen_w12 (this script waits for it).
#   baseline  today's backfill and ranker
#   A         + generative click candidates (q = 100), no gen_rank feature
#   B         + generative click candidates (q = 100) + gen_rank
# Train split: weeks 1-2 model and semantic ids; eval split: weeks 1-3 (step_036700).
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
while pgrep -f "gen_model.py --data data/gen_w12" >/dev/null; do sleep 30; done
CKPT=$(ls data/models/gen_w12/step_*.pt | sort | tail -1)
echo "== weeks 1-2 model: $CKPT  $(date)"
cat data/models/gen_w12/report.json

echo "== sanity: weeks 1-2 model on 5k week-4 sessions (not used on week 4 in the arms)  $(date)"
$PY eval/gen_recall.py --ckpt "$CKPT" --sid data/semantic_ids_w12/sid.parquet --limit 5000 \
    --out eval/results/gen_w12_5000.json | grep -E "gen_alone|gen_seconds"

echo "== backfill train (weeks 1-2 generative)  $(date)"
$PY offline/backfill.py --split train --gen-ckpt "$CKPT" --gen-sid data/semantic_ids_w12/sid.parquet --tag _gen | grep -v "^  "
echo "== backfill eval (weeks 1-3 generative)  $(date)"
$PY offline/backfill.py --split eval --gen-ckpt data/models/gen/step_036700.pt --gen-sid data/semantic_ids/sid.parquet --tag _gen | grep -v "^  "

echo "== rankers  $(date)"
$PY training/lgbm_ranker.py --tag _base | grep -E "ceiling|top features|total"
$PY training/lgbm_ranker.py --data-tag _gen --drop gen_rank --tag _genA | grep -E "ceiling|top features|total"
$PY training/lgbm_ranker.py --data-tag _gen --tag _genB | grep -E "ceiling|top features|total"

echo "== paired comparisons  $(date)"
$PY - <<'PYEOF'
import json
from eval.compare_arms import compare
r = "eval/results/ranker{}_top20.parquet"
out = {"A_vs_base": compare(r.format("_base"), r.format("_genA")),
       "B_vs_A": compare(r.format("_genA"), r.format("_genB")),
       "B_vs_base": compare(r.format("_base"), r.format("_genB"))}
open("eval/results/e2e_gen.json", "w").write(json.dumps(out, indent=1))
print(json.dumps(out, indent=1))
PYEOF
echo "== done  $(date)"
