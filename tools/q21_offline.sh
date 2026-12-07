#!/usr/bin/env bash
# Q21 offline measurements: a one-step-stale generative list, and beam 32 / 64 (q = beam).
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
W12=data/models/gen_w12/step_026239.pt; W12SID=data/semantic_ids_w12/sid.parquet
W13=data/models/gen/step_036700.pt; W13SID=data/semantic_ids/sid.parquet
R="grep -E ceiling|total"

echo "== stale: eval list from history minus the last event, ranker B unchanged  $(date)"
$PY offline/backfill.py --split eval --gen-ckpt $W13 --gen-sid $W13SID --gen-stale 1 --tag _genstale | grep -v "^  "
$PY training/lgbm_ranker.py --data-tag _gen --eval-tag _genstale --tag _genBstale | grep -E "ceiling|total"

for B in 64 32; do
  echo "== beam $B, q = $B  $(date)"
  $PY offline/backfill.py --split train --gen-ckpt $W12 --gen-sid $W12SID --gen-beam $B --gen-quota $B --tag _genb$B | grep -v "^  "
  $PY offline/backfill.py --split eval --gen-ckpt $W13 --gen-sid $W13SID --gen-beam $B --gen-quota $B --tag _genb$B | grep -v "^  "
  $PY training/lgbm_ranker.py --data-tag _genb$B --tag _genBb$B | grep -E "ceiling|total"
done

echo "== throughput by beam (GPU otherwise idle)  $(date)"
for B in 32 64 128; do
  $PY serving/genrec/bench.py --ckpt $W13 --beam $B --throughput-only --out eval/results/gen_throughput_beam$B.json | grep throughput
done

echo "== paired comparisons  $(date)"
$PY - <<'PYEOF'
import json
from eval.compare_arms import compare
r = "eval/results/ranker{}_top20.parquet"
out = {"stale_vs_B": compare(r.format("_genB"), r.format("_genBstale")),
       "beam64_vs_B": compare(r.format("_genB"), r.format("_genBb64")),
       "beam32_vs_B": compare(r.format("_genB"), r.format("_genBb32")),
       "beam32_vs_base": compare(r.format("_base"), r.format("_genBb32"))}
open("eval/results/q21_offline.json", "w").write(json.dumps(out, indent=1))
print(json.dumps({k: {t: (v[t].get("diff"), v[t].get("z")) for t in v} for k, v in out.items()}, indent=1))
PYEOF
echo "== done  $(date)"
