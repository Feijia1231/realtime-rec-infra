"""Save the item vectors the semantic ids are built from (design: Q16; used by MMR, Q32).

Same steps as offline/semantic_ids.py step 1 (weeks 1-3 co-visitation, spectral embedding, rows
L2-normalised); items without co-visitation neighbours get no vector.

    python offline/item_embedding.py
Output: data/semantic_ids/emb.npz (aid: int32 [n], x: float32 [n, dim]).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from offline.semantic_ids import covis_matrix, popularity, randomized_svd  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", default="data/parquet/train_events.parquet")
    ap.add_argument("--covis", default="data/covis/covis_top20.parquet")
    ap.add_argument("--dim", type=int, default=64)
    ap.add_argument("--out", default="data/semantic_ids/emb.npz")
    args = ap.parse_args()
    t0 = time.time()
    aids = popularity(args.events).sort("aid")["aid"].to_numpy()
    m = covis_matrix(args.covis, aids)
    has_nb = np.diff(m.indptr) > 0
    u, s = randomized_svd(m, args.dim)
    x = (u[has_nb] * s).astype(np.float32)
    x /= np.maximum(np.linalg.norm(x, axis=1, keepdims=True), 1e-12)
    np.savez(args.out, aid=aids[has_nb].astype(np.int32), x=x)
    print(f"{x.shape} vectors, {(~has_nb).sum():,} items without one ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
