"""Model registry, release gate and rollback for the rankers (Milestone 2, design: Q15).

A version is a directory data/registry/<version>/ with the three boosters and a manifest
(features, params, training data, evaluation on the frozen week-4 set, scoring latency).
data/registry/current.json points at the serving version and remembers the previous one.

    python training/registry.py register v2 --models data/models/new500k --results eval/results/ranker_new500k.json
    python training/registry.py gate v2          # candidate vs current, no change
    python training/registry.py promote v2       # gate, then move the pointer
    python training/registry.py rollback         # pointer back to the previous version
    python training/registry.py list

Gate (block regressions, not "no improvement"):
  - every target's recall@20 >= current's - 2 standard errors (frozen week-4 set)
  - p99 scoring latency for one request (200 candidates x 3 models) <= budget
  - every feature the model needs exists in the current backfill schema
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import lightgbm as lgb  # noqa: E402
import numpy as np
import polars as pl

REG = Path("data/registry")
CURRENT = REG / "current.json"
TARGETS = ("clicks", "carts", "orders")
SCHEMA = Path("data/backfill/eval.parquet")
BJT = timezone(timedelta(hours=8))


def load_manifest(version: str) -> dict:
    return json.loads((REG / version / "manifest.json").read_text())


def boosters(version: str) -> dict[str, lgb.Booster]:
    return {t: lgb.Booster(model_file=str(REG / version / f"lgbm_{t}.txt")) for t in TARGETS}


def scoring_latency(version: str, n_requests: int = 500) -> dict:
    """Score real 200-candidate requests one at a time, as the gateway would."""
    models = boosters(version)
    feats = models["clicks"].feature_name()
    ev = pl.read_parquet(SCHEMA, columns=["session_id", *feats])
    ids = ev["session_id"].unique(maintain_order=True).head(n_requests).to_list()
    groups = ev.filter(pl.col("session_id").is_in(ids)).partition_by("session_id", maintain_order=True)
    lat = []
    for g in groups:
        x = g.select(feats).to_numpy()
        t0 = time.perf_counter()
        for m in models.values():
            m.predict(x, num_iteration=m.best_iteration or None, num_threads=1)
        lat.append((time.perf_counter() - t0) * 1000)
    lat.sort()
    return {"p50_ms": round(lat[len(lat) // 2], 2), "p99_ms": round(lat[int(0.99 * (len(lat) - 1))], 2),
            "requests": len(lat)}


def register(args) -> None:
    dst = REG / args.version
    if dst.exists():
        sys.exit(f"{args.version} already exists; versions are immutable")
    dst.mkdir(parents=True)
    for t in TARGETS:
        shutil.copy(Path(args.models) / f"lgbm_{t}.txt", dst / f"lgbm_{t}.txt")
    results = json.loads(Path(args.results).read_text())["results"]
    m = lgb.Booster(model_file=str(dst / "lgbm_clicks.txt"))
    manifest = {
        "version": args.version,
        "created_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M"),
        "features": m.feature_name(),
        "params": json.loads(json.dumps(__import__("training.lgbm_ranker", fromlist=["PARAMS"]).PARAMS)),
        "training": {"source": args.models, "note": args.note},
        "eval": {t: {"recall20": results[t]["ranked@20"], "se": results[t]["se"]} for t in TARGETS},
    }
    (dst / "manifest.json").write_text(json.dumps(manifest, indent=1))
    manifest["latency"] = scoring_latency(args.version)
    (dst / "manifest.json").write_text(json.dumps(manifest, indent=1))
    print(f"registered {args.version}: " + ", ".join(f"{t} {manifest['eval'][t]['recall20']}" for t in TARGETS)
          + f"; scoring p99 {manifest['latency']['p99_ms']} ms")


def gate(version: str, budget_ms: float) -> tuple[bool, list[str]]:
    cand = load_manifest(version)
    reasons = []
    schema = set(pl.read_parquet_schema(SCHEMA))
    missing = [f for f in cand["features"] if f not in schema]
    if missing:
        reasons.append(f"features missing from the backfill schema: {missing}")
    if cand["latency"]["p99_ms"] > budget_ms:
        reasons.append(f"scoring p99 {cand['latency']['p99_ms']} ms > budget {budget_ms} ms")
    if CURRENT.exists():
        cur = load_manifest(json.loads(CURRENT.read_text())["version"])
        for t in TARGETS:
            c, b, se = cand["eval"][t]["recall20"], cur["eval"][t]["recall20"], cur["eval"][t]["se"]
            if c < b - 2 * se:
                reasons.append(f"{t} recall@20 {c:.4f} < current {b:.4f} - 2 x se {se:.4f}")
    return not reasons, reasons


def cmd_gate(args) -> None:
    ok, reasons = gate(args.version, args.budget_ms)
    print("PASS" if ok else "BLOCK: " + "; ".join(reasons))
    sys.exit(0 if ok else 1)


def cmd_promote(args) -> None:
    ok, reasons = gate(args.version, args.budget_ms)
    if not ok:
        print(f"BLOCK {args.version}: " + "; ".join(reasons))
        sys.exit(1)
    prev = json.loads(CURRENT.read_text())["version"] if CURRENT.exists() else None
    CURRENT.write_text(json.dumps({"version": args.version, "previous": prev,
                                   "at_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M")}))
    print(f"current: {prev} -> {args.version}")


def cmd_rollback(args) -> None:
    cur = json.loads(CURRENT.read_text())
    if not cur.get("previous"):
        sys.exit("no previous version to roll back to")
    ok, reasons = gate(cur["previous"], float("inf"))  # schema still has to fit
    missing = [r for r in reasons if r.startswith("features missing")]
    if missing:
        sys.exit(f"cannot roll back to {cur['previous']}: {missing[0]}")
    CURRENT.write_text(json.dumps({"version": cur["previous"], "previous": cur["version"],
                                   "at_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M")}))
    print(f"rolled back: {cur['version']} -> {cur['previous']}")


def cmd_list(args) -> None:
    cur = json.loads(CURRENT.read_text())["version"] if CURRENT.exists() else None
    for d in sorted(p for p in REG.iterdir() if p.is_dir()):
        m = load_manifest(d.name)
        mark = "*" if d.name == cur else " "
        print(f"{mark} {d.name:6} {m['created_bjt']}  " + "  ".join(f"{t} {m['eval'][t]['recall20']:.4f}" for t in TARGETS)
              + f"  p99 {m['latency']['p99_ms']} ms  {len(m['features'])} features  {m['training']['note']}")


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("register")
    r.add_argument("version")
    r.add_argument("--models", required=True)
    r.add_argument("--results", required=True)
    r.add_argument("--note", default="")
    for name in ("gate", "promote"):
        p = sub.add_parser(name)
        p.add_argument("version")
        p.add_argument("--budget-ms", type=float, default=10.0)
    sub.add_parser("rollback")
    sub.add_parser("list")
    args = ap.parse_args()
    REG.mkdir(parents=True, exist_ok=True)
    {"register": register, "gate": cmd_gate, "promote": cmd_promote, "rollback": cmd_rollback,
     "list": cmd_list}[args.cmd](args)


if __name__ == "__main__":
    main()
