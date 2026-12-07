"""Measure the generative engine on replayed session traffic (design: Q18, Q4).

Every week-4 event of a sample of sessions is one request ("what next?"), in real time
order, with the session's history up to and including that event. Four measurements:
    1. prefill saved: tokens prefilled with the per-session cache vs without it
    2. latency, one request at a time, cache on vs cache off (capacity 0: every request
       prefills its whole history); p50 / p99 by kind (hit, miss, block jump)
    3. decode: shared prefix (serving) vs prefix copied per beam (offline evaluator)
    4. throughput with the dynamic batcher: all requests submitted at once (saturation),
       for several max_batch values; requests/s and what callers waited
All on this Mac (MPS), nothing else running on the GPU.

    python serving/genrec/bench.py --ckpt data/models/gen/step_036700.pt [--requests 3000]
Output: eval/results/gen_serving_bench.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import polars as pl
import torch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from eval.build_eval_set import WEEK4_START_MS  # noqa: E402
from eval.gen_recall import Trie, decode, history_tokens  # noqa: E402
from serving.genrec.batcher import DynamicBatcher  # noqa: E402
from serving.genrec.engine import GenEngine, SessionCache, beam_decode  # noqa: E402
from training.gen_model import GenRec  # noqa: E402


def replay_requests(events_path: str, n_requests: int, share: int) -> list[tuple[int, list[int], list[int], int]]:
    """(session_id, history aids, history types, ts) per week-4 event, in time order."""
    ev = (pl.scan_parquet(events_path)
          .filter(pl.col("session_id").hash(seed=11) % 1000 < share)
          .filter(pl.col("ts").max().over("session_id") >= WEEK4_START_MS)
          .sort(["ts", "session_id", "seq"]).collect())
    hist: dict[int, tuple[list[int], list[int]]] = defaultdict(lambda: ([], []))
    reqs = []
    for sid, aid, ts, typ in ev.select("session_id", "aid", "ts", "type").iter_rows():
        a, t = hist[sid]
        a.append(aid)
        t.append(typ)
        if ts >= WEEK4_START_MS:
            reqs.append((sid, list(a), list(t), ts))
            if len(reqs) == n_requests:
                break
    return reqs


def pct(xs: list[float]) -> dict:
    return {"n": len(xs), "p50": round(float(np.percentile(xs, 50)), 2),
            "p99": round(float(np.percentile(xs, 99)), 2)} if xs else {"n": 0}


def sync(device: str) -> None:
    if device == "mps":
        torch.mps.synchronize()


def sequential(model, trie, reqs, beam, capacity, device) -> dict:
    cache = SessionCache(model, trie, capacity=capacity)
    by_kind: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for sid, aids, types, ts in reqs:
        before = dict(cache.stats)
        t0 = time.perf_counter()
        e = cache.update(sid, aids, types, ts)
        sync(device)
        t1 = time.perf_counter()
        if e is not None:
            beam_decode(model, trie, e.kv, beam)  # returns host lists: waits for the GPU
        t2 = time.perf_counter()
        kind = next((k for k in ("hit", "miss", "jump", "no_history") if cache.stats[k] > before.get(k, 0)), "?")
        for name, v in (("prefill_ms", 1000 * (t1 - t0)), ("decode_ms", 1000 * (t2 - t1)), ("total_ms", 1000 * (t2 - t0))):
            by_kind[kind][name].append(v)
            by_kind["all"][name].append(v)
    st = cache.stats
    return {"kinds": {k: {n: pct(v) for n, v in d.items()} for k, d in by_kind.items()},
            "tokens_prefilled": st["tokens_prefilled"], "tokens_without_cache": st["tokens_without_cache"],
            "prefill_saved": round(1 - st["tokens_prefilled"] / max(1, st["tokens_without_cache"]), 4),
            "counts": {k: st[k] for k in ("hit", "miss", "jump", "no_history", "evicted_lru", "expired_ttl")}}


def decode_compare(model, trie, reqs, beam, device, n=200) -> dict:
    shared, copied = [], []
    for _, aids, types, _ in reqs[:n]:
        toks = history_tokens(aids, types, trie.codes)
        if not toks:
            continue
        hist = torch.tensor([toks], device=device)
        _, kv = model(hist)
        sync(device)
        t0 = time.perf_counter()
        beam_decode(model, trie, kv, beam)
        t1 = time.perf_counter()
        decode(model, trie, hist, beam)  # includes its own prefill: subtract one measured prefill
        t2 = time.perf_counter()
        model(hist)
        sync(device)
        t3 = time.perf_counter()
        shared.append(1000 * (t1 - t0))
        copied.append(1000 * ((t2 - t1) - (t3 - t2)))
    return {"shared_prefix_ms": pct(shared), "copied_prefix_ms": pct(copied)}


def throughput(model, trie, reqs, beam, max_batch, max_wait_ms) -> dict:
    eng = GenEngine(model, trie, beam=beam)
    b = DynamicBatcher(eng, max_batch=max_batch, max_wait_ms=max_wait_ms)
    t0 = time.perf_counter()
    futs = [b.submit(*r) for r in reqs]
    res = [f.result() for f in futs]
    wall = time.perf_counter() - t0
    b.close()
    return {"max_batch": max_batch, "max_wait_ms": max_wait_ms, "requests": len(reqs),
            "req_per_s": round(len(reqs) / wall, 1), "mean_batch": round(float(np.mean(b.batch_sizes)), 2),
            "waited_ms": pct([r["queue_and_run_ms"] for r in res])}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ckpt", required=True)
    ap.add_argument("--events", default="data/parquet/train_events.parquet")
    ap.add_argument("--sid", default="data/semantic_ids/sid.parquet")
    ap.add_argument("--requests", type=int, default=3000)
    ap.add_argument("--share", type=int, default=5, help="sessions sampled per 1000")
    ap.add_argument("--beam", type=int, default=128)
    ap.add_argument("--out", default="eval/results/gen_serving_bench.json")
    ap.add_argument("--throughput-only", action="store_true", help="skip the cache and decode measurements")
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    args = ap.parse_args()

    ck = torch.load(args.ckpt, map_location="cpu")
    model = GenRec(ck["args"]["d"], ck["args"]["layers"])
    model.load_state_dict(ck["model"])
    model.to(args.device).eval()
    trie = Trie(args.sid, args.device)
    reqs = replay_requests(args.events, args.requests, args.share)
    print(f"{len(reqs)} requests from {len({r[0] for r in reqs})} sessions", flush=True)
    for r in reqs[:20]:  # warm up kernels (not measured)
        GenEngine(model, trie, beam=args.beam).recommend(*r)

    out = {"ckpt": args.ckpt, "device": args.device, "beam": args.beam, "requests": len(reqs),
           "sessions": len({r[0] for r in reqs}),
           "history_events_p50_p99": [int(np.percentile([len(r[1]) for r in reqs], q)) for q in (50, 99)]}
    if not args.throughput_only:
        out["cache_on"] = sequential(model, trie, reqs, args.beam, 10_000, args.device)
        print("cache on", json.dumps(out["cache_on"]["kinds"]["all"]), "saved", out["cache_on"]["prefill_saved"], flush=True)
        out["cache_off"] = sequential(model, trie, reqs, args.beam, 0, args.device)
        print("cache off", json.dumps(out["cache_off"]["kinds"]["all"]), flush=True)
        out["decode"] = decode_compare(model, trie, reqs, args.beam, args.device)
        print("decode", json.dumps(out["decode"]), flush=True)
    out["throughput"] = [throughput(model, trie, reqs, args.beam, mb, 2.0) for mb in (1, 4, 16, 32)]
    for t in out["throughput"]:
        print("throughput", json.dumps(t), flush=True)
    Path(args.out).write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
