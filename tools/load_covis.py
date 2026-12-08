"""Co-visitation table -> Redis for the gateway (design: docs/design-questions.md Q22).

One key per item: covis:{version}:{aid} = its neighbours, best first, packed little-endian
(int32 neighbour aid, uint32 count) x up to 20. The gateway MGETs the session's recent aids.

Switching tables:
    1. write the new version under its own keys (the old one keeps serving)
    2. check a sample of keys against the Parquet table
    3. flip the pointer: covis:previous = old current, covis:current = new (one MULTI)
    4. delete the version that was previous before this load (keep current + one to roll back to)
    python tools/load_covis.py load --version 20261208 [--redis-db 0]
    python tools/load_covis.py rollback            # current <-> previous
    python tools/load_covis.py measure --sample 100000 --redis-db 7
        bytes per key in Redis for three value formats, on a scratch db (flushed)
"""

from __future__ import annotations

import argparse
import json
import random
import struct
import time

import polars as pl
import redis

BY = "n"  # the score the evaluation uses (Q10)


def neighbours(path: str, limit: int = 0) -> pl.DataFrame:
    """aid -> nb, n lists, best first (ties: smaller neighbour first, so the order is fixed)."""
    lf = pl.scan_parquet(path).filter(pl.col("by") == BY).select("aid", "nb", pl.col(BY).alias("s"))
    if limit:
        keep = lf.select("aid").unique().sort("aid").head(limit).collect()["aid"]
        lf = lf.filter(pl.col("aid").is_in(keep.implode()))
    return (lf.sort(["aid", "s", "nb"], descending=[False, True, False])
            .group_by("aid", maintain_order=True).agg("nb", "s").collect())


def pack(nbs: list[int], scores: list[int]) -> bytes:
    return b"".join(struct.pack("<iI", b, s) for b, s in zip(nbs, scores))


def unpack(v: bytes) -> tuple[list[int], list[int]]:
    pairs = [struct.unpack_from("<iI", v, i) for i in range(0, len(v), 8)]
    return [p[0] for p in pairs], [p[1] for p in pairs]


def write(r: redis.Redis, prefix: str, t: pl.DataFrame, fmt: str = "bin", chunk: int = 10_000) -> None:
    pipe = r.pipeline(transaction=False)
    for i, (aid, nbs, scores) in enumerate(t.iter_rows()):
        key = f"{prefix}{aid}"
        if fmt == "bin":
            pipe.set(key, pack(nbs, scores))
        elif fmt == "text":
            pipe.set(key, ",".join(f"{b}:{s}" for b, s in zip(nbs, scores)))
        elif fmt == "hash":
            pipe.hset(key, mapping={str(b): s for b, s in zip(nbs, scores)})
        if (i + 1) % chunk == 0:
            pipe.execute()
    pipe.execute()


def used(r: redis.Redis) -> int:
    return int(r.info("memory")["used_memory"])


def measure(args) -> None:
    r = redis.Redis(db=args.redis_db)
    t = neighbours(args.covis, args.sample)
    out = {"keys": t.height, "neighbours": int(t["nb"].list.len().sum())}
    for fmt in ("bin", "text", "hash"):
        r.flushdb()
        before = used(r)
        write(r, f"covis:m:{fmt}:", t, fmt)
        out[fmt] = {"bytes_per_key": round((used(r) - before) / t.height, 1)}
        # parse time on the client, per key (Python, so only the relative order is meaningful for Go)
        keys = [f"covis:m:{fmt}:{a}" for a in t["aid"].head(20_000)]
        t0 = time.perf_counter()
        if fmt == "hash":
            pipe = r.pipeline(transaction=False)
            for k in keys:
                pipe.hgetall(k)
            got = pipe.execute()
        else:
            got = r.mget(keys)
        t1 = time.perf_counter()
        out[fmt]["fetch_us_per_key"] = round(1e6 * (t1 - t0) / len(keys), 2)
        r.flushdb()
    full = 1_820_491
    for fmt in ("bin", "text", "hash"):
        out[fmt]["full_table_gb_estimate"] = round(out[fmt]["bytes_per_key"] * full / 1e9, 2)
    print(json.dumps(out, indent=1))
    with open("eval/results/covis_redis_formats.json", "w") as f:
        json.dump(out, f, indent=1)


def check(r: redis.Redis, prefix: str, t: pl.DataFrame, n: int = 2000) -> int:
    rows = random.Random(0).sample(range(t.height), min(n, t.height))
    sub = t[rows]
    got = r.mget([f"{prefix}{a}" for a in sub["aid"]])
    bad = sum(1 for (_, nbs, sc), v in zip(sub.iter_rows(), got) if v is None or unpack(v) != (list(nbs), list(sc)))
    return bad


def load(args) -> None:
    r = redis.Redis(db=args.redis_db)
    t0 = time.time()
    t = neighbours(args.covis)
    prefix = f"covis:{args.version}:"
    before = used(r)
    write(r, prefix, t)
    t1 = time.time()
    grown = used(r) - before
    bad = check(r, prefix, t)
    if bad:
        raise SystemExit(f"{bad} sampled keys differ from the table: pointer not flipped")
    old_cur, old_prev = (x.decode() if x else None for x in r.mget("covis:current", "covis:previous"))
    pipe = r.pipeline(transaction=True)
    if old_cur and old_cur != args.version:
        pipe.set("covis:previous", old_cur)
    pipe.set("covis:current", args.version)
    pipe.execute()
    deleted = 0
    if old_prev and old_prev not in (args.version, old_cur):
        for batch in r.scan_iter(match=f"covis:{old_prev}:*", count=10_000):
            r.unlink(batch)
            deleted += 1
    out = {"version": args.version, "keys": t.height, "neighbours": int(t["nb"].list.len().sum()),
           "write_seconds": round(t1 - t0), "redis_bytes_grown": grown,
           "bytes_per_key": round(grown / t.height, 1), "sample_mismatches": bad,
           "previous": old_cur, "deleted_version": old_prev if deleted else None, "deleted_keys": deleted}
    print(json.dumps(out, indent=1))
    with open(f"eval/results/covis_load_{args.version}.json", "w") as f:
        json.dump(out, f, indent=1)


def rollback(args) -> None:
    r = redis.Redis(db=args.redis_db)
    cur, prev = (x.decode() if x else None for x in r.mget("covis:current", "covis:previous"))
    if not prev:
        raise SystemExit("no previous version to roll back to")
    pipe = r.pipeline(transaction=True)
    pipe.set("covis:current", prev)
    pipe.set("covis:previous", cur)
    pipe.execute()
    print(f"covis:current {cur} -> {prev}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=("load", "rollback", "measure"))
    ap.add_argument("--covis", default="data/covis/covis_top20.parquet")
    ap.add_argument("--version", default="")
    ap.add_argument("--redis-db", type=int, default=0)
    ap.add_argument("--sample", type=int, default=100_000)
    args = ap.parse_args()
    if args.mode == "load" and not args.version:
        ap.error("load needs --version")
    {"load": load, "rollback": rollback, "measure": measure}[args.mode](args)


if __name__ == "__main__":
    main()
