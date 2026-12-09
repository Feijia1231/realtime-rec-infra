"""Copy the host's db3 (new-format test data: sessions, items, trending, covis) into the
cluster's Redis db0 (design: docs/design-questions.md Q28). DUMP/RESTORE keeps values and TTLs
byte for byte; pipelined in batches.

    python tools/k8s_seed_redis.py            # host localhost:6379 db3 -> localhost:16379 db0
"""

from __future__ import annotations

import argparse
import json
import time

import redis


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default="localhost:6379/3")
    ap.add_argument("--dst", default="localhost:16379/0")
    ap.add_argument("--batch", type=int, default=2000)
    args = ap.parse_args()

    def conn(s: str) -> redis.Redis:
        hp, db = s.split("/")
        h, p = hp.split(":")
        return redis.Redis(host=h, port=int(p), db=int(db))

    src, dst = conn(args.src), conn(args.dst)
    t0 = time.time()
    n = 0
    batch: list[bytes] = []

    def flush() -> None:
        nonlocal n
        p = src.pipeline(transaction=False)
        for k in batch:
            p.dump(k)
            p.pttl(k)
        res = p.execute()
        q = dst.pipeline(transaction=False)
        for i, k in enumerate(batch):
            v, ttl = res[2 * i], res[2 * i + 1]
            if v is None:  # expired between SCAN and DUMP
                continue
            q.restore(k, max(ttl, 0), v, replace=True)
            n += 1
        q.execute()
        batch.clear()

    for k in src.scan_iter(count=args.batch):
        batch.append(k)
        if len(batch) >= args.batch:
            flush()
    if batch:
        flush()
    mem = dst.info("memory")
    print(json.dumps({"keys_copied": n, "src_keys": src.dbsize(), "dst_keys": dst.dbsize(),
                      "dst_used_memory": mem["used_memory_human"], "seconds": round(time.time() - t0)}))


if __name__ == "__main__":
    main()
