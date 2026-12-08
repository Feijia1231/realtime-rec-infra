"""Check that features in Redis equal a batch recomputation over the same events.

The streaming job and this check share `session_features.update()`, so any
difference means events were lost, double counted, or written out of order.

    python tools/parity_check.py --events 2000000 --redis-db 2
Exit code 0 if everything matches.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import polars as pl
import redis

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming.features import session_features as sf  # noqa: E402

HOUR_MS = 3_600_000


def check(events: int, redis_db: int, parquet: Path) -> dict:
    df = pl.scan_parquet(parquet).head(events).collect()
    r = redis.Redis(db=redis_db)  # bytes: ev is binary (Q23)

    # sessions
    expected = {}
    for (sid,), g in df.sort("seq").group_by("session_id", maintain_order=True):
        feats, _ = sf.update(sf.SessionState(), list(zip(g["seq"], g["ts"], g["aid"], g["type"])))
        expected[sid] = feats
    sids = list(expected)
    got = []
    for i in range(0, len(sids), 10_000):
        pipe = r.pipeline(transaction=False)
        for s in sids[i:i + 10_000]:
            pipe.hgetall(f"sess:{s}")
        got += pipe.execute()
    sess_bad = []
    for s, g in zip(sids, got):
        for k, v in expected[s].items():
            if k == "last_aids":
                continue  # not written since Q23: the gateway takes it from ev
            gv = g.get(k.encode())
            if k == "ev":  # packed bytes (Q23): exact
                ok = gv == v
            else:
                gv = None if gv is None else gv.decode()
                ok = gv is not None and (str(v) == gv or (isinstance(v, float) and abs(float(gv) - v) < 1e-6))
            if not ok:
                sess_bad.append((s, k, v, gv))
                break

    # items: latest 1-hour window per aid
    latest = (
        df.with_columns(win_end=(pl.col("ts") // HOUR_MS + 1) * HOUR_MS)
        .group_by("aid", "win_end")
        .agg(n=pl.len(), clicks=(pl.col("type") == 0).sum(),
             carts=(pl.col("type") == 1).sum(), orders=(pl.col("type") == 2).sum())
        .sort("win_end").group_by("aid").last()
    )
    rows = latest.rows(named=True)
    got = []
    for i in range(0, len(rows), 10_000):
        pipe = r.pipeline(transaction=False)
        for row in rows[i:i + 10_000]:
            pipe.hmget(f"item:{row['aid']}", "win_end", "n", "clicks_1h", "carts_1h", "orders_1h")
        got += [[None if x is None else x.decode() for x in g] for g in pipe.execute()]
    item_bad = [
        (row, g) for row, g in zip(rows, got)
        if [str(row[k]) for k in ("win_end", "n", "clicks", "carts", "orders")] != g
    ]
    return {"sessions": len(sids), "sessions_bad": len(sess_bad), "sess_examples": sess_bad[:3],
            "items": len(rows), "items_bad": len(item_bad), "item_examples": item_bad[:3]}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", type=int, required=True, help="the first N events of the Parquet file")
    ap.add_argument("--redis-db", type=int, default=0)
    ap.add_argument("--input", type=Path, default=Path("data/parquet/train_events.parquet"))
    args = ap.parse_args()
    res = check(args.events, args.redis_db, args.input)
    print(f"sessions checked {res['sessions']:,}, mismatched {res['sessions_bad']}; "
          f"items checked {res['items']:,}, mismatched {res['items_bad']}")
    for ex in res["sess_examples"] + res["item_examples"]:
        print("  example:", ex)
    sys.exit(0 if res["sessions_bad"] == 0 and res["items_bad"] == 0 else 1)


if __name__ == "__main__":
    main()
