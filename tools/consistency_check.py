"""Online/offline consistency check (Milestone 2, design: docs/design-questions.md Q15).

1. Own topic, Redis db 3 and checkpoint dir; replay the first N events; stream them with
   the real Spark job, so Redis stands exactly at event N.
2. Sample sessions from those events; request time = each session's last replayed event.
3. Ask the real gateway (pointed at db 3) for each (session, time) and record what it used.
4. Recompute the same features offline with the backfill's code on the same N events.
5. Compare field by field: counts exact, mean gap within 0.001, lists equal in content and
   order, calendar features exact. Any mismatch fails the check.

    python tools/consistency_check.py [--events 2000000] [--sessions 2000]
Writes logs/consistency_report.json.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools"))
from failure_drill import fresh, replay, start_job  # noqa: E402

from offline.backfill import BERLIN, HOUR_MS  # noqa: E402
from streaming.features import session_features as sf  # noqa: E402
from streaming.features.item_features import CART_WEIGHT, ORDER_WEIGHT  # noqa: E402

DB = 3
GW = ROOT / "serving" / "gateway"
SCRATCH = ROOT / "logs" / "consistency"
COUNT_FIELDS = ("clicks_30m", "carts_30m", "orders_30m", "distinct_aids_30m")


def offline_trending(events: pl.DataFrame, windows: set[int], n: int = 200) -> dict[int, list[int]]:
    score = ((pl.col("type") == 0).sum() + CART_WEIGHT * (pl.col("type") == 1).sum()
             + ORDER_WEIGHT * (pl.col("type") == 2).sum())
    top = (events.lazy().with_columns(((pl.col("ts") // HOUR_MS + 1) * HOUR_MS).alias("win_end"))
           .filter(pl.col("win_end").is_in(list(windows)))
           .group_by("win_end", "aid").agg(score.alias("score"))
           .with_columns(pl.col("aid").cast(pl.Utf8).alias("member"))  # Redis tie order
           .sort(["win_end", "score", "member"], descending=[False, True, True])
           .group_by("win_end", maintain_order=True).head(n)
           .group_by("win_end", maintain_order=True).agg("aid", "score").collect())
    return {w: (a, s) for w, a, s in top.iter_rows()}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=2_000_000)
    ap.add_argument("--sessions", type=int, default=2000)
    ap.add_argument("--skip-stream", action="store_true", help="reuse Redis db 3 from a previous run")
    args = ap.parse_args()
    SCRATCH.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    # 1. stream the first N events into Redis db 3 with the real job
    if not args.skip_stream:
        topic, ckpt = fresh("CC", DB)
        replay(topic, 0, args.events)
        job = start_job(topic, DB, ckpt, "CC", SCRATCH / "job.log")
        if job.wait() != 0:
            sys.exit("streaming job failed, see logs/consistency/job.log")
        print(f"streamed {args.events:,} events into Redis db {DB}, {time.perf_counter() - t0:.0f}s", flush=True)

    # 2. the same events offline (the replayer sends the file's first N rows in order)
    events = pl.read_parquet("data/parquet/train_events.parquet", n_rows=args.events)
    per = (events.sort("session_id", "seq").group_by("session_id", maintain_order=True)
           .agg("seq", "aid", "ts", "type"))
    rng = np.random.default_rng(11)
    pick = set(rng.choice(per["session_id"].to_numpy(), size=args.sessions, replace=False).tolist())
    sessions = [r for r in per.iter_rows() if r[0] in pick]
    req = SCRATCH / "requests.txt"
    req.write_text("".join(f"{sid} {ts[-1]}\n" for sid, _, _, ts, _ in sessions))

    # 3. the real gateway on db 3
    gw = subprocess.Popen(["go", "run", ".", "-redis-db", str(DB), "-addr", ":50052", "-metrics-addr", ":9103"],
                          cwd=GW, stdout=(SCRATCH / "gateway.log").open("w"), stderr=subprocess.STDOUT)
    try:
        time.sleep(8)  # build + 64 warm connections
        subprocess.run(["go", "run", "./cmd/dump", "-addr", "localhost:50052", "-in", str(req),
                        "-out", str(SCRATCH / "responses.jsonl")], cwd=GW, check=True)
    finally:
        gw.terminate()
        gw.wait()
    online = {}
    for line in (SCRATCH / "responses.jsonl").read_text().splitlines():
        d = json.loads(line)
        online[d["session_id"]] = d["response"]

    # 4. offline recomputation and 5. comparison
    windows = {ts[-1] // HOUR_MS * HOUR_MS for _, _, _, ts, _ in sessions}
    trend = offline_trending(events, windows)
    mism: dict[str, list] = {}

    def bad(field, sid, on, off):
        mism.setdefault(field, []).append({"session_id": sid, "online": on, "offline": off})

    degraded = 0
    redis_failures: list[dict] = []
    for sid, seq, aid, ts, typ in sessions:
        r = online[sid]
        now = ts[-1]
        win = now // HOUR_MS * HOUR_MS
        off_tr = trend.get(win, ([], []))[0]
        reasons = r["degraded_reasons"]
        if any(x.endswith(("_timeout", "_error", "_breaker_open")) for x in reasons):
            redis_failures.append({"session_id": sid, "reasons": reasons})  # availability, not consistency
            continue
        if r["degraded"]:
            degraded += 1
            # first replayed hour: no list in Redis and none offline; the gateway serves its in-memory
            # fallback by design, so only the window itself is compared
            if reasons != ["trending_missing"] or off_tr:
                bad("degraded", sid, reasons, [])
        feats, _ = sf.update(sf.SessionState(), list(zip(seq, ts, aid, typ)))
        s = r["session"]
        if not s["found"]:
            bad("found", sid, False, True)
            continue
        for f in COUNT_FIELDS:
            if int(s[f]) != feats[f]:
                bad(f, sid, s[f], feats[f])
        if abs(float(s["mean_gap_s_30m"]) - feats["mean_gap_s_30m"]) > 1e-3:
            bad("mean_gap_s_30m", sid, s["mean_gap_s_30m"], feats["mean_gap_s_30m"])
        if int(s["last_ts"]) != feats["last_ts"]:
            bad("last_ts", sid, s["last_ts"], feats["last_ts"])
        off_aids = [int(x) for x in feats["last_aids"].split(",")]
        if [int(x) for x in s["last_aids"]] != off_aids:
            bad("last_aids", sid, s["last_aids"], off_aids)
        local = __import__("datetime").datetime.fromtimestamp(now / 1000, tz=BERLIN)
        if r["context"]["hour"] != local.hour or r["context"]["weekday"] != local.isoweekday() % 7:
            bad("context", sid, r["context"], {"hour": local.hour, "weekday": local.isoweekday() % 7})
        on_tr = [int(c["aid"]) for c in r["candidates"] if "SOURCE_TRENDING" in c["sources"]]
        if int(r["trending_win_end"]) != win and off_tr:
            bad("trending_window", sid, r["trending_win_end"], win)
        # trending order among the candidates that are not recent aids
        off_tr_rest = [a for a in off_tr if a not in set(off_aids)]
        on_tr_rest = [a for a in on_tr if a not in set(off_aids)]
        # the response holds k=200 candidates, recent aids first, so only a prefix of trending fits
        if "trending_missing" not in reasons and on_tr_rest != off_tr_rest[:len(on_tr_rest)]:
            bad("trending_list", sid, on_tr_rest[:10], off_tr_rest[:10])

    report = {"events": args.events, "sessions": len(sessions), "degraded": degraded,
              "compared_trending": sum(1 for *_, ts, _ in sessions if trend.get(ts[-1] // HOUR_MS * HOUR_MS)),
              "redis_failures": len(redis_failures), "redis_failure_examples": redis_failures[:3],
              "mismatches": {f: len(v) for f, v in mism.items()},
              "examples": {f: v[:3] for f, v in mism.items()},
              "seconds": round(time.perf_counter() - t0)}
    Path("logs/consistency_report.json").write_text(json.dumps(report, indent=1, default=str))
    print(json.dumps({k: report[k] for k in ("events", "sessions", "redis_failures", "degraded", "compared_trending",
                                             "mismatches", "seconds")}))
    sys.exit(1 if mism else 0)


if __name__ == "__main__":
    main()
