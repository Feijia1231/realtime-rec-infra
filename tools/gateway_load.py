"""Gateway load test with the full online chain (design: docs/design-questions.md Q26).

Redis db 3 as tools/consistency_check.py left it (2M events streamed with the current Spark
job: 100-event history, two item windows; co-visitation table loaded). For a sample of
sessions, half get a generative list (version = their last seq, so it is used: arm B models),
half none (baseline models). Every request asks "now" = just after the replay's last event,
so no session is from the future and every item read hits the last closed hour.

Runs: closed loop (cmd/client), c = 1 / 4 / 16 / 64 requests in flight, with ranking and
with ranking switched off (-rank-base ""), so its cost shows. Server-side stage latencies
come from the gateway's Prometheus histograms (bucket upper bounds, factor-2 resolution).

    python tools/gateway_load.py
Output: eval/results/gateway_load.json
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np
import polars as pl
import redis

ROOT = Path(__file__).resolve().parents[1]
GW = ROOT / "serving" / "gateway"
SCRATCH = ROOT / "logs" / "gateway_load"
DB, PORT, METRICS = 3, 50053, 9104
EVENTS = 2_000_000


def scrape() -> dict[tuple[str, str], float]:
    """Cumulative histogram buckets and counters from /metrics."""
    text = urllib.request.urlopen(f"http://127.0.0.1:{METRICS}/metrics").read().decode()
    out = {}
    for line in text.splitlines():
        if line.startswith(("gateway_stage_seconds_bucket", "gateway_request_seconds_bucket",
                            "gateway_rank_requests_total", "gateway_degraded_total", "gateway_gen_requests_total")):
            name, val = line.rsplit(" ", 1)
            out[(name, "")] = float(val)
    return out


def quantiles(before: dict, after: dict, metric: str, label: str = "") -> dict:
    """p50 / p99 as the upper bound of the bucket holding them, from the delta of one run."""
    rows = []
    for (name, _), v in after.items():
        if not name.startswith(metric + "_bucket") or (label and label not in name):
            continue
        le = re.search(r'le="([^"]+)"', name).group(1)
        rows.append((float("inf") if le == "+Inf" else float(le), v - before.get((name, ""), 0.0)))
    rows.sort()
    if not rows or rows[-1][1] == 0:
        return {}
    total = rows[-1][1]
    q = lambda p: next(le for le, c in rows if c >= p * total)  # noqa: E731
    return {"n": int(total), "p50_le_ms": round(q(0.5) * 1000, 3), "p99_le_ms": round(q(0.99) * 1000, 3)}


def counters(before: dict, after: dict, prefix: str) -> dict:
    return {re.search(r"\{(.*)\}", n).group(1): int(v - before.get((n, ""), 0))
            for (n, _), v in after.items() if n.startswith(prefix) and v - before.get((n, ""), 0) > 0}


def start_gateway(rank: bool) -> subprocess.Popen:
    args = [str(SCRATCH / "gateway"), "-redis-db", str(DB), "-addr", f":{PORT}", "-metrics-addr", f":{METRICS}",
            "-k", "200"]
    if not rank:
        args += ["-rank-base", ""]
    p = subprocess.Popen(args, cwd=GW, stdout=(SCRATCH / f"gateway_rank{int(rank)}.log").open("w"),
                         stderr=subprocess.STDOUT)
    time.sleep(3)
    return p


def client(c: int, n: int, ts_rfc: str) -> dict:
    r = subprocess.run(["go", "run", "./cmd/client", "-addr", f"127.0.0.1:{PORT}", "-sessions",
                        str(SCRATCH / "sessions.txt"), "-ts", ts_rfc, "-k", "200", "-n", str(n), "-c", str(c)],
                       cwd=GW, check=True, capture_output=True, text=True)
    line = r.stdout.strip().splitlines()[-1]
    return dict(kv.split("=", 1) for kv in line.split() if "=" in kv)


def main() -> None:
    SCRATCH.mkdir(parents=True, exist_ok=True)
    subprocess.run(["go", "build", "-o", str(SCRATCH / "gateway"), "."], cwd=GW, check=True)
    ev = pl.read_parquet(ROOT / "data/parquet/train_events.parquet", n_rows=EVENTS,
                         columns=["session_id", "seq", "aid", "ts"])
    last = ev.group_by("session_id").agg(pl.col("seq").max())
    rng = np.random.default_rng(3)
    pick = last.sample(20_000, seed=3)
    now_ms = int(ev["ts"].max()) + 1
    ts_rfc = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime((now_ms + 999) // 1000)) + "Z"
    (SCRATCH / "sessions.txt").write_text("".join(f"{s}\n" for s in pick["session_id"]))
    r = redis.Redis(db=DB)
    pool = ev["aid"].unique().to_numpy()
    pipe = r.pipeline(transaction=False)
    with_gen = 0
    for i, (sid, seq) in enumerate(pick.iter_rows()):
        pipe.delete(f"gen:{sid}")
        if i % 2 == 0:
            pipe.hset(f"gen:{sid}", mapping={"version": seq, "beam": 128,
                                             "aids": ",".join(map(str, rng.choice(pool, 128, replace=False)))})
            with_gen += 1
    pipe.execute()

    # request time is whole seconds (the client parses RFC3339): round up past the last event
    out = {"sessions": pick.height, "with_gen_list": with_gen, "request_time": ts_rfc, "runs": []}
    plan = [(True, 1, 5000), (True, 4, 20000), (True, 16, 20000), (True, 64, 20000),
            (False, 16, 20000), (False, 64, 20000)]
    gw, rank_on = None, None
    try:
        for rank, c, n in plan:
            if rank != rank_on:
                if gw:
                    gw.terminate()
                    gw.wait()
                gw, rank_on = start_gateway(rank), rank
                client(16, 3000, ts_rfc)  # warm-up, not measured
            before = scrape()
            res = client(c, n, ts_rfc)
            after = scrape()
            run = {"ranking": rank, "c": c, "client": res,
                   "server_request": quantiles(before, after, "gateway_request_seconds"),
                   "stages": {s: quantiles(before, after, "gateway_stage_seconds", f'stage="{s}"')
                              for s in ("session", "covis", "trending", "items", "rank")},
                   "ranker": counters(before, after, "gateway_rank_requests_total"),
                   "gen_status": counters(before, after, "gateway_gen_requests_total"),
                   "degraded": counters(before, after, "gateway_degraded_total")}
            out["runs"].append(run)
            print(json.dumps(run), flush=True)
    finally:
        if gw:
            gw.terminate()
            gw.wait()
        r.delete(*[f"gen:{s}" for s in pick["session_id"]])
    (ROOT / "eval/results/gateway_load.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
