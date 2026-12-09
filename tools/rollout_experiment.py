"""One rollout ramp under steady load in the kind cluster (design: docs/design-questions.md Q29).

    python tools/rollout_experiment.py --name healthy
    python tools/rollout_experiment.py --name bad --treatment-delay 20ms

1. Generative lists for the load sessions in the cluster's Redis (random aids, version = the
   session's version, so they count as fresh: this tests the machinery, not quality).
2. Flag to 0, gateway restarted with the given -treatment-delay (the "bad version").
3. Steady load from the Mac (cmd/soak), the controller Job started 10 s in.
4. From the controller's events and the client's per-second counts: time from the start of the
   ramp to rollback / completion, and how many responses (share of all) came from the treatment
   arm, i.e. hit the bad path, including the ones after the rollback decision until every pod
   had re-read the flag.
Output: eval/results/rollout_{name}.json.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import time
from pathlib import Path

import numpy as np
import polars as pl
import redis

ROOT = Path(__file__).resolve().parents[1]
GW = ROOT / "serving/gateway"
CTX = ["--context", "kind-rri"]
SESSIONS = ROOT / "logs/gateway_load/sessions.txt"
TS = "2022-08-01T09:56:25Z"  # just after the last event of the seeded data (Q26)
BASE_ARGS = ["-redis-addr", "redis:6379", "-redis-db", "0", "-k", "200", "-rank-base", "/models/base",
             "-rank-gen", "/models/gen", "-rollout-flag", "flag:gen_pct"]


def kubectl(*args: str, check: bool = True) -> str:
    return subprocess.run(["kubectl", *CTX, *args], check=check, capture_output=True, text=True).stdout


def seed_gen(r: redis.Redis, sids: list[int]) -> int:
    pool = (pl.scan_parquet(ROOT / "data/parquet/train_events.parquet").head(2_000_000)
            .select(pl.col("aid").unique()).collect()["aid"].to_numpy())
    rng = np.random.default_rng(29)
    p = r.pipeline(transaction=False)
    for s in sids:
        p.hget(f"sess:{s}", "version")
    versions = p.execute()
    n = 0
    p = r.pipeline(transaction=False)
    for s, v in zip(sids, versions):
        if v is None:
            continue
        p.hset(f"gen:{s}", mapping={"version": int(v), "beam": 128,
                                    "aids": ",".join(map(str, rng.choice(pool, 128, replace=False)))})
        n += 1
    p.execute()
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--treatment-delay", default="0s")
    ap.add_argument("--rate", type=int, default=800)  # 1000: 7.6% degraded, near the Redis budget; 800: 0.17%
    ap.add_argument("--duration", type=int, default=240, help="seconds of load")
    args = ap.parse_args()

    r = redis.Redis(port=16379)
    sids = [int(x) for x in SESSIONS.read_text().split()]
    seeded = seed_gen(r, sids)
    r.set("flag:gen_pct", 0)
    r.delete("rollout:events")
    kubectl("delete", "job", "rollout", "--ignore-not-found", "--wait=true")
    gw_args = BASE_ARGS + ["-treatment-delay", args.treatment_delay]
    kubectl("patch", "deployment", "gateway", "--type=json", "-p",
            json.dumps([{"op": "replace", "path": "/spec/template/spec/containers/0/args", "value": gw_args}]))
    kubectl("rollout", "status", "deploy/gateway", "--timeout=180s")
    time.sleep(5)

    soak = subprocess.Popen(["go", "run", "./cmd/soak", "-addr", "127.0.0.1:50061", "-sessions", str(SESSIONS),
                             "-ts", TS, "-rate", str(args.rate), "-duration", f"{args.duration}s"],
                            cwd=GW, stdout=subprocess.PIPE, text=True)
    time.sleep(10)  # baseline: all control
    kubectl("apply", "-f", str(ROOT / "infra/k8s/rollout.yaml"))
    out, _ = soak.communicate()
    kubectl("wait", "--for=condition=complete", "job/rollout", "--timeout=5s", check=False)

    events = [json.loads(e) for e in r.lrange("rollout:events", 0, -1) if e]
    lines = out.strip().splitlines()
    summary = json.loads(lines[-1])
    per_sec = []
    for ln in lines[:-1]:
        m = re.match(r"t=(\d+) ok=(\d+) degraded=(\d+) treatment=(\d+) errors=(\{.*?\})", ln)
        if m:
            errs = sum(json.loads(m.group(5)).values())
            per_sec.append({"t": int(m.group(1)), "ok": int(m.group(2)), "degraded": int(m.group(3)),
                            "treatment": int(m.group(4)), "errors": errs})
    start_ms = summary["start_ms"]
    rel = lambda ms: (ms - start_ms) / 1000  # noqa: E731  seconds since the load started
    stages = [e for e in events if e["event"] == "stage"]
    end = next((e for e in events if e["event"] in ("rollback", "complete")), None)
    ramp_start = rel(stages[0]["ts_ms"]) if stages else None
    res = {"name": args.name, "treatment_delay": args.treatment_delay, "rate": args.rate,
           "gen_lists_seeded": seeded, "client": summary,
           "timeline_s": [{"event": e["event"], "pct": e.get("pct", e.get("from_pct")), "reason": e.get("reason"),
                           "t": round(rel(e["ts_ms"]), 1)} for e in events if e["event"] != "judge"],
           "judgements": [{"t": round(rel(e["ts_ms"]), 1), "pct": e["pct"], **e["j"]}
                          for e in events if e["event"] == "judge"]}
    if end and ramp_start is not None:
        t_end = rel(end["ts_ms"])
        res["outcome"] = end["event"]
        res["seconds_from_ramp_start_to_end"] = round(t_end - ramp_start, 1)
        if end["event"] == "rollback":
            # until every pod re-read the flag: the last second with a treatment response
            last_treat = max((s["t"] for s in per_sec if s["treatment"] > 0), default=None)
            window = [s for s in per_sec if ramp_start - 1 <= s["t"] <= (last_treat or t_end)]
            served = sum(s["ok"] + s["degraded"] for s in window)
            hit = sum(s["treatment"] for s in window)
            res["last_treatment_response_s_after_rollback"] = (
                round(last_treat + 1 - t_end, 1) if last_treat is not None else None)
            res["treatment_responses"] = hit
            res["responses_in_window"] = served
            res["share_hit"] = round(hit / served, 4) if served else None
    res["per_second"] = per_sec
    dst = ROOT / f"eval/results/rollout_{args.name}.json"
    dst.write_text(json.dumps(res, indent=1))
    print(json.dumps({k: v for k, v in res.items() if k not in ("per_second", "judgements")}, indent=1))

    # leave the cluster clean: no bad path, flag where the run left it
    kubectl("patch", "deployment", "gateway", "--type=json", "-p",
            json.dumps([{"op": "replace", "path": "/spec/template/spec/containers/0/args",
                         "value": BASE_ARGS + ["-treatment-delay", "0s"]}]))


if __name__ == "__main__":
    main()
