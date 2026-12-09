"""One canary release under steady load in the kind cluster (design: docs/design-questions.md Q30).

    python tools/canary_experiment.py --variant healthy   # same code, version v2: must be promoted
    python tools/canary_experiment.py --variant slow      # +20 ms on every request: must be rolled back
    python tools/canary_experiment.py --variant crash     # model image without /models/gen: exits at start

1. Stable track reset to gateway.yaml (9 pods, v1); no canary; flag left as is.
2. Load: by default a Job inside the cluster balancing every request over all ready pods (gRPC
   round_robin over the headless Service, infra/k8s/soak.yaml); --client host: from the Mac over
   64 connections through the NodePort (pinned connections, Q30 run 0).
3. 10 s in: the canary Deployment (1 pod) and the controller Job.
4. From the controller's events and the per-second versions the client saw: time from the canary's
   apply to the decision, the canary's real share of responses, and errors.
Output: eval/results/canary_{variant}.json.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import subprocess
import tempfile
import time
from pathlib import Path

import redis
import yaml

ROOT = Path(__file__).resolve().parents[1]
GW = ROOT / "serving/gateway"
K8S = ROOT / "infra/k8s"
CTX = ["--context", "kind-rri"]
SESSIONS = ROOT / "logs/gateway_load/sessions.txt"
TS = "2022-08-01T09:56:25Z"
KIND = str(Path.home() / "go/bin/kind")


def kubectl(*args: str, check: bool = True, stdin: str | None = None) -> str:
    return subprocess.run(["kubectl", *CTX, *args], check=check, capture_output=True, text=True, input=stdin).stdout


def ensure_broken_models() -> None:
    """A model image with the gen directory missing: a realistic release mistake."""
    if subprocess.run(["docker", "image", "inspect", "rri-models:broken-nogen"], capture_output=True).returncode:
        df = ("FROM rri-models:baseh100-genBh100\nUSER 0\nRUN rm -rf /models/gen\nUSER 65532\n")
        subprocess.run(["docker", "build", "-q", "-t", "rri-models:broken-nogen", "-"], input=df, text=True,
                       check=True, capture_output=True)
    with tempfile.TemporaryDirectory() as d:
        tar = f"{d}/img.tar"
        subprocess.run(["docker", "save", "--platform", "linux/arm64", "rri-models:broken-nogen", "-o", tar], check=True)
        subprocess.run([KIND, "load", "image-archive", tar, "--name", "rri"], check=True, capture_output=True)


def canary_manifest(variant: str) -> str:
    d = yaml.safe_load((K8S / "gateway-canary.yaml").read_text())
    spec = d["spec"]["template"]["spec"]
    gw = spec["containers"][0]
    args = gw["args"]
    i = args.index("-version")
    if variant == "healthy":
        args[i + 1] = "v2"
    elif variant == "slow":
        args[i + 1] = "v2-slow"
        args += ["-extra-latency", "20ms"]
    elif variant == "crash":
        args[i + 1] = "v2-crash"
        spec["initContainers"][0]["image"] = "rri-models:broken-nogen"
    return json.dumps(d)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", choices=["healthy", "slow", "crash"], required=True)
    ap.add_argument("--rate", type=int, default=800)
    ap.add_argument("--conns", type=int, default=64)
    ap.add_argument("--duration", type=int, default=150)
    ap.add_argument("--client", choices=["cluster", "host"], default="cluster")
    args = ap.parse_args()
    if args.variant == "crash":
        ensure_broken_models()

    kubectl("delete", "job", "canary", "--ignore-not-found", "--wait=true")
    kubectl("delete", "deployment", "gateway-canary", "--ignore-not-found", "--wait=true")
    kubectl("apply", "-f", str(K8S / "gateway.yaml"))
    kubectl("rollout", "status", "deploy/gateway", "--timeout=300s")
    time.sleep(5)
    r = redis.Redis(port=16379)
    r.delete("canary:events")

    if args.client == "host":
        soak = subprocess.Popen(["go", "run", "./cmd/soak", "-addr", "127.0.0.1:50061", "-sessions", str(SESSIONS),
                                 "-ts", TS, "-rate", str(args.rate), "-conns", str(args.conns),
                                 "-duration", f"{args.duration}s"], cwd=GW, stdout=subprocess.PIPE, text=True)
    else:
        kubectl("delete", "job", "soak", "--ignore-not-found", "--wait=true")
        job = yaml.safe_load((K8S / "soak.yaml").read_text())
        a = job["spec"]["template"]["spec"]["containers"][0]["args"]
        a[a.index("-rate") + 1] = str(args.rate)
        a[a.index("-duration") + 1] = f"{args.duration}s"
        kubectl("apply", "-f", "-", stdin=json.dumps(job))
        kubectl("wait", "--for=condition=ready", "pod", "-l", "job-name=soak", "--timeout=60s")
    time.sleep(10)
    t_apply_ms = int(time.time() * 1000)
    kubectl("apply", "-f", "-", stdin=canary_manifest(args.variant))
    kubectl("apply", "-f", str(K8S / "canary.yaml"))
    if args.client == "host":
        out, _ = soak.communicate()
    else:
        kubectl("wait", "--for=condition=complete", "job/soak", f"--timeout={args.duration + 60}s")
        out = kubectl("logs", "job/soak")

    events = [json.loads(e) for e in r.lrange("canary:events", 0, -1) if e]
    lines = out.strip().splitlines()
    summary = json.loads(lines[-1])
    start_ms = summary["start_ms"]
    rel = lambda ms: round((ms - start_ms) / 1000, 1)  # noqa: E731
    per_sec = []
    for ln in lines[:-1]:
        m = re.match(r"t=(\d+) ok=(\d+) degraded=(\d+) treatment=(\d+) errors=(\{.*?\}) versions=(\{.*\})", ln)
        if m:
            per_sec.append({"t": int(m.group(1)), "ok": int(m.group(2)), "degraded": int(m.group(3)),
                            "errors": sum(json.loads(m.group(5)).values()), "versions": json.loads(m.group(6))})
    end = next((e for e in events if e["event"] in ("rollback", "promoted")), None)
    res = {"variant": args.variant, "client_mode": args.client, "rate": args.rate, "conns": args.conns, "client": summary,
           "canary_applied_s": rel(t_apply_ms),
           "timeline_s": [{"event": e["event"], "t": rel(e["ts_ms"]),
                           **{k: e[k] for k in ("reason", "restarts", "canary_pods") if k in e}}
                          for e in events if e["event"] != "judge"],
           "judgements": [{"t": rel(e["ts_ms"]), **e["j"]} for e in events if e["event"] == "judge"]}
    if end:
        t_end = rel(end["ts_ms"])
        res["outcome"] = end["event"]
        res["reason"] = end.get("reason")
        res["seconds_from_apply_to_decision"] = round(t_end - res["canary_applied_s"], 1)
        window = [s for s in per_sec if res["canary_applied_s"] - 1 <= s["t"] <= t_end + 1]
        served = sum(s["ok"] + s["degraded"] for s in window)
        canary = sum(c for s in window for v, c in s["versions"].items() if v != "v1")
        res["responses_apply_to_decision"] = served
        res["canary_responses"] = canary
        res["canary_share"] = round(canary / served, 4) if served else None
        res["errors_total"] = sum(s["errors"] for s in per_sec)
        last_canary = max((s["t"] for s in per_sec if any(v != "v1" for v in s["versions"])), default=None)
        res["last_canary_response_s"] = last_canary
        if end["event"] == "promoted":
            # promotion rolls the stable track to the new version; when did v1 stop answering?
            last_v1 = max((s["t"] for s in per_sec if s["versions"].get("v1")), default=None)
            res["last_v1_response_s"] = last_v1
    res["per_second"] = per_sec
    suffix = "" if args.client == "cluster" else "_host"
    (ROOT / f"eval/results/canary_{args.variant}{suffix}.json").write_text(json.dumps(res, indent=1))
    print(json.dumps({k: v for k, v in res.items() if k not in ("per_second", "judgements")}, indent=1))


if __name__ == "__main__":
    main()
