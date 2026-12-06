"""Full-data load test: all 216.7M OTTO events through Kafka -> Spark -> Redis.

1. Reset: recreate topic `events`, flush Redis, delete the main checkpoints and log.
2. Replay everything into Kafka at max speed (measures producer throughput).
3. Run the streaming job (--once) and sample every 30 s: events consumed, lag,
   Redis memory and key count.
4. Write docs/load-test.md and logs/load_test_*.{csv,log,json}.

Runs unattended (nohup). Takes a few hours.
    nohup .venv/bin/python tools/load_test.py > logs/load_test_run.log 2>&1 &
"""

from __future__ import annotations

import csv
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
LOGS = ROOT / "logs"
TOPIC = "events"
CKPT = ROOT / "checkpoints"
MAX_OFFSETS = 500_000
BJT = timezone(timedelta(hours=8))
KAFKA = ["docker", "exec", "-i", "rri-kafka"]


def now_bjt() -> str:
    return datetime.now(BJT).strftime("%Y-%m-%d %H:%M")


def kafka(tool, *args):
    r = subprocess.run(KAFKA + [f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:9092", *args],
                       capture_output=True, text=True)
    return r.stdout + r.stderr


def redis_cli(*args) -> str:
    return subprocess.run(["docker", "exec", "rri-redis", "redis-cli", *args],
                          capture_output=True, text=True).stdout


def redis_mem() -> tuple[int, int]:
    info = redis_cli("info", "memory")
    used = int(re.search(r"used_memory:(\d+)", info).group(1))
    keys = int(redis_cli("dbsize").strip() or 0)
    return used, keys


def count_keys(pattern: str) -> int:
    """SCAN, not KEYS: KEYS blocks Redis for the whole walk over ~14.6M keys, and in run 1
    it ran after Redis had died and reported 0. Returns -1 if Redis can't be scanned."""
    r = subprocess.run(["docker", "exec", "rri-redis", "redis-cli", "--scan", "--pattern", pattern,
                        "--count", "10000"], capture_output=True, text=True)
    return len(r.stdout.splitlines()) if r.returncode == 0 else -1


def topic_size() -> int:
    out = kafka("kafka-get-offsets.sh", "--topic", TOPIC)
    return sum(int(l.rsplit(":", 1)[1]) for l in out.splitlines() if l.startswith(TOPIC + ":"))


def consumed(query: str) -> tuple[int, int]:
    """(latest committed batch id, events consumed up to it) from the checkpoint."""
    commits = CKPT / query / "commits"
    offsets = CKPT / query / "offsets"
    ids = sorted(int(p.name) for p in commits.iterdir() if p.name.isdigit()) if commits.exists() else []
    if not ids:
        return -1, 0
    last = (offsets / str(ids[-1])).read_text().strip().splitlines()[-1]
    return ids[-1], sum(json.loads(last)[TOPIC].values())


def dir_size(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else 0


def main() -> None:
    LOGS.mkdir(exist_ok=True)
    started = now_bjt()

    # 1. reset
    kafka("kafka-topics.sh", "--delete", "--if-exists", "--topic", TOPIC)
    time.sleep(5)
    kafka("kafka-topics.sh", "--create", "--topic", TOPIC, "--partitions", "8")
    for db in range(5):
        redis_cli("-n", str(db), "flushdb")
    for q in ("sessions", "items", "log"):
        shutil.rmtree(CKPT / q, ignore_errors=True)
    shutil.rmtree(ROOT / "data" / "stream_log", ignore_errors=True)
    print(f"[{now_bjt()}] reset done", flush=True)

    # 2. replay everything
    t0 = time.perf_counter()
    rp = subprocess.run([PY, "tools/replay.py", "--topic", TOPIC, "--rate", "0"], cwd=ROOT,
                        capture_output=True, text=True)
    replay_s = time.perf_counter() - t0
    total = topic_size()
    (LOGS / "load_test_replay.log").write_text(rp.stdout + rp.stderr)
    print(f"[{now_bjt()}] replayed {total:,} events in {replay_s:.0f}s", flush=True)

    # 3. streaming job + monitor
    env = {**os.environ, "PYSPARK_SUBMIT_ARGS": "--driver-memory 6g pyspark-shell"}
    job_log = LOGS / "load_test_job.log"
    t1 = time.perf_counter()
    job = subprocess.Popen([PY, "-m", "streaming.job", "--topic", TOPIC, "--max-offsets", str(MAX_OFFSETS),
                            "--once"], cwd=ROOT, env=env, stdout=job_log.open("w"), stderr=subprocess.STDOUT)
    samples = []
    with (LOGS / "load_test_monitor.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["elapsed_s", "batch", "events_consumed", "lag", "redis_used_mb", "redis_keys"])
        while True:
            done = job.poll() is not None
            batch, n = consumed("sessions")
            used, keys = redis_mem()
            row = [round(time.perf_counter() - t1), batch, n, total - n, round(used / 2**20), keys]
            w.writerow(row)
            f.flush()
            samples.append(row)
            if done:
                break
            time.sleep(30)
    job_s = time.perf_counter() - t1
    print(f"[{now_bjt()}] job exited with {job.returncode} after {job_s:.0f}s", flush=True)

    # 4. results
    text = job_log.read_text()
    sess = [float(m) for m in re.findall(r"\[sessions\] batch \d+: [\d,]+ rows.*?, ([\d.]+)s", text)]
    item = [float(m) for m in re.findall(r"\[items\] batch \d+: [\d,]+ rows.*?, ([\d.]+)s", text)]
    errors = len(re.findall(r"Exception|Traceback", text))
    batch, n = consumed("sessions")
    used, keys = redis_mem()
    sess_keys = count_keys("sess:*")
    res = {
        "started_bjt": started, "finished_bjt": now_bjt(), "events_in_kafka": total,
        "replay_s": round(replay_s), "replay_events_per_s": round(total / replay_s),
        "job_exit_code": job.returncode, "job_s": round(job_s), "events_consumed": n,
        "end_to_end_events_per_s": round(n / job_s) if job_s else 0, "batches": batch + 1,
        "max_offsets_per_batch": MAX_OFFSETS,
        "sessions_batch_s_p50": round(statistics.median(sess), 1) if sess else None,
        "sessions_batch_s_p95": round(sorted(sess)[int(0.95 * len(sess)) - 1], 1) if sess else None,
        "sessions_batch_s_max": max(sess) if sess else None,
        "items_batch_s_p50": round(statistics.median(item), 1) if item else None,
        "max_lag": max(r[3] for r in samples), "redis_used_mb": round(used / 2**20),
        "redis_peak_mb": max(r[4] for r in samples), "redis_keys": keys, "session_keys": sess_keys,
        "redis_bytes_per_key": round(used / keys) if keys else None,
        "state_store_mb": {q: round(dir_size(CKPT / q / "state") / 2**20) for q in ("sessions", "items", "log")},
        "event_log_mb": round(dir_size(ROOT / "data" / "stream_log") / 2**20),
        "exceptions_in_log": errors,
    }
    (LOGS / "load_test_results.json").write_text(json.dumps(res, indent=1))
    write_doc(res)
    print(json.dumps(res, indent=1), flush=True)


def write_doc(r: dict) -> None:
    ok = r["job_exit_code"] == 0 and r["events_consumed"] == r["events_in_kafka"]
    doc = f"""# Full-data load test

Run: {r['started_bjt']} -> {r['finished_bjt']} (Beijing time), `python tools/load_test.py`.
Machine: MacBook Pro M4 Pro, 24 GB (Docker: 8 GB, 14 CPUs); Spark local[*], driver 6 GB,
single-broker Kafka (8 partitions), Redis 7.4. Monitor samples: `logs/load_test_monitor.csv`.

Status: **{'completed' if ok else 'INCOMPLETE - see logs/load_test_job.log'}**

| Metric | Value |
|---|---|
| Events in Kafka | {r['events_in_kafka']:,} |
| Replay into Kafka (max speed) | {r['replay_s']:,} s ({r['replay_events_per_s']:,} events/s) |
| Streaming job wall time | {r['job_s']:,} s |
| Events consumed | {r['events_consumed']:,} |
| End-to-end throughput (Kafka -> features in Redis) | {r['end_to_end_events_per_s']:,} events/s |
| Micro-batches ({r['max_offsets_per_batch']:,} records max) | {r['batches']:,} |
| Session-batch time p50 / p95 / max | {r['sessions_batch_s_p50']} / {r['sessions_batch_s_p95']} / {r['sessions_batch_s_max']} s |
| Item-batch time p50 | {r['items_batch_s_p50']} s |
| Max consumer lag (sampled every 30 s) | {r['max_lag']:,} events |
| Redis memory at end / peak | {r['redis_used_mb']:,} MB / {r['redis_peak_mb']:,} MB |
| Redis keys (of which sessions, -1 = could not scan) | {r['redis_keys']:,} ({r['session_keys']:,}) |
| Redis bytes per key | {r['redis_bytes_per_key']} |
| State store size (sessions / items / log) | {r['state_store_mb']['sessions']} / {r['state_store_mb']['items']} / {r['state_store_mb']['log']} MB |
| Event log (Parquet) | {r['event_log_mb']:,} MB |
| Exceptions in job log | {r['exceptions_in_log']} |

Notes:
- The whole topic was loaded before the job started, so this measures maximum
  consumption throughput; "lag" is the backlog the job worked through, not a live-traffic SLO.
- Real OTTO traffic averages ~90 events/s; divide the throughput by that for the headroom factor.
- Correctness at scale is covered by the 2M-event drills (`docs/failure-drill.md`); a full
  parity check would need a 12.9M-session recomputation and is not part of this run.
"""
    (ROOT / "docs" / "load-test.md").write_text(doc)


if __name__ == "__main__":
    main()
