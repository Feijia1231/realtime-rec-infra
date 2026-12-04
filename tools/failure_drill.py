"""Failure drills for the streaming pipeline. Each drill uses its own Kafka topic,
Redis db and checkpoint dir, then runs tools/parity_check.py against Redis.

  B  crash exactly after the Redis write of a batch, before the checkpoint commit (Q1)
  A  SIGKILL the whole Spark process group at a random point mid-stream
  C  SIGKILL the replayer mid-send, resume from a conservative --skip (overlap = duplicates)

    python tools/failure_drill.py                 # all drills, 2M events each
    python tools/failure_drill.py --drills B --events 1000000
Results: logs/drill_<name>_*.log and logs/drill_results.json
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
LOGS = ROOT / "logs"
KAFKA = ["docker", "exec", "-i", "rri-kafka"]
BATCH_RE = re.compile(r"\[sessions\] batch (\d+): ([\d,]+) rows, wrote ([\d,]+), stale-skipped ([\d,]+), "
                      r"duplicate events ([\d,]+)")


def kafka(tool: str, *args: str) -> str:
    out = subprocess.run(KAFKA + [f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:9092", *args],
                         capture_output=True, text=True)
    return out.stdout + out.stderr


def fresh(name: str, db: int) -> tuple[str, Path]:
    topic = f"drill-{name.lower()}"
    kafka("kafka-topics.sh", "--delete", "--if-exists", "--topic", topic)
    time.sleep(2)
    kafka("kafka-topics.sh", "--create", "--topic", topic, "--partitions", "8")
    subprocess.run(["docker", "exec", "rri-redis", "redis-cli", "-n", str(db), "flushdb"], capture_output=True)
    ckpt = ROOT / "checkpoints" / f"drill-{name.lower()}"
    shutil.rmtree(ckpt, ignore_errors=True)
    shutil.rmtree(ROOT / "data" / f"stream_log_drill_{name.lower()}", ignore_errors=True)
    return topic, ckpt


def topic_size(topic: str) -> int:
    out = kafka("kafka-get-offsets.sh", "--topic", topic)
    return sum(int(line.rsplit(":", 1)[1]) for line in out.splitlines() if line.startswith(topic + ":"))


def replay(topic: str, skip: int, limit: int) -> None:
    subprocess.run([PY, "tools/replay.py", "--topic", topic, "--skip", str(skip), "--limit", str(limit),
                    "--rate", "0"], cwd=ROOT, check=True, capture_output=True)


def start_job(topic: str, db: int, ckpt: Path, name: str, log: Path, env_extra: dict | None = None):
    env = {**os.environ, **(env_extra or {})}
    cmd = [PY, "-m", "streaming.job", "--topic", topic, "--redis-db", str(db), "--checkpoint-dir", str(ckpt),
           "--log-dir", str(ROOT / "data" / f"stream_log_drill_{name.lower()}"), "--max-offsets", "200000", "--once"]
    return subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=log.open("w"), stderr=subprocess.STDOUT,
                            start_new_session=True)


def batches(log: Path) -> list[dict]:
    return [dict(batch=int(m[1]), rows=int(m[2].replace(",", "")), wrote=int(m[3].replace(",", "")),
                 stale=int(m[4].replace(",", "")), dup=int(m[5].replace(",", "")))
            for m in BATCH_RE.finditer(log.read_text())]


def ckpt_state(ckpt: Path) -> dict:
    d = ckpt / "sessions"
    ids = lambda sub: sorted(int(p.name) for p in (d / sub).iterdir() if p.name.isdigit()) if (d / sub).exists() else []
    return {"offsets_logged": ids("offsets"), "commits": ids("commits")}


def parity(n: int, db: int) -> str:
    out = subprocess.run([PY, "tools/parity_check.py", "--events", str(n), "--redis-db", str(db)],
                         cwd=ROOT, capture_output=True, text=True)
    return out.stdout.strip()


def drill_b(n: int) -> dict:
    name, db, crash_at = "B", 2, 3
    topic, ckpt = fresh(name, db)
    replay(topic, 0, n)
    log1 = LOGS / "drill_b_1_crash.log"
    p = start_job(topic, db, ckpt, name, log1, {"RRI_CRASH_AFTER_WRITE_BATCH": str(crash_at)})
    code = p.wait()
    time.sleep(3)  # let the orphaned JVM notice its parent died
    after_crash = ckpt_state(ckpt)
    log2 = LOGS / "drill_b_2_restart.log"
    t0 = time.perf_counter()
    p = start_job(topic, db, ckpt, name, log2)
    p.wait()
    recovery = time.perf_counter() - t0
    return {"drill": "B: crash between Redis write and commit", "events": n, "crash_exit_code": code,
            "crash_batch": crash_at, "checkpoint_after_crash": after_crash,
            "before_crash": batches(log1), "after_restart": batches(log2),
            "restart_to_caught_up_s": round(recovery, 1), "parity": parity(n, db)}


def drill_a(n: int, kill_after: float) -> dict:
    name, db = "A", 3
    topic, ckpt = fresh(name, db)
    replay(topic, 0, n)
    log1 = LOGS / "drill_a_1_killed.log"
    p = start_job(topic, db, ckpt, name, log1)
    time.sleep(kill_after)
    os.killpg(p.pid, signal.SIGKILL)   # whole process group: Python driver + JVM + Python workers
    p.wait()
    time.sleep(3)
    after_kill = ckpt_state(ckpt)
    log2 = LOGS / "drill_a_2_restart.log"
    t0 = time.perf_counter()
    p = start_job(topic, db, ckpt, name, log2)
    p.wait()
    recovery = time.perf_counter() - t0
    return {"drill": "A: SIGKILL Spark at a random point", "events": n, "killed_after_s": round(kill_after, 1),
            "checkpoint_after_kill": after_kill, "before_kill": batches(log1), "after_restart": batches(log2),
            "restart_to_caught_up_s": round(recovery, 1), "parity": parity(n, db)}


def drill_c(n: int, margin: int) -> dict:
    name, db = "C", 4
    topic, ckpt = fresh(name, db)
    rp = subprocess.Popen([PY, "tools/replay.py", "--topic", topic, "--limit", str(n), "--rate", "100000"],
                          cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    time.sleep(6)
    assert rp.poll() is None, "replayer finished before the kill; slow it down"
    os.killpg(rp.pid, signal.SIGKILL)  # no flush, no resume hint: like a machine crash
    rp.wait()
    delivered = topic_size(topic)
    skip = max(0, delivered - margin)   # we don't know exactly what got out: go back far enough
    replay(topic, skip, n - skip)
    total = topic_size(topic)
    log = LOGS / "drill_c_job.log"
    p = start_job(topic, db, ckpt, name, log)
    p.wait()
    b = batches(log)
    return {"drill": "C: SIGKILL replayer, resume with overlap", "events": n,
            "delivered_before_kill": delivered, "resume_skip": skip, "messages_in_topic": total,
            "duplicates_in_topic": total - n, "dup_events_dropped_by_sessions": sum(x["dup"] for x in b),
            "batches": b, "parity": parity(n, db)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--drills", default="B,A,C")
    ap.add_argument("--events", type=int, default=2_000_000)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()
    random.seed(args.seed)
    LOGS.mkdir(exist_ok=True)
    results = []
    for d in args.drills.split(","):
        print(f"=== drill {d} ===", flush=True)
        if d == "B":
            res = drill_b(args.events)
        elif d == "A":
            res = drill_a(args.events, kill_after=random.uniform(30, 60))
        elif d == "C":
            res = drill_c(args.events, margin=300_000)
        else:
            raise SystemExit(f"unknown drill {d}")
        print(json.dumps(res, indent=1), flush=True)
        results.append(res)
        (LOGS / f"drill_{d.lower()}_result.json").write_text(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
