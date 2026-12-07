"""Feature freshness: how long after an event is sent until the gateway can read it (Q19).

    start  the moment this process hands the event to the Kafka producer (wall clock)
    end    the moment Redis shows sess:{session_id} with version >= the event's seq
           (the session-feature write the gateway reads)
Replayer and probe live in one process, so both ends use the same clock. Every
`--sample`-th event (after a warm-up) is probed: a poller thread checks Redis every 10 ms,
so each measurement can be up to ~10 ms late.

Run against a Spark job on its own topic, checkpoint and Redis db (existing data untouched):
    python streaming/job.py --topic fresh90 --redis-db 5 --queries sessions \\
        --checkpoint-dir /tmp/ck_fresh90 --log-dir /tmp/log_fresh90
    python tools/freshness.py --topic fresh90 --rate 90 --seconds 180
Output: eval/results/freshness_{topic}.json
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import redis
from confluent_kafka import Producer

TYPE_NAMES = ("clicks", "carts", "orders")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/parquet/train_events.parquet")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", required=True)
    ap.add_argument("--redis-db", type=int, default=5)
    ap.add_argument("--rate", type=float, required=True, help="events/s")
    ap.add_argument("--seconds", type=float, default=180, help="measured period, after the warm-up")
    ap.add_argument("--warmup", type=float, default=30, help="seconds sent before probing starts")
    ap.add_argument("--sample", type=int, default=100, help="probe every N-th event")
    ap.add_argument("--poll-ms", type=float, default=10)
    ap.add_argument("--key-prefix", default="sess:", help="sess: (Spark features) or gen: (generative list, Q21)")
    ap.add_argument("--out", default="", help="default eval/results/freshness_{topic}.json")
    ap.add_argument("--timeout", type=float, default=60, help="give up on a probe after this many seconds")
    args = ap.parse_args()

    r = redis.Redis(db=args.redis_db)
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 20, "partitioner": "murmur2_random"})
    pending: dict[tuple[int, int], float] = {}  # (session_id, seq) -> send time
    lock = threading.Lock()
    lags: list[float] = []
    lost: list[tuple[int, int]] = []
    done_sending = threading.Event()

    def poll() -> None:
        while not (done_sending.is_set() and not pending):
            with lock:
                items = list(pending.items())
            if items:
                pipe = r.pipeline()
                for (sid, _), _ in items:
                    pipe.hget(f"{args.key_prefix}{sid}", "version")
                versions = pipe.execute()
                now = time.perf_counter()
                with lock:
                    for ((sid, seq), t_sent), v in zip(items, versions):
                        if v is not None and int(v) >= seq:
                            lags.append(now - t_sent)
                            pending.pop((sid, seq), None)
                        elif now - t_sent > args.timeout:
                            lost.append((sid, seq))
                            pending.pop((sid, seq), None)
            time.sleep(args.poll_ms / 1000)

    poller = threading.Thread(target=poll, daemon=True)
    poller.start()

    total = args.warmup + args.seconds
    n_target = int(total * args.rate)
    t0 = time.perf_counter()
    sent = 0
    pf = pq.ParquetFile(args.input)
    for batch in pf.iter_batches(batch_size=100_000, columns=["session_id", "seq", "aid", "ts", "type"]):
        cols = [batch.column(c).to_numpy() for c in ("session_id", "seq", "aid", "ts", "type")]
        for j in range(batch.num_rows):
            if sent >= n_target:
                break
            due = t0 + sent / args.rate
            while (d := due - time.perf_counter()) > 0:
                time.sleep(min(d, 0.005))
            sid, seq, aid, ts, typ = (int(c[j]) for c in cols)
            value = f'{{"session_id":{sid},"seq":{seq},"aid":{aid},"ts":{ts},"type":"{TYPE_NAMES[typ]}"}}'
            producer.produce(args.topic, key=str(sid), value=value)
            t_sent = time.perf_counter()
            producer.poll(0)
            if time.perf_counter() - t0 >= args.warmup and sent % args.sample == 0:
                with lock:
                    pending[(sid, seq)] = t_sent
            sent += 1
        if sent >= n_target:
            break
    producer.flush(30)
    done_sending.set()
    poller.join()
    actual_rate = sent / (time.perf_counter() - t0)

    ms = np.array(lags) * 1000
    out = {"topic": args.topic, "key_prefix": args.key_prefix, "rate_target": args.rate, "rate_actual_send": round(actual_rate, 1),
           "events_sent": sent, "probes": len(lags), "lost": len(lost),
           "poll_ms": args.poll_ms,
           "freshness_ms": {q: round(float(np.percentile(ms, p)), 0)
                            for q, p in (("p50", 50), ("p90", 90), ("p99", 99), ("max", 100))} if len(ms) else {}}
    print(json.dumps(out, indent=1))
    Path(args.out or f"eval/results/freshness_{args.topic}.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
