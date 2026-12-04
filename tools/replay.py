"""Replay OTTO events from the sorted Parquet file into Kafka.

Design: docs/design-questions.md Q5 (input layout) and Q6 (keys, flush, event id).

Every message:
    key   = str(session_id)            -> same session always lands in the same partition
    value = {"session_id", "seq", "aid", "ts", "type"} as JSON
            (session_id, seq) is the event id Spark dedups on; ts (ms) drives the watermark.

Pacing modes (they change only *when* events are sent, never their order):
    --speedup K   keep the original gaps divided by K (default 1000: 4 weeks -> ~40 min)
    --rate N      fixed N events/s, ignoring the original gaps
    --rate 0      as fast as possible (load test)

Examples:
    python tools/replay.py --limit 100000 --rate 0          # quick smoke test
    python tools/replay.py --speedup 1000                    # demo / failure drill
    python tools/replay.py --skip 5000000 --speedup 1000     # resume after a crash
"""

from __future__ import annotations

import argparse
import signal
import time
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import KafkaException, Producer

TYPE_NAMES = ("clicks", "carts", "orders")  # inverse of convert_otto.TYPE_CODES


class Pacer:
    """Decides how long to wait before sending each event."""

    def __init__(self, speedup: float | None, rate: float | None):
        self.speedup = speedup
        self.rate = rate
        self.wall0: float | None = None
        self.ts0: int | None = None

    def wait(self, i: int, ts_ms: int) -> None:
        now = time.perf_counter()
        if self.wall0 is None:
            self.wall0, self.ts0 = now, ts_ms
            return
        if self.rate is not None:
            if self.rate == 0:
                return  # max speed
            target = self.wall0 + i / self.rate
        else:
            target = self.wall0 + (ts_ms - self.ts0) / 1000 / self.speedup
        ahead = target - now
        if ahead > 0.001:  # sleeping for <1 ms costs more than it saves
            time.sleep(ahead)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", type=Path, default=Path("data/parquet/train_events.parquet"))
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="events")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--speedup", type=float, default=None, help="replay K times faster than real time")
    mode.add_argument("--rate", type=float, default=None, help="fixed events/s; 0 = as fast as possible")
    ap.add_argument("--skip", type=int, default=0, help="skip the first N events (resume)")
    ap.add_argument("--limit", type=int, default=None, help="send at most N events")
    ap.add_argument("--batch-rows", type=int, default=100_000, help="rows read from Parquet at a time")
    args = ap.parse_args()
    if args.speedup is None and args.rate is None:
        args.speedup = 1000.0

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,           
        "batch.size": 256 * 1024,
        "compression.type": "lz4",
        "partitioner": "murmur2_random",
    })

    failed = 0

    def on_delivery(err, _msg):
        nonlocal failed
        if err is not None:
            failed += 1

    stop = False

    def on_sigint(_sig, _frame):
        nonlocal stop
        stop = True  # finish the current message, then flush below (lesson from the Ctrl+C lab)

    signal.signal(signal.SIGINT, on_sigint)

    pacer = Pacer(args.speedup, args.rate)
    pf = pq.ParquetFile(args.input)
    total = pf.metadata.num_rows
    end = total if args.limit is None else min(total, args.skip + args.limit)
    print(f"replaying events [{args.skip:,}, {end:,}) of {total:,} -> topic '{args.topic}' "
          f"({'speedup x%g' % args.speedup if args.speedup else 'rate %g/s' % args.rate if args.rate else 'max speed'})")

    t_start = time.perf_counter()
    t_report = t_start
    row = 0     # global row index in the file
    sent = 0
    for batch in pf.iter_batches(batch_size=args.batch_rows,
                                 columns=["session_id", "seq", "aid", "ts", "type"]):
        n = batch.num_rows
        if row + n <= args.skip:
            row += n
            continue
        cols = [batch.column(c).to_numpy() for c in ("session_id", "seq", "aid", "ts", "type")]
        for j in range(max(0, args.skip - row), n):
            if stop or row + j >= end:
                break
            sid, seq, aid, ts, typ = (int(c[j]) for c in cols)
            pacer.wait(sent, ts)
            value = (f'{{"session_id":{sid},"seq":{seq},"aid":{aid},'
                     f'"ts":{ts},"type":"{TYPE_NAMES[typ]}"}}')
            while True:
                try:
                    producer.produce(args.topic, key=str(sid), value=value, on_delivery=on_delivery)
                    break
                except BufferError:   # local queue full: let librdkafka send, then retry
                    producer.poll(0.05)
            producer.poll(0)          # serve delivery callbacks
            sent += 1

            now = time.perf_counter()
            if now - t_report >= 5:
                event_time = time.strftime("%Y-%m-%d %H:%M", time.gmtime(ts / 1000))
                print(f"  sent {sent:>12,}  {sent / (now - t_start):>9,.0f} ev/s  "
                      f"event time {event_time} UTC  failed {failed}", flush=True)
                t_report = now
        row += n
        if stop or row >= end:
            break

    remaining = producer.flush(30)   # never exit with messages still in the buffer
    elapsed = time.perf_counter() - t_start
    print(f"done: sent {sent:,} in {elapsed:.1f}s ({sent / max(elapsed, 1e-9):,.0f} ev/s), "
          f"failed {failed}, unflushed {remaining}"
          + (f"; resume with --skip {args.skip + sent}" if stop else ""))
    if failed or remaining:
        raise KafkaException(f"{failed} failed, {remaining} unflushed")


if __name__ == "__main__":
    main()
