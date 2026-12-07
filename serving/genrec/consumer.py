"""Generative channel, computed asynchronously from the event stream (design: Q21).

The gateway cannot wait for generation (10 ms budget, ~24 ms p99 at beam 128, Q18), so this
consumer generates after every event and the gateway reads the result like a feature:

    Kafka events (keyed by session_id)
      -> per session: history (count of coded events + the last 63, all the model can see)
      -> coalesce: of everything polled, each session is generated once, at its newest event
      -> SessionCache (incremental prefill) + shared-prefix beam search, clicks only
      -> Redis  gen:{session_id}      version = newest seq the list reflects, aids = best first
                genhist:{session_id}  version = newest seq applied, n, ev = last 63 coded events
      -> commit Kafka offsets (after the writes: a crash replays, the version guards make it harmless)

The KV cache is only an optimisation: after a restart or rebalance, history comes back from
genhist:{session_id} (the Parquet event log is seconds behind and partitioned by day, Q21).
Coalescing is the peak-load rule: a backlog shrinks to one generation per session, and the
older lists it skips would have been overwritten anyway.

    python serving/genrec/consumer.py --ckpt data/models/gen/step_036700.pt [--topic events --redis-db 0]
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from collections import OrderedDict, defaultdict
from pathlib import Path

import numpy as np
import redis
import torch
from confluent_kafka import Consumer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from eval.gen_recall import MAX_HISTORY, Trie  # noqa: E402
from serving.genrec.engine import SessionCache, beam_decode_batch, pad_prefixes  # noqa: E402
from streaming.redis_sink import SESSION_CAS  # noqa: E402  (same rule: write only if version is newer)
from training.gen_model import GenRec  # noqa: E402

TYPE_IDS = {"clicks": 0, "carts": 1, "orders": 2}


class History:
    """Per-session history in memory, backed by genhist:{sid} in Redis."""

    def __init__(self, client: redis.Redis, trie: Trie, capacity: int = 200_000):
        self.r, self.trie, self.capacity = client, trie, capacity
        self.mem: OrderedDict[int, dict] = OrderedDict()  # least recently used first; Redis has the rest
        self.loaded_from_redis = 0

    def get(self, sids: list[int]) -> None:
        for s in sids:
            if s in self.mem:
                self.mem.move_to_end(s)
        missing = [s for s in sids if s not in self.mem]
        if not missing:
            return
        pipe = self.r.pipeline(transaction=False)
        for s in missing:
            pipe.hgetall(f"genhist:{s}")
        for s, h in zip(missing, pipe.execute()):
            if h:
                self.loaded_from_redis += 1
                self.mem[s] = {"version": int(h[b"version"]), "n": int(h[b"n"]), "ev": json.loads(h[b"ev"])}
            else:
                self.mem[s] = {"version": -1, "n": 0, "ev": []}
        while len(self.mem) > self.capacity:
            self.mem.popitem(last=False)

    def apply(self, sid: int, events: list[tuple[int, int, int]]) -> bool:
        """events: (seq, aid, type), any order. Returns True if the session changed."""
        h = self.mem[sid]
        changed = False
        for seq, aid, typ in sorted(events):
            if seq <= h["version"]:
                continue  # replayed or duplicate (Kafka does not dedup, Q6)
            h["version"] = seq
            changed = True
            if aid in self.trie.codes:  # no code: not in the model's world (same rule as training)
                h["n"] += 1
                h["ev"].append([aid, typ])
        h["ev"] = h["ev"][-MAX_HISTORY:]
        return changed

    def tail(self, sid: int) -> tuple[int, list]:
        h = self.mem[sid]
        return h["n"], [(t, self.trie.codes[a]) for a, t in h["ev"]]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ckpt", required=True)
    ap.add_argument("--sid", default="data/semantic_ids/sid.parquet")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="events")
    ap.add_argument("--group", default="genrec")
    ap.add_argument("--redis-db", type=int, default=0)
    ap.add_argument("--beam", type=int, default=128)
    ap.add_argument("--batch", type=int, default=16, help="sessions decoded together")
    ap.add_argument("--poll-max", type=int, default=2000, help="messages per poll (the coalescing window)")
    ap.add_argument("--ttl-s", type=int, default=24 * 3600, help="expiry of gen:* and genhist:* keys")
    ap.add_argument("--stats-every", type=float, default=10.0)
    ap.add_argument("--stats-out", default="", help="append one JSON line of stats per interval")
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    args = ap.parse_args()

    ck = torch.load(args.ckpt, map_location="cpu")
    model = GenRec(ck["args"]["d"], ck["args"]["layers"])
    model.load_state_dict(ck["model"])
    model.to(args.device).eval()
    trie = Trie(args.sid, args.device)
    cache = SessionCache(model, trie)
    r = redis.Redis(db=args.redis_db)
    cas = r.register_script(SESSION_CAS)
    hist = History(r, trie)
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([args.topic])
    stop = False

    def on_signal(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    tick = time.time()
    st = defaultdict(float)
    lag_ms: list[float] = []
    print(f"consuming {args.topic} as {args.group}, beam {args.beam}, {args.device}", flush=True)
    while not stop:
        msgs = consumer.consume(args.poll_max, timeout=0.05)
        msgs = [m for m in msgs if m.error() is None]
        if msgs:
            by_sid: dict[int, list] = defaultdict(list)
            sent_ms: dict[int, float] = {}
            for m in msgs:
                e = json.loads(m.value())
                sid = e["session_id"]
                by_sid[sid].append((e["seq"], e["aid"], TYPE_IDS[e["type"]]))
                sent_ms[sid] = max(sent_ms.get(sid, 0), m.timestamp()[1])  # producer time (ms)
            hist.get(list(by_sid))
            changed = [s for s, ev in by_sid.items() if hist.apply(s, ev)]
            now_ms = int(time.time() * 1000)
            pipe = r.pipeline(transaction=False)
            for i in range(0, len(changed), args.batch):
                part = changed[i:i + args.batch]
                entries = [cache.update_tail(s, *hist.tail(s), now_ms) for s in part]
                live = [(s, e) for s, e in zip(part, entries) if e is not None]
                if live:
                    prefix, plen = pad_prefixes([e.kv for _, e in live])
                    res = beam_decode_batch(model, trie, prefix, plen, args.beam, names=("clicks",))
                    for (s, _), out in zip(live, res):
                        cas(keys=[f"gen:{s}"], args=[hist.mem[s]["version"], "aids",
                                                     ",".join(map(str, out["clicks"][0])), "beam", args.beam],
                            client=pipe)
                        pipe.expire(f"gen:{s}", args.ttl_s)
                for s in part:
                    h = hist.mem[s]
                    cas(keys=[f"genhist:{s}"], args=[h["version"], "n", h["n"], "ev", json.dumps(h["ev"])],
                        client=pipe)
                    pipe.expire(f"genhist:{s}", args.ttl_s)
            pipe.execute()
            consumer.commit(asynchronous=False)  # only after the writes
            done_ms = time.time() * 1000
            lag_ms += [done_ms - sent_ms[s] for s in changed]
            st["events"] += len(msgs)
            st["sessions_generated"] += len(changed)
            st["polls"] += 1
        if time.time() - tick >= args.stats_every:
            dt = time.time() - tick
            out = {"t": round(time.time()), "events_per_s": round(st["events"] / dt, 1),
                   "sessions_per_s": round(st["sessions_generated"] / dt, 1),
                   "coalesced_share": round(1 - st["sessions_generated"] / st["events"], 3) if st["events"] else None,
                   "mean_poll": round(st["events"] / st["polls"], 1) if st["polls"] else 0,
                   "lag_ms_p50_p99": [round(float(np.percentile(lag_ms, q))) for q in (50, 99)] if lag_ms else None,
                   "cache": {k: cache.stats[k] for k in ("hit", "miss", "jump", "no_history")},
                   "history_from_redis": hist.loaded_from_redis}
            print(json.dumps(out), flush=True)
            if args.stats_out:
                with open(args.stats_out, "a") as f:
                    f.write(json.dumps(out) + "\n")
            tick, st, lag_ms = time.time(), defaultdict(float), []
    consumer.close()


if __name__ == "__main__":
    main()
