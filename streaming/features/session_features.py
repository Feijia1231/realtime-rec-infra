"""Per-session real-time features (design: docs/design-questions.md Q8).

Pure Python, no Spark: the streaming job (Spark applyInPandasWithState) and the
12/8 backfill both call `update()`, so both produce exactly the same values.

Features are computed "as of the session's latest event":
    clicks_30m, carts_30m, orders_30m   events of each type in the last 30 min
    distinct_aids_30m                   distinct items in the last 30 min
    mean_gap_s_30m                      mean gap between consecutive events (dwell proxy), -1 if < 2 events
    last_aids                           last 20 aids, oldest first
    ev                                  last 100 events packed: per event little-endian int32 aid,
                                        uint8 type, int64 ts (13 bytes), oldest first (Q23)
    version                             seq of the latest event included (Q3)

History reset (Q23): an event more than IDLE_MS after the previous one starts from an empty
state, as Spark does when the session's state times out (event time) and as the gateway sees
it when sess:{id} has expired. Keeping the rule here makes Spark and the backfill agree.

The gateway must check `last_ts` against request time: if the session has been
idle for more than 30 min, the window counts are stale and should read as 0.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import struct

WINDOW_MS = 30 * 60 * 1000
LAST_N = 20
HIST_N = 100                          # Q23: 100 events, no significant recall loss vs the whole history
IDLE_MS = 7 * 24 * 3600 * 1000        # Q23: state timeout = Redis TTL of sess:{id}
EV = struct.Struct("<iBq")            # aid, type, ts
CLICK, CART, ORDER = 0, 1, 2


@dataclass
class SessionState:
    last_seq: int = -1            # highest seq applied; anything <= this is a duplicate
    last_ts: int = 0
    rec_ts: list[int] = field(default_factory=list)     # events inside the 30-min window
    rec_type: list[int] = field(default_factory=list)
    rec_aid: list[int] = field(default_factory=list)
    last_aids: list[int] = field(default_factory=list)  # last LAST_N aids, any age
    hist_ts: list[int] = field(default_factory=list)    # last HIST_N events, any age (Q23)
    hist_type: list[int] = field(default_factory=list)
    hist_aid: list[int] = field(default_factory=list)

    def to_tuple(self) -> tuple:
        return (self.last_seq, self.last_ts, self.rec_ts, self.rec_type, self.rec_aid, self.last_aids,
                self.hist_ts, self.hist_type, self.hist_aid)

    @classmethod
    def from_tuple(cls, t: tuple) -> "SessionState":
        return cls(t[0], t[1], *(list(x) for x in t[2:9]))


def pack_events(aids: list[int], types: list[int], ts: list[int]) -> bytes:
    return b"".join(EV.pack(a, t, x) for a, t, x in zip(aids, types, ts))


def unpack_events(v: bytes) -> list[tuple[int, int, int]]:
    """(aid, type, ts) oldest first."""
    return [EV.unpack_from(v, i) for i in range(0, len(v), EV.size)]


def update(st: SessionState, events: list[tuple[int, int, int, int]]) -> tuple[dict | None, int]:
    """Apply new events (seq, ts, aid, type) to the state.

    Returns (features or None if nothing new, number of duplicates skipped).
    Events may arrive in any order or more than once; they are applied in seq order
    and each seq at most once (dedup on the event id (session_id, seq)).
    """
    dup = 0
    applied = 0
    for seq, ts, aid, typ in sorted(events):
        if seq <= st.last_seq:
            dup += 1
            continue
        if st.last_seq >= 0 and ts - st.last_ts > IDLE_MS:
            # the state would have timed out: same as a new session, except seq keeps counting
            st.rec_ts, st.rec_type, st.rec_aid, st.last_aids = [], [], [], []
            st.hist_ts, st.hist_type, st.hist_aid = [], [], []
        st.last_seq, st.last_ts = seq, ts
        st.rec_ts.append(ts)
        st.rec_type.append(typ)
        st.rec_aid.append(aid)
        st.last_aids.append(aid)
        st.hist_ts.append(ts)
        st.hist_type.append(typ)
        st.hist_aid.append(aid)
        applied += 1
    if applied == 0:
        return None, dup

    del st.last_aids[:-LAST_N]
    del st.hist_ts[:-HIST_N], st.hist_type[:-HIST_N], st.hist_aid[:-HIST_N]
    # keep only events in (last_ts - 30 min, last_ts]
    cut = 0
    while cut < len(st.rec_ts) and st.rec_ts[cut] <= st.last_ts - WINDOW_MS:
        cut += 1
    del st.rec_ts[:cut], st.rec_type[:cut], st.rec_aid[:cut]

    n = len(st.rec_ts)
    gaps = [(b - a) / 1000 for a, b in zip(st.rec_ts, st.rec_ts[1:])]
    feats = {
        "version": st.last_seq,
        "last_ts": st.last_ts,
        "clicks_30m": st.rec_type.count(CLICK),
        "carts_30m": st.rec_type.count(CART),
        "orders_30m": st.rec_type.count(ORDER),
        "distinct_aids_30m": len(set(st.rec_aid)),
        "mean_gap_s_30m": round(sum(gaps) / len(gaps), 3) if n >= 2 else -1.0,
        "last_aids": ",".join(map(str, st.last_aids)),
        "ev": pack_events(st.hist_aid, st.hist_type, st.hist_ts),
    }
    return feats, dup
