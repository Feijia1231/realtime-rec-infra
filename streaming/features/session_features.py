"""Per-session real-time features (design: docs/design-questions.md Q8).

Pure Python, no Spark: the streaming job (Spark applyInPandasWithState) and the
12/8 backfill both call `update()`, so both produce exactly the same values.

Features are computed "as of the session's latest event":
    clicks_30m, carts_30m, orders_30m   events of each type in the last 30 min
    distinct_aids_30m                   distinct items in the last 30 min
    mean_gap_s_30m                      mean gap between consecutive events (dwell proxy), -1 if < 2 events
    last_aids                           last 20 aids, oldest first
    version                             seq of the latest event included (Q3)

The gateway must check `last_ts` against request time: if the session has been
idle for more than 30 min, the window counts are stale and should read as 0.
"""

from __future__ import annotations

from dataclasses import dataclass, field

WINDOW_MS = 30 * 60 * 1000
LAST_N = 20
CLICK, CART, ORDER = 0, 1, 2


@dataclass
class SessionState:
    last_seq: int = -1            # highest seq applied; anything <= this is a duplicate
    last_ts: int = 0
    rec_ts: list[int] = field(default_factory=list)     # events inside the 30-min window
    rec_type: list[int] = field(default_factory=list)
    rec_aid: list[int] = field(default_factory=list)
    last_aids: list[int] = field(default_factory=list)  # last LAST_N aids, any age

    def to_tuple(self) -> tuple:
        return (self.last_seq, self.last_ts, self.rec_ts, self.rec_type, self.rec_aid, self.last_aids)

    @classmethod
    def from_tuple(cls, t: tuple) -> "SessionState":
        return cls(t[0], t[1], list(t[2]), list(t[3]), list(t[4]), list(t[5]))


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
        st.last_seq, st.last_ts = seq, ts
        st.rec_ts.append(ts)
        st.rec_type.append(typ)
        st.rec_aid.append(aid)
        st.last_aids.append(aid)
        applied += 1
    if applied == 0:
        return None, dup

    del st.last_aids[:-LAST_N]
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
    }
    return feats, dup
