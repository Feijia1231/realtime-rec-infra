"""Versioned, idempotent writes to Redis (design: docs/design-questions.md Q1-Q3).

Every write is a full value (HSET, never HINCRBY) plus a version, applied by a
Lua script so read-compare-write is atomic:
    sess:{session_id}  written only if version (last seq) > stored version
    item:{aid}         two windows (Q24): the newest (win_end, n, counts) and the one before
                       (p_win_end, p_n, p_counts); each moves only forward, as (win_end, n)
    trending:{win_end} sorted set aid -> score, ZADD GT (a score only goes up),
                       trimmed to the top TRENDING_KEEP per window
A replayed batch therefore rewrites the same values, and an older writer
(a zombie job, or the backfill) can never move a key backwards.
"""

from __future__ import annotations

import redis

from streaming.features.item_features import trending_score

TRENDING_KEEP = 1000   # the gateway reads the top 200; all (hour, aid) pairs would be 82.4M members

SESSION_CAS = """
local old = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
if tonumber(ARGV[1]) > old then
  redis.call('HSET', KEYS[1], 'version', ARGV[1], unpack(ARGV, 2))
  return 1
end
return 0
"""

# Q24: keep the newest window and the one before it, so the gateway can read the last CLOSED
# hour while Spark already counts the open one. Which is which is decided by win_end, never by
# position: an item quiet since the last hour still has that hour as its newest window.
# ARGV: win_end, n, then the ITEM_FIELDS values (no names) in order.
ITEM_CAS = """
local h = redis.call('HMGET', KEYS[1], 'win_end', 'n', 'p_win_end', 'p_n',
                     'clicks_1h', 'carts_1h', 'orders_1h')
local w, n = tonumber(h[1] or '-1'), tonumber(h[2] or '-1')
local pw, pn = tonumber(h[3] or '-1'), tonumber(h[4] or '-1')
local nw, nn = tonumber(ARGV[1]), tonumber(ARGV[2])
local function set_cur()
  redis.call('HSET', KEYS[1], 'win_end', ARGV[1], 'n', ARGV[2],
             'clicks_1h', ARGV[3], 'carts_1h', ARGV[4], 'orders_1h', ARGV[5])
end
local function set_prev(a, b, c1, c2, c3)
  redis.call('HSET', KEYS[1], 'p_win_end', a, 'p_n', b, 'p_clicks_1h', c1, 'p_carts_1h', c2, 'p_orders_1h', c3)
end
if nw > w then
  if w >= 0 then set_prev(h[1], h[2], h[5], h[6], h[7]) end  -- the newest becomes the one before
  set_cur()
  return 1
elseif nw == w then
  if nn >= n then set_cur() return 1 end
  return 0
elseif nw > pw or (nw == pw and nn >= pn) then
  set_prev(ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5])  -- a late update of an older window
  return 1
end
return 0
"""

# last_aids is not written: the gateway takes the last 20 aids from ev (Q23, saves memory)
SESSION_FIELDS = ("last_ts", "clicks_30m", "carts_30m", "orders_30m",
                  "distinct_aids_30m", "mean_gap_s_30m", "ev")
SESSION_TTL_MS = 7 * 24 * 3600 * 1000  # = session_features.IDLE_MS (Q23); wall clock, so replays don't shrink

# As SESSION_CAS, plus the key's TTL on every accepted write (ARGV[2] = ttl ms)
SESSION_CAS_TTL = """
local old = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
if tonumber(ARGV[1]) > old then
  redis.call('HSET', KEYS[1], 'version', ARGV[1], unpack(ARGV, 3))
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
"""
ITEM_FIELDS = ("clicks_1h", "carts_1h", "orders_1h")


def _flatten(row, names) -> list:
    out = []
    for k in names:
        out += [k, row[k]]
    return out


def write_sessions(rows, client: redis.Redis, chunk: int = 1000) -> tuple[int, int]:
    """rows: iterable of mappings with session_id, version and SESSION_FIELDS.
    Returns (written, skipped_as_stale)."""
    script = client.register_script(SESSION_CAS_TTL)
    written = skipped = 0
    pipe = client.pipeline(transaction=False)
    pending = 0

    def flush():
        nonlocal written, skipped, pending
        for r in pipe.execute():
            written += r
            skipped += 1 - r
        pending = 0

    for row in rows:
        script(keys=[f"sess:{row['session_id']}"],
               args=[row["version"], SESSION_TTL_MS, *_flatten(row, SESSION_FIELDS)], client=pipe)
        pending += 1
        if pending >= chunk:
            flush()
    if pending:
        flush()
    return written, skipped


def write_items(rows, client: redis.Redis, chunk: int = 1000) -> tuple[int, int]:
    """rows: iterable of mappings with aid, win_end, n and ITEM_FIELDS."""
    script = client.register_script(ITEM_CAS)
    written = skipped = 0
    pipe = client.pipeline(transaction=False)
    pending = 0

    def flush():
        nonlocal written, skipped, pending
        for r in pipe.execute():
            written += r
            skipped += 1 - r
        pending = 0

    for row in rows:
        script(keys=[f"item:{row['aid']}"],
               args=[row["win_end"], row["n"], *(row[f] for f in ITEM_FIELDS)], client=pipe)
        pending += 1
        if pending >= chunk:
            flush()
    if pending:
        flush()
    return written, skipped


def write_trending(rows, client: redis.Redis, chunk: int = 1000) -> tuple[int, int]:
    """rows: iterable of mappings with aid, win_end, clicks_1h, carts_1h, orders_1h.

    Window counts only grow, so a full score that is lower than the stored one is stale
    (a replayed batch): ZADD GT ignores it. Trimming is safe for the same reason as Q2:
    a trimmed aid comes back with its full score on its next update.
    Returns (written, skipped)."""
    written = skipped = 0
    keys = set()
    pipe = client.pipeline(transaction=False)
    pending = 0

    def flush():
        nonlocal written, skipped, pending
        for r in pipe.execute():
            written += r
            skipped += 1 - r
        pending = 0

    for row in rows:
        key = f"trending:{row['win_end']}"
        keys.add(key)
        score = trending_score(row["clicks_1h"], row["carts_1h"], row["orders_1h"])
        # CH: return 1 if the member was added or its score changed, 0 otherwise
        pipe.zadd(key, {row["aid"]: score}, gt=True, ch=True)
        pending += 1
        if pending >= chunk:
            flush()
    if pending:
        flush()
    for key in keys:
        pipe.zremrangebyrank(key, 0, -(TRENDING_KEEP + 1))
    pipe.execute()
    return written, skipped
