"""Needs the Redis container (make up). Uses db 15 and flushes it."""

import pytest
import redis

from streaming.redis_sink import write_items, write_sessions


@pytest.fixture
def r():
    client = redis.Redis(db=15, decode_responses=True)
    try:
        client.ping()
    except redis.ConnectionError:
        pytest.skip("Redis not running")
    client.flushdb()
    yield client
    client.flushdb()


def sess(version, clicks):
    return {"session_id": 0, "version": version, "last_ts": 1000 * version, "clicks_30m": clicks,
            "carts_30m": 0, "orders_30m": 0, "distinct_aids_30m": 1, "mean_gap_s_30m": -1.0,
            "ev": b"\x01\x00\x00\x00\x00" + (1000 * version).to_bytes(8, "little")}


def test_session_replay_and_stale_write(r):
    assert write_sessions([sess(5, 15)], r) == (1, 0)
    assert write_sessions([sess(6, 20)], r) == (1, 0)
    assert write_sessions([sess(6, 20)], r) == (0, 1)   # same batch replayed: no change
    assert write_sessions([sess(5, 15)], r) == (0, 1)   # older writer: rejected (Q3)
    assert r.hget("sess:0", "clicks_30m") == "20"
    assert r.hget("sess:0", "version") == "6"
    assert 0 < r.pttl("sess:0") <= 7 * 24 * 3600 * 1000  # Q23: every session key expires


def item(win_end, n):
    return {"aid": 7, "win_end": win_end, "n": n, "clicks_1h": n, "carts_1h": 0, "orders_1h": 0}


def test_item_window_grows_then_moves_on(r):
    write_items([item(3600, 3)], r)
    write_items([item(3600, 5)], r)          # same window, more events: accepted
    assert write_items([item(3600, 3)], r) == (0, 1)   # stale partial value: rejected
    write_items([item(7200, 1)], r)          # next window: accepted even though n is smaller ...
    assert r.hget("item:7", "win_end") == "7200" and r.hget("item:7", "n") == "1"
    assert r.hget("item:7", "p_win_end") == "3600" and r.hget("item:7", "p_clicks_1h") == "5"  # ... old one kept (Q24)
    assert write_items([item(3600, 9)], r) == (1, 0)   # late event for the previous window: updates it
    assert r.hget("item:7", "p_n") == "9" and r.hget("item:7", "n") == "1"
    assert write_items([item(3600, 4)], r) == (0, 1)   # stale partial value of it: rejected
    write_items([item(10800, 2)], r)         # third window: the previous one is now 7200
    assert r.hget("item:7", "p_win_end") == "7200"
    assert write_items([item(3600, 20)], r) == (0, 1)  # older than both: rejected


def counts(aid, win_end, clicks, carts=0, orders=0):
    return {"aid": aid, "win_end": win_end, "clicks_1h": clicks, "carts_1h": carts, "orders_1h": orders}


def test_trending_only_goes_up_and_is_trimmed(r, monkeypatch):
    import streaming.redis_sink as sink
    monkeypatch.setattr(sink, "TRENDING_KEEP", 2)
    assert sink.write_trending([counts(1, 100, 10), counts(2, 100, 5, carts=1)], r) == (2, 0)
    assert sink.write_trending([counts(1, 100, 4)], r) == (0, 1)      # replayed older count: ignored
    assert r.zscore("trending:100", 1) == 10
    assert r.zscore("trending:100", 2) == 5 + 11.5                    # a cart counts 11.5 clicks
    sink.write_trending([counts(3, 100, 1, orders=1)], r)              # 39.2: top, trims the lowest
    assert r.zrevrange("trending:100", 0, -1) == ["3", "2"]
    sink.write_trending([counts(1, 100, 50)], r)                       # trimmed aid returns with full score
    assert r.zrevrange("trending:100", 0, -1) == ["1", "3"]
