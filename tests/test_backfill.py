import numpy as np

from offline.backfill import HOUR_MS, session_rows

H = HOUR_MS


def session(k):
    # seq, aid, ts, type: views 1, 2, 1, then (answer) clicks 3, carts 2, orders 9
    seq = [0, 1, 2, 3, 4, 5]
    aid = [1, 2, 1, 3, 2, 9]
    ts = [10 * H, 10 * H + 60_000, 10 * H + 120_000, 10 * H + 180_000, 10 * H + 240_000, 11 * H]
    typ = [0, 0, 0, 0, 1, 2]
    return {"session_id": 5, "k": k, "events": (seq, aid, ts, typ),
            "next_click": 3, "carts": {2}, "orders": {9}}


def test_point_in_time_and_labels():
    neighbours = {1: ([3, 7], [10.0, 5.0]), 2: ([9], [4.0])}
    trending = {10 * H: [8, 3]}
    r = session_rows(session(3), neighbours, trending, sample=False, rng=np.random.default_rng(0))
    rows = {a: i for i, a in enumerate(r["aid"])}
    assert r["request_ts"][0] == 10 * H + 120_000          # last history event, not later
    assert r["s_clicks_30m"][0] == 3                        # only the 3 history events
    assert r["win_end"][0] == 10 * H                        # last closed hour before the request
    assert list(r["aid"][:2]) == [1, 2]                     # recent aids first, most recent first
    i3, i2, i9 = rows[3], rows[2], rows[9]
    assert r["y_click"][i3] == 1 and r["src_covis"][i3] == 1 and r["src_trending"][i3] == 1
    assert r["y_cart"][i2] == 1 and r["views"][i2] == 1 and r["secs_since_view"][i2] == 60.0
    assert r["y_order"][i9] == 1 and r["covis_hits"][i9] == 1
    # the future cart of aid 2 (event 4) must not count as a view or a cart
    assert r["views"][rows[1]] == 2 and r["n_clicked"][rows[1]] == 2
    assert r["n_carted"][i2] == 0 and r["secs_since_buy"][i2] == -1.0


def test_sampling_keeps_positives_and_drops_misses():
    rng = np.random.default_rng(0)
    neighbours = {1: ([3] + list(range(100, 140)), [10.0] + [1.0] * 40)}
    r = session_rows(session(3), neighbours, {}, sample=True, rng=rng)
    assert sum(r["y_click"]) == 1 and sum(r["y_cart"]) == 1
    assert len(r["aid"]) <= 2 + 1 + 20                      # positives (3, 2; 9 not retrieved) + 20 negatives
    miss = session(3)
    miss.update(next_click=999, carts={998}, orders=set())
    assert session_rows(miss, {}, {}, sample=True, rng=rng) is None
