from streaming.features.session_features import CART, CLICK, ORDER, WINDOW_MS, SessionState, update

MIN = 60_000


def test_counts_and_version():
    st = SessionState()
    feats, dup = update(st, [(0, 0, 10, CLICK), (1, MIN, 11, CLICK), (2, 2 * MIN, 10, CART)])
    assert dup == 0
    assert feats["version"] == 2
    assert (feats["clicks_30m"], feats["carts_30m"], feats["orders_30m"]) == (2, 1, 0)
    assert feats["distinct_aids_30m"] == 2
    assert feats["mean_gap_s_30m"] == 60.0
    assert feats["last_aids"] == "10,11,10"


def test_replayed_batch_is_skipped():
    st = SessionState()
    batch = [(0, 0, 10, CLICK), (1, MIN, 11, ORDER)]
    first, _ = update(st, batch)
    again, dup = update(st, batch)          # same batch after a crash
    assert again is None and dup == 2       # nothing new, nothing double counted
    assert first["orders_30m"] == 1


def test_out_of_order_and_duplicates_within_a_batch():
    st = SessionState()
    feats, dup = update(st, [(1, MIN, 11, CLICK), (0, 0, 10, CLICK), (1, MIN, 11, CLICK)])
    assert dup == 1
    assert feats["clicks_30m"] == 2 and feats["last_aids"] == "10,11"


def test_window_drops_old_events_but_keeps_last_aids():
    st = SessionState()
    update(st, [(0, 0, 10, CLICK)])
    feats, _ = update(st, [(1, WINDOW_MS + 1, 11, CLICK)])   # first event is now > 30 min old
    assert feats["clicks_30m"] == 1
    assert feats["mean_gap_s_30m"] == -1.0
    assert feats["last_aids"] == "10,11"


def test_equal_timestamps_are_both_counted():
    st = SessionState()
    feats, _ = update(st, [(0, 5, 10, ORDER), (1, 5, 11, ORDER)])   # one checkout, two items (Q5)
    assert feats["orders_30m"] == 2


def test_last_aids_capped_at_20():
    st = SessionState()
    feats, _ = update(st, [(i, i * 1000, i, CLICK) for i in range(25)])
    assert feats["last_aids"].split(",") == [str(i) for i in range(5, 25)]


def test_state_round_trip():
    st = SessionState()
    update(st, [(0, 0, 10, CLICK)])
    st2 = SessionState.from_tuple(st.to_tuple())
    feats, _ = update(st2, [(1, MIN, 11, CLICK)])
    assert feats["clicks_30m"] == 2
