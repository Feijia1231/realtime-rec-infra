import numpy as np
import polars as pl

from eval.build_eval_set import WEEK4_START_MS, cut_session, labels
from eval.recall import last_closed_window_end, merge, recall, unique

W = WEEK4_START_MS


def test_cut_is_in_week4_and_leaves_history():
    rng = np.random.default_rng(0)
    ts = np.array([W - 100, W - 50, W + 10, W + 20])
    for _ in range(50):
        k = cut_session(ts, rng)
        assert k in (2, 3)            # first answer event at or after week-4 start
    assert cut_session(np.array([W + 1]), rng) is None       # no history possible
    assert cut_session(np.array([W - 2, W - 1]), rng) is None  # nothing in week 4


def test_labels_next_click_and_unique_buys():
    click, carts, orders = labels([5, 6, 6, 7, 8], [1, 0, 1, 1, 2])
    assert click == 6 and carts == [5, 6, 7] and orders == [8]


def test_recall_formula():
    df = pl.DataFrame({
        "next_click": [1, None],
        "carts": [[2, 3], []],
        "orders": [list(range(100, 130)), [9]],
    })
    cands = [[1, 2] + list(range(100, 125)), [9]]
    r = recall(cands, df, k=20)
    assert r["clicks"]["recall"] == 1.0 and r["clicks"]["sessions"] == 1   # session 2 has no click
    assert r["carts"]["recall"] == 0.5 and r["carts"]["sessions"] == 1     # empty truth left out
    # orders: session 1 has 18 of its 30 in the top 20 -> 18 / min(20, 30); session 2: 1 / 1
    assert r["orders"]["recall"] == round((18 + 1) / (20 + 1), 4)


def test_merge_matches_gateway():
    assert unique([3, 1, 3, 2]) == [3, 1, 2]
    assert merge([333, 205, 101], [333, 7], 10) == [333, 205, 101, 7]
    assert merge([1, 2, 3], [7], 2) == [1, 2]
    assert last_closed_window_end(3 * 3_600_000 + 5) == 3 * 3_600_000


def test_covis_scoring_sum_recency_norm():
    from eval.recall import covis_channel
    nbs = {1: ([7, 8], [100.0, 50.0]),   # recent aid 1 (most recent): a popular item, big counts
           2: ([9, 7], [4.0, 2.0])}      # recent aid 2: a niche item, small counts
    # plain sum: 7 = 100 + 2 = 102 > 8 = 50 > 9 = 4
    assert covis_channel([[1, 2]], nbs, recency=False, normalize=False)[0] == [7, 8, 9]
    # normalised: 7 = 1 + 0.5, 9 = 1.0, 8 = 0.5 -> the niche aid's best neighbour moves up
    assert covis_channel([[1, 2]], nbs, recency=False, normalize=True)[0] == [7, 9, 8]
    # recency: aid 2 is one step older (weight 0.9526): 9 = 0.9526 still beats 8 = 0.5;
    # 7 = 1.0 + 0.9526 x 0.5
    assert covis_channel([[1, 2]], nbs, recency=True, normalize=True)[0] == [7, 9, 8]
    assert covis_channel([[3]], nbs, recency=True, normalize=True)[0] == []   # no neighbours
