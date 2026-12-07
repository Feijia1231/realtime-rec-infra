import numpy as np
import polars as pl

from offline.semantic_ids import CODES, hierarchical_codes, kmeans, mark_winners, rank_within


def test_most_popular_item_wins_a_shared_code():
    df = pl.DataFrame({"aid": [1, 2, 3, 4], "pop": [5, 9, 9, 1],
                       "a": [0, 0, 0, 1], "b": [0, 0, 0, 0], "c": [0, 0, 0, 0]})
    w = dict(zip(*mark_winners(df).select("aid", "winner")))
    assert w == {1: False, 2: True, 3: False, 4: True}  # 2 and 3 tie on pop: smaller aid wins


def test_kmeans_separates_clear_clusters():
    rng = np.random.default_rng(0)
    x = np.concatenate([rng.normal(0, 0.01, (50, 2)), rng.normal(5, 0.01, (50, 2))]).astype(np.float32)
    labels, _ = kmeans(x, 2, iters=10, seed=1)
    assert len(set(labels[:50])) == 1 and len(set(labels[50:])) == 1 and labels[0] != labels[50]


def test_rank_within_orders_by_popularity_and_caps():
    group = np.array([0, 0, 1, 0, 1])
    pop = np.array([3, 9, 1, 5, 2])
    assert rank_within(group, pop).tolist() == [2, 0, 1, 1, 0]
    big = rank_within(np.zeros(300, dtype=np.int64), np.arange(300)[::-1])
    assert big.max() == CODES - 1 and (big == CODES - 1).sum() == 300 - (CODES - 1)


def test_hierarchical_codes_are_unique_when_groups_are_small():
    rng = np.random.default_rng(0)
    x = rng.normal(size=(2000, 4)).astype(np.float32)
    codes = hierarchical_codes(x, rng.integers(1, 100, 2000), iters=5)
    assert codes[:, 0].max() < CODES - 1
    assert len({tuple(r) for r in codes}) == 2000  # 2000 items, every (a, b) group well under 256
