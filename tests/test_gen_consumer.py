from serving.genrec.consumer import History
from tests.test_genrec_engine import random_trie


def test_history_skips_replays_and_keeps_63(tmp_path):
    trie = random_trie(tmp_path)
    coded = list(trie.codes)
    h = History(client=None, trie=trie)
    h.mem[1] = {"version": -1, "n": 0, "ev": []}
    assert h.apply(1, [(1, coded[1], 0), (0, coded[0], 2), (2, 42, 0)])  # 42 has no code: counts as seen, not as history
    assert h.mem[1] == {"version": 2, "n": 2, "ev": [[coded[0], 2], [coded[1], 0]]}
    assert not h.apply(1, [(1, coded[1], 0), (2, 42, 0)])  # a replayed batch changes nothing
    h.apply(1, [(3 + i, coded[i % len(coded)], 0) for i in range(80)])
    n, tail = h.tail(1)
    assert n == 82 and len(tail) == 63 and h.mem[1]["version"] == 82
