import numpy as np
import polars as pl
import torch

from eval.gen_recall import Trie, decode, history_tokens, kept_events
from training.gen_data import A0, B0, C0, CTX, TYPE0, VOCAB, event_tokens, windows
from training.gen_model import GenRec


def test_block_jump_matches_training_windows():
    assert [kept_events(n) for n in (1, 63, 64, 65, 95, 96, 130)] == [1, 63, 32, 33, 63, 32, 34]
    # every history the server holds when predicting event j of a session of n events is
    # the prefix of some training row: same start, and the row reaches event j
    for n in range(2, 300):
        rows = windows(n)
        for j in range(1, n):
            start = j - kept_events(j)
            assert any(s == start and e > j for s, e in rows), (n, j)


def test_event_tokens_layout():
    t = event_tokens(np.array([0, 2]), np.array([1, 3]), np.array([4, 5]), np.array([6, 7]))
    assert t.tolist() == [TYPE0, A0 + 1, B0 + 4, C0 + 6, TYPE0 + 2, A0 + 3, B0 + 5, C0 + 7]


def test_kv_cache_gives_the_same_logits_as_a_full_forward():
    torch.manual_seed(0)
    m = GenRec(d=32, layers=2, heads=2).eval()
    x = torch.randint(1, VOCAB, (3, 10))
    full, _ = m(x)
    _, cache = m(x[:, :7])
    step = []
    for i in range(7, 10):
        lg, cache = m(x[:, i:i + 1], cache)
        step.append(lg[:, -1])
    assert torch.allclose(full[:, 7:], torch.stack(step, 1), atol=1e-5)


def make_trie(tmp_path) -> Trie:
    sid = pl.DataFrame({"aid": [10, 11, 12, 13], "a": [1, 1, 4, 1], "b": [2, 2, 0, 2], "c": [3, 5, 0, 3],
                        "pop": [9, 8, 7, 1], "cold": [False] * 4, "winner": [True, True, True, False]})
    sid.write_parquet(tmp_path / "sid.parquet")
    return Trie(str(tmp_path / "sid.parquet"), "cpu")


def test_constrained_decoding_returns_only_real_items(tmp_path):
    trie = make_trie(tmp_path)
    torch.manual_seed(0)
    m = GenRec(d=32, layers=2, heads=2).eval()  # untrained: scores are arbitrary, legality is not
    hist = torch.tensor([history_tokens([10, 12], [0, 1], trie.codes)] * 2)
    out = decode(m, trie, hist, beam=8)
    for t in ("clicks", "carts", "orders"):
        for cands in out[t]:
            assert sorted(cands) == [10, 11, 12]  # 3 generable items; 13 lost its collision to 10


def test_history_skips_items_without_codes(tmp_path):
    trie = make_trie(tmp_path)
    assert history_tokens([10, 999], [0, 0], trie.codes) == [TYPE0, A0 + 1, B0 + 2, C0 + 3]
    assert CTX == 256
