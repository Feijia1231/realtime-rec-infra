import numpy as np
import polars as pl
import torch

from eval.gen_recall import Trie, decode, history_tokens
from serving.genrec.engine import IDLE_MS, GenEngine, SessionCache, beam_decode
from training.gen_model import GenRec


def random_trie(tmp_path, n=400, seed=0) -> Trie:
    """n items on a small code space, so beams get pruned and some (a, b) groups have several items."""
    rng = np.random.default_rng(seed)
    a, b, c = rng.integers(0, 12, n), rng.integers(0, 6, n), rng.integers(0, 256, n)
    df = (pl.DataFrame({"aid": np.arange(n) + 1000, "a": a, "b": b, "c": c, "pop": rng.integers(1, 50, n)})
          .unique(["a", "b", "c"]).with_columns(cold=False, winner=True))
    df.write_parquet(tmp_path / "sid.parquet")
    return Trie(str(tmp_path / "sid.parquet"), "cpu")


def small_model(seed=0) -> GenRec:
    torch.manual_seed(seed)
    return GenRec(d=32, layers=2, heads=2).eval()


def test_shared_prefix_decoding_matches_the_copying_decoder(tmp_path):
    trie, model = random_trie(tmp_path), small_model()
    aids = list(trie.codes)[:9]
    hist = torch.tensor([history_tokens(aids, [0, 1, 0, 0, 2, 0, 1, 0, 0], trie.codes)])
    _, prefix = model(hist)
    shared = beam_decode(model, trie, prefix, beam=16)
    copied = decode(model, trie, hist, beam=16)
    for t in ("clicks", "carts", "orders"):
        assert shared[t][0] == [int(x) for x in copied[t][0]]


def test_incremental_prefill_equals_a_full_prefill(tmp_path):
    trie, model = random_trie(tmp_path), small_model()
    aids, types = list(trie.codes)[:10], [0] * 10
    cache = SessionCache(model, trie)
    for n in (3, 4, 7, 10):  # requests after 3, 4, 7, 10 events: only the new events are prefilled
        e = cache.update(1, aids[:n], types[:n], now_ms=n)
    _, full = model(torch.tensor([history_tokens(aids, types, trie.codes)]))
    for (k1, v1), (k2, v2) in zip(e.kv, full):
        assert torch.allclose(k1, k2, atol=1e-5) and torch.allclose(v1, v2, atol=1e-5)
    assert cache.stats["miss"] == 1 and cache.stats["hit"] == 3
    assert cache.stats["tokens_prefilled"] == 40 and cache.stats["tokens_without_cache"] == 4 * (3 + 4 + 7 + 10)


def test_block_jump_rebuilds_the_cache(tmp_path):
    trie, model = random_trie(tmp_path), small_model()
    aids = (list(trie.codes) * 2)[:70]
    cache = SessionCache(model, trie)
    cache.update(1, aids[:63], [0] * 63, now_ms=0)
    e = cache.update(1, aids[:64], [0] * 64, now_ms=1)  # 64 events: keep the last 32
    assert cache.stats["jump"] == 1 and e.start == 32 and e.kv[0][0].shape[2] == 4 * 32


def test_ttl_and_lru_eviction(tmp_path):
    trie, model = random_trie(tmp_path), small_model()
    aids = list(trie.codes)[:2]
    cache = SessionCache(model, trie, capacity=2)
    for sid in (1, 2, 3):  # capacity 2: session 1 is least recently used
        cache.update(sid, aids, [0, 0], now_ms=sid)
    assert list(cache.entries) == [2, 3] and cache.stats["evicted_lru"] == 1
    cache.update(9, aids, [0, 0], now_ms=3 + IDLE_MS)  # 30 idle minutes: 2 and 3 expire
    assert list(cache.entries) == [9] and cache.stats["expired_ttl"] == 2


def test_engine_without_coded_history_returns_nothing(tmp_path):
    trie, model = random_trie(tmp_path), small_model()
    out = GenEngine(model, trie, beam=8).recommend(1, [42], [0], now_ms=0)  # 42 has no code
    assert out["candidates"]["clicks"] == ([], [])


def test_batched_decoding_of_different_lengths_matches_one_by_one(tmp_path):
    from serving.genrec.engine import beam_decode_batch, pad_prefixes
    trie, model = random_trie(tmp_path), small_model()
    codes = list(trie.codes)
    hists = [codes[:2], codes[5:12], codes[20:21]]  # 2, 7 and 1 events: padding and masking matter
    kvs = [model(torch.tensor([history_tokens(h, [0] * len(h), trie.codes)]))[1] for h in hists]
    prefix, plen = pad_prefixes(kvs)
    batched = beam_decode_batch(model, trie, prefix, plen, beam=16)
    for kv, got in zip(kvs, batched):
        alone = beam_decode(model, trie, kv, beam=16)
        for t in ("clicks", "carts", "orders"):
            assert got[t][0] == alone[t][0]
            assert np.allclose(got[t][1], alone[t][1], atol=1e-4)


def test_batcher_closes_on_size_or_wait(tmp_path):
    from serving.genrec.batcher import DynamicBatcher
    trie, model = random_trie(tmp_path), small_model()
    codes = list(trie.codes)
    eng = GenEngine(model, trie, beam=8)
    b = DynamicBatcher(eng, max_batch=4, max_wait_ms=200)
    futs = [b.submit(i, codes[i:i + 3], [0, 0, 0], now_ms=0) for i in range(6)]  # 6 at once: 4 + 2
    res = [f.result(timeout=10) for f in futs]
    b.close()
    assert b.batch_sizes == [4, 2]
    direct = GenEngine(model, trie, beam=8).recommend(3, codes[3:6], [0, 0, 0], now_ms=0)
    assert res[3]["candidates"]["clicks"][0] == direct["candidates"]["clicks"][0]


def test_decoding_only_clicks_matches_the_clicks_of_all_types(tmp_path):
    from serving.genrec.engine import beam_decode_batch, pad_prefixes
    trie, model = random_trie(tmp_path), small_model()
    codes = list(trie.codes)
    kvs = [model(torch.tensor([history_tokens(h, [0, 1, 0][:len(h)], trie.codes)]))[1]
           for h in (codes[:3], codes[7:8])]
    prefix, plen = pad_prefixes(kvs)
    every = beam_decode_batch(model, trie, prefix, plen, beam=16)
    clicks = beam_decode_batch(model, trie, prefix, plen, beam=16, names=("clicks",))
    for e, c in zip(every, clicks):
        assert list(c) == ["clicks"] and c["clicks"][0] == e["clicks"][0]


def test_update_tail_across_block_jumps_matches_a_full_prefill(tmp_path):
    from eval.gen_recall import MAX_HISTORY
    trie, model = random_trie(tmp_path), small_model()
    aids = (list(trie.codes) * 3)[:100]
    types = [i % 3 for i in range(100)]
    cache = SessionCache(model, trie)
    for n in (10, 40, 63, 64, 70, 95, 96, 100):  # crosses the jumps at 64 and 96
        ev = [(t, trie.codes[a]) for a, t in zip(aids[:n], types[:n])]
        e = cache.update_tail(1, n, ev[-MAX_HISTORY:], now_ms=n)
    _, full = model(torch.tensor([history_tokens(aids, types, trie.codes)]))
    for (k1, v1), (k2, v2) in zip(e.kv, full):
        assert k1.shape == k2.shape and torch.allclose(k1, k2, atol=1e-5) and torch.allclose(v1, v2, atol=1e-5)
