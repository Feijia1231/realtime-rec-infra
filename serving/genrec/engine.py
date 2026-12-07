"""Generative-retrieval engine: per-session KV cache + shared-prefix beam search (design: Q18).

Across requests (SessionCache): one KV cache per session_id, LRU by capacity plus a TTL of
30 idle minutes (the gateway starts a new session after 30 idle minutes, so an older cache
is never used again). Between two requests only the new events are prefilled; at a block
jump (64 events -> keep 32) the cache is rebuilt from the remaining events.

Inside a request (beam_decode): all beams share the session's prefix cache, as in vllm-gr
("all beams attend to the same cached prompt"). Each beam keeps only its own suffix
(type, a, b: at most 3 tokens), reordered by parent index every step. Attention scores
over the prefix and over the suffix are computed separately and normalised together, so
the prefix KV is read by every beam but never copied. The offline evaluator copied the
whole prefix once per beam (eval/gen_recall.py); tests check both give the same items.
"""

from __future__ import annotations

import math
import sys
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from pathlib import Path

import torch
import torch.nn.functional as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from eval.gen_recall import MAX_HISTORY, TYPES, Trie, kept_events  # noqa: E402
from training.gen_data import A0, B0, C0, CODES, TYPE0  # noqa: E402
from training.gen_model import GenRec  # noqa: E402

IDLE_MS = 30 * 60 * 1000  # same rule as the gateway's session boundary


@dataclass
class Entry:
    n_events: int   # events with a semantic id seen so far in this session
    start: int      # first of those events the cache holds (0 or a multiple of 32)
    kv: list        # per layer (k, v), each (1, heads, tokens, head_dim)
    last_ms: int    # request time of the last use


class SessionCache:
    def __init__(self, model: GenRec, trie: Trie, capacity: int = 10_000, ttl_ms: int = IDLE_MS):
        self.model, self.trie = model, trie
        self.capacity, self.ttl_ms = capacity, ttl_ms
        self.entries: OrderedDict[int, Entry] = OrderedDict()  # least recently used first
        self.stats: Counter = Counter()
        self.device = next(model.parameters()).device

    def _tokens(self, events: list[tuple[int, tuple[int, int, int]]]) -> torch.Tensor:
        toks = [x for t, (a, b, c) in events for x in (TYPE0 + t, A0 + a, B0 + b, C0 + c)]
        return torch.tensor([toks], device=self.device)

    def update(self, session_id: int, aids: list[int], types: list[int], now_ms: int) -> Entry | None:
        """Bring the session's cache up to date with its full event list; None if no event has a code."""
        ev = [(t, self.trie.codes[a]) for a, t in zip(aids, types) if a in self.trie.codes]
        return self.update_tail(session_id, len(ev), ev[-MAX_HISTORY:], now_ms)

    @torch.no_grad()
    def update_tail(self, session_id: int, n: int, tail: list[tuple[int, tuple[int, int, int]]],
                    now_ms: int) -> Entry | None:
        """Same as update(), from what the model can see: the count n of coded events and the
        last min(n, 63) of them as (type, (a, b, c)). Block jumps keep at most 63 events, so
        this is all the async consumer (Q21) has to store per session."""
        self._expire(now_ms)
        if n == 0:
            self.stats["no_history"] += 1
            return None
        assert len(tail) == min(n, MAX_HISTORY)
        ev = tail[len(tail) - kept_events(n):]  # the events the model sees, oldest first
        start = n - kept_events(n)
        e = self.entries.pop(session_id, None)
        self.stats["tokens_without_cache"] += 4 * (n - start)  # what a cache-less server would prefill
        if e is not None and e.start == start and e.n_events <= n:
            new = ev[len(ev) - (n - e.n_events):] if n > e.n_events else []
            if new:
                _, e.kv = self.model(self._tokens(new), e.kv)
                self.stats["tokens_prefilled"] += 4 * len(new)
            self.stats["hit"] += 1
        else:
            self.stats["jump" if e is not None and e.start != start else "miss"] += 1
            _, kv = self.model(self._tokens(ev))
            e = Entry(n_events=n, start=start, kv=kv, last_ms=now_ms)
            self.stats["tokens_prefilled"] += 4 * (n - start)
        e.n_events, e.last_ms = n, now_ms
        self.entries[session_id] = e  # most recently used: end of the order
        while len(self.entries) > self.capacity:
            self.entries.popitem(last=False)
            self.stats["evicted_lru"] += 1
        return e

    def _expire(self, now_ms: int) -> None:
        # entries are in last-use order and requests arrive in time order, so expired ones are at the front
        while self.entries:
            sid, e = next(iter(self.entries.items()))
            if now_ms - e.last_ms < self.ttl_ms:
                break
            del self.entries[sid]
            self.stats["expired_ttl"] += 1


def _beam_step(model: GenRec, tok: torch.Tensor, pos: torch.Tensor, prefix: list, plen: torch.Tensor,
               suffix: list | None) -> tuple[torch.Tensor, list]:
    """One decoding step for S sessions x R beam rows; each session's rows share its prefix.

    tok: (S, R) new token per row; pos: (S,) its position; prefix: per layer (k, v), each
    (S, H, Lmax, Dh), padded to the longest prefix in the batch; plen: (S,) real prefix
    lengths (padding is masked); suffix: per layer (k, v), each (S, R, H, s, Dh), the rows'
    own earlier new tokens. Mirrors Block.forward (same weights), with attention split into
    a prefix part (read by every row of the session, never copied per row) and a suffix part,
    normalised together by one softmax.
    """
    x = model.tok(tok) + model.pos(pos)[:, None]
    s_, r, d = x.shape
    pad = torch.arange(prefix[0][0].shape[2], device=x.device)[None, :] >= plen[:, None]  # (S, Lmax)
    new_suffix = []
    for i, blk in enumerate(model.blocks):
        h = blk.heads
        q, k, v = blk.qkv(blk.ln1(x)).view(s_, r, 3, h, d // h).unbind(2)  # each (S, R, H, Dh)
        ks, vs = k[:, :, :, None], v[:, :, :, None]
        if suffix is not None:
            ks, vs = torch.cat([suffix[i][0], ks], 3), torch.cat([suffix[i][1], vs], 3)
        kp, vp = prefix[i]
        scale = 1.0 / math.sqrt(d // h)
        sp = (torch.einsum("srhd,shld->srhl", q, kp) * scale).masked_fill(pad[:, None, None, :], -torch.inf)
        ss = torch.einsum("srhd,srhtd->srht", q, ks) * scale
        p = torch.softmax(torch.cat([sp, ss], -1), -1)
        lmax = kp.shape[2]
        att = (torch.einsum("srhl,shld->srhd", p[..., :lmax], vp)
               + torch.einsum("srht,srhtd->srhd", p[..., lmax:], vs))
        x = x + blk.proj(att.reshape(s_, r, d))
        x = x + blk.mlp(blk.ln2(x))
        new_suffix.append((ks, vs))
    return model.head(model.ln(x)), new_suffix


def _reorder(suffix: list, rows: torch.Tensor) -> list:
    """rows: (S, R_new) row index within each session; suffixes only (<= 3 tokens per row)."""
    sel = torch.arange(rows.shape[0], device=rows.device)[:, None]
    return [(k[sel, rows], v[sel, rows]) for k, v in suffix]


def pad_prefixes(kvs: list[list]) -> tuple[list, torch.Tensor]:
    """Per-session caches (per layer (k, v), each (1, H, L, Dh)) -> padded (S, H, Lmax, Dh) + lengths.
    One copy per session per batch; inside the batch no row copies it again."""
    lens = [kv[0][0].shape[2] for kv in kvs]
    lmax, dev = max(lens), kvs[0][0][0].device
    out = []
    for layer in range(len(kvs[0])):
        h, dh = kvs[0][layer][0].shape[1], kvs[0][layer][0].shape[3]
        k = torch.zeros(len(kvs), h, lmax, dh, device=dev)
        v = torch.zeros_like(k)
        for j, kv in enumerate(kvs):
            k[j, :, : lens[j]], v[j, :, : lens[j]] = kv[layer][0][0], kv[layer][1][0]
        out.append((k, v))
    return out, torch.tensor(lens, device=dev)


@torch.no_grad()
def beam_decode_batch(model: GenRec, trie: Trie, prefix: list, plen: torch.Tensor,
                      beam: int = 128, names: tuple[str, ...] = TYPES) -> list[dict[str, tuple[list[int], list[float]]]]:
    """Candidates per session and target type, best first, with log-probability scores.
    Rows per session: the requested types (default all three), each with its own beams, over the same prefix."""
    s_, nt, dev = plen.shape[0], len(names), plen.device
    tid = torch.tensor([TYPES.index(n) for n in names], device=dev)
    types = torch.arange(nt, device=dev)
    lg, suf = _beam_step(model, (TYPE0 + tid).expand(s_, nt), plen, prefix, plen, None)
    lp = F.log_softmax(lg, -1)[..., A0:A0 + CODES].masked_fill(~trie.legal_a, -torch.inf)
    sa, a = lp.topk(min(beam, int(trie.legal_a.sum())), dim=-1)  # (S, 3, Ba)
    ba = a.shape[2]
    suf = _reorder(suf, types.repeat_interleave(ba).expand(s_, nt * ba))

    lg, suf = _beam_step(model, A0 + a.reshape(s_, -1), plen + 1, prefix, plen, suf)
    lp = F.log_softmax(lg, -1)[..., B0:B0 + CODES].masked_fill(~trie.legal_b[a.reshape(s_, -1)], -torch.inf)
    sab, idx = (sa.reshape(s_, -1, 1) + lp).reshape(s_, nt, ba * CODES).topk(beam, dim=-1)
    par, b = idx // CODES, idx % CODES  # (S, 3, beam)
    a_sel = a.gather(2, par)
    suf = _reorder(suf, (types[:, None] * ba + par).reshape(s_, -1))

    lg, _ = _beam_step(model, B0 + b.reshape(s_, -1), plen + 2, prefix, plen, suf)
    lp = F.log_softmax(lg, -1)[..., C0:C0 + CODES].masked_fill(
        ~trie.legal_c[(a_sel * CODES + b).reshape(s_, -1)], -torch.inf)
    sc, idx = (sab.reshape(s_, -1, 1) + lp).reshape(s_, nt, beam * CODES).topk(beam, dim=-1)
    par, c = idx // CODES, idx % CODES
    code = (a_sel.gather(2, par) * CODES + b.gather(2, par)) * CODES + c
    aid, sc = trie.aid[code.cpu()].numpy(), sc.cpu().numpy()
    out = []
    for j in range(s_):
        res = {}
        for ti, name in enumerate(names):
            ok = sc[j, ti] > -math.inf
            res[name] = ([int(x) for x in aid[j, ti][ok]], [float(x) for x in sc[j, ti][ok]])
        out.append(res)
    return out


def beam_decode(model: GenRec, trie: Trie, prefix: list, beam: int = 128) -> dict:
    """One session (a batch of 1)."""
    return beam_decode_batch(model, trie, prefix, torch.tensor([prefix[0][0].shape[2]], device=prefix[0][0].device),
                             beam)[0]


class GenEngine:
    """Update the session caches, then decode the batch; timings for the measurements (Q18)."""

    def __init__(self, model: GenRec, trie: Trie, beam: int = 128, capacity: int = 10_000):
        self.model, self.trie, self.beam = model, trie, beam
        self.cache = SessionCache(model, trie, capacity)

    def recommend(self, session_id: int, aids: list[int], types: list[int], now_ms: int) -> dict:
        return self.recommend_batch([(session_id, aids, types, now_ms)])[0]

    def recommend_batch(self, reqs: list[tuple[int, list[int], list[int], int]]) -> list[dict]:
        """reqs: (session_id, aids, types, now_ms). Prefill per session (different new-token
        counts), then one decode for every session that has a history."""
        t0 = time.perf_counter()
        entries = [self.cache.update(*r) for r in reqs]
        t1 = time.perf_counter()
        live = [j for j, e in enumerate(entries) if e is not None]
        empty = {t: ([], []) for t in TYPES}
        cands = [empty] * len(reqs)
        if live:
            prefix, plen = pad_prefixes([entries[j].kv for j in live])
            for j, c in zip(live, beam_decode_batch(self.model, self.trie, prefix, plen, self.beam)):
                cands[j] = c
        t2 = time.perf_counter()
        return [{"candidates": c, "prefill_ms": 1000 * (t1 - t0), "decode_ms": 1000 * (t2 - t1),
                 "batch": len(reqs)} for c in cands]
