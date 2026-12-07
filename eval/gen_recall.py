"""Generative retrieval on the week-4 evaluation set (design: docs/design-questions.md Q16-Q17).

For each session: history (block-jump truncated, as the server would hold it) -> one prefill
-> for each target type (click, cart, order) force the type token, then decode a, b, c with
beam search constrained by a trie of real items:
    - scores are log-probabilities over the full vocabulary, illegal tokens removed but not
      renormalised (Q17: probability the model puts on illegal tokens is its uncertainty)
    - each step keeps the best `beam` partial codes per session; the last step's beams,
      best first, are the candidates (each a different item: codes map to winners)
One prefill serves the three types (they share the history cache); only decoding is done 3x.

Marginal gain (Q17): K is fixed, so a channel added after co-visitation gets no slots.
The comparison gives the generative channel a quota q and takes q slots from co-visitation:
    recent + covis[:K-q] + gen[:q] + trending, unique, first K;  q = 0 is today's merge.

    python eval/gen_recall.py --ckpt data/models/gen/step_036000.pt [--limit 10000]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
import torch
import torch.nn.functional as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.recall import (covis_channel, last_closed_window_end, load_neighbours, merge_channels,  # noqa: E402
                         recall, recent_channel, trending_table)
from training.gen_data import A0, B0, C0, CODES, EVENTS_PER_ROW, STRIDE, TYPE0  # noqa: E402
from training.gen_model import GenRec  # noqa: E402

TYPES = ("clicks", "carts", "orders")  # type token 0, 1, 2
MAX_HISTORY = EVENTS_PER_ROW - 1  # 63 events + type, a, b = 255 positions (training saw <= 256)


def kept_events(n: int) -> int:
    """Events the server still holds after n events with block jumps: at 64 drop the oldest 32."""
    return n if n <= MAX_HISTORY else STRIDE + (n - EVENTS_PER_ROW) % STRIDE


class Trie:
    """Legal codes of the generable items (collision winners), as dense masks."""

    def __init__(self, sid_path: str, device: str):
        w = pl.read_parquet(sid_path).filter("winner")
        a, b, c = (w[x].to_numpy().astype(np.int64) for x in "abc")
        self.legal_a = torch.zeros(CODES, dtype=torch.bool)
        self.legal_a[a] = True
        self.legal_b = torch.zeros(CODES, CODES, dtype=torch.bool)
        self.legal_b[a, b] = True
        self.legal_c = torch.zeros(CODES * CODES, CODES, dtype=torch.bool)
        self.legal_c[a * CODES + b, c] = True
        self.aid = torch.full((CODES ** 3,), -1, dtype=torch.int64)
        self.aid[torch.from_numpy((a * CODES + b) * CODES + c)] = torch.from_numpy(w["aid"].to_numpy().astype(np.int64))
        self.legal_a, self.legal_b, self.legal_c = (m.to(device) for m in (self.legal_a, self.legal_b, self.legal_c))
        self.codes = dict(zip(pl.read_parquet(sid_path)["aid"].to_list(),
                              pl.read_parquet(sid_path).select("a", "b", "c").rows()))


def history_tokens(aids: list[int], types: list[int], codes: dict) -> list[int]:
    ev = [(t, codes[a]) for a, t in zip(aids, types) if a in codes]  # no code: not in the model's world
    ev = ev[len(ev) - kept_events(len(ev)):]
    return [tok for t, (a, b, c) in ev for tok in (TYPE0 + t, A0 + a, B0 + b, C0 + c)]


def expand(cache: list, rows: torch.Tensor) -> list:
    return [(k[rows], v[rows]) for k, v in cache]


@torch.no_grad()
def decode(model: GenRec, trie: Trie, hist: torch.Tensor, beam: int) -> dict[str, list[list[int]]]:
    """hist: (S, L) sessions of equal length. Returns per type, per session, aids best first."""
    s = hist.shape[0]
    _, cache = model(hist)  # prefill once, shared by the three types
    out = {}
    for ti, name in enumerate(TYPES):
        lg, c1 = model(torch.full((s, 1), TYPE0 + ti, device=hist.device), cache)
        lp = F.log_softmax(lg[:, -1], -1)[:, A0:A0 + CODES].masked_fill(~trie.legal_a, -torch.inf)
        sa, a = lp.topk(min(beam, int(trie.legal_a.sum())), dim=-1)  # (S, Ba)
        ba = a.shape[1]
        lg, c2 = model((A0 + a).reshape(-1, 1), expand(c1, torch.arange(s, device=a.device).repeat_interleave(ba)))
        lp = F.log_softmax(lg[:, -1], -1)[:, B0:B0 + CODES].masked_fill(~trie.legal_b[a.reshape(-1)], -torch.inf)
        sab, idx = (sa.reshape(-1, 1) + lp).reshape(s, ba * CODES).topk(beam, dim=-1)  # (S, beam)
        par, b = idx // CODES, idx % CODES
        a_sel = a.gather(1, par)
        rows = (torch.arange(s, device=a.device)[:, None] * ba + par).reshape(-1)
        lg, _ = model((B0 + b).reshape(-1, 1), expand(c2, rows))
        lp = F.log_softmax(lg[:, -1], -1)[:, C0:C0 + CODES].masked_fill(
            ~trie.legal_c[(a_sel * CODES + b).reshape(-1)], -torch.inf)
        sc, idx = (sab.reshape(-1, 1) + lp).reshape(s, beam * CODES).topk(beam, dim=-1)
        par, c = idx // CODES, idx % CODES
        code = (a_sel.gather(1, par) * CODES + b.gather(1, par)) * CODES + c
        aid = trie.aid[code.cpu()].numpy()
        ok = torch.isfinite(sc).cpu().numpy()  # fewer legal items than beam: drop the -inf tail
        out[name] = [list(r[m]) for r, m in zip(aid, ok)]
    return out


def generate(model: GenRec, trie: Trie, eval_df: pl.DataFrame, beam: int, batch: int, device: str,
             names: tuple[str, ...] = TYPES) -> dict:
    """Candidates per type. Decodes with the serving engine's shared-prefix beam search
    (tests check it returns the same items as `decode` above, without copying the prefix
    per beam); sessions of different lengths share a batch, padded and masked."""
    from serving.genrec.engine import beam_decode_batch, pad_prefixes
    hists = [history_tokens(a, t, trie.codes) for a, t in zip(eval_df["history_aids"], eval_df["history_types"])]
    cands = {t: [[] for _ in hists] for t in names}
    live = sorted((i for i, h in enumerate(hists) if h), key=lambda i: len(hists[i]))  # similar lengths together: less padding
    for s in range(0, len(live), batch):
        part = live[s:s + batch]
        kvs = [model(torch.tensor([hists[i]], device=device))[1] for i in part]
        prefix, plen = pad_prefixes(kvs)
        for i, res in zip(part, beam_decode_batch(model, trie, prefix, plen, beam, names)):
            for t in names:
                cands[t][i] = res[t][0]
    return cands


def typed_recall(by_type: dict[str, list[list[int]]], eval_df: pl.DataFrame, k: int) -> dict:
    """Each target type scored with its own candidate list."""
    return {t: recall(by_type[t], eval_df, k)[t] for t in TYPES}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ckpt", required=True)
    ap.add_argument("--sid", default="data/semantic_ids/sid.parquet")
    ap.add_argument("--covis", default="data/covis/covis_top20.parquet")
    ap.add_argument("--limit", type=int, default=0, help="first N evaluation sessions (0 = all)")
    ap.add_argument("--beam", type=int, default=128)
    ap.add_argument("--batch", type=int, default=8)
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    t0 = time.time()

    ck = torch.load(args.ckpt, map_location="cpu")
    model = GenRec(ck["args"]["d"], ck["args"]["layers"])
    model.load_state_dict(ck["model"])
    model.to(args.device).eval()
    trie = Trie(args.sid, args.device)
    eval_df = pl.read_parquet("data/eval/week4_eval.parquet")
    if args.limit:
        eval_df = eval_df.head(args.limit)

    gen = generate(model, trie, eval_df, args.beam, args.batch, args.device)
    t_gen = time.time() - t0

    recent = recent_channel(eval_df)
    nbs = load_neighbours(args.covis, "n", {a for r in recent for a in r})
    cv = covis_channel(recent, nbs, recency=True, normalize=True)  # best @20 variant (Q10)
    wins = [last_closed_window_end(t) for t in eval_df["request_ts"]]
    table_ = trending_table("data/parquet/train_events.parquet", set(wins))
    trending = [list(table_.get(w, [])) for w in wins]

    res = {"ckpt": args.ckpt, "step": ck.get("step"), "sessions": eval_df.height, "beam": args.beam,
           "gen_seconds": round(t_gen), "gen_ms_per_session": round(1000 * t_gen / eval_df.height, 2)}
    res["gen_alone"] = {f"@{k}": typed_recall(gen, eval_df, k) for k in (20, args.beam)}
    for k, qs in ((20, (0, 5, 10)), (200, (0, 50, 100))):
        for q in qs:
            merged = {t: [merge_channels([r, c[:k - q], g[:q], tr], k) for r, c, g, tr in zip(recent, cv, gen[t], trending)]
                      for t in TYPES}
            res[f"@{k} recent+covis+gen[q={q}]+trending"] = typed_recall(merged, eval_df, k)
    for key, v in res.items():
        if isinstance(v, dict):
            print(key, json.dumps({t: (x["recall"] if "recall" in x else {tt: y["recall"] for tt, y in x.items()})
                                   for t, x in v.items()}))
        else:
            print(key, v)
    out = Path(args.out or f"eval/results/gen_step{ck.get('step')}_{eval_df.height}.json")
    out.write_text(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
