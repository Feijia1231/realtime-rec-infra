"""Small decoder-only model over semantic-id tokens, trained with plain PyTorch (Q16).

GPT-style: causal self-attention, next-token loss on every position of every row (each
row teaches up to 255 predictions, not just the last one), padding ignored. The loss
includes type tokens, so the model also learns to predict the next action.

    python training/gen_model.py --steps 10            # time 10 steps
    python training/gen_model.py --steps 0 --ckpt-dir data/models/gen   # one epoch, checkpoints
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from training.gen_data import CTX, PAD, VOCAB  # noqa: E402


class Block(nn.Module):
    def __init__(self, d: int, heads: int):
        super().__init__()
        self.heads = heads
        self.ln1, self.ln2 = nn.LayerNorm(d), nn.LayerNorm(d)
        self.qkv, self.proj = nn.Linear(d, 3 * d), nn.Linear(d, d)
        self.mlp = nn.Sequential(nn.Linear(d, 4 * d), nn.GELU(), nn.Linear(4 * d, d))

    def forward(self, x: torch.Tensor, cache: tuple | None = None) -> tuple[torch.Tensor, tuple]:
        """cache = (k, v) of earlier positions, each (batch, heads, past, head_dim). Without a
        cache: a whole sequence (training, prefill). With one: new tokens appended after it
        (one token while decoding, several for an incremental prefill)."""
        b, t, d = x.shape
        q, k, v = self.qkv(self.ln1(x)).view(b, t, 3, self.heads, d // self.heads).permute(2, 0, 3, 1, 4)
        mask = None
        if cache is not None:
            past = cache[0].shape[2]
            k, v = torch.cat([cache[0], k], dim=2), torch.cat([cache[1], v], dim=2)
            if t > 1:  # several new tokens (incremental prefill): new token i sees the cache and new tokens <= i
                mask = torch.ones(t, past + t, dtype=torch.bool, device=x.device).tril(diagonal=past)
        att = F.scaled_dot_product_attention(q, k, v, attn_mask=mask, is_causal=cache is None)
        x = x + self.proj(att.transpose(1, 2).reshape(b, t, d))
        return x + self.mlp(self.ln2(x)), (k, v)


class GenRec(nn.Module):
    def __init__(self, d: int = 256, layers: int = 4, heads: int = 4, ctx: int = CTX, vocab: int = VOCAB):
        super().__init__()
        self.tok, self.pos = nn.Embedding(vocab, d), nn.Embedding(ctx, d)
        self.blocks = nn.ModuleList(Block(d, heads) for _ in range(layers))
        self.ln = nn.LayerNorm(d)
        self.head = nn.Linear(d, vocab, bias=False)
        self.head.weight = self.tok.weight  # tied input / output embeddings
        self.apply(self._init)

    @staticmethod
    def _init(m: nn.Module) -> None:
        # GPT-2 init. PyTorch's default N(0, 1) embedding, tied to the output layer, gives
        # logits so large that the first loss was 147 (uniform guessing is ln 772 = 6.65).
        if isinstance(m, (nn.Linear, nn.Embedding)):
            nn.init.normal_(m.weight, std=0.02)
        if isinstance(m, nn.Linear) and m.bias is not None:
            nn.init.zeros_(m.bias)

    def forward(self, idx: torch.Tensor, cache: list | None = None) -> tuple[torch.Tensor, list]:
        """Logits for every position, and the KV cache (one (k, v) per layer) including idx."""
        past = 0 if cache is None else cache[0][0].shape[2]
        x = self.tok(idx) + self.pos(torch.arange(past, past + idx.shape[1], device=idx.device))
        new = []
        for i, blk in enumerate(self.blocks):
            x, kv = blk(x, None if cache is None else cache[i])
            new.append(kv)
        return self.head(self.ln(x)), new


def loss_fn(model: GenRec, batch: torch.Tensor) -> torch.Tensor:
    logits, _ = model(batch[:, :-1])
    return F.cross_entropy(logits.reshape(-1, logits.shape[-1]), batch[:, 1:].reshape(-1), ignore_index=PAD)


def lr_at(step: int, total: int, peak: float, warmup: int = 200) -> float:
    """Linear warmup, then cosine decay to 10% of the peak."""
    if step < warmup:
        return peak * (step + 1) / warmup
    p = (step - warmup) / max(1, total - warmup)
    return peak * (0.1 + 0.9 * 0.5 * (1 + math.cos(math.pi * p)))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/gen/train.npy")
    ap.add_argument("--steps", type=int, default=10, help="0 = one epoch over the data")
    ap.add_argument("--batch", type=int, default=64)
    ap.add_argument("--lr", type=float, default=3e-4)
    ap.add_argument("--d", type=int, default=256)
    ap.add_argument("--layers", type=int, default=4)
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    ap.add_argument("--ckpt-dir", default="", help="save step_XXXXXX.pt here every --ckpt-every steps")
    ap.add_argument("--ckpt-every", type=int, default=1000)
    args = ap.parse_args()

    data = np.load(args.data)
    total = args.steps or len(data) // args.batch
    order = np.random.default_rng(0).permutation(len(data))  # each row at most once per epoch
    model = GenRec(args.d, args.layers).to(args.device)
    n_params = sum(p.numel() for p in model.parameters())
    opt = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    ckpt = Path(args.ckpt_dir) if args.ckpt_dir else None
    if ckpt:
        ckpt.mkdir(parents=True, exist_ok=True)
    log = (ckpt / "log.jsonl").open("w") if ckpt else None

    def save(step: int) -> None:
        torch.save({"model": model.state_dict(), "args": vars(args), "step": step}, ckpt / f"step_{step:06d}.pt")

    warmup_untimed = 2  # first steps compile kernels on MPS; not timed
    times, losses, t_start = [], [], time.time()
    for step in range(total):
        rows = order[(step * args.batch) % len(data):][: args.batch]
        batch = torch.from_numpy(data[rows].astype(np.int64)).to(args.device)
        for g in opt.param_groups:
            g["lr"] = lr_at(step, total, args.lr)
        t = time.perf_counter()
        loss = loss_fn(model, batch)
        opt.zero_grad(set_to_none=True)
        loss.backward()
        opt.step()
        loss_v = loss.item()  # .item() waits for the device, so the timing includes the work
        if step >= warmup_untimed:
            times.append(time.perf_counter() - t)
        losses.append(loss_v)
        if log and (step + 1) % 200 == 0:
            log.write(json.dumps({"step": step + 1, "loss": round(float(np.mean(losses[-200:])), 4),
                                  "lr": round(lr_at(step, total, args.lr), 6),
                                  "elapsed_s": round(time.time() - t_start)}) + "\n")
            log.flush()
        if ckpt and (step + 1) % args.ckpt_every == 0:
            save(step + 1)
    if ckpt and total % args.ckpt_every:
        save(total)

    per_step = float(np.median(times))
    report = {"device": args.device, "params": n_params, "batch": args.batch, "steps": total,
              "sec_per_step_median": round(per_step, 4),
              "tokens_per_sec": round(args.batch * (CTX - 1) / per_step),
              "loss_first_last": [round(losses[0], 3), round(float(np.mean(losses[-min(200, total):])), 3)],
              "uniform_loss": round(math.log(VOCAB), 3),
              "steps_per_epoch_of_this_data": len(data) // args.batch,
              "hours_per_epoch_of_this_data": round(len(data) // args.batch * per_step / 3600, 2),
              "real_token_share": round(float((data != PAD).mean()), 4),
              "wall_hours": round((time.time() - t_start) / 3600, 2)}
    print(json.dumps(report, indent=1))
    if ckpt:
        (ckpt / "report.json").write_text(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
