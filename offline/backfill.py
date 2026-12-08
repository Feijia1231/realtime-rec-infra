"""Point-in-time backfill of the ranker's samples (design: docs/design-questions.md Q13).

Every feature is computed as of the request time (the last history event), with the same
code the online path uses: session features from `session_features.update()`, item counts
from `item_counts()` (offline/item_hourly.py), retrieval as in eval/recall.py.

    train  500k sessions cut in week 3; co-visitation from weeks 1-2; answers before week 4;
           all positives + 20 sampled negatives per session, sessions without a positive dropped
    eval   the week-4 evaluation set (same sessions and cuts as the recall numbers);
           co-visitation from weeks 1-3; every candidate kept (the ranker is scored on all 200)

    python offline/backfill.py --split train
    python offline/backfill.py --split eval
Output: data/backfill/{split}{tag}.parquet, one row per (session, candidate).

Generative channel (Q20), optional: --gen-ckpt and --gen-sid add the generative model's
click list (beam 128) to retrieval with a quota q:
    recent + covis[:200-q] + gen[:q] + trending, unique, first 200
and a feature gen_rank = the candidate's rank in that beam (0 = best), null when not in it.
The train split must use the weeks 1-2 model and semantic ids (no week-3 information in
features of week-3 samples), the eval split the weeks 1-3 ones.
    python offline/backfill.py --split train --gen-ckpt data/models/gen_w12/step_XXXXXX.pt \
        --gen-sid data/semantic_ids_w12/sid.parquet --tag _gen
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from eval.build_eval_set import WEEK4_START_MS, cut_session, labels  # noqa: E402
from eval.recall import covis_scores, load_neighbours, merge_channels, unique  # noqa: E402
from streaming.features import session_features as sf  # noqa: E402
from streaming.features.item_features import CART_WEIGHT, ORDER_WEIGHT  # noqa: E402

WEEK3_START_MS = 1_660_514_400_000  # 2022-08-15 00:00 Europe/Berlin
HOUR_MS = 3_600_000
N_CANDIDATES = 200
N_NEGATIVES = 20
BERLIN = ZoneInfo("Europe/Berlin")
SESSION_COLS = ("clicks_30m", "carts_30m", "orders_30m", "distinct_aids_30m", "mean_gap_s_30m")


def load_sessions(events_path: str, ids: list[int]) -> dict[int, tuple[list, list, list, list]]:
    ev = (pl.scan_parquet(events_path).filter(pl.col("session_id").is_in(ids))
          .sort("session_id", "seq").group_by("session_id", maintain_order=True)
          .agg("seq", "aid", "ts", "type").collect())
    return {sid: (seq, aid, ts, typ) for sid, seq, aid, ts, typ in ev.iter_rows()}


def train_sessions(events_path: str, n: int, rng: np.random.Generator) -> list[dict]:
    """Like the evaluation set, one week earlier: cut at a random week-3 event, answers before week 4."""
    lf = pl.scan_parquet(events_path)
    eligible = (lf.filter((pl.col("ts") >= WEEK3_START_MS) & (pl.col("ts") < WEEK4_START_MS))
                .select(pl.col("session_id").unique()).collect().sort("session_id"))
    picked = rng.choice(eligible["session_id"].to_numpy(), size=n, replace=False).tolist()
    print(f"eligible sessions (an event in week 3): {eligible.height:,}; sampled {n:,}", flush=True)
    out = []
    for sid, (seq, aid, ts, typ) in load_sessions(events_path, picked).items():
        k = cut_session(np.asarray(ts), rng, WEEK3_START_MS)
        if k is None:
            continue
        end = next((j for j in range(k, len(ts)) if ts[j] >= WEEK4_START_MS), len(ts))
        click, carts, orders = labels(aid[k:end], typ[k:end])
        out.append({"session_id": sid, "k": k, "events": (seq, aid, ts, typ),
                    "next_click": click, "carts": set(carts), "orders": set(orders)})
    return out


def eval_sessions(events_path: str, eval_path: str) -> list[dict]:
    """The week-4 evaluation set: its cut is len(history_aids)."""
    ev = pl.read_parquet(eval_path)
    full = load_sessions(events_path, ev["session_id"].to_list())
    return [{"session_id": sid, "k": len(hist), "events": full[sid],
             "next_click": click, "carts": set(carts), "orders": set(orders)}
            for sid, hist, click, carts, orders in
            ev.select("session_id", "history_aids", "next_click", "carts", "orders").iter_rows()]


def trending_lists(item_hourly: pl.LazyFrame, windows: set[int]) -> dict[int, list[int]]:
    score = pl.col("clicks_1h") + CART_WEIGHT * pl.col("carts_1h") + ORDER_WEIGHT * pl.col("orders_1h")
    top = (item_hourly.filter(pl.col("win_end").is_in(list(windows)))
           .with_columns(score.alias("score"), pl.col("aid").cast(pl.Utf8).alias("member"))
           # ties as Redis ZREVRANGE orders them: member string descending (consistency check, Q15)
           .sort(["win_end", "score", "member"], descending=[False, True, True])
           .group_by("win_end", maintain_order=True).head(N_CANDIDATES)
           .group_by("win_end", maintain_order=True).agg("aid").collect())
    return dict(zip(top["win_end"], top["aid"]))


def gen_click_lists(sessions: list[dict], ckpt: str, sid_path: str, beam: int, batch: int,
                    stale: int = 0) -> list[list[int]]:
    """The generative model's click candidates (best first) for each session's history.
    stale = n: generate from the history without its last n events (Q21: the list in Redis
    lags the request by n events); everything else still sees the full history."""
    import torch

    from eval.gen_recall import Trie, generate
    from training.gen_model import GenRec
    device = "mps" if torch.backends.mps.is_available() else "cpu"
    ck = torch.load(ckpt, map_location="cpu")
    model = GenRec(ck["args"]["d"], ck["args"]["layers"])
    model.load_state_dict(ck["model"])
    model.to(device).eval()
    trie = Trie(sid_path, device)
    hist = pl.DataFrame({"history_aids": [s["events"][1][:max(0, s["k"] - stale)] for s in sessions],
                         "history_types": [s["events"][3][:max(0, s["k"] - stale)] for s in sessions]},
                        schema={"history_aids": pl.List(pl.Int64), "history_types": pl.List(pl.Int64)})
    return generate(model, trie, hist, beam, batch, device, names=("clicks",))["clicks"]


def session_rows(s: dict, neighbours: dict, trending: dict[int, list[int]],
                 sample: bool, rng: np.random.Generator,
                 gen: list[int] | None = None, quota: int = 0) -> dict[str, list] | None:
    seq, aid, ts, typ = s["events"]
    k = s["k"]
    hist_aid, hist_ts = aid[:k], ts[:k]
    now = hist_ts[-1]  # request time: right after the last history event

    # session features with the streaming code, as of the last history event
    st = sf.SessionState()
    feats, _ = sf.update(st, list(zip(seq[:k], hist_ts, hist_aid, typ[:k])))

    # retrieval as of now (same rules as eval/recall.py and the gateway); after a gap of more
    # than IDLE_MS the state starts over, as in Spark and Redis (Q23)
    recent = unique(reversed(st.last_aids))
    acc, hits = covis_scores(recent, neighbours)
    covis = [b for b, _ in sorted(acc.items(), key=lambda x: (-x[1], x[0]))[:N_CANDIDATES]]
    win = now // HOUR_MS * HOUR_MS  # last closed hour, as lastClosedWindowEnd in the gateway
    trend = trending.get(win, [])
    if gen is None:
        cands = merge_channels([recent, covis, trend], N_CANDIDATES)
    else:  # Q20: the generative channel takes `quota` slots from co-visitation
        cands = merge_channels([recent, covis[:N_CANDIDATES - quota], gen[:quota], trend], N_CANDIDATES)

    y_click = [int(c == s["next_click"]) for c in cands]
    y_cart = [int(c in s["carts"]) for c in cands]
    y_order = [int(c in s["orders"]) for c in cands]
    if sample:
        pos = [i for i in range(len(cands)) if y_click[i] or y_cart[i] or y_order[i]]
        if not pos:
            return None  # the answer isn't among the candidates: a retrieval miss, nothing to rank
        neg = [i for i in range(len(cands)) if i not in set(pos)]
        keep = sorted(pos + rng.choice(neg, size=min(N_NEGATIVES, len(neg)), replace=False).tolist())
    else:
        keep = list(range(len(cands)))

    recent_rank = {a: i for i, a in enumerate(recent)}
    covis_set, trend_rank = set(covis), {a: i for i, a in enumerate(trend)}
    views: dict[int, int] = {}
    last_seen: dict[int, int] = {}
    by_type: dict[int, list[int]] = {}       # aid -> [clicks, carts, orders] in the history
    last_buy: dict[int, int] = {}            # aid -> time of its last cart or order
    # candidate history features from the last HIST_N events Spark keeps (Q23), not the whole session
    for a, t, ty in zip(st.hist_aid, st.hist_ts, st.hist_type):
        views[a] = views.get(a, 0) + 1
        last_seen[a] = t
        by_type.setdefault(a, [0, 0, 0])[ty] += 1
        if ty != 0:
            last_buy[a] = t
    local = datetime.fromtimestamp(now / 1000, tz=timezone.utc).astimezone(BERLIN)

    n = len(keep)
    rows: dict[str, list] = {
        "session_id": [s["session_id"]] * n, "request_ts": [now] * n, "win_end": [win] * n,
        "hour": [local.hour] * n, "weekday": [local.isoweekday() % 7] * n,  # 0 = Sunday, as the gateway
        "session_len": [k] * n,
    }
    for c in SESSION_COLS:
        rows["s_" + c] = [feats[c]] * n
    cols = ("aid", "in_recent", "recent_rank", "views", "secs_since_view", "n_clicked", "n_carted", "n_ordered",
            "secs_since_buy", "covis_score", "covis_hits",
            "src_recent", "src_covis", "src_trending", "trend_rank", "y_click", "y_cart", "y_order")
    if gen is not None:
        cols = cols + ("gen_rank",)
        gen_rank = {a: i for i, a in enumerate(gen)}  # whole beam, whichever channel brought the candidate
    for c in cols:
        rows[c] = []
    for i in keep:
        c = cands[i]
        rows["aid"].append(c)
        rows["in_recent"].append(int(c in recent_rank))
        rows["recent_rank"].append(recent_rank.get(c, -1))
        rows["views"].append(views.get(c, 0))
        rows["secs_since_view"].append((now - last_seen[c]) / 1000 if c in last_seen else -1.0)
        bt = by_type.get(c, (0, 0, 0))
        rows["n_clicked"].append(bt[0])
        rows["n_carted"].append(bt[1])
        rows["n_ordered"].append(bt[2])
        rows["secs_since_buy"].append((now - last_buy[c]) / 1000 if c in last_buy else -1.0)
        rows["covis_score"].append(acc.get(c, 0.0))
        rows["covis_hits"].append(hits.get(c, 0))
        rows["src_recent"].append(int(c in recent_rank))
        rows["src_covis"].append(int(c in covis_set))
        rows["src_trending"].append(int(c in trend_rank))
        rows["trend_rank"].append(trend_rank.get(c, -1))
        rows["y_click"].append(y_click[i])
        rows["y_cart"].append(y_cart[i])
        rows["y_order"].append(y_order[i])
        if gen is not None:
            rows["gen_rank"].append(gen_rank.get(c))  # None: not in the beam -> null (LightGBM: missing)
    return rows


def as_frame(chunk: dict[str, list]) -> pl.DataFrame:
    df = pl.DataFrame(chunk)
    # a chunk where no candidate is in the beam would infer a Null column; fix the type
    return df.with_columns(pl.col("gen_rank").cast(pl.Int32)) if "gen_rank" in df.columns else df


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--split", choices=("train", "eval"), required=True)
    ap.add_argument("--sessions", type=int, default=500_000, help="training sessions (train split)")
    ap.add_argument("--gen-cache", default="", help="Parquet of the generative lists: read if it exists, "
                    "else written after generating (generation is the slow part; it uses no rng)")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--gen-ckpt", default="", help="generative model; empty = no generative channel")
    ap.add_argument("--gen-sid", default="data/semantic_ids/sid.parquet")
    ap.add_argument("--gen-quota", type=int, default=100)
    ap.add_argument("--gen-beam", type=int, default=128)
    ap.add_argument("--gen-batch", type=int, default=16)
    ap.add_argument("--gen-stale", type=int, default=0, help="generate from history minus its last N events (Q21)")
    ap.add_argument("--limit", type=int, default=0, help="first N sessions only (smoke tests)")
    ap.add_argument("--tag", default="", help="output data/backfill/{split}{tag}.parquet")
    args = ap.parse_args()
    events_path = "data/parquet/train_events.parquet"
    rng = np.random.default_rng(args.seed)
    t0 = time.perf_counter()

    if args.split == "train":
        sessions = train_sessions(events_path, args.sessions, rng)
        covis_path, sample = "data/covis/covis_top20_w12.parquet", True
    else:
        sessions = eval_sessions(events_path, "data/eval/week4_eval.parquet")
        covis_path, sample = "data/covis/covis_top20.parquet", False
    if args.limit:
        sessions = sessions[:args.limit]
    print(f"{len(sessions):,} sessions loaded, {time.perf_counter() - t0:.0f}s", flush=True)
    gens: list | None = None
    if args.gen_cache and Path(args.gen_cache).exists():
        c = pl.read_parquet(args.gen_cache)
        assert c["session_id"].to_list() == [s["session_id"] for s in sessions], "cache is for other sessions"
        gens = c["gen"].to_list()
        print(f"generative lists from {args.gen_cache}", flush=True)
    elif args.gen_ckpt:
        t1 = time.perf_counter()
        gens = gen_click_lists(sessions, args.gen_ckpt, args.gen_sid, args.gen_beam, args.gen_batch, args.gen_stale)
        if args.gen_cache:
            pl.DataFrame({"session_id": [s["session_id"] for s in sessions], "gen": gens},
                         schema={"session_id": pl.Int64, "gen": pl.List(pl.Int64)}).write_parquet(args.gen_cache)
        print(f"generative click lists for {len(gens):,} sessions ({args.gen_ckpt}, {args.gen_sid}): "
              f"{time.perf_counter() - t1:.0f}s, {1000 * (time.perf_counter() - t1) / max(1, len(gens)):.2f} ms/session",
              flush=True)

    need = {a for s in sessions for a in s["events"][1][:s["k"]][-sf.LAST_N:]}
    neighbours = load_neighbours(covis_path, "n", need)
    item_hourly = pl.scan_parquet("data/backfill/item_hourly.parquet/*.parquet")  # Spark output dir
    windows = {s["events"][2][s["k"] - 1] // HOUR_MS * HOUR_MS for s in sessions}
    trending = trending_lists(item_hourly, windows)
    print(f"neighbours for {len(neighbours):,} aids, trending for {len(trending):,} hours, "
          f"{time.perf_counter() - t0:.0f}s", flush=True)

    frames, dropped = [], 0
    chunk: dict[str, list] = {}
    for i, s in enumerate(sessions, 1):
        r = session_rows(s, neighbours, trending, sample, rng,
                         None if gens is None else gens[i - 1], args.gen_quota)
        if r is None:
            dropped += 1
            continue
        for c, v in r.items():
            chunk.setdefault(c, []).extend(v)
        if i % 5000 == 0 or i == len(sessions):
            frames.append(as_frame(chunk))
            chunk = {}
            print(f"  {i:,} sessions, {time.perf_counter() - t0:.0f}s", flush=True)
    if chunk:
        frames.append(as_frame(chunk))
    df = pl.concat(frames)

    # item counts of the last closed hour, from the streaming job's item_counts()
    hourly = (item_hourly.select("win_end", "aid", "clicks_1h", "carts_1h", "orders_1h")
              .join(df.lazy().select("win_end", "aid").unique(), on=["win_end", "aid"]).collect())
    df = (df.join(hourly, on=["win_end", "aid"], how="left")
          .with_columns(pl.col("clicks_1h", "carts_1h", "orders_1h").fill_null(0))
          .with_columns((pl.col("clicks_1h") + CART_WEIGHT * pl.col("carts_1h")
                         + ORDER_WEIGHT * pl.col("orders_1h")).alias("trend_score")))

    out = Path(f"data/backfill/{args.split}{args.tag}.parquet")
    out.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(out)
    kept = len(sessions) - dropped
    print(f"{args.split}: {df.height:,} rows from {kept:,} sessions "
          f"({dropped:,} dropped: no positive among the candidates); "
          f"positives click {df['y_click'].sum():,}, cart {df['y_cart'].sum():,}, order {df['y_order'].sum():,}; "
          f"{out}, {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
