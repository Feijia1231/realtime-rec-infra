import numpy as np
import polars as pl

from eval.compare_arms import compare
from offline.backfill import session_rows


def session(aids):
    n = len(aids)
    return {"session_id": 1, "k": n - 1, "events": (list(range(n)), aids, [1_000 * i for i in range(n)], [0] * n),
            "next_click": aids[-1], "carts": set(), "orders": set()}


def test_generative_quota_and_rank():
    s = session([10, 11, 12, 99])
    neighbours = {12: ([20, 21, 22, 23, 24], [5.0, 4.0, 3.0, 2.0, 1.0])}
    gen = [50, 21, 99, 51]  # 21 also comes from co-visitation, 99 is the answer
    base = session_rows(s, neighbours, {}, False, np.random.default_rng(0))
    assert "gen_rank" not in base and 99 not in base["aid"]
    r = session_rows(s, neighbours, {}, False, np.random.default_rng(0), gen=gen, quota=2)
    # recent (12, 11, 10) + covis[:200-2] (20..24) + gen[:2] (50, 21 already in) ; 99 is gen rank 2 > quota
    assert r["aid"] == [12, 11, 10, 20, 21, 22, 23, 24, 50]
    rank = dict(zip(r["aid"], r["gen_rank"]))
    assert rank[50] == 0 and rank[21] == 1 and rank[12] is None
    r3 = session_rows(s, neighbours, {}, False, np.random.default_rng(0), gen=gen, quota=3)
    assert 99 in r3["aid"] and r3["y_click"][r3["aid"].index(99)] == 1


def test_paired_comparison(tmp_path):
    ev = pl.DataFrame({"session_id": [1, 2, 3, 4], "next_click": [5, 6, 7, None],
                       "carts": [[], [6], [6], []], "orders": [[], [], [], []]},
                      schema={"session_id": pl.Int64, "next_click": pl.Int64,
                              "carts": pl.List(pl.Int64), "orders": pl.List(pl.Int64)})
    ev.write_parquet(tmp_path / "ev.parquet")
    a = pl.DataFrame({"session_id": [1, 2, 3, 4], "clicks": [[5], [1], [1], [1]],
                      "carts": [[1], [1], [1], [1]], "orders": [[1]] * 4})
    b = a.with_columns(pl.Series("clicks", [[5], [6], [1], [1]]), pl.Series("carts", [[1], [6], [1], [1]]))
    a.write_parquet(tmp_path / "a.parquet")
    b.write_parquet(tmp_path / "b.parquet")
    out = compare(str(tmp_path / "a.parquet"), str(tmp_path / "b.parquet"), str(tmp_path / "ev.parquet"))
    assert out["clicks"]["A"] == round(1 / 3, 4) and out["clicks"]["B"] == round(2 / 3, 4)
    assert out["clicks"]["sessions"] == 3 and out["clicks"]["sessions_changed"] == 1
    assert out["carts"]["diff"] == 0.5 and out["orders"] == {"sessions": 0}
