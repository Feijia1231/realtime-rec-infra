"""Convert OTTO train.jsonl (one session per line) into one Parquet file
with one row per event, globally sorted by time.

Design: docs/design-questions.md Q5.

Stage 1 (parse): read the JSON in chunks of N lines and let polars parse them
natively (no per-event Python objects). Explode each session's events into
rows, cast to compact dtypes, and write one part file per chunk.

Stage 2 (sort): load all part files (~3.5 GB compact for the full data),
sort by (ts, session_id, seq) and write the final Parquet in row groups so
the replayer can stream it without loading everything.

Usage:
    python tools/convert_otto.py                         # full data
    python tools/convert_otto.py --limit-lines 20000 \\
        --out-dir data/parquet_small                     # quick test
"""

from __future__ import annotations

import argparse
import io
import shutil
import time
from itertools import islice
from pathlib import Path

import polars as pl

TYPE_CODES = {"clicks": 0, "carts": 1, "orders": 2}


def parse_chunk(lines: list[bytes]) -> pl.DataFrame:
    """Turn a list of raw JSON lines (one session each) into one row per event."""
    raw = pl.read_ndjson(io.BytesIO(b"".join(lines)))
    return (
        raw.explode("events")
        .unnest("events")
        .rename({"session": "session_id"})
        .with_columns(
            # position of the event inside its session; (session_id, seq) is a
            # stable event id that is identical on every replay
            seq=pl.int_range(pl.len(), dtype=pl.UInt16).over("session_id"),
        )
        .select(
            pl.col("session_id").cast(pl.Int32),
            pl.col("seq"),
            pl.col("aid").cast(pl.Int32),
            pl.col("ts").cast(pl.Int64),
            pl.col("type").replace_strict(TYPE_CODES, return_dtype=pl.UInt8),
        )
    )


def stage_parse(src: Path, parts_dir: Path, chunk_lines: int, limit_lines: int | None) -> int:
    parts_dir.mkdir(parents=True, exist_ok=True)
    total_rows = 0
    lines_read = 0
    with src.open("rb") as f:
        part = 0
        while True:
            want = chunk_lines
            if limit_lines is not None:
                want = min(want, limit_lines - lines_read)
                if want <= 0:
                    break
            lines = list(islice(f, want))
            if not lines:
                break
            lines_read += len(lines)
            df = parse_chunk(lines)
            df.write_parquet(parts_dir / f"part-{part:05d}.parquet")
            total_rows += df.height
            print(f"  part {part:05d}: {len(lines):>8,} sessions -> {df.height:>11,} events "
                  f"(total {total_rows:,})", flush=True)
            part += 1
    return total_rows


def stage_sort(parts_dir: Path, out_file: Path, row_group_size: int) -> pl.DataFrame:
    df = (
        pl.scan_parquet(parts_dir / "*.parquet")
        .sort(["ts", "session_id", "seq"])
        .collect()
    )
    df.write_parquet(out_file, row_group_size=row_group_size, statistics=True)
    return df


def verify(df: pl.DataFrame, expected_rows: int) -> None:
    assert df.height == expected_rows, f"row count {df.height} != {expected_rows}"
    assert df["ts"].is_sorted(), "ts is not globally non-decreasing"
    dup = df.select(pl.struct("session_id", "seq").is_duplicated().any()).item()
    assert not dup, "(session_id, seq) is not unique"
    print(f"  verified: {df.height:,} rows, ts sorted, (session_id, seq) unique")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", type=Path, default=Path("data/raw/train.jsonl"))
    ap.add_argument("--out-dir", type=Path, default=Path("data/parquet"))
    ap.add_argument("--chunk-lines", type=int, default=200_000,
                    help="sessions per chunk in stage 1 (default 200k)")
    ap.add_argument("--limit-lines", type=int, default=None,
                    help="only convert the first N sessions (for tests)")
    ap.add_argument("--row-group-size", type=int, default=1_000_000)
    args = ap.parse_args()

    parts_dir = args.out_dir / "parts"
    out_file = args.out_dir / "train_events.parquet"
    if parts_dir.exists():
        shutil.rmtree(parts_dir)

    t0 = time.perf_counter()
    print("stage 1: parse JSON -> part files")
    rows = stage_parse(args.input, parts_dir, args.chunk_lines, args.limit_lines)
    t1 = time.perf_counter()
    print(f"stage 1 done in {t1 - t0:.0f}s")

    print("stage 2: global sort -> final Parquet")
    df = stage_sort(parts_dir, out_file, args.row_group_size)
    t2 = time.perf_counter()
    print(f"stage 2 done in {t2 - t1:.0f}s, in-memory size {df.estimated_size('gb'):.2f} GB")

    verify(df, rows)
    size_gb = out_file.stat().st_size / 1e9
    print(f"wrote {out_file} ({size_gb:.2f} GB on disk), total {t2 - t0:.0f}s")


if __name__ == "__main__":
    main()
