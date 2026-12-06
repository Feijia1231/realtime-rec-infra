"""Hourly item counts for the whole dataset with the streaming job's own `item_counts()`
(design: Q13). The backfill joins them as of each sample's request time, so offline
features come from the same code as the online `item:{aid}` / `trending:{hour}` values.

    python offline/item_hourly.py
Output: data/backfill/item_hourly.parquet (win_end, aid, clicks_1h, carts_1h, orders_1h, n).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from streaming.features.item_features import item_counts  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/parquet/train_events.parquet")
    ap.add_argument("--out", default="data/backfill/item_hourly.parquet")
    args = ap.parse_args()

    t0 = time.perf_counter()
    spark = (SparkSession.builder.master("local[*]").appName("item_hourly")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    events = (spark.read.parquet(args.input)
              .select("aid", "type", (F.col("ts") / 1000).cast("timestamp").alias("event_time")))
    item_counts(events).write.mode("overwrite").parquet(args.out)
    n = spark.read.parquet(args.out).count()
    print(f"{n:,} (hour, aid) rows -> {args.out}, {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
