"""Backfill `trending:{win_end}` sorted sets from the event Parquet (Spark batch).

The full load test ran before trending existed, so Redis has item hashes but no
trending sets. This computes the same hourly counts with the same `item_counts()`
as the streaming job, keeps the top TRENDING_KEEP per window, and writes them with
`write_trending` (ZADD GT: safe to run while or after the streaming job writes).

    python tools/backfill_trending.py [--input data/parquet/train_events.parquet] [--redis-db 0]
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import redis  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from streaming.features.item_features import CART_WEIGHT, ORDER_WEIGHT, item_counts  # noqa: E402
from streaming.redis_sink import TRENDING_KEEP, write_trending  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/parquet/train_events.parquet")
    ap.add_argument("--redis-db", type=int, default=0)
    args = ap.parse_args()

    t0 = time.perf_counter()
    spark = (SparkSession.builder.master("local[*]").appName("backfill_trending")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    events = (spark.read.parquet(args.input)
              .select("aid", "type", (F.col("ts") / 1000).cast("timestamp").alias("event_time")))
    counts = item_counts(events)
    score = F.col("clicks_1h") + CART_WEIGHT * F.col("carts_1h") + ORDER_WEIGHT * F.col("orders_1h")
    rank = F.row_number().over(Window.partitionBy("win_end").orderBy(score.desc(), F.col("aid")))
    top = counts.withColumn("rank", rank).where(F.col("rank") <= TRENDING_KEEP).drop("rank")

    client = redis.Redis(db=args.redis_db)
    n = written = 0
    batch = []
    for row in top.toLocalIterator():
        batch.append(row.asDict())
        if len(batch) == 10_000:
            written += write_trending(batch, client)[0]
            n += len(batch)
            batch = []
    if batch:
        written += write_trending(batch, client)[0]
        n += len(batch)
    windows = sum(1 for _ in client.scan_iter("trending:*", count=1000))
    print(f"{n:,} rows, written {written:,}, {windows} trending windows, {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
