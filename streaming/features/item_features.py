"""Per-item "trending" features (design: docs/design-questions.md Q8).

1-hour tumbling window over event time, whole site. Works on a batch DataFrame
(12/8 backfill) and on a streaming one (with a watermark set upstream).
Grouping by aid while Kafka is partitioned by session_id forces a shuffle.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ITEM_WINDOW = "1 hour"


def item_counts(events: DataFrame) -> DataFrame:
    """events: columns aid, type (0 click / 1 cart / 2 order), event_time (timestamp)."""
    return (
        events.groupBy(F.window("event_time", ITEM_WINDOW).alias("w"), "aid")
        .agg(
            F.sum((F.col("type") == 0).cast("int")).alias("clicks_1h"),
            F.sum((F.col("type") == 1).cast("int")).alias("carts_1h"),
            F.sum((F.col("type") == 2).cast("int")).alias("orders_1h"),
            F.count("*").alias("n"),
        )
        .select(
            "aid",
            (F.unix_timestamp(F.col("w.end")) * 1000).cast("long").alias("win_end"),
            "clicks_1h", "carts_1h", "orders_1h", "n",
        )
    )
