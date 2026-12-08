"""Spark Structured Streaming job: Kafka events -> features in Redis + event log.

Three independent queries, each with its own checkpoint:
    sessions  per-session features (stateful, keyed by session_id) -> Redis sess:*
    items     per-item 1-hour counts (window + shuffle by aid)      -> Redis item:*
    log       deduplicated events                                    -> Parquet (for backfill / replay eval)

Micro-batch order (Q1): read offsets -> foreachBatch writes Redis -> commit.
A crash between the write and the commit replays the batch; versioned full-value
writes (Q2, Q3) make the replay harmless.

Usage:
    python -m streaming.job                          # run forever
    python -m streaming.job --once                   # process what is in Kafka now, then stop
    python -m streaming.job --topic events-dev --redis-db 1 --checkpoint-dir checkpoints/dev --once
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Python workers are started by the JVM; make our package importable there too.
os.environ["PYTHONPATH"] = f"{ROOT}{os.pathsep}{os.environ.get('PYTHONPATH', '')}"
sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
import redis  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402
from pyspark.sql.streaming.state import GroupStateTimeout  # noqa: E402

from streaming.features import session_features as sf  # noqa: E402
from streaming.features.item_features import item_counts  # noqa: E402
from streaming.redis_sink import write_items, write_sessions, write_trending  # noqa: E402

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
WATERMARK = "10 minutes"                 # how late (event time) an event may arrive
SESSION_IDLE_MS = sf.IDLE_MS             # drop session state after 7 days of event-time inactivity (Q23)

EVENT_SCHEMA = T.StructType([
    T.StructField("session_id", T.IntegerType()),
    T.StructField("seq", T.IntegerType()),
    T.StructField("aid", T.IntegerType()),
    T.StructField("ts", T.LongType()),
    T.StructField("type", T.StringType()),
])

SESSION_OUT = T.StructType([
    T.StructField("session_id", T.IntegerType()),
    T.StructField("version", T.LongType()),
    T.StructField("last_ts", T.LongType()),
    T.StructField("clicks_30m", T.IntegerType()),
    T.StructField("carts_30m", T.IntegerType()),
    T.StructField("orders_30m", T.IntegerType()),
    T.StructField("distinct_aids_30m", T.IntegerType()),
    T.StructField("mean_gap_s_30m", T.DoubleType()),
    T.StructField("last_aids", T.StringType()),
    T.StructField("ev", T.BinaryType()),
    T.StructField("dup_skipped", T.IntegerType()),
])

SESSION_STATE = T.StructType([
    T.StructField("last_seq", T.LongType()),
    T.StructField("last_ts", T.LongType()),
    T.StructField("rec_ts", T.ArrayType(T.LongType())),
    T.StructField("rec_type", T.ArrayType(T.IntegerType())),
    T.StructField("rec_aid", T.ArrayType(T.IntegerType())),
    T.StructField("last_aids", T.ArrayType(T.IntegerType())),
    T.StructField("hist_ts", T.ArrayType(T.LongType())),
    T.StructField("hist_type", T.ArrayType(T.IntegerType())),
    T.StructField("hist_aid", T.ArrayType(T.IntegerType())),
])


def session_fn(key, pdfs, state):
    """Called once per session_id per micro-batch that has events for it (or timed out)."""
    if state.hasTimedOut:
        state.remove()
        return
    st = sf.SessionState.from_tuple(state.get) if state.exists else sf.SessionState()
    pdf = pd.concat(list(pdfs))
    events = list(zip(pdf["seq"], pdf["ts"], pdf["aid"], pdf["type"]))
    feats, dup = sf.update(st, [tuple(int(x) for x in e) for e in events])
    state.update(st.to_tuple())
    state.setTimeoutTimestamp(max(st.last_ts + SESSION_IDLE_MS, state.getCurrentWatermarkMs() + 1))
    if feats is not None:
        yield pd.DataFrame([{"session_id": int(key[0]), **feats, "dup_skipped": dup}])


def build_spark(shuffle_partitions: int) -> SparkSession:
    return (
        SparkSession.builder.appName("rri-streaming")
        .master("local[*]")
        .config("spark.jars.packages", KAFKA_PKG)
        # pyspark already bundles the Hadoop client jars (~30 MB); don't download them again
        .config("spark.jars.excludes",
                "org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_events(spark: SparkSession, args):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("type", F.when(F.col("type") == "clicks", 0)
                    .when(F.col("type") == "carts", 1).otherwise(2))
        .withColumn("event_time", (F.col("ts") / 1000).cast("timestamp"))
        .withWatermark("event_time", WATERMARK)
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="events")
    ap.add_argument("--redis-host", default="localhost")
    ap.add_argument("--redis-db", type=int, default=0)
    ap.add_argument("--checkpoint-dir", type=Path, default=Path("checkpoints"))
    ap.add_argument("--log-dir", type=Path, default=Path("data/stream_log"))
    ap.add_argument("--queries", default="sessions,items,log")
    ap.add_argument("--max-offsets", type=int, default=500_000, help="max Kafka records per micro-batch")
    # Q19b: sessions at 1 s give freshness p99 < 2 s (measured); items and the Parquet log
    # stay at 5 s (not measured at 1 s; 1 s would write ~5x more small log files)
    ap.add_argument("--sessions-trigger", default="1 second")
    ap.add_argument("--trigger", default="5 seconds", help="items and log queries")
    ap.add_argument("--once", action="store_true", help="process what is available now, then stop")
    ap.add_argument("--shuffle-partitions", type=int, default=8)
    args = ap.parse_args()

    spark = build_spark(args.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")
    events = read_events(spark, args)
    want = set(args.queries.split(","))
    redis_kw = dict(host=args.redis_host, db=args.redis_db)

    def trig(w, every=args.trigger):
        return w.trigger(availableNow=True) if args.once else w.trigger(processingTime=every)

    def report(name, batch_id, t0, n, written, skipped, extra=""):
        print(f"[{name}] batch {batch_id}: {n:,} rows, wrote {written:,}, stale-skipped {skipped:,}"
              f"{extra}, {time.perf_counter() - t0:.1f}s", flush=True)

    queries = []

    if "sessions" in want:
        sessions = (
            # keep event_time: the watermark is attached to that column, dropping it drops the watermark
            events.select("session_id", "seq", "aid", "ts", "type", "event_time")
            .groupBy("session_id")
            .applyInPandasWithState(session_fn, SESSION_OUT, SESSION_STATE,
                                    outputMode="update", timeoutConf=GroupStateTimeout.EventTimeTimeout)
        )

        def sink_sessions(df, batch_id):
            t0 = time.perf_counter()
            df = df.persist()
            dup = df.agg(F.sum("dup_skipped")).first()[0] or 0
            n, w, s = 0, 0, 0
            client = redis.Redis(**redis_kw)
            # Driver-side write keeps the demo simple; on a cluster this would be foreachPartition.
            for chunk_rows in _chunks(df.toLocalIterator(), 5000):
                cw, cs = write_sessions((r.asDict() for r in chunk_rows), client)
                n, w, s = n + len(chunk_rows), w + cw, s + cs
            df.unpersist()
            report("sessions", batch_id, t0, n, w, s, f", duplicate events {dup:,}")
            _maybe_crash(batch_id, args.checkpoint_dir)

        queries.append(trig(
            sessions.writeStream.queryName("sessions").outputMode("update")
            .option("checkpointLocation", str(args.checkpoint_dir / "sessions"))
            .foreachBatch(sink_sessions),
            args.sessions_trigger,
        ).start())

    # Kafka does not dedup (Q6) and a restarted replayer resends events (Q7).
    # Sessions dedup on seq inside their state; items and the log dedup here.
    deduped = events.dropDuplicatesWithinWatermark(["session_id", "seq"])

    if "items" in want:
        items = item_counts(deduped)

        def sink_items(df, batch_id):
            t0 = time.perf_counter()
            n, w, s, tw = 0, 0, 0, 0
            client = redis.Redis(**redis_kw)
            for chunk_rows in _chunks(df.toLocalIterator(), 5000):
                rows = [r.asDict() for r in chunk_rows]
                cw, cs = write_items(rows, client)
                tw += write_trending(rows, client)[0]
                n, w, s = n + len(rows), w + cw, s + cs
            report("items", batch_id, t0, n, w, s, f", trending updated {tw:,}")

        queries.append(trig(
            items.writeStream.queryName("items").outputMode("update")
            .option("checkpointLocation", str(args.checkpoint_dir / "items"))
            .foreachBatch(sink_items)
        ).start())

    if "log" in want:
        log = (
            deduped
            .withColumn("dt", F.to_date("event_time"))
            .select("session_id", "seq", "aid", "ts", "type", "dt")
        )
        queries.append(trig(
            log.writeStream.queryName("log").format("parquet").outputMode("append")
            .option("path", str(args.log_dir))
            .option("checkpointLocation", str(args.checkpoint_dir / "log"))
            .partitionBy("dt")
        ).start())

    for q in queries:
        q.awaitTermination()


def _maybe_crash(batch_id: int, checkpoint_dir: Path) -> None:
    """Failure drill B (tools/failure_drill.py): die right after the Redis write of a
    given batch, before Spark commits it. This is the window Q1 worries about.
    Crashes only once per checkpoint dir, so the restart can finish."""
    target = os.environ.get("RRI_CRASH_AFTER_WRITE_BATCH")
    marker = checkpoint_dir / ".drill_crashed"
    if target is not None and int(target) == batch_id and not marker.exists():
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()
        print(f"[drill] crashing after Redis write of batch {batch_id}, before commit", flush=True)
        os._exit(137)


def _chunks(it, size):
    buf = []
    for x in it:
        buf.append(x)
        if len(buf) >= size:
            yield buf
            buf = []
    if buf:
        yield buf


if __name__ == "__main__":
    main()
