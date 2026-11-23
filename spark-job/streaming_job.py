"""
Spark Structured Streaming job (Person A, PLAN.md Day 4-5).

Consumes `events` from Kafka, does windowed aggregation, writes:
  - hot path  -> Redis (dashboard / low-latency serving)
  - cold path -> HDFS Parquet (historical storage)

Submit with:
    spark-submit --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming_job.py
"""

from __future__ import annotations

import json
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC = "events"
HDFS_OUTPUT_PATH = "hdfs://namenode:8020/bda/events"
CHECKPOINT_PATH = "hdfs://namenode:8020/bda/checkpoints/events"
HOT_PATH_QUERY_NAME = "hot_path"
SPARK_PROGRESS_REDIS_KEY = "bda:spark_progress"


class RedisProgressListener(StreamingQueryListener):
    """Publishes the hot-path query's own real batch duration and input
    rate to Redis. This is the actual fix for metrics-exporter's
    spark_batch_time_ms placeholder -- Structured Streaming doesn't
    expose this over the application REST API the way batch DStream
    jobs do, but the query itself knows it on every batch, so have it
    publish directly instead of an external process trying to scrape or
    guess it."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        progress = event.progress
        if progress.name != HOT_PATH_QUERY_NAME:
            return
        import redis

        r = redis.Redis(host="redis", port=6379, decode_responses=True)
        r.set(
            SPARK_PROGRESS_REDIS_KEY,
            json.dumps({
                "batch_duration_ms": progress.durationMs.get("triggerExecution", 0),
                "input_rows_per_second": progress.inputRowsPerSecond or 0.0,
                "ts": time.time(),
            }),
        )

    def onQueryTerminated(self, event):
        pass

    def onQueryIdle(self, event):
        pass

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("ts", DoubleType()),
        StructField("user_id", StringType()),
        StructField("event_type", StringType()),
        StructField("value", DoubleType()),
    ]
)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("bda-streaming-job")
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )


def read_events(spark: SparkSession):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        raw.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
    )


def write_cold_path(events_df):
    """TODO (Person A, Day 4-5): confirm the HDFS path is writable and
    tune the trigger interval -- this is also the knob
    `adjust_trigger_interval` controls from the agentic layer."""
    return (
        events_df.withColumn("event_ts", col("ts").cast(TimestampType()))
        .writeStream.format("parquet")
        .option("path", HDFS_OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )


def write_hot_path(events_df):
    """Per-micro-batch event count written to Redis via foreachBatch
    (Structured Streaming has no native Redis sink).

    Deliberately stateless: an earlier windowed+watermarked version used
    groupBy(window(...)), a *stateful* operator whose default state
    store lives on local executor disk. Scaling spark-worker via Docker
    (exactly the action this project's agents take) can replace a
    worker container, and the next micro-batch rescheduled onto that
    "new" container finds its predecessor's state-store delta files
    gone -- `IllegalStateException: ... delta file ... does not exist`,
    which crashed the whole query. A stateless per-batch count sidesteps
    this: each micro-batch is processed independently, so there is no
    cross-batch state to lose when the worker pool changes size."""

    def to_redis(batch_df, batch_id):
        import redis

        r = redis.Redis(host="redis", port=6379, decode_responses=True)
        payload = {"batch_id": batch_id, "event_count": batch_df.count(), "ts": time.time()}
        r.set("bda:agg:latest", json.dumps(payload))
        r.set(f"bda:agg:{batch_id}", json.dumps(payload))

    return (
        events_df.writeStream.foreachBatch(to_redis)
        .queryName(HOT_PATH_QUERY_NAME)
        .trigger(processingTime="10 seconds")
        .start()
    )


if __name__ == "__main__":
    spark = build_spark()
    spark.streams.addListener(RedisProgressListener())
    events = read_events(spark)
    cold_query = write_cold_path(events)
    hot_query = write_hot_path(events)
    spark.streams.awaitAnyTermination()
