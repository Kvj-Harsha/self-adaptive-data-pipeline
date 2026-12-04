"""
Spark Structured Streaming job.

Consumes `events` from Kafka and writes:
  - hot path     -> Redis (per-micro-batch counts for low-latency serving)
  - archive path -> HDFS Parquet, after a per-event enrichment step whose
                    CPU cost is tunable (WORK_FACTOR), so that throughput
                    genuinely depends on how many Spark workers are running.

Kafka lag is measured against the archive query's checkpoint, and the
archive query's progress is published to Redis for the metrics exporter.

Submit with (see demo.py):
    spark-submit --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming_job.py
"""

from __future__ import annotations

import hashlib
import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC = "events"
HDFS_OUTPUT_PATH = "hdfs://namenode:8020/bda/events"
CHECKPOINT_PATH = "hdfs://namenode:8020/bda/checkpoints/events"
HOT_CHECKPOINT_PATH = "hdfs://namenode:8020/bda/checkpoints/hot"
HOT_PATH_QUERY_NAME = "hot_path"
ARCHIVE_QUERY_NAME = "archive"
SPARK_PROGRESS_REDIS_KEY = "bda:spark_progress"

WORK_FACTOR = int(os.environ.get("WORK_FACTOR", "400"))
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "6000"))
TRIGGER = os.environ.get("TRIGGER_INTERVAL", "5 seconds")

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("ts", DoubleType()),
        StructField("user_id", StringType()),
        StructField("event_type", StringType()),
        StructField("value", DoubleType()),
    ]
)


class RedisProgressListener(StreamingQueryListener):
    """Structured Streaming doesn't expose per-query progress over the
    application REST API, so the query publishes its own numbers."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        if event.progress.name != ARCHIVE_QUERY_NAME:
            return
        import redis

        p = json.loads(event.progress.json)

        # Spark reports numInputRows=0 for plans containing a Python UDF, so
        # count rows from the Kafka offset range each batch covered instead.
        processed_offset, batch_rows = 0, 0
        for source in p.get("sources", []):
            start, end = source.get("startOffset"), source.get("endOffset")
            start = json.loads(start) if isinstance(start, str) else (start or {})
            end = json.loads(end) if isinstance(end, str) else (end or {})
            for topic, partitions in end.items():
                processed_offset += sum(partitions.values())
                before = start.get(topic, {})
                batch_rows += sum(v - before.get(k, v) for k, v in partitions.items())

        duration_ms = p.get("durationMs", {}).get("triggerExecution", 0)
        r = redis.Redis(host="redis", port=6379, decode_responses=True)
        r.set(
            SPARK_PROGRESS_REDIS_KEY,
            json.dumps({
                "processed_offset": processed_offset,  # lag = Kafka end offset - this
                "batch_id": p.get("batchId"),
                "batch_duration_ms": duration_ms,
                "num_input_rows": batch_rows,
                "input_rows_per_second": p.get("inputRowsPerSecond") or 0.0,
                "processed_rows_per_second": batch_rows / (duration_ms / 1000) if duration_ms else 0.0,
                "ts": time.time(),
            }),
        )

    def onQueryTerminated(self, event):
        pass

    def onQueryIdle(self, event):
        pass


def _risk_score(event_id: str, value: float) -> float:
    # Stand-in for real per-event work (feature hashing, scoring, ...):
    # deterministic, CPU-bound, and stateless, so it scales with executors
    # and survives workers joining or leaving.
    h = (event_id or "").encode()
    for _ in range(WORK_FACTOR):
        h = hashlib.sha256(h).digest()
    return (h[0] / 255.0) * (value or 0.0)


risk_score = udf(_risk_score, DoubleType())


def build_spark() -> SparkSession:
    return SparkSession.builder.appName("bda-streaming-job").getOrCreate()


def read_events(spark: SparkSession):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
    )


def write_archive(events_df):
    return (
        events_df.withColumn("event_ts", col("ts").cast(TimestampType()))
        .withColumn("risk_score", risk_score(col("event_id"), col("value")))
        .writeStream.format("parquet")
        .queryName(ARCHIVE_QUERY_NAME)
        .option("path", HDFS_OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime=TRIGGER)
        .start()
    )


def write_hot_path(events_df):
    """Deliberately stateless. A windowed groupBy keeps its state store on
    local executor disk, and when a worker container is replaced during
    scaling the next batch can't find that state and the whole application
    dies. A per-batch count has no cross-batch state to lose."""

    def to_redis(batch_df, batch_id):
        import redis

        r = redis.Redis(host="redis", port=6379, decode_responses=True)
        payload = {"batch_id": batch_id, "event_count": batch_df.count(), "ts": time.time()}
        r.set("bda:agg:latest", json.dumps(payload))

    return (
        events_df.writeStream.foreachBatch(to_redis)
        .queryName(HOT_PATH_QUERY_NAME)
        .option("checkpointLocation", HOT_CHECKPOINT_PATH)
        .trigger(processingTime=TRIGGER)
        .start()
    )


if __name__ == "__main__":
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(RedisProgressListener())
    events = read_events(spark)
    write_archive(events)
    write_hot_path(events)
    spark.streams.awaitAnyTermination()
