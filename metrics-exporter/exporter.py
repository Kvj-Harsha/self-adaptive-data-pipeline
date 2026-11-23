"""
Metrics Exporter (Person A, PLAN.md Day 6).

Polls Kafka consumer lag, Spark's REST API, Redis, and HDFS, and publishes
one MetricSnapshot (see agents/contracts.py) to Redis for the Metric
Collector to read. This is the Gate-1 handoff -- ping Person B the moment
this runs cleanly end-to-end.

Usage:
    python exporter.py --interval-s 5
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

import redis
import requests
from kafka import KafkaConsumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from agents.contracts import MetricSnapshot  # noqa: E402

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "events"
CHECKPOINT_OFFSETS_DIR = "/bda/checkpoints/events/offsets"
REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_KEY = "bda:metrics:latest"

_last_end_offset: int | None = None
_last_end_offset_ts: float | None = None


def _kafka_end_offset() -> int:
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, enable_auto_commit=False)
    partitions = consumer.partitions_for_topic(TOPIC) or set()
    tps = [TopicPartition(TOPIC, p) for p in partitions]
    if not tps:
        consumer.close()
        return 0
    end_offsets = consumer.end_offsets(tps)
    consumer.close()
    return sum(end_offsets.values())


def _spark_committed_offset() -> int:
    """Spark Structured Streaming doesn't use a Kafka consumer group --
    it tracks its own progress in the checkpoint directory on HDFS. Shell
    out to `docker exec namenode ...` rather than WebHDFS: WebHDFS's
    OPEN redirects to a DataNode's internal Docker hostname, which isn't
    resolvable from the host running this exporter."""
    try:
        ls = subprocess.run(
            ["docker", "exec", "namenode", "hdfs", "dfs", "-ls", CHECKPOINT_OFFSETS_DIR],
            capture_output=True, text=True, timeout=10,
        )
        if ls.returncode != 0:
            return 0
        names = [line.split()[-1].rsplit("/", 1)[-1] for line in ls.stdout.splitlines() if "/" in line]
        batch_ids = sorted((int(n) for n in names if n.isdigit()), reverse=True)
        if not batch_ids:
            return 0
        latest = batch_ids[0]
        cat = subprocess.run(
            ["docker", "exec", "namenode", "hdfs", "dfs", "-cat", f"{CHECKPOINT_OFFSETS_DIR}/{latest}"],
            capture_output=True, text=True, timeout=10,
        )
        # format: "v1" line, a metadata JSON line, then {"events": {"0": offset, ...}}
        for line in reversed(cat.stdout.splitlines()):
            line = line.strip()
            if line.startswith("{") and TOPIC in line:
                offsets = json.loads(line).get(TOPIC, {})
                return sum(offsets.values())
        return 0
    except (subprocess.SubprocessError, ValueError, json.JSONDecodeError):
        return 0


def get_kafka_lag() -> tuple[int, float]:
    """Returns (lag, throughput_events_per_s). Lag is how far behind the
    Spark job's own checkpoint is from Kafka's latest offset -- this is
    the real signal for "is the pipeline keeping up", unlike a Kafka
    consumer-group lag (Spark doesn't commit to one)."""
    global _last_end_offset, _last_end_offset_ts

    end_offset = _kafka_end_offset()
    committed = _spark_committed_offset()
    lag = max(0, end_offset - committed)

    now = time.time()
    throughput = 0.0
    if _last_end_offset is not None and _last_end_offset_ts is not None:
        dt = now - _last_end_offset_ts
        if dt > 0:
            throughput = max(0.0, (end_offset - _last_end_offset) / dt)
    _last_end_offset, _last_end_offset_ts = end_offset, now

    return lag, throughput


SPARK_MASTER_JSON_URL = "http://localhost:8080/json/"
SPARK_PROGRESS_REDIS_KEY = "bda:spark_progress"


def get_spark_metrics(r: redis.Redis) -> tuple[float, float, int]:
    """Returns (batch_time_ms, input_rate, executor_count).
    executor_count comes from the Spark Master's own worker list -- one
    spark-worker container is one executor in this setup (see
    docker-compose.yml's SPARK_WORKER_CORES). This matters: the Fast
    Controller and Reasoner both reason about "how many executors do we
    already have", and a stale/fake count here means they could try to
    scale from 1 repeatedly without ever seeing a prior scale-up land.
    batch_time_ms/input_rate come from the streaming job's own
    RedisProgressListener (see spark-job/streaming_job.py) -- Structured
    Streaming doesn't expose per-query progress over the application
    REST API the way batch DStream jobs do, so the job publishes its own
    real numbers directly rather than this process trying to scrape or
    guess them."""
    executor_count = 0
    try:
        resp = requests.get(SPARK_MASTER_JSON_URL, timeout=2)
        resp.raise_for_status()
        workers = resp.json().get("workers", [])
        executor_count = sum(1 for w in workers if w.get("state") == "ALIVE")
    except requests.RequestException:
        pass

    batch_time_ms, input_rate = 0.0, 0.0
    raw = r.get(SPARK_PROGRESS_REDIS_KEY)
    if raw:
        progress = json.loads(raw)
        batch_time_ms = progress.get("batch_duration_ms", 0.0)
        input_rate = progress.get("input_rows_per_second", 0.0)

    return batch_time_ms, input_rate, executor_count


def get_redis_metrics(r: redis.Redis) -> tuple[float, float]:
    """TODO (Person A, Day 6): sample real command latency, e.g. time a
    PING round-trip, instead of this placeholder."""
    start = time.time()
    r.ping()
    latency_ms = (time.time() - start) * 1000
    mem_mb = r.info().get("used_memory", 0) / (1024 * 1024)
    return latency_ms, mem_mb


def get_hdfs_throughput() -> float:
    """TODO (Person A, Day 6): shell out to `hdfs dfsadmin -report` or
    read JMX metrics from the NameNode for real throughput."""
    return 0.0


def collect_snapshot(r: redis.Redis) -> MetricSnapshot:
    kafka_lag, kafka_throughput = get_kafka_lag()
    batch_time_ms, input_rate, executor_count = get_spark_metrics(r)
    redis_latency_ms, redis_mem_mb = get_redis_metrics(r)
    hdfs_write_mb_s = get_hdfs_throughput()
    return MetricSnapshot(
        ts=time.time(),
        kafka_lag=kafka_lag,
        kafka_throughput=kafka_throughput,
        spark_batch_time_ms=batch_time_ms,
        spark_input_rate=input_rate,
        spark_executor_count=executor_count,
        redis_latency_ms=redis_latency_ms,
        redis_mem_mb=redis_mem_mb,
        hdfs_write_mb_s=hdfs_write_mb_s,
    )


def run(interval_s: float, history_path: Optional[Path] = None) -> None:
    """history_path, if given, appends every published snapshot -- this
    is what experiments/runner.py scores utility from, independent of
    whether any agent made a decision this cycle (the "none" baseline
    makes zero decisions but must still be scorable)."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    if history_path:
        history_path.parent.mkdir(parents=True, exist_ok=True)
    while True:
        snapshot = collect_snapshot(r)
        r.set(METRICS_KEY, json.dumps(snapshot.to_dict()))
        if history_path:
            with history_path.open("a") as f:
                f.write(json.dumps(snapshot.to_dict()) + "\n")
        print(f"[exporter] published {snapshot}")
        time.sleep(interval_s)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval-s", type=float, default=5.0)
    parser.add_argument(
        "--history-path",
        type=Path,
        default=None,
        help="Append every snapshot here as JSONL (used by experiments/runner.py).",
    )
    args = parser.parse_args()
    run(args.interval_s, args.history_path)
