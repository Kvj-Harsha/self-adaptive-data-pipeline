"""
Metrics Exporter.

Every few seconds, collects Kafka end offsets, the Spark job's own progress
(published by its StreamingQueryListener), the Spark master's live worker
count, the producer's current rate/throttle, Redis health and HDFS write
throughput, and publishes one MetricSnapshot to Redis.

Usage:
    python exporter.py --interval-s 2
"""

from __future__ import annotations

import argparse
import json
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
REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_KEY = "bda:metrics:latest"
METRICS_HISTORY_KEY = "bda:metrics:history"
HISTORY_LEN = 900
SPARK_MASTER_JSON_URL = "http://localhost:8080/json/"
SPARK_PROGRESS_REDIS_KEY = "bda:spark_progress"
PRODUCER_STATUS_URL = "http://127.0.0.1:5001/status"
DATANODE_JMX_URL = "http://localhost:9864/jmx?qry=Hadoop:service=DataNode,name=DataNodeActivity-*"


class Exporter:
    def __init__(self) -> None:
        self._r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        self._consumer: Optional[KafkaConsumer] = None
        self._last_end_offset: Optional[tuple[int, float]] = None
        self._last_hdfs_bytes: Optional[tuple[int, float]] = None

    def _kafka_end_offset(self) -> int:
        if self._consumer is None:
            self._consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, enable_auto_commit=False)
        partitions = self._consumer.partitions_for_topic(TOPIC) or set()
        tps = [TopicPartition(TOPIC, p) for p in partitions]
        if not tps:
            return 0
        return sum(self._consumer.end_offsets(tps).values())

    def _spark_progress(self) -> dict:
        raw = self._r.get(SPARK_PROGRESS_REDIS_KEY)
        return json.loads(raw) if raw else {}

    def kafka_lag(self, progress: dict) -> tuple[int, float]:
        """(lag, ingest events/s). Spark Structured Streaming doesn't commit
        to a Kafka consumer group, so lag is measured against the offsets
        its last completed batch processed."""
        end_offset = self._kafka_end_offset()
        now = time.time()
        throughput = 0.0
        if self._last_end_offset is not None:
            prev, prev_ts = self._last_end_offset
            if now > prev_ts:
                throughput = max(0.0, (end_offset - prev) / (now - prev_ts))
        self._last_end_offset = (end_offset, now)

        processed = progress.get("processed_offset")
        lag = max(0, end_offset - processed) if processed else 0
        return lag, throughput

    @staticmethod
    def spark_workers() -> int:
        try:
            resp = requests.get(SPARK_MASTER_JSON_URL, timeout=2)
            resp.raise_for_status()
            return sum(1 for w in resp.json().get("workers", []) if w.get("state") == "ALIVE")
        except requests.RequestException:
            return 0

    @staticmethod
    def producer_status() -> tuple[float, float]:
        try:
            s = requests.get(PRODUCER_STATUS_URL, timeout=1).json()
            return float(s.get("target_rate", 0.0)), float(s.get("throttle", 1.0))
        except (requests.RequestException, ValueError):
            return 0.0, 1.0

    def redis_health(self) -> tuple[float, float]:
        start = time.time()
        self._r.ping()
        latency_ms = (time.time() - start) * 1000
        mem_mb = self._r.info("memory").get("used_memory", 0) / (1024 * 1024)
        return latency_ms, mem_mb

    def hdfs_write_mb_s(self) -> float:
        try:
            beans = requests.get(DATANODE_JMX_URL, timeout=2).json().get("beans", [])
            written = sum(int(b.get("BytesWritten", 0)) for b in beans)
        except (requests.RequestException, ValueError):
            return 0.0
        now = time.time()
        rate = 0.0
        if self._last_hdfs_bytes is not None:
            prev, prev_ts = self._last_hdfs_bytes
            if now > prev_ts:
                rate = max(0.0, (written - prev) / (now - prev_ts)) / (1024 * 1024)
        self._last_hdfs_bytes = (written, now)
        return rate

    def collect(self) -> MetricSnapshot:
        progress = self._spark_progress()
        lag, throughput = self.kafka_lag(progress)
        producer_rate, throttle = self.producer_status()
        redis_latency_ms, redis_mem_mb = self.redis_health()
        return MetricSnapshot(
            ts=time.time(),
            kafka_lag=lag,
            kafka_throughput=throughput,
            spark_batch_time_ms=float(progress.get("batch_duration_ms", 0.0)),
            spark_input_rate=float(progress.get("input_rows_per_second", 0.0)),
            spark_executor_count=self.spark_workers(),
            redis_latency_ms=redis_latency_ms,
            redis_mem_mb=redis_mem_mb,
            hdfs_write_mb_s=self.hdfs_write_mb_s(),
            spark_processed_rate=float(progress.get("processed_rows_per_second", 0.0)),
            producer_rate=producer_rate,
            producer_throttle=throttle,
        )

    def run(self, interval_s: float, history_path: Optional[Path] = None) -> None:
        """history_path appends every snapshot as JSONL; experiments/runner.py
        scores utility from it, independent of whether any agent acted."""
        if history_path:
            history_path.parent.mkdir(parents=True, exist_ok=True)
        while True:
            started = time.time()
            try:
                snapshot = self.collect()
                payload = json.dumps(snapshot.to_dict())
                pipe = self._r.pipeline()
                pipe.set(METRICS_KEY, payload)
                pipe.rpush(METRICS_HISTORY_KEY, payload)
                pipe.ltrim(METRICS_HISTORY_KEY, -HISTORY_LEN, -1)
                pipe.execute()
                if history_path:
                    with history_path.open("a") as f:
                        f.write(payload + "\n")
                print(f"[exporter] lag={snapshot.kafka_lag} workers={snapshot.spark_executor_count} "
                      f"in={snapshot.kafka_throughput:.0f}/s processed={snapshot.spark_processed_rate:.0f}/s",
                      flush=True)
            except Exception as exc:  # keep publishing through transient infra hiccups
                print(f"[exporter] collect failed: {exc!r}", flush=True)
                self._consumer = None
            time.sleep(max(0.0, interval_s - (time.time() - started)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval-s", type=float, default=2.0)
    parser.add_argument("--history-path", type=Path, default=None,
                        help="Append every snapshot here as JSONL (used by experiments/runner.py).")
    args = parser.parse_args()
    Exporter().run(args.interval_s, args.history_path)
