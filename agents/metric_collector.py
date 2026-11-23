"""
Metric Collector (Person B, PLAN.md Day 3-4).

Consumes the unified snapshot published by metrics-exporter/exporter.py
(Person A, Day 6) and turns it into a MetricSnapshot the Kernel can reason
about. Until Day 6, test this against mocked snapshots -- don't block on
Person A's real exporter.
"""

from __future__ import annotations

import json
from typing import Optional

import redis

from agents.contracts import MetricSnapshot

METRICS_KEY = "bda:metrics:latest"


class MetricCollector:
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379):
        self._redis = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)

    def poll(self) -> Optional[MetricSnapshot]:
        """Fetch the latest published snapshot, or None if nothing yet."""
        raw = self._redis.get(METRICS_KEY)
        if raw is None:
            return None
        return MetricSnapshot.from_dict(json.loads(raw))


def mock_snapshot(**overrides) -> MetricSnapshot:
    """Convenience helper for testing without the real exporter running."""
    import time

    base = dict(
        ts=time.time(),
        kafka_lag=0,
        kafka_throughput=100.0,
        spark_batch_time_ms=500.0,
        spark_input_rate=100.0,
        spark_executor_count=1,
        redis_latency_ms=1.0,
        redis_mem_mb=10.0,
        hdfs_write_mb_s=1.0,
    )
    base.update(overrides)
    return MetricSnapshot(**base)
