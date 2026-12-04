"""
Metric Collector: reads the latest MetricSnapshot published to Redis by
metrics-exporter/exporter.py.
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
        raw = self._redis.get(METRICS_KEY)
        if raw is None:
            return None
        return MetricSnapshot.from_dict(json.loads(raw))
