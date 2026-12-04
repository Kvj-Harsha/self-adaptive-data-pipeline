import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agents.contracts import MetricSnapshot  # noqa: E402


@pytest.fixture
def snap():
    def make(**overrides) -> MetricSnapshot:
        base = dict(
            ts=time.time(), kafka_lag=500, kafka_throughput=150.0, spark_batch_time_ms=2000.0,
            spark_input_rate=150.0, spark_executor_count=1, redis_latency_ms=1.0, redis_mem_mb=5.0,
            hdfs_write_mb_s=0.1, spark_processed_rate=300.0, producer_rate=150.0, producer_throttle=1.0,
        )
        base.update(overrides)
        return MetricSnapshot(**base)

    return make


class FakeRedis:
    """Just enough of redis-py for the Kernel and Budget."""

    def __init__(self):
        self.kv, self.stream = {}, []

    def get(self, key):
        return self.kv.get(key)

    def set(self, key, value, ex=None):
        self.kv[key] = value

    def xadd(self, key, fields, maxlen=None, approximate=True):
        self.stream.append(fields)

    def pipeline(self):
        return self

    def incrbyfloat(self, key, amount):
        self.kv[key] = float(self.kv.get(key, 0)) + amount

    def incr(self, key):
        self.kv[key] = int(self.kv.get(key, 0)) + 1

    def incrby(self, key, amount):
        self.kv[key] = int(self.kv.get(key, 0)) + amount

    def execute(self):
        pass


@pytest.fixture
def fake_redis():
    return FakeRedis()
