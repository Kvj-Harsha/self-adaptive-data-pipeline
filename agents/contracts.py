"""
Shared data contracts between the metrics exporter, the agents, the
experiment runner and the Control Room.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field, fields
from typing import Literal, Optional

ActionType = Literal[
    "scale_spark_executors",
    "throttle_producer",
    "adjust_trigger_interval",
    "rebalance_kafka_partitions",
]
ProposedBy = Literal["fast_controller", "reasoner", "operator"]

# Kafka lag above this is an SLA violation (scored by experiments/utility.py,
# drawn as the red line in the Control Room). A healthy pipeline still shows
# about (trigger interval + batch time) x ingest rate of lag: up to ~5.2k
# with 3 workers at burst rate, so the line sits above that.
SLA_LAG_THRESHOLD = 7_000


def _from_dict(cls, d: dict):
    names = {f.name for f in fields(cls)}
    return cls(**{k: v for k, v in d.items() if k in names})


@dataclass
class MetricSnapshot:
    """Unified telemetry snapshot published by metrics-exporter/exporter.py."""

    ts: float
    kafka_lag: int
    kafka_throughput: float
    spark_batch_time_ms: float
    spark_input_rate: float
    spark_executor_count: int
    redis_latency_ms: float
    redis_mem_mb: float
    hdfs_write_mb_s: float
    spark_processed_rate: float = 0.0
    producer_rate: float = 0.0
    producer_throttle: float = 1.0

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "MetricSnapshot":
        return _from_dict(cls, d)


@dataclass
class ActionObject:
    """A proposed (or executed) adaptation action."""

    action: ActionType
    value: float
    reason: str
    proposed_by: ProposedBy

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "ActionObject":
        return cls(
            action=d["action"],
            value=float(d["value"]),
            reason=str(d.get("reason", "")),
            proposed_by=d.get("proposed_by", "reasoner"),
        )


@dataclass
class ExperienceTuple:
    """One adaptation cycle's record, read back by the Reasoner and Meta-Learner."""

    ts: float
    context: MetricSnapshot
    decision: ActionObject
    outcome: Optional[MetricSnapshot] = None

    def to_dict(self) -> dict:
        return {
            "ts": self.ts,
            "context": self.context.to_dict(),
            "decision": self.decision.to_dict(),
            "outcome": self.outcome.to_dict() if self.outcome else None,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "ExperienceTuple":
        return cls(
            ts=d["ts"],
            context=MetricSnapshot.from_dict(d["context"]),
            decision=ActionObject.from_dict(d["decision"]),
            outcome=MetricSnapshot.from_dict(d["outcome"]) if d.get("outcome") else None,
        )


@dataclass
class AdaptationConfig:
    """Thresholds used by the Fast Controller and Verifier, tuned at runtime
    by the Meta-Learner and hot-reloaded by the Kernel on every tick."""

    lag_critical: int = 7_000
    batch_time_critical_ms: float = 9_000.0
    max_executors: int = 3
    min_executors: int = 1
    cooldown_s: int = 20
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "AdaptationConfig":
        return _from_dict(cls, d)


DEFAULT_CONFIG = AdaptationConfig()
