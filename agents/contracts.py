"""
Shared data contracts for the self-adaptive pipeline (see PLAN.md).

These four shapes are the interfaces between the three people's modules.
Changing a field here after Day 1 needs a heads-up to both other people
before merging (see PLAN.md > Team workflow > Git branching & review).
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from typing import Literal, Optional

ActionType = Literal[
    "scale_spark_executors",
    "throttle_producer",
    "adjust_trigger_interval",
    "rebalance_kafka_partitions",
]
ProposedBy = Literal["fast_controller", "reasoner"]


@dataclass
class MetricSnapshot:
    """Unified telemetry snapshot. Produced by the Metrics Exporter
    (Person A), consumed by the Metric Collector (Person B)."""

    ts: float
    kafka_lag: int
    kafka_throughput: float
    spark_batch_time_ms: float
    spark_input_rate: float
    spark_executor_count: int
    redis_latency_ms: float
    redis_mem_mb: float
    hdfs_write_mb_s: float

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "MetricSnapshot":
        return cls(**{f: d[f] for f in cls.__dataclass_fields__})


@dataclass
class ActionObject:
    """A proposed (or executed) adaptation action. Produced by the Fast
    Controller or the Reasoner, consumed by the Verifier -> Execution
    Adapter."""

    action: ActionType
    value: float
    reason: str
    proposed_by: ProposedBy

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "ActionObject":
        return cls(**{f: d[f] for f in cls.__dataclass_fields__})


@dataclass
class ExperienceTuple:
    """One adaptation cycle's record. Written by the Kernel, read by the
    Reasoner (for context) and the Meta-Learner (for reflection)."""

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
    """Thresholds read by the Kernel/Fast Controller, written by the
    Meta-Learner. Hot-reloaded on every Kernel poll -- no service restart
    needed when this changes."""

    lag_critical: int = 10_000
    batch_time_critical_ms: float = 4_000.0
    max_executors: int = 4
    min_executors: int = 1
    cooldown_s: int = 60
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "AdaptationConfig":
        return cls(**{f: d[f] for f in cls.__dataclass_fields__ if f in d})


DEFAULT_CONFIG = AdaptationConfig()
