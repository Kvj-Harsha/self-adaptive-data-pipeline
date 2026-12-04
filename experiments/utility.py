"""
Utility metric:

    utility = w1*(1 - SLA_violation_rate) + w2*(1 - avg_cost) + w3*(1 - oscillation_rate)

SLA violations and cost are scored from the continuous MetricSnapshot
history (metrics-exporter/exporter.py --history-path), not from agent
decisions: the no-adaptation baseline makes zero decisions, so scoring
those from decisions would hand it a perfect score. Oscillation is scored
from decisions since it's about how the agent layer behaves.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List

from agents.contracts import SLA_LAG_THRESHOLD, ExperienceTuple, MetricSnapshot

COST_PER_EXECUTOR = 1.0


@dataclass
class UtilityWeights:
    sla: float = 0.5
    cost: float = 0.3
    oscillation: float = 0.2


def sla_violation_rate(snapshots: List[MetricSnapshot]) -> float:
    """Fraction of snapshots whose Kafka lag (how far processing trails
    ingestion) exceeds the SLA threshold."""
    if not snapshots:
        return 0.0
    violations = sum(1 for s in snapshots if s.kafka_lag > SLA_LAG_THRESHOLD)
    return violations / len(snapshots)


def avg_cost(snapshots: List[MetricSnapshot], max_executors: int) -> float:
    if not snapshots or max_executors <= 0:
        return 0.0
    avg_executors = sum(s.spark_executor_count for s in snapshots) / len(snapshots)
    return (avg_executors * COST_PER_EXECUTOR) / (max_executors * COST_PER_EXECUTOR)


def oscillation_rate(experiences: List[ExperienceTuple]) -> float:
    """Fraction of consecutive scale actions that reverse direction --
    a proxy for "the system is flapping"."""
    scale_values = [
        e.decision.value
        for e in experiences
        if e.decision.action == "scale_spark_executors"
    ]
    if len(scale_values) < 3:
        return 0.0
    reversals = 0
    for i in range(1, len(scale_values) - 1):
        prev_delta = scale_values[i] - scale_values[i - 1]
        next_delta = scale_values[i + 1] - scale_values[i]
        if prev_delta != 0 and next_delta != 0 and (prev_delta > 0) != (next_delta > 0):
            reversals += 1
    return reversals / (len(scale_values) - 2)


def total_utility(
    snapshots: List[MetricSnapshot],
    experiences: List[ExperienceTuple],
    max_executors: int,
    weights: UtilityWeights = UtilityWeights(),
) -> float:
    return (
        weights.sla * (1 - sla_violation_rate(snapshots))
        + weights.cost * (1 - avg_cost(snapshots, max_executors))
        + weights.oscillation * (1 - oscillation_rate(experiences))
    )
