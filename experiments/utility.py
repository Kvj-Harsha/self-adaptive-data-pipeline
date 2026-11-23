"""
Utility metric (Person C, PLAN.md Day 12-13).

Utility = w1*(1 - SLA_violation_rate) + w2*(1 - avg_cost) + w3*(1 - oscillation_rate)

Mirrors the POLARIS paper's Table 2 "Total Utility" comparison across the
4 configurations defined in PLAN.md.

SLA violation rate and avg cost are scored from a continuous
MetricSnapshot history (see metrics-exporter/exporter.py --history-path),
NOT from agent decisions -- the "none" baseline makes zero decisions by
definition, so scoring those two from ExperienceTuples would always give
it a perfect 1.0 for both, which is backwards. Oscillation is scored from
decisions since it's inherently about how the agent layer behaves.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List

from agents.contracts import ExperienceTuple, MetricSnapshot

SLA_LAG_THRESHOLD = 800  # TODO (Person C): tune further once real load profiles exist
COST_PER_EXECUTOR = 1.0


@dataclass
class UtilityWeights:
    sla: float = 0.5
    cost: float = 0.3
    oscillation: float = 0.2


def sla_violation_rate(snapshots: List[MetricSnapshot]) -> float:
    """SLA is scored on kafka_lag, not spark_batch_time_ms. This trivial
    windowed-count job is light enough that Spark keeps up with even the
    burst rate without its per-batch duration moving much (measured:
    ~2-4s whether input is 50/s or 350/s) -- the actual bottleneck this
    system's agents are fighting is Kafka consumer lag building up, and
    that metric moves by 10x+ between a mitigated and an unmitigated run.
    Scoring SLA on the metric the agents actually control is also a
    closer match to the paper's framing (response-time SLA violations)
    than scoring it on a metric that's flat regardless of what they do."""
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
