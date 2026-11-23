"""
World Model (Person C, PLAN.md Day 3-4).

"What-if" prediction for a candidate action. Start with a hand-built
lookup table (below); once Gate 1 produces real experience data, consider
fitting a simple regression over (action, before-metric) -> after-metric
in the Knowledge Base instead.
"""

from __future__ import annotations

from agents.contracts import ActionObject, MetricSnapshot

# TODO (Person C, Day 3-4): replace with values observed during Gate 1
# load tests. These are placeholders only.
_EMPIRICAL_EFFECTS = {
    "scale_spark_executors": {"spark_batch_time_ms": 0.7},  # multiply by this
    "throttle_producer": {"kafka_lag": 0.5},
    "adjust_trigger_interval": {"spark_batch_time_ms": 1.0},
}


def predict(snapshot: MetricSnapshot, action: ActionObject) -> MetricSnapshot:
    """Return a predicted post-action snapshot. Deliberately simple --
    this is a heuristic multiplier table, not a simulator."""
    effects = _EMPIRICAL_EFFECTS.get(action.action, {})
    predicted = MetricSnapshot(**snapshot.to_dict())
    for field, multiplier in effects.items():
        setattr(predicted, field, getattr(predicted, field) * multiplier)
    return predicted
