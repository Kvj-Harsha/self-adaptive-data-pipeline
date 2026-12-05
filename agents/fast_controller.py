"""
Fast Controller: rule-based, sub-second reactions to crisis-level metrics.

Pure function, no I/O -- it's the safety net under the Reasoner, so it has
to be fast, predictable and trivially testable.
"""

from __future__ import annotations

from typing import Optional

from agents.contracts import ActionObject, AdaptationConfig, MetricSnapshot

THROTTLE_FACTOR = 0.5
RESTORE_LAG_FRACTION = 0.3  # lift the throttle once lag < 30% of lag_critical


def decide(snapshot: MetricSnapshot, config: AdaptationConfig) -> Optional[ActionObject]:
    """Return an ActionObject if a rule fires, else None."""
    if snapshot.spark_executor_count < config.min_executors:
        return ActionObject(
            action="scale_spark_executors",
            value=config.min_executors,
            reason=f"only {snapshot.spark_executor_count} Spark worker(s) alive, below the minimum of "
                   f"{config.min_executors}; restoring capacity",
            proposed_by="fast_controller",
        )

    if snapshot.kafka_lag > config.lag_critical and snapshot.producer_throttle > THROTTLE_FACTOR:
        return ActionObject(
            action="throttle_producer",
            value=THROTTLE_FACTOR,
            reason=f"kafka_lag={snapshot.kafka_lag} exceeds lag_critical={config.lag_critical}; "
                   f"shedding load while capacity catches up",
            proposed_by="fast_controller",
        )

    if (
        snapshot.spark_batch_time_ms > config.batch_time_critical_ms
        and snapshot.spark_executor_count < config.max_executors
    ):
        return ActionObject(
            action="scale_spark_executors",
            value=snapshot.spark_executor_count + 1,
            reason=f"spark_batch_time_ms={snapshot.spark_batch_time_ms:.0f} exceeds "
                   f"batch_time_critical_ms={config.batch_time_critical_ms:.0f}",
            proposed_by="fast_controller",
        )

    if (
        snapshot.producer_throttle < 1.0
        and snapshot.kafka_lag < config.lag_critical * RESTORE_LAG_FRACTION
    ):
        return ActionObject(
            action="throttle_producer",
            value=1.0,
            reason=f"kafka_lag={snapshot.kafka_lag} back under control; restoring full producer rate",
            proposed_by="fast_controller",
        )

    return None
