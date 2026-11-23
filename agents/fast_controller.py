"""
Fast Controller (Person B, PLAN.md Day 5).

Rule-based, sub-second reactions to crisis-level metrics. No LLM, no
network calls beyond what Execution Adapter needs -- this must be fast and
reliable, it's the safety net under the Reasoner.
"""

from __future__ import annotations

from typing import Optional

from agents.contracts import ActionObject, AdaptationConfig, MetricSnapshot


def decide(snapshot: MetricSnapshot, config: AdaptationConfig) -> Optional[ActionObject]:
    """Return an ActionObject if a crisis rule fires, else None.

    TODO (Person B, Day 5): tune these rules against real Gate-1 load-test
    data. Keep this function pure (no I/O) so it's trivial to unit test.
    """
    if snapshot.kafka_lag > config.lag_critical:
        return ActionObject(
            action="throttle_producer",
            value=0.5,  # halve producer rate
            reason=f"kafka_lag={snapshot.kafka_lag} exceeds lag_critical={config.lag_critical}",
            proposed_by="fast_controller",
        )

    if (
        snapshot.spark_batch_time_ms > config.batch_time_critical_ms
        and snapshot.spark_executor_count < config.max_executors
    ):
        return ActionObject(
            action="scale_spark_executors",
            value=snapshot.spark_executor_count + 1,
            reason=(
                f"spark_batch_time_ms={snapshot.spark_batch_time_ms} exceeds "
                f"batch_time_critical_ms={config.batch_time_critical_ms}"
            ),
            proposed_by="fast_controller",
        )

    return None
