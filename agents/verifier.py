"""
Verifier: safety backstop. Every proposed action, from the Fast Controller,
the Reasoner or an operator, passes through here before execution.

Config is passed in on every call rather than stored, because the Kernel
hot-reloads it and the Meta-Learner may have changed it since the last call.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Optional

from agents.contracts import ActionObject, AdaptationConfig, MetricSnapshot

# Removing a worker is only safe once the backlog is nearly gone; normal
# steady-state lag (one trigger interval of arrivals) stays well under this.
SCALE_IN_MAX_LAG_FRACTION = 0.1


@dataclass
class VerificationResult:
    accepted: bool
    reason: str


class Verifier:
    def __init__(self) -> None:
        self._last_scale_action_ts: float = 0.0

    def verify(
        self,
        action: ActionObject,
        config: AdaptationConfig,
        snapshot: Optional[MetricSnapshot] = None,
        now: Optional[float] = None,
    ) -> VerificationResult:
        now = time.time() if now is None else now

        if action.action == "scale_spark_executors":
            if action.value != int(action.value):
                return VerificationResult(False, f"executor count must be a whole number, got {action.value}")
            if not (config.min_executors <= action.value <= config.max_executors):
                return VerificationResult(
                    False, f"requested executors={action.value:g} outside [{config.min_executors}, {config.max_executors}]"
                )
            if (
                snapshot is not None
                and action.value < snapshot.spark_executor_count
                and snapshot.kafka_lag > SCALE_IN_MAX_LAG_FRACTION * config.lag_critical
            ):
                return VerificationResult(
                    False, f"refusing to remove capacity while kafka_lag={snapshot.kafka_lag} is above "
                           f"{SCALE_IN_MAX_LAG_FRACTION:.0%} of lag_critical={config.lag_critical}"
                )
            if now - self._last_scale_action_ts < config.cooldown_s:
                wait = config.cooldown_s - (now - self._last_scale_action_ts)
                return VerificationResult(False, f"scaling cooldown active ({wait:.0f}s of {config.cooldown_s}s left)")
            self._last_scale_action_ts = now
            return VerificationResult(True, "within executor bounds, cooldown clear")

        if action.action == "throttle_producer":
            if not (0.0 < action.value <= 1.0):
                return VerificationResult(False, f"throttle factor must be in (0, 1], got {action.value:g}")
            return VerificationResult(True, "throttle factor in range")

        return VerificationResult(False, f"action {action.action!r} is not enabled")
