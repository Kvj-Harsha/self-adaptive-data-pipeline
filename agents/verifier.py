"""
Verifier (Person B, PLAN.md Day 7-8).

Safety backstop: every proposed ActionObject, whether from the Fast
Controller or the Reasoner, passes through here before reaching the
Execution Adapter. Gate 2's acceptance test is "inject an unsafe action
and confirm it's rejected" -- write that test alongside this module.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from agents.contracts import ActionObject, AdaptationConfig


@dataclass
class VerificationResult:
    accepted: bool
    reason: str


class Verifier:
    """Takes `config` fresh on every `verify()` call rather than storing
    it at construction -- the Kernel hot-reloads AdaptationConfig on
    every poll (see meta_learner.load_config), and a Verifier that
    cached a stale config at startup would silently ignore the
    Meta-Learner's threshold updates. `_last_scale_action_ts` is the one
    thing that genuinely is instance state (it must persist across
    config reloads to enforce the cooldown)."""

    def __init__(self) -> None:
        self._last_scale_action_ts: float = 0.0

    def verify(self, action: ActionObject, config: AdaptationConfig) -> VerificationResult:
        """TODO (Person B, Day 7-8): extend with more invariants as needed
        (cost budget, etc). Keep each check small and independently
        testable."""
        if action.action == "scale_spark_executors":
            if not (config.min_executors <= action.value <= config.max_executors):
                return VerificationResult(
                    False,
                    f"requested executors={action.value} outside "
                    f"[{config.min_executors}, {config.max_executors}]",
                )
            now = time.time()
            if now - self._last_scale_action_ts < config.cooldown_s:
                return VerificationResult(
                    False,
                    f"cooldown active ({config.cooldown_s}s) -- last scale action too recent",
                )
            self._last_scale_action_ts = now

        if action.action == "throttle_producer" and not (0.0 < action.value <= 1.0):
            return VerificationResult(False, f"invalid throttle rate={action.value}")

        return VerificationResult(True, "ok")
