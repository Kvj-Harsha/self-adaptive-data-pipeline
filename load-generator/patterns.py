"""
Load patterns: functions of elapsed seconds -> target events/sec.

SCENARIOS are the patterns the Control Room can trigger at runtime; each
starts its clock when triggered and settles back to the base rate.
"""

from __future__ import annotations

import math
import os
from functools import partial

BASE_RATE = float(os.environ.get("BASE_RATE", "150"))
BURST_RATE = float(os.environ.get("BURST_RATE", "900"))


def steady(elapsed_s: float, base_rate: float = BASE_RATE) -> float:
    return base_rate


def burst(elapsed_s: float, base_rate: float = BASE_RATE, burst_rate: float = BURST_RATE,
          burst_start_s: float = 0.0, burst_duration_s: float = 90.0) -> float:
    if burst_start_s <= elapsed_s < burst_start_s + burst_duration_s:
        return burst_rate
    return base_rate


def gradual_ramp(elapsed_s: float, base_rate: float = BASE_RATE, peak_rate: float = BURST_RATE,
                 ramp_duration_s: float = 120.0) -> float:
    progress = min(elapsed_s / ramp_duration_s, 1.0)
    return base_rate + (peak_rate - base_rate) * progress


def sine_wave(elapsed_s: float, base_rate: float = BASE_RATE * 3, amplitude: float = BASE_RATE * 2,
              period_s: float = 60.0) -> float:
    return base_rate + amplitude * math.sin(2 * math.pi * elapsed_s / period_s)


SCENARIOS = {
    "steady": steady,
    "burst": burst,
    "spike": partial(burst, burst_rate=BURST_RATE * 2, burst_duration_s=20.0),
    "ramp": gradual_ramp,
    "wave": sine_wave,
}

# Back-compat alias used by experiments/runner.py's --pattern flag.
PATTERNS = {**SCENARIOS, "burst": partial(burst, burst_start_s=30.0, burst_duration_s=60.0)}
