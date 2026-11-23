"""
Load patterns (Person A, PLAN.md Day 3).

Each pattern is a function of elapsed seconds -> target events/sec.
Gate 1 and Gate 2's acceptance tests both run the "burst" pattern, so get
that one right first.
"""

from __future__ import annotations

import math


def steady(elapsed_s: float, base_rate: float = 50.0) -> float:
    return base_rate


def burst(elapsed_s: float, base_rate: float = 50.0, burst_rate: float = 500.0,
          burst_start_s: float = 30.0, burst_duration_s: float = 30.0) -> float:
    if burst_start_s <= elapsed_s < burst_start_s + burst_duration_s:
        return burst_rate
    return base_rate


def gradual_ramp(elapsed_s: float, base_rate: float = 50.0, peak_rate: float = 400.0,
                  ramp_duration_s: float = 120.0) -> float:
    progress = min(elapsed_s / ramp_duration_s, 1.0)
    return base_rate + (peak_rate - base_rate) * progress


def flash_crash(elapsed_s: float, base_rate: float = 300.0, crash_rate: float = 20.0,
                 crash_start_s: float = 30.0) -> float:
    return crash_rate if elapsed_s >= crash_start_s else base_rate


def sine_wave(elapsed_s: float, base_rate: float = 100.0, amplitude: float = 80.0,
              period_s: float = 60.0) -> float:
    return base_rate + amplitude * math.sin(2 * math.pi * elapsed_s / period_s)


PATTERNS = {
    "steady": steady,
    "burst": burst,
    "gradual_ramp": gradual_ramp,
    "flash_crash": flash_crash,
    "sine_wave": sine_wave,
}
