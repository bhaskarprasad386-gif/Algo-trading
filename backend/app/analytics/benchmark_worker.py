"""Deterministic CPU workload used only by the analytics isolation benchmark.

This handler is deliberately not imported by the production analytics service
unless an operator explicitly selects it as ANALYTICS_HANDLER for a benchmark.
"""
from __future__ import annotations

import math


def run_cpu_benchmark(payload: dict) -> dict:
    """Perform bounded deterministic floating-point work and return a checksum."""
    iterations = payload.get("iterations", 10000)
    if isinstance(iterations, bool) or not isinstance(iterations, int) or not 1 <= iterations <= 2_000_000:
        raise ValueError("iterations must be an integer in [1, 2000000]")
    seed = payload.get("seed", 1)
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise ValueError("seed must be an integer")
    value = float((seed % 997) + 1)
    for index in range(iterations):
        value = math.sin(value + index * 1e-7) * 0.5 + math.cos(value * 0.25) * 0.5
    return {"iterations": iterations, "checksum": value}
