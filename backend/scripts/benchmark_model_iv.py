#!/usr/bin/env python3
"""Reproducible Model IV numerical workload benchmark (not VPS certification).

Run from the backend directory in the project virtualenv:
  python scripts/benchmark_model_iv.py --repeats 5 --output artifacts/model-iv-benchmark.json

The benchmark exercises the exact bounded worker handler with deterministic,
synthetic European option marks. It measures handler wall time and Python
allocation peak; it does not measure process startup, IPC, cgroup enforcement,
broker callbacks, or Shared Runner / IV Scanner latency.
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
import tracemalloc
from pathlib import Path
from typing import Iterable

from app.analytics.model_iv import black_scholes_price
from app.analytics.model_iv_worker import run_model_iv


def percentile(values: Iterable[float], quantile: float) -> float | None:
    ordered = sorted(values)
    if not ordered:
        return None
    index = max(0, min(len(ordered) - 1, int(round((len(ordered) - 1) * quantile))))
    return round(ordered[index], 6)


def build_contracts(count: int) -> list[dict[str, float | str]]:
    """Create deterministic ATM/OTM CE/PE marks with known volatility."""
    contracts: list[dict[str, float | str]] = []
    spot = 25000.0
    years = 21 / 365
    rate = 0.065
    dividend_yield = 0.01
    for index in range(count):
        strike = spot + ((index % 9) - 4) * 100
        option_type = "CE" if index % 2 == 0 else "PE"
        volatility = 0.16 + (index % 17) * 0.005
        premium = black_scholes_price(
            option_type, spot, strike, years, volatility, rate, dividend_yield
        )
        contracts.append({
            "option_type": option_type,
            "spot": spot,
            "strike": strike,
            "years_to_expiry": years,
            "premium": premium,
        })
    return contracts


def run(repeats: int, batch_sizes: list[int]) -> dict:
    if isinstance(repeats, bool) or not isinstance(repeats, int) or repeats < 1:
        raise ValueError("repeats must be a positive integer")
    if (
        not isinstance(batch_sizes, list)
        or not batch_sizes
        or any(isinstance(size, bool) or not isinstance(size, int) or size < 1 or size > 256 for size in batch_sizes)
        or len(set(batch_sizes)) != len(batch_sizes)
    ):
        raise ValueError("batch_sizes must contain unique integers in [1, 256]")
    measurements = []
    for size in batch_sizes:
        payload = {
            "risk_free_rate": 0.065,
            "dividend_yield": 0.01,
            "contracts": build_contracts(size),
        }
        durations_ms: list[float] = []
        peaks_kib: list[float] = []
        repeat_accounting: list[bool] = []
        final_result: dict = {}
        for _ in range(repeats):
            # Keep allocation tracing out of the latency measurement: tracing
            # materially changes Python allocation-heavy handler timings.
            started = time.perf_counter_ns()
            final_result = run_model_iv(payload)
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            durations_ms.append(elapsed_ms)
            repeat_accounting.append(
                final_result.get("accepted") == size
                and final_result.get("accepted") == final_result.get("succeeded", 0) + final_result.get("failed", 0)
                and len(final_result.get("results", [])) == size
                and final_result.get("failed") == 0
                and final_result.get("succeeded") == size
            )

        memory_accounting: list[bool] = []
        for _ in range(repeats):
            tracemalloc.start()
            try:
                memory_result = run_model_iv(payload)
                _current, peak_bytes = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            peaks_kib.append(peak_bytes / 1024)
            memory_accounting.append(
                memory_result.get("accepted") == size
                and memory_result.get("accepted") == memory_result.get("succeeded", 0) + memory_result.get("failed", 0)
                and len(memory_result.get("results", [])) == size
                and memory_result.get("failed") == 0
                and memory_result.get("succeeded") == size
            )
        errors = [
            row.get("absolute_price_error", 0.0)
            for row in final_result.get("results", [])
            if row.get("status") == "ok"
        ]
        measurements.append({
            "batch_size": size,
            "repeats": repeats,
            "succeeded": final_result.get("succeeded", 0),
            "failed": final_result.get("failed", 0),
            "wall_time_ms": {
                "min": round(min(durations_ms), 6),
                "median": round(statistics.median(durations_ms), 6),
                "p95": percentile(durations_ms, 0.95),
                "max": round(max(durations_ms), 6),
            },
            "python_allocation_peak_kib": {
                "median": round(statistics.median(peaks_kib), 3),
                "max": round(max(peaks_kib), 3),
            },
            "max_absolute_price_error": round(max(errors), 12) if errors else None,
            "all_rows_accounted": (
                final_result.get("accepted") == final_result.get("succeeded", 0) + final_result.get("failed", 0)
                and len(final_result.get("results", [])) == size
            ),
            "all_repeats_accounted_and_solved": all(repeat_accounting),
            "memory_passes": len(memory_accounting),
            "all_memory_passes_accounted_and_solved": all(memory_accounting),
        })
    return {
        "schema_version": 1,
        "classification": "MODEL_IV_HANDLER_BENCHMARK_NOT_PROCESS_OR_PRODUCTION_CERTIFICATION",
        "engine": "black-scholes-european-bisection-v1",
        "volatility_unit": "annualized_decimal",
        "configuration": {"repeats": repeats, "batch_sizes": batch_sizes},
        "measurements": measurements,
        "acceptance": {
            "all_rows_accounted": all(row["all_rows_accounted"] for row in measurements),
            "all_repeats_accounted_and_solved": all(row["all_repeats_accounted_and_solved"] for row in measurements),
            "all_memory_passes_accounted_and_solved": all(row["all_memory_passes_accounted_and_solved"] for row in measurements),
            "all_contracts_solved": all(row["failed"] == 0 and row["succeeded"] == row["batch_size"] for row in measurements),
            "production_latency_certified": False,
        },
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--batch-sizes", default="1,32,128,256")
    parser.add_argument("--output")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be at least 1")
    try:
        sizes = [int(value.strip()) for value in args.batch_sizes.split(",")]
    except ValueError:
        parser.error("--batch-sizes must be comma-separated integers")
    if not sizes or any(size < 1 or size > 256 for size in sizes) or len(set(sizes)) != len(sizes):
        parser.error("--batch-sizes must contain unique integers in [1, 256]")
    args.batch_sizes = sizes
    return args


def main() -> int:
    args = parse_args()
    report = run(args.repeats, args.batch_sizes)
    rendered = json.dumps(report, indent=2, sort_keys=True)
    print(rendered)
    if args.output:
        destination = Path(args.output)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(rendered + "\n", encoding="utf-8")
    return 0 if (
        report["acceptance"]["all_rows_accounted"]
        and report["acceptance"]["all_repeats_accounted_and_solved"]
        and report["acceptance"]["all_memory_passes_accounted_and_solved"]
        and report["acceptance"]["all_contracts_solved"]
    ) else 1


if __name__ == "__main__":
    raise SystemExit(main())
