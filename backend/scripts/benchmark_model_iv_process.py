#!/usr/bin/env python3
"""Measure Model IV through its spawned analytics worker and IPC boundary.

Synthetic European marks only. This is not cgroup enforcement, broker callback,
Shared Runner, IV Scanner, or VPS production certification.
Run from the backend directory in the project virtualenv.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import time

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
)
from scripts.benchmark_model_iv import build_contracts, percentile


def run(
    repeats: int = 3,
    batch_sizes: list[int] | None = None,
    timeout_seconds: float = 15.0,
) -> dict:
    if isinstance(repeats, bool) or not isinstance(repeats, int) or repeats < 1:
        raise ValueError("repeats must be a positive integer")
    sizes = [1, 32, 128, 256] if batch_sizes is None else batch_sizes
    if (
        not isinstance(sizes, list)
        or not sizes
        or any(isinstance(size, bool) or not isinstance(size, int) or not 1 <= size <= 256 for size in sizes)
        or len(set(sizes)) != len(sizes)
    ):
        raise ValueError("batch_sizes must contain unique integers in [1, 256]")
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
        raise ValueError("timeout_seconds must be finite and positive")
    timeout_seconds = float(timeout_seconds)
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be finite and positive")

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "app.analytics.model_iv_worker:run_model_iv",
        enabled=True,
        process_name="model-iv-benchmark-worker",
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=15,
            restart_limit=0,
            startup_timeout_seconds=10.0,
            shutdown_timeout_seconds=3.0,
            max_payload_bytes=128 * 1024,
            max_result_bytes=512 * 1024,
        ),
    )
    startup_started = time.perf_counter_ns()
    startup_ms = None
    measurements = []
    accepted = successful = failed = unknown = 0
    errors: list[str] = []
    try:
        if not supervisor.start():
            raise RuntimeError("Model IV benchmark worker did not start")
        startup_ms = (time.perf_counter_ns() - startup_started) / 1_000_000

        for size in sizes:
            payload = {
                "risk_free_rate": 0.065,
                "dividend_yield": 0.01,
                "contracts": build_contracts(size),
            }
            end_to_end_ms = []
            worker_ms = []
            for _ in range(repeats):
                started = time.perf_counter_ns()
                job_id = supervisor.submit(payload)
                if job_id is None:
                    raise RuntimeError("Model IV process benchmark admission was rejected")
                accepted += 1
                deadline = time.monotonic() + timeout_seconds
                terminal = None
                while time.monotonic() < deadline:
                    for result in supervisor.poll_results(limit=16):
                        if result.get("job_id") == job_id:
                            terminal = result
                            break
                    if terminal is not None:
                        break
                    time.sleep(0.002)
                elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
                if terminal is None:
                    unknown += 1
                    raise TimeoutError(f"Model IV job outcome unknown after timeout: {job_id}")
                if terminal.get("ok") is not True:
                    failed += 1
                    raise RuntimeError(f"Model IV worker failed: {terminal.get('error', 'unknown error')}")
                value = terminal.get("value")
                rows = value.get("results") if isinstance(value, dict) else None
                if (
                    not isinstance(value, dict)
                    or value.get("accepted") != size
                    or value.get("succeeded") != size
                    or value.get("failed") != 0
                    or not isinstance(rows, list)
                    or len(rows) != size
                    or any(not isinstance(row, dict) or row.get("status") != "ok" for row in rows)
                ):
                    failed += 1
                    raise RuntimeError("Model IV worker result failed complete-row accounting")
                duration_ns = terminal.get("duration_ns")
                if isinstance(duration_ns, bool) or not isinstance(duration_ns, int) or duration_ns < 0:
                    failed += 1
                    raise RuntimeError("Model IV worker omitted valid duration_ns")
                successful += 1
                end_to_end_ms.append(elapsed_ms)
                worker_ms.append(duration_ns / 1_000_000)

            measurements.append({
                "batch_size": size,
                "repeats": repeats,
                "end_to_end_submit_to_result_ms": {
                    "min": round(min(end_to_end_ms), 3),
                    "median": round(statistics.median(end_to_end_ms), 3),
                    "p95": percentile(end_to_end_ms, 0.95),
                    "max": round(max(end_to_end_ms), 3),
                },
                "worker_handler_ms": {
                    "median": round(statistics.median(worker_ms), 3),
                    "max": round(max(worker_ms), 3),
                },
                "all_repeats_solved": len(worker_ms) == repeats,
            })
    except (ValueError, RuntimeError, TimeoutError) as exc:
        errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        try:
            supervisor.stop(timeout=3.0)
        except Exception as exc:
            errors.append(f"shutdown {type(exc).__name__}: {exc}")
        try:
            supervisor.poll_results(limit=10000)
        except Exception as exc:
            errors.append(f"result drain {type(exc).__name__}: {exc}")

    # Any accepted job not assigned a terminal classification is unknown;
    # never silently omit it from the benchmark's accounting envelope.
    unclassified = accepted - (successful + failed + unknown)
    if unclassified > 0:
        unknown += unclassified

    return {
        "schema_version": 1,
        "classification": "MODEL_IV_SPAWNED_PROCESS_BENCHMARK_NOT_CGROUP_OR_PRODUCTION_CERTIFICATION",
        "engine": "black-scholes-european-bisection-v1",
        "configuration": {
            "repeats": repeats,
            "batch_sizes": sizes,
            "result_timeout_seconds": timeout_seconds,
            "worker_memory_limit_bytes": 1024 * 1024 * 1024,
            "worker_cpu_time_limit_seconds": 15,
            "cgroup_required": False,
        },
        "startup_ms": round(startup_ms, 3) if startup_ms is not None else None,
        "jobs": {
            "accepted": accepted,
            "successful": successful,
            "failed": failed,
            "unknown": unknown,
            "accounting_complete": accepted == successful + failed + unknown,
        },
        "errors": errors,
        "measurements": measurements,
        "acceptance": {
            "all_repeats_solved": (
                not errors
                and accepted == len(sizes) * repeats
                and successful == accepted
                and failed == 0
                and unknown == 0
            ),
            "production_isolation_certified": False,
        },
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--batch-sizes", default="1,32,128,256")
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    args = parser.parse_args()
    try:
        sizes = [int(value.strip()) for value in args.batch_sizes.split(",")]
    except ValueError:
        parser.error("--batch-sizes must be comma-separated integers")
    args.batch_sizes = sizes
    return args


def main() -> int:
    args = parse_args()
    try:
        report = run(args.repeats, args.batch_sizes, args.timeout_seconds)
    except (ValueError, RuntimeError, TimeoutError) as exc:
        print(json.dumps({"classification": "MODEL_IV_SPAWNED_PROCESS_BENCHMARK_NOT_CGROUP_OR_PRODUCTION_CERTIFICATION", "error": str(exc)}))
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["acceptance"]["all_repeats_solved"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
