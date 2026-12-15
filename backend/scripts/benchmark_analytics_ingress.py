#!/usr/bin/env python3
"""Measure AF_UNIX analytics ingress latency under optional host CPU pressure.

This is an opt-in synthetic benchmark. It does not connect to market feeds,
Shared Runner callbacks, IV scanner state, broker APIs, databases, or trading.
Run from the backend virtualenv: python scripts/benchmark_analytics_ingress.py
"""
from __future__ import annotations

import argparse
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from typing import Iterable

# Direct script execution sets sys.path[0] to backend/scripts, not backend.
# Resolve the package root explicitly so the benchmark works from any cwd.
_BACKEND_ROOT = str(Path(__file__).resolve().parents[1])
if _BACKEND_ROOT not in sys.path:
    sys.path.insert(0, _BACKEND_ROOT)

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
)
from app.analytics.service import AnalyticsUnixService
from app.analytics.unix_ipc import UnixAnalyticsClient, UnixAnalyticsServer


def percentile(values: Iterable[float], quantile: float) -> float | None:
    ordered = sorted(values)
    if not ordered:
        return None
    index = max(0, min(len(ordered) - 1, int(round((len(ordered) - 1) * quantile))))
    return round(ordered[index], 3)


def _cpu_pressure(stop_event) -> None:
    """Synthetic CPU load; never imports or calls application market-data code."""
    value = 0.123456789
    while not stop_event.is_set():
        value = math.sin(value + 0.000001) * 0.5 + math.cos(value * 0.25) * 0.5


def _wait_for(predicate, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def _stop_cpu_workers(
    processes: list[mp.Process],
    stop_event,
    *,
    graceful_timeout: float = 2.0,
    terminate_timeout: float = 1.0,
    kill_timeout: float = 1.0,
) -> None:
    """Stop benchmark-only CPU stressors and prove every started child is reaped."""
    stop_event.set()
    for process in processes:
        if process.pid is None:
            continue
        process.join(timeout=graceful_timeout)
        if process.is_alive():
            process.terminate()
            process.join(timeout=terminate_timeout)
        if process.is_alive():
            kill = getattr(process, "kill", None)
            if not callable(kill):
                raise RuntimeError(
                    f"benchmark CPU stress worker {process.pid} survived terminate; kill is unavailable"
                )
            kill()
            process.join(timeout=kill_timeout)
        if process.is_alive():
            raise RuntimeError(
                f"benchmark CPU stress worker {process.pid} survived bounded TERM/KILL cleanup"
            )


def run(args: argparse.Namespace) -> dict:
    context = mp.get_context("spawn")
    cpu_stop = context.Event()
    cpu_workers = [
        context.Process(target=_cpu_pressure, args=(cpu_stop,), name=f"analytics-bench-cpu-{index}")
        for index in range(args.cpu_stress_workers)
    ]
    admission_ms: list[float] = []
    kernel_accepted = 0
    kernel_rejected = 0
    service_errors: list[str] = []
    started_at = time.monotonic()

    with tempfile.TemporaryDirectory(prefix="analytics-ingress-bench-") as directory:
        socket_path = str(Path(directory) / "analytics.sock")
        server = UnixAnalyticsServer(
            socket_path,
            allowed_client_uid=os.getuid(),
            max_message_bytes=4096,
        )
        budget = AnalyticsProcessBudget(
            queue_capacity=args.queue_capacity,
            result_capacity=args.result_capacity,
            memory_limit_bytes=args.memory_limit_mib * 1024 * 1024,
            cpu_time_limit_seconds=args.cpu_time_limit,
            restart_limit=args.restart_limit,
            restart_backoff_seconds=0.1,
            shutdown_timeout_seconds=args.shutdown_timeout,
            startup_timeout_seconds=args.startup_timeout,
            max_payload_bytes=2048,
            max_result_bytes=4096,
        )
        supervisor = IsolatedAnalyticsProcessSupervisor(
            "app.analytics.benchmark_worker:run_cpu_benchmark",
            budget=budget,
            enabled=True,
            cgroup_path=args.cgroup_path,
            require_cgroup=args.require_cgroup,
            cpu_quota_us=args.cpu_quota_us,
            cpu_period_us=args.cpu_period_us,
        )
        service = AnalyticsUnixService(
            server,
            supervisor,
            shutdown_timeout_seconds=args.shutdown_timeout,
            recovery_poll_seconds=0.02,
        )
        stop_service = threading.Event()

        def serve() -> None:
            try:
                service.serve(stop_service)
            except BaseException as exc:
                service_errors.append(f"{type(exc).__name__}: {exc}")

        thread = threading.Thread(target=serve, name="analytics-ingress-benchmark-service", daemon=True)
        try:
            thread.start()
            if not _wait_for(lambda: Path(socket_path).exists(), args.startup_timeout + 2):
                raise RuntimeError("analytics ingress service did not create its socket")
            client = UnixAnalyticsClient(
                socket_path,
                expected_server_uid=os.getuid(),
                max_message_bytes=4096,
            )
            for process in cpu_workers:
                process.start()

            submit_deadline = time.monotonic() + args.duration
            sequence = 0
            while time.monotonic() < submit_deadline and sequence < args.max_submissions:
                sequence += 1
                before = time.perf_counter_ns()
                try:
                    job_id = client.submit({
                        "iterations": args.iterations,
                        "seed": sequence,
                        "benchmark_run": "af-unix-ingress",
                    })
                finally:
                    admission_ms.append((time.perf_counter_ns() - before) / 1_000_000)
                if job_id is None:
                    kernel_rejected += 1
                else:
                    kernel_accepted += 1
                if args.rate > 0:
                    time.sleep(1.0 / args.rate)

            _stop_cpu_workers(cpu_workers, cpu_stop)

            # Every packet accepted by the local kernel should be accounted for
            # by the service, subject to the explicit drain timeout.
            accounted = _wait_for(
                lambda: (
                    service.snapshot()["received"] >= kernel_accepted
                    and service.snapshot()["admitted"] + service.snapshot()["rejected"]
                    >= service.snapshot()["received"]
                ),
                args.drain_timeout,
            )
            terminal = _wait_for(
                lambda: (
                    service.snapshot()["supervisor"]["outstanding_jobs"] == 0
                    and service.snapshot()["results_ok"] + service.snapshot()["results_failed"]
                    >= service.snapshot()["admitted"]
                ),
                args.drain_timeout,
            )
            before_shutdown = service.snapshot()
        finally:
            _stop_cpu_workers(cpu_workers, cpu_stop)
            stop_service.set()
            thread.join(timeout=args.shutdown_timeout + 3)
            if thread.is_alive():
                raise RuntimeError("analytics ingress service did not stop within bounded timeout")
            if service_errors:
                raise RuntimeError("analytics ingress service failed: " + "; ".join(service_errors))
            after_shutdown = service.snapshot()

    elapsed = time.monotonic() - started_at
    results_total = after_shutdown["results_ok"] + after_shutdown["results_failed"]
    return {
        "schema_version": 1,
        "classification": "AF_UNIX_INGRESS_SYNTHETIC_BENCHMARK_NOT_MARKET_DATA_CERTIFICATION",
        "production_latency_certified": False,
        "configuration": {
            "duration_seconds": args.duration,
            "target_rate_per_second": args.rate,
            "max_submissions": args.max_submissions,
            "iterations_per_job": args.iterations,
            "queue_capacity": args.queue_capacity,
            "result_capacity": args.result_capacity,
            "cpu_stress_workers": args.cpu_stress_workers,
            "memory_limit_mib": args.memory_limit_mib,
            "cpu_quota_us": args.cpu_quota_us,
            "cpu_period_us": args.cpu_period_us,
            "cgroup_required": args.require_cgroup,
            "cgroup_path_configured": bool(args.cgroup_path),
        },
        "elapsed_seconds": round(elapsed, 3),
        "producer_submit_latency_ms": {
            "samples": len(admission_ms),
            "p50": percentile(admission_ms, 0.50),
            "p95": percentile(admission_ms, 0.95),
            "p99": percentile(admission_ms, 0.99),
            "max": round(max(admission_ms), 3) if admission_ms else None,
        },
        "packets": {
            "attempted": len(admission_ms),
            "accepted_by_kernel": kernel_accepted,
            "rejected_by_kernel": kernel_rejected,
            "service_received": after_shutdown["received"],
            "service_admitted": after_shutdown["admitted"],
            "service_rejected": after_shutdown["rejected"],
        },
        "jobs": {
            "successful": after_shutdown["results_ok"],
            "failed_or_unknown": after_shutdown["results_failed"],
            "unknown": after_shutdown["results_unknown"],
            "terminal": results_total,
            "outstanding": after_shutdown["supervisor"]["outstanding_jobs"],
        },
        "service_accounting_complete": accounted,
        "all_admitted_jobs_terminal_before_shutdown": terminal,
        "supervisor_before_shutdown": before_shutdown["supervisor"],
        "supervisor_after_shutdown": after_shutdown["supervisor"],
        "acceptance": {
            "all_kernel_accepted_packets_received": after_shutdown["received"] >= kernel_accepted,
            "all_received_packets_accounted": accounted,
            "all_admitted_jobs_terminal_before_shutdown": terminal,
            "no_unexpected_worker_failures": after_shutdown["results_failed"] == 0,
            "producer_p99_under_local_limit": (
                percentile(admission_ms, 0.99) is not None
                and percentile(admission_ms, 0.99) <= args.local_p99_limit_ms
            ),
            "production_latency_certified": False,
        },
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--rate", type=float, default=10.0, help="submissions/sec; 0 means burst")
    parser.add_argument("--max-submissions", type=int, default=10000)
    parser.add_argument("--iterations", type=int, default=10000)
    parser.add_argument("--queue-capacity", type=int, default=128)
    parser.add_argument("--result-capacity", type=int, default=128)
    parser.add_argument("--memory-limit-mib", type=int, default=512)
    parser.add_argument("--cpu-time-limit", type=int, default=30)
    parser.add_argument("--cpu-stress-workers", type=int, default=0)
    parser.add_argument("--cpu-quota-us", type=int, default=50000)
    parser.add_argument("--cpu-period-us", type=int, default=100000)
    parser.add_argument("--cgroup-path")
    parser.add_argument("--require-cgroup", action="store_true")
    parser.add_argument("--restart-limit", type=int, default=1)
    parser.add_argument("--startup-timeout", type=float, default=5.0)
    parser.add_argument("--shutdown-timeout", type=float, default=2.0)
    parser.add_argument("--drain-timeout", type=float, default=30.0)
    parser.add_argument("--local-p99-limit-ms", type=float, default=50.0)
    parser.add_argument("--output")
    args = parser.parse_args()
    positive = (
        "duration", "max_submissions", "iterations", "queue_capacity",
        "result_capacity", "memory_limit_mib", "cpu_time_limit",
        "cpu_quota_us", "cpu_period_us", "startup_timeout",
        "shutdown_timeout", "drain_timeout", "local_p99_limit_ms",
    )
    for name in positive:
        value = getattr(args, name)
        if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
            parser.error(f"--{name.replace('_', '-')} must be finite and positive")
    if args.rate < 0 or not math.isfinite(args.rate):
        parser.error("--rate must be finite and non-negative")
    if args.cpu_stress_workers < 0 or args.cpu_stress_workers > 16:
        parser.error("--cpu-stress-workers must be in [0, 16]")
    if args.restart_limit < 0 or args.cpu_quota_us > args.cpu_period_us:
        parser.error("restart limit must be non-negative and CPU quota cannot exceed period")
    if args.require_cgroup and not args.cgroup_path:
        parser.error("--require-cgroup requires --cgroup-path")
    if args.iterations > 2_000_000:
        parser.error("--iterations cannot exceed the benchmark worker's 2,000,000 bound")
    return args


def main() -> int:
    args = parse_args()
    try:
        report = run(args)
    except Exception as exc:
        print(json.dumps({"status": "ERROR", "error": f"{type(exc).__name__}: {exc}"}), file=sys.stderr)
        return 2
    rendered = json.dumps(report, indent=2, sort_keys=True)
    print(rendered)
    if args.output:
        destination = Path(args.output)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(rendered + "\n", encoding="utf-8")
    gates = report["acceptance"]
    return 0 if all(gates[key] for key in (
        "all_kernel_accepted_packets_received",
        "all_received_packets_accounted",
        "all_admitted_jobs_terminal_before_shutdown",
        "no_unexpected_worker_failures",
        "producer_p99_under_local_limit",
    )) else 1


if __name__ == "__main__":
    raise SystemExit(main())
