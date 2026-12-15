#!/usr/bin/env python3
"""Measure isolated analytics admission and worker latency without market feeds.

This is a supervisor/process-pool benchmark, NOT an end-to-end Shared Runner,
AF_UNIX ingress, broker callback, or IV Scanner latency certification.
Run in the backend virtualenv from the backend directory.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import resource
import sys
import time
from typing import Iterable

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
)


def percentile(values: Iterable[float], quantile: float) -> float | None:
    ordered = sorted(values)
    if not ordered:
        return None
    index = max(0, min(len(ordered) - 1, int(round((len(ordered) - 1) * quantile))))
    return round(ordered[index], 3)


def summarize_job_results(accepted_ids: set[str], results: Iterable[dict]) -> dict[str, int | bool]:
    """Classify accepted jobs once and expose malformed/duplicate/foreign results.

    A duplicate terminal envelope must not overwrite the first observed outcome:
    doing so can hide a worker protocol fault or turn a failed job into a success.
    Foreign and malformed envelopes are also benchmark-integrity failures.
    """
    terminal: dict[str, str] = {}
    duplicate_results = 0
    foreign_results = 0
    malformed_results = 0
    for result in results:
        if not isinstance(result, dict):
            malformed_results += 1
            continue
        job_id = result.get("job_id")
        if not isinstance(job_id, str) or not job_id:
            malformed_results += 1
            continue
        if job_id not in accepted_ids:
            foreign_results += 1
            continue
        if job_id in terminal:
            duplicate_results += 1
            continue
        if result.get("ok") is True:
            terminal[job_id] = "successful"
        elif result.get("ok") is False:
            outcome = result.get("outcome")
            if outcome == "unknown":
                terminal[job_id] = "unknown"
            elif outcome is None or outcome == "failed":
                terminal[job_id] = "failed"
            else:
                malformed_results += 1
        else:
            malformed_results += 1

    successful = sum(value == "successful" for value in terminal.values())
    failed = sum(value == "failed" for value in terminal.values())
    unknown = sum(value == "unknown" for value in terminal.values())
    outstanding = len(accepted_ids) - len(terminal)
    accepted = len(accepted_ids)
    invariant_holds = accepted == successful + failed + unknown + outstanding
    integrity_clean = not (duplicate_results or foreign_results or malformed_results)
    return {
        "accepted": accepted,
        "successful": successful,
        "failed": failed,
        "unknown": unknown,
        "outstanding": outstanding,
        "duplicate_results": duplicate_results,
        "foreign_results": foreign_results,
        "malformed_results": malformed_results,
        "accounting_complete": invariant_holds and integrity_clean,
        "all_accepted_jobs_terminal": outstanding == 0 and integrity_clean,
    }


def collect_terminal_results(polled, accepted_ids, terminal_results, terminal_seen, execution_ms):
    """Keep every result envelope; separately track unique accepted terminal IDs."""
    for result in polled:
        terminal_results.append(result)
        if not isinstance(result, dict):
            continue
        job_id = result.get("job_id")
        valid_terminal = result.get("ok") is True
        if result.get("ok") is False:
            outcome = result.get("outcome")
            valid_terminal = outcome is None or outcome == "failed" or outcome == "unknown"
        # Latency samples must correspond one-to-one with the first valid
        # terminal result for an accepted job. Counting duplicate, foreign or
        # malformed envelopes would bias p50/p95/p99 while accounting correctly
        # reports the protocol fault.
        unique_accepted_terminal = (
            valid_terminal
            and isinstance(job_id, str)
            and job_id in accepted_ids
            and job_id not in terminal_seen
        )
        if unique_accepted_terminal:
            terminal_seen.add(job_id)
        else:
            continue
        duration_ns = result.get("duration_ns")
        if not isinstance(duration_ns, (int, float)) or isinstance(duration_ns, bool):
            continue
        try:
            duration_value = float(duration_ns)
        except (OverflowError, ValueError):
            continue
        if math.isfinite(duration_value) and duration_value >= 0:
            execution_ms.append(duration_value / 1_000_000)

def worker_rss_kib(pid: int | None) -> int | None:
    if not pid:
        return None
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="ascii").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def run(args: argparse.Namespace) -> dict:
    budget = AnalyticsProcessBudget(
        queue_capacity=args.queue_capacity,
        result_capacity=args.result_capacity,
        memory_limit_bytes=args.memory_limit_mib * 1024 * 1024,
        cpu_time_limit_seconds=args.cpu_time_limit,
        restart_limit=0,
        startup_timeout_seconds=args.startup_timeout,
        shutdown_timeout_seconds=args.shutdown_timeout,
        max_payload_bytes=4096,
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
    admission_ms: list[float] = []
    execution_ms: list[float] = []
    accepted: set[str] = set()
    terminal_results: list[object] = []
    terminal_seen: set[str] = set()
    rejected = 0
    started_at = time.monotonic()
    child_usage_before = resource.getrusage(resource.RUSAGE_CHILDREN)
    snapshot: dict = {}
    rss = None
    try:
        if not supervisor.start():
            raise RuntimeError("analytics supervisor did not start")
        submit_deadline = time.monotonic() + args.duration
        sequence = 0
        while time.monotonic() < submit_deadline:
            sequence += 1
            payload = {"iterations": args.iterations, "seed": sequence}
            before = time.perf_counter_ns()
            job_id = supervisor.submit(payload)
            admission_ms.append((time.perf_counter_ns() - before) / 1_000_000)
            if job_id is None:
                rejected += 1
            else:
                accepted.add(job_id)
            if args.rate > 0:
                time.sleep(1.0 / args.rate)
            if sequence % 16 == 0:
                collect_terminal_results(supervisor.poll_results(limit=256), accepted,
                                         terminal_results, terminal_seen, execution_ms)

        drain_deadline = time.monotonic() + args.drain_timeout
        while time.monotonic() < drain_deadline and len(terminal_seen) < len(accepted):
            collect_terminal_results(supervisor.poll_results(limit=256), accepted,
                                     terminal_results, terminal_seen, execution_ms)
            time.sleep(0.01)
        snapshot = supervisor.snapshot()
        rss = worker_rss_kib(snapshot.get("worker_pid"))
    finally:
        supervisor.stop(timeout=args.shutdown_timeout)
        # Capture terminal results after stop; uncertain jobs remain explicit.
        collect_terminal_results(supervisor.poll_results(limit=10000), accepted,
                                 terminal_results, terminal_seen, execution_ms)

    accounting = summarize_job_results(accepted, terminal_results)
    completed = accounting["successful"] + accounting["failed"] + accounting["unknown"]
    failed_or_unknown = accounting["failed"] + accounting["unknown"]
    unresolved = accounting["outstanding"]
    elapsed = time.monotonic() - started_at
    child_usage_after = resource.getrusage(resource.RUSAGE_CHILDREN)
    child_cpu_seconds = (child_usage_after.ru_utime - child_usage_before.ru_utime) + (child_usage_after.ru_stime - child_usage_before.ru_stime)
    return {
        "schema_version": 1,
        "classification": "SUPERVISOR_PROCESS_BENCHMARK_NOT_END_TO_END",
        "configuration": {
            "duration_seconds": args.duration,
            "target_rate_per_second": args.rate,
            "iterations_per_job": args.iterations,
            "queue_capacity": args.queue_capacity,
            "result_capacity": args.result_capacity,
            "memory_limit_mib": args.memory_limit_mib,
            "cpu_quota_us": args.cpu_quota_us,
            "cpu_period_us": args.cpu_period_us,
            "cgroup_required": args.require_cgroup,
            "cgroup_path_configured": bool(args.cgroup_path),
        },
        "elapsed_seconds": round(elapsed, 3),
        "jobs": {
            "accepted": len(accepted),
            "rejected": rejected,
            "completed": completed,
            "successful": accounting["successful"],
            "failed": accounting["failed"],
            "unknown": accounting["unknown"],
            "outstanding": unresolved,
            "duplicate_results": accounting["duplicate_results"],
            "foreign_results": accounting["foreign_results"],
            "malformed_results": accounting["malformed_results"],
            "failed_or_unknown": failed_or_unknown,
            "accounting_complete": accounting["accounting_complete"],
            "throughput_per_second": round(completed / elapsed, 3) if elapsed else 0,
        },
        "admission_latency_ms": {
            "p50": percentile(admission_ms, 0.50),
            "p95": percentile(admission_ms, 0.95),
            "p99": percentile(admission_ms, 0.99),
            "max": round(max(admission_ms), 3) if admission_ms else None,
        },
        "worker_execution_latency_ms": {
            "p50": percentile(execution_ms, 0.50),
            "p95": percentile(execution_ms, 0.95),
            "p99": percentile(execution_ms, 0.99),
            "max": round(max(execution_ms), 3) if execution_ms else None,
        },
        "worker_rss_kib_sampled": rss,
        "worker_child_cpu_seconds": round(child_cpu_seconds, 3),
        "parent_cpu_seconds": round(
            resource.getrusage(resource.RUSAGE_SELF).ru_utime
            + resource.getrusage(resource.RUSAGE_SELF).ru_stime, 3
        ),
        "supervisor_snapshot_before_shutdown": snapshot,
        "acceptance": {
            "all_accepted_jobs_terminal": accounting["all_accepted_jobs_terminal"],
            "job_accounting_complete": accounting["accounting_complete"],
            "no_worker_errors": failed_or_unknown == 0
                and accounting["duplicate_results"] == 0
                and accounting["foreign_results"] == 0
                and accounting["malformed_results"] == 0,
            "no_queue_rejections": rejected == 0,
            "production_latency_certified": False,
        },
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--rate", type=float, default=10.0, help="submissions per second; 0 means burst")
    parser.add_argument("--iterations", type=int, default=10000)
    parser.add_argument("--queue-capacity", type=int, default=256)
    parser.add_argument("--result-capacity", type=int, default=256)
    parser.add_argument("--memory-limit-mib", type=int, default=512)
    parser.add_argument("--cpu-time-limit", type=int, default=30)
    parser.add_argument("--cpu-quota-us", type=int, default=50000)
    parser.add_argument("--cpu-period-us", type=int, default=100000)
    parser.add_argument("--cgroup-path")
    parser.add_argument("--require-cgroup", action="store_true")
    parser.add_argument("--startup-timeout", type=float, default=5.0)
    parser.add_argument("--shutdown-timeout", type=float, default=2.0)
    parser.add_argument("--drain-timeout", type=float, default=30.0)
    parser.add_argument("--output", help="optional JSON report path")
    args = parser.parse_args()
    for name in ("duration", "iterations", "queue_capacity", "result_capacity",
                 "memory_limit_mib", "cpu_time_limit", "cpu_quota_us",
                 "cpu_period_us", "startup_timeout", "shutdown_timeout", "drain_timeout"):
        value = getattr(args, name)
        if isinstance(value, bool) or value <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    for name in ("duration", "startup_timeout", "shutdown_timeout", "drain_timeout", "rate"):
        if not math.isfinite(getattr(args, name)):
            parser.error(f"--{name.replace('_', '-')} must be finite")
    if args.rate < 0 or args.cpu_quota_us > args.cpu_period_us:
        parser.error("rate must be non-negative and CPU quota cannot exceed period")
    if args.require_cgroup and not args.cgroup_path:
        parser.error("--require-cgroup requires --cgroup-path")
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
    return 0 if (report["acceptance"]["all_accepted_jobs_terminal"] and report["acceptance"]["no_worker_errors"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
