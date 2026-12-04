#!/usr/bin/env python3
"""Validate operator-captured analytics VPS baseline/pressure/recovery artifacts.

Offline-only: reads JSON files and writes a comparison report. It never probes,
starts, stops, or changes services, cgroups, brokers, databases, or scanner state.
No performance tolerance is assumed; all thresholds must be explicitly approved.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys
from typing import Any

PHASES = ("baseline", "pressure", "recovery")
REQUIRED_NUMERIC = (
    "host.cpu_percent",
    "host.memory_available_bytes",
    "host.swap_in_bytes",
    "host.disk_read_bytes",
    "host.disk_write_bytes",
    "feed.ticks_received",
    "feed.normalized_records_emitted",
    "feed.normalized_records_delivered",
    "feed.socket_reconnects",
    "callback.slow_count",
    "callback.queue_depth_max",
    "callback.duration_ms.samples",
    "admission.rejected",
    "admission.latency_ms.samples",
    "scanner.option_quote_fresh",
    "scanner.option_quote_total",
    "evaluation.sample_interval_seconds.samples",
    "evaluation.interval_seconds.samples",
    "broker_iv.latency_ms.samples",
    "database.queue_latency_ms.samples",
    "notification.queue_latency_ms.samples",
    "analytics.cpu_usage_usec",
    "analytics.memory_peak_bytes",
    "analytics.memory_events_oom",
    "analytics.jobs_accepted",
    "analytics.jobs_success",
    "analytics.jobs_failed",
    "analytics.jobs_unknown",
    "analytics.jobs_outstanding",
)

def _get(obj: dict[str, Any], dotted: str) -> Any:
    value: Any = obj
    for part in dotted.split("."):
        if not isinstance(value, dict) or part not in value:
            raise ValueError(f"missing required field: {dotted}")
        value = value[part]
    return value

def _number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{field} must be a finite number")
    return float(value)

def _samples(value: Any, field: str) -> list[float]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field} must be a non-empty numeric sample array")
    return [_number(item, field) for item in value]

def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, round((len(ordered) - 1) * q)))
    return ordered[index]

def load_phase(path: str, expected_phase: str) -> dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read {expected_phase} artifact: {exc}") from exc
    if not isinstance(data, dict) or data.get("phase") != expected_phase:
        raise ValueError(f"{expected_phase} artifact must contain phase={expected_phase!r}")
    for key in ("commit_sha", "host_id", "kernel", "python", "market_session", "captured_at"):
        if not isinstance(data.get(key), str) or not data[key].strip():
            raise ValueError(f"{expected_phase}.{key} must be a non-empty string")
    duration = _number(data.get("duration_seconds"), f"{expected_phase}.duration_seconds")
    if duration < 900:
        raise ValueError(f"{expected_phase} observation must be at least 900 seconds")
    metrics = data.get("metrics")
    if not isinstance(metrics, dict):
        raise ValueError(f"{expected_phase}.metrics must be an object")
    for field in REQUIRED_NUMERIC:
        value = _get(metrics, field)
        if field.endswith(".samples"):
            _samples(value, f"{expected_phase}.metrics.{field}")
        else:
            _number(value, f"{expected_phase}.metrics.{field}")
    for field in ("scanner.desired_state", "scanner.runner_ready",
                  "scanner.nifty_spot_fresh", "scanner.banknifty_spot_fresh"):
        value = _get(metrics, field)
        if not isinstance(value, (bool, str)):
            raise ValueError(f"{expected_phase}.metrics.{field} must be boolean or state string")
    if not isinstance(_get(metrics, "feed.socket_states"), dict):
        raise ValueError(f"{expected_phase}.metrics.feed.socket_states must be an object")
    return data

def _pct_regression(base: float, observed: float) -> float:
    if base <= 0:
        return 0.0 if observed <= 0 else math.inf
    return ((observed - base) / base) * 100.0

def validate(phases: dict[str, dict[str, Any]], tolerances: dict[str, Any]) -> dict[str, Any]:
    baseline, pressure, recovery = (phases[name] for name in PHASES)
    identity = ("commit_sha", "host_id", "kernel", "python", "market_session")
    mismatches = []
    for key in identity:
        values = {phases[name][key] for name in PHASES}
        if len(values) != 1:
            mismatches.append(f"phase identity mismatch: {key}")
    if mismatches:
        raise ValueError("; ".join(mismatches))

    required_tolerances = (
        "max_callback_p99_regression_pct",
        "min_feed_delivery_ratio",
        "max_iv_sample_interval_regression_pct",
        "max_iv_evaluation_interval_regression_pct",
        "max_broker_iv_latency_p99_regression_pct",
        "max_database_queue_latency_p99_regression_pct",
        "max_notification_queue_latency_p99_regression_pct",
        "worker_memory_limit_bytes",
    )
    approved: dict[str, float] = {}
    for key in required_tolerances:
        if key not in tolerances:
            raise ValueError(f"approved tolerance missing: {key}")
        approved[key] = _number(tolerances[key], f"tolerances.{key}")
    for key in (
        "max_callback_p99_regression_pct",
        "max_iv_sample_interval_regression_pct",
        "max_iv_evaluation_interval_regression_pct",
        "max_broker_iv_latency_p99_regression_pct",
        "max_database_queue_latency_p99_regression_pct",
        "max_notification_queue_latency_p99_regression_pct",
    ):
        if approved[key] < 0:
            raise ValueError(f"tolerances.{key} must be non-negative")
    if not 0 < approved["min_feed_delivery_ratio"] <= 1:
        raise ValueError("tolerances.min_feed_delivery_ratio must be in (0, 1]")
    if approved["worker_memory_limit_bytes"] <= 0:
        raise ValueError("tolerances.worker_memory_limit_bytes must be positive")

    b, p, r = (phases[name]["metrics"] for name in PHASES)
    def samples(metrics: dict[str, Any], path: str) -> list[float]:
        values = _samples(_get(metrics, path), path)
        if any(value < 0 for value in values):
            raise ValueError(f"{path} samples must be non-negative")
        return values
    checks: list[dict[str, Any]] = []
    def add(name: str, passed: bool, observed: Any, threshold: Any) -> None:
        checks.append({"name": name, "passed": bool(passed), "observed": observed, "approved_limit": threshold})

    def feed_delivery(metrics: dict[str, Any], phase_name: str) -> float:
        emitted = _number(_get(metrics, "feed.normalized_records_emitted"), f"{phase_name} emitted")
        delivered = _number(_get(metrics, "feed.normalized_records_delivered"), f"{phase_name} delivered")
        if emitted <= 0 or delivered < 0 or delivered > emitted:
            raise ValueError(f"{phase_name} feed counters must satisfy emitted > 0 and 0 <= delivered <= emitted")
        return delivered / emitted

    def job_accounting(metrics: dict[str, Any], phase_name: str) -> tuple[float, float, float]:
        accepted = _number(_get(metrics, "analytics.jobs_accepted"), f"{phase_name} accepted jobs")
        success = _number(_get(metrics, "analytics.jobs_success"), f"{phase_name} successful jobs")
        failed = _number(_get(metrics, "analytics.jobs_failed"), f"{phase_name} failed jobs")
        unknown = _number(_get(metrics, "analytics.jobs_unknown"), f"{phase_name} unknown jobs")
        outstanding = _number(_get(metrics, "analytics.jobs_outstanding"), f"{phase_name} outstanding jobs")
        values = (accepted, success, failed, unknown, outstanding)
        if any(value < 0 for value in values) or any(not value.is_integer() for value in values):
            raise ValueError(f"{phase_name} analytics job counters must be non-negative integers")
        terminal = success + failed + unknown
        add(f"{phase_name} analytics job accounting", accepted == terminal + outstanding,
            {"accepted": accepted, "success": success, "failed": failed,
             "unknown": unknown, "outstanding": outstanding},
            "accepted = success + failed + unknown + outstanding")
        return accepted, terminal, outstanding

    callback_base = percentile(samples(b, "callback.duration_ms.samples"), .99)
    callback_pressure = percentile(samples(p, "callback.duration_ms.samples"), .99)
    callback_recovery = percentile(samples(r, "callback.duration_ms.samples"), .99)
    callback_pressure_regression = _pct_regression(callback_base, callback_pressure)
    callback_recovery_regression = _pct_regression(callback_base, callback_recovery)
    add("pressure callback p99 regression",
        callback_pressure_regression <= approved["max_callback_p99_regression_pct"],
        round(callback_pressure_regression, 3), approved["max_callback_p99_regression_pct"])
    add("recovery callback p99 returned within tolerance",
        callback_recovery_regression <= approved["max_callback_p99_regression_pct"],
        round(callback_recovery_regression, 3), approved["max_callback_p99_regression_pct"])

    pressure_delivery = feed_delivery(p, "pressure")
    recovery_delivery = feed_delivery(r, "recovery")
    add("pressure normalized feed delivery ratio",
        pressure_delivery >= approved["min_feed_delivery_ratio"],
        round(pressure_delivery, 6), approved["min_feed_delivery_ratio"])
    add("recovery normalized feed delivery ratio",
        recovery_delivery >= approved["min_feed_delivery_ratio"],
        round(recovery_delivery, 6), approved["min_feed_delivery_ratio"])

    for label, metric_path, tolerance_key in (
        ("IV sample interval regression", "evaluation.sample_interval_seconds.samples", "max_iv_sample_interval_regression_pct"),
        ("IV evaluation interval regression", "evaluation.interval_seconds.samples", "max_iv_evaluation_interval_regression_pct"),
        ("broker-IV latency p99 regression", "broker_iv.latency_ms.samples", "max_broker_iv_latency_p99_regression_pct"),
        ("database queue latency p99 regression", "database.queue_latency_ms.samples", "max_database_queue_latency_p99_regression_pct"),
        ("notification queue latency p99 regression", "notification.queue_latency_ms.samples", "max_notification_queue_latency_p99_regression_pct"),
    ):
        base_p99 = percentile(samples(b, metric_path), .99)
        pressure_p99 = percentile(samples(p, metric_path), .99)
        recovery_p99 = percentile(samples(r, metric_path), .99)
        pressure_regression = _pct_regression(base_p99, pressure_p99)
        recovery_regression = _pct_regression(base_p99, recovery_p99)
        add(f"pressure {label}", pressure_regression <= approved[tolerance_key],
            round(pressure_regression, 3), approved[tolerance_key])
        add(f"recovery {label}", recovery_regression <= approved[tolerance_key],
            round(recovery_regression, 3), approved[tolerance_key])

    memory_peak = _number(_get(p, "analytics.memory_peak_bytes"), "pressure analytics memory peak")
    add("worker memory limit", 0 <= memory_peak <= approved["worker_memory_limit_bytes"],
        memory_peak, approved["worker_memory_limit_bytes"])
    oom_delta = _number(_get(p, "analytics.memory_events_oom"), "pressure OOM events") - _number(_get(b, "analytics.memory_events_oom"), "baseline OOM events")
    add("no new worker OOM events", oom_delta == 0, oom_delta, 0)

    _, _, pressure_outstanding = job_accounting(p, "pressure")
    _, _, recovery_outstanding = job_accounting(r, "recovery")
    add("pressure phase drained", pressure_outstanding == 0, pressure_outstanding, 0)
    add("recovery phase drained", recovery_outstanding == 0, recovery_outstanding, 0)

    for phase_name, metrics in (("baseline", b), ("pressure", p), ("recovery", r)):
        desired_state = _get(metrics, "scanner.desired_state")
        add(
            f"{phase_name} scanner desired state",
            desired_state is True or (isinstance(desired_state, str) and desired_state.upper() in ("ON", "ENABLED")),
            desired_state,
            "ON/ENABLED",
        )

    for phase_name, metrics in (("pressure", p), ("recovery", r)):
        for field in ("scanner.runner_ready", "scanner.nifty_spot_fresh", "scanner.banknifty_spot_fresh"):
            value = _get(metrics, field)
            add(f"{phase_name} {field}",
                value is True or (isinstance(value, str) and value.upper() in ("READY", "FRESH")),
                value, "ready/fresh")
        quote_fresh = _number(_get(metrics, "scanner.option_quote_fresh"), f"{phase_name} fresh option quotes")
        quote_total = _number(_get(metrics, "scanner.option_quote_total"), f"{phase_name} total option quotes")
        add(f"{phase_name} option quote coverage observed",
            quote_total > 0 and 0 < quote_fresh <= quote_total,
            {"fresh": quote_fresh, "total": quote_total}, "0 < fresh <= total")

    return {
        "schema_version": 1,
        "classification": "VPS_BASELINE_PRESSURE_RECOVERY_VALIDATION",
        "production_latency_certified": False,
        "identity": {key: baseline[key] for key in identity},
        "phase_durations_seconds": {name: phases[name]["duration_seconds"] for name in PHASES},
        "checks": checks,
        "passed": all(item["passed"] for item in checks),
        "certification_decision": "OBSERVED — NOT CERTIFIED",
        "note": "A passing offline comparison is evidence for reviewer assessment, not automatic production approval or integration authorization.",
    }

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for phase in PHASES:
        parser.add_argument(f"--{phase}", required=True, help=f"path to {phase} phase JSON")
    parser.add_argument("--approved-tolerances", required=True, help="JSON file with project-owner-approved limits")
    parser.add_argument("--output")
    args = parser.parse_args()
    try:
        phases = {name: load_phase(getattr(args, name), name) for name in PHASES}
        tolerances = json.loads(Path(args.approved_tolerances).read_text(encoding="utf-8"))
        if not isinstance(tolerances, dict):
            raise ValueError("approved tolerances must be a JSON object")
        report = validate(phases, tolerances)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(json.dumps({"status": "INVALID_OR_INCOMPLETE", "error": str(exc)}, indent=2), file=sys.stderr)
        return 2
    rendered = json.dumps(report, indent=2, sort_keys=True)
    print(rendered)
    if args.output:
        Path(args.output).write_text(rendered + "\n", encoding="utf-8")
    return 0 if report["passed"] else 1

if __name__ == "__main__":
    raise SystemExit(main())
