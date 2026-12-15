#!/usr/bin/env python3
"""Validate operator-captured analytics VPS baseline/pressure/recovery artifacts.

Offline-only: reads JSON files and writes a comparison report. It never probes,
starts, stops, or changes services, cgroups, brokers, databases, or scanner state.
No performance tolerance is assumed; all thresholds must be explicitly approved.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import math
from pathlib import Path
import sys
from typing import Any

PHASES = ("baseline", "pressure", "recovery")
REQUIRED_SOCKET_GROUPS = frozenset({"3:0", "3:1", "3:2"})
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
    commit_sha = data["commit_sha"]
    if len(commit_sha) not in (40, 64) or any(char not in "0123456789abcdefABCDEF" for char in commit_sha):
        raise ValueError(f"{expected_phase}.commit_sha must be a full 40- or 64-character hexadecimal commit ID")
    try:
        captured_at = datetime.fromisoformat(data["captured_at"])
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{expected_phase}.captured_at must be a valid ISO-8601 timestamp") from exc
    if captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError(f"{expected_phase}.captured_at must include an explicit UTC offset")
    duration = _number(data.get("duration_seconds"), f"{expected_phase}.duration_seconds")
    if duration < 900:
        raise ValueError(f"{expected_phase} observation must be at least 900 seconds")
    metrics = data.get("metrics")
    if not isinstance(metrics, dict):
        raise ValueError(f"{expected_phase}.metrics must be an object")
    for field in REQUIRED_NUMERIC:
        value = _get(metrics, field)
        if field.endswith(".samples"):
            parsed = _samples(value, f"{expected_phase}.metrics.{field}")
            if any(sample < 0 for sample in parsed):
                raise ValueError(f"{expected_phase}.metrics.{field} samples must be non-negative")
        else:
            parsed = _number(value, f"{expected_phase}.metrics.{field}")
            if parsed < 0:
                raise ValueError(f"{expected_phase}.metrics.{field} must be non-negative")

    cpu_percent = _number(_get(metrics, "host.cpu_percent"), f"{expected_phase}.metrics.host.cpu_percent")
    if cpu_percent > 100:
        raise ValueError(f"{expected_phase}.metrics.host.cpu_percent must be within [0, 100]")

    fresh = _number(_get(metrics, "scanner.option_quote_fresh"), f"{expected_phase}.metrics.scanner.option_quote_fresh")
    total = _number(_get(metrics, "scanner.option_quote_total"), f"{expected_phase}.metrics.scanner.option_quote_total")
    if fresh > total:
        raise ValueError(f"{expected_phase} fresh option quote count cannot exceed total inventory")

    for field in ("scanner.desired_state", "scanner.runner_ready",
                  "scanner.nifty_spot_fresh", "scanner.banknifty_spot_fresh"):
        value = _get(metrics, field)
        if not isinstance(value, (bool, str)):
            raise ValueError(f"{expected_phase}.metrics.{field} must be boolean or state string")
    socket_states = _get(metrics, "feed.socket_states")
    if not isinstance(socket_states, dict) or not socket_states:
        raise ValueError(f"{expected_phase}.metrics.feed.socket_states must be a non-empty object")
    if any(
        not isinstance(key, str) or not key.strip()
        or not isinstance(state, str) or not state.strip()
        for key, state in socket_states.items()
    ):
        raise ValueError(f"{expected_phase}.metrics.feed.socket_states keys and values must be non-empty strings")
    return data

def _pct_regression(base: float, observed: float) -> float:
    if base <= 0:
        return 0.0 if observed <= 0 else math.inf
    return ((observed - base) / base) * 100.0


def _strict_nonnegative_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def validate_isolation_evidence(
    phases: dict[str, dict[str, Any]], approved: dict[str, float]
) -> None:
    """Fail closed unless every phase proves the analytics worker is isolated."""
    expected_uid_gid: tuple[int, int] | None = None
    stable_cgroups: tuple[str, str, str] | None = None
    stable_producer_identity: tuple[int, int, str] | None = None

    identity_fields = (
        "real_uid", "effective_uid", "saved_uid", "filesystem_uid",
        "real_gid", "effective_gid", "saved_gid", "filesystem_gid",
    )
    for phase_name in PHASES:
        evidence = phases[phase_name].get("isolation")
        if not isinstance(evidence, dict):
            raise ValueError(f"{phase_name}.isolation evidence is required")

        ingress_mode = evidence.get("analytics_ingress_mode")
        if ingress_mode != "production_connected":
            raise ValueError(
                f"{phase_name} analytics ingress must be production_connected; "
                "prototype-only evidence cannot certify production isolation"
            )
        producer = evidence.get("producer_identity")
        if not isinstance(producer, dict):
            raise ValueError(f"{phase_name}.isolation.producer_identity is required")
        producer_uid = _strict_nonnegative_int(
            producer.get("uid"), f"{phase_name}.isolation.producer_identity.uid"
        )
        producer_gid = _strict_nonnegative_int(
            producer.get("gid"), f"{phase_name}.isolation.producer_identity.gid"
        )
        configured_uid = _strict_nonnegative_int(
            producer.get("configured_uid"),
            f"{phase_name}.isolation.producer_identity.configured_uid",
        )
        producer_pid = _strict_nonnegative_int(
            producer.get("pid"), f"{phase_name}.isolation.producer_identity.pid"
        )
        producer_cgroup = producer.get("cgroup")
        configured_cgroup = producer.get("configured_cgroup")
        if producer_pid == 0:
            raise ValueError(f"{phase_name} production producer PID must be positive")
        if producer_uid != configured_uid:
            raise ValueError(
                f"{phase_name} analytics allowed-client UID does not match actual producer UID"
            )
        for label, path in (
            ("producer_identity.cgroup", producer_cgroup),
            ("producer_identity.configured_cgroup", configured_cgroup),
        ):
            if not isinstance(path, str) or not path.startswith("/") or path == "/":
                raise ValueError(f"{phase_name}.isolation.{label} must be an absolute cgroup path")
        if producer_cgroup != configured_cgroup:
            raise ValueError(
                f"{phase_name} analytics allowed-client cgroup does not match actual producer cgroup"
            )
        if producer.get("pid_in_configured_cgroup") is not True:
            raise ValueError(
                f"{phase_name} producer PID must be verified inside its configured systemd cgroup"
            )
        current_producer_identity = (producer_uid, producer_gid, producer_cgroup)
        if stable_producer_identity is None:
            stable_producer_identity = current_producer_identity
        elif stable_producer_identity != current_producer_identity:
            raise ValueError("analytics producer identity/cgroup changed between phases")

        expected_uid = _strict_nonnegative_int(
            evidence.get("expected_uid"), f"{phase_name}.isolation.expected_uid"
        )
        expected_gid = _strict_nonnegative_int(
            evidence.get("expected_gid"), f"{phase_name}.isolation.expected_gid"
        )
        if expected_uid == 0 or expected_gid == 0:
            raise ValueError(f"{phase_name} analytics service must use a dedicated non-root UID/GID")
        if expected_uid_gid is None:
            expected_uid_gid = (expected_uid, expected_gid)
        elif expected_uid_gid != (expected_uid, expected_gid):
            raise ValueError("analytics expected UID/GID changed between phases")

        service_identity = evidence.get("service_identity")
        if not isinstance(service_identity, dict):
            raise ValueError(f"{phase_name}.isolation.service_identity is required")
        for field in identity_fields:
            actual = _strict_nonnegative_int(
                service_identity.get(field), f"{phase_name}.isolation.service_identity.{field}"
            )
            expected = expected_uid if field.endswith("uid") else expected_gid
            if actual != expected:
                raise ValueError(
                    f"{phase_name} analytics service {field} does not match dedicated identity"
                )

        # The production service starts one persistent worker at service
        # startup and keeps it resident while idle. Certification must therefore
        # prove identity and isolation in every phase, while workload/job metrics
        # distinguish baseline/recovery idleness from pressure.
        worker_identity = evidence.get("worker_identity")
        worker_populated = evidence.get("worker_cgroup_populated")
        if not isinstance(worker_populated, bool):
            raise ValueError(f"{phase_name}.isolation.worker_cgroup_populated must be boolean")
        if worker_populated is not True:
            raise ValueError(
                f"{phase_name} worker cgroup must contain its resident isolated worker"
            )
        if not isinstance(worker_identity, dict):
            raise ValueError(f"{phase_name} phase must include analytics worker identity")
        for field in identity_fields:
            actual = _strict_nonnegative_int(
                worker_identity.get(field), f"{phase_name}.isolation.worker_identity.{field}"
            )
            expected = expected_uid if field.endswith("uid") else expected_gid
            if actual != expected:
                raise ValueError(
                    f"{phase_name} analytics worker {field} does not match dedicated identity"
                )

        service_cgroup = evidence.get("service_cgroup")
        worker_cgroup = evidence.get("worker_cgroup")
        market_data_cgroup = evidence.get("market_data_cgroup")
        if producer_cgroup != market_data_cgroup:
            raise ValueError(
                f"{phase_name} producer cgroup must match the certified market-data cgroup"
            )
        for label, path in (
            ("service_cgroup", service_cgroup),
            ("worker_cgroup", worker_cgroup),
            ("market_data_cgroup", market_data_cgroup),
        ):
            if not isinstance(path, str) or not path.startswith("/") or path == "/":
                raise ValueError(f"{phase_name}.isolation.{label} must be an absolute cgroup path")
        if not worker_cgroup.startswith(service_cgroup.rstrip("/") + "/"):
            raise ValueError(
                f"{phase_name} worker cgroup must be nested under analytics service cgroup"
            )
        if market_data_cgroup == worker_cgroup or market_data_cgroup.startswith(worker_cgroup.rstrip("/") + "/"):
            raise ValueError(
                f"{phase_name} market-data cgroup must be outside analytics worker cgroup"
            )
        if evidence.get("worker_cgroup_is_dedicated_leaf") is not True:
            raise ValueError(f"{phase_name} worker cgroup must be verified as a dedicated leaf")
        child_count = _strict_nonnegative_int(
            evidence.get("worker_cgroup_child_count"),
            f"{phase_name}.isolation.worker_cgroup_child_count",
        )
        if child_count != 0:
            raise ValueError(f"{phase_name} worker cgroup must have no child cgroups")
        process_count = _strict_nonnegative_int(
            evidence.get("worker_cgroup_process_count"),
            f"{phase_name}.isolation.worker_cgroup_process_count",
        )
        # Exactly one resident child is expected in every phase. Baseline
        # and recovery idleness is established by zero outstanding jobs and
        # bounded queue/job counters, not by an empty cgroup.
        if process_count != 1:
            raise ValueError(
                f"{phase_name} worker cgroup must contain exactly one resident worker process"
            )
        if evidence.get("cpu_controller_enabled") is not True:
            raise ValueError(f"{phase_name} analytics cgroup CPU controller is not enabled")
        if evidence.get("memory_controller_enabled") is not True:
            raise ValueError(f"{phase_name} analytics cgroup memory controller is not enabled")
        if evidence.get("market_data_pid_in_worker_cgroup") is not False:
            raise ValueError(f"{phase_name} market-data PID must be absent from analytics worker cgroup")

        cpu_quota = _strict_nonnegative_int(
            evidence.get("worker_cpu_quota_usec"), f"{phase_name}.isolation.worker_cpu_quota_usec"
        )
        cpu_period = _strict_nonnegative_int(
            evidence.get("worker_cpu_period_usec"), f"{phase_name}.isolation.worker_cpu_period_usec"
        )
        memory_max = _strict_nonnegative_int(
            evidence.get("worker_memory_max_bytes"), f"{phase_name}.isolation.worker_memory_max_bytes"
        )
        if cpu_quota == 0 or cpu_period == 0 or memory_max == 0:
            raise ValueError(f"{phase_name} analytics worker cgroup limits must be finite and positive")
        cpu_limit_percent = cpu_quota / cpu_period * 100.0
        if cpu_limit_percent > approved["max_analytics_cpu_percent"]:
            raise ValueError(
                f"{phase_name} analytics cgroup CPU quota exceeds approved analytics CPU ceiling"
            )
        if memory_max != approved["worker_memory_limit_bytes"]:
            raise ValueError(
                f"{phase_name} analytics cgroup memory.max does not match approved worker memory limit"
            )

        for credential in (
            "has_broker_credentials",
            "has_database_credentials",
            "has_redis_credentials",
            "has_order_routing_credentials",
        ):
            if evidence.get(credential) is not False:
                raise ValueError(
                    f"{phase_name} isolation evidence must confirm {credential}=false"
                )

        current_cgroups = (service_cgroup, worker_cgroup, market_data_cgroup)
        if stable_cgroups is None:
            stable_cgroups = current_cgroups
        elif stable_cgroups != current_cgroups:
            raise ValueError("analytics/market-data cgroup paths changed between phases")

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

    # Compare the same broker socket-group inventory in every phase and
    # reject disconnected snapshots; a non-empty partial inventory is not
    # evidence that the configured feed topology remained intact.
    socket_inventories = {
        name: _get(phases[name]["metrics"], "feed.socket_states")
        for name in PHASES
    }
    baseline_socket_groups = set(socket_inventories["baseline"])
    if baseline_socket_groups != REQUIRED_SOCKET_GROUPS:
        missing = sorted(REQUIRED_SOCKET_GROUPS - baseline_socket_groups)
        unexpected = sorted(baseline_socket_groups - REQUIRED_SOCKET_GROUPS)
        details = []
        if missing:
            details.append("missing: " + ", ".join(missing))
        if unexpected:
            details.append("unexpected: " + ", ".join(unexpected))
        raise ValueError(
            "baseline feed.socket_states must match the configured three-group "
            "topology (3:0, 3:1, 3:2); " + "; ".join(details)
        )
    for phase_name, states in socket_inventories.items():
        if set(states) != baseline_socket_groups:
            raise ValueError(
                f"{phase_name} feed.socket_states inventory differs from baseline"
            )
        disconnected = [
            group for group, state in states.items()
            if not isinstance(state, str) or state.strip().upper() != "CONNECTED"
        ]
        if disconnected:
            raise ValueError(
                f"{phase_name} feed.socket_states must all be CONNECTED; "
                "not connected: " + ", ".join(sorted(disconnected))
            )

    # captured_at is the start of each observation window. Reject overlapping
    # or out-of-order phases so unrelated windows cannot be compared as one run.
    phase_windows = []
    for name in PHASES:
        phase = phases[name]
        started = datetime.fromisoformat(phase["captured_at"])
        ended = started.timestamp() + float(phase["duration_seconds"])
        phase_windows.append((name, started.timestamp(), ended))
    for previous, current in zip(phase_windows, phase_windows[1:]):
        if current[1] < previous[2]:
            raise ValueError(
                f"phase windows overlap or are out of order: {previous[0]} then {current[0]}"
            )

    required_tolerances = (
        "max_callback_p99_regression_pct",
        "min_feed_delivery_ratio",
        "max_iv_sample_interval_regression_pct",
        "max_iv_evaluation_interval_regression_pct",
        "max_broker_iv_latency_p99_regression_pct",
        "max_database_queue_latency_p99_regression_pct",
        "max_notification_queue_latency_p99_regression_pct",
        "worker_memory_limit_bytes",
        "max_host_cpu_percent",
        "min_host_memory_available_bytes",
        "max_swap_increase_bytes_per_15m",
        "max_disk_read_bytes_per_15m",
        "max_disk_write_bytes_per_15m",
        "min_feed_tick_rate_ratio",
        "max_socket_reconnects_per_15m",
        "max_callback_slow_count_per_15m",
        "max_callback_queue_depth",
        "max_admission_rejections_per_15m",
        "max_admission_latency_p99_regression_pct",
        "max_analytics_cpu_percent",
        "min_option_quote_coverage_ratio",
        "min_option_quote_fresh_count_retention_ratio",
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
        "max_admission_latency_p99_regression_pct",
    ):
        if approved[key] < 0:
            raise ValueError(f"tolerances.{key} must be non-negative")
    if not 0 < approved["min_feed_delivery_ratio"] <= 1:
        raise ValueError("tolerances.min_feed_delivery_ratio must be in (0, 1]")
    if not 0 < approved["min_feed_tick_rate_ratio"] <= 1:
        raise ValueError("tolerances.min_feed_tick_rate_ratio must be in (0, 1]")
    if not 0 < approved["min_option_quote_coverage_ratio"] <= 1:
        raise ValueError("tolerances.min_option_quote_coverage_ratio must be in (0, 1]")
    if not 0 < approved["min_option_quote_fresh_count_retention_ratio"] <= 1:
        raise ValueError("tolerances.min_option_quote_fresh_count_retention_ratio must be in (0, 1]")
    if not 0 <= approved["max_analytics_cpu_percent"] <= 100:
        raise ValueError("tolerances.max_analytics_cpu_percent must be in [0, 100]")
    for key in ("worker_memory_limit_bytes", "min_host_memory_available_bytes"):
        if approved[key] <= 0:
            raise ValueError(f"tolerances.{key} must be positive")
    if not 0 <= approved["max_host_cpu_percent"] <= 100:
        raise ValueError("tolerances.max_host_cpu_percent must be in [0, 100]")
    for key in (
        "max_swap_increase_bytes_per_15m",
        "max_disk_read_bytes_per_15m",
        "max_disk_write_bytes_per_15m",
        "max_socket_reconnects_per_15m",
        "max_callback_slow_count_per_15m",
        "max_callback_queue_depth",
        "max_admission_rejections_per_15m",
    ):
        if approved[key] < 0 or not approved[key].is_integer():
            raise ValueError(f"tolerances.{key} must be a non-negative integer")

    validate_isolation_evidence(phases, approved)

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

    def per_15m(metrics: dict[str, Any], phase: dict[str, Any], path: str) -> float:
        value = _number(_get(metrics, path), path)
        if value < 0:
            raise ValueError(f"{path} must be non-negative")
        return value * 900.0 / float(phase["duration_seconds"])

    baseline_swap = per_15m(b, baseline, "host.swap_in_bytes")
    for phase_name, phase, metrics in (("pressure", pressure, p), ("recovery", recovery, r)):
        cpu = _number(_get(metrics, "host.cpu_percent"), f"{phase_name} host CPU")
        memory_available = _number(_get(metrics, "host.memory_available_bytes"), f"{phase_name} available memory")
        add(f"{phase_name} host CPU ceiling", 0 <= cpu <= approved["max_host_cpu_percent"],
            cpu, approved["max_host_cpu_percent"])
        add(f"{phase_name} host available-memory floor",
            memory_available >= approved["min_host_memory_available_bytes"],
            memory_available, approved["min_host_memory_available_bytes"])

        swap = per_15m(metrics, phase, "host.swap_in_bytes")
        swap_increase = max(0.0, swap - baseline_swap)
        add(f"{phase_name} swap-in increase per 15m",
            swap_increase <= approved["max_swap_increase_bytes_per_15m"],
            round(swap_increase, 3), approved["max_swap_increase_bytes_per_15m"])
        for field, tolerance_key in (
            ("host.disk_read_bytes", "max_disk_read_bytes_per_15m"),
            ("host.disk_write_bytes", "max_disk_write_bytes_per_15m"),
        ):
            amount = per_15m(metrics, phase, field)
            add(f"{phase_name} {field} per 15m",
                amount <= approved[tolerance_key], round(amount, 3), approved[tolerance_key])

        baseline_tick_rate = per_15m(b, baseline, "feed.ticks_received")
        phase_tick_rate = per_15m(metrics, phase, "feed.ticks_received")
        if baseline_tick_rate <= 0:
            raise ValueError("baseline feed tick rate must be positive")
        tick_ratio = phase_tick_rate / baseline_tick_rate
        add(f"{phase_name} feed tick-rate ratio",
            tick_ratio >= approved["min_feed_tick_rate_ratio"],
            round(tick_ratio, 6), approved["min_feed_tick_rate_ratio"])

        for field, tolerance_key in (
            ("feed.socket_reconnects", "max_socket_reconnects_per_15m"),
            ("callback.slow_count", "max_callback_slow_count_per_15m"),
            ("admission.rejected", "max_admission_rejections_per_15m"),
        ):
            count = per_15m(metrics, phase, field)
            add(f"{phase_name} {field} per 15m",
                count <= approved[tolerance_key], round(count, 3), approved[tolerance_key])

        queue_depth = _number(_get(metrics, "callback.queue_depth_max"), f"{phase_name} callback queue depth")
        add(f"{phase_name} callback queue-depth ceiling",
            0 <= queue_depth <= approved["max_callback_queue_depth"],
            queue_depth, approved["max_callback_queue_depth"])

        admission_p99 = percentile(samples(metrics, "admission.latency_ms.samples"), .99)
        baseline_admission_p99 = percentile(samples(b, "admission.latency_ms.samples"), .99)
        admission_regression = _pct_regression(baseline_admission_p99, admission_p99)
        add(f"{phase_name} admission latency p99 regression",
            admission_regression <= approved["max_admission_latency_p99_regression_pct"],
            round(admission_regression, 3), approved["max_admission_latency_p99_regression_pct"])

    baseline_oom = _number(_get(b, "analytics.memory_events_oom"), "baseline OOM events")
    for phase_name, phase, metrics in (("pressure", pressure, p), ("recovery", recovery, r)):
        memory_peak = _number(_get(metrics, "analytics.memory_peak_bytes"), f"{phase_name} analytics memory peak")
        add(f"{phase_name} worker memory limit",
            0 <= memory_peak <= approved["worker_memory_limit_bytes"],
            memory_peak, approved["worker_memory_limit_bytes"])

        cpu_usage_usec = _number(_get(metrics, "analytics.cpu_usage_usec"), f"{phase_name} analytics CPU usage")
        if cpu_usage_usec < 0:
            raise ValueError(f"{phase_name} analytics CPU usage must be non-negative")
        cpu_percent = cpu_usage_usec / (float(phase["duration_seconds"]) * 1_000_000.0) * 100.0
        add(f"{phase_name} worker CPU ceiling",
            cpu_percent <= approved["max_analytics_cpu_percent"],
            round(cpu_percent, 6), approved["max_analytics_cpu_percent"])

        oom_delta = _number(_get(metrics, "analytics.memory_events_oom"), f"{phase_name} OOM events") - baseline_oom
        add(f"{phase_name} no new worker OOM events", oom_delta == 0, oom_delta, 0)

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

    baseline_quote_fresh = _number(_get(b, "scanner.option_quote_fresh"), "baseline fresh option quotes")
    baseline_quote_total = _number(_get(b, "scanner.option_quote_total"), "baseline total option quotes")
    if baseline_quote_total <= 0 or not 0 < baseline_quote_fresh <= baseline_quote_total:
        raise ValueError("baseline option quote coverage must satisfy 0 < fresh <= total")
    baseline_quote_ratio = baseline_quote_fresh / baseline_quote_total
    for phase_name, metrics in (("pressure", p), ("recovery", r)):
        for field in ("scanner.runner_ready", "scanner.nifty_spot_fresh", "scanner.banknifty_spot_fresh"):
            value = _get(metrics, field)
            add(f"{phase_name} {field}",
                value is True or (isinstance(value, str) and value.upper() in ("READY", "FRESH")),
                value, "ready/fresh")
        quote_fresh = _number(_get(metrics, "scanner.option_quote_fresh"), f"{phase_name} fresh option quotes")
        quote_total = _number(_get(metrics, "scanner.option_quote_total"), f"{phase_name} total option quotes")
        if quote_total <= 0 or not 0 < quote_fresh <= quote_total:
            raise ValueError(f"{phase_name} option quote coverage must satisfy 0 < fresh <= total")
        quote_ratio = quote_fresh / quote_total
        relative_coverage = quote_ratio / baseline_quote_ratio
        add(f"{phase_name} option quote coverage ratio",
            relative_coverage >= approved["min_option_quote_coverage_ratio"],
            round(relative_coverage, 6), approved["min_option_quote_coverage_ratio"])
        fresh_count_retention = quote_fresh / baseline_quote_fresh
        add(f"{phase_name} fresh option quote count retention",
            fresh_count_retention >= approved["min_option_quote_fresh_count_retention_ratio"],
            round(fresh_count_retention, 6),
            approved["min_option_quote_fresh_count_retention_ratio"])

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
