from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_analytics_vps_certification.py"
SPEC = importlib.util.spec_from_file_location("validate_analytics_vps_certification", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)

def phase(name):
    return {
        "phase": name, "commit_sha": "a" * 40, "host_id": "vps-prod-01",
        "kernel": "6.8", "python": "3.12", "market_session": "2026-12-04",
        "captured_at": {
            "baseline": "2026-12-04T09:15:00+05:30",
            "pressure": "2026-12-04T09:30:00+05:30",
            "recovery": "2026-12-04T09:45:00+05:30",
        }[name], "duration_seconds": 900,
        "isolation": {
            "analytics_ingress_mode": "production_connected",
            "producer_identity": {
                "uid": 0, "gid": 0, "configured_uid": 0, "pid": 1234,
                "cgroup": "/system.slice/algo-trading.service",
                "configured_cgroup": "/system.slice/algo-trading.service",
                "pid_in_configured_cgroup": True,
            },
            "expected_uid": 991, "expected_gid": 992,
            "service_identity": {
                "real_uid": 991, "effective_uid": 991, "saved_uid": 991, "filesystem_uid": 991,
                "real_gid": 992, "effective_gid": 992, "saved_gid": 992, "filesystem_gid": 992,
            },
            "worker_identity": {
                "real_uid": 991, "effective_uid": 991, "saved_uid": 991, "filesystem_uid": 991,
                "real_gid": 992, "effective_gid": 992, "saved_gid": 992, "filesystem_gid": 992,
            },
            "worker_cgroup_populated": True,
            "service_cgroup": "/system.slice/algo-analytics.service",
            "worker_cgroup": "/system.slice/algo-analytics.service/worker",
            "market_data_cgroup": "/system.slice/algo-trading.service",
            "worker_cgroup_is_dedicated_leaf": True,
            "worker_cgroup_child_count": 0,
            "worker_cgroup_process_count": 1,
            "cpu_controller_enabled": True, "memory_controller_enabled": True,
            "market_data_pid_in_worker_cgroup": False,
            "worker_cpu_quota_usec": 50000, "worker_cpu_period_usec": 100000,
            "worker_memory_max_bytes": 1024,
            "has_broker_credentials": False, "has_database_credentials": False,
            "has_redis_credentials": False, "has_order_routing_credentials": False,
        },
        "metrics": {
            "host": {"cpu_percent": 30, "memory_available_bytes": 1000000,
                     "swap_in_bytes": 0, "disk_read_bytes": 1, "disk_write_bytes": 1},
            "feed": {"ticks_received": 1000, "normalized_records_emitted": 900,
                     "normalized_records_delivered": 900, "socket_reconnects": 0,
                     "socket_states": {"3:0": "CONNECTED", "3:1": "CONNECTED", "3:2": "CONNECTED"}},
            "callback": {"slow_count": 0, "queue_depth_max": 1,
                         "duration_ms": {"samples": [1, 2, 3, 4]}},
            "admission": {"rejected": 0, "latency_ms": {"samples": [1, 2, 3]}},
            "scanner": {"desired_state": "ON", "runner_ready": True,
                        "nifty_spot_fresh": True, "banknifty_spot_fresh": True,
                        "option_quote_fresh": 20, "option_quote_total": 20},
            "evaluation": {"sample_interval_seconds": {"samples": [1, 1, 1]},
                           "interval_seconds": {"samples": [60, 60, 60]}},
            "broker_iv": {"latency_ms": {"samples": [10, 11]}},
            "database": {"queue_latency_ms": {"samples": [1, 2]}},
            "notification": {"queue_latency_ms": {"samples": [1, 2]}},
            "analytics": {"cpu_usage_usec": 100, "memory_peak_bytes": 1000,
                          "memory_events_oom": 0, "jobs_accepted": 10,
                          "jobs_success": 10, "jobs_failed": 0, "jobs_unknown": 0,
                          "jobs_outstanding": 0},
        },
    }

def tolerances():
    return {"max_callback_p99_regression_pct": 20,
            "min_feed_delivery_ratio": 0.99,
            "max_iv_sample_interval_regression_pct": 20,
            "max_iv_evaluation_interval_regression_pct": 20,
            "max_broker_iv_latency_p99_regression_pct": 20,
            "max_database_queue_latency_p99_regression_pct": 20,
            "max_notification_queue_latency_p99_regression_pct": 20,
            "worker_memory_limit_bytes": 1024,
            "max_host_cpu_percent": 80,
            "min_host_memory_available_bytes": 500000,
            "max_swap_increase_bytes_per_15m": 0,
            "max_disk_read_bytes_per_15m": 100,
            "max_disk_write_bytes_per_15m": 100,
            "min_feed_tick_rate_ratio": 0.8,
            "max_socket_reconnects_per_15m": 1,
            "max_callback_slow_count_per_15m": 1,
            "max_callback_queue_depth": 10,
            "max_admission_rejections_per_15m": 0,
            "max_admission_latency_p99_regression_pct": 20,
            "max_analytics_cpu_percent": 50,
            "min_option_quote_coverage_ratio": 0.9,
            "min_option_quote_fresh_count_retention_ratio": 0.9}

def test_three_phase_comparison_requires_explicit_approved_limits():
    phases = {name: phase(name) for name in MODULE.PHASES}
    report = MODULE.validate(phases, tolerances())
    assert report["passed"] is True
    assert report["production_latency_certified"] is False
    assert report["certification_decision"] == "OBSERVED — NOT CERTIFIED"


@pytest.mark.parametrize("phase_name", MODULE.PHASES)
@pytest.mark.parametrize("process_count", [0, 2])
def test_persistent_worker_must_be_present_exactly_once_in_every_phase(phase_name, process_count):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["isolation"]["worker_cgroup_process_count"] = process_count
    with pytest.raises(ValueError, match="exactly one resident worker process"):
        MODULE.validate(phases, tolerances())


@pytest.mark.parametrize("phase_name", MODULE.PHASES)
def test_persistent_worker_identity_is_required_in_every_phase(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["isolation"]["worker_identity"] = None
    with pytest.raises(ValueError, match="must include analytics worker identity"):
        MODULE.validate(phases, tolerances())


@pytest.mark.parametrize("phase_name", MODULE.PHASES)
def test_persistent_worker_identity_must_match_dedicated_uid_gid_in_every_phase(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["isolation"]["worker_identity"]["effective_uid"] = 0
    with pytest.raises(ValueError, match="does not match dedicated identity"):
        MODULE.validate(phases, tolerances())

def test_comparison_fails_when_feed_delivery_drops_below_approved_tolerance():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["metrics"]["feed"]["normalized_records_delivered"] = 800
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert "pressure normalized feed delivery ratio" in failed

def test_comparison_rejects_different_host_or_revision():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["recovery"]["commit_sha"] = "different"
    with pytest.raises(ValueError, match="identity mismatch"):
        MODULE.validate(phases, tolerances())

def test_phase_must_contain_at_least_fifteen_minutes():
    item = phase("baseline")
    item["duration_seconds"] = 899
    with pytest.raises(ValueError, match="at least 900"):
        MODULE.load_phase  # ensure public loader is available
        # exercise through temporary JSON
        import json
        import tempfile
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json") as handle:
            json.dump(item, handle)
            handle.flush()
            MODULE.load_phase(handle.name, "baseline")

def test_approved_tolerances_cannot_be_omitted():
    phases = {name: phase(name) for name in MODULE.PHASES}
    with pytest.raises(ValueError, match="approved tolerance missing"):
        MODULE.validate(phases, {"min_feed_delivery_ratio": 0.99})


def test_recovery_phase_must_restore_feed_delivery_and_scanner_readiness():
    phases = {name: phase(name) for name in MODULE.PHASES}
    recovery = phases["recovery"]["metrics"]
    recovery["feed"]["normalized_records_delivered"] = 800
    recovery["scanner"]["runner_ready"] = False
    recovery["analytics"]["jobs_outstanding"] = 1
    recovery["analytics"]["jobs_success"] = 9
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert "recovery normalized feed delivery ratio" in failed
    assert "recovery scanner.runner_ready" in failed
    assert "recovery phase drained" in failed


def test_recovery_callback_p99_must_return_within_approved_tolerance():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["recovery"]["metrics"]["callback"]["duration_ms"]["samples"] = [10, 20, 30, 40]
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert "recovery callback p99 returned within tolerance" in failed


@pytest.mark.parametrize(
    "key,value",
    [
        ("max_callback_p99_regression_pct", -1),
        ("max_iv_sample_interval_regression_pct", -1),
        ("max_iv_evaluation_interval_regression_pct", -1),
        ("max_broker_iv_latency_p99_regression_pct", -1),
        ("max_database_queue_latency_p99_regression_pct", -1),
        ("max_notification_queue_latency_p99_regression_pct", -1),
        ("min_feed_delivery_ratio", 0),
        ("min_feed_delivery_ratio", 1.1),
        ("worker_memory_limit_bytes", 0),
    ],
)
def test_invalid_approved_tolerance_ranges_are_rejected(key, value):
    phases = {name: phase(name) for name in MODULE.PHASES}
    limits = tolerances()
    limits[key] = value
    with pytest.raises(ValueError, match="tolerances"):
        MODULE.validate(phases, limits)


def test_zero_emitted_feed_records_cannot_pass_with_default_full_delivery_ratio():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["metrics"]["feed"]["normalized_records_emitted"] = 0
    with pytest.raises(ValueError, match="emitted > 0"):
        MODULE.validate(phases, tolerances())



def test_scanner_desired_state_must_remain_on_in_all_phases():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["metrics"]["scanner"]["desired_state"] = "OFF"
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert "pressure scanner desired state" in failed


def test_recovery_iv_sample_and_evaluation_intervals_must_return_within_tolerance():
    phases = {name: phase(name) for name in MODULE.PHASES}
    recovery = phases["recovery"]["metrics"]["evaluation"]
    recovery["sample_interval_seconds"]["samples"] = [1, 2, 3]
    recovery["interval_seconds"]["samples"] = [60, 90, 120]
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert "recovery IV sample interval regression" in failed
    assert "recovery IV evaluation interval regression" in failed


@pytest.mark.parametrize(
    "group,field,check_name",
    [
        ("broker_iv", "latency_ms", "pressure broker-IV latency p99 regression"),
        ("database", "queue_latency_ms", "pressure database queue latency p99 regression"),
        ("notification", "queue_latency_ms", "pressure notification queue latency p99 regression"),
    ],
)
@pytest.mark.parametrize("phase_name", ["pressure", "recovery"])
def test_heavy_analytics_dependency_latency_regression_is_gated(group, field, check_name, phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"][group][field]["samples"] = [10_000, 20_000]
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert check_name.replace("pressure", phase_name) in failed


@pytest.mark.parametrize(
    "phase_name,group,field,value,expected_check",
    [
        ("pressure", "host", "cpu_percent", 95, "pressure host CPU ceiling"),
        ("recovery", "host", "memory_available_bytes", 100, "recovery host available-memory floor"),
        ("pressure", "host", "swap_in_bytes", 100, "pressure swap-in increase per 15m"),
        ("recovery", "host", "disk_read_bytes", 1000, "recovery host.disk_read_bytes per 15m"),
        ("pressure", "host", "disk_write_bytes", 1000, "pressure host.disk_write_bytes per 15m"),
        ("pressure", "feed", "ticks_received", 100, "pressure feed tick-rate ratio"),
        ("recovery", "feed", "socket_reconnects", 5, "recovery feed.socket_reconnects per 15m"),
        ("pressure", "callback", "slow_count", 5, "pressure callback.slow_count per 15m"),
        ("recovery", "callback", "queue_depth_max", 20, "recovery callback queue-depth ceiling"),
        ("pressure", "admission", "rejected", 1, "pressure admission.rejected per 15m"),
    ],
)
def test_host_feed_callback_and_admission_pressure_are_gated(
    phase_name, group, field, value, expected_check
):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"][group][field] = value
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert expected_check in failed


@pytest.mark.parametrize("phase_name", ["pressure", "recovery"])
def test_admission_latency_p99_regression_is_gated_in_both_phases(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"]["admission"]["latency_ms"]["samples"] = [10, 20, 30]
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert f"{phase_name} admission latency p99 regression" in failed


@pytest.mark.parametrize(
    "key,value",
    [
        ("max_host_cpu_percent", 101),
        ("min_host_memory_available_bytes", 0),
        ("min_feed_tick_rate_ratio", 0),
        ("max_swap_increase_bytes_per_15m", -1),
        ("max_disk_read_bytes_per_15m", 1.5),
        ("max_callback_queue_depth", -1),
        ("max_admission_latency_p99_regression_pct", -1),
    ],
)
def test_new_host_and_pipeline_tolerance_ranges_are_validated(key, value):
    phases = {name: phase(name) for name in MODULE.PHASES}
    limits = tolerances()
    limits[key] = value
    with pytest.raises(ValueError, match="tolerances"):
        MODULE.validate(phases, limits)



@pytest.mark.parametrize(
    "phase_name,field,value,check_name",
    [
        ("pressure", "cpu_usage_usec", 500_000_000, "pressure worker CPU ceiling"),
        ("recovery", "cpu_usage_usec", 500_000_000, "recovery worker CPU ceiling"),
        ("pressure", "memory_peak_bytes", 2048, "pressure worker memory limit"),
        ("recovery", "memory_peak_bytes", 2048, "recovery worker memory limit"),
        ("pressure", "memory_events_oom", 1, "pressure no new worker OOM events"),
        ("recovery", "memory_events_oom", 1, "recovery no new worker OOM events"),
    ],
)
def test_analytics_worker_cpu_memory_and_oom_are_gated_in_both_phases(
    phase_name, field, value, check_name
):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"]["analytics"][field] = value
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert check_name in failed


@pytest.mark.parametrize("phase_name", ["pressure", "recovery"])
def test_option_quote_coverage_regression_is_gated_against_baseline(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"]["scanner"]["option_quote_fresh"] = 10
    phases[phase_name]["metrics"]["scanner"]["option_quote_total"] = 20
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert f"{phase_name} option quote coverage ratio" in failed


@pytest.mark.parametrize(
    "key,value",
    [
        ("max_analytics_cpu_percent", 101),
        ("max_analytics_cpu_percent", -1),
        ("min_option_quote_coverage_ratio", 0),
        ("min_option_quote_coverage_ratio", 1.1),
    ],
)
def test_analytics_cpu_and_quote_coverage_tolerance_ranges_are_validated(key, value):
    phases = {name: phase(name) for name in MODULE.PHASES}
    limits = tolerances()
    limits[key] = value
    with pytest.raises(ValueError, match="tolerances"):
        MODULE.validate(phases, limits)


def test_zero_baseline_option_quote_coverage_is_invalid_evidence():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["baseline"]["metrics"]["scanner"]["option_quote_fresh"] = 0
    with pytest.raises(ValueError, match="baseline option quote coverage"):
        MODULE.validate(phases, tolerances())



@pytest.mark.parametrize("phase_name", ["pressure", "recovery"])
def test_option_quote_fresh_count_cannot_collapse_with_total_inventory(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    # A ratio-only gate would incorrectly pass 1 fresh / 1 total when baseline
    # was 20 fresh / 20 total. Absolute fresh-count retention must fail.
    phases[phase_name]["metrics"]["scanner"]["option_quote_fresh"] = 1
    phases[phase_name]["metrics"]["scanner"]["option_quote_total"] = 1
    report = MODULE.validate(phases, tolerances())
    failed = {item["name"] for item in report["checks"] if not item["passed"]}
    assert f"{phase_name} fresh option quote count retention" in failed


def test_fresh_option_quote_count_retention_tolerance_range_is_validated():
    phases = {name: phase(name) for name in MODULE.PHASES}
    limits = tolerances()
    limits["min_option_quote_fresh_count_retention_ratio"] = 0
    with pytest.raises(ValueError, match="tolerances"):
        MODULE.validate(phases, limits)



def test_phase_artifact_requires_timezone_aware_capture_timestamp(tmp_path):
    import json

    item = phase("baseline")
    item["captured_at"] = "2026-12-04T09:15:00"
    path = tmp_path / "baseline.json"
    path.write_text(json.dumps(item), encoding="utf-8")
    with pytest.raises(ValueError, match="explicit UTC offset"):
        MODULE.load_phase(str(path), "baseline")


def test_phase_windows_must_be_chronological_and_non_overlapping():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["captured_at"] = "2026-12-04T09:29:59+05:30"
    with pytest.raises(ValueError, match="overlap or are out of order"):
        MODULE.validate(phases, tolerances())


def test_phase_windows_may_have_gaps_but_must_remain_ordered():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["captured_at"] = "2026-12-04T09:40:00+05:30"
    phases["recovery"]["captured_at"] = "2026-12-04T10:10:00+05:30"
    report = MODULE.validate(phases, tolerances())
    assert report["certification_decision"] == "OBSERVED — NOT CERTIFIED"



@pytest.mark.parametrize(
    "mutate,match",
    [
        (lambda item: item["metrics"]["host"].update(cpu_percent=101), r"within \[0, 100\]"),
        (lambda item: item["metrics"]["feed"].update(ticks_received=-1), "must be non-negative"),
        (lambda item: item["metrics"]["callback"]["duration_ms"].update(samples=[1, -1]), "samples must be non-negative"),
        (lambda item: item["metrics"]["scanner"].update(option_quote_fresh=21), "cannot exceed total inventory"),
        (lambda item: item["metrics"]["analytics"].update(jobs_unknown=-1), "must be non-negative"),
    ],
)
def test_phase_artifact_rejects_impossible_metric_values(tmp_path, mutate, match):
    import json

    item = phase("baseline")
    mutate(item)
    path = tmp_path / "baseline-invalid.json"
    path.write_text(json.dumps(item), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        MODULE.load_phase(str(path), "baseline")


@pytest.mark.parametrize(
    "socket_states",
    [{}, {"3:0": ""}, {"": "CONNECTED"}, {"3:0": None}],
)
def test_phase_artifact_requires_well_formed_socket_state_inventory(tmp_path, socket_states):
    import json

    item = phase("baseline")
    item["metrics"]["feed"]["socket_states"] = socket_states
    path = tmp_path / "baseline-sockets.json"
    path.write_text(json.dumps(item), encoding="utf-8")
    with pytest.raises(ValueError, match="socket_states"):
        MODULE.load_phase(str(path), "baseline")


@pytest.mark.parametrize("commit_sha", ["abc123", "g" * 40, "a" * 39, "a" * 65])
def test_phase_artifact_requires_full_hex_commit_identity(tmp_path, commit_sha):
    import json

    item = phase("baseline")
    item["commit_sha"] = commit_sha
    path = tmp_path / "baseline-commit-invalid.json"
    path.write_text(json.dumps(item), encoding="utf-8")
    with pytest.raises(ValueError, match="full 40- or 64-character hexadecimal commit ID"):
        MODULE.load_phase(str(path), "baseline")


@pytest.mark.parametrize("phase_name", ["pressure", "recovery"])
def test_socket_inventory_must_match_baseline(phase_name):
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases[phase_name]["metrics"]["feed"]["socket_states"] = {
        "3:0": "CONNECTED", "3:1": "CONNECTED"
    }
    with pytest.raises(ValueError, match="inventory differs from baseline"):
        MODULE.validate(phases, tolerances())


def test_all_configured_socket_groups_must_be_connected_in_each_phase():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["pressure"]["metrics"]["feed"]["socket_states"]["3:0"] = "RECONNECTING"
    with pytest.raises(ValueError, match="must all be CONNECTED"):
        MODULE.validate(phases, tolerances())


def test_certification_rejects_incomplete_but_nonempty_socket_inventory():
    phases = {name: phase(name) for name in MODULE.PHASES}
    phases["recovery"]["metrics"]["feed"]["socket_states"] = {"3:0": "CONNECTED"}
    with pytest.raises(ValueError, match="inventory differs from baseline"):
        MODULE.validate(phases, tolerances())

@pytest.mark.parametrize(
    "socket_states",
    [
        {"3:0": "CONNECTED", "3:1": "CONNECTED"},
        {"3:0": "CONNECTED", "3:1": "CONNECTED", "3:2": "CONNECTED", "3:3": "CONNECTED"},
    ],
)
def test_certification_requires_exact_configured_socket_topology(socket_states):
    phases = {name: phase(name) for name in MODULE.PHASES}
    for name in MODULE.PHASES:
        phases[name]["metrics"]["feed"]["socket_states"] = dict(socket_states)
    with pytest.raises(ValueError, match="configured three-group topology"):
        MODULE.validate(phases, tolerances())
