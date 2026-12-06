from __future__ import annotations

import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_analytics_vps_certification.py"
SPEC = importlib.util.spec_from_file_location("analytics_vps_certification_isolation", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def identity(uid=991, gid=992):
    return {
        "real_uid": uid, "effective_uid": uid, "saved_uid": uid, "filesystem_uid": uid,
        "real_gid": gid, "effective_gid": gid, "saved_gid": gid, "filesystem_gid": gid,
    }


def phase(name):
    return {
        "isolation": {
            "analytics_ingress_mode": "production_connected",
            "producer_identity": {
                "uid": 0,
                "gid": 0,
                "configured_uid": 0,
                "pid": 1234,
                "cgroup": "/system.slice/algo-trading.service",
                "configured_cgroup": "/system.slice/algo-trading.service",
                "pid_in_configured_cgroup": True,
            },
            "expected_uid": 991,
            "expected_gid": 992,
            "service_identity": identity(),
            "worker_identity": identity(),
            "worker_cgroup_populated": True,
            "service_cgroup": "/system.slice/algo-analytics.service",
            "worker_cgroup": "/system.slice/algo-analytics.service/worker",
            "market_data_cgroup": "/system.slice/algo-trading.service",
            "worker_cgroup_is_dedicated_leaf": True,
            "worker_cgroup_child_count": 0,
            "worker_cgroup_process_count": 1,
            "cpu_controller_enabled": True,
            "memory_controller_enabled": True,
            "market_data_pid_in_worker_cgroup": False,
            "worker_cpu_quota_usec": 50000,
            "worker_cpu_period_usec": 100000,
            "worker_memory_max_bytes": 1024,
            "has_broker_credentials": False,
            "has_database_credentials": False,
            "has_redis_credentials": False,
            "has_order_routing_credentials": False,
        }
    }


def phases():
    return {name: phase(name) for name in MODULE.PHASES}


def approved():
    return {"max_analytics_cpu_percent": 50, "worker_memory_limit_bytes": 1024}


def test_isolation_evidence_passes_only_with_dedicated_identity_and_leaf_cgroup():
    MODULE.validate_isolation_evidence(phases(), approved())


def test_all_uid_and_gid_slots_must_match_dedicated_service_identity():
    evidence = phases()
    evidence["pressure"]["isolation"]["worker_identity"]["saved_uid"] = 0
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "worker saved_uid" in str(exc)
    else:
        raise AssertionError("root/mismatched worker identity must be rejected")


def test_worker_must_be_inside_analytics_service_cgroup():
    evidence = phases()
    evidence["baseline"]["isolation"]["worker_cgroup"] = "/system.slice/algo-trading.service/worker"
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "nested under analytics service cgroup" in str(exc)
    else:
        raise AssertionError("worker outside analytics service cgroup must be rejected")


def test_market_data_process_must_not_share_worker_cgroup():
    evidence = phases()
    evidence["baseline"]["isolation"]["market_data_pid_in_worker_cgroup"] = True
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "market-data PID" in str(exc)
    else:
        raise AssertionError("market-data process in analytics cgroup must be rejected")


def test_persistent_worker_must_remain_present_in_baseline_pressure_and_recovery():
    for phase_name in MODULE.PHASES:
        evidence = phases()
        evidence[phase_name]["isolation"]["worker_cgroup_populated"] = False
        try:
            MODULE.validate_isolation_evidence(evidence, approved())
        except ValueError as exc:
            assert "resident isolated worker" in str(exc)
        else:
            raise AssertionError(f"{phase_name} worker cgroup must contain its resident worker")


def test_worker_identity_is_mandatory_in_every_phase():
    for phase_name in MODULE.PHASES:
        evidence = phases()
        evidence[phase_name]["isolation"]["worker_identity"] = None
        try:
            MODULE.validate_isolation_evidence(evidence, approved())
        except ValueError as exc:
            assert "worker identity" in str(exc)
        else:
            raise AssertionError(f"{phase_name} worker identity must be present")


def test_worker_cpu_and_memory_cgroup_limits_must_match_approved_budget():
    evidence = phases()
    evidence["pressure"]["isolation"]["worker_cpu_quota_usec"] = 80000
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "CPU quota exceeds" in str(exc)
    else:
        raise AssertionError("worker CPU quota above approved limit must be rejected")

    evidence = phases()
    evidence["pressure"]["isolation"]["worker_memory_max_bytes"] = 2048
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "memory.max" in str(exc)
    else:
        raise AssertionError("worker memory limit mismatch must be rejected")


def test_analytics_service_must_not_have_production_credentials():
    for credential in (
        "has_broker_credentials",
        "has_database_credentials",
        "has_redis_credentials",
        "has_order_routing_credentials",
    ):
        evidence = phases()
        evidence["pressure"]["isolation"][credential] = True
        try:
            MODULE.validate_isolation_evidence(evidence, approved())
        except ValueError as exc:
            assert credential in str(exc)
        else:
            raise AssertionError(f"{credential} must be rejected")


def test_cgroup_paths_and_identity_must_remain_stable_across_phases():
    evidence = phases()
    evidence["recovery"]["isolation"]["market_data_cgroup"] = "/system.slice/algo-trading-v2.service"
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "producer cgroup must match the certified market-data cgroup" in str(exc)
    else:
        raise AssertionError("changing market-data cgroup without producer binding must be rejected")


def test_prototype_only_ingress_cannot_certify_production_isolation():
    evidence = phases()
    for item in evidence.values():
        item["isolation"]["analytics_ingress_mode"] = "prototype_only"
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "prototype-only evidence cannot certify production isolation" in str(exc)
    else:
        raise AssertionError("prototype-only ingress must never pass production certification")


def test_producer_uid_must_match_configured_allowed_client_uid():
    evidence = phases()
    evidence["pressure"]["isolation"]["producer_identity"]["configured_uid"] = 997
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "allowed-client UID does not match actual producer UID" in str(exc)
    else:
        raise AssertionError("mismatched producer UID must be rejected")


def test_producer_cgroup_must_match_configured_and_market_data_cgroup():
    evidence = phases()
    evidence["baseline"]["isolation"]["producer_identity"]["configured_cgroup"] = (
        "/system.slice/other-producer.service"
    )
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "allowed-client cgroup does not match actual producer cgroup" in str(exc)
    else:
        raise AssertionError("mismatched producer cgroup must be rejected")


def test_producer_pid_must_be_verified_inside_configured_cgroup():
    evidence = phases()
    evidence["recovery"]["isolation"]["producer_identity"]["pid_in_configured_cgroup"] = False
    try:
        MODULE.validate_isolation_evidence(evidence, approved())
    except ValueError as exc:
        assert "producer PID must be verified inside its configured systemd cgroup" in str(exc)
    else:
        raise AssertionError("unverified producer cgroup membership must be rejected")
