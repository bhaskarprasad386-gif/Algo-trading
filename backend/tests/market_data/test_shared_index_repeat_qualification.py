"""Repeat qualification must fail closed on missing evidence or a slow lane."""
import importlib.util
from pathlib import Path

import pytest

path = Path(__file__).resolve().parents[2] / "benchmarks/qualify_shared_index_repeated.py"
spec = importlib.util.spec_from_file_location("repeat_qualification", path)
qualification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qualification)


def report(seconds=30, coarse=False):
    n = seconds * 2000
    return {
        "result": "PASS", "expected": n, "accepted": n, "rejected": 0,
        "durable_committed": n, "healthy_consumer_delivered": n,
        "external_durable_delivered": [n, n], "exact_live_fifo_by_key": True,
        "exact_durable_fifo_by_key": True, "blocked_consumer_fenced": True,
        "cpu_affinity_count": 2, "tick_rate": 2000, "duration_seconds": seconds,
        "p99_budget_ms": 500, "checkpoint_delay_ms": 5,
        "external_cpu_budget_fraction": .2, "recorder_process": True,
        "continuation_admission": True, "microbatch_admission": True,
        "segmented_spool": True, "coarse_source_time": coarse,
        "historical_materialization": {"budget_ms": 500, "count": n, "ingress_timestamp_count": n,
                                        "over_budget_count": n // 100, "invalid_clock_count": 0,
                                        "max_ns": 600_000_000,
                                        "measurement": "INGRESS_RECEIVE_WALL_TO_SQLITE_COMMIT"},
        "recorder_ipc": {"ipc_acked": n, "ipc_ack_timeouts": 0, "ipc_uncertain": 0, "ipc_rejected": 0},
        "api_pressure": {"cpu_budget_fraction": .15, "successful_requests": seconds * 50,
                         "complete_roster_responses": 1, "liveness_success": 1},
        "lanes": {lane: {"status": "RUNNING", "p99_ms": 500} for lane in qualification.LANES},
    }


@pytest.mark.parametrize("seconds,coarse", [(30, False), (60, True)])
def test_exact_report_accepted(seconds, coarse):
    assert qualification.verify_report(report(seconds, coarse), seconds, coarse) == []


@pytest.mark.parametrize("value", [500.001, float("nan"), float("inf"), None, True])
def test_one_slow_or_invalid_lane_fails(value):
    item = report()
    item["lanes"]["futures"]["p99_ms"] = value
    assert "futures.p99" in qualification.verify_report(item, 30, False)


def test_missing_fifo_ack_timeout_and_wrong_workload_fail():
    item = report()
    del item["exact_durable_fifo_by_key"]
    item["recorder_ipc"]["ipc_ack_timeouts"] = 1
    item["tick_rate"] = 1000
    assert {"exact_durable_fifo_by_key", "ipc_ack_timeouts", "tick_rate"} <= set(
        qualification.verify_report(item, 30, False))


def test_missing_report_does_not_pass(tmp_path):
    log = tmp_path / "run.log"
    log.write_text("LATENCY_FAILURE_EVIDENCE={\"result\":\"FAIL\"}\n")
    assert qualification.read_report(log) == {}
    assert qualification.verify_report({}, 30, False)


def test_structured_failure_report_is_retained_without_passing(tmp_path):
    import json

    item = report()
    item["result"] = "FAIL"
    item["lanes"]["futures"]["p99_ms"] = 501
    log = tmp_path / "run.log"
    log.write_text("LATENCY_FAILURE_EVIDENCE=" + json.dumps(item) + "\n")
    assert qualification.read_report(log) == item
    assert {"result", "futures.p99"} <= set(qualification.verify_report(item, 30, False))


@pytest.mark.parametrize("key", ["recorder_ipc", "api_pressure", "lanes"])
def test_invalid_nested_evidence_fails_closed(key):
    item = report()
    item[key] = None
    assert qualification.verify_report(item, 30, False)


def test_checkout_guard_rejects_dirty_or_moved_candidate(monkeypatch):
    state = {"sha": "a" * 40, "dirty": ""}
    monkeypatch.setattr(qualification, "git", lambda *args: state["sha"] if args[0] == "rev-parse" else state["dirty"])
    qualification.assert_checkout("a" * 40)
    state["dirty"] = "?? generated.txt"
    with pytest.raises(RuntimeError, match="generated.txt"):
        qualification.assert_checkout("a" * 40)
    state["dirty"] = ""
    state["sha"] = "b" * 40
    with pytest.raises(RuntimeError, match="checkout changed"):
        qualification.assert_checkout("a" * 40)

@pytest.mark.parametrize("field,value", [
    ("count", 59999), ("ingress_timestamp_count", 59999), ("over_budget_count", 601), ("over_budget_count", -1),
    ("invalid_clock_count", 1), ("budget_ms", 501), ("max_ns", None),
])
def test_historical_gate_is_independent_of_live_p99(field, value):
    item = report()
    item["historical_materialization"][field] = value
    assert "historical_materialization" in qualification.verify_report(item, 30, False)
