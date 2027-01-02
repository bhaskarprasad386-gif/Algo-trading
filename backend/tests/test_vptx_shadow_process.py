"""Isolated VPT-X shadow process: opt-in and non-actionable IPC."""
import time
import pytest
from app.scanner.vptx_shadow_process import IsolatedShadowProcess


def test_process_is_off_until_explicit_start():
    worker = IsolatedShadowProcess(capacity=1)
    assert worker._process is None
    assert not worker.submit({"one_minute": [], "five_minute": []}, [])
    assert worker.dropped == 1


def test_spawn_is_required_to_prevent_inherited_socket_handles():
    with pytest.raises(ValueError):
        IsolatedShadowProcess(start_method="fork")


def test_isolated_process_does_not_change_production_decisions():
    worker = IsolatedShadowProcess(capacity=2)
    worker.start()
    try:
        assert worker.submit(
            {"one_minute": [], "five_minute": []},
            [{"pattern": "V_REVERSAL", "direction": "BUY"}])
        deadline = time.monotonic() + 5
        result = None
        policy_seen = False
        while result is None and time.monotonic() < deadline:
            item = worker.poll()
            if item is None:
                time.sleep(0.02)
            elif item["status"] == "RESOURCE_POLICY":
                policy_seen = True
                assert "nice_applied" in item["policy"]
            else:
                result = item
        assert policy_seen
        assert result is not None
        assert result["status"] == "OK"
        assert result["result"]["production_decision_changed"] is False
        assert result["result"]["comparisons"][0]["shadow_only"] is True
    finally:
        worker.stop()


def test_capacity_is_bounded():
    with pytest.raises(ValueError):
        IsolatedShadowProcess(capacity=65)


def test_shadow_child_crash_is_reported_once_and_never_auto_restarted():
    worker = IsolatedShadowProcess(capacity=1)
    worker.start()
    try:
        worker._process.terminate()
        worker._process.join(timeout=3)
        assert not worker._process.is_alive()
        first = worker.health()
        second = worker.health()
        assert first["state"] == second["state"] == "FAILED"
        assert first["crashes"] == second["crashes"] == 1
        assert not worker.submit({"one_minute": [], "five_minute": []}, [])
        assert worker.health()["state"] == "FAILED"
        assert worker._process is not None
    finally:
        worker.stop()


def test_submit_serializes_snapshot_before_queueing():
    worker = IsolatedShadowProcess(capacity=2)
    worker.start()
    try:
        snapshot = {"one_minute": [], "five_minute": []}
        candidates = [{"pattern": "V_REVERSAL", "direction": "BUY"}]
        assert worker.submit(snapshot, candidates)
        snapshot["one_minute"].append({"start_ms": 0, "open": 100,
                                        "high": 100, "low": 100, "close": 100})
        candidates[0]["direction"] = "SELL"
        deadline = time.monotonic() + 5
        result = None
        while time.monotonic() < deadline:
            item = worker.poll()
            if item and item["status"] == "OK":
                result = item
                break
            time.sleep(0.02)
        assert result is not None
        assert result["result"]["comparisons"][0]["direction"] == "BUY"
        assert result["result"]["context"]["state"] == "UNKNOWN"
    finally:
        worker.stop()
