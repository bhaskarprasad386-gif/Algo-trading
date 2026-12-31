"""A live ASGI socket alone cannot qualify a deployment."""
import importlib.util
from pathlib import Path

import pytest


spec = importlib.util.spec_from_file_location(
    "deploy_readiness", Path(__file__).resolve().parents[2] / "deploy/wait-market-intelligence-ready.py")
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def status():
    return {
        "market_open": False,
        "runner_status": "RUNNING",
        "runner_health": {"degraded": False},
        "shared_runner": {
            "admission_contract": {"dedicated_recorder_configured": True},
            "observation_journal": {
                "enabled": True,
                "recorder": {
                    "running": True, "failed": False, "enabled": True,
                    "process_isolated": True, "startup_stage": "READY",
                    "ipc_worker_alive": True, "ipc_deadline_watchdog_alive": True,
                    "spool": {"failed": False}, "pending_bytes": 100000000,
                },
            },
            "market_intelligence": {
                "mode": "enforce", "enabled": True, "worker_alive": True,
                "fenced": False, "primary_ready": True, "instance": "worker",
                "roster_revision": 1,
            },
        },
    }


@pytest.mark.parametrize("mode", ["off", "enforce"])
def test_gate_rejects_fenced_recorder_even_if_intelligence_is_ready(mode):
    payload = status()
    rec = payload["shared_runner"]["observation_journal"]["recorder"]
    rec.update(running=False, failed=True, startup_stage="SCAN_RECEIVE_IDENTITIES")
    assert gate.readiness(payload, mode) == "DURABLE_RECORDER_FENCED_SCAN_RECEIVE_IDENTITIES"


@pytest.mark.parametrize("mutation, reason", [
    ({"running": False}, "WAITING_FOR_DURABLE_RECORDER"),
    ({"spool": {"failed": True}}, "DURABLE_SPOOL_UNAVAILABLE"),
    ({"startup_stage": "INITIAL_STATUS"}, "WAITING_FOR_ISOLATED_RECORDER_READY"),
    ({"ipc_worker_alive": False}, "WAITING_FOR_ISOLATED_RECORDER_READY"),
    ({"ipc_deadline_watchdog_alive": False}, "WAITING_FOR_ISOLATED_RECORDER_READY"),
])
def test_gate_rejects_unready_recorder(mutation, reason):
    payload = status()
    payload["shared_runner"]["observation_journal"]["recorder"].update(mutation)
    assert gate.readiness(payload, "enforce") == reason


def test_gate_accepts_closed_market_without_draining_history():
    assert gate.readiness(status(), "enforce") == "READY"
    assert gate.readiness(status(), "off") == "OFF"


def test_gate_requires_recorder_when_mode_off_and_waits_until_ready():
    payload = status()
    clock = [0]
    calls = []
    def get_status(timeout):
        calls.append(timeout)
        if len(calls) == 1:
            return {"shared_runner": {}}
        return payload
    def wait(seconds):
        clock[0] += seconds
    assert gate.wait_ready(lambda service, timeout: "off", get_status, timeout=5,
                           now=lambda: clock[0], sleep=wait) == "OFF"
    assert len(calls) == 2


def test_gate_times_out_when_recorder_missing_and_mode_off():
    clock = [0]
    def wait(seconds):
        clock[0] += seconds
    with pytest.raises(RuntimeError, match="DURABLE_JOURNAL_UNAVAILABLE"):
        gate.wait_ready(lambda service, timeout: "off", lambda timeout: {},
                        timeout=5, now=lambda: clock[0], sleep=wait)
