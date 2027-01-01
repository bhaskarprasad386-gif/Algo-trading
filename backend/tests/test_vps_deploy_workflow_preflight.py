"""Regression guards for the VPS deploy SSH preflight timeout and fail-closed gate."""

import re
from pathlib import Path

WORKFLOW_PATH = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "vps-deploy.yml"


def test_vps_ssh_preflight_timeout_has_slow_session_buffer():
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    match = re.search(r"timeout\s+(\d+)s\s+ssh\s+-vvv\s+-T", workflow)
    assert match, "SSH preflight must be explicitly bounded"
    assert int(match.group(1)) >= 60, (
        "SSH preflight needs a buffer for slow key exchange/authentication; "
        "35 seconds expired before the remote echo returned in recent deploy logs"
    )


def test_vps_deploy_fails_closed_before_remote_command_when_preflight_fails():
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    failure_marker = workflow.index("SSH_AUTH_PREFLIGHT_FAILED: deployment was not started")
    remote_launch = workflow.index("REMOTE_DEPLOY_LAUNCH_SYNCHRONOUS")
    failure_block = workflow[workflow.index("SSH_AUTH_PREFLIGHT_START") : remote_launch]
    assert failure_marker < remote_launch
    assert "exit 1" in failure_block


def test_recorder_owning_units_use_mixed_shutdown():
    root = WORKFLOW_PATH.parents[2]
    for relative in ("deploy/algo-trading.service", "deploy/systemd/algo-market-data.service.example"):
        unit = (root / relative).read_text()
        assert re.search(r"^KillMode=mixed$", unit, re.M)
        assert "KillMode=control-group" not in unit
    backend = (root / "deploy/algo-trading.service").read_text()
    assert "TimeoutStopSec=120" in backend and "SendSIGKILL=yes" in backend
    assert "KillSignal=SIGTERM" in backend and "FinalKillSignal=SIGKILL" in backend
    bootstrap = (root / "deploy/bootstrap-vps.sh").read_text()
    assert bootstrap.index("RECORDER_SHUTDOWN_POLICY_INVALID") < bootstrap.index('systemctl restart "$SERVICE_NAME"')


def test_intelligence_readiness_waits_for_worker_not_primary_ready():
    import runpy
    import pytest
    root = WORKFLOW_PATH.parents[2]
    gate = runpy.run_path(str(root / "deploy/wait-market-intelligence-ready.py"))
    wait = gate["wait_ready"]
    clock = [0.]
    health = {"runner_status": "RUNNING", "runner_health": {"degraded": False},
              "shared_runner": {
                  "admission_contract": {"dedicated_recorder_configured": True},
                  "observation_journal": {"enabled": True, "recorder": {
                      "running": True, "failed": False, "enabled": True,
                      "process_isolated": True, "startup_stage": "READY",
                      "ipc_worker_alive": True, "ipc_deadline_watchdog_alive": True,
                      "spool": {"failed": False}}},
                  "market_intelligence": {
                      "mode": "observe", "enabled": False, "primary_ready": True}}}
    def mode(*_):
        return "observe"
    def status(_):
        if clock[0] >= 4:
            health["shared_runner"]["market_intelligence"].update(
                enabled=True, worker_alive=True, fenced=False, error=None,
                mailbox_error=None, instance="test", roster_revision=1)
        return health
    def sleep(seconds):
        clock[0] += seconds
    assert wait(mode, status, timeout=10, now=lambda: clock[0], sleep=sleep) == "READY"
    assert clock[0] == 4
    health["shared_runner"]["market_intelligence"]["fenced"] = True
    with pytest.raises(RuntimeError, match="LANE_FENCED"):
        wait(mode, lambda _: health, timeout=5, now=lambda: clock[0], sleep=sleep)
    # OFF skips only intelligence/VPTX readiness, not mandatory recorder
    # readiness. Even a fenced intelligence lane must not be enabled.
    def off_mode(unit, _):
        assert unit == "algo-trading.service"
        return "off"
    assert wait(off_mode, lambda _: health, now=lambda: clock[0], sleep=sleep) == "OFF"
    health["shared_runner"]["observation_journal"]["recorder"]["failed"] = True
    with pytest.raises(RuntimeError, match="DURABLE_RECORDER_FENCED"):
        wait(off_mode, lambda _: health, timeout=5, now=lambda: clock[0], sleep=sleep)
    with pytest.raises(RuntimeError, match="VPTX_MODE_MISMATCH"):
        wait(lambda unit, _: "observe" if unit == "algo-trading.service" else "off",
             lambda _: pytest.fail("mode mismatch must not pass"),
             timeout=5, now=lambda: clock[0], sleep=sleep)
    # Closed market with healthy recorder + alive unfenced intelligence worker is READY.
    closed = {
        "market_open": False,
        "runner_status": "WAITING_FOR_OPTION_BOOTSTRAP",
        "runner_health": {"degraded": False},
        "shared_runner": {
            "admission_contract": {"dedicated_recorder_configured": True},
            "observation_journal": health["shared_runner"]["observation_journal"],
            "market_intelligence": {
                "mode": "observe", "enabled": True, "worker_alive": True,
                "fenced": False, "error": None, "mailbox_error": None,
                "primary_ready": False, "instance": "test", "roster_revision": 1,
            },
        },
    }
    closed["shared_runner"]["observation_journal"]["recorder"]["failed"] = False
    assert wait(mode, lambda _: closed, timeout=5, now=lambda: clock[0], sleep=sleep) == "READY"


def test_shipped_backend_and_vptx_intelligence_modes_match():
    root = WORKFLOW_PATH.parents[2]
    def mode(unit):
        match = re.search(r"^Environment=ALGO_MARKET_INTELLIGENCE_MODE=(\w+)$",
                          (root / "deploy" / unit).read_text(), re.M)
        return match.group(1) if match else "off"
    assert mode("algo-trading.service") == mode("algo-vptx.service") == "enforce"
