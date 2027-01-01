"""Bounded deployment readiness gate for the durable recorder and market intelligence."""
import argparse
import json
from pathlib import Path
import subprocess
import time

MODES = {"off", "observe", "enforce"}
STATUS_URL = "http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/status"


def service_mode(service, timeout):
    pid = int(subprocess.check_output(
        ["systemctl", "show", service, "-p", "MainPID", "--value"],
        text=True, timeout=timeout).strip())
    if pid <= 0:
        raise ValueError("service has no main PID")
    prefix = b"ALGO_MARKET_INTELLIGENCE_MODE="
    value = next((entry[len(prefix):] for entry in
                  Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
                  if entry.startswith(prefix)), b"off").decode().strip().lower()
    if value not in MODES:
        raise ValueError("invalid configured intelligence mode")
    return value


def recorder_readiness(status):
    # ASGI liveness intentionally survives a fenced recorder. Deployment must
    # not publish the new runtime SHA unless mandatory durable admission works,
    # even when market intelligence is disabled or the market is closed.
    shared = status.get("shared_runner") or {}
    journal = shared.get("observation_journal") or {}
    recorder = journal.get("recorder") or {}
    if journal.get("enabled") is not True:
        return "DURABLE_JOURNAL_UNAVAILABLE"
    if recorder.get("failed") is True or recorder.get("error"):
        return "DURABLE_RECORDER_FENCED_" + str(recorder.get("startup_stage") or "UNKNOWN")[:40]
    if recorder.get("running") is not True or recorder.get("failed") is not False:
        return "WAITING_FOR_DURABLE_RECORDER"
    spool = recorder.get("spool") or {}
    if spool.get("failed") is not False:
        return "DURABLE_SPOOL_UNAVAILABLE"
    contract = shared.get("admission_contract") or {}
    if contract.get("dedicated_recorder_configured") is True and (
            recorder.get("process_isolated") is not True
            or recorder.get("enabled") is not True
            or recorder.get("startup_stage") != "READY"
            or recorder.get("ipc_worker_alive") is not True
            or recorder.get("ipc_deadline_watchdog_alive") is not True):
        return "WAITING_FOR_ISOLATED_RECORDER_READY"
    return "READY"


def readiness(status, mode):
    recorder_status = recorder_readiness(status)
    if recorder_status != "READY":
        return recorder_status
    if mode == "off":
        return "OFF"
    shared = status.get("shared_runner") or {}
    mi = shared.get("market_intelligence") or {}
    if mi.get("mode") != mode:
        return "MODE_MISMATCH"
    if mi.get("fenced") is True or mi.get("error"):
        return "LANE_FENCED_OR_FAILED"
    if mi.get("mailbox_error"):
        return "MAILBOX_ERROR"
    closed_idle_ok = (
        status.get("market_open") is False
        and status.get("runner_status") in ("WAITING_FOR_OPTION_BOOTSTRAP", "STARTING_IV_RUNTIME", "RUNNING")
    )
    if ((status.get("runner_status") != "RUNNING" and not closed_idle_ok)
            or (status.get("runner_health") or {}).get("degraded") is not False
            or mi.get("enabled") is not True or mi.get("worker_alive") is not True
            or mi.get("fenced") is not False
            or (mi.get("primary_ready") is not True and not closed_idle_ok)
            or not mi.get("instance")
            or type(mi.get("roster_revision")) is not int):
        return "WAITING_FOR_INTELLIGENCE_WORKER"
    # No current-session frame is required before the market opens.
    return "READY"


def wait_ready(get_mode, get_status, *, timeout=120, now=time.monotonic, sleep=time.sleep):
    deadline = now() + timeout
    reason = "NOT_CHECKED"
    while now() < deadline:
        try:
            mode = get_mode("algo-trading.service", min(3, deadline - now()))
            if mode != "off" and get_mode("algo-vptx.service", min(3, max(.001, deadline - now()))) != mode:
                reason = "VPTX_MODE_MISMATCH"
            elif now() < deadline:
                reason = readiness(get_status(min(5, deadline - now())), mode)
                if reason in ("READY", "OFF") and now() <= deadline:
                    return reason
        except (OSError, ValueError, subprocess.SubprocessError, TypeError, AttributeError):
            reason = "STATUS_OR_PROCESS_UNAVAILABLE"
        if now() < deadline:
            sleep(min(2, deadline - now()))
    raise RuntimeError(reason)


def get_status(timeout):
    # A wall-clock subprocess deadline also bounds a trickling HTTP body.
    return json.loads(subprocess.check_output(
        ["curl", "-fsS", "--max-time", str(timeout), STATUS_URL],
        timeout=timeout))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    try:
        result = wait_ready(service_mode, get_status, timeout=args.timeout)
        print("DURABLE_RECORDER_READINESS=READY")
        print("MARKET_INTELLIGENCE_READINESS=" + result)
    except RuntimeError as exc:
        raise SystemExit("MARKET_INTELLIGENCE_READINESS_FAILED=" + str(exc))
