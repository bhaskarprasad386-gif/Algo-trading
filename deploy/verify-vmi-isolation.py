"""Read-only VPS acceptance probe; VMI failure must not restart the feed."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import urllib.request


def props(service):
    output = subprocess.check_output([
        "systemctl", "show", service, "-p", "MainPID", "-p", "ControlGroup",
        "-p", "ActiveState", "-p", "CPUQuotaPerSecUSec", "-p", "MemoryMax",
        "-p", "DynamicUser", "-p", "ExecMainStartTimestampMonotonic",
    ], text=True, timeout=3)
    return dict(line.split("=", 1) for line in output.splitlines() if "=" in line)


def main():
    feed = props("algo-trading.service")
    vmi = props("algo-vmi.service")
    if feed["ActiveState"] != "active" or vmi["ActiveState"] != "active":
        raise RuntimeError("service not active")
    if (feed["MainPID"] == vmi["MainPID"] or vmi["MainPID"] == "0"
            or not vmi["ControlGroup"] or feed["ControlGroup"] == vmi["ControlGroup"]
            or vmi["DynamicUser"] != "yes" or vmi["CPUQuotaPerSecUSec"] != "250ms"
            or int(vmi["MemoryMax"]) != 512 * 1024 * 1024):
        raise RuntimeError("effective isolation properties mismatch")
    # Hard evidence that this process has no recorder/database handles.
    for fd in Path("/proc", vmi["MainPID"], "fd").iterdir():
        try:
            target = str(fd.readlink())
        except FileNotFoundError:
            continue
        if "shared_index_observations" in target or "algo_trading.db" in target:
            raise RuntimeError("VMI holds live recorder/database handle")
    with urllib.request.urlopen("http://127.0.0.1:8000/api/v1/vmi/status", timeout=4) as r:
        status = json.load(r)
    if (not status.get("isolated_service") or status.get("recorder_database_access") is not False
            or status.get("ai_scanner_influence_enabled") is not False
            or status.get("auto_trading_enabled") is not False
            or status.get("auto_shadow_mode") is not True):
        raise RuntimeError("VMI isolation/safety status not verified")
    if status.get("enabled") and status.get("auto_enabled"):
        if not status.get("worker_running") or not status.get("scheduler_running"):
            raise RuntimeError("VMI scheduler/worker not running")
    after = props("algo-trading.service")
    if (after["MainPID"], after["ExecMainStartTimestampMonotonic"]) != (
            feed["MainPID"], feed["ExecMainStartTimestampMonotonic"]):
        raise RuntimeError("feed process identity changed during probe")
    print(json.dumps({"isolation": "PASS", "vmi_pid": vmi["MainPID"],
                      "feed_pid": feed["MainPID"],
                      "provider_key_configured": status.get("provider_key_configured"),
                      "completed_auto_ai": status.get("completed_auto_ai"),
                      "scheduler_skip_reason": status.get("scheduler_skip_reason")}))
    # Process isolation is not a proof of AI success or of <=500ms live latency.


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("VMI_ISOLATION_NOT_VERIFIED:" + type(exc).__name__)
        raise SystemExit(1)
