"""Read-only candidate preflight; never install, enable, start or restart units.

Run as root on the target host with a candidate repository checkout. This
checks prerequisites, not actual sandbox/cgroup enforcement or live cutover.
Only named feature-flag states are reported; never print process environments.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

FLAGS = ("EARLY_IMPULSE_HISTORY_SHADOW", "EARLY_IMPULSE_HISTORY_SERVICE")
UNITS = ("algo-impulse-history.socket", "algo-impulse-history@.service",
         "algo-impulsehistory.slice")
REQUIRED_CONTROLLERS = {"cpu", "memory", "pids"}


def flag_states(raw):
    states = {}
    for flag in FLAGS:
        prefix = flag.encode() + b"="
        values = [item[len(prefix):] for item in raw.split(b"\0")
                  if item.startswith(prefix)]
        states[flag] = ("OFF" if not values or values == [b"0"] or values == [b""]
                        else "ON" if values == [b"1"] else "INVALID")
    return states


def command(*args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=10,
                            check=False)
    if result.returncode:
        raise RuntimeError("read-only command failed")
    return result.stdout, result.stderr


def backend_status(unit):
    out, _ = command("systemctl", "show", "--no-pager",
                     "--property=LoadState,ActiveState,MainPID,ControlGroup", unit)
    values = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    if values.get("LoadState") != "loaded" or values.get("ActiveState") != "active":
        raise RuntimeError("backend not active")
    pid = int(values["MainPID"])
    if pid <= 1 or not values.get("ControlGroup", "").startswith("/"):
        raise RuntimeError("backend process identity unavailable")
    return pid, values["ControlGroup"]


def process_identity(pid):
    proc = Path("/proc") / str(pid)
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    status = (proc / "status").read_text().splitlines()
    uid = next(line.split()[1:5] for line in status if line.startswith("Uid:"))
    if len(uid) != 4:
        raise RuntimeError("process UID unavailable")
    return fields[19], int(uid[1])


def inactive_shadow():
    out, _ = command("systemctl", "list-units", "--all", "--plain",
                     "--no-legend", "--no-pager", "algo-impulse-history*",
                     "algo-impulsehistory.slice")
    for line in out.splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[2] != "inactive":
            return False
    return not os.path.lexists("/run/algo-impulse-history.sock")


def run(repo, backend_unit):
    checks = {}
    def check(name, action):
        try:
            passed = action() is True
            checks[name] = "PASS" if passed else "FAIL"
        except (OSError, ValueError, KeyError, IndexError, StopIteration,
                RuntimeError, subprocess.SubprocessError):
            checks[name] = "UNAVAILABLE"

    check("root_inspection", lambda: os.geteuid() == 0)
    def systemd_version():
        out, _ = command("systemd-analyze", "--version")
        match = re.match(r"systemd (\d+)\b", out)
        return bool(match and int(match[1]) >= 255)
    check("systemd_version_255_or_newer", systemd_version)
    check("cgroup_v2_controllers_available", lambda:
          REQUIRED_CONTROLLERS <= set(Path("/sys/fs/cgroup/cgroup.controllers").read_text().split()))
    check("candidate_unit_files", lambda: all((repo / "deploy" / name).is_file()
                                              for name in UNITS))
    check("configured_python_and_module_present", lambda:
          os.access("/opt/Algo-Trading/.venv/bin/python", os.X_OK)
          and Path("/opt/Algo-Trading/backend/app/scanner/early_impulse_history_service.py").is_file())
    def verify_units():
        out, err = command("systemd-analyze", "verify", "--man=no",
                           *(str(repo / "deploy" / name) for name in UNITS))
        return not (out.strip() or err.strip())
    check("candidate_units_offline_verify", verify_units)
    check("shadow_inactive_and_socket_absent", inactive_shadow)

    states = {}
    def inspect_backend():
        pid, group = backend_status(backend_unit)
        identity = process_identity(pid)
        if identity[1] != 0:
            return False
        raw = (Path("/proc") / str(pid) / "environ").read_bytes()
        observed = flag_states(raw)
        del raw
        if backend_status(backend_unit) != (pid, group) or process_identity(pid) != identity:
            return False
        states.update(observed)
        return True
    check("stable_root_backend_identity", inspect_backend)
    check("shadow_flags_off", lambda: len(states) == len(FLAGS)
          and all(value == "OFF" for value in states.values()))
    result = "PASS" if all(value == "PASS" for value in checks.values()) else "BLOCKED"
    return {"scope": "READ_ONLY_TARGET_PREREQUISITES", "status": result,
            "checks": checks, "shadow_flags": states,
            "live_orders_runtime": "NOT_TESTED",
            "live_cgroup_enforcement": "NOT_TESTED",
            "live_cutover": "NOT_AUTHORIZED",
            "service_activation_performed": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--backend-unit", default="algo-trading.service")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_.@-]+\.service", args.backend_unit) or args.backend_unit.startswith("-"):
        parser.error("invalid backend service name")
    result = run(args.repo.resolve(), args.backend_unit)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
