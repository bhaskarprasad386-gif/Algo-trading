#!/usr/bin/env python3
"""Reconcile the explicitly provisioned Model IV service at backend deployment.

No broker credentials are read or copied. No users are created, no service
sandbox/cgroup policy is relaxed, and unprovisioned/disabled Model IV stays off.
"""
from pathlib import Path
import os
import grp
import pwd
import re
import stat
import subprocess
import tempfile
import time
import sys

CONFIG_DIR = Path("/etc/algo-analytics")
BACKEND_ENV = CONFIG_DIR / "backend-model-iv.env"
ANALYTICS_ENV = CONFIG_DIR / "model-iv-live.env"
BACKEND_UNIT = "algo-trading.service"
ANALYTICS_UNIT = "algo-analytics.service"
CGROUP = "/system.slice/algo-trading.service"
SOCKET = Path("/run/algo-analytics/ingress.sock")


def show(unit, property_name):
    return subprocess.check_output(
        ["systemctl", "show", unit, "-p", property_name, "--value"],
        text=True, timeout=15,
    ).strip()


def systemctl(*args):
    subprocess.run(["systemctl", *args], check=True, timeout=60)


def read_config(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
        raise RuntimeError(f"unsafe Model IV configuration ownership/mode: {path.name}")
    lines = path.read_text().splitlines()
    values = {}
    for line in lines:
        if not line.strip() or line.lstrip().startswith(("#", ";")):
            continue
        match = re.fullmatch(r"([A-Z][A-Z0-9_]*)=(.*)", line)
        if not match or match[1] in values:
            raise RuntimeError(f"unsupported/duplicate environment assignment in {path.name}")
        values[match[1]] = match[2]
    return info, lines, values


def replace_values(path, expected, changes):
    info, lines, values = read_config(path)
    if values != expected:
        raise RuntimeError(f"configuration changed during preflight: {path.name}")
    if all(values.get(key) == value for key, value in changes.items()):
        return False
    remaining = dict(changes)
    output = []
    for line in lines:
        key = line.split("=", 1)[0]
        if key in remaining:
            output.append(f"{key}={remaining.pop(key)}")
        else:
            output.append(line)
    output.extend(f"{key}={value}" for key, value in remaining.items())
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            os.fchown(stream.fileno(), info.st_uid, info.st_gid)
            os.fchmod(stream.fileno(), stat.S_IMODE(info.st_mode))
            stream.write("\n".join(output) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        # Only replace the same securely inspected file.
        latest = path.lstat()
        if (latest.st_dev, latest.st_ino, latest.st_mtime_ns) != (
                info.st_dev, info.st_ino, info.st_mtime_ns):
            raise RuntimeError(f"configuration changed during write: {path.name}")
        os.replace(tmp, path)
        dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return True


def require_last_environment_file(unit, path):
    raw = show(unit, "EnvironmentFiles")
    files = re.findall(r"(/[^\s]+) \(ignore_errors=(?:yes|no)\)", raw)
    if not files or files[-1] != str(path):
        raise RuntimeError(f"{unit} does not end with the provisioned Model IV environment file")


def running_environment(unit):
    pid = int(show(unit, "MainPID"))
    if pid <= 0 or show(unit, "ActiveState") != "active":
        raise RuntimeError(f"{unit} has no active process")
    # Only retain Model IV keys. Never print process env.
    allowed = (b"IV_MODEL_IV_", b"ANALYTICS_")
    values = {}
    for part in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0"):
        key, equal, value = part.partition(b"=")
        if equal and key.startswith(allowed):
            values[key.decode()] = value.decode()
    return values, pid


def effective_uid(pid):
    return int(next(line.split()[2] for line in
                    Path(f"/proc/{pid}/status").read_text().splitlines() if line.startswith("Uid:")))


def reconcile():
    if not BACKEND_ENV.exists() and not BACKEND_ENV.is_symlink():
        print("MODEL_IV_NOT_PROVISIONED: no changes")
        return
    _, _, backend = read_config(BACKEND_ENV)
    if backend.get("IV_MODEL_IV_ENABLED", "").lower() not in {"true", "1", "yes", "on"}:
        print("MODEL_IV_NOT_EXPLICITLY_ENABLED: no changes")
        return
    _, _, analytics = read_config(ANALYTICS_ENV)
    require_last_environment_file(BACKEND_UNIT, BACKEND_ENV)
    require_last_environment_file(ANALYTICS_UNIT, ANALYTICS_ENV)
    if show(ANALYTICS_UNIT, "User") != "algo-analytics":
        raise RuntimeError("analytics service must use the dedicated account")
    server_uid = pwd.getpwnam("algo-analytics").pw_uid
    client_user = show(BACKEND_UNIT, "User") or "root"
    client_uid = pwd.getpwnam(client_user).pw_uid if not client_user.isdecimal() else int(client_user)
    if server_uid == 0 or server_uid == client_uid:
        raise RuntimeError("analytics and backend must have distinct service UIDs")
    if show(BACKEND_UNIT, "Slice") != "system.slice":
        raise RuntimeError("unexpected backend slice: cannot verify exact producer cgroup")
    live_group = show(BACKEND_UNIT, "ControlGroup")
    if live_group and live_group != CGROUP:
        raise RuntimeError("backend cgroup does not match the authorized producer")
    if show(ANALYTICS_UNIT, "Group") != "algo-analytics-ipc":
        raise RuntimeError("unexpected analytics IPC group")
    socket_gid = grp.getgrnam("algo-analytics-ipc").gr_gid
    # Never change identity, unit hardening, cgroup restrictions, or quotas.
    # Root producer is permitted ONLY from the exact backend service cgroup.
    backend_changes = {
        "IV_MODEL_IV_SERVER_UID": str(server_uid),
        "IV_MODEL_IV_SOCKET_PATH": str(SOCKET),
    }
    analytics_changes = {
        "ANALYTICS_ALLOWED_CLIENT_UID": str(client_uid),
        "ANALYTICS_ALLOWED_CLIENT_CGROUP": CGROUP,
        "ANALYTICS_SOCKET_PATH": str(SOCKET),
        "ANALYTICS_HANDLER": "app.analytics.model_iv_worker:run_model_iv",
        "ANALYTICS_RESULT_DELIVERY_ENABLED": "true",
        "ANALYTICS_SOCKET_MODE": "660",
    }
    replace_values(ANALYTICS_ENV, analytics, analytics_changes)
    replace_values(BACKEND_ENV, backend, backend_changes)
    systemctl("enable", ANALYTICS_UNIT)
    systemctl("restart", ANALYTICS_UNIT)
    for _ in range(20):
        try:
            env, pid = running_environment(ANALYTICS_UNIT)
            info = SOCKET.lstat()
            if (effective_uid(pid) == server_uid and stat.S_ISSOCK(info.st_mode)
                    and info.st_uid == server_uid and info.st_gid == socket_gid
                    and stat.S_IMODE(info.st_mode) == 0o660
                    and all(env.get(key) == value for key, value in analytics_changes.items())):
                print(f"MODEL_IV_IPC_READY server_uid={server_uid} client_uid={client_uid}")
                return
        except (FileNotFoundError, RuntimeError, ValueError, StopIteration):
            pass
        time.sleep(.5)
    raise RuntimeError("Model IV service did not prove its configured IPC identity")


def verify_backend():
    if not BACKEND_ENV.exists() and not BACKEND_ENV.is_symlink():
        return
    _, _, backend = read_config(BACKEND_ENV)
    if backend.get("IV_MODEL_IV_ENABLED", "").lower() not in {"true", "1", "yes", "on"}:
        return
    server_uid = pwd.getpwnam("algo-analytics").pw_uid
    env, pid = running_environment(BACKEND_UNIT)
    info = SOCKET.lstat()
    if (env.get("IV_MODEL_IV_SERVER_UID") != str(server_uid)
            or env.get("IV_MODEL_IV_SOCKET_PATH") != str(SOCKET)
            or env.get("IV_MODEL_IV_ENABLED", "").lower() not in {"true", "1", "yes", "on"}
            or server_uid == 0 or not stat.S_ISSOCK(info.st_mode) or info.st_uid != server_uid
            or show(ANALYTICS_UNIT, "ActiveState") != "active"
            or show(BACKEND_UNIT, "ControlGroup") != CGROUP
            or not any(line.split(":", 2)[-1] == CGROUP
                       for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines())):
        raise RuntimeError("backend did not load the verified Model IV IPC configuration")
    print("MODEL_IV_BACKEND_IPC_IDENTITY_READY (calculation completion checked separately)")


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--verify-backend"]:
            verify_backend()
        elif not sys.argv[1:]:
            reconcile()
        else:
            raise RuntimeError("unsupported command arguments")
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        # Do not print command output, configuration contents or credentials.
        detail = str(exc)[:200] if type(exc) is RuntimeError else "see service configuration and journal"
        print(f"MODEL_IV_RECONCILE_FAILED: {type(exc).__name__}: {detail}")
        raise SystemExit(1)
