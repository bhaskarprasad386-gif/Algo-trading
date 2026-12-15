#!/usr/bin/env python3
"""Read-only host verification for the isolated analytics systemd service.

Run as root for read-only inspection of another UID's /proc and systemd state.
Pass --producer-user to verify the market-data account's configured IPC group.
This script never starts, stops, reloads, or modifies system services,
users, groups, cgroups, firewall rules, or files.
"""
from __future__ import annotations

import argparse
import grp
import os
from pathlib import Path
import pwd
import socket
import stat
import struct
import subprocess
import sys


def _systemd_properties(unit: str) -> dict[str, str]:
    names = (
        "MainPID", "User", "Group", "ControlGroup", "PrivateNetwork",
        "RestrictAddressFamilies", "ProtectSystem", "ProtectHome",
        "NoNewPrivileges", "ProtectControlGroups", "ProtectProc",
        "ProcSubset", "RuntimeDirectory", "RuntimeDirectoryMode", "PrivateTmp", "PrivateDevices",
        "ProtectKernelTunables", "ProtectKernelModules", "RestrictSUIDSGID",
        "RestrictNamespaces", "LockPersonality", "CPUAccounting",
        "MemoryAccounting", "CapabilityBoundingSet", "AmbientCapabilities",
    )
    result = subprocess.run(
        ["systemctl", "show", unit, *(f"--property={name}" for name in names)],
        check=False, capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "systemctl show failed")
    properties = {}
    for line in result.stdout.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            properties[key] = value
    return properties


def _cgroup_path(pid: int) -> Path:
    for line in Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii").splitlines():
        if line.startswith("0::"):
            relative = line.split("::", 1)[1].lstrip("/")
            return Path("/sys/fs/cgroup") / relative
    raise RuntimeError("process has no unified cgroup-v2 membership")


def _unified_cgroup(pid: int) -> str:
    lines = Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii").splitlines()
    memberships = [line[3:] for line in lines if line.startswith("0::")]
    if len(memberships) != 1:
        raise RuntimeError(f"process {pid} has no unique unified cgroup-v2 membership")
    return memberships[0]


def _environment_value(pid: int, key: str) -> str | None:
    prefix = key.encode("utf-8") + b"="
    for item in Path(f"/proc/{pid}/environ").read_bytes().split(bytes([0])):
        if item.startswith(prefix):
            return item[len(prefix):].decode("utf-8", errors="replace")
    return None


def _status_value(pid: int, key: str) -> str:
    for line in Path(f"/proc/{pid}/status").read_text(encoding="ascii").splitlines():
        if line.startswith(f"{key}:"):
            return line.split(":", 1)[1].strip()
    raise RuntimeError(f"/proc status is missing {key}")


def _id_quartet_matches(pid: int, key: str, expected_id: int) -> bool:
    """Require real/effective/saved/filesystem UID or GID to match one identity."""
    fields = _status_value(pid, key).split()
    return len(fields) == 4 and all(int(value) == expected_id for value in fields)


def _peer_credentials_match(
    raw: bytes, expected_pid: int, expected_uid: int, expected_gid: int
) -> tuple[bool, str]:
    """Validate all kernel-reported SO_PEERCRED fields without exposing payload data."""
    if len(raw) != struct.calcsize("3i"):
        return False, f"unexpected SO_PEERCRED length={len(raw)}"
    peer_pid, peer_uid, peer_gid = struct.unpack("3i", raw)
    valid = (peer_pid, peer_uid, peer_gid) == (expected_pid, expected_uid, expected_gid)
    detail = (
        f"peer pid/uid/gid={peer_pid}/{peer_uid}/{peer_gid}; "
        f"expected={expected_pid}/{expected_uid}/{expected_gid}"
    )
    return valid, detail


def _forbidden_environment_names(raw: bytes) -> tuple[str, ...]:
    """Return forbidden environment variable names without exposing values."""
    forbidden_markers = (
        "DATABASE", "SQLALCHEMY", "SECRET", "PASSWORD", "TOKEN",
        "API_KEY", "PRIVATE_KEY", "CREDENTIAL", "AUTHORIZATION", "REDIS", "CACHE",
    )
    forbidden_prefixes = ("PG", "POSTGRES_", "MYSQL_")
    forbidden_suffixes = ("_DB", "_DB_URL", "_DATABASE_URL", "_SQL_URL")
    found: set[str] = set()
    for item in raw.split(bytes([0])):
        if not item or b"=" not in item:
            continue
        key = item.split(b"=", 1)[0].decode("utf-8", errors="replace")
        normalized = key.upper()
        if (
            any(marker in normalized for marker in forbidden_markers)
            or normalized.startswith(forbidden_prefixes)
            or normalized.endswith(forbidden_suffixes)
        ):
            found.add(key)
    return tuple(sorted(found))


def _forbidden_environment_keys(pid: int) -> tuple[str, ...]:
    """Inspect a process environment, returning names only, never values."""
    return _forbidden_environment_names(Path(f"/proc/{pid}/environ").read_bytes())


def _ipc_directory_permissions(socket_path: Path, service_uid: int, ipc_gid: int) -> tuple[bool, str]:
    """Require a service-owned, non-group-writable runtime directory."""
    try:
        info = os.lstat(socket_path.parent)
    except OSError as exc:
        return False, str(exc)
    mode = stat.S_IMODE(info.st_mode)
    valid = (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == service_uid
        and info.st_gid == ipc_gid
        and mode == 0o750
    )
    detail = f"uid={info.st_uid} gid={info.st_gid} mode={oct(mode)} expected uid={service_uid} gid={ipc_gid} mode=0o750"
    return valid, detail


def _live_model_configuration_checks(service_env, producer_env, *, service_uid, socket_path, worker_cgroup):
    """Return booleans only; never log arbitrary environment values."""
    def enabled(value):
        return isinstance(value, str) and value.strip().lower() in {"true", "yes", "1"}

    def bounded_int(value, low, high):
        try:
            parsed = int(value)
        except (ValueError, TypeError):
            return False
        return low <= parsed <= high

    def watchdog(value):
        try:
            return 3 <= float(value) <= 10
        except (ValueError, TypeError):
            return False

    return {
        "dedicated model handler": service_env.get("ANALYTICS_HANDLER") == "app.analytics.model_iv_worker:run_model_iv",
        "authenticated result delivery enabled": enabled(service_env.get("ANALYTICS_RESULT_DELIVERY_ENABLED")),
        "worker cgroup required": enabled(service_env.get("ANALYTICS_REQUIRE_CGROUP", "true")),
        "worker cgroup path matches observed leaf": service_env.get("ANALYTICS_CGROUP_PATH") == str(worker_cgroup),
        "service socket path matches observed socket": service_env.get("ANALYTICS_SOCKET_PATH") == str(socket_path),
        "producer model lane enabled": enabled(producer_env.get("IV_MODEL_IV_ENABLED", "true")),
        "producer pins dedicated service UID": producer_env.get("IV_MODEL_IV_SERVER_UID") == str(service_uid) and service_uid > 0,
        "producer socket path matches observed socket": producer_env.get("IV_MODEL_IV_SOCKET_PATH", "/run/algo-analytics/ingress.sock") == str(socket_path),
        "session-scale finite worker CPU budget": bounded_int(service_env.get("ANALYTICS_CPU_TIME_LIMIT_SECONDS", "900"), 300, 1800),
        "bounded model job watchdog": watchdog(service_env.get("ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS", "5")),
    }


def _worker_cpu_limit_matches(raw, expected):
    """Check actual Linux RLIMIT_CPU, not just the configured environment."""
    for line in raw.splitlines():
        if line.startswith("Max cpu time"):
            fields = line[len("Max cpu time"):].split()
            # The kernel may show a hard limit one second above the soft limit.
            return (len(fields) == 3 and fields[0].isdigit() and fields[1].isdigit()
                    and fields[2] == "seconds" and int(fields[0]) == expected
                    and expected <= int(fields[1]) <= expected + 1)
    return False


def verify(args: argparse.Namespace) -> int:
    failures = 0

    def check(name: str, condition: bool, detail: str = "") -> None:
        nonlocal failures
        print(f"{'PASS' if condition else 'FAIL'} {name}" + (f": {detail}" if detail else ""))
        if not condition:
            failures += 1

    if os.geteuid() != 0:
        raise PermissionError("run this read-only verifier as root to inspect systemd and process identities")

    props = _systemd_properties(args.service)
    pid = int(props.get("MainPID", "0") or "0")
    check("service active with main PID", pid > 0, f"MainPID={pid}")
    if pid <= 0:
        return 1

    service_account = pwd.getpwnam(args.service_user)
    ipc_group = grp.getgrnam(args.ipc_group)
    producer_account = None
    producer_props: dict[str, str] = {}
    producer_pid = 0
    producer_control_group = ""
    producer_cgroup = ""
    if args.mode == "production":
        producer_account = pwd.getpwnam(args.producer_user)
        producer_props = _systemd_properties(args.producer_service)
        producer_pid = int(producer_props.get("MainPID", "0") or "0")
        producer_control_group = producer_props.get("ControlGroup", "")
        check("market-data producer service active with main PID", producer_pid > 0, f"MainPID={producer_pid}")
        if producer_pid <= 0:
            return 1
        producer_cgroup = _unified_cgroup(producer_pid)
        check("market-data producer PID belongs to its systemd cgroup",
              bool(producer_control_group) and producer_cgroup == producer_control_group,
              f"proc={producer_cgroup}; systemd={producer_control_group}")
        check("market-data producer process UID matches configured producer identity",
              _id_quartet_matches(producer_pid, "Uid", producer_account.pw_uid),
              f"expected UID={producer_account.pw_uid}")
    check("dedicated unprivileged service UID", props.get("User") == args.service_user and service_account.pw_uid != 0)
    check("dedicated IPC primary group", props.get("Group") == args.ipc_group)
    check(
        "service real/effective/saved/filesystem UIDs match analytics identity",
        _id_quartet_matches(pid, "Uid", service_account.pw_uid),
        f"expected UID={service_account.pw_uid}",
    )
    check(
        "service real/effective/saved/filesystem GIDs match IPC primary group",
        _id_quartet_matches(pid, "Gid", ipc_group.gr_gid),
        f"expected GID={ipc_group.gr_gid}",
    )

    expected_properties = {
        "PrivateNetwork": "yes",
        "RestrictAddressFamilies": "AF_UNIX",
        "ProtectSystem": "strict",
        "ProtectHome": "yes",
        "NoNewPrivileges": "yes",
        # cgroup writes are deliberately enabled only inside this delegated
        # service subtree so the supervisor can place its child in a worker leaf.
        "ProtectControlGroups": "no",
        "ProtectProc": "default",
        "ProcSubset": "pid",
        "RuntimeDirectoryMode": "0750",
        "PrivateTmp": "yes",
        "PrivateDevices": "yes",
        "ProtectKernelTunables": "yes",
        "ProtectKernelModules": "yes",
        "RestrictSUIDSGID": "yes",
        "RestrictNamespaces": "yes",
        "LockPersonality": "yes",
        "CPUAccounting": "yes",
        "MemoryAccounting": "yes",
        "CapabilityBoundingSet": "",
        "AmbientCapabilities": "",
    }
    for key, expected in expected_properties.items():
        check(f"systemd {key}", props.get(key, "").lower() == expected.lower(), props.get(key, "<unset>"))

    service_netns = os.stat(f"/proc/{pid}/ns/net").st_ino
    host_netns = os.stat("/proc/1/ns/net").st_ino
    check("private network namespace differs from host", service_netns != host_netns,
          f"service={service_netns}, host={host_netns}")

    no_new_privs = _status_value(pid, "NoNewPrivs")
    effective_caps = _status_value(pid, "CapEff")
    check("kernel no_new_privs", no_new_privs == "1", no_new_privs)
    check("no effective Linux capabilities", int(effective_caps, 16) == 0, effective_caps)

    service_forbidden_env = _forbidden_environment_keys(pid)
    check(
        "service environment contains no database or credential variables",
        not service_forbidden_env,
        f"forbidden variable names={list(service_forbidden_env)}",
    )

    manager = _cgroup_path(pid)
    cg = manager.parent
    check("service process is in manager leaf", manager.name == "manager", str(manager))
    parent_procs = {int(v) for v in (cg / "cgroup.procs").read_text(encoding="ascii").split()}
    manager = cg / "manager"
    worker_cgroup = cg / "worker"
    manager_procs = {int(v) for v in (manager / "cgroup.procs").read_text(encoding="ascii").split()} if manager.is_dir() else set()
    check("delegated parent has no internal processes", not parent_procs, f"parent PIDs={sorted(parent_procs)}")
    check("service PID is in manager leaf", pid in manager_procs, f"manager PIDs={sorted(manager_procs)}")
    subtree_control = {v.lstrip("+") for v in (cg / "cgroup.subtree_control").read_text(encoding="ascii").split()}
    check("service delegated cpu and memory controllers", {"cpu", "memory"}.issubset(subtree_control), str(sorted(subtree_control)))
    check("dedicated worker cgroup leaf exists", worker_cgroup.is_dir(), str(worker_cgroup))
    if worker_cgroup.is_dir():
        worker_procs = {int(v) for v in (worker_cgroup / "cgroup.procs").read_text(encoding="ascii").split()}
        worker_pid = next(iter(worker_procs)) if len(worker_procs) == 1 else 0
        worker_ppid = int(_status_value(worker_pid, "PPid")) if worker_pid > 0 else -1
        check("exactly one analytics worker PID occupies worker leaf", len(worker_procs) == 1, f"worker PIDs={sorted(worker_procs)}")
        check("worker PID is a direct child of analytics service", worker_pid > 0 and worker_ppid == pid, f"worker PID={worker_pid}, PPid={worker_ppid}, service PID={pid}")
        if worker_pid > 0:
            worker_uid_fields = _status_value(worker_pid, "Uid").split()
            check(
                "worker real/effective/saved/filesystem UIDs match analytics identity",
                len(worker_uid_fields) == 4 and all(int(value) == service_account.pw_uid for value in worker_uid_fields),
                f"worker Uid={worker_uid_fields}; expected={service_account.pw_uid}",
            )
            check(
                "worker real/effective/saved/filesystem GIDs match IPC primary group",
                _id_quartet_matches(worker_pid, "Gid", ipc_group.gr_gid),
                f"expected GID={ipc_group.gr_gid}",
            )
            worker_no_new_privs = _status_value(worker_pid, "NoNewPrivs")
            worker_effective_caps = _status_value(worker_pid, "CapEff")
            check("worker kernel no_new_privs", worker_no_new_privs == "1", worker_no_new_privs)
            check("worker has no effective Linux capabilities", int(worker_effective_caps, 16) == 0, worker_effective_caps)
            worker_netns = os.stat(f"/proc/{worker_pid}/ns/net").st_ino
            check("worker shares analytics private network namespace", worker_netns == service_netns, f"worker={worker_netns}, service={service_netns}")
        worker_forbidden_env = _forbidden_environment_keys(worker_pid) if worker_pid > 0 else ("worker_pid_unavailable",)
        check(
            "worker environment contains no database or credential variables",
            not worker_forbidden_env,
            f"forbidden variable names={list(worker_forbidden_env)}",
        )
        quota, period = (worker_cgroup / "cpu.max").read_text(encoding="ascii").split()
        check("worker CPU quota matches configured budget", int(quota) == args.worker_cpu_quota_us and int(period) == args.worker_cpu_period_us, f"cpu.max={quota} {period}; expected={args.worker_cpu_quota_us} {args.worker_cpu_period_us}")
        memory = (worker_cgroup / "memory.max").read_text(encoding="ascii").strip()
        check("worker memory cap matches configured budget", memory == str(args.worker_memory_limit_bytes), f"memory.max={memory}; expected={args.worker_memory_limit_bytes}")

    cpu_quota, cpu_period = (cg / "cpu.max").read_text(encoding="ascii").split()
    cpu_quota_i, cpu_period_i = int(cpu_quota), int(cpu_period)
    check("analytics CPU quota at or below 50%", cpu_quota_i > 0 and cpu_period_i > 0 and cpu_quota_i * 2 <= cpu_period_i,
          f"cpu.max={cpu_quota_i} {cpu_period_i}")

    memory_max = (cg / "memory.max").read_text(encoding="ascii").strip()
    check("analytics memory hard cap is 512 MiB", memory_max == str(512 * 1024 * 1024), f"memory.max={memory_max}")

    tasks_max = (cg / "pids.max").read_text(encoding="ascii").strip()
    check("analytics task cap is at or below 16", tasks_max.isdigit() and int(tasks_max) <= 16, f"pids.max={tasks_max}")

    socket_path = Path(args.socket)
    directory_ok, directory_detail = _ipc_directory_permissions(
        socket_path, service_account.pw_uid, ipc_group.gr_gid
    )
    check("IPC runtime directory is service-owned 0750 and not group-writable",
          directory_ok, directory_detail)
    socket_info = os.lstat(socket_path)
    check("IPC path is a Unix socket", stat.S_ISSOCK(socket_info.st_mode), str(socket_path))
    check("IPC socket owned by analytics identity", socket_info.st_uid == service_account.pw_uid and socket_info.st_gid == ipc_group.gr_gid)
    check("IPC socket permissions are exactly 0660", stat.S_IMODE(socket_info.st_mode) == 0o660,
          oct(stat.S_IMODE(socket_info.st_mode)))
    configured_client_uid = _environment_value(pid, "ANALYTICS_ALLOWED_CLIENT_UID")
    configured_client_cgroup = _environment_value(pid, "ANALYTICS_ALLOWED_CLIENT_CGROUP")
    if args.mode == "production":
        assert producer_account is not None
        check("analytics ingress restricts producer UID to the configured service identity",
              configured_client_uid == str(producer_account.pw_uid),
              f"configured UID={configured_client_uid}; expected={producer_account.pw_uid}")
        check("analytics ingress restricts producer to exact systemd cgroup",
              bool(producer_control_group) and configured_client_cgroup == producer_control_group,
              f"configured cgroup={configured_client_cgroup}; expected={producer_control_group}")
    else:
        numeric_uid = configured_client_uid is not None and configured_client_uid.isdigit()
        check("prototype ingress has an explicit numeric peer UID",
              numeric_uid, "configured UID is present" if numeric_uid else "configured UID is absent or non-numeric")
        # Prototype mode deliberately does not treat the configured peer UID or
        # cgroup as proof of a production producer. It verifies only the service
        # boundary and labels the result as non-production evidence.
        print(
            "INFO prototype ingress binding is not production-certified: "
            f"configured UID={configured_client_uid}; "
            f"configured cgroup={'present' if configured_client_cgroup else 'absent'}"
        )

    if getattr(args, "live_model", False):
        if args.mode != "production":
            raise ValueError("--live-model requires production mode")
        service_keys = (
            "ANALYTICS_HANDLER", "ANALYTICS_RESULT_DELIVERY_ENABLED",
            "ANALYTICS_REQUIRE_CGROUP", "ANALYTICS_CGROUP_PATH",
            "ANALYTICS_SOCKET_PATH", "ANALYTICS_CPU_TIME_LIMIT_SECONDS",
            "ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS",
        )
        producer_keys = ("IV_MODEL_IV_ENABLED", "IV_MODEL_IV_SERVER_UID", "IV_MODEL_IV_SOCKET_PATH")
        # Read only the allowlisted values from the running processes.
        # Missing process environment is not silently certified from a template.
        service_env = {key: value for key in service_keys
                       if (value := _environment_value(pid, key)) is not None}
        producer_env = {key: value for key in producer_keys
                        if (value := _environment_value(producer_pid, key)) is not None}
        checks = _live_model_configuration_checks(
            service_env, producer_env, service_uid=service_account.pw_uid,
            socket_path=socket_path, worker_cgroup=worker_cgroup,
        )
        for name, condition in checks.items():
            check("Model IV " + name, condition)
        if checks["session-scale finite worker CPU budget"] and worker_cgroup.is_dir() and worker_pid > 0:
            expected_cpu = int(service_env.get("ANALYTICS_CPU_TIME_LIMIT_SECONDS", "900"))
            raw_limits = Path(f"/proc/{worker_pid}/limits").read_text(encoding="ascii")
            check("Model IV kernel CPU limit matches finite configured budget",
                  _worker_cpu_limit_matches(raw_limits, expected_cpu))
        else:
            check("Model IV kernel CPU limit matches finite configured budget", False)

    # Connect without sending a packet. Validate the complete kernel peer identity;
    # the service simply times out the empty connection and admits no job payload.
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        probe.settimeout(1.0)
        probe.connect(str(socket_path))
        peer = probe.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        peer_ok, peer_detail = _peer_credentials_match(
            peer, pid, service_account.pw_uid, ipc_group.gr_gid
        )
        check("AF_UNIX peer PID/UID/GID match analytics service identity", peer_ok, peer_detail)
    except OSError as exc:
        check("IPC connect and peer credential probe", False, str(exc))
    finally:
        probe.close()

    if args.mode == "prototype":
        print("\nCERTIFICATION STATUS: PROTOTYPE_ONLY_NOT_PRODUCTION_CERTIFIED")
    else:
        print("\nCERTIFICATION STATUS: PRODUCTION_CONNECTED_CHECKS")
    print(f"Host isolation checks: {'FAIL' if failures else 'PASS'} failures={failures}")
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", default="algo-analytics.service")
    parser.add_argument("--socket", default="/run/algo-analytics/ingress.sock")
    parser.add_argument("--service-user", default="algo-analytics")
    parser.add_argument("--ipc-group", default="algo-analytics-ipc")
    parser.add_argument(
        "--mode", choices=("prototype", "production"), default="production",
        help="prototype verifies service/worker isolation only; production also verifies the active producer identity and exact cgroup",
    )
    parser.add_argument("--producer-user", default="root")
    parser.add_argument("--producer-service", default="algo-trading.service")
    parser.add_argument("--worker-cpu-quota-us", type=int, default=50000)
    parser.add_argument("--worker-cpu-period-us", type=int, default=100000)
    parser.add_argument("--worker-memory-limit-bytes", type=int, default=512 * 1024 * 1024)
    parser.add_argument("--live-model", action="store_true", help="also verify the running dedicated Model IV configuration and worker RLIMIT_CPU")
    args = parser.parse_args()
    if args.live_model and args.mode != "production":
        parser.error("--live-model requires --mode production")
    try:
        return verify(args)
    except (OSError, KeyError, ValueError, RuntimeError) as exc:
        print(f"ERROR host verification could not complete: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
