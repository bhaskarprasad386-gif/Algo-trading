#!/usr/bin/env python3
"""Read-only deployed positioning process/cgroup checks; no broker or feed calls."""
import json
from pathlib import Path
import subprocess

UNITS = ("algo-positioning.service", "algo-trading.service", "algo-vptx.service")
PROPERTIES = ("ActiveState", "MainPID", "ControlGroup", "PrivateNetwork",
              "RestrictAddressFamilies", "NoNewPrivileges", "MemoryAccounting",
              "CPUAccounting", "NRestarts")
ROOT = Path("/sys/fs/cgroup")
RESULT = Path("/run/algo-positioning/result.json")
MAX_RESULT_BYTES = 64 * 1024


def bounded_read(path, limit=4096):
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("read limit exceeded")
    return data.decode()


def service(unit):
    result = subprocess.run(["systemctl", "show", unit, "--no-pager",
                             *(f"--property={p}" for p in PROPERTIES)],
                            capture_output=True, text=True, timeout=3, check=True)
    values = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    pid = int(values["MainPID"])
    if pid <= 0:
        raise ValueError("service not running")
    membership = [line[3:] for line in bounded_read(Path(f"/proc/{pid}/cgroup")).splitlines()
                  if line.startswith("0::")]
    if membership != [values["ControlGroup"]] or not membership[0].startswith("/"):
        raise ValueError("cgroup membership not confirmed")
    path = (ROOT / membership[0].lstrip("/")).resolve()
    if not path.is_relative_to(ROOT) or path == ROOT:
        raise ValueError("invalid cgroup")
    values["MainPID"] = pid
    if unit == UNITS[0]:
        for filename in ("cpu.max", "memory.max", "memory.current", "cpu.stat", "memory.events"):
            values[filename] = bounded_read(path / filename).strip()
    return values


def checks(services, result):
    s, feed, vptx = (services[u] for u in UNITS)
    quota, period = map(int, s["cpu.max"].split())
    memory_limit = int(s["memory.max"])
    pids = [x["MainPID"] for x in (s, feed, vptx)]
    groups = [x["ControlGroup"] for x in (s, feed, vptx)]
    return {
        "services_active": all(x["ActiveState"] == "active" for x in (s, feed, vptx)),
        "isolated_pids": len(set(pids)) == 3 and min(pids) > 0,
        "isolated_cgroups": len(set(groups)) == 3 and all(
            not a.startswith(b.rstrip("/") + "/") for a in groups for b in groups if a != b),
        "cpu_cap_at_most_15_percent": 0 < quota <= period * .15,
        "memory_cap_at_most_64_mib": 0 < memory_limit <= 64 * 1024 * 1024,
        "memory_within_cap": 0 < int(s["memory.current"]) <= memory_limit,
        "accounting_enabled": s["MemoryAccounting"] == s["CPUAccounting"] == "yes",
        "network_isolated": s["PrivateNetwork"] == "yes" and s["RestrictAddressFamilies"].split() == ["AF_UNIX"],
        "no_new_privileges": s["NoNewPrivileges"] == "yes",
        "scanner_only": (result.get("strategy") == "POSITIONING" and
                         result.get("scanner_only") is True and
                         result.get("order_routing_enabled") is False and
                         result.get("owns_broker_websocket") is False and
                         result.get("time_freshness_gate") is False),
        "result_available": result.get("input_status") == "TRACKING" and
            {r.get("underlying") for r in result.get("symbols", [])} == {"NIFTY", "BANKNIFTY"} and
            all(r.get("status") == "CALCULATED" for r in result["symbols"]),
    }


def main():
    try:
        services = {unit: service(unit) for unit in UNITS}
        result = json.loads(bounded_read(RESULT, MAX_RESULT_BYTES))
        evidence = checks(services, result)
        report = {"checks": evidence, "passed": all(evidence.values()),
                  "services": services, "performance": result.get("performance"),
                  "market_hours_feed_non_interference_verified": False,
                  "limitation": "Single read-only snapshot; requires before/after market-hours feed health comparison."}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        report = {"passed": False, "error_type": type(exc).__name__,
                  "market_hours_feed_non_interference_verified": False}
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
