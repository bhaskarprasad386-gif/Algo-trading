"""Passive fixed-allowlist resource evidence helpers. No production activation."""
import math
import os
import re
import subprocess
import time
from pathlib import Path

SERVICE = "algo-trading.service"

def obj(value):
    return value if isinstance(value, dict) else {}

def count(value):
    return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

def number(value):
    if type(value) is int:
        return value if 0 <= value <= 2**63 - 1 else None
    return value if type(value) is float and math.isfinite(value) and value >= 0 else None

def enum(value, permitted):
    return value if isinstance(value, str) and value in permitted else None

# Fixed allowlist: never read process command lines, environments, broker
# payloads or arbitrary filesystem paths. Inactive shadow roles are explicit.
RESOURCE_UNITS = (
    "algo-trading.service", "algo-analytics.service", "algo-vptx.service",
    "algo-positioning.service", "algo-market-data.service",
    "algo-market-data-api.service", "algo-cpu-coordinator.service",
    "algo-diagnostics.service", "algo-frontend.service", "algo-background.slice",
    "algo-external-replay@replay-a.service", "algo-external-replay@replay-b.service",
)
RESOURCE_PROPS = ("Id", "LoadState", "ActiveState", "MainPID", "ControlGroup",
                  "ExecMainStartTimestampMonotonic", "NRestarts")
CPU_FIELDS = ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec")
MEM_FIELDS = ("anon", "file", "kernel", "slab", "shmem", "sock")
MEM_EVENTS = ("low", "high", "max", "oom", "oom_kill")
HOST_MEM = ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree")
RESOURCE_READ_LIMIT = 65_536


def bounded_text(path, limit=RESOURCE_READ_LIMIT):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("resource file exceeds bound")
    return raw.decode("ascii")


def unsigned(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        return count(int(value))
    return None


def parse_numeric_fields(raw, names):
    fields = {}
    for line in raw.splitlines():
        parts = line.split()
        if parts and parts[0] in names:
            key = parts[0]
            fields[key] = unsigned(parts[1]) if len(parts) == 2 and key not in fields else None
    return {key: fields.get(key) for key in names}


def parse_pressure(raw):
    results = {}
    for line in raw.splitlines():
        parts = line.split()
        if not parts or parts[0] not in ("some", "full"):
            continue
        kind = parts[0]
        if kind in results:
            raise ValueError("duplicate PSI row")
        fields = {}
        for part in parts[1:]:
            key, sep, value = part.partition("=")
            if not sep or key in fields:
                raise ValueError("invalid PSI row")
            fields[key] = value
        avg = float(fields.get("avg10", "nan"))
        total = unsigned(fields.get("total"))
        if not math.isfinite(avg) or not 0 <= avg <= 100 or total is None:
            raise ValueError("invalid PSI sample")
        results[kind] = {"avg10_pct": avg, "total_usec": total}
    if "some" not in results:
        raise ValueError("missing PSI row")
    return results


def read_optional(path, parser):
    try:
        return parser(bounded_text(path))
    except (OSError, ValueError, UnicodeError):
        return None


def read_limit(raw):
    value = raw.strip()
    if value == "max":
        return "max"
    parsed = unsigned(value)
    if parsed is None:
        raise ValueError("invalid cgroup limit")
    return parsed


def cpu_limit(raw):
    parts = raw.split()
    if len(parts) != 2:
        raise ValueError("invalid cpu.max")
    limit, period = read_limit(parts[0]), unsigned(parts[1])
    if not period or limit == 0:
        raise ValueError("invalid CPU quota")
    return {"quota_usec": limit, "period_usec": period}


def read_systemd_units():
    # One bounded call per interval, including unloaded optional services.
    result = subprocess.run(["systemctl", "show", "--no-pager", "--all",
                             *("--property=" + key for key in RESOURCE_PROPS), *RESOURCE_UNITS],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            timeout=4, check=False)
    if len(result.stdout) > RESOURCE_READ_LIMIT:
        raise ValueError("systemd response exceeds bound")
    rows = {}
    for block in result.stdout.decode("ascii").split("\n\n"):
        fields = {}
        for line in block.splitlines():
            key, sep, val = line.partition("=")
            if sep and key in RESOURCE_PROPS:
                if key in fields:
                    raise ValueError("duplicate systemd property")
                fields[key] = val
        unit = fields.get("Id")
        if unit in RESOURCE_UNITS:
            if unit in rows:
                raise ValueError("duplicate systemd unit")
            rows[unit] = fields
    return rows


def cgroup_path(root, raw, unit):
    # systemd ControlGroup is used only after strict confinement and exact
    # unit-name validation. No arbitrary proc or cgroup paths are emitted.
    if not isinstance(raw, str) or not raw.startswith("/") or len(raw) > 512:
        raise ValueError("invalid cgroup path")
    parts = raw[1:].split("/")
    if not parts or parts[-1] != unit or any(
            not re.fullmatch(r"[A-Za-z0-9_.@-]{1,160}", p) or p in (".", "..") for p in parts):
        raise ValueError("invalid cgroup path")
    resolved = (root / Path(*parts)).resolve(strict=True)
    if root not in resolved.parents or resolved.name != unit or not resolved.is_dir():
        raise ValueError("cgroup path escaped root")
    return resolved


def read_service_resources(unit, fields, root):
    fields = obj(fields)
    state = enum(fields.get("ActiveState"), {"active", "inactive", "failed", "activating", "deactivating", "reloading"})
    loaded = enum(fields.get("LoadState"), {"loaded", "not-found", "masked", "error", "bad-setting", "stub"})
    row = {"state": state, "load_state": loaded, "metrics": None, "identity": None}
    if state != "active" or loaded != "loaded":
        return row
    try:
        group = cgroup_path(root, fields.get("ControlGroup"), unit)
        before = group.stat().st_ino
        identity = {"inode": before}
        if unit.endswith(".service"):
            identity.update({
                "main_pid": unsigned(fields.get("MainPID")),
                "start_monotonic_us": unsigned(fields.get("ExecMainStartTimestampMonotonic")),
                "restarts": unsigned(fields.get("NRestarts")),
            })
        # These are cgroup totals; memory.stat categories can overlap
        # (shmem is included in file). Do not sum selected categories.
        data = {
            "cpu": read_optional(group / "cpu.stat", lambda raw: parse_numeric_fields(raw, CPU_FIELDS)),
            "cpu_max": read_optional(group / "cpu.max", cpu_limit),
            "memory": read_optional(group / "memory.stat", lambda raw: parse_numeric_fields(raw, MEM_FIELDS)),
            "memory_events": read_optional(group / "memory.events", lambda raw: parse_numeric_fields(raw, MEM_EVENTS)),
            **{key.replace(".", "_"): read_optional(group / key, read_limit)
               for key in ("memory.current", "memory.peak", "memory.high", "memory.max",
                           "memory.swap.current", "pids.current", "pids.max")},
            "pressure": {kind: read_optional(group / (kind + ".pressure"), parse_pressure)
                         for kind in ("cpu", "memory", "io")},
        }
        if before != group.stat().st_ino:
            raise ValueError("cgroup identity changed while sampling")
        row.update({"identity": identity, "metrics": data})
    except (OSError, ValueError, UnicodeError):
        pass
    return row


def read_host_resources(proc):
    def mem(raw):
        values = {}
        for line in raw.splitlines():
            words = line.split()
            if words and words[0].rstrip(":") in HOST_MEM:
                key = words[0].rstrip(":")
                parsed = unsigned(words[1]) if len(words) == 3 and words[2] == "kB" else None
                values[key] = parsed * 1024 if parsed is not None and key not in values else None
        return {key: values.get(key) for key in HOST_MEM}
    def cpu(raw):
        lines = raw.splitlines()
        row = lines[0].split() if lines else []
        if len(row) < 9 or row[0] != "cpu":
            raise ValueError("missing aggregate CPU time")
        # Linux guest time already included in user/nice; don't count twice.
        values = [unsigned(v) for v in row[1:9]]
        if any(v is None for v in values):
            raise ValueError("invalid aggregate CPU time")
        return {"total_ticks": sum(values), "idle_ticks": values[3], "iowait_ticks": values[4],
                "steal_ticks": values[7]}
    return {
        "logical_cpus": os.cpu_count(),
        "memory": read_optional(proc / "meminfo", mem),
        "cpu": read_optional(proc / "stat", cpu),
        "pressure": {kind: read_optional(proc / "pressure" / kind, parse_pressure)
                     for kind in ("cpu", "memory", "io")},
        "vm": read_optional(proc / "vmstat", lambda raw: parse_numeric_fields(raw, ("pswpin", "pswpout", "oom_kill"))),
    }


def collect_resource_sample(*, cgroup_root=Path("/sys/fs/cgroup"), proc=Path("/proc"),
                            unit_reader=read_systemd_units, clock=time.monotonic_ns):
    started = clock()
    try:
        root = cgroup_root.resolve(strict=True)
        units = unit_reader()
        host = read_host_resources(proc)
        services = {unit: read_service_resources(unit, units.get(unit), root) for unit in RESOURCE_UNITS}
        return {"sample_monotonic_ns": started, "collection_ns": max(0, clock()-started),
                "host": host, "units": services}
    except (OSError, ValueError, UnicodeError, subprocess.SubprocessError):
        return {"sample_monotonic_ns": started, "collection_ns": max(0, clock()-started),
                "host": None, "units": {}}


def summarize_resource_samples(rows, *, duration=None, interval=None, identity=None):
    """Rate from counter deltas, never from one ps snapshot or lifetime average."""
    failures = {}
    def fail(key):
        failures[key] = failures.get(key, 0) + 1
    resource = [obj(row.get("resources")) for row in rows]
    stamps = [count(sample.get("sample_monotonic_ns")) for sample in resource]
    if len(stamps) < 2 or any(stamp is None for stamp in stamps) or any(
            b <= a for a, b in zip(stamps, stamps[1:])):
        fail("RESOURCE_TIMELINE")
    window_ns = stamps[-1]-stamps[0] if "RESOURCE_TIMELINE" not in failures else 0
    if interval is not None and ("RESOURCE_TIMELINE" in failures or
            window_ns < (duration-interval*1.5)*1e9 or
            any(b-a > interval*2*1e9 for a,b in zip(stamps, stamps[1:]))):
        fail("RESOURCE_WINDOW_INCOMPLETE")
    if any(count(x.get("collection_ns")) is None or x["collection_ns"] > 8_000_000_000 for x in resource):
        fail("RESOURCE_COLLECTION_DEADLINE")
    def delta(values, key):
        values = [count(v) for v in values]
        if len(values) < 2 or any(v is None for v in values):
            fail(key + ".missing")
            return None
        if any(b < a for a, b in zip(values, values[1:])):
            fail(key + ".reset")
            return None
        return values[-1]-values[0]
    def maximum(values):
        return max((v for v in (number(x) for x in values) if v is not None), default=None)
    host_rows = [obj(x.get("host")) for x in resource]
    mem = [obj(x.get("memory")) for x in host_rows]
    if any(not count(x.get("logical_cpus")) or any(count(m.get(k)) is None for k in HOST_MEM)
           for x, m in zip(host_rows, mem)):
        fail("HOST_MEMORY_OR_CPU_COUNT_MISSING")
    host_cpu = [obj(x.get("cpu")) for x in host_rows]
    totals = {key: delta([x.get(key) for x in host_cpu], "host."+key)
              for key in ("total_ticks", "idle_ticks", "iowait_ticks", "steal_ticks")}
    host_busy = None
    if all(v is not None for v in totals.values()) and totals["total_ticks"] > 0:
        host_busy = round(100 * (totals["total_ticks"]-totals["idle_ticks"]-totals["iowait_ticks"]) / totals["total_ticks"], 3)
        if not 0 <= host_busy <= 100:
            fail("HOST_CPU_DELTA_INCONSISTENT")
            host_busy = None
    vm = [obj(x.get("vm")) for x in host_rows]
    vm_delta = {key: delta([x.get(key) for x in vm], "host."+key) for key in ("pswpin", "pswpout", "oom_kill")}
    if (vm_delta.get("oom_kill") or 0) > 0:
        fail("HOST_OOM_KILL_INCREASE")
    def pressure_max(pressure_rows):
        return {kind: {mode: maximum([obj(obj(p.get(kind)).get(mode)).get("avg10_pct")
                                      for p in pressure_rows]) for mode in ("some", "full")}
                for kind in ("cpu", "memory", "io")}
    def missing_pressure(pressure_rows):
        def valid_some(p, kind):
            some = obj(obj(p.get(kind)).get("some"))
            avg = number(some.get("avg10_pct"))
            return avg is not None and 0 <= avg <= 100 and count(some.get("total_usec")) is not None
        return {kind: sum(not valid_some(p, kind) for p in pressure_rows)
                for kind in ("cpu", "memory", "io")}
    host_pressure = [obj(x.get("pressure")) for x in host_rows]
    host_missing_psi = missing_pressure(host_pressure)
    if any(host_missing_psi.values()):
        fail("HOST_PSI_MISSING")
    available_mem = [count(x.get("MemAvailable")) for x in mem]
    host_summary = {"cpu_busy_pct": host_busy, "cpu_tick_deltas": totals,
                    "min_available_bytes": min((v for v in available_mem if v is not None), default=None),
                    "swap_and_oom_deltas": vm_delta,
                    "pressure_avg10_max_pct": pressure_max(host_pressure),
                    "missing_psi_samples": host_missing_psi}
    units = {}
    for unit in RESOURCE_UNITS:
        samples = [obj(obj(x.get("units")).get(unit)) for x in resource]
        states = [x.get("state") for x in samples]
        loads = [x.get("load_state") for x in samples]
        if any(s not in ("active", "inactive", "failed", "activating", "deactivating", "reloading")
               for s in states) or any(l not in ("loaded", "not-found", "masked", "error", "bad-setting", "stub") for l in loads):
            fail(unit + ".missing_state")
        if "failed" in states:
            fail(unit + ".failed")
        if unit == SERVICE and any(s != "active" for s in states):
            fail(unit + ".required_active")
        if "active" not in states:
            units[unit] = {"state": states[-1] if states else None, "observed_active": False}
            continue
        if any(s != "active" or l != "loaded" for s, l in zip(states, loads)):
            fail(unit + ".active_state_changed")
        identities = [obj(x.get("identity")) for x in samples]
        keys = ("inode", "main_pid", "start_monotonic_us", "restarts") if unit.endswith(".service") else ("inode",)
        if any(any(count(i.get(k)) is None for k in keys)
               or not count(i.get("inode"))
               or (unit.endswith(".service") and (not count(i.get("main_pid")) or not count(i.get("start_monotonic_us"))))
               for i in identities) or any(i != identities[0] for i in identities[1:]):
            fail(unit + ".identity_changed_or_missing")
        if unit == SERVICE and identity is not None:
            expected = {k: identity.get(k) for k in ("main_pid", "start_monotonic_us", "restarts")}
            if any(any(row.get(k) != v for k, v in expected.items()) for row in identities):
                fail(unit + ".capture_identity_mismatch")
        metrics_rows = [obj(x.get("metrics")) for x in samples]
        cpu = [obj(x.get("cpu")) for x in metrics_rows]
        events = [obj(x.get("memory_events")) for x in metrics_rows]
        counters_delta = {key: delta([x.get(key) for x in cpu], unit+".cpu."+key) for key in CPU_FIELDS}
        memory_delta = {key: delta([x.get(key) for x in events], unit+".memory."+key) for key in MEM_EVENTS}
        if (memory_delta.get("oom") or 0) > 0 or (memory_delta.get("oom_kill") or 0) > 0:
            fail(unit + ".oom_increase")
        # Some kernels may have no memory.peak/swap account; report optional
        # gauges honestly, but require current memory and anon/file attribution.
        memory = [obj(x.get("memory")) for x in metrics_rows]
        if any(any(count(x.get(k)) is None for k in ("anon", "file")) for x in memory):
            fail(unit + ".memory_attribution_missing")
        if any(any(count(x.get(k)) is None for k in ("memory_current", "pids_current")) for x in metrics_rows):
            fail(unit + ".resource_gauge_missing")
        limits = [{k: x.get(k) for k in ("cpu_max", "memory_high", "memory_max", "pids_max")} for x in metrics_rows]
        if any(any(v is None for v in x.values()) for x in limits) or any(x != limits[0] for x in limits[1:]):
            fail(unit + ".limits_changed_or_missing")
        usage = counters_delta.get("usage_usec")
        pressure = [obj(x.get("pressure")) for x in metrics_rows]
        missing_psi = missing_pressure(pressure)
        if any(missing_psi.values()):
            fail(unit + ".psi_missing")
        units[unit] = {"state": states[-1], "observed_active": True,
                       "cpu_cores_mean": round(usage*1000/window_ns, 4) if usage is not None and window_ns else None,
                       "cpu_deltas": counters_delta, "memory_event_deltas": memory_delta,
                       "memory_bytes_max": maximum([x.get("memory_current") for x in metrics_rows]),
                       "memory_anon_bytes_max": maximum([x.get("anon") for x in memory]),
                       "memory_file_bytes_max": maximum([x.get("file") for x in memory]),
                       "memory_kernel_bytes_max": maximum([x.get("kernel") for x in memory]),
                       "pids_max_observed": maximum([x.get("pids_current") for x in metrics_rows]),
                       "swap_bytes_max": maximum([x.get("memory_swap_current") for x in metrics_rows]),
                       "pressure_avg10_max_pct": pressure_max(pressure),
                       "missing_psi_samples": missing_psi,
                       "local_limits": limits[-1]}
    return {"complete": not failures, "failed_checks": failures, "sample_count": len(rows),
            "window_seconds": window_ns / 1e9, "host": host_summary, "units": units,
            "production_certified": False,
            "notes": ["Resource maxima are sampled, not event percentiles.",
                      "CPU cores mean uses cgroup usage/wall delta; parent and child cgroups overlap.",
                      "file, shmem, kernel and slab can overlap; cgroup memory includes page cache.",
                      "Missing PSI is unknown, not low pressure; no GIL or hard isolation inference."]}

